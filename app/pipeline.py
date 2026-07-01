"""CloudWorks pipeline orchestrator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from browser_worker import prepare_browser_session
from deliverable_draft import create_deliverable_draft
from evidence_ledger import EvidenceLedger
from job_scraper import fetch_live_jobs, load_sample_jobs
from ledger import JsonlLedger
from proposal_draft import create_proposal_drafts
from reply_draft import create_reply_draft
from report import render_report
from scorer import score_job


ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = ROOT / "sample"
OUT_DIR = ROOT / "out"


def load_profile(profile_path: str | None = None) -> dict:
    path = Path(profile_path) if profile_path else SAMPLE_DIR / "member_profile.json"
    if not path.exists():
        print(f"プロファイルが見つかりません: {path}", file=sys.stderr)
        raise SystemExit(2)

    try:
        with path.open("r", encoding="utf-8") as handle:
            profile = json.load(handle)
    except json.JSONDecodeError as exc:
        print(f"プロファイルJSONを読めません: {path} ({exc})", file=sys.stderr)
        raise SystemExit(2) from None

    # v2 profile-centric schema. ``profile_text`` (free-text body) is the primary
    # input; skills / rate_min / ng_words / deadline_ok are optional and are
    # auto-derived from the body when omitted (see scorer.derive_profile_tags).
    # Backward compatible: an explicit field is still honoured. The deny-first
    # NG baseline is always applied during scoring, so an empty ng_words list is
    # safe here.
    if not isinstance(profile, dict):
        print(f"プロファイルはJSONオブジェクトである必要があります: {path}", file=sys.stderr)
        raise SystemExit(2)

    # Type-check any field that *is* present (presence is optional, type is not).
    typed_optional = (
        ("profile_text", str, "str"),
        ("skills", list, "list"),
        ("rate_min", int, "int"),
        ("ng_words", list, "list"),
        ("deadline_ok", list, "list"),
    )
    for key, expected_type, type_name in typed_optional:
        if key in profile:
            value = profile[key]
            # bool is an int subclass; reject it for rate_min explicitly.
            if expected_type is int and isinstance(value, bool):
                print(f"プロファイルの {key} は {type_name} である必要があります: {path}", file=sys.stderr)
                raise SystemExit(2)
            if not isinstance(value, expected_type):
                print(f"プロファイルの {key} は {type_name} である必要があります: {path}", file=sys.stderr)
                raise SystemExit(2)

    # Need at least one usable matching signal: a non-empty profile_text body or
    # an explicit non-empty skills list. Otherwise there is nothing to match on.
    has_text = isinstance(profile.get("profile_text"), str) and profile["profile_text"].strip()
    has_skills = isinstance(profile.get("skills"), list) and bool(profile.get("skills"))
    if not has_text and not has_skills:
        print(
            f"プロファイルには profile_text(本文) または skills のいずれかが必要です: {path}",
            file=sys.stderr,
        )
        raise SystemExit(2)
    return profile


def _load_jobs(mode: str, evidence: EvidenceLedger) -> tuple[list[dict], dict]:
    if mode == "live":
        browser_state = _public_live_browser_state()
        evidence.append("browser_worker_live_public", _safe_browser_evidence(browser_state))
        jobs = fetch_live_jobs(browser_state, limit=20)
        evidence.append("live_jobs_loaded", {"count": len(jobs), "source": "cloudworks_live"})
        return jobs, browser_state

    browser_state = prepare_browser_session()
    evidence.append("browser_worker_noop", browser_state)
    jobs = load_sample_jobs(SAMPLE_DIR / "sample_jobs.json")
    evidence.append("sample_jobs_loaded", {"count": len(jobs), "source": "sample/sample_jobs.json"})
    return jobs, browser_state


def _public_live_browser_state() -> dict:
    # Strictly anonymous public-board fetch: no login, no browser profile, no
    # cookies. There is deliberately NO profile_dir key here, so fetch_live_jobs
    # can never authenticate the request with a stored session.
    return {
        "component": "browser_worker",
        "phase": "1b-live-public",
        "mode": "public_board_no_login_required",
        "human_login_waited": False,
        "logged_in": False,
        "login_signal": "not_logged_in",
        "credentials_visible_to_ai": False,
    }


def _safe_browser_evidence(browser_state: dict) -> dict:
    return {
        key: value
        for key, value in browser_state.items()
        if key not in {"storage_state"}
    }


def run(mode: str = "sample", profile_path: str | None = None) -> dict:
    ledger = JsonlLedger(OUT_DIR / "ledger.jsonl")
    evidence = EvidenceLedger(OUT_DIR / "evidence.jsonl")
    profile = load_profile(profile_path)
    jobs, browser_state = _load_jobs(mode, evidence)

    scores: dict[str, dict] = {}
    proposal_and_reply_drafts: list[dict] = []
    deliverable_drafts: list[dict] = []

    for job in jobs:
        ledger.append("jobs", job)
        score = score_job(job, profile)
        scores[job["id"]] = score
        ledger.append("scores", score)

    eligible_jobs = [job for job in jobs if scores[job["id"]].get("eligible", False) and not scores[job["id"]].get("matched_ng_words")]
    high_fit = sorted(eligible_jobs, key=lambda item: scores[item["id"]]["fit_score"], reverse=True)[:5]
    for job in high_fit:
        for draft in create_proposal_drafts(job, scores[job["id"]], profile):
            proposal_and_reply_drafts.append(draft)
            ledger.append("drafts", draft)
            ledger.append("approval", draft["approval"])
        reply = create_reply_draft(job)
        proposal_and_reply_drafts.append(reply)
        ledger.append("drafts", reply)
        ledger.append("approval", reply["approval"])

    for job in jobs:
        if job.get("won") is True:
            deliverable = create_deliverable_draft(job)
            deliverable_drafts.append(deliverable)
            ledger.append("drafts", deliverable)
            ledger.append("approval", deliverable["approval"])

    render_report(OUT_DIR / "report.html", jobs, scores, proposal_and_reply_drafts, deliverable_drafts, mode=mode)
    evidence.append(
        "pipeline_completed",
        {
            "mode": mode,
            "jobs_count": len(jobs),
            "scored_count": len(scores),
            "drafts_count": len(proposal_and_reply_drafts),
            "deliverable_drafts_count": len(deliverable_drafts),
            "report_html_path": str(OUT_DIR / "report.html"),
        },
    )

    summary = {
        "mode": mode,
        "profile": profile_path or "sample",
        "jobs_count": len(jobs),
        "scored_count": len(scores),
        "drafts_count": len(proposal_and_reply_drafts),
        "deliverable_drafts_count": len(deliverable_drafts),
        "report_html_path": str(OUT_DIR / "report.html"),
        "human_login_waited": bool(browser_state.get("human_login_waited", False)),
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return summary


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="CloudWorks draft-only pipeline")
    mode = parser.add_mutually_exclusive_group()
    store_true = {"action": "store_true"}
    mode.add_argument("--sample", **store_true, help="run with local sample jobs")
    mode.add_argument("--live", **store_true, help="fetch public live jobs")
    parser.add_argument("--profile", default=None, help="会員プロファイルJSONのパス (未指定ならsample)")
    return parser.parse_args()


def main() -> dict:
    args = parse_args()
    return run(mode="live" if args.live else "sample", profile_path=args.profile)


if __name__ == "__main__":
    main()
