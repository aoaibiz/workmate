"""Job loading and live CloudWorks scraping entry points."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, Mapping


def load_sample_jobs(path: Path) -> list[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as handle:
        jobs = json.load(handle)
    if not isinstance(jobs, list):
        raise ValueError("sample jobs must be a list")
    return jobs


CLOUDWORKS_BASE_URL = "https://crowdworks.jp"
CLOUDWORKS_JOBS_URL = f"{CLOUDWORKS_BASE_URL}/public/jobs"
JOB_HREF_RE = re.compile(r"^/public/jobs/(\d+)$")
REWARD_LABEL_RE = re.compile(r"(固定報酬制|時間単価制|コンペ|タスク)")
REWARD_STOP_RE = re.compile(r"(提案数|応募数|完了件数|契約状況|掲載日|気になる)")
YEN_AMOUNT_RE = re.compile(r"([0-9][0-9,]*)\s*円")
REWARD_TYPE_MAP = {
    "固定報酬制": "固定報酬",
    "時間単価制": "時間単価",
    "コンペ": "コンペ",
    "タスク": "タスク",
}


def _text(value: Any) -> str:
    if value is None:
        return ""
    text_property = getattr(value, "text", None)
    if isinstance(text_property, str) and text_property.strip():
        return text_property.strip()
    all_text = getattr(value, "get_all_text", None)
    if callable(all_text):
        try:
            return str(all_text()).strip()
        except TypeError:
            pass
    text_method = getattr(value, "text", None)
    if callable(text_method):
        try:
            return str(text_method()).strip()
        except TypeError:
            pass
    extract = getattr(value, "extract", None)
    if callable(extract):
        try:
            return str(extract()).strip()
        except TypeError:
            pass
    return str(value).strip()


def _attr(value: Any, name: str) -> str:
    attr_method = getattr(value, "attrib", None)
    if isinstance(attr_method, Mapping):
        return str(attr_method.get(name, "")).strip()
    attrs = getattr(value, "attributes", None)
    if isinstance(attrs, Mapping):
        return str(attrs.get(name, "")).strip()
    get_attr = getattr(attr_method, "get", None)
    if callable(get_attr):
        return str(get_attr(name, "")).strip()
    return ""


def _select(page: Any, selector: str) -> list[Any]:
    css = getattr(page, "css", None)
    if not callable(css):
        return []
    try:
        result = css(selector)
    except Exception:
        return []
    if result is None:
        return []
    if isinstance(result, list):
        return result
    try:
        return list(result)
    except TypeError:
        return [result]


def _job_anchor(node: Any) -> tuple[Any, str, str] | None:
    for anchor in _select(node, "a[href]"):
        href = _attr(anchor, "href")
        match = JOB_HREF_RE.fullmatch(href)
        if match:
            return anchor, href, match.group(1)
    return None


def _strip_promoted_prefix(title: str) -> str:
    return re.sub(r"^\s*PR\s+", "", title, count=1).strip()


def _reward_from_text(body: str) -> tuple[str, str, int | None]:
    label_match = REWARD_LABEL_RE.search(body)
    if not label_match:
        return "不明", "", None

    reward_label = label_match.group(1)
    reward_type = REWARD_TYPE_MAP.get(reward_label, "不明")
    tail = body[label_match.end() :]
    stop_match = REWARD_STOP_RE.search(tail)
    region = tail[: stop_match.start()] if stop_match else tail
    compact_region = re.sub(r"\s+", "", region).strip()

    if "相談" in region:
        return reward_type, f"{reward_type} 要相談", None

    if "文字単価" in region:
        rate_match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*円", region)
        chars_match = re.search(r"([0-9][0-9,]*)\s*文字", region)
        budget = None
        if rate_match and chars_match:
            rate = float(rate_match.group(1))
            chars = int(chars_match.group(1).replace(",", ""))
            budget = round(rate * chars)
        budget_raw = f"{reward_type} {compact_region}"[:40]
        return reward_type, budget_raw, budget

    amounts = list(YEN_AMOUNT_RE.finditer(region))
    budget = None
    if amounts:
        tilde_match = re.search(r"[〜～]", region)
        if tilde_match:
            before_tilde = [amount for amount in amounts if amount.start() < tilde_match.start()]
            if before_tilde:
                budget = int(before_tilde[-1].group(1).replace(",", ""))
        else:
            budget = int(amounts[0].group(1).replace(",", ""))

    budget_raw = f"{reward_type} {compact_region}"[:40]
    return reward_type, budget_raw, budget


def _deadline_from_text(body: str) -> str:
    match = re.search(r"あと\s*\d+\s*日（([^）]+まで)）", body)
    return match.group(1).strip() if match else ""


def _client_from_text(body: str) -> str:
    match = re.search(r"あと\s*\d+\s*日（[^）]+まで）(?P<client>.*?)掲載日", body, re.S)
    if not match:
        return ""
    client = re.sub(r"契約状況\s*\d+\s*/\s*\d+\s*人", "", match.group("client"))
    return re.sub(r"\s+", " ", client).strip()


def _applications_from_text(body: str) -> int | None:
    match = re.search(r"応募数\s*(\d+)\s*人", body)
    return int(match.group(1)) if match else None


def _job_from_node(node: Any, index: int = 0) -> dict[str, Any] | None:
    anchor_info = _job_anchor(node)
    if not anchor_info:
        return None
    anchor, href, job_id = anchor_info
    title = _strip_promoted_prefix(_text(anchor))
    url = f"{CLOUDWORKS_BASE_URL}{href}"
    body = _text(node)
    if not title or not url:
        return None
    reward_type, budget_raw, budget = _reward_from_text(body)
    return {
        "id": job_id,
        "title": title,
        "url": url,
        "reward_type": reward_type,
        "budget": budget,
        "budget_raw": budget_raw,
        "deadline": _deadline_from_text(body),
        "client": _client_from_text(body),
        "applications": _applications_from_text(body),
        "description": body[:1200],
        "posted_at": "unknown",
        "source": "cloudworks_live",
    }


def parse_cloudworks_jobs(page: Any, limit: int = 20) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for node in _select(page, "li"):
        anchor_info = _job_anchor(node)
        if not anchor_info:
            continue
        _, _, job_id = anchor_info
        if job_id in seen_ids:
            continue
        seen_ids.add(job_id)
        job = _job_from_node(node, len(jobs) + 1)
        if not job:
            continue
        jobs.append(job)
        if len(jobs) >= min(limit, 60):
            break
    return jobs


def _scroll_public_jobs(page: Any) -> None:
    page.wait_for_timeout(500)
    for _ in range(3):
        page.evaluate("window.scrollBy(0, 5000)")
        page.wait_for_timeout(700)


def fetch_live_jobs(browser_state: dict[str, Any], limit: int = 20) -> list[dict[str, Any]]:
    from scrapling import DynamicFetcher

    # SAFETY FLOOR (public-only): this fetch is ALWAYS anonymous. We never pass a
    # user_data_dir / browser profile, so no stored cookies or login session can
    # ride along. `browser_state` is accepted for pipeline compatibility but is
    # intentionally NOT used to authenticate the request.
    fetch_kwargs = {
        "headless": True,
        "locale": "ja-JP",
        "network_idle": True,
        "timeout": 60_000,
        "wait": 1500,
        "page_action": _scroll_public_jobs,
        "google_search": False,
    }
    response = DynamicFetcher.fetch(CLOUDWORKS_JOBS_URL, **fetch_kwargs)
    jobs = parse_cloudworks_jobs(response, limit=limit)
    if len(jobs) < limit:
        print(f"parsed {len(jobs)} CloudWorks live jobs; requested {limit}", file=sys.stderr)
    return jobs[:limit]
