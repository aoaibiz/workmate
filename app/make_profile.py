"""Create a member profile from pasted free-text.

WHY: members onboard by PASTING their profile description (得意分野/希望単価/NG など).
v2's scorer already auto-derives skills / rate_min / ng_words from ``profile_text``
(see app.scorer.derive_profile_tags), so the member does NOT hand-edit JSON.
This helper turns "a member name + a text file" into profiles/<slug>.json safely
(no shell-quoting of the body — the text is read from a FILE),
and prints what got auto-extracted so the human can sanity-check before running.

USAGE:
    .venv/bin/python -m app.make_profile "会員名" --text-file /path/to/profile.txt
    # optional: --rate-min 5000  (explicit floor wins over text-derived)
    #           --out profiles/<slug>.json  (default: derived from name)

It NEVER touches the pipeline / browser / submit. It only writes a profile JSON
and shows the derived tags. Final apply/send stays human.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from app.scorer import derive_profile_tags

PROFILES_DIR = Path(__file__).resolve().parent.parent / "profiles"
DEFAULT_DEADLINE_OK = ["1 week", "5 days", "2 weeks"]


def slugify(name: str) -> str:
    """A filesystem-safe slug for the profile filename. Keeps JP chars out of the
    path by falling back to a hash-ish ascii slug when the name is non-ascii."""
    base = re.sub(r"[^0-9A-Za-z_-]+", "-", name.strip()).strip("-").lower()
    return base or "member-" + str(abs(hash(name)) % 10_000_000)


def build_profile(name: str, profile_text: str, rate_min: int = 0) -> dict:
    """Build the v2 profile shape. skills/ng_words stay empty so the scorer derives
    them from profile_text; an explicit positive rate_min (if given) is honoured."""
    return {
        "name": name,
        "profile_text": profile_text.strip(),
        "skills": [],
        "rate_min": int(rate_min) if rate_min and rate_min > 0 else 0,
        "ng_words": [],
        "deadline_ok": list(DEFAULT_DEADLINE_OK),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Create a CloudWorks member profile from pasted text.")
    ap.add_argument("name", help="会員名 (表示用)")
    ap.add_argument("--text-file", required=True, help="会員が貼ったプロフィール文章のファイルパス")
    ap.add_argument("--rate-min", type=int, default=0, help="明示の最低単価 (任意・文章より優先)")
    ap.add_argument("--out", default=None, help="出力先 (既定: profiles/<slug>.json)")
    args = ap.parse_args(argv)

    text_path = Path(args.text_file)
    if not text_path.is_file():
        print(f"ERR: text file not found: {text_path}", file=sys.stderr)
        return 1
    profile_text = text_path.read_text(encoding="utf-8").strip()
    if not profile_text:
        print(f"ERR: text file is empty: {text_path}", file=sys.stderr)
        return 1

    profile = build_profile(args.name, profile_text, args.rate_min)

    out_path = Path(args.out) if args.out else (PROFILES_DIR / f"{slugify(args.name)}.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(profile, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    # Show what the scorer will auto-derive, so a human can sanity-check.
    skills, rate_min, ng_words = derive_profile_tags(profile)
    print(json.dumps({
        "wrote": str(out_path),
        "name": args.name,
        "derived_skills": skills,
        "derived_rate_min": rate_min,
        "derived_ng_words": ng_words,
        "next": f".venv/bin/python -m app.pipeline --live --profile {out_path}",
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
