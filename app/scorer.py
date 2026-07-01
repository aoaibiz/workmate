"""Job scoring & profile-tag derivation — REFERENCE STUB.

This is a minimal, generic reference implementation. The production scoring
"edge" (skill-alias graph, winnability model, relevance weighting) is
intentionally NOT part of this open-source release — plug in your own here.

The public interface below (``derive_profile_tags``, ``score_job``,
``_matched_skill_groups``, ``ALIAS_TO_CANONICAL``) matches what the harness and
web app import, so the pipeline runs end-to-end with placeholder scoring.
"""
from __future__ import annotations

import re
from typing import Any

# alias -> canonical skill group. Extend with your own domain vocabulary.
ALIAS_TO_CANONICAL: dict[str, str] = {
    "js": "javascript",
    "ts": "typescript",
    "py": "python",
    "ui": "design",
    "ux": "design",
    "seo": "marketing",
}

_WORD_RE = re.compile(r"[a-z0-9]+")


def _norm(text: Any) -> str:
    return str(text or "").lower()


def derive_profile_tags(profile: dict[str, Any]) -> tuple[list[str], int, list[str]]:
    """Return (skills, rate_min, ng_words) derived from a profile dict.

    Reference stub: reads explicit fields if present, else empty. Replace with
    your own text-mining of the member's free-text profile.
    """
    skills = [str(s).lower() for s in (profile.get("skills") or [])]
    try:
        rate_min = int(profile.get("rate_min") or 0)
    except (TypeError, ValueError):
        rate_min = 0
    ng_words = [str(w).lower() for w in (profile.get("ng_words") or [])]
    return skills, rate_min, ng_words


def _matched_skill_groups(matched_skills: list[str]) -> set[str]:
    return {ALIAS_TO_CANONICAL.get(skill, skill) for skill in matched_skills}


def score_job(job: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    """Score one job against a profile. Reference stub = simple keyword overlap.

    Returns the same shape the harness/web app expect. Swap the body for your
    own fit / winnability model.
    """
    skills, rate_min, ng_words = derive_profile_tags(profile)
    haystack = _norm(job.get("title")) + " " + _norm(job.get("description"))
    tokens = set(_WORD_RE.findall(haystack))

    matched_skills = sorted({s for s in skills if s in tokens})
    matched_ng = sorted({w for w in ng_words if w in tokens})
    eligible = not matched_ng
    fit_score = len(matched_skills) * 10 if eligible else 0

    reasons: list[str] = []
    if matched_skills:
        reasons.append("matched skills: " + ", ".join(matched_skills))
    if matched_ng:
        reasons.append("ng words (hard-gate): " + ", ".join(matched_ng))
    reasons.append("deadline: " + str(job.get("deadline", "unknown")))

    return {
        "job_id": job.get("id"),
        "fit_score": fit_score,
        "eligible": eligible,
        "budget_value": job.get("budget_value"),
        "rate_min": rate_min,
        "reasons": reasons,
        "matched_skills": matched_skills,
        "matched_ng_words": matched_ng,
        "relevance_bonus": 0,
        "winnability": 0,
        "winnability_factors": [],
    }
