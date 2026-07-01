"""Proposal draft generation — REFERENCE STUB.

The production proposal-writing "edge" (experience-grounded, per-platform tuned
drafting) is intentionally NOT part of this open-source release. This stub emits
a neutral, clearly-marked template so the pipeline runs end-to-end. Plug in your
own drafting logic here.

Every draft is created PENDING and requires explicit human approval before it is
ever sent — WorkMate never auto-applies.
"""
from __future__ import annotations

from typing import Any

from approval_gate import PENDING, require_pending
from scorer import ALIAS_TO_CANONICAL  # noqa: F401  (kept for interface parity)


def _matched_skill_labels(matched_skills: list[str]) -> list[str]:
    seen: list[str] = []
    for skill in matched_skills:
        label = ALIAS_TO_CANONICAL.get(skill, skill)
        if label not in seen:
            seen.append(label)
    return seen


def create_proposal_drafts(
    job: dict[str, Any],
    score: dict[str, Any],
    profile: dict[str, Any],
) -> list[dict[str, Any]]:
    """Return a list of PENDING proposal drafts for one job (reference stub)."""
    draft_id = f"{job['id']}-proposal-1"
    approval = require_pending(draft_id, "proposal")
    skills = _matched_skill_labels(score.get("matched_skills") or [])
    body = (
        f"{job.get('client', 'ご担当者')} 様\n\n"
        f"「{job.get('title', '')}」の募集を拝見しました。"
        + (f"（関連スキル: {', '.join(skills)}）\n" if skills else "\n")
        + "対応範囲・納期・成果物形式を整理のうえ、正式にご提案します。\n"
        "※これはテンプレートの下書きです。送信は人間の承認後にのみ行われます。"
    )
    return [
        {
            "id": draft_id,
            "job_id": job["id"],
            "type": "proposal",
            "variant": "default",
            "status": PENDING,
            "approval": approval.__dict__,
            "requires_human_approval": True,
            "body": body,
        }
    ]
