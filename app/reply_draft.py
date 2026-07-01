"""Client-reply draft — REFERENCE STUB.

Neutral template so the pipeline runs end-to-end. Any wording that commits to a
start date / deadline is finalized ONLY after human approval.
"""
from __future__ import annotations

from typing import Any

from approval_gate import PENDING, require_pending


def create_reply_draft(job: dict[str, Any]) -> dict[str, Any]:
    draft_id = f"{job['id']}-reply-1"
    approval = require_pending(draft_id, "reply")
    return {
        "id": draft_id,
        "job_id": job["id"],
        "type": "reply",
        "status": PENDING,
        "approval": approval.__dict__,
        "requires_human_approval": True,
        "promise_or_commitment_detected": True,
        "body": (
            f"{job.get('client', 'ご担当者')} 様\n\n"
            "ご連絡ありがとうございます。内容を確認し、対応範囲・納期・成果物形式を"
            "整理したうえで返信します。\n"
            "作業開始や納期確約に関わる文面は、人間の承認後に確定します。"
        ),
    }
