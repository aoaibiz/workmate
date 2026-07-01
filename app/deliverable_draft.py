"""Deliverable outline draft — REFERENCE STUB.

Neutral template so the pipeline runs end-to-end. Connect your own production
pipeline here. Created PENDING; human approval required before use.
"""
from __future__ import annotations

from typing import Any

from approval_gate import PENDING, require_pending


def create_deliverable_draft(job: dict[str, Any]) -> dict[str, Any]:
    draft_id = f"{job['id']}-deliverable-1"
    approval = require_pending(draft_id, "deliverable")
    return {
        "id": draft_id,
        "job_id": job["id"],
        "type": "deliverable",
        "status": PENDING,
        "approval": approval.__dict__,
        "requires_human_approval": True,
        "body": {
            "title": f"{job.get('title', '')} 成果物下書き",
            "outline": [
                "目的と読者の整理",
                "必要素材・前提条件の確認",
                "初稿構成",
                "品質確認項目",
                "人間による最終確認",
            ],
            "stub_note": "Reference template stub. Wire to your own production pipeline.",
        },
    }
