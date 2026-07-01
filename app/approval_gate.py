"""Deny-first approval gate for Phase 0 drafts."""

from __future__ import annotations

from dataclasses import dataclass


PENDING = "PENDING"


@dataclass(frozen=True)
class ApprovalRecord:
    item_id: str
    item_type: str
    status: str = PENDING
    approved_by: str | None = None
    approved_at: str | None = None


def require_pending(item_id: str, item_type: str) -> ApprovalRecord:
    return ApprovalRecord(item_id=item_id, item_type=item_type)


def can_release(record: ApprovalRecord) -> bool:
    return record.status == "APPROVED"
