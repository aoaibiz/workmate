"""HTML report renderer for draft-only results."""

from __future__ import annotations

from html import escape
from pathlib import Path
from typing import Any


def _e(value: Any) -> str:
    return escape(str(value)) if value is not None else ""


def _draft_block(draft: dict[str, Any]) -> str:
    body = draft["body"]
    if isinstance(body, dict):
        body_text = _e(body)
    else:
        body_text = _e(body)
    return (
        "<article class=\"draft\">"
        f"<h4>{_e(draft['type'])}: {_e(draft['id'])}</h4>"
        f"<p><strong>Status:</strong> {_e(draft['status'])} / approval required</p>"
        f"<pre>{body_text}</pre>"
        "</article>"
    )


def render_report(
    output_path: Path,
    jobs: list[dict[str, Any]],
    scores: dict[str, dict[str, Any]],
    drafts: list[dict[str, Any]],
    deliverables: list[dict[str, Any]],
    mode: str = "sample",
) -> None:
    drafts_by_job: dict[str, list[dict[str, Any]]] = {}
    for draft in drafts + deliverables:
        drafts_by_job.setdefault(draft["job_id"], []).append(draft)

    rows = []
    for job in jobs:
        score = scores[job["id"]]
        job_drafts = "".join(_draft_block(draft) for draft in drafts_by_job.get(job["id"], []))
        budget_display = job.get("budget_raw") or job.get("budget") or "要相談・未確定"
        job_url = job.get("url")
        # Only ever render an http(s) URL as a link — a javascript:/data: scheme
        # would remain clickable through HTML-escaping, so treat it as "no URL".
        http_url = job_url if isinstance(job_url, str) and job_url.lower().startswith(("http://", "https://")) else ""
        apply_link = (
            "<p class=\"apply\">"
            f"<a class=\"apply-link\" href=\"{_e(http_url)}\" target=\"_blank\" rel=\"noopener noreferrer\">"
            "▶ 応募ページを開く</a>"
            " <span class=\"muted\">（人間がクリック → ログイン済みブラウザで応募画面へ。AIは送信しません）</span>"
            "</p>"
            if http_url
            else "<p class=\"muted\">応募ページURL: 未取得</p>"
        )
        rows.append(
            "<section class=\"job\">"
            f"<h2>{_e(job['title'])}</h2>"
            f"<p><strong>Client:</strong> {_e(job['client'])} "
            f"<strong>Budget:</strong> {_e(budget_display)} "
            f"<strong>Deadline:</strong> {_e(job['deadline'])}</p>"
            f"<p><strong>Score:</strong> {score['fit_score']} / 100</p>"
            f"<p><strong>Eligibility:</strong> {_e('yes' if score.get('eligible', True) else 'no')}</p>"
            f"<p>{_e(job['description'])}</p>"
            f"<ul>{''.join(f'<li>{_e(reason)}</li>' for reason in score['reasons'])}</ul>"
            f"{apply_link}"
            f"{job_drafts if job_drafts else '<p class=\"muted\">No draft for this job.</p>'}"
            "</section>"
        )

    html = f"""<!doctype html>
<html lang="ja">
<head>
  <meta charset="utf-8">
  <title>CloudWorks Draft Report</title>
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 32px; color: #1f2937; background: #f7f7f4; }}
    header {{ border-bottom: 2px solid #334155; margin-bottom: 20px; }}
    .notice {{ background: #fff7ed; border: 1px solid #fed7aa; padding: 12px; }}
    .job {{ background: #ffffff; border: 1px solid #d1d5db; border-radius: 6px; padding: 16px; margin: 16px 0; }}
    .draft {{ border-left: 4px solid #2563eb; padding: 8px 12px; background: #f8fafc; margin-top: 10px; }}
    pre {{ white-space: pre-wrap; overflow-wrap: anywhere; }}
    .muted {{ color: #64748b; }}
    .apply {{ margin: 12px 0; }}
    .apply-link {{ display: inline-block; background: #166534; color: #ffffff; text-decoration: none;
                   padding: 6px 12px; border-radius: 4px; font-weight: 600; }}
    .apply-link:hover {{ background: #14532d; }}
  </style>
</head>
<body>
  <header>
    <h1>CloudWorks Draft Report</h1>
    <p>mode: {_e(mode)} / jobs: {len(jobs)} / display only / no action controls</p>
  </header>
  <p class="notice">All proposal, reply, and deliverable drafts are PENDING and require human approval.</p>
  {''.join(rows)}
</body>
</html>
"""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html, encoding="utf-8")
