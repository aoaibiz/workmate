"""Public-listing fetchers for additional crowdsourcing platforms.

This module ADDS sibling fetchers to the CrowdWorks one in ``job_scraper.py``
(which stays the canonical template). Each fetcher reads a platform's PUBLIC
job-listing page and returns jobs in the SAME normalized shape CrowdWorks
produces (id / title / client / budget / budget_raw / deadline / url /
description / applications / posted_at / source / platform), so the existing
``score_job`` + draft pipeline works unchanged.

SAFETY FLOOR (absolute — identical to the CrowdWorks public fetch):
- PUBLIC listings ONLY. No login, no credentials, no cookies, no profile_dir.
- Uses scrapling ``DynamicFetcher`` — its PLAIN headless Playwright fetcher
  (NOT ``StealthyFetcher``): no stealth, no camoufox, no solve_cloudflare, no
  fingerprint / CAPTCHA / 2FA / rate-limit evasion. ``google_search=False``.
- If a platform requires login to browse, or blocks the fetch (anti-bot /
  Cloudflare), we DO NOT evade — we return [] for that platform plus an honest
  note. We NEVER fabricate jobs.
"""

from __future__ import annotations

import re
import sys
from typing import Any

# Reuse the robust node helpers from the CrowdWorks template (same package dir).
from job_scraper import _attr, _select, _text


# --------------------------------------------------------------------------- #
# Shared fetch config — IDENTICAL safety posture to job_scraper.fetch_live_jobs.
# Plain headless DynamicFetcher, no stealth, no cookies, no user_data_dir.
# --------------------------------------------------------------------------- #
def _scroll(page: Any) -> None:
    """Lazy-load more listings by scrolling (same as the CrowdWorks fetch)."""
    page.wait_for_timeout(500)
    for _ in range(3):
        page.evaluate("window.scrollBy(0, 5000)")
        page.wait_for_timeout(700)


def _plain_fetch(url: str):
    """Plain (non-stealth) headless fetch — NO cookies / NO login / NO evasion."""
    from scrapling import DynamicFetcher

    return DynamicFetcher.fetch(
        url,
        headless=True,
        locale="ja-JP",
        network_idle=True,
        timeout=60_000,
        wait=1500,
        page_action=_scroll,
        google_search=False,
    )


def _href(node: Any) -> str:
    return _attr(node, "href")


def _yen_floor(region: str) -> int | None:
    """First plain-yen amount in a text region (range floor), or None."""
    amounts = re.findall(r"([0-9][0-9,]*)\s*円", region)
    return int(amounts[0].replace(",", "")) if amounts else None


# --------------------------------------------------------------------------- #
# ココナラ (coconala) — public requests board: https://coconala.com/requests
# Each job: https://coconala.com/requests/<id>  (viewable without login)
# --------------------------------------------------------------------------- #
COCONALA_BASE_URL = "https://coconala.com"
COCONALA_REQUESTS_URL = f"{COCONALA_BASE_URL}/requests"
_COCONALA_ID_RE = re.compile(r"/requests/(\d+)")
_COCONALA_NO_BUDGET = ("見積り希望", "要相談", "おまかせ", "応相談", "予算未設定")


def _parse_jp_amount(text: str) -> int | None:
    """Parse a Japanese amount that may use 万 / 千 units (e.g. '5千' -> 5000,
    '1万' -> 10000, '5,000円' -> 5000). Returns None if no number is present."""
    s = text.replace(",", "")
    total = 0.0
    matched = False
    man = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*万", s)
    if man:
        total += float(man.group(1)) * 10_000
        matched = True
    sen = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*千", s)
    if sen:
        total += float(sen.group(1)) * 1_000
        matched = True
    if matched:
        return int(round(total))
    plain = re.search(r"([0-9]+)\s*円", s) or re.search(r"([0-9]+)", s)
    return int(plain.group(1)) if plain else None


# A structured budget at the START of the region looks like "6,000円" /
# "5千円〜1万円" / "1.5~2万円". We extract this LEADING token so trailing
# free-text ("…円●形式…") is ignored. Free-text budgets that do NOT begin with a
# number ("まずは月額…") are intentionally NOT parsed to a number (return None =
# undisclosed → honest, rather than guessing wrong).
_COCONALA_BUDGET_TOKEN_RE = re.compile(
    r"[\d.,]+\s*[万千]?\s*円?(?:\s*[〜～~]\s*[\d.,]+\s*[万千]?\s*円?)?"
)


def _coconala_budget(body: str) -> tuple[str, int | None]:
    """Map the coconala '予算 …' footer to (budget_raw, budget_value).

    The structured footer is '予算 <X> 応募者数 …'. We take the LAST '予算' that
    precedes '応募者数' (so a '予算' mentioned in the free-text description never
    wins). A range ('5千円〜1万円', '1.5~2万円') is reduced to its floor; when the
    floor omits the unit shared with the ceiling ('1.5~2万円'), the unit is
    applied. Unspecified ('見積り希望') or free-text budgets -> None (honest)."""
    norm = re.sub(r"\s+", " ", body)
    anchor = norm.find("応募者数")
    region = ""
    if anchor != -1:
        before = norm[:anchor]
        yen_idx = before.rfind("予算")
        if yen_idx != -1:
            region = before[yen_idx + len("予算"):].strip()
    if not region:
        m = re.search(r"予算\s*(.{1,30}?)\s*(?:募集期限|$)", norm)
        region = m.group(1).strip() if m else ""
    region = region[:24].strip()
    if not region or any(k in region for k in _COCONALA_NO_BUDGET):
        return (f"予算 {region}".strip())[:40] if region else "", None

    compact = re.sub(r"\s+", "", region)
    token_match = _COCONALA_BUDGET_TOKEN_RE.match(compact)
    token = token_match.group(0) if token_match else ""
    # A real budget token must carry both a digit and a 円/万/千 marker; anything
    # else is free text -> None (honest undisclosed, never a guessed number).
    if not token or not re.search(r"\d", token) or not re.search(r"[円万千]", token):
        return f"予算 {compact}"[:40], None
    parts = re.split(r"[〜～~]", token)
    floor = parts[0]
    if len(parts) > 1 and not re.search(r"[万千]", floor):
        ceil_unit = re.search(r"([万千])", parts[1])
        if ceil_unit:
            floor = floor + ceil_unit.group(1)
    value = _parse_jp_amount(floor)
    return f"予算 {token}"[:40], value


def _coconala_job_from_card(card: Any) -> dict[str, Any] | None:
    title = ""
    href = ""
    for anchor in _select(card, "a[href]"):
        h = _href(anchor)
        if _COCONALA_ID_RE.search(h):
            text = _text(anchor)
            if text and not title:  # the title anchor carries the request title
                title, href = text, h
    if not href:  # fall back to any /requests/ anchor + dedicated title node
        for anchor in _select(card, "a[href]"):
            h = _href(anchor)
            if _COCONALA_ID_RE.search(h):
                href = h
                break
        for node in _select(card, "div.c-itemInfo_title"):
            title = _text(node)
            break
    id_match = _COCONALA_ID_RE.search(href)
    if not id_match or not title:
        return None
    raw_id = id_match.group(1)
    url = href if href.startswith("http") else f"{COCONALA_BASE_URL}{href}"
    body = _text(card)
    budget_raw, budget = _coconala_budget(body)
    deadline_match = re.search(r"募集期限\s*あと\s*\d+\s*日\s*（([^）]+)）", body)
    client_match = re.search(r"([^\s]+)\s*投稿日時", body)
    apps_match = re.search(r"応募者数\s*(\d+)", body)
    return {
        "id": f"coconala-{raw_id}",
        "title": title,
        "url": url,
        "reward_type": "固定報酬",
        "budget": budget,
        "budget_raw": budget_raw,
        "deadline": deadline_match.group(1).strip() if deadline_match else "",
        "client": client_match.group(1).strip() if client_match else "",
        "applications": int(apps_match.group(1)) if apps_match else None,
        "description": body[:1200],
        "posted_at": "unknown",
        "source": "coconala_live",
        "platform": "coconala",
    }


def fetch_coconala_jobs(limit: int = 20) -> tuple[list[dict[str, Any]], str | None]:
    """Fetch REAL public ココナラ requests (no login). Returns (jobs, note)."""
    response = _plain_fetch(COCONALA_REQUESTS_URL)
    cards = _select(response, "div.c-searchItem")
    jobs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for card in cards:
        job = _coconala_job_from_card(card)
        if not job or job["id"] in seen:
            continue
        seen.add(job["id"])
        jobs.append(job)
        if len(jobs) >= min(limit, 60):
            break
    if not jobs:
        body = (_text(response) or "").lower()
        if any(sig in body for sig in ("cloudflare", "just a moment", "captcha")):
            return [], "ココナラの公開依頼ページが一時的にアクセス制限されました（公開取得のみ・回避はしません）。"
        return [], "ココナラの公開依頼が0件、または公開ページ構造が変わった可能性があります。"
    return jobs[:limit], None


# --------------------------------------------------------------------------- #
# ランサーズ (lancers) — public work search: https://www.lancers.jp/work/search
# Each job: https://www.lancers.jp/work/detail/<id>  (viewable without login)
# --------------------------------------------------------------------------- #
LANCERS_BASE_URL = "https://www.lancers.jp"
LANCERS_SEARCH_URL = f"{LANCERS_BASE_URL}/work/search"
_LANCERS_ID_RE = re.compile(r"/work/detail/(\d+)")
_LANCERS_REWARD_RE = re.compile(r"(プロジェクト|コンペ|タスク|時間単価)")
# Leading list badges that are NOT part of the title.
_LANCERS_BADGES = {
    "NEW", "急募", "PR", "注目", "限定公開", "当選保証", "おすすめ",
    "認定", "認定ランサー", "本人確認", "再", "2回目", "募集終了",
}


def _lancers_clean_title(text: str) -> str:
    tokens = text.split()
    while tokens and (tokens[0] in _LANCERS_BADGES or re.fullmatch(r"\d+回目", tokens[0])):
        tokens.pop(0)
    return " ".join(tokens).strip() or text.strip()


def _lancers_reward(body: str) -> tuple[str, str, int | None]:
    m = _LANCERS_REWARD_RE.search(body)
    if not m:
        return "不明", "", None
    rtype = m.group(1)
    tail = body[m.end():]
    stop = re.search(r"(本人確認|募集期間|当選者数|提案数|発注|/|ランサーズチェック)", tail)
    region = tail[: stop.start()] if stop else tail[:60]
    budget = _yen_floor(region)
    compact = re.sub(r"\s+", "", region)
    budget_raw = f"{rtype} {compact}"[:40]
    return rtype, budget_raw, budget


# Footer noise tokens that must never be mistaken for a client name.
_LANCERS_NOT_CLIENT = {"件", "人", "評価", "/", "発注", "募集人数", "当選者数"}


def _lancers_client(body: str) -> str:
    """Best-effort client/poster name. The name follows '募集人数 N 人 <NAME>';
    fall back to the token before '発注 N' (rejecting footer-noise tokens).
    Returns '' for private (限定公開) jobs that hide the client."""
    m = re.search(r"募集人数\s*\d+\s*人\s*([^\s]+)", body)
    if m and m.group(1) not in _LANCERS_NOT_CLIENT:
        return m.group(1).strip()
    m = re.search(r"([^\s]+)\s*発注\s*\d+", body)
    if m and m.group(1) not in _LANCERS_NOT_CLIENT:
        return m.group(1).strip()
    return ""


def _lancers_job_from_card(card: Any) -> dict[str, Any] | None:
    href = ""
    title = ""
    for anchor in _select(card, "a[href]"):
        h = _href(anchor)
        if _LANCERS_ID_RE.search(h):
            href = h
            title = _lancers_clean_title(_text(anchor))
            break
    id_match = _LANCERS_ID_RE.search(href)
    if not id_match:
        return None
    raw_id = id_match.group(1)
    url = href if href.startswith("http") else f"{LANCERS_BASE_URL}{href}"
    body = _text(card)
    if not title:
        title = _lancers_clean_title(body.split("/")[0][:80])
    reward_type, budget_raw, budget = _lancers_reward(body)
    apps_match = re.search(r"提案数\s*(\d+)", body)
    if not title:
        return None
    return {
        "id": f"lancers-{raw_id}",
        "title": title,
        "url": url,
        "reward_type": reward_type,
        "budget": budget,
        "budget_raw": budget_raw,
        "deadline": "",  # listing exposes 募集期間(日数) only, not an absolute date
        "client": _lancers_client(body),
        "applications": int(apps_match.group(1)) if apps_match else None,
        "description": body[:1200],
        "posted_at": "unknown",
        "source": "lancers_live",
        "platform": "lancers",
    }


def fetch_lancers_jobs(limit: int = 20) -> tuple[list[dict[str, Any]], str | None]:
    """Fetch REAL public ランサーズ jobs (no login). Returns (jobs, note)."""
    response = _plain_fetch(LANCERS_SEARCH_URL)
    cards = _select(response, "div.p-search-job-media__content-right")
    jobs: list[dict[str, Any]] = []
    seen: set[str] = set()
    for card in cards:
        job = _lancers_job_from_card(card)
        if not job or job["id"] in seen:
            continue
        seen.add(job["id"])
        jobs.append(job)
        if len(jobs) >= min(limit, 60):
            break
    if not jobs:
        body = (_text(response) or "").lower()
        if any(sig in body for sig in ("cloudflare", "just a moment", "captcha")):
            return [], "ランサーズの公開検索ページが一時的にアクセス制限されました（公開取得のみ・回避はしません）。"
        return [], "ランサーズの公開案件が0件、または公開ページ構造が変わった可能性があります。"
    return jobs[:limit], None


# --------------------------------------------------------------------------- #
# Upwork — public job search. Upwork gates job listings behind login and a
# strong Cloudflare anti-bot challenge ("Enable JavaScript and cookies").
# We attempt a PLAIN public fetch (no evasion). When it is blocked / login-
# gated (the expected case), we honestly return [] + a note. We NEVER evade.
# --------------------------------------------------------------------------- #
UPWORK_BASE_URL = "https://www.upwork.com"
UPWORK_SEARCH_URL = f"{UPWORK_BASE_URL}/nx/search/jobs/"
_UPWORK_ID_RE = re.compile(r"/jobs/[~\w][\w-]+")
_UPWORK_BLOCK_NOTE = (
    "Upwork は公開求人をログイン＋Cloudflare 検証の背後に置いており、"
    "通常の公開取得ではブロックされます（回避はしません）。ログインや"
    "ステルス無しでは取得できないため0件で正直に返しています。"
)


def fetch_upwork_jobs(limit: int = 20) -> tuple[list[dict[str, Any]], str | None]:
    """Attempt a PLAIN public Upwork fetch. Expected to be blocked (anti-bot /
    login). On block/empty -> [] + honest note. NO login / NO stealth / NO
    evasion is ever attempted."""
    try:
        response = _plain_fetch(UPWORK_SEARCH_URL)
    except Exception as exc:  # noqa: BLE001 — honest soft failure, never fabricate
        return [], f"{_UPWORK_BLOCK_NOTE}（取得試行エラー: {type(exc).__name__}）"
    status = getattr(response, "status", None)
    body = (_text(response) or "").lower()
    blocked = (
        (isinstance(status, int) and status >= 400)
        or any(sig in body for sig in ("cloudflare", "just a moment", "enable javascript", "captcha"))
    )
    jobs: list[dict[str, Any]] = []
    seen: set[str] = set()
    if not blocked:
        for anchor in _select(response, "a[href]"):
            h = _href(anchor)
            m = _UPWORK_ID_RE.search(h)
            title = _text(anchor)
            if not m or not title:
                continue
            slug = m.group(0).rsplit("/jobs/", 1)[-1]
            job_id = f"upwork-{slug}"
            if job_id in seen:
                continue
            seen.add(job_id)
            url = h if h.startswith("http") else f"{UPWORK_BASE_URL}{h}"
            jobs.append({
                "id": job_id,
                "title": title,
                "url": url,
                "reward_type": "不明",
                "budget": None,
                "budget_raw": "",
                "deadline": "",
                "client": "",
                "applications": None,
                "description": _text(anchor)[:1200],
                "posted_at": "unknown",
                "source": "upwork_live",
                "platform": "upwork",
            })
            if len(jobs) >= min(limit, 60):
                break
    if not jobs:
        return [], _UPWORK_BLOCK_NOTE
    return jobs[:limit], None


# --------------------------------------------------------------------------- #
# Registry — server.py dispatches selected platforms through this map.
# (CrowdWorks keeps its own entry point in job_scraper.fetch_live_jobs.)
# --------------------------------------------------------------------------- #
PLATFORM_FETCHERS = {
    "coconala": fetch_coconala_jobs,
    "lancers": fetch_lancers_jobs,
    "upwork": fetch_upwork_jobs,
}


def fetch_platform_jobs(platform: str, limit: int = 20) -> tuple[list[dict[str, Any]], str | None]:
    """Dispatch to a non-CrowdWorks platform fetcher. Returns (jobs, note).
    Unknown platform -> ([], note). Never raises (honest soft failure)."""
    fetcher = PLATFORM_FETCHERS.get(platform)
    if fetcher is None:
        return [], f"未対応のプラットフォームです: {platform}"
    try:
        return fetcher(limit=limit)
    except Exception as exc:  # noqa: BLE001 — one platform must not break the merge
        print(f"[{platform}] fetch failed: {exc!r}", file=sys.stderr)
        return [], f"{platform} の公開案件取得に失敗しました（{type(exc).__name__}）。"
