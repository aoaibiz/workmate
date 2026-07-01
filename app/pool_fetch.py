"""Multi-page PUBLIC-board pooling on top of the existing single-page fetchers.

This helper grows the candidate POOL by fetching ADDITIONAL public listing pages
(page 2, 3, …) for the boards that expose anonymous paging, then handing the
extra jobs back to ``server.py`` to merge/dedupe with page 1. It REUSES the v2
parse functions verbatim (``job_scraper.parse_cloudworks_jobs`` and
``multi_platform_scraper``'s card parsers) — it does NOT modify them.

SAFETY FLOOR (absolute — identical to the existing single-page fetchers):
- PUBLIC listings ONLY. No login, no credentials, no cookies, no profile_dir.
- Plain headless scrapling ``DynamicFetcher`` via ``multi_platform_scraper._plain_fetch``
  (NOT StealthyFetcher): no stealth, no CAPTCHA solving, no fingerprint / 2FA /
  rate-limit evasion. ``google_search=False``.
- Per-page SOFT-FAIL is the CALLER's contract: ``fetch_page`` may raise on a
  network/fetch error and the caller keeps every earlier page. Jobs are NEVER
  fabricated — a platform that can't be paged anonymously simply isn't paged
  (``supports_paging`` returns False) and we note it honestly upstream.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlencode

import job_scraper as cw
import multi_platform_scraper as mps

# Page query param per platform's PUBLIC board. CrowdWorks / ココナラ / ランサーズ
# all accept ``?page=N`` on their public listing pages (no login). Upwork gates
# listings behind login + Cloudflare, so it is intentionally absent here ->
# ``supports_paging("upwork")`` is False (we never evade; page 1 only + note).
_PAGE_CONFIG: dict[str, tuple[str, str]] = {
    "crowdworks": (cw.CLOUDWORKS_JOBS_URL, "page"),
    "coconala": (mps.COCONALA_REQUESTS_URL, "page"),
    "lancers": (mps.LANCERS_SEARCH_URL, "page"),
}

# Public KEYWORD-SEARCH config per platform: (search_base, keyword_param, page_param).
# These let us pull RELEVANT jobs from across the WHOLE board (not just page 1 of
# the mostly-irrelevant board) by querying each platform's PUBLIC search with the
# member's own skill keywords — anonymous, no login. Each URL + param was verified
# (2026-06-30) to return relevant jobs that the existing card parsers handle:
#   crowdworks: /public/jobs/search?search[keywords]=<kw>&page=N  (parse_cloudworks_jobs)
#   coconala:   /requests?keyword=<kw>&page=N                     (div.c-searchItem)
#                 NOTE: /requests/search?keyword= returns 0 — the working public
#                 keyword search is the /requests board URL with ?keyword=.
#   lancers:    /work/search?keyword=<kw>&page=N                  (p-search-job-media__content-right)
# Upwork is intentionally absent (login + Cloudflare gate; we never evade) ->
# ``supports_search("upwork")`` is False (board page 1 only + an honest note).
_SEARCH_CONFIG: dict[str, tuple[str, str, str]] = {
    "crowdworks": (f"{cw.CLOUDWORKS_BASE_URL}/public/jobs/search", "search[keywords]", "page"),
    "coconala": (mps.COCONALA_REQUESTS_URL, "keyword", "page"),
    "lancers": (mps.LANCERS_SEARCH_URL, "keyword", "page"),
}


def supports_paging(platform: str) -> bool:
    """True only for platforms whose PUBLIC board can be paged anonymously."""
    return platform in _PAGE_CONFIG


def supports_search(platform: str) -> bool:
    """True only for platforms whose PUBLIC board exposes anonymous keyword search."""
    return platform in _SEARCH_CONFIG


def _page_url(base: str, page: int, param: str) -> str:
    if page <= 1:
        return base
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}{param}={page}"


# A fetch that returns 0 cards is AMBIGUOUS: a genuinely-empty result vs a
# Cloudflare/CAPTCHA/JS challenge page. We must NOT silently report "0件" for a
# blocked page (honesty floor) — so when 0 cards parse AND the page looks like a
# challenge, we RAISE; the caller soft-fails and surfaces an HONEST note. We do
# NOT evade the block (no stealth/solver) — we just report it truthfully.
_BLOCK_SIGNALS = (
    "just a moment", "cloudflare", "captcha", "enable javascript",
    "checking your browser", "attention required", "cf-challenge",
    "access denied", "ddos protection",
)


def _response_text(response: Any) -> str:
    """Best-effort raw text of a scrapling fetch result, for block detection."""
    for attr in ("html_content", "body", "text"):
        val = getattr(response, attr, None)
        if isinstance(val, str) and val:
            return val
    try:
        return str(response)
    except Exception:  # noqa: BLE001
        return ""


def _raise_if_blocked(platform: str, response: Any, jobs: list) -> None:
    """When 0 cards parsed, raise on a challenge/CAPTCHA page so the caller notes
    it honestly (never silently treat a blocked page as an empty result)."""
    if jobs:
        return
    text = _response_text(response).lower()
    if any(sig in text for sig in _BLOCK_SIGNALS):
        raise RuntimeError(f"{platform}: public page blocked (challenge/captcha) — not evaded")


def _parse_page(platform: str, response: Any) -> list[dict]:
    """Parse one fetched listing page with the SAME v2 parsers as page 1."""
    jobs: list[dict] = []
    if platform == "crowdworks":
        jobs = cw.parse_cloudworks_jobs(response, limit=60)
    elif platform == "coconala":
        for card in mps._select(response, "div.c-searchItem"):
            job = mps._coconala_job_from_card(card)
            if job:
                jobs.append(job)
    elif platform == "lancers":
        for card in mps._select(response, "div.p-search-job-media__content-right"):
            job = mps._lancers_job_from_card(card)
            if job:
                jobs.append(job)
    for job in jobs:
        job.setdefault("platform", platform)
    return jobs


def fetch_page(platform: str, page: int) -> list[dict]:
    """Fetch + parse ONE PUBLIC listing page (anonymous, plain headless — no
    login / cookies / stealth / evasion). Returns the parsed jobs for that page.

    May RAISE on a network/fetch error: the caller MUST soft-fail (keep the
    pages already fetched + note it honestly). Returns ``[]`` for an unknown /
    non-pageable platform.
    """
    cfg = _PAGE_CONFIG.get(platform)
    if cfg is None:
        return []
    base, param = cfg
    url = _page_url(base, page, param)
    response = mps._plain_fetch(url)  # plain DynamicFetcher — same safety posture
    jobs = _parse_page(platform, response)
    _raise_if_blocked(platform, response, jobs)  # 0 cards + challenge page -> raise (honest note)
    return jobs


def _search_url(platform: str, keyword: str, page: int) -> str:
    """Build a PUBLIC keyword-search URL (params properly URL-encoded so Japanese
    keywords like 'ライティング' and bracketed param names work)."""
    base, kw_param, page_param = _SEARCH_CONFIG[platform]
    params: list[tuple[str, str]] = [(kw_param, keyword)]
    if page > 1:
        params.append((page_param, str(page)))
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}{urlencode(params)}"


def fetch_search_page(platform: str, keyword: str, page: int = 1) -> list[dict]:
    """Fetch + parse ONE PUBLIC keyword-search results page (anonymous, plain
    headless — no login / cookies / stealth / evasion). REUSES the SAME v2 card
    parsers as the board fetch, so a search result is shaped identically to a
    board job.

    May RAISE on a network/fetch error: the caller MUST soft-fail (keep the
    other pages/keywords + note it honestly). Returns ``[]`` for an unknown /
    non-searchable platform or an empty keyword (never fabricates jobs).
    """
    if platform not in _SEARCH_CONFIG:
        return []
    keyword = (keyword or "").strip()
    if not keyword:
        return []
    url = _search_url(platform, keyword, page)
    response = mps._plain_fetch(url)  # plain DynamicFetcher — same safety posture
    jobs = _parse_page(platform, response)
    _raise_if_blocked(platform, response, jobs)  # 0 cards + challenge page -> raise (honest note)
    return jobs
