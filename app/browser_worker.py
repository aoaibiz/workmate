"""Browser session helper — REFERENCE STUB (offline no-op).

WorkMate's public data fetch (see ``pool_fetch`` / ``multi_platform_scraper``)
is anonymous and needs NO browser session. A browser session is only relevant if
YOU choose to add an authenticated, human-driven flow on a platform that requires
login — and if so, the human performs the login themselves (no stealth, no
credential handling by the tool, no ToS evasion).

This open-source release ships an offline no-op so the harness imports and runs
without a real browser. Implement your own human-login flow here if you need one.
"""
from __future__ import annotations

import os
from typing import Any


def prepare_browser_session() -> dict[str, Any]:
    """Offline no-op session descriptor. No browser is launched, no credentials
    are ever visible to the tool."""
    return {
        "component": "browser_worker",
        "phase": "sample",
        "mode": "offline_noop",
        "credentials_visible_to_ai": False,
    }


def _gui_state() -> dict[str, Any]:
    return {
        "display": os.environ.get("DISPLAY"),
        "wayland_display": os.environ.get("WAYLAND_DISPLAY"),
    }
