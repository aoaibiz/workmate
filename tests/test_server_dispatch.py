# Tests for the contract-won dispatch helpers in webapp/server.py:
#   - _discord_webhook_payload: mention id is OPTIONAL — an empty id must NOT
#     produce a malformed `<@>` content prefix or `allowed_mentions.users: [""]`.
#   - _acceptable_webhook: only a COMPLETE Discord webhook URL
#     (/api/webhooks/{numeric id}/{token}, no extra path segment) is accepted.
#
# Run from the repo root:  python3 -m unittest discover -s tests -v
# (stdlib only — no extra test dependencies)

import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from webapp.server import _acceptable_webhook, _discord_webhook_payload  # noqa: E402


def _ctx() -> dict:
    """A representative contract-won context (shape used by _fire_decision_webhook)."""
    return {
        "id": "job-1",
        "title": "テスト案件",
        "platform": "crowdworks",
        "url": "https://example.com/job/1",
        "client": "テストクライアント",
        "budget": "50,000円",
        "deadline": "2026-07-31",
        "deliverable_hint": "記事",
        "proposal_draft": "提案ドラフト本文",
        "ts": "2026-07-02T00:00:00+09:00",
    }


class DiscordWebhookPayloadMentionTests(unittest.TestCase):
    """Payload shape with and without a configured mention id."""

    def test_empty_mention_omits_prefix_and_users_array(self):
        payload = _discord_webhook_payload(_ctx(), "")
        # No malformed `<@>` (or any `<@…>`) prefix when no mention is configured.
        self.assertNotIn("<@", payload["content"])
        self.assertTrue(payload["content"].startswith("🔔 契約成立"))
        # allowed_mentions must be exactly {"parse": []} — no `users` key at all
        # (Discord rejects/ignores `users: [""]`, and nothing should be pingable).
        self.assertEqual(payload["allowed_mentions"], {"parse": []})
        self.assertNotIn("users", payload["allowed_mentions"])
        # The machine-readable fulfill marker must still be present.
        self.assertIn("[WORKMATE_FULFILL v1]", payload["content"])

    def test_nonempty_mention_keeps_prefix_and_pinned_users(self):
        payload = _discord_webhook_payload(_ctx(), "123456789012345678")
        self.assertTrue(payload["content"].startswith("<@123456789012345678> "))
        self.assertEqual(
            payload["allowed_mentions"],
            {"parse": [], "users": ["123456789012345678"]},
        )
        self.assertIn("[WORKMATE_FULFILL v1]", payload["content"])


class AcceptableWebhookShapeTests(unittest.TestCase):
    """Server-side webhook allow-list: full /api/webhooks/{id}/{token} required."""

    def test_rejects_incomplete_or_overlong_paths(self):
        for url in (
            "https://discord.com/api/webhooks/",           # no id/token
            "https://discord.com/api/webhooks/123",        # id only, no token
            "https://discord.com/api/webhooks/123/abc/extra",  # extra path segment
            "https://discord.com/api/webhooks/123/abc/",   # trailing empty segment
            "https://discord.com/api/webhooks/notanid/abc",  # non-numeric id
            "https://discord.com/api/webhooks/123/",       # empty token
        ):
            with self.subTest(url=url):
                self.assertFalse(_acceptable_webhook(url))

    def test_accepts_complete_discord_webhook(self):
        for url in (
            "https://discord.com/api/webhooks/123456789012345678/AbC_dEf-123",
            "https://discordapp.com/api/webhooks/123456789012345678/AbC_dEf-123",
        ):
            with self.subTest(url=url):
                self.assertTrue(_acceptable_webhook(url))

    def test_still_rejects_non_discord_and_ssrf_shapes(self):
        # Regression guard: the tightened path check must not loosen the
        # existing https/host/userinfo/port rejections.
        for url in (
            "http://discord.com/api/webhooks/123/abc",          # cleartext
            "https://evil.com/api/webhooks/123/abc",            # other host
            "https://discord.com@evil.com/api/webhooks/123/abc",  # userinfo trick
            "https://discord.com:1234/api/webhooks/123/abc",    # explicit port
        ):
            with self.subTest(url=url):
                self.assertFalse(_acceptable_webhook(url))


if __name__ == "__main__":
    unittest.main()
