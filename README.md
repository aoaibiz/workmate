# WorkMate

An open-source **assistant harness** for freelancers who bid on public
crowdsourcing job boards. WorkMate fetches **public** job listings, matches them
to your profile, and prepares **draft** proposals/replies — but a human always
reviews and sends. It never auto-applies.

> This is the harness + UI. The scoring/proposal "edge" ships as neutral
> reference stubs — plug in your own (see [Reference stubs](#reference-stubs)).

## Safety posture (non-negotiable)

- **Public listings only.** Anonymous HTTP fetch of public board pages. No login,
  no cookies, no credentials, no profile directory used for fetching.
- **No ToS bypass.** No stealth, no CAPTCHA solving, no fingerprinting, no
  rate-limit evasion. If a page returns a CAPTCHA / challenge, WorkMate reports
  "blocked — not evaded" instead of working around it.
- **Human in the loop.** Every proposal / reply / deliverable is created
  `PENDING` and requires explicit human approval before anything is sent.
- **You own your keys.** All secrets (session token, OAuth, notification webhook)
  come from environment variables — none are committed.

## Architecture

```
profile text ─▶ make_profile ─▶ scorer ─▶ ranked matches
                                    │
public boards ─▶ (multi_platform_scraper / pool_fetch) ─▶ jobs
                                    ▼
                proposal / reply / deliverable drafts  (all PENDING)
                                    ▼
                     human approval  ─▶  dispatch (optional webhook)
```

- `app/` — pure logic: profile building, public fetchers, scoring, drafting,
  an approval gate, and an evidence ledger.
- `webapp/server.py` — a dependency-light HTTP server (accounts, sessions,
  the job/draft API, static hosting).
- `webapp/static/` — the single-page UI.

## Quick start

The web app has per-account login: the job/draft APIs require a logged-in
session. For local development the simplest login is email/password.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

export CW_AUTH_MODE=email      # simplest for local dev (default is 'discord')
export CW_COOKIE_SECURE=0      # allow cookies over http://localhost

python -m webapp.server        # serves on 127.0.0.1:8799 by default
```

Open the printed URL, register an account (新規登録), then log in. On first
login the app asks for a **Discord webhook URL** (where contract-won
notifications are sent) before the cockpit opens — create one in your Discord
channel settings → 連携サービス → ウェブフック. The scoring and drafting stubs
then run against public fetch / sample data.

Prefer no web server? The pipeline runs standalone against the bundled sample
data:

```bash
python -m app.pipeline         # uses sample/sample_jobs.json + sample/member_profile.json
```

### Tests

The test suite uses the standard library only (no extra dependencies):

```bash
python -m unittest discover -s tests -v
```

### Configuration (environment variables)

| Var | Purpose |
|-----|---------|
| `CW_AUTH_MODE` | `discord` (default) / `email` / `both` — which login the UI offers. Use `email` for local dev without a Discord app. |
| `CW_DISCORD_CLIENT_ID` / `_SECRET` / `_REDIRECT_URI` | Discord OAuth (when `CW_AUTH_MODE` includes discord) |
| `CW_COOKIE_SECURE` | `0` for http://localhost; default `1` (Secure cookies over https) |
| `CW_WEBAPP_TOKEN` | Optional **outer** access-key gate for public exposure. When set, open the app once with `?key=<token>` (a cookie is then remembered). Independent of the per-account login above. |
| `CW_DEFAULT_DISPATCH_MENTION` | Optional numeric id to @-mention on contract-won |
| `CW_DATA_DIR` | Where per-account state is stored (default `./data`) |

## Reference stubs

To keep this release focused on the harness, the following ship as neutral,
interface-preserving reference implementations. Replace them with your own:

- `app/scorer.py` — job↔profile fit scoring (simple keyword overlap here).
- `app/proposal_draft.py`, `app/reply_draft.py`, `app/deliverable_draft.py` —
  draft generation (plain templates here).
- `app/browser_worker.py` — offline no-op. Only relevant if you add your own
  **human-driven** login flow for a platform that requires it.

The public fetchers (`app/multi_platform_scraper.py`, `app/pool_fetch.py`,
`app/job_scraper.py`) are complete and enforce the safety posture above.

## License

MIT — see [LICENSE](LICENSE).
