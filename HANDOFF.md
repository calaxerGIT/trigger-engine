# HANDOFF: Trigger Engine with Cached Polling

Paste or attach this file in a new chat to pick up where the last one left off.

## Instructions for the next chat (read first)

Keep a running record of every change in **`CHANGELOG.md`** (in this folder):

1. **Before starting work,** read `CHANGELOG.md` so you know what has already been tried, changed or ruled out.
2. **After every change to the code or the methodology,** add an entry at the top of `CHANGELOG.md` before handing anything back. Use this format:
   ```
   ## YYYY-MM-DD: short title
   **Type:** code | methodology | config | test | fix
   **What changed:** files and functions touched, in plain words
   **Why:** the problem or goal behind it
   **Methodology impact:** how caching, polling, scheduling or change detection now behaves differently (or "none")
   **Results:** test numbers before and after, if measured
   **Open questions:** anything unresolved or worth revisiting
   ```
3. **"Methodology" means how the system decides things.** Examples: cache layers and their order, freshness and trust rules, backoff math, the scheduling formula, what counts as a "real" change, and rule logic. Log these changes even when the code change is small, and say what the old behavior was.
4. **Also update this HANDOFF.md** when the architecture, the file list, the test results or the limitations change. The handoff describes the current state; the changelog records the history.
5. **When repackaging,** put `HANDOFF.md`, `CHANGELOG.md` and all code back into the same zip.

## What this is

A trigger system that watches the internet (web pages, RSS feeds, JSON APIs, incoming webhooks) and fires actions when something *meaningful* changes. The main design goal is **efficiency**: send as few network requests and AI calls as possible. The owner's focus is the **polling technology and the caching system**.

- Language: Python 3.11+, **standard library only** (no pip installs)
- Status: working; tested end to end against a local mock site, **not yet against real websites**
- Built: December 2026
- **Repository:** https://github.com/calaxerGIT/trigger-engine (private, branch `main`). In a new chat, attach this repo or the zip; commit changes there along with a CHANGELOG entry.

## Files

| File | Role |
|---|---|
| `fetcher.py` | **Core.** Polling transport and the multi-layer HTTP cache, plus the `ChangeRate` learned scheduler. Can be used on its own. |
| `trigger_engine.py` | Engine: scheduler (heap + worker threads), extraction, change detection, rules, optional AI step, actions, webhook listener, stats |
| `gui.py` | Live test dashboard backend: wraps `Engine`, JSON API on 127.0.0.1:8800, live settings, test fetch, TOML export/import |
| `gui.html` | Dashboard page (vanilla JS, no build step); polls `/api/state` every second |
| `start-android.sh` | Termux launcher for Android (wake lock + `gui.py`) |
| `README.md` | User-facing usage and config reference, including phone setup |
| `HANDOFF.md` | This file: current state + instructions for future chats |
| `CHANGELOG.md` | Running log of code and methodology changes (newest first) |
| `test/mock_site.py` | Local fake site; each endpoint exercises one cache behavior |
| `test/test_config.toml` | Config that drives every source type and cache path |

## Architecture (the pipeline)

```
push (webhook) ─┐
                ├─> extract -> change detect -> rules -> batch -> [AI] -> actions
poll (fetcher) ─┘
```

Each stage is cheaper than the next and drops most of its input.

### fetcher.py: how `Fetcher.fetch(url, min_fresh=, force=)` answers

1. **Single-flight (L0):** concurrent calls for the same URL wait on one in-flight fetch (`inflight` dict + `threading.Event`).
2. **Backoff check:** if `entry.blocked_until` is in the future, return the stale body with no network.
3. **Freshness:** `fresh_until = max(server freshness, fetched_at + min_fresh)`. If still fresh, serve from L1 or L2.
   - Server freshness follows RFC 9111: `s-maxage` / `max-age` minus `Age`, then `Expires − Date`, then the heuristic of 10% of the Last-Modified age (capped by `heuristic_cap`). `no-store` / `no-cache` give 0.
   - Always clamped to `max_trust`, so a long max-age can't blind a trigger.
   - `min_fresh` (from `share_window`) lets several triggers on one URL share one fetch.
4. **Conditional request:** `If-None-Match` / `If-Modified-Since`. A 304 refreshes the entry and returns the cached body with `changed=False`.
5. **200 response:** decompress (gzip/deflate) and SHA-256 the body. If the hash matches the previous one, `changed=False` and the engine skips parsing.
6. **Errors:** exponential backoff `base·2^(n−1)` with ±20% jitter, capped at `backoff_max`. 429/503 use `Retry-After` instead. The stale body is served when one exists.

**Storage**
- **L1:** `OrderedDict` LRU of `(Entry, body)`, bounded by bytes (`memory_mb`)
- **L2:** SQLite in WAL mode
  - `http_cache` holds one row per URL: validators, freshness, error/backoff state
  - `blobs` stores bodies zlib-compressed and keyed by SHA-256, so identical bodies across URLs are stored once
  - `prune()` drops rows older than 7 days and orphaned blobs; the engine calls it hourly
- **Transport:** `Pool` keeps keep-alive `http.client` connections per (scheme, host, port), retrying once on a stale socket. It falls back to `urllib` when an environment proxy applies to the host. A per-host politeness gap is set by `per_host_min_gap`.

### ChangeRate (learned schedule)

- Keeps an EWMA of the gap between *real* changes. Noise-only changes don't count, because the engine passes in "the extracted value changed", not "the bytes changed".
- Next delay:
  - after a change: `ewma_gap × poll_fraction` (default 0.25, about 4 polls per expected change)
  - with no change: `interval × backoff`, capped at `2 × ewma_gap × fraction`
- Clamped to `[min_interval, max_interval]`, never earlier than `fresh_until`, with ±10% jitter.
- Persisted as JSON in `source_state.sched`, so it survives restarts.

### trigger_engine.py

- `State` (SQLite `triggers.db`): `source_state(name, hash, value, sched)`, `seen_items` (feed item dedupe), `fired` (idempotent actions), `ai_cache`
- On the first run a source only records a baseline (`skip_existing = true`). Push sources always fire.
- Value sources (`html` regex, `json` path) normalize the value (strip timestamps and csrf/session tokens, collapse whitespace), hash it, and compare to the last hash.
- Item sources (`rss`, `json` with `items_path`, `push`) dedupe on a hash of the item id.
- Rules: `keyword_any`, `keyword_none`, `regex`, `below`, `above`, `drop_pct`, `rise_pct`
- AI (optional, off by default): per batch, one small-model filter call (`claude-haiku-5-5`, returns a JSON list of indexes) and one big-model summary call (`claude-sonnet-5-5`). Results are cached; if the filter fails, every event passes through.
- Actions: `print`, `file` (JSONL), `webhook` (POST JSON)
- Webhook listener: `POST /hook/<source>` with an optional `X-Trigger-Secret` header
- The stats print a "Cache / polling" report and a "Funnel" report at exit
- **Per-source change skip:** each source stores the `body_hash` it last parsed (`source_state.body_hash`) and skips parsing only when the new body matches *its own* last one. It does not use the fetcher's per-URL `changed` flag, which would hide changes from a second source sharing a URL.
- **Live API (used by the GUI):**
  - `on_event(kind, data)` hook: kinds are `poll`, `fire`, `push`
  - `last[name]`: latest poll info plus `next_due`
  - `add_source(src, reset_state)`, `remove_source`, `poll_now`, `push(name, body)`, `start()`, `shutdown(close)`
  - Queued jobs carry a per-source generation number (`gen`); bumping it invalidates stale jobs after an edit or a "poll now"

### gui.py

- `App` wraps one `Engine`. A 1-second sampler builds the chart series from fetcher stat deltas: `network` = network requests; `cache` = memory hits + disk hits + single-flight shares + backoff skips.
- `SETTINGS` maps each live variable to its config section, type and slider range; `set_setting` writes it straight onto the running `Fetcher` / `Engine` attributes. `workers` applies on the next Start.
- `test_source` = fetch (optionally `force`) + extract + rule check, without firing anything
- `/api/import` stops the engine and rebuilds it from TOML; `/api/export` writes the live config (the API key is never included)
- POST endpoints only accept `Content-Type: application/json` (a basic guard against cross-site form posts)
- **Access modes:**
  - **Local (default):** binds to 127.0.0.1 and rejects any `Host` header that isn't localhost (DNS-rebinding guard)
  - **`--remote`:** binds to 0.0.0.0 and requires a token. `/?token=X` sets an HttpOnly, SameSite=Strict cookie `te_token` (1 year) and redirects to `/`. All other routes need the cookie (constant-time compare), except `/manifest.json` and `/icon.svg`. The token is persisted in `.gui_token` (mode 600); `--new-token` rotates it. **Never package `.gui_token`.**
- **Phone support:** responsive CSS under 700px (source rows become cards, 2-column stats, 16px inputs so iOS doesn't zoom, header buttons scroll sideways), a 60-second chart with a touch tooltip on narrow screens, a web app manifest + SVG icon for Add to Home Screen, and polling pauses while the tab is hidden (saves battery)
- **Android:** `start-android.sh` runs it in Termux with `termux-wake-lock`; `gui.py` opens the browser with `termux-open-url` when `TERMUX_VERSION` is set
- **iPhone:** can't host the engine (iOS suspends background apps), so it's dashboard-only via `--remote` from another machine; recommend Tailscale for away-from-home access

## Test results (local mock, 9 triggers, ~22 s)

- 105 `fetch()` calls led to 49 network requests: **53% avoided** (38 memory hits, 18 single-flight shares)
- 16 × 304 responses; 47 of 49 connections reused; about 6 KB downloaded vs about 40 KB saved
- 429 + Retry-After honored; three triggers on a slow URL shared their fetches
- A restart inside max-age gave **0 network requests** (5 disk hits, 1 backoff skip)
- Correct alerts: price drop over 10% (the 7.7% drop was ignored), 2 outage items (the "Sponsored" item was filtered out), and a webhook sent twice fired once

## Known limitations / ideas for next steps

- Not tested on real sites yet (the build workspace had no internet); the dashboard's Test fetch is the intended way to do this
- Remote mode is plain HTTP with a token cookie: fine on home Wi-Fi or Tailscale, but not for the open internet (it would need HTTPS via a reverse proxy)
- No push notifications to the phone yet. A `ntfy.sh` or Pushover action would be a natural next feature.
- No JavaScript rendering. Sites that need it would require Playwright or a site's hidden JSON API.
- No login or cookie handling. A per-source cookie jar or auth plugin is the natural next step.
- HTML extraction is regex-only; CSS selectors would need a parser (stdlib `html.parser` or lxml).
- `Vary` headers are ignored; the cache key is the URL only.
- No `stale-while-revalidate` (serve the stale copy now and refresh in the background); a good next feature.
- No per-domain concurrency cap beyond the politeness gap and the pool size.
- Possible upgrades: Redis as a shared L2 across machines, a metrics endpoint (Prometheus), smarter jitter that clusters polls per host, and HTTP/2 via an external library.

## Dashboard test (local mock, 9 triggers, ~25 s)

- 3 correct alerts fired; 51–59% of network requests avoided
- The learned change gap converged to about 5 s for the feed and the price page, matching the mock's real change rhythm
- Editing, adding and removing sources while running, live settings, poll now, test webhooks and export all worked; no console errors in dark or light mode

## Quick start

```
python3 test/mock_site.py 8765 &
python3 trigger_engine.py test/test_config.toml --duration 20
python3 trigger_engine.py config.toml          # real use (headless)
python3 gui.py config.toml                     # real use with the live dashboard
```
