# CHANGELOG: Trigger Engine

Newest entries at the top. See HANDOFF.md for the entry format and logging rules.

## 2026-12-07: Published to GitHub
**Type:** config
**What changed:** project pushed to https://github.com/calaxerGIT/trigger-engine (private, `main`); added `.gitignore` (databases, `.gui_token`, `*.jsonl`, `__pycache__`, `.env`)
**Why:** version control and an easier handoff between chats
**Methodology impact:** none. From now on, record changes as commits plus a CHANGELOG entry.
**Results:** n/a
**Open questions:** none

## 2026-12-07: Phone support (remote dashboard + Android)
**Type:** code
**What changed:**
- `gui.py`: `--remote` / `--host` / `--token` / `--new-token`; token login (once-per-device cookie); Host-header check in local mode; LAN link printed at startup; web app manifest + icon; Termux browser opening
- `gui.html`: phone layout (cards, touch controls, 60-second touch chart, safe-area padding), Add to Home Screen meta tags, polling paused while hidden
- New `start-android.sh`
**Why:** to run and monitor the engine from a phone
**Methodology impact:** none to polling or caching. Security model: the dashboard requires the token whenever it's reachable beyond localhost.
**Results:** 401 without a cookie, wrong token or wrong Host; 303 + cookie for the right token; 200 after login. The 390px phone view has no horizontal overflow and no console errors.
**Open questions:** phone push notifications for alerts (ntfy/Pushover action); HTTPS for internet exposure

## 2026-12-07: Live test dashboard (GUI)
**Type:** code
**What changed:**
- New `gui.py` (backend + JSON API) and `gui.html` (dashboard page)
- `trigger_engine.py` gained a live API: `on_event` hook, `last` poll info, `add_source` / `remove_source` / `poll_now` / `push`, and `start()` / `shutdown()` (`run()` now uses them)
- `Job` now carries `gen`, so stale queued jobs are skipped after edits
- `fetcher.py` gained `entries()`, `clear()` and `reset_stats()`
**Why:** to test the engine on live inputs and tune variables without restarting
**Methodology impact:** none to the decision logic. Settings can now change at runtime: freshness, backoff and gap changes affect the next fetch; `workers` applies on restart.
**Results:** local mock: 3 correct alerts, 51–59% of network requests avoided, learned change gap of about 5 s matching the real rhythm, no UI console errors
**Open questions:** no dashboard auth (localhost only); possible additions are charts per source and a historical timeline of value changes

## 2026-12-07: Fix: per-source change detection on shared URLs
**Type:** fix + methodology
**What changed:** `Engine.poll` now compares the fetched `body_hash` against `source_state.body_hash` (new column, auto-migrated) instead of the fetcher's `Result.changed`
**Why:** `Result.changed` is per URL. When two sources watch one URL, the first to fetch new content sees `changed=True`, and the second gets a cache hit with `changed=False` and never parses the new content. It would have silently missed changes. Found while building the GUI; the v2 test didn't catch it because the shared URL never changed.
**Methodology impact:**
- Old: skip parsing when the fetcher says the URL's body is unchanged
- New: skip parsing when the body equals the one *this source* last parsed
- Cache sharing between sources is now safe
**Results:** shared-URL sources (`temp_a/b/c/d`) all parse correctly; v2 numbers otherwise unchanged
**Open questions:** none

## 2026-12-07: Handoff package and change log
**Type:** methodology
**What changed:** added HANDOFF.md (current-state overview plus instructions for future chats) and this CHANGELOG.md
**Why:** to carry the project between chats without losing context
**Methodology impact:** none to the code. Process change: every code or methodology change must now be logged here.
**Results:** n/a
**Open questions:** none

## 2026-12-07: Polling rebuilt around a multi-layer cache (v2)
**Type:** code + methodology
**What changed:** new `fetcher.py` (Fetcher, Pool, ChangeRate). `trigger_engine.py` now calls `Fetcher.fetch()` instead of urllib. HTTP validators moved out of `source_state` (the table is now `name, hash, value, sched`). Added `[cache]` config section. Mock site and test config expanded.
**Why:** the owner chose to focus on polling technology and a strong caching system
**Methodology impact:**
- Old: one urllib request per poll, ETag/Last-Modified kept per source, fixed backoff schedule (×1.5 on no change, reset to min on change)
- New fetch order: single-flight, memory LRU, SQLite with content-addressed compressed bodies, freshness (Cache-Control / Expires / heuristic, clamped by `max_trust`, plus `share_window`), conditional revalidation, body-hash skip, then negative cache (exponential backoff with jitter, Retry-After, stale-if-error)
- Validators are now per **URL**, not per source, so triggers on the same URL share the cache
- Transport: keep-alive pool, gzip/deflate, per-host gap
- Schedule: an EWMA of real change gaps × `poll_fraction` (0.25), clamped, never before `fresh_until`, ±10% jitter; persisted across restarts
- Parsing is skipped when the body bytes haven't changed
**Results:** 9 triggers, ~22 s: 105 fetches led to 49 network requests (53% avoided); 16 × 304; 47/49 connections reused; about 6 KB downloaded vs about 40 KB saved. A restart inside max-age needed 0 network requests.
**Open questions:** `Vary` is ignored; no stale-while-revalidate; untested on real sites

## 2026-12-07: Initial trigger engine (v1)
**Type:** code + methodology
**What changed:** created `trigger_engine.py` (stdlib only) with webhook push, conditional GET polling, adaptive intervals, noise-stripping change detection, item dedupe, rules, optional batched AI (small-model filter + big-model summary, cached), idempotent actions, and funnel stats
**Why:** to build the efficient "AI trigger" funnel discussed in chat: push over poll, cheap filters before the model, batching
**Methodology impact:** baseline design: each stage is cheaper than the next and drops most events; the first run only records a baseline
**Results:** local mock: 29 polls, 6 × 304, 4 correct alerts, 0 model calls needed
**Open questions:** superseded by v2 for polling and caching
