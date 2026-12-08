#!/usr/bin/env python3
"""
trigger_engine.py - an efficient internet trigger system (stdlib only).

Funnel (each stage is cheaper than the next and drops most events):
  1. Push       : webhook listener (POST /hook/<source>) - no polling at all
  2. Smart poll : conditional GET (ETag / Last-Modified), adaptive intervals,
                  per-host rate limiting, one shared scheduler
  3. Change det.: extract only the field that matters, normalize, hash,
                  compare to last state; dedupe items by id
  4. Rules      : thresholds / keywords / regex - no AI needed
  5. AI (opt.)  : batched; small model filters, big model summarizes, cached
  6. Actions    : idempotent (each event fires once), print / file / webhook

Usage:
  python3 trigger_engine.py config.toml              # run forever
  python3 trigger_engine.py config.toml --duration 60
  python3 trigger_engine.py config.toml --once       # single pass, then exit
"""
from __future__ import annotations

import argparse
import hashlib
import heapq
import json
import os
import re
import sqlite3
import sys
import threading
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from fetcher import ChangeRate, Fetcher

UA = "trigger-engine/1.0 (+efficient polling)"


# --------------------------------------------------------------------------- #
# State (SQLite): last hash/value per source, HTTP validators, fired events,
# AI cache. One small DB keeps restarts cheap and actions idempotent.
# --------------------------------------------------------------------------- #
class State:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript("""
            CREATE TABLE IF NOT EXISTS source_state(
              name TEXT PRIMARY KEY, hash TEXT, value TEXT, sched TEXT, body_hash TEXT);
            CREATE TABLE IF NOT EXISTS seen_items(
              source TEXT, item_id TEXT, PRIMARY KEY(source, item_id));
            CREATE TABLE IF NOT EXISTS fired(
              event_id TEXT PRIMARY KEY, ts REAL);
            CREATE TABLE IF NOT EXISTS ai_cache(
              key TEXT PRIMARY KEY, result TEXT);
            """)
            self.db.commit()
            cols = [r[1] for r in self.db.execute("PRAGMA table_info(source_state)")]
            if "body_hash" not in cols:   # migrate DBs from before 2026-12-07 fix
                self.db.execute("ALTER TABLE source_state ADD COLUMN body_hash TEXT")
                self.db.commit()

    def get(self, name):
        with self.lock:
            r = self.db.execute(
                "SELECT hash,value,sched,body_hash FROM source_state WHERE name=?", (name,)).fetchone()
        return dict(zip(["hash", "value", "sched", "body_hash"], r)) if r else {}

    def put(self, name, **kw):
        cur = self.get(name)
        cur.update(kw)
        with self.lock:
            self.db.execute(
                "INSERT OR REPLACE INTO source_state(name,hash,value,sched,body_hash) VALUES(?,?,?,?,?)",
                (name, cur.get("hash"), cur.get("value"), cur.get("sched"), cur.get("body_hash")))
            self.db.commit()

    def forget(self, name):
        with self.lock:
            self.db.execute("DELETE FROM source_state WHERE name=?", (name,))
            self.db.execute("DELETE FROM seen_items WHERE source=?", (name,))
            self.db.commit()

    def new_item(self, source, item_id) -> bool:
        with self.lock:
            try:
                self.db.execute("INSERT INTO seen_items VALUES(?,?)", (source, item_id))
                self.db.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def mark_fired(self, event_id) -> bool:
        with self.lock:
            try:
                self.db.execute("INSERT INTO fired VALUES(?,?)", (event_id, time.time()))
                self.db.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def cache_get(self, key):
        with self.lock:
            r = self.db.execute("SELECT result FROM ai_cache WHERE key=?", (key,)).fetchone()
        return r[0] if r else None

    def cache_put(self, key, val):
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO ai_cache VALUES(?,?)", (key, val))
            self.db.commit()


# --------------------------------------------------------------------------- #
# Stats: shows how much each funnel stage saves
# --------------------------------------------------------------------------- #
STATS: Counter = Counter()
STATS_LOCK = threading.Lock()


def stat(key, n=1):
    with STATS_LOCK:
        STATS[key] += n


def print_funnel(fetcher=None):
    if fetcher:
        print("\n=== Cache / polling ===")
        print(fetcher.report())
    s = STATS
    rows = [
        ("push events received", s["push"]),
        ("polls scheduled", s["polls"]),
        ("  errors", s["errors"]),
        ("  no change (parse skipped/no-op)", s["unchanged"]),
        ("changes / new items", s["changed"]),
        ("  already-seen items skipped", s["dupes"]),
        ("passed rules", s["rule_pass"]),
        ("  dropped by rules", s["rule_drop"]),
        ("AI calls (small model)", s["ai_small_calls"]),
        ("AI calls (big model)", s["ai_big_calls"]),
        ("AI cache hits", s["ai_cache_hits"]),
        ("  dropped by AI filter", s["ai_drop"]),
        ("actions fired", s["fired"]),
    ]
    print("\n=== Funnel ===")
    for label, n in rows:
        print(f"{label:<32}{n:>6}")
    total_in = s["polls"] + s["push"]
    if total_in:
        print(f"{'model calls per input':<32}{(s['ai_small_calls'] + s['ai_big_calls']) / total_in:>6.3f}")


# --------------------------------------------------------------------------- #
# Extraction & normalization
# --------------------------------------------------------------------------- #
NOISE = [
    re.compile(r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2})?(\.\d+)?Z?\b"),  # timestamps
    re.compile(r"\b(csrf|nonce|session|sid)[\"'=:\s]+[\w-]+", re.I),         # tokens
]


def normalize(text: str) -> str:
    for rx in NOISE:
        text = rx.sub("", text)
    return re.sub(r"\s+", " ", text).strip()


def json_path(obj, path: str):
    for part in path.split("."):
        if part == "":
            continue
        if isinstance(obj, list):
            obj = obj[int(part)]
        else:
            obj = obj[part]
    return obj


def to_number(v):
    if isinstance(v, (int, float)):
        return float(v)
    m = re.search(r"-?\d[\d,]*\.?\d*", str(v))
    return float(m.group().replace(",", "")) if m else None


def extract(src: dict, body: bytes) -> dict:
    """Returns {'value': str} for single-value sources or {'items': [...]} for feeds."""
    kind = src.get("type", "html")
    text = body.decode("utf-8", "replace")
    if kind == "json":
        data = json.loads(text)
        if "items_path" in src:
            items = json_path(data, src["items_path"])
            id_key = src.get("id_field", "id")
            return {"items": [{"id": str(i.get(id_key)), "title": str(i.get(src.get("title_field", "title"), "")),
                               "data": i} for i in items]}
        return {"value": json.dumps(json_path(data, src.get("path", "")), sort_keys=True)}
    if kind == "rss":
        root = ET.fromstring(body)
        items = []
        for it in root.iter():
            tag = it.tag.split("}")[-1]
            if tag in ("item", "entry"):
                get = lambda n: next((c.text or "" for c in it if c.tag.split("}")[-1] == n), "")
                link = get("link") or next((c.get("href", "") for c in it if c.tag.split("}")[-1] == "link"), "")
                iid = get("guid") or get("id") or link or get("title")
                items.append({"id": iid, "title": get("title"), "link": link,
                              "summary": get("description") or get("summary")})
        return {"items": items}
    # html / text: regex with one capture group, or whole normalized page
    if "regex" in src:
        m = re.search(src["regex"], text, re.S)
        return {"value": normalize(m.group(1)) if m else ""}
    return {"value": normalize(re.sub(r"<[^>]+>", " ", text))}


# --------------------------------------------------------------------------- #
# Rules (cheap, no AI)
# --------------------------------------------------------------------------- #
def passes_rules(rules: list, ev: dict) -> bool:
    if not rules:
        return True
    text = (ev.get("title", "") + " " + str(ev.get("value", "")) + " " + ev.get("summary", "")).lower()
    for r in rules:
        op = r["op"]
        if op == "keyword_any":
            if not any(k.lower() in text for k in r["value"]):
                return False
        elif op == "keyword_none":
            if any(k.lower() in text for k in r["value"]):
                return False
        elif op == "regex":
            if not re.search(r["value"], text, re.I):
                return False
        elif op in ("below", "above", "drop_pct", "rise_pct", "changed"):
            new, old = to_number(ev.get("value")), to_number(ev.get("old_value"))
            if op == "changed":
                continue
            if new is None:
                return False
            if op == "below" and not new < r["value"]:
                return False
            if op == "above" and not new > r["value"]:
                return False
            if op in ("drop_pct", "rise_pct"):
                if old in (None, 0):
                    return False
                pct = (old - new) / old * 100 if op == "drop_pct" else (new - old) / old * 100
                if pct < r["value"]:
                    return False
        else:
            raise ValueError(f"unknown rule op: {op}")
    return True


# --------------------------------------------------------------------------- #
# AI stage (optional): batched, small-model filter -> big-model summary, cached
# --------------------------------------------------------------------------- #
class AI:
    def __init__(self, cfg: dict, state: State):
        self.cfg = cfg
        self.state = state
        self.key = os.environ.get(cfg.get("api_key_env", "ANTHROPIC_API_KEY"))
        self.small = cfg.get("small_model", "claude-haiku-5-5")
        self.big = cfg.get("big_model", "claude-sonnet-5-5")
        self.enabled = bool(cfg.get("enabled", False))
        if self.enabled and not self.key:
            print("[ai] enabled but no API key set - AI stage will pass everything through", file=sys.stderr)

    def _call(self, model: str, prompt: str, max_tokens=800) -> str:
        ck = hashlib.sha256(f"{model}\n{prompt}".encode()).hexdigest()
        cached = self.state.cache_get(ck)
        if cached is not None:
            stat("ai_cache_hits")
            return cached
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages",
            data=json.dumps({"model": model, "max_tokens": max_tokens,
                             "messages": [{"role": "user", "content": prompt}]}).encode(),
            headers={"x-api-key": self.key, "anthropic-version": "2023-06-01",
                     "content-type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            out = json.loads(r.read())["content"][0]["text"]
        self.state.cache_put(ck, out)
        return out

    def process(self, events: list) -> tuple[list, str | None]:
        """Returns (kept_events, summary_or_None). One small call + one big call per batch."""
        if not (self.enabled and self.key) or not events:
            return events, None
        lines = [f"{i}. [{e['source']}] {e.get('title') or ''} {e.get('value') or ''}".strip()[:400]
                 for i, e in enumerate(events)]
        criteria = self.cfg.get("filter_prompt", "Is this item important or actionable?")
        try:
            stat("ai_small_calls")
            resp = self._call(self.small,
                              f"Criteria: {criteria}\n\nItems:\n" + "\n".join(lines) +
                              "\n\nReply with ONLY a JSON list of the item numbers that meet the criteria, e.g. [0,3].")
            keep = set(json.loads(re.search(r"\[.*?\]", resp, re.S).group()))
        except Exception as e:  # fail open: never silently lose events
            print(f"[ai] filter failed ({e}); passing all", file=sys.stderr)
            keep = set(range(len(events)))
        kept = [e for i, e in enumerate(events) if i in keep]
        stat("ai_drop", len(events) - len(kept))
        summary = None
        if kept and self.cfg.get("summarize", False):
            try:
                stat("ai_big_calls")
                summary = self._call(self.big, self.cfg.get("summary_prompt", "Summarize these updates briefly:") +
                                     "\n\n" + "\n".join(lines[i] for i in sorted(keep)))
            except Exception as e:
                print(f"[ai] summary failed ({e})", file=sys.stderr)
        return kept, summary


# --------------------------------------------------------------------------- #
# Actions (idempotent)
# --------------------------------------------------------------------------- #
def run_actions(actions: list, events: list, summary: str | None):
    payload = {"ts": time.time(), "summary": summary,
               "events": [{k: v for k, v in e.items() if k != "data"} for e in events]}
    for a in actions:
        kind = a["type"]
        try:
            if kind == "print":
                for e in events:
                    old = f" (was {e['old_value']})" if e.get("old_value") not in (None, "") else ""
                    val = f" = {e['value']}" if e.get("value") not in (None, "") else ""
                    print(f"[FIRE] {e['source']}: {e.get('title', '')}{val}{old}")
                if summary:
                    print(f"[SUMMARY] {summary}")
            elif kind == "file":
                with open(a["path"], "a") as f:
                    f.write(json.dumps(payload) + "\n")
            elif kind == "webhook":
                req = urllib.request.Request(a["url"], data=json.dumps(payload).encode(),
                                             headers={"content-type": "application/json", "user-agent": UA})
                urllib.request.urlopen(req, timeout=15).read()
        except Exception as e:
            print(f"[action:{kind}] failed: {e}", file=sys.stderr)


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #
@dataclass(order=True)
class Job:
    due: float
    name: str = field(compare=False)
    gen: int = field(default=0, compare=False)


class Engine:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        s = cfg.get("settings", {})
        c = cfg.get("cache", {})
        self.state = State(s.get("db", "triggers.db"))
        self.batch_window = float(s.get("batch_window", 30))
        self.workers = int(s.get("workers", 4))
        self.share_window = float(c.get("share_window", 5))
        self.fetcher = Fetcher(
            c.get("db", "cache.db"),
            l1_max_bytes=int(c.get("memory_mb", 32) * (1 << 20)),
            max_trust=float(c.get("max_trust", 300)),
            heuristic_cap=float(c.get("heuristic_cap", 120)),
            host_gap=float(s.get("per_host_min_gap", 1.0)),
            backoff_base=float(c.get("backoff_base", 5)),
            backoff_max=float(c.get("backoff_max", 1800)),
            pool_per_host=int(c.get("connections_per_host", 4)),
            timeout=float(c.get("timeout", 20)))
        self.sources = {src["name"]: src for src in cfg.get("source", [])}
        self.rates: dict[str, ChangeRate] = {}
        for name, src in self.sources.items():
            r = self._new_rate(src)
            r.load_json(self.state.get(name).get("sched"))
            self.rates[name] = r
        self.on_event = None                 # callable(kind, dict) for GUIs/monitoring
        self.last: dict[str, dict] = {}      # latest poll info per source
        self.gen: dict[str, int] = defaultdict(int)  # bump to invalidate queued jobs
        self.running = False
        self._threads: list = []
        self._srv = None
        self.ai = AI(cfg.get("ai", {}), self.state)
        self.actions = cfg.get("actions", [{"type": "print"}])
        self.heap: list[Job] = []
        self.heap_lock = threading.Condition()
        self.batch: list = []
        self.batch_lock = threading.Lock()
        self.stop = threading.Event()
        now = time.time()
        for name, src in self.sources.items():
            if src.get("type") != "push":
                self.gen[name] += 1
                heapq.heappush(self.heap, Job(now, name, self.gen[name]))

    # ---- hooks for GUIs / monitoring ----------------------------------------
    def emit(self, kind: str, data: dict):
        if self.on_event:
            try:
                self.on_event(kind, data)
            except Exception:
                pass

    # ---- polling (all transport + caching lives in fetcher.py) -------------
    def poll(self, name: str) -> tuple[bool, float]:
        """Poll one source. Returns (meaningful change?, cached copy fresh until)."""
        src = self.sources[name]
        stat("polls")
        t0 = time.time()
        r = self.fetcher.fetch(src["url"], headers=src.get("headers", {}),
                               min_fresh=float(src.get("share_window", self.share_window)))
        ms = (time.time() - t0) * 1000
        info = {"source": name, "via": r.via, "status": r.status, "ms": round(ms, 1),
                "bytes": r.bytes_down, "error": r.error, "changed": False, "parsed": False}
        changed = False
        if r.error:
            stat("errors")
            print(f"[poll] {name}: {r.error} ({r.via})", file=sys.stderr)
        if r.body is not None:
            st = self.state.get(name)
            # Compare against the body THIS source last parsed - not the fetcher's
            # "changed" flag, which is per-URL and would hide changes from a second
            # source sharing the URL (fixed 2026-12-07).
            if st.get("hash") is not None and st.get("body_hash") == r.body_hash:
                stat("unchanged")      # same bytes this source already parsed: skip parsing
            else:
                info["parsed"] = True
                try:
                    changed = self.ingest(name, extract(src, r.body))
                    self.state.put(name, body_hash=r.body_hash)
                except Exception as e:
                    stat("errors")
                    info["error"] = f"extract: {e}"
                    print(f"[extract] {name}: {e}", file=sys.stderr)
        info["changed"] = changed
        info["value"] = self.state.get(name).get("value")
        info["ts"] = time.time()
        self.last[name] = {**self.last.get(name, {}), **info}
        self.emit("poll", info)
        return changed, r.fresh_until

    # ---- change detection --------------------------------------------------
    def ingest(self, name: str, extracted: dict) -> bool:
        src = self.sources[name]
        events = []
        if "items" in extracted:
            first_run = self.state.get(name).get("hash") is None
            for it in extracted["items"]:
                iid = hashlib.sha256(str(it["id"]).encode()).hexdigest()[:24]
                if self.state.new_item(name, iid):
                    if not (first_run and src.get("skip_existing", True)):
                        events.append({"source": name, "event_id": f"{name}:{iid}", **it})
                else:
                    stat("dupes")
            self.state.put(name, hash="seeded")
        else:
            value = extracted["value"]
            h = hashlib.sha256(value.encode()).hexdigest()
            st = self.state.get(name)
            if st.get("hash") == h:
                stat("unchanged")
                return False
            first_run = st.get("hash") is None
            self.state.put(name, hash=h, value=value)
            if first_run and src.get("skip_existing", True):
                stat("unchanged")  # baseline only
                return False
            events.append({"source": name, "event_id": f"{name}:{h[:24]}",
                           "title": src.get("label", name), "value": value, "old_value": st.get("value")})
        if not events:
            stat("unchanged")
            return False
        stat("changed", len(events))
        for ev in events:
            if passes_rules(src.get("rules", []), ev):
                stat("rule_pass")
                with self.batch_lock:
                    self.batch.append(ev)
            else:
                stat("rule_drop")
        return True

    # ---- learned scheduling ----------------------------------------------
    def reschedule(self, name: str, changed: bool, fresh_until: float):
        rate = self.rates[name]
        now = time.time()
        delay = rate.update(changed, now, fresh_until)
        self.state.put(name, sched=rate.to_json())
        self.last.setdefault(name, {})["next_due"] = now + delay
        self._queue(name, now + delay)

    def worker(self):
        while not self.stop.is_set():
            with self.heap_lock:
                while not self.stop.is_set() and (not self.heap or self.heap[0].due > time.time()):
                    timeout = (self.heap[0].due - time.time()) if self.heap else 1.0
                    self.heap_lock.wait(timeout=max(0.05, min(timeout, 1.0)))
                if self.stop.is_set():
                    return
                job = heapq.heappop(self.heap)
            if job.name not in self.sources or job.gen != self.gen[job.name]:
                continue                      # source removed or rescheduled since
            changed, fresh_until = self.poll(job.name)
            self.reschedule(job.name, changed, fresh_until)

    # ---- batching -> AI -> actions ----------------------------------------
    def flush(self):
        with self.batch_lock:
            events, self.batch = self.batch, []
        events = [e for e in events if self.state.mark_fired(e["event_id"])]  # idempotency
        if not events:
            return
        kept, summary = self.ai.process(events)
        if kept:
            stat("fired", len(kept))
            run_actions(self.actions, kept, summary)
            for e in kept:
                self.emit("fire", {k: v for k, v in e.items() if k != "data"} | {"ts": time.time(), "summary": summary})

    def flusher(self):
        last_prune = time.time()
        while not self.stop.wait(self.batch_window):
            self.flush()
            if time.time() - last_prune > 3600:
                self.fetcher.prune()
                last_prune = time.time()

    # ---- push (webhooks) ---------------------------------------------------
    def push(self, name: str, body: bytes) -> bool:
        src = self.sources[name]
        stat("push")
        data = json.loads(body or b"{}")
        item = {"id": str(data.get(src.get("id_field", "id")) or hashlib.sha256(body).hexdigest()),
                "title": str(data.get(src.get("title_field", "title"), "")), "data": data}
        changed = self.ingest(name, {"items": [item]})
        self.emit("push", {"source": name, "title": item["title"], "item_id": item["id"], "new": changed, "ts": time.time()})
        return changed

    def start_webhook_server(self):
        s = self.cfg.get("settings", {})
        port = s.get("webhook_port")
        if not port:
            return None
        engine, secret = self, s.get("webhook_secret")

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                parts = self.path.strip("/").split("/")
                if len(parts) != 2 or parts[0] != "hook" or parts[1] not in engine.sources:
                    return self._reply(404, "unknown source")
                if secret and self.headers.get("X-Trigger-Secret") != secret:
                    return self._reply(401, "bad secret")
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                try:
                    engine.push(parts[1], body)
                    self._reply(202, "accepted")
                except Exception as e:
                    self._reply(400, str(e))

            def _reply(self, code, msg):
                self.send_response(code)
                self.end_headers()
                self.wfile.write(msg.encode())

            def log_message(self, *a):
                pass

        srv = ThreadingHTTPServer((s.get("webhook_host", "0.0.0.0"), int(port)), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        print(f"[push] webhook listener on :{port}  (POST /hook/<source>)")
        return srv

    # ---- live source management --------------------------------------------
    def _new_rate(self, src) -> ChangeRate:
        return ChangeRate(float(src.get("min_interval", 60)), float(src.get("max_interval", 3600)),
                          fraction=float(src.get("poll_fraction", 0.25)),
                          backoff=float(src.get("backoff", 1.5)))

    def add_source(self, src: dict, reset_state: bool = False):
        """Add or replace a source while running."""
        name = src["name"]
        if reset_state:
            self.state.forget(name)
        self.sources[name] = src
        old = self.rates.get(name)
        self.rates[name] = self._new_rate(src)
        if old and not reset_state:
            self.rates[name].ewma_gap, self.rates[name].last_change = old.ewma_gap, old.last_change
        if src.get("type") == "push":
            src["skip_existing"] = False
            self.state.put(name, hash="seeded")
        else:
            self._queue(name, time.time())

    def remove_source(self, name: str):
        self.sources.pop(name, None)
        self.rates.pop(name, None)
        self.last.pop(name, None)

    def _queue(self, name, due):
        """Queue the next poll; any previously queued job for this source becomes stale."""
        with self.heap_lock:
            self.gen[name] += 1
            heapq.heappush(self.heap, Job(due, name, self.gen[name]))
            self.heap_lock.notify()

    def poll_now(self, name: str):
        """Poll immediately (outside the schedule), then reschedule."""
        changed, fresh_until = self.poll(name)
        self.reschedule(name, changed, fresh_until)
        return self.last.get(name)

    # ---- lifecycle ---------------------------------------------------------
    def start(self, webhooks: bool = True):
        if self.running:
            return
        for src in self.sources.values():
            if src.get("type") == "push":
                src["skip_existing"] = False
                self.state.put(src["name"], hash="seeded")
        self.stop.clear()
        self._srv = self.start_webhook_server() if webhooks and not self._srv else self._srv
        self._threads = [threading.Thread(target=self.worker, daemon=True) for _ in range(self.workers)]
        self._threads.append(threading.Thread(target=self.flusher, daemon=True))
        for t in self._threads:
            t.start()
        self.running = True
        print(f"[engine] {len(self.sources)} sources, {self.workers} workers, batch every {self.batch_window}s")

    def shutdown(self, close: bool = False):
        self.stop.set()
        with self.heap_lock:
            self.heap_lock.notify_all()
        for t in self._threads:
            t.join(timeout=5)
        self._threads = []
        self.running = False
        self.flush()
        if close:
            if self._srv:
                self._srv.shutdown()
                self._srv = None
            self.fetcher.close()

    # ---- run (CLI) ---------------------------------------------------------
    def run(self, duration: float | None = None, once: bool = False):
        if once:
            for name, src in self.sources.items():
                if src.get("type") == "push":
                    self.state.put(name, hash="seeded")
                else:
                    self.poll(name)
            self.flush()
            print_funnel(self.fetcher)
            self.fetcher.close()
            return
        self.start()
        try:
            end = time.time() + duration if duration else None
            while not end or time.time() < end:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        self.shutdown(close=False)
        print_funnel(self.fetcher)
        self.shutdown(close=True)


def main():
    ap = argparse.ArgumentParser(description="Efficient internet trigger engine")
    ap.add_argument("config")
    ap.add_argument("--duration", type=float, help="seconds to run, then print funnel and exit")
    ap.add_argument("--once", action="store_true", help="poll every source once, flush, exit")
    args = ap.parse_args()
    with open(args.config, "rb") as f:
        cfg = tomllib.load(f)
    Engine(cfg).run(duration=args.duration, once=args.once)


if __name__ == "__main__":
    main()
