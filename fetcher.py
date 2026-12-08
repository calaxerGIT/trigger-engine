"""
fetcher.py - polling + multi-layer HTTP cache (stdlib only).

Layers, checked in order. Each one avoids more work than the next:

  L0 single-flight   concurrent requests for the same URL share one fetch
  L1 memory LRU      hot entries + bodies, bounded by bytes
  L2 SQLite          entries + content-addressed, zlib-compressed bodies
                     (identical bodies across URLs are stored once)
  Freshness          honours Cache-Control max-age / s-maxage / Age / Expires,
                     RFC 9111 heuristic (10% of Last-Modified age), plus a
                     per-call min_fresh so many triggers on one URL share it.
                     Trust is clamped by max_trust so a 1-day max-age can't
                     blind a price trigger.
  Revalidation       If-None-Match / If-Modified-Since -> 304 costs ~0 bytes
  Content hash       a 200 with the same body as last time is reported
                     unchanged, so the caller skips parsing entirely
  Negative cache     errors back off exponentially with jitter; 429/503 honour
                     Retry-After; stale body served meanwhile (stale-if-error)
  Transport          keep-alive connection pool per host, gzip/deflate,
                     per-host politeness gap; falls back to urllib when a
                     proxy applies to the host

Also: ChangeRate - learns how often each source really changes (EWMA) so the
scheduler polls at a fraction of that instead of a fixed guess.
"""
from __future__ import annotations

import email.utils
import gzip
import hashlib
import http.client
import json
import random
import re
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass, field

UA = "trigger-engine/2.0 (+cached polling)"


# --------------------------------------------------------------------------- #
@dataclass
class Entry:
    url: str
    status: int = 0
    etag: str | None = None
    last_modified: str | None = None
    body_hash: str | None = None
    fetched_at: float = 0.0
    fresh_until: float = 0.0          # server-derived (already clamped)
    err_count: int = 0
    blocked_until: float = 0.0
    content_type: str = ""


@dataclass
class Result:
    url: str
    body: bytes | None
    body_hash: str | None
    changed: bool                     # body differs from the previous one we had
    via: str                          # singleflight|l1-fresh|l2-fresh|304|200-same|200-new|backoff|stale-error|error
    status: int = 0
    error: str | None = None
    fresh_until: float = 0.0
    bytes_down: int = 0


# --------------------------------------------------------------------------- #
# Cache-Control / freshness
# --------------------------------------------------------------------------- #
def parse_cache_control(v: str | None) -> dict:
    out = {}
    for part in (v or "").split(","):
        part = part.strip().lower()
        if not part:
            continue
        k, _, val = part.partition("=")
        out[k.strip()] = val.strip().strip('"') if val else True
    return out


def http_date(v: str | None) -> float | None:
    if not v:
        return None
    try:
        return email.utils.parsedate_to_datetime(v).timestamp()
    except Exception:
        return None


def freshness_lifetime(headers: dict, now: float, heuristic_cap: float) -> float:
    """Seconds this response may be served without contacting the server (RFC 9111 s4.2)."""
    cc = parse_cache_control(headers.get("cache-control"))
    if "no-store" in cc or "no-cache" in cc:
        return 0.0
    age = float(headers.get("age") or 0) if str(headers.get("age", "")).isdigit() else 0.0
    for key in ("s-maxage", "max-age"):
        if key in cc:
            try:
                return max(0.0, float(cc[key]) - age)
            except ValueError:
                pass
    date = http_date(headers.get("date")) or now
    exp = http_date(headers.get("expires"))
    if exp is not None:
        return max(0.0, exp - date - age)
    lm = http_date(headers.get("last-modified"))
    if lm is not None and date > lm:
        return min(heuristic_cap, 0.1 * (date - lm))
    return 0.0


def retry_after(v: str | None, now: float) -> float | None:
    if not v:
        return None
    if v.strip().isdigit():
        return float(v.strip())
    d = http_date(v)
    return max(0.0, d - now) if d else None


# --------------------------------------------------------------------------- #
# Connection pool (keep-alive)
# --------------------------------------------------------------------------- #
class Pool:
    def __init__(self, per_host: int = 4, timeout: float = 20):
        self.idle: dict = defaultdict(list)
        self.lock = threading.Lock()
        self.per_host = per_host
        self.timeout = timeout
        self.ctx = ssl.create_default_context()
        self.proxies = urllib.request.getproxies()

    def use_proxy(self, u: urllib.parse.SplitResult) -> bool:
        if u.scheme not in self.proxies:
            return False
        return not urllib.request.proxy_bypass(u.hostname or "")

    def _new(self, key):
        scheme, host, port = key
        if scheme == "https":
            return http.client.HTTPSConnection(host, port, timeout=self.timeout, context=self.ctx)
        return http.client.HTTPConnection(host, port, timeout=self.timeout)

    def request(self, url: str, headers: dict) -> tuple[int, dict, bytes, bool]:
        """Returns (status, lowercase headers, raw body, reused_connection)."""
        u = urllib.parse.urlsplit(url)
        if self.use_proxy(u):
            return self._urllib(url, headers) + (False,)
        key = (u.scheme, u.hostname, u.port or (443 if u.scheme == "https" else 80))
        path = (u.path or "/") + (f"?{u.query}" if u.query else "")
        for attempt in (0, 1):
            with self.lock:
                conn = self.idle[key].pop() if self.idle[key] else None
            reused = conn is not None
            conn = conn or self._new(key)
            try:
                conn.request("GET", path, headers=headers)
                r = conn.getresponse()
                body = r.read()
                hdrs = {k.lower(): v for k, v in r.getheaders()}
                if hdrs.get("connection", "").lower() == "close" or r.will_close:
                    conn.close()
                else:
                    with self.lock:
                        if len(self.idle[key]) < self.per_host:
                            self.idle[key].append(conn)
                        else:
                            conn.close()
                return r.status, hdrs, body, reused
            except (http.client.HTTPException, ConnectionError, OSError):
                conn.close()
                if attempt == 1 or not reused:   # stale keep-alive socket -> retry once on a fresh one
                    raise
        raise RuntimeError("unreachable")

    def _urllib(self, url, headers):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=self.timeout) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read() or b""

    def close(self):
        with self.lock:
            for conns in self.idle.values():
                for c in conns:
                    c.close()
            self.idle.clear()


def decode_body(body: bytes, encoding: str | None) -> bytes:
    enc = (encoding or "").lower()
    if enc == "gzip":
        return gzip.decompress(body)
    if enc == "deflate":
        try:
            return zlib.decompress(body)
        except zlib.error:
            return zlib.decompress(body, -zlib.MAX_WBITS)
    return body


# --------------------------------------------------------------------------- #
# The cached fetcher
# --------------------------------------------------------------------------- #
class Fetcher:
    def __init__(self, db_path: str = "cache.db", *, l1_max_bytes: int = 32 << 20,
                 max_trust: float = 300, heuristic_cap: float = 120,
                 host_gap: float = 1.0, backoff_base: float = 5, backoff_max: float = 1800,
                 pool_per_host: int = 4, timeout: float = 20):
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS http_cache(
          url TEXT PRIMARY KEY, status INT, etag TEXT, last_modified TEXT, body_hash TEXT,
          fetched_at REAL, fresh_until REAL, err_count INT, blocked_until REAL, content_type TEXT);
        CREATE TABLE IF NOT EXISTS blobs(hash TEXT PRIMARY KEY, data BLOB, size INT, stored INT);
        """)
        self.db.commit()
        self.dblock = threading.Lock()
        self.l1: OrderedDict[str, tuple[Entry, bytes | None]] = OrderedDict()
        self.l1_bytes = 0
        self.l1_max = l1_max_bytes
        self.l1lock = threading.Lock()
        self.inflight: dict[str, tuple[threading.Event, list]] = {}
        self.iflock = threading.Lock()
        self.host_next: dict[str, float] = defaultdict(float)
        self.hostlock = threading.Lock()
        self.pool = Pool(pool_per_host, timeout)
        self.max_trust, self.heuristic_cap = max_trust, heuristic_cap
        self.host_gap, self.backoff_base, self.backoff_max = host_gap, backoff_base, backoff_max
        self.stats: Counter = Counter()
        self.slock = threading.Lock()

    # ---- stats ------------------------------------------------------------
    def _stat(self, k, n=1):
        with self.slock:
            self.stats[k] += n

    # ---- L1 ---------------------------------------------------------------
    def _l1_get(self, url):
        with self.l1lock:
            hit = self.l1.get(url)
            if hit:
                self.l1.move_to_end(url)
            return hit

    def _l1_put(self, entry: Entry, body: bytes | None):
        with self.l1lock:
            old = self.l1.pop(entry.url, None)
            if old and old[1]:
                self.l1_bytes -= len(old[1])
            self.l1[entry.url] = (entry, body)
            self.l1_bytes += len(body or b"")
            while self.l1_bytes > self.l1_max and len(self.l1) > 1:
                _, (_, b) = self.l1.popitem(last=False)
                self.l1_bytes -= len(b or b"")
                self._stat("l1_evictions")

    # ---- L2 ---------------------------------------------------------------
    def _l2_entry(self, url) -> Entry | None:
        with self.dblock:
            r = self.db.execute("SELECT * FROM http_cache WHERE url=?", (url,)).fetchone()
        return Entry(*r) if r else None

    def _l2_body(self, h) -> bytes | None:
        if not h:
            return None
        with self.dblock:
            r = self.db.execute("SELECT data FROM blobs WHERE hash=?", (h,)).fetchone()
        return zlib.decompress(r[0]) if r else None

    def _l2_save(self, e: Entry, body: bytes | None = None):
        with self.dblock:
            if body is not None and e.body_hash:
                cur = self.db.execute("INSERT OR IGNORE INTO blobs VALUES(?,?,?,?)",
                                      (e.body_hash, zlib.compress(body, 6), len(body), int(time.time())))
                if cur.rowcount == 0:
                    self._stat("blob_dedup")
            self.db.execute("INSERT OR REPLACE INTO http_cache VALUES(?,?,?,?,?,?,?,?,?,?)",
                            (e.url, e.status, e.etag, e.last_modified, e.body_hash, e.fetched_at,
                             e.fresh_until, e.err_count, e.blocked_until, e.content_type))
            self.db.commit()

    def load(self, url) -> tuple[Entry | None, bytes | None, str]:
        hit = self._l1_get(url)
        if hit:
            return hit[0], hit[1], "l1"
        e = self._l2_entry(url)
        if not e:
            return None, None, "miss"
        body = self._l2_body(e.body_hash)
        self._l1_put(e, body)
        return e, body, "l2"

    def peek(self, url) -> Entry | None:
        return self.load(url)[0]

    def prune(self, older_than: float = 7 * 86400) -> int:
        """Drop cache rows untouched for `older_than` and any orphaned bodies."""
        cutoff = time.time() - older_than
        with self.dblock:
            self.db.execute("DELETE FROM http_cache WHERE fetched_at < ?", (cutoff,))
            n = self.db.execute("DELETE FROM blobs WHERE hash NOT IN "
                                "(SELECT body_hash FROM http_cache WHERE body_hash IS NOT NULL)").rowcount
            self.db.commit()
        return n

    # ---- politeness -------------------------------------------------------
    def _wait_host(self, url):
        host = urllib.parse.urlsplit(url).netloc
        with self.hostlock:
            t = max(time.time(), self.host_next[host])
            self.host_next[host] = t + self.host_gap
        d = t - time.time()
        if d > 0:
            self._stat("politeness_wait_s", d)
            time.sleep(d)

    # ---- public -----------------------------------------------------------
    def fetch(self, url: str, *, headers: dict | None = None, min_fresh: float = 0,
              force: bool = False) -> Result:
        """
        min_fresh: treat any cached copy younger than this as fresh even if the
                   server said no-cache. Lets N triggers on one URL share a fetch.
        force:     skip freshness (still revalidates conditionally, still single-flight).
        """
        self._stat("requests")
        # L0 single-flight
        with self.iflock:
            flight = self.inflight.get(url)
            leader = flight is None
            if leader:
                flight = (threading.Event(), [])
                self.inflight[url] = flight
        if not leader:
            self._stat("singleflight_shared")
            flight[0].wait()
            r = flight[1][0]
            return Result(**{**r.__dict__, "via": "singleflight", "bytes_down": 0})
        try:
            r = self._fetch(url, headers or {}, min_fresh, force)
            flight[1].append(r)
            return r
        finally:
            flight[0].set()
            with self.iflock:
                self.inflight.pop(url, None)

    def _fetch(self, url, extra_headers, min_fresh, force) -> Result:
        now = time.time()
        e, body, layer = self.load(url)

        # negative cache / backoff
        if e and now < e.blocked_until:
            self._stat("backoff_skips")
            return Result(url, body, e.body_hash, False, "backoff", e.status,
                          error=f"backing off {e.blocked_until - now:.0f}s", fresh_until=e.blocked_until)

        # freshness
        if e and body is not None and not force:
            fresh_until = max(e.fresh_until, e.fetched_at + min_fresh)
            if now < fresh_until:
                self._stat(f"{layer}_fresh_hits")
                return Result(url, body, e.body_hash, False, f"{layer}-fresh", e.status, fresh_until=fresh_until)

        # network
        hdrs = {"User-Agent": UA, "Accept-Encoding": "gzip, deflate", **extra_headers}
        if e and body is not None:
            if e.etag:
                hdrs["If-None-Match"] = e.etag
            if e.last_modified:
                hdrs["If-Modified-Since"] = e.last_modified
        self._wait_host(url)
        self._stat("network_requests")
        try:
            status, rh, raw, reused = self.pool.request(url, hdrs)
            self._stat("conn_reused" if reused else "conn_new")
        except Exception as ex:
            return self._fail(url, e, body, 0, {}, str(ex))
        now = time.time()
        self._stat("bytes_down", len(raw))

        if status == 304 and e and body is not None:
            self._stat("revalidated_304")
            e.fetched_at, e.err_count, e.blocked_until = now, 0, 0
            e.fresh_until = now + min(self.max_trust, freshness_lifetime(rh, now, self.heuristic_cap))
            e.etag = rh.get("etag", e.etag)
            e.last_modified = rh.get("last-modified", e.last_modified)
            self._l1_put(e, body)
            self._l2_save(e)
            self._stat("bytes_saved", len(body))
            return Result(url, body, e.body_hash, False, "304", 304, fresh_until=e.fresh_until, bytes_down=len(raw))

        if status >= 400:
            return self._fail(url, e, body, status, rh, f"HTTP {status}")

        try:
            data = decode_body(raw, rh.get("content-encoding"))
        except Exception as ex:
            return self._fail(url, e, body, status, rh, f"decode: {ex}")
        if len(data) > len(raw):
            self._stat("bytes_saved_compression", len(data) - len(raw))
        h = hashlib.sha256(data).hexdigest()
        changed = not (e and e.body_hash == h)
        ne = Entry(url, status, rh.get("etag"), rh.get("last-modified"), h, now,
                   now + min(self.max_trust, freshness_lifetime(rh, now, self.heuristic_cap)),
                   0, 0, rh.get("content-type", ""))
        self._l1_put(ne, data)
        self._l2_save(ne, data if changed else None)
        self._stat("full_200_new" if changed else "full_200_same")
        return Result(url, data, h, changed,
                      "200-new" if changed else "200-same", status, fresh_until=ne.fresh_until,
                      bytes_down=len(raw))

    def _fail(self, url, e: Entry | None, body, status, rh, msg) -> Result:
        now = time.time()
        e = e or Entry(url)
        e.err_count += 1
        ra = retry_after(rh.get("retry-after"), now) if status in (429, 503) else None
        if ra is not None:
            wait = min(ra, self.backoff_max)
            self._stat("retry_after_honoured")
        else:
            wait = min(self.backoff_max, self.backoff_base * 2 ** (e.err_count - 1))
            wait *= random.uniform(0.8, 1.2)          # jitter, avoids thundering herd
        e.blocked_until = now + wait
        e.status = status or e.status
        self._l1_put(e, body)
        self._l2_save(e)
        self._stat("errors")
        via = "stale-error" if body is not None else "error"
        if body is not None:
            self._stat("stale_served")
        return Result(url, body, e.body_hash, False, via, status, error=msg, fresh_until=e.blocked_until)

    def entries(self, limit: int = 200) -> list[dict]:
        """Snapshot of cached URLs for inspection (disk rows, flagged if also in memory)."""
        with self.dblock:
            rows = self.db.execute(
                "SELECT c.*, b.size FROM http_cache c LEFT JOIN blobs b ON b.hash = c.body_hash "
                "ORDER BY c.fetched_at DESC LIMIT ?", (limit,)).fetchall()
        with self.l1lock:
            in_mem = set(self.l1)
        out = []
        for r in rows:
            e = Entry(*r[:10])
            out.append({**e.__dict__, "size": r[10], "in_memory": e.url in in_mem})
        return out

    def clear(self):
        """Wipe memory and disk caches (validators, bodies, backoff state)."""
        with self.l1lock:
            self.l1.clear()
            self.l1_bytes = 0
        with self.dblock:
            self.db.execute("DELETE FROM http_cache")
            self.db.execute("DELETE FROM blobs")
            self.db.commit()

    def reset_stats(self):
        with self.slock:
            self.stats.clear()

    def close(self):
        self.pool.close()

    def report(self) -> str:
        s = self.stats
        req = s["requests"] or 1
        served_local = s["l1_fresh_hits"] + s["l2_fresh_hits"] + s["singleflight_shared"] + s["backoff_skips"]
        lines = [
            ("fetch() calls", s["requests"]),
            ("  answered with no network", served_local),
            ("    L1 memory fresh hits", s["l1_fresh_hits"]),
            ("    L2 disk fresh hits", s["l2_fresh_hits"]),
            ("    single-flight shared", s["singleflight_shared"]),
            ("    backoff (negative cache)", s["backoff_skips"]),
            ("  network requests", s["network_requests"]),
            ("    304 revalidated", s["revalidated_304"]),
            ("    200 but same body", s["full_200_same"]),
            ("    200 new content", s["full_200_new"]),
            ("    errors (stale served)", f'{s["errors"]} ({s["stale_served"]})'),
            ("    Retry-After honoured", s["retry_after_honoured"]),
            ("  connections reused/new", f'{s["conn_reused"]}/{s["conn_new"]}'),
            ("  bytes downloaded", s["bytes_down"]),
            ("  bytes saved (304 + gzip)", s["bytes_saved"] + s["bytes_saved_compression"]),
            ("  bodies deduped on disk", s["blob_dedup"]),
            ("network avoided", f"{100 * (1 - s['network_requests'] / req):.0f}%"),
        ]
        return "\n".join(f"{k:<32}{v:>10}" for k, v in lines)


# --------------------------------------------------------------------------- #
# Learned poll interval
# --------------------------------------------------------------------------- #
@dataclass
class ChangeRate:
    """
    Tracks the average gap between real content changes (EWMA) and proposes
    the next poll delay as a fraction of it. Clamped to [lo, hi], never earlier
    than the cached copy's freshness, with jitter to spread load.
    """
    lo: float
    hi: float
    fraction: float = 0.25        # poll ~4x per expected change
    alpha: float = 0.3
    backoff: float = 1.5
    jitter: float = 0.1
    ewma_gap: float | None = None
    last_change: float | None = None
    interval: float | None = None

    def update(self, changed: bool, now: float, fresh_until: float = 0) -> float:
        cur = self.interval or self.lo
        if changed:
            if self.last_change is not None:
                gap = now - self.last_change
                self.ewma_gap = gap if self.ewma_gap is None else self.alpha * gap + (1 - self.alpha) * self.ewma_gap
            self.last_change = now
            nxt = self.ewma_gap * self.fraction if self.ewma_gap else self.lo
        else:
            nxt = cur * self.backoff
            if self.ewma_gap:                        # don't drift far past the learned rhythm
                nxt = min(nxt, self.ewma_gap * self.fraction * 2)
        nxt = min(self.hi, max(self.lo, nxt))
        self.interval = nxt
        nxt *= random.uniform(1 - self.jitter, 1 + self.jitter)
        return max(nxt, fresh_until - now)

    def to_json(self):
        return json.dumps({"ewma_gap": self.ewma_gap, "last_change": self.last_change, "interval": self.interval})

    def load_json(self, s: str | None):
        if s:
            self.__dict__.update({k: v for k, v in json.loads(s).items() if k in ("ewma_gap", "last_change", "interval")})
