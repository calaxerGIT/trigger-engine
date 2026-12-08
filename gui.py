#!/usr/bin/env python3
"""
gui.py - live test dashboard for the trigger engine.

Runs the real engine against live URLs and serves a browser dashboard where
you can add/edit/test sources, adjust cache + polling variables while it runs,
and watch every poll, cache decision and alert as it happens.

    python3 gui.py                    # empty engine, add sources in the UI
    python3 gui.py config.toml        # start from a config
    python3 gui.py config.toml --port 8800 --no-browser
    python3 gui.py config.toml --remote    # open it from your phone (token login)

Local mode binds to 127.0.0.1 only. --remote listens on your network and
requires a secret token: open the printed link once on the phone and it stays
logged in (cookie). Use Tailscale/WireGuard for access away from home - never
port-forward it to the open internet.
"""
from __future__ import annotations

import argparse
import hmac
import json
import os
import secrets
import socket
import subprocess
import threading
import time
import tomllib
import webbrowser
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import trigger_engine as te

HERE = os.path.dirname(os.path.abspath(__file__))

DEFAULT_CFG = {
    "settings": {"db": "gui_triggers.db", "batch_window": 5, "per_host_min_gap": 1.0, "workers": 4},
    "cache": {"db": "gui_cache.db", "memory_mb": 32, "max_trust": 300, "share_window": 5,
              "heuristic_cap": 120, "backoff_base": 5, "backoff_max": 1800,
              "connections_per_host": 4, "timeout": 20},
    "ai": {"enabled": False},
    "actions": [{"type": "print"}],
    "source": [],
}

# Live-adjustable variables: key -> (section, type, min, max, step, help)
SETTINGS = {
    "max_trust":        ("cache", float, 0, 3600, 5, "Max seconds to trust a server's max-age/Expires"),
    "share_window":     ("cache", float, 0, 600, 1, "Triggers on one URL reuse a fetch younger than this"),
    "heuristic_cap":    ("cache", float, 0, 3600, 5, "Cap on Last-Modified heuristic freshness"),
    "memory_mb":        ("cache", float, 1, 1024, 1, "Memory (L1) cache size"),
    "backoff_base":     ("cache", float, 0.5, 600, 0.5, "First error backoff (doubles each error)"),
    "backoff_max":      ("cache", float, 1, 86400, 10, "Longest error backoff"),
    "timeout":          ("cache", float, 1, 120, 1, "Request timeout (new connections)"),
    "per_host_min_gap": ("settings", float, 0, 60, 0.1, "Minimum gap between requests to one host"),
    "batch_window":     ("settings", float, 0.5, 600, 0.5, "Seconds events are batched before AI/actions"),
    "workers":          ("settings", int, 1, 32, 1, "Poll worker threads (applies on next Start)"),
}


class App:
    def __init__(self, cfg: dict):
        self.lock = threading.RLock()
        self.log: deque = deque(maxlen=800)
        self.log_id = 0
        self.series: deque = deque(maxlen=120)
        self.prev = {}
        self.started_at = None
        self.api_key = None
        self._build(cfg)
        threading.Thread(target=self._sampler, daemon=True).start()

    # ---- engine lifecycle -------------------------------------------------
    def _build(self, cfg):
        for k, v in DEFAULT_CFG.items():
            if isinstance(v, dict):
                cfg.setdefault(k, {})
                for kk, vv in v.items():
                    cfg[k].setdefault(kk, vv)
            else:
                cfg.setdefault(k, v)
        self.cfg = cfg
        self.engine = te.Engine(cfg)
        self.engine.on_event = self._on_event
        if self.api_key:
            self.engine.ai.key = self.api_key

    def reload(self, cfg):
        with self.lock:
            self.engine.shutdown(close=True)
            self.started_at = None
            self._build(cfg)

    def _on_event(self, kind, data):
        with self.lock:
            self.log_id += 1
            self.log.append({**data, "id": self.log_id, "kind": kind})

    def note(self, msg, level="info"):
        self._on_event("note", {"msg": msg, "level": level, "ts": time.time()})

    # ---- sampling for the chart -------------------------------------------
    def _sampler(self):
        while True:
            time.sleep(1)
            s = self.engine.fetcher.stats
            cur = {
                "network": s["network_requests"],
                "cache": s["l1_fresh_hits"] + s["l2_fresh_hits"] + s["singleflight_shared"] + s["backoff_skips"],
                "r304": s["revalidated_304"],
                "bytes": s["bytes_down"],
            }
            d = {k: max(0, cur[k] - self.prev.get(k, 0)) for k in cur}
            self.prev = cur
            with self.lock:
                self.series.append({"t": time.time(), **d})

    # ---- state snapshot ---------------------------------------------------
    def state(self, since: int, with_cache: bool):
        e, f = self.engine, self.engine.fetcher
        now = time.time()
        sources = []
        for name, src in list(e.sources.items()):
            rate = e.rates.get(name)
            last = e.last.get(name, {})
            st = e.state.get(name)
            sources.append({
                "src": src,
                "value": (st.get("value") or "")[:300],
                "baseline": st.get("hash") is not None,
                "interval": rate.interval if rate else None,
                "ewma_gap": rate.ewma_gap if rate else None,
                "next_in": (last["next_due"] - now) if last.get("next_due") else None,
                "last": {k: v for k, v in last.items() if k not in ("next_due", "value")},
            })
        fs = f.stats
        req = fs["requests"]
        with self.lock:
            log = [x for x in self.log if x["id"] > since]
            series = list(self.series)
        settings = {k: self.cfg[sec].get(k) for k, (sec, *_rest) in SETTINGS.items()}
        return {
            "now": now,
            "running": e.running,
            "uptime": (now - self.started_at) if self.started_at and e.running else 0,
            "settings": settings,
            "settings_meta": {k: {"min": m[2], "max": m[3], "step": m[4], "help": m[5], "int": m[1] is int}
                              for k, m in SETTINGS.items()},
            "ai": {"enabled": e.ai.enabled, "has_key": bool(e.ai.key), "small": e.ai.small, "big": e.ai.big,
                   "filter_prompt": e.ai.cfg.get("filter_prompt", ""), "summarize": bool(e.ai.cfg.get("summarize"))},
            "sources": sources,
            "fetch": dict(fs),
            "engine": dict(te.STATS),
            "avoided_pct": (100 * (1 - fs["network_requests"] / req)) if req else None,
            "l1": {"bytes": f.l1_bytes, "max": f.l1_max, "entries": len(f.l1)},
            "series": series,
            "log": log,
            "cache": f.entries() if with_cache else None,
        }

    # ---- actions ----------------------------------------------------------
    def start(self):
        self.engine.start(webhooks=bool(self.cfg["settings"].get("webhook_port")))
        self.started_at = time.time()
        self.note("Engine started")

    def stop(self):
        self.engine.shutdown(close=False)
        self.note("Engine stopped")

    def set_setting(self, key, value):
        sec, typ, lo, hi, *_ = SETTINGS[key]
        v = max(lo, min(hi, typ(value)))
        self.cfg[sec][key] = v
        e, f = self.engine, self.engine.fetcher
        if key == "max_trust":
            f.max_trust = v
        elif key == "share_window":
            e.share_window = v
        elif key == "heuristic_cap":
            f.heuristic_cap = v
        elif key == "memory_mb":
            f.l1_max = int(v * (1 << 20))
        elif key == "backoff_base":
            f.backoff_base = v
        elif key == "backoff_max":
            f.backoff_max = v
        elif key == "timeout":
            f.pool.timeout = v
        elif key == "per_host_min_gap":
            f.host_gap = v
        elif key == "batch_window":
            e.batch_window = v
        elif key == "workers":
            e.workers = v
        return v

    def set_ai(self, d):
        ai = self.engine.ai
        if "api_key" in d and d["api_key"]:
            self.api_key = ai.key = d["api_key"].strip()      # memory only, never saved/exported
        for k in ("filter_prompt", "summarize", "small_model", "big_model", "enabled"):
            if k in d:
                ai.cfg[k] = d[k]
        ai.enabled = bool(ai.cfg.get("enabled"))
        ai.small = ai.cfg.get("small_model", ai.small)
        ai.big = ai.cfg.get("big_model", ai.big)
        self.cfg["ai"] = dict(ai.cfg)

    def upsert_source(self, src, reset):
        src = clean_source(src)
        self.engine.add_source(src, reset_state=reset)
        self.cfg["source"] = list(self.engine.sources.values())
        self.note(f"Source '{src['name']}' saved" + (" (state reset)" if reset else ""))

    def remove_source(self, name):
        self.engine.remove_source(name)
        self.cfg["source"] = list(self.engine.sources.values())
        self.note(f"Source '{name}' removed")

    def test_source(self, src, bypass):
        """Fetch + extract + evaluate rules once, without firing anything."""
        src = clean_source(src)
        f = self.engine.fetcher
        t0 = time.time()
        r = f.fetch(src["url"], headers=src.get("headers", {}), force=bypass,
                    min_fresh=0 if bypass else float(src.get("share_window", self.engine.share_window)))
        out = {"via": r.via, "status": r.status, "ms": round((time.time() - t0) * 1000, 1),
               "bytes_down": r.bytes_down, "body_size": len(r.body or b""), "error": r.error,
               "fresh_for": max(0, r.fresh_until - time.time())}
        ent = f.peek(src["url"])
        if ent:
            out.update(etag=ent.etag, last_modified=ent.last_modified, content_type=ent.content_type)
        if r.body is None:
            return out
        out["body_preview"] = r.body[:1500].decode("utf-8", "replace")
        try:
            ex = te.extract(src, r.body)
        except Exception as ex_err:
            out["extract_error"] = str(ex_err)
            return out
        rules = src.get("rules", [])
        if "items" in ex:
            items = ex["items"]
            out["items_total"] = len(items)
            out["items"] = [{"id": str(i.get("id"))[:80], "title": str(i.get("title"))[:160],
                             "passes_rules": te.passes_rules(rules, {"title": str(i.get("title", "")),
                                                                     "summary": str(i.get("summary", ""))})}
                            for i in items[:25]]
        else:
            prev = self.engine.state.get(src["name"]).get("value")
            out["value"] = ex["value"][:1000]
            out["previous_value"] = prev
            out["would_fire_vs_previous"] = (prev is not None and prev != ex["value"] and
                                             te.passes_rules(rules, {"value": ex["value"], "old_value": prev,
                                                                     "title": src.get("label", src["name"])}))
        return out

    def poll_now(self, name):
        return self.engine.poll_now(name)

    def push(self, name, body: str):
        return self.engine.push(name, body.encode())

    def reset_stats(self):
        self.engine.fetcher.reset_stats()
        te.STATS.clear()
        self.prev = {}
        with self.lock:
            self.series.clear()
        self.note("Stats reset")

    def clear_cache(self, also_state):
        self.engine.fetcher.clear()
        if also_state:
            for n in list(self.engine.sources):
                self.engine.state.forget(n)
                src = self.engine.sources[n]
                self.engine.rates[n] = self.engine._new_rate(src)
        self.note("Cache cleared" + (" + source baselines/schedules reset" if also_state else ""))

    def export_toml(self):
        cfg = {k: v for k, v in self.cfg.items()}
        cfg["source"] = list(self.engine.sources.values())
        cfg["ai"] = {k: v for k, v in self.engine.ai.cfg.items() if k != "api_key"}
        return to_toml(cfg)


# --------------------------------------------------------------------------- #
def clean_source(src: dict) -> dict:
    out = {}
    for k, v in src.items():
        if v is None or v == "" or v == [] or v == {}:
            continue
        if k in ("min_interval", "max_interval", "poll_fraction", "share_window", "backoff"):
            v = float(v)
        out[k] = v
    if not out.get("name"):
        raise ValueError("source needs a name")
    if out.get("type", "html") != "push" and not out.get("url"):
        raise ValueError("source needs a url")
    out.setdefault("type", "html")
    if out["type"] != "push":
        out.setdefault("min_interval", 60.0)
        out.setdefault("max_interval", 3600.0)
        if out["min_interval"] > out["max_interval"]:
            raise ValueError("min_interval must be <= max_interval")
    for r in out.get("rules", []):
        if r.get("op") not in ("keyword_any", "keyword_none", "regex", "below", "above", "drop_pct", "rise_pct"):
            raise ValueError(f"unknown rule op {r.get('op')!r}")
    return out


def _tv(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, str):
        return json.dumps(v)
    if isinstance(v, list):
        return "[" + ", ".join(_tv(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{ " + ", ".join(f"{k} = {_tv(x)}" for k, x in v.items()) + " }"
    return json.dumps(str(v))


def to_toml(cfg: dict) -> str:
    lines = []
    for sec in ("settings", "cache", "ai"):
        if cfg.get(sec):
            lines.append(f"[{sec}]")
            lines += [f"{k} = {_tv(v)}" for k, v in cfg[sec].items()]
            lines.append("")
    for arr in ("source", "actions"):
        for item in cfg.get(arr, []):
            lines.append(f"[[{arr}]]")
            lines += [f"{k} = {_tv(v)}" for k, v in item.items()]
            lines.append("")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
ICON_SVG = b"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 192 192">
<rect width="192" height="192" rx="40" fill="#191919"/>
<rect x="38" y="104" width="22" height="50" rx="5" fill="#338ced"/>
<rect x="72" y="78" width="22" height="76" rx="5" fill="#338ced"/>
<rect x="106" y="58" width="22" height="96" rx="5" fill="#338ced"/>
<rect x="140" y="38" width="22" height="116" rx="5" fill="#e76624"/>
</svg>"""

MANIFEST = json.dumps({
    "name": "Trigger Engine", "short_name": "Triggers", "start_url": "/", "display": "standalone",
    "background_color": "#111213", "theme_color": "#191919",
    "icons": [{"src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any"}],
}).encode()

LOGIN_PAGE = b"""<!DOCTYPE html><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Trigger Engine</title><body style="font:16px system-ui;padding:28px;background:#111213;color:#efefef">
<h2>Not signed in</h2><p>Open the full link printed in the terminal where <code>gui.py</code> is running
(it ends in <code>?token=...</code>). You only need to do this once per phone or browser.</p></body>"""

LOCAL_HOSTS = {"127.0.0.1", "localhost", "[::1]"}


def make_handler(app: App, token: str | None = None):
    html_path = os.path.join(HERE, "gui.html")

    class H(BaseHTTPRequestHandler):
        def _send(self, code, body, ctype="application/json", extra=None):
            if not isinstance(body, (bytes, bytearray)):
                body = json.dumps(body, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Frame-Options", "DENY")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _authed(self) -> bool:
            if token is None:
                # local mode: refuse other Host names (blocks DNS-rebinding pages)
                host = (self.headers.get("Host") or "").rsplit(":", 1)[0]
                return host in LOCAL_HOSTS
            cookies = dict(c.strip().split("=", 1) for c in (self.headers.get("Cookie") or "").split(";") if "=" in c)
            return hmac.compare_digest(cookies.get("te_token", ""), token)

        def do_GET(self):
            path, _, qs = self.path.partition("?")
            q = dict(p.split("=", 1) for p in qs.split("&") if "=" in p)
            if path == "/manifest.json":
                return self._send(200, MANIFEST, "application/manifest+json")
            if path == "/icon.svg":
                return self._send(200, ICON_SVG, "image/svg+xml")
            if token is not None and path == "/" and "token" in q:
                if hmac.compare_digest(q["token"], token):     # log in once, then drop the token from the URL
                    self.send_response(303)
                    self.send_header("Set-Cookie", f"te_token={token}; Path=/; Max-Age=31536000; HttpOnly; SameSite=Strict")
                    self.send_header("Location", "/")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
            if not self._authed():
                return self._send(401, LOGIN_PAGE if path == "/" else {"error": "not signed in"},
                                  "text/html; charset=utf-8" if path == "/" else "application/json")
            if path == "/":
                with open(html_path, "rb") as fh:
                    return self._send(200, fh.read(), "text/html; charset=utf-8")
            if path == "/api/state":
                return self._send(200, app.state(int(q.get("since", 0)), q.get("cache") == "1"))
            if path == "/api/export":
                return self._send(200, app.export_toml().encode(), "text/plain; charset=utf-8")
            self._send(404, {"error": "not found"})

        def do_POST(self):
            if not self._authed():
                return self._send(401, {"error": "not signed in"})
            # simple CSRF guard: only accept JSON from our own page
            if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
                return self._send(415, {"error": "json only"})
            try:
                d = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                p = self.path
                if p == "/api/start":
                    app.start(); r = {"ok": True}
                elif p == "/api/stop":
                    app.stop(); r = {"ok": True}
                elif p == "/api/setting":
                    r = {"value": app.set_setting(d["key"], d["value"])}
                elif p == "/api/ai":
                    app.set_ai(d); r = {"ok": True}
                elif p == "/api/source":
                    app.upsert_source(d["src"], bool(d.get("reset"))); r = {"ok": True}
                elif p == "/api/source/remove":
                    app.remove_source(d["name"]); r = {"ok": True}
                elif p == "/api/test":
                    r = app.test_source(d["src"], bool(d.get("bypass")))
                elif p == "/api/poll":
                    r = app.poll_now(d["name"])
                elif p == "/api/push":
                    r = {"new": app.push(d["name"], d.get("body", "{}"))}
                elif p == "/api/reset_stats":
                    app.reset_stats(); r = {"ok": True}
                elif p == "/api/clear_cache":
                    app.clear_cache(bool(d.get("state"))); r = {"ok": True}
                elif p == "/api/import":
                    app.reload(tomllib.loads(d["toml"])); app.note("Config imported"); r = {"ok": True}
                else:
                    return self._send(404, {"error": "not found"})
                self._send(200, r)
            except Exception as ex:
                self._send(400, {"error": f"{type(ex).__name__}: {ex}"})

        def log_message(self, *a):
            pass

    return H


def lan_ip() -> str | None:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sk:
            sk.connect(("10.255.255.255", 1))   # no packet is sent; just picks the outbound interface
            return sk.getsockname()[0]
    except OSError:
        return None


def load_token(path: str, given: str | None) -> str:
    if given:
        return given
    try:
        with open(path) as fh:
            t = fh.read().strip()
            if len(t) >= 16:
                return t
    except FileNotFoundError:
        pass
    t = secrets.token_urlsafe(24)
    with open(path, "w") as fh:
        fh.write(t)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    return t


def open_browser(url: str):
    try:
        if os.environ.get("TERMUX_VERSION"):            # Android / Termux
            subprocess.Popen(["termux-open-url", url])
        else:
            webbrowser.open(url)
    except Exception:
        pass


def main():
    ap = argparse.ArgumentParser(description="Live test dashboard for the trigger engine")
    ap.add_argument("config", nargs="?")
    ap.add_argument("--port", type=int, default=8800)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--autostart", action="store_true", help="start polling immediately")
    ap.add_argument("--remote", action="store_true",
                    help="listen on the network (phone access); requires the token link")
    ap.add_argument("--host", help="bind address (default 127.0.0.1, or 0.0.0.0 with --remote)")
    ap.add_argument("--token", help="login token for --remote (default: generated once, saved in .gui_token)")
    ap.add_argument("--new-token", action="store_true", help="replace the saved token (signs out every device)")
    a = ap.parse_args()
    cfg = {}
    if a.config:
        with open(a.config, "rb") as fh:
            cfg = tomllib.load(fh)
    host = a.host or ("0.0.0.0" if a.remote else "127.0.0.1")
    remote = a.remote or host not in ("127.0.0.1", "localhost", "::1")
    token = None
    if remote:
        tok_path = os.path.join(os.getcwd(), ".gui_token")
        if a.new_token and os.path.exists(tok_path):
            os.remove(tok_path)
        token = load_token(tok_path, a.token)
    app = App(cfg)
    if a.autostart:
        app.start()
    srv = ThreadingHTTPServer((host, a.port), make_handler(app, token))
    local_url = f"http://127.0.0.1:{a.port}" + (f"/?token={token}" if token else "")
    print(f"[gui] dashboard on this device: {local_url}")
    if remote:
        ip = lan_ip()
        if ip:
            print(f"[gui] from your phone (same Wi-Fi): http://{ip}:{a.port}/?token={token}")
        print("[gui] the token link signs a browser in once; keep it private. Ctrl+C to quit.")
    else:
        print("[gui] local only. Use --remote to open it from your phone. Ctrl+C to quit.")
    if not a.no_browser:
        threading.Timer(0.8, lambda: open_browser(local_url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    app.engine.shutdown(close=True)


if __name__ == "__main__":
    main()
