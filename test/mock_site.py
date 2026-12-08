"""Local mock 'internet' that exercises every cache layer.

/price   noisy HTML (timestamp + csrf change every hit), price drops over time; no cache headers
/feed    RSS gaining items; Last-Modified + If-Modified-Since -> 304; gzip when asked
/api     JSON that never changes; ETag -> 304; Cache-Control max-age=3
/mirror  byte-identical to /api (tests on-disk body dedup)
/flaky   429 + Retry-After: 2 for the first 3 hits, then 200
/slow    0.5 s response; several triggers watch it (tests single-flight / share window)
"""
import email.utils, gzip, hashlib, sys, threading, time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

START = time.time()
HITS = Counter()
LOCK = threading.Lock()
API = b'{"status": {"level": "ok", "msg": "all good"}, "pad": "' + b"x" * 2000 + b'"}'


def price_page():
    t = time.time() - START
    price = "129.99" if t < 6 else ("119.99" if t < 12 else "99.99")
    return (f"<html><body><span class=ts>{time.strftime('%Y-%m-%dT%H:%M:%S')}</span>"
            f"<input name=csrf value={int(time.time()*1000)}>"
            f"<div class='price'>${price}</div></body></html>").encode()


TITLES = ["Fiber splice crew update", "Weekly newsletter", "OUTAGE: fiber cut on Route 9",
          "Sponsored: buy now", "OUTAGE: OLT down in sector 4"]


def feed_state():
    n = min(2 + int((time.time() - START) // 5), len(TITLES))
    lm = START + (n - 2) * 5
    items = "".join(f"<item><guid>id-{i}</guid><title>{TITLES[i]}</title>"
                    f"<description>{'lorem ipsum ' * 40}</description></item>" for i in range(n))
    return f"<rss><channel>{items}</channel></rss>".encode(), lm


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"          # keep-alive

    def send(self, code, body=b"", headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        p = self.path
        with LOCK:
            HITS[p] += 1
            n = HITS[p]
        gz = "gzip" in self.headers.get("Accept-Encoding", "")
        if p == "/price":
            return self.send(200, price_page())
        if p == "/feed":
            body, lm = feed_state()
            lm_s = email.utils.formatdate(lm, usegmt=True)
            ims = self.headers.get("If-Modified-Since")
            if ims and email.utils.parsedate_to_datetime(ims).timestamp() >= int(lm):
                return self.send(304, headers={"Last-Modified": lm_s})
            h = {"Last-Modified": lm_s, "Cache-Control": "no-cache"}
            if gz:
                body = gzip.compress(body)
                h["Content-Encoding"] = "gzip"
            return self.send(200, body, h)
        if p in ("/api", "/mirror"):
            etag = '"' + hashlib.md5(API).hexdigest() + '"'
            h = {"ETag": etag, "Cache-Control": "max-age=3"}
            if self.headers.get("If-None-Match") == etag:
                return self.send(304, headers=h)
            return self.send(200, API, h)
        if p == "/flaky":
            if n <= 3:
                return self.send(429, b"slow down", {"Retry-After": "2"})
            return self.send(200, b'{"ok": true}')
        if p == "/slow":
            time.sleep(0.5)
            return self.send(200, b'{"temp": 21}')
        if p == "/_hits":
            return self.send(200, repr(dict(HITS)).encode())
        self.send(404)

    def log_message(self, *a):
        pass


ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 8765), H).serve_forever()
