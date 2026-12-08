# Trigger engine: cached polling

Watches websites, feeds and APIs and fires actions when something meaningful changes, while sending as few requests as possible. Python 3.11+, standard library only.

- `fetcher.py`: the polling and caching layer (usable on its own)
- `trigger_engine.py`: scheduler, change detection, rules, optional AI step, actions
- `gui.py` + `gui.html`: live test dashboard (runs the real engine in your browser)
- `test/`: a local mock site and a config that exercises every cache layer

## Run

```
python3 trigger_engine.py config.toml               # run forever
python3 trigger_engine.py config.toml --duration 60 # run, then print stats
python3 trigger_engine.py config.toml --once        # one pass
```

## Live test dashboard

```
python3 gui.py                     # start empty and add sources in the browser
python3 gui.py config.toml         # start from a config
python3 gui.py config.toml --port 8800 --autostart --no-browser
python3 gui.py config.toml --remote  # reachable from your phone, token login
```

It opens `http://127.0.0.1:8800`. Without `--remote` it only listens on your own machine. From there you can:

- **Add, edit and remove sources** while the engine runs, including a rule builder
- **Test fetch:** fetch a live URL once and see what the regex or JSON path extracts, which feed items pass your rules, whether it would fire, cache headers, and a raw body preview. Tick "Bypass cache freshness" to force a request.
- **Adjust variables live** with a slider or number box per setting: `max_trust`, `share_window`, `heuristic_cap`, `memory_mb`, backoff, `timeout`, `per_host_min_gap`, `batch_window`, `workers`
- **Watch it run:** a requests-per-second chart (cache vs network), headline stats, a per-source table (last result, interval, learned change gap, next poll), and a live log you can filter to polls, network-only, alerts or errors
- **Poll now / Send test webhook** buttons per source, a cache inspector, Reset stats, Clear cache
- **Export and import** the config as TOML, so you can save a tuned setup and run it headless with `trigger_engine.py`
- **AI step:** switch it on, paste an API key (kept in memory only, never exported), and set the filter criteria

## Use it on your phone

The dashboard is phone-friendly: the sources table turns into cards, the chart is touch-friendly, and you can add it to your home screen (Share → Add to Home Screen on iPhone; ⋮ → Add to Home screen on Android).

**Option A: engine on a computer, dashboard on your phone (iPhone or Android)**

1. On the computer: `python3 gui.py config.toml --remote`
2. It prints a link like `http://192.168.1.20:8800/?token=...`. Open it on your phone while on the same Wi-Fi.
3. The phone stays signed in after that (the token is saved in a cookie). Add the page to your home screen.

- The token is saved in `.gui_token` so the link keeps working across restarts. Use `--new-token` to sign every device out.
- **Away from home:** install [Tailscale](https://tailscale.com) (free) on the computer and the phone, then use the computer's Tailscale IP in the link. Don't port-forward the dashboard to the internet.
- Keep the computer awake while it runs.

**Option B: run everything on an Android phone (Termux)**

1. Install **Termux** and **Termux:API** from F-Droid (the Play Store version of Termux is outdated).
2. In Termux: `pkg update && pkg install python termux-api`
3. Copy the unzipped folder to the phone, for example `termux-setup-storage` then `cp -r ~/storage/downloads/trigger-engine ~/`.
4. `cd ~/trigger-engine && bash start-android.sh`. The dashboard opens in your browser.

`start-android.sh` holds a wake lock so polling continues with the screen off. Expect some extra battery drain; raise `min_interval` on sources to reduce it.

**iPhone only (no computer):** iOS pauses apps like a-Shell or Pyto as soon as you switch to Safari, so the engine can't keep running on the phone itself. Use Option A with a computer, a Raspberry Pi or a small cloud server that stays on.

## How a poll is answered (cheapest first)

| Layer | What it does |
|---|---|
| Single-flight | Triggers polling the same URL at the same moment share one request |
| Memory (L1) | LRU of hot responses, capped by `memory_mb` |
| Disk (L2) | SQLite; bodies stored compressed and content-addressed (identical pages stored once); survives restarts |
| Freshness | Honors `Cache-Control: max-age`, `Expires` and the Last-Modified heuristic, capped at `max_trust` seconds. `share_window` lets many triggers reuse one fetch even when the server says no-cache |
| Revalidation | Sends `If-None-Match` / `If-Modified-Since`; a 304 costs almost nothing |
| Body hash | A 200 with the same bytes as last time skips parsing entirely |
| Negative cache | Errors back off exponentially with jitter; 429/503 honor `Retry-After`; the last good copy is served meanwhile |
| Transport | Keep-alive connection pool, gzip/deflate, per-host gap between requests |

**Learned schedule:** each source tracks how often its content *really* changes (ignoring noise like timestamps) and polls about 4× per expected change (`poll_fraction = 0.25`), between `min_interval` and `max_interval`, never before its cached copy goes stale, with ±10% jitter.

## Config

```toml
[settings]
db = "triggers.db"
batch_window = 30          # seconds; events are batched before AI/actions
per_host_min_gap = 1.0     # politeness gap per host
workers = 4
webhook_port = 8080        # optional push endpoint: POST /hook/<source>
webhook_secret = "change-me"

[cache]
db = "cache.db"
memory_mb = 32
max_trust = 300            # never trust a server's max-age beyond this
share_window = 5           # triggers on one URL reuse a fetch this recent
heuristic_cap = 120
backoff_base = 5
backoff_max = 1800
connections_per_host = 4
timeout = 20

[[source]]
name = "gpu_price"
label = "GPU price"
url = "https://example.com/product/123"
type = "html"              # html | json | rss | push
regex = "class=\"price\">\\$([\\d.,]+)<"
min_interval = 60
max_interval = 3600
poll_fraction = 0.25
rules = [{ op = "drop_pct", value = 10 }]

[[source]]
name = "outages"
url = "https://example.com/status.rss"
type = "rss"
min_interval = 120
max_interval = 1800
rules = [{ op = "keyword_any", value = ["outage", "fiber cut"] }]

[[actions]]
type = "print"             # also: file (path), webhook (url)
```

Rule ops: `keyword_any`, `keyword_none`, `regex`, `below`, `above`, `drop_pct`, `rise_pct`.
JSON sources: `path = "a.b.0.c"`, or `items_path`, `id_field` and `title_field` for lists.

The optional `[ai]` block (`enabled`, `filter_prompt`, `summarize`) batches events into one small-model filter call and one large-model summary call, with results cached. It needs `ANTHROPIC_API_KEY`.

## Test locally

```
python3 test/mock_site.py 8765 &
python3 trigger_engine.py test/test_config.toml --duration 20
```
