# Offline sites crawler

A single-site deep mirror crawler with a live dashboard, ready to run as a
[Render](https://render.com) web service. It mirrors every reachable page and
asset under one host, extracts code snippets and gallery previews, and lets
you download the result as a zip when the crawl finishes.

![dashboard](https://img.shields.io/badge/status-ready%20for%20Render-e3a85a)

## Deploy to Render

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy?repo=https://github.com/exu-coder/offline-sites-crawler)

The repo includes a `render.yaml` blueprint. Render will install
`requirements.txt`, start `python app.py`, and route traffic to the dashboard.
The service binds to `0.0.0.0:$PORT` automatically.

### Endpoints

| Path | Purpose |
|---|---|
| `/` | Live dashboard |
| `/status.json` | Crawl progress and the last 300 log lines |
| `/healthz` | Render health check |
| `/download.zip` | Zip of the mirror, available after the crawl finishes |

## Configuration

| Env var | Default | Description |
|---|---|---|
| `PORT` | `9090` | Set automatically by Render |
| `HOST` | `0.0.0.0` | Bind address |
| `START_URL` | `https://uiverse.io/` | Site to mirror |
| `CRAWL_ROOT` | `./uiverse` | Output directory (use `/tmp/...` on Render) |
| `THREADS_PER_SITE` | `256` | Worker threads |
| `MAX_URLS` | `0` | `0` means unlimited |

## Run locally

```bash
pip install -r requirements.txt
python app.py --dash-port 9090 --threads-per-site 32 --max-urls 0
```

Open <http://localhost:9090> while it runs. The crawl resumes from files
already present under `CRAWL_ROOT`.

## Notes

- Render's free plan sleeps after inactivity and has ephemeral storage. The
  crawl restarts on the next wake/deploy. Use a paid instance plus a Render
  disk if you need the mirror to survive restarts.
- `curl_cffi` impersonates Chrome to get past Cloudflare. Without it the
  crawler falls back to the standard library (gzip/deflate + redirects).
- A finished crawl produces `uiverse.zip` in `CRAWL_ROOT`, served at
  `/download.zip`.

## Credits

- Dashboard activity indicator adapted from
  [Uiverse.io by aryamitra06](https://uiverse.io/aryamitra06/silent-lion-21) (MIT).
- Typeface: [Source Serif 4](https://fonts.google.com/specimen/Source+Serif+4) (SIL OFL).
