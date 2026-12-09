# Offline mirror crawler (GitHub Actions)

Deep-mirrors UI component / prompt / snippet sites — one site per crawler
run, one GitHub Release per site with the full clone as a split tarball.

## Files

| File | Purpose |
|---|---|
| `crawl_all.py` | Single-site deep crawler (std lib + Brotli; Playwright optional) |
| `requirements.txt` | `Brotli>=1.1.0`, `playwright>=1.42.0` |
| `.github/workflows/crawl-one.yml` | One site per run; scheduled matrix over all 23 sites |
| `run.txt` | Local quick-start commands |

Site list (23): `stylosheet.com`, `btns.dev`, `css-loaders.com`,
`codefronts.com/components`, `library.aimran.es`, `csslayout.io`,
`flyonui.com`, `preline.co`, `mambaui.com`, `merakiui.com`, `hyperui.dev`,
`daisyui.com`, `tailspark.co`, `flowrift.com`, `ui.shadcn.com`,
`magicui.design`, `ui.aceternity.com`, `reactbits.dev`, `21st.dev`,
`opensourceui.in`, `animata.design`, `animateui.xyz`, `goodui.dev`.

## Local run

```bash
pip install -r requirements.txt
python -m playwright install chromium ffmpeg   # only needed for --render

python crawl_all.py https://daisyui.com/ --max-urls 0 --no-serve \
  --parallel 1 --threads-per-site 32 --root ./offline-sites --no-render
```

`--max-urls 0` means **unlimited** (every reachable page and asset). The
crawler recursively parses HTML/CSS/JS/JSON/source-maps/manifests for more
URLs, extracts every code snippet (`<pre><code>`, plain `<pre>`, and
standalone `<code>` blocks) to `_snippets/<host>/` plus a
standalone preview in `_gallery/<host>/` (indexed in `_snippets/<host>/INDEX.md`),
writes per-page sidecars under `_meta/<host>/`, rewrites absolute URLs to
relative paths, and logs failures to `_errors.log`. Re-running in the same
directory skips files already on disk (resume).

## Trigger one site manually (GitHub Actions)

UI: **Actions → “Crawl one site (offline mirror)” → Run workflow** →
enter `site` (e.g. `daisyui.com`) and `render` (true/false) → Run.

CLI:

```bash
gh workflow run crawl-one.yml -f site=daisyui.com -f render=false
gh workflow run crawl-one.yml -f site=ui.shadcn.com -f render=true
```

Each manual run crawls exactly that one site on its own runner
(5h50m timeout, under GitHub's 6h cap), then publishes a Release tagged
`crawl-<slug>-<timestamp>` containing the split archive + `SHA256SUMS.txt`.
Re-running a site first restores its latest release, so the crawl resumes
instead of starting over.

## Trigger all 23 sites (schedule)

The workflow runs on a cron at **03:00 UTC daily**
(`schedule: cron: "0 3 * * *"` on the default branch). A small `resolve`
job expands the schedule into a 23-entry matrix — one independent job per
site, each with its own runner/budget and its recommended `render` flag —
with `fail-fast: false`, so one site timing out never cancels the others.

## Download and reassemble a release

Download every `<slug>.tar.gz.*` part plus `SHA256SUMS.txt` into one
directory (e.g. slug `daisyui-com`), then:

```bash
cat daisyui-com.tar.gz.* > daisyui-com.tar.gz
sha256sum -c SHA256SUMS.txt
tar -xzf daisyui-com.tar.gz
```

The extracted tree is the crawl root: `<host>/…` (mirrored site),
`_snippets/<host>/INDEX.md`, `_gallery/<host>/`, `_meta/<host>/`.
Serve it with any static server, or open files via `file://`.

## Render guidance

| Sites | Render? | Reason |
|---|---|---|
| `csslayout.io`, `css-loaders.com`, `btns.dev`, `stylosheet.com` | No | Static HTML/CSS only |
| `hyperui.dev`, `merakiui.com`, `mambaui.com`, `flyonui.com`, `preline.co`, `daisyui.com`, `tailspark.co`, `flowrift.com` | No | Static HTML + CSS/JS files; raw fetch captures all |
| `codefronts.com/components`, `library.aimran.es` | No | Static assets |
| `ui.shadcn.com`, `magicui.design`, `ui.aceternity.com`, `reactbits.dev`, `21st.dev`, `opensourceui.in`, `animata.design`, `animateui.xyz`, `goodui.dev` | Yes | Next.js / React / Vite SPA — needs headless render for hydrated DOM and dynamic JS chunks |

The scheduled matrix already encodes these flags; manual runs must set
`render` explicitly.

### 21st.dev specifically: run twice

1. `gh workflow run crawl-one.yml -f site=21st.dev -f render=false`
   (~1h — grabs every asset and the raw HTML)
2. `gh workflow run crawl-one.yml -f site=21st.dev -f render=true`
   (restores the first mirror, skips existing assets, re-renders the HTML
   pages to hydrated DOM — finishes well under 6h)

## Notes

- **Why one site per run:** GitHub's 6-hour job cap kills any
  “all 23 sites in one run” job; each site gets its own runner and budget.
- **Why Releases, not artifacts:** the 500 MB Actions-artifact cap kills
  “upload everything as artifact”. Releases allow 2 GB per file and many
  files, so output is split into ≤1.9 GB parts (`tar.gz.aa`, `.ab`, …).
- **Resume caveat:** on GitHub a re-run restores the latest release for
  that slug before crawling, then skips files already present. A job killed
  by the 350-minute timeout is cancelled before packaging, so that partial
  progress is lost — re-run the single site to continue from the last
  completed release.
