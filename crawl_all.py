#!/usr/bin/env python3
import argparse, gzip, json, os, queue, re, socket, ssl, sys, threading, time, zlib
import http.client, http.server, functools, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from html import escape as html_escape

START = "https://uiverse.io/"
ROOT = os.environ.get("CRAWL_ROOT", "./uiverse")
UA = ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36")
HEADERS = {"User-Agent": UA, "Accept": "*/*",
           "Accept-Encoding": "gzip, deflate",
           "Accept-Language": "en-US,en;q=0.9",
           "Connection": "keep-alive"}

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE

TEXTUAL_EXT = (".html", ".htm", ".css", ".js", ".mjs", ".cjs", ".json",
               ".map", ".svg", ".xml", ".webmanifest", ".txt", ".md")
JUNK = re.compile(r'[\s`${}()<>,\\|^\[\]]|%23|%20')

RE_ATTR = re.compile(
    r'(?:href|src|data-src|data-href|data-bg|data-url|data-img|data-image|'
    r'poster|action|formaction|background|cite|longdesc|usemap|'
    r'data-lazy|data-original|data-thumb|data-image-src)\s*=\s*'
    r'["\']([^"\']+)["\']', re.I)
RE_SRCSET = re.compile(r'(?:srcset|data-srcset|imagesrcset)\s*=\s*["\']([^"\']+)["\']', re.I)
RE_LINK = re.compile(r'<link\b[^>]*>', re.I)
RE_META = re.compile(r'<meta\b[^>]*>', re.I)
RE_STYLE = re.compile(r'<style[^>]*>(.*?)</style>', re.I | re.S)
RE_INLINE_STYLE = re.compile(r'style\s*=\s*["\']([^"\']*)["\']', re.I)
RE_CSS_URL = re.compile(r'url\(\s*["\']?([^"\')]+)["\']?\s*\)', re.I)
RE_CSS_IMPORT = re.compile(r'@import\s+(?:url\(\s*)?["\']([^"\')]+)["\']', re.I)
RE_JS_PATH = re.compile(
    r'["\'`]((?:\.{0,2}/)?[A-Za-z0-9_\-./@%+]+\.'
    r'(?:js|mjs|cjs|css|png|jpe?g|gif|svg|webp|avif|ico|woff2?|ttf|otf|eot|'
    r'mp4|webm|mp3|ogg|wav|json|webmanifest|wasm|onnx|map|pdf|glb|gltf))'
    r'(?:\?[^"\'`]*)?["\'`]', re.I)
RE_JS_IMPORT = re.compile(r'(?:import|require)\s*\(\s*["\']([^"\']+)["\']\s*\)', re.I)
RE_JS_NEWURL = re.compile(r'new\s+URL\s*\(\s*["\']([^"\']+)["\']\s*,\s*import\.meta\.url\s*\)', re.I)
RE_SRCDOC = re.compile(r'srcdoc\s*=\s*["\']([^"\']+)["\']', re.I)
RE_JSON_KEYS = re.compile(
    r'"(?:src|href|url|image|icon|logo|path|file|thumbnail|preview)"\s*:\s*'
    r'"([^"]+)"', re.I)
RE_CODE_BLOCK = re.compile(
    r'<pre[^>]*>\s*<code[^>]*>(.*?)</code>\s*</pre>'
    r'|<code[^>]*class\s*=\s*["\'][^"\']*'
    r'(?:language-|hljs|prism|shiki)[^"\']*["\'][^>]*>(.*?)</code>',
    re.I | re.S)
RE_TITLE = re.compile(r'<title[^>]*>(.*?)</title>', re.I | re.S)
RE_H1 = re.compile(r'<h1[^>]*>(.*?)</h1>', re.I | re.S)
RE_SNIP_LANG_CLASS = re.compile(
    r'class\s*=\s*["\'][^"\']*language-([A-Za-z0-9_+-]+)', re.I)


def safe_dirname(n):
    return re.sub(r'[^A-Za-z0-9._-]', '_', n)


def host_of(u):
    return urllib.parse.urlparse(u).netloc.lower()


HOST = host_of(START)
DOMAIN = HOST[4:] if HOST.startswith("www.") else HOST


def in_scope(h):
    h = h.lower()
    return h == DOMAIN or h.endswith("." + DOMAIN)


def norm_url(u, base):
    u = (u or "").strip().strip('"').strip("'")
    if not u or u.startswith(("data:", "mailto:", "tel:", "javascript:",
                              "#", "blob:", "about:")):
        return None
    try:
        absu = urllib.parse.urljoin(base, u)
        p = urllib.parse.urlparse(absu)
    except Exception:
        return None
    if p.scheme not in ("http", "https"):
        return None
    if not in_scope(p.netloc):
        return None
    if JUNK.search(p.path):
        return None
    path = p.path or "/"
    if not path.endswith("/") and "." not in path.split("/")[-1]:
        path += "/"
    return urllib.parse.urlunparse((p.scheme, p.netloc, path, "", p.query, ""))


def local_path(url):
    p = urllib.parse.urlparse(url)
    path = p.path or "/"
    if path.endswith("/") or path == "":
        path += "index.html"
    if not path.startswith("/"):
        path = "/" + path
    if p.query:
        q = re.sub(r'[^A-Za-z0-9._=-]', '_', p.query)[:80]
        path += "__" + q
    safe = "/".join(s.replace(":", "_").replace("@", "_") for s in path.split("/"))
    return os.path.join(ROOT, safe_dirname(p.netloc), safe.lstrip("/"))


def rel_from(a_dir, b):
    try:
        return os.path.relpath(b, a_dir)
    except Exception:
        return b


def strip_tags(s):
    return re.sub(r'<[^>]+>', '', s).strip()


class ConnPool:
    def __init__(self, per_host=512):
        self.per_host = per_host
        self.pools = {}
        self.lock = threading.Lock()

    def _q(self, key):
        with self.lock:
            q = self.pools.get(key)
            if q is None:
                q = queue.LifoQueue(maxsize=self.per_host)
                self.pools[key] = q
            return q

    def acquire(self, scheme, host):
        q = self._q((scheme, host))
        try:
            return q.get_nowait()
        except queue.Empty:
            if scheme == "https":
                return http.client.HTTPSConnection(host, timeout=10, context=ctx)
            return http.client.HTTPConnection(host, timeout=10)

    def release(self, scheme, host, conn):
        q = self._q((scheme, host))
        try:
            q.put_nowait(conn)
        except queue.Full:
            try: conn.close()
            except Exception: pass

    def drop_all(self):
        with self.lock:
            for q in self.pools.values():
                while True:
                    try:
                        c = q.get_nowait()
                        try: c.close()
                        except Exception: pass
                    except queue.Empty:
                        break
            self.pools.clear()


POOL = ConnPool(per_host=512)


class HttpErr(Exception):
    pass


def fetch(url, depth=0):
    p = urllib.parse.urlparse(url)
    target = (p.path or "/") + ("?" + p.query if p.query else "")
    last = None
    for attempt in range(2):
        conn = POOL.acquire(p.scheme, p.netloc)
        try:
            conn.request("GET", target, headers=HEADERS)
            r = conn.getresponse()
            data = r.read()
            status = r.status
            enc = (r.getheader("Content-Encoding") or "").lower()
            ctype = r.getheader("Content-Type") or ""
            loc = r.getheader("Location")
            if r.will_close:
                try: conn.close()
                except Exception: pass
            else:
                POOL.release(p.scheme, p.netloc, conn)
        except Exception as e:
            try: conn.close()
            except Exception: pass
            last = e
            continue

        if status in (301, 302, 303, 307, 308) and loc and depth < 6:
            return fetch(urllib.parse.urljoin(url, loc), depth + 1)
        if status >= 400:
            if status >= 500:
                last = HttpErr(f"HTTP {status}")
                continue
            raise HttpErr(f"HTTP {status}")
        if enc == "gzip":
            try: data = gzip.decompress(data)
            except Exception: pass
        elif enc == "deflate":
            try: data = zlib.decompress(data)
            except zlib.error:
                try: data = zlib.decompress(data, -zlib.MAX_WBITS)
                except Exception: pass
        elif enc == "br":
            try:
                import brotli
                data = brotli.decompress(data)
            except Exception: pass
        return data, ctype
    raise last if last else HttpErr("unknown")


class Renderer:
    def __init__(self):
        from playwright.sync_api import sync_playwright
        self._pw = sync_playwright().start()
        self.browser = self._pw.chromium.launch(headless=True, args=[
            "--disable-gpu", "--disable-dev-shm-usage",
            "--no-sandbox", "--disable-setuid-sandbox",
            "--disable-images", "--blink-settings=imagesEnabled=false",
            "--disable-extensions", "--disable-background-timer-throttling",
            "--disable-renderer-backgrounding",
            "--disable-backgrounding-occluded-windows",
        ])
        self._lock = threading.Lock()

    def render(self, url, timeout=12000):
        captured = []
        with self._lock:
            context = self.browser.new_context(
                user_agent=UA,
                java_script_enabled=True,
                bypass_csp=True,
            )
            context.route(
                "**/*.{png,jpg,jpeg,gif,webp,avif,svg,ico,woff,woff2,ttf,otf,eot,mp4,webm,mp3,ogg,wav}",
                lambda route: route.abort())
            page = context.new_page()
            page.on("request", lambda req: captured.append(req.url))
            try:
                page.goto(url, wait_until="domcontentloaded", timeout=timeout)
                try:
                    page.wait_for_load_state("networkidle", timeout=2500)
                except Exception:
                    pass
                html = page.content()
                final_url = page.url
            finally:
                try: context.close()
                except Exception: pass
        return html, captured, final_url

    def close(self):
        try: self.browser.close()
        except Exception: pass
        try: self._pw.stop()
        except Exception: pass


RENDERER = None


def extract_assets(text, base, ctype=""):
    urls = set()
    for rx in (RE_ATTR, RE_SRCDOC):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base)
            if n: urls.add(n)
    for m in RE_SRCSET.finditer(text):
        for part in m.group(1).split(","):
            bits = part.strip().split()
            if bits:
                n = norm_url(bits[0], base)
                if n: urls.add(n)
    for rx_tag in (RE_LINK, RE_META):
        for tag in rx_tag.findall(text):
            for a in RE_ATTR.finditer(tag):
                n = norm_url(a.group(1), base)
                if n: urls.add(n)
    for rx in (RE_CSS_URL, RE_CSS_IMPORT):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base)
            if n: urls.add(n)
    for m in RE_STYLE.finditer(text):
        for mm in RE_CSS_URL.finditer(m.group(1)):
            n = norm_url(mm.group(1), base)
            if n: urls.add(n)
    for m in RE_INLINE_STYLE.finditer(text):
        for mm in RE_CSS_URL.finditer(m.group(1)):
            n = norm_url(mm.group(1), base)
            if n: urls.add(n)
    for rx in (RE_JS_PATH, RE_JS_IMPORT, RE_JS_NEWURL):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base)
            if n: urls.add(n)
    if "json" in ctype or base.endswith((".json", ".webmanifest", ".map")):
        for m in RE_JSON_KEYS.finditer(text):
            n = norm_url(m.group(1), base)
            if n: urls.add(n)
    return urls


def extract_snippets(html):
    out = []
    for i, m in enumerate(RE_CODE_BLOCK.finditer(html)):
        raw = m.group(1) or m.group(2) or ""
        if not raw.strip() or len(raw) > 250_000:
            continue
        code = (raw.replace("&lt;", "<").replace("&gt;", ">")
                    .replace("&quot;", '"').replace("&#39;", "'")
                    .replace("&amp;", "&"))
        lang = ""
        mm = RE_SNIP_LANG_CLASS.search(m.group(0))
        if mm:
            lang = mm.group(1).lower()
        else:
            c = code.lstrip()
            if c.startswith("<"): lang = "html"
            elif c.startswith(("function ", "const ", "let ", "import ", "export ")): lang = "js"
            elif c.startswith(("class ", "@tailwind", ".")): lang = "css"
        out.append({"index": i, "lang": lang, "code": code})
    return out


def build_preview(page_url, page_title, sn, css_files, js_files):
    gallery_dir = os.path.join(ROOT, "_gallery", safe_dirname(HOST))
    css_tags = "\n".join(
        f'<link rel="stylesheet" href="{html_escape(rel_from(gallery_dir, c))}">'
        for c in css_files[:100])
    js_tags = "\n".join(
        f'<script src="{html_escape(rel_from(gallery_dir, j))}"></script>'
        for j in js_files[:100])
    body = sn["code"]
    if sn["lang"] == "css":
        body = f"<style>{body}</style>"
    elif sn["lang"] in ("js", "ts", "tsx", "jsx"):
        body = f"<script type='module'>{body}</script>"
    title = html_escape((page_title or "") + f" — snippet #{sn['index']}")
    return f"""<!doctype html>
<html><head><meta charset="utf-8"><title>{title}</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
{css_tags}
{js_tags}
<style>
body {{ margin:0; padding:2rem; background:#fafafa; font-family: system-ui, sans-serif; }}
.demo-wrap {{ max-width: 960px; margin: 0 auto; }}
.hdr {{ font: 12px/1.4 ui-monospace, monospace; color:#666; margin-bottom: 1rem; }}
.hdr a {{ color:#2563eb; }}
</style></head><body><div class="demo-wrap">
<div class="hdr">from <a href="{html_escape(page_url)}" target="_blank">{html_escape(page_url)}</a>
 &middot; snippet #{sn['index']} ({sn['lang'] or '?'})</div>
{body}</div></body></html>"""


def rewrite_links(html, page_url, file_path):
    domain = host_of(page_url)
    pat = re.compile(r'((?:https?:)?//' + re.escape(domain) + r'(?::\d+)?)([^\s"\'()<>]*)', re.I)
    def repl(m):
        full = m.group(1) + m.group(2)
        try:
            p = urllib.parse.urlparse(full if "://" in full else "https:" + full)
            target = local_path(urllib.parse.urlunparse(
                ("https", p.netloc, p.path or "/", "", p.query, "")))
            if os.path.exists(target):
                return rel_from(os.path.dirname(file_path), target)
        except Exception:
            pass
        return m.group(0)
    return pat.sub(repl, html)


class Dash:
    def __init__(self):
        self.lock = threading.Lock()
        self.ok = self.err = self.skip = 0
        self.visited = 0
        self.bytes = 0
        self.start = time.time()
        self.samples = []
        self.log_lines = []
        self.finished = False

    def hit(self, kind, nbytes=0, visited=0, msg=None):
        with self.lock:
            if kind == "ok": self.ok += 1
            elif kind == "err": self.err += 1
            elif kind == "skip": self.skip += 1
            self.bytes += nbytes
            self.visited = visited or self.visited
            now = time.time()
            self.samples.append((now, self.ok + self.skip))
            if len(self.samples) > 400:
                self.samples = self.samples[-400:]
            if msg:
                ts = time.strftime("%H:%M:%S")
                self.log_lines.append(f"[{ts}] {msg}")
                if len(self.log_lines) > 500:
                    self.log_lines = self.log_lines[-500:]

    def status(self):
        with self.lock:
            elapsed = time.time() - self.start
            done = self.ok + self.skip
            rate = done / elapsed if elapsed > 0 else 0
            inst = 0.0
            if len(self.samples) >= 2:
                t0, c0 = self.samples[0]
                t1, c1 = self.samples[-1]
                if t1 > t0:
                    inst = (c1 - c0) / (t1 - t0)
            return {
                "elapsed": elapsed,
                "ok": self.ok,
                "skip": self.skip,
                "err": self.err,
                "done": done,
                "visited": self.visited,
                "rate_avg": rate,
                "rate_now": inst,
                "bytes": self.bytes,
                "mb": self.bytes / (1024 * 1024),
                "finished": self.finished,
                "tail": "\n".join(self.log_lines[-80:]),
            }


DASH = Dash()


DASHBOARD_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>uiverse crawler · live dashboard</title>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Playfair+Display:ital,wght@0,700;0,800;0,900;1,700&family=DM+Mono:wght@400;500&display=swap" rel="stylesheet">
  <style>
    * { margin: 0; padding: 0; box-sizing: border-box; }
    html { font-size: 16px; }
    body, h1, h2, h3, h4, h5, h6, p, span, div, a, button,
    .k, .v, .label, .hint, .title, .uiverse-btn, .uiverse-btn .text,
    .shred-wrapper, .btn-delete {
      font-family: 'Playfair Display', 'Georgia', 'Times New Roman', serif;
      font-weight: 700;
      -webkit-font-smoothing: antialiased;
      -moz-osx-font-smoothing: grayscale;
    }
    body {
      background: #08080d;
      background-image:
        radial-gradient(ellipse 70% 50% at 10% 0%, #12122a 0%, transparent 55%),
        radial-gradient(ellipse 60% 50% at 95% 100%, #16162e 0%, transparent 50%),
        linear-gradient(180deg, #08080d 0%, #0a0a12 100%);
      background-attachment: fixed;
      color: #e8ecf5;
      min-height: 100vh;
      display: flex;
      justify-content: center;
      padding: 3rem 3.5rem 4rem;
    }
    body::after {
      content: '';
      position: fixed;
      inset: 0;
      pointer-events: none;
      opacity: 0.025;
      background-image: url("data:image/svg+xml,%3Csvg viewBox='0 0 200 200' xmlns='http://www.w3.org/2000/svg'%3E%3Cfilter id='n'%3E%3CfeTurbulence type='fractalNoise' baseFrequency='0.9' numOctaves='3'/%3E%3C/filter%3E%3Crect width='100%25' height='100%25' filter='url(%23n)'/%3E%3C/svg%3E");
      z-index: 9999;
    }
    .dashboard { width: 100%; max-width: 1480px; display: flex; flex-direction: column; gap: 2rem; min-width: 0; }
    .header { display: flex; align-items: flex-end; justify-content: space-between; gap: 2rem; padding-bottom: 1.75rem; border-bottom: 1px solid rgba(255,255,255,0.07); }
    .header-left h1 { font-weight: 900; font-size: 3.4rem; line-height: 1; letter-spacing: -0.03em; color: #f6f8ff; }
    .header-left h1 .accent { color: #8fa4ff; font-style: italic; font-weight: 700; }
    .header-left .subtitle { font-weight: 700; font-style: italic; font-size: 0.85rem; letter-spacing: 0.12em; text-transform: uppercase; color: #5f6784; margin-top: 12px; padding-left: 2px; }
    .header-right { display: flex; align-items: center; gap: 2.5rem; }
    .live-badge { display: flex; align-items: center; gap: 10px; background: rgba(24,24,42,0.9); border: 1px solid #2e2e4a; border-radius: 100px; padding: 10px 22px 10px 16px; font-weight: 700; font-size: 0.75rem; letter-spacing: 0.12em; text-transform: uppercase; color: #a8aec8; }
    .live-badge .dot { width: 8px; height: 8px; background: #34d399; border-radius: 50%; box-shadow: 0 0 14px #34d399; animation: pulse 1.8s ease-in-out infinite; }
    .live-badge.stale .dot { background: #fbbf24; box-shadow: 0 0 14px #fbbf24; animation: none; }
    @keyframes pulse { 0%,100% { opacity: 1; transform: scale(1); } 50% { opacity: 0.3; transform: scale(0.8); } }
    .clock { font-weight: 700; font-size: 1.15rem; color: #8a92ae; font-variant-numeric: tabular-nums; letter-spacing: 0.02em; white-space: nowrap; }
    .clock span { color: #4d5570; font-size: 0.8rem; margin-right: 8px; text-transform: uppercase; letter-spacing: 0.12em; font-style: italic; }
    .grid-primary { display: grid; grid-template-columns: repeat(4, minmax(0,1fr)); gap: 1.5rem; }
    .stat-card { background: linear-gradient(165deg, rgba(24,24,42,0.95), rgba(14,14,26,0.95)); border: 1px solid rgba(255,255,255,0.07); border-radius: 22px; padding: 2rem 2rem 2.2rem; position: relative; overflow: hidden; transition: border-color 0.3s, transform 0.3s; box-shadow: 0 24px 60px -24px rgba(0,0,0,0.85), inset 0 1px 0 rgba(255,255,255,0.04); min-width: 0; }
    .stat-card:hover { border-color: rgba(124,140,255,0.3); transform: translateY(-4px); }
    .stat-card .k { font-weight: 700; font-style: italic; font-size: 0.78rem; letter-spacing: 0.1em; text-transform: uppercase; color: #6e7694; margin-bottom: 14px; display: flex; align-items: center; gap: 8px; white-space: nowrap; }
    .stat-card .k::before { content: ''; width: 5px; height: 5px; border-radius: 50%; background: currentColor; opacity: 0.6; flex-shrink: 0; }
    .stat-card .v { font-family: 'DM Mono', monospace; font-weight: 700; font-size: 3.4rem; line-height: 1; letter-spacing: -0.02em; color: #ffffff; font-variant-numeric: tabular-nums; word-break: break-word; }
    .stat-card.blue .v { color: #9db0ff; }
    .stat-card.amber .v { color: #fcc56b; }
    .stat-card.green .v { color: #5eead4; }
    .progress-section { background: rgba(14,14,24,0.7); border: 1px solid rgba(255,255,255,0.06); border-radius: 22px; padding: 1.8rem 2rem 2rem; }
    .progress-labels { display: flex; justify-content: space-between; align-items: flex-end; margin-bottom: 16px; }
    .progress-labels .title { font-weight: 700; font-style: italic; font-size: 0.78rem; letter-spacing: 0.1em; text-transform: uppercase; color: #6e7694; }
    .progress-labels .pct { font-family: 'DM Mono', monospace; font-weight: 700; font-size: 2.6rem; line-height: 0.9; color: #9db0ff; font-variant-numeric: tabular-nums; letter-spacing: -0.02em; }
    .bar { background: rgba(10,10,18,0.9); border-radius: 100px; height: 18px; overflow: hidden; border: 1px solid rgba(255,255,255,0.06); box-shadow: inset 0 2px 10px rgba(0,0,0,0.8); }
    .bar > div { height: 100%; width: 0%; border-radius: 100px; background: linear-gradient(90deg, #4f5bd5, #7c8cff, #a78bfa); box-shadow: 0 0 24px rgba(124,140,255,0.65); transition: width 0.5s cubic-bezier(0.2,0.9,0.3,1); position: relative; }
    .bar > div::after { content: ""; position: absolute; inset: 0; background: linear-gradient(90deg, transparent, rgba(255,255,255,0.4), transparent); animation: shimmer 2.2s infinite; }
    @keyframes shimmer { 0% { transform: translateX(-100%); } 100% { transform: translateX(100%); } }
    .grid-secondary { display: grid; grid-template-columns: repeat(4, minmax(0,1fr)); gap: 1.5rem; }
    .metric { background: rgba(18,18,30,0.8); border: 1px solid rgba(255,255,255,0.06); border-radius: 18px; padding: 1.4rem 1.6rem; display: flex; align-items: center; gap: 16px; transition: background 0.25s, border-color 0.25s, transform 0.25s; min-width: 0; }
    .metric:hover { background: rgba(24,24,42,0.95); border-color: rgba(124,140,255,0.25); transform: translateY(-2px); }
    .metric .icon { width: 44px; height: 44px; border-radius: 13px; display: flex; align-items: center; justify-content: center; flex-shrink: 0; font-weight: 700; font-size: 1.15rem; }
    .metric.green .icon { background: rgba(94,234,212,0.1); color: #5eead4; }
    .metric.amber .icon { background: rgba(252,197,107,0.1); color: #fcc56b; }
    .metric.red .icon { background: rgba(248,113,113,0.1); color: #f87171; }
    .metric.blue .icon { background: rgba(157,176,255,0.1); color: #9db0ff; }
    .metric .text { display: flex; flex-direction: column; gap: 4px; min-width: 0; }
    .metric .text .k { font-weight: 700; font-style: italic; font-size: 0.72rem; letter-spacing: 0.08em; text-transform: uppercase; color: #6e7694; white-space: nowrap; }
    .metric .text .v { font-family: 'DM Mono', monospace; font-weight: 700; font-size: 1.55rem; color: #eef1fa; line-height: 1; font-variant-numeric: tabular-nums; }
    .bottom-row { display: grid; grid-template-columns: minmax(0,1fr) 360px; gap: 1.5rem; align-items: stretch; }
    .log-panel { background: #0c0c16; border: 1px solid rgba(255,255,255,0.07); border-radius: 22px; padding: 1.6rem 1.8rem; display: flex; flex-direction: column; min-height: 0; min-width: 0; }
    .log-header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 16px; flex-shrink: 0; }
    .log-header .label { display: flex; align-items: center; gap: 10px; font-weight: 700; font-style: italic; font-size: 0.75rem; letter-spacing: 0.1em; text-transform: uppercase; color: #6e7694; }
    .log-header .label::before { content: ''; width: 8px; height: 8px; border-radius: 50%; background: #7c8cff; box-shadow: 0 0 12px #7c8cff; }
    .log-header .hint { font-weight: 700; font-style: italic; font-size: 0.72rem; color: #3f465c; letter-spacing: 0.04em; }
    pre { background: transparent; border: none; padding: 0; font-family: 'DM Mono', monospace; font-weight: 500; font-size: 0.8rem; line-height: 1.8; color: #94a0be; flex: 1; overflow-y: auto; white-space: pre-wrap; word-break: break-word; max-height: 280px; }
    pre::-webkit-scrollbar { width: 6px; }
    pre::-webkit-scrollbar-track { background: #0c0c16; border-radius: 10px; }
    pre::-webkit-scrollbar-thumb { background: #2e3450; border-radius: 10px; }
    .download-card { background: linear-gradient(165deg, rgba(30,30,58,0.95), rgba(16,16,30,0.95)); border: 1px solid rgba(124,140,255,0.25); border-radius: 22px; padding: 2rem 1.8rem; display: flex; flex-direction: column; justify-content: space-between; gap: 1.5rem; position: relative; overflow: hidden; }
    .download-card .icon-large { width: 56px; height: 56px; border-radius: 16px; background: rgba(124,140,255,0.12); display: flex; align-items: center; justify-content: center; color: #9db0ff; }
    .download-card .icon-large svg { width: 26px; height: 26px; fill: none; stroke: currentColor; stroke-width: 2; stroke-linecap: round; stroke-linejoin: round; }
    .download-card h3 { font-weight: 800; font-size: 1.7rem; line-height: 1.15; letter-spacing: -0.01em; color: #f4f6ff; }
    .download-card p { font-weight: 700; font-style: italic; font-size: 0.85rem; line-height: 1.6; color: #7d85a0; margin-top: 8px; }
    .uiverse-btn { height: 45px; width: 95px; cursor: pointer; background: #ff0021; border: none; border-radius: 30px; overflow: hidden; display: block; margin: 0 auto; padding: 0; }
    .uiverse-btn .button-content { transform: translateY(-45px); transition: all 250ms ease-in-out; }
    .uiverse-btn .svg-container, .uiverse-btn .text-container { height: 45px; width: 100%; display: flex; justify-content: center; align-items: center; }
    .uiverse-btn .text-container .text { font-size: 13px; color: #fff; font-weight: 700; opacity: 1; transition: opacity ease-in-out 250ms; letter-spacing: 0.02em; }
    .uiverse-btn .download-icon { height: 25px; width: 25px; fill: #fff; opacity: 0; transition: opacity ease-in-out 250ms; }
    .uiverse-btn:hover .button-content { transform: translateY(0px); }
    .uiverse-btn:hover .text { opacity: 0; }
    .uiverse-btn:hover .download-icon { opacity: 1; }
    @media (max-width: 999px) {
      body { padding: 2rem 1.5rem 3rem; }
      .grid-primary, .grid-secondary { grid-template-columns: repeat(2, minmax(0,1fr)); }
      .bottom-row { grid-template-columns: minmax(0,1fr); }
      .header { flex-wrap: wrap; }
      .header-left h1 { font-size: 2.4rem; }
      .stat-card .v { font-size: 2.4rem; }
    }
    @media (max-width: 560px) {
      .grid-primary, .grid-secondary { grid-template-columns: 1fr; }
      .header-left h1 { font-size: 2rem; }
      .header-right { width: 100%; justify-content: space-between; }
    }
  </style>
</head>
<body>
  <div class="dashboard">
    <header class="header">
      <div class="header-left">
        <h1>uiverse <span class="accent">crawler</span></h1>
        <div class="subtitle">Live Crawl Dashboard</div>
      </div>
      <div class="header-right">
        <div class="live-badge" id="live-badge"><span class="dot"></span> Live · Auto-refresh</div>
        <div class="clock"><span>Uptime</span><span id="elapsed">—</span></div>
      </div>
    </header>

    <div class="grid-primary">
      <div class="stat-card"><div class="k">Elapsed Time</div><div class="v" id="elapsed-main">—</div></div>
      <div class="stat-card blue"><div class="k">Pages Done</div><div class="v" id="done">—</div></div>
      <div class="stat-card amber"><div class="k">Crawl Rate</div><div class="v" id="rate">—</div></div>
      <div class="stat-card green"><div class="k">Downloaded</div><div class="v" id="mb">—</div></div>
    </div>

    <div class="progress-section">
      <div class="progress-labels">
        <span class="title">Overall Crawl Progress</span>
        <span class="pct" id="pct-label">0%</span>
      </div>
      <div class="bar"><div id="prog" style="width:0%"></div></div>
    </div>

    <div class="grid-secondary">
      <div class="metric green"><div class="icon">✓</div><div class="text"><span class="k">OK Responses</span><span class="v" id="ok">—</span></div></div>
      <div class="metric amber"><div class="icon">⏭</div><div class="text"><span class="k">Skipped (Cached)</span><span class="v" id="skip">—</span></div></div>
      <div class="metric red"><div class="icon">✕</div><div class="text"><span class="k">Errors</span><span class="v" id="err">—</span></div></div>
      <div class="metric blue"><div class="icon">◎</div><div class="text"><span class="k">Total Visited</span><span class="v" id="visited">—</span></div></div>
    </div>

    <div class="bottom-row">
      <div class="log-panel">
        <div class="log-header">
          <div class="label">Live Log Stream</div>
          <div class="hint">auto-scroll · tail</div>
        </div>
        <pre id="log">waiting for data …</pre>
      </div>

      <div class="download-card">
        <div>
          <div class="icon-large">
            <svg viewBox="0 0 24 24">
              <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4" />
              <polyline points="7 10 12 15 17 10" />
              <line x1="12" y1="15" x2="12" y2="3" />
            </svg>
          </div>
          <h3 style="margin-top: 1.2rem;">Full Mirror</h3>
          <p>Download the complete crawled Uiverse component library as a single archive.</p>
        </div>
        <a href="/download.zip" style="display:block; text-decoration:none;">
          <button class="uiverse-btn" type="button">
            <div class="button-content">
              <div class="svg-container">
                <svg class="download-icon" xmlns="http://www.w3.org/2000/svg" width="24" height="24" viewBox="0 0 24 24">
                  <path d="M19.479 10.092c-.212-3.951-3.473-7.092-7.479-7.092-4.005 0-7.267 3.141-7.479 7.092-2.57.463-4.521 2.706-4.521 5.408 0 3.037 2.463 5.5 5.5 5.5h13c3.037 0 5.5-2.463 5.5-5.5 0-2.702-1.951-4.945-4.521-5.408zm-7.479 6.908l-4-4h3v-4h2v4h3l-4 4z"></path>
                </svg>
              </div>
              <div class="text-container">
                <div class="text">Download</div>
              </div>
            </div>
          </button>
        </a>
      </div>
    </div>
  </div>

  <script>
    (function() {
      const el = {
        badge:       document.getElementById('live-badge'),
        elapsed:     document.getElementById('elapsed'),
        elapsedMain: document.getElementById('elapsed-main'),
        done:        document.getElementById('done'),
        rate:        document.getElementById('rate'),
        mb:          document.getElementById('mb'),
        ok:          document.getElementById('ok'),
        skip:        document.getElementById('skip'),
        err:         document.getElementById('err'),
        visited:     document.getElementById('visited'),
        prog:        document.getElementById('prog'),
        log:         document.getElementById('log'),
        pctLabel:    document.getElementById('pct-label')
      };
      const fmtInt  = n => (n == null) ? '—' : Number(n).toLocaleString('en-US');
      const fmtMb   = n => (n == null) ? '—' : Number(n).toFixed(1) + ' MB';
      const fmtRate = n => (n == null) ? '—' : Number(n).toFixed(1) + '/s';
      const fmtPct  = n => (n == null) ? '0%' : Number(n).toFixed(1) + '%';
      let lastUpdate = Date.now();

      function updateUI(s) {
        if (!s) return;
        const ev = s.elapsed_hms ?? '—';
        el.elapsed.textContent = ev;
        el.elapsedMain.textContent = ev;
        el.done.textContent = fmtInt(s.done);
        el.rate.textContent = fmtRate(s.rate_now);
        el.mb.textContent   = fmtMb(s.mb);
        const pct = Math.min(100, s.pct ?? 0);
        el.prog.style.width     = pct + '%';
        el.pctLabel.textContent = fmtPct(pct);
        el.ok.textContent      = fmtInt(s.ok);
        el.skip.textContent    = fmtInt(s.skip);
        el.err.textContent     = fmtInt(s.err);
        el.visited.textContent = fmtInt(s.visited);
        if (s.tail != null) {
          el.log.textContent = s.tail;
          el.log.scrollTop = el.log.scrollHeight;
        }
        lastUpdate = Date.now();
        if (s.finished) {
          el.badge.classList.add('stale');
          el.badge.innerHTML = '<span class="dot"></span> Finished';
        } else {
          el.badge.classList.remove('stale');
          el.badge.innerHTML = '<span class="dot"></span> Live · Auto-refresh';
        }
      }

      async function fetchStatus() {
        try {
          const r = await fetch('/status.json', { cache: 'no-store' });
          if (!r.ok) throw new Error('HTTP ' + r.status);
          updateUI(await r.json());
        } catch (e) {
          if (Date.now() - lastUpdate > 5000) {
            el.badge.classList.add('stale');
            el.badge.innerHTML = '<span class="dot"></span> Stale';
          }
        }
      }

      fetchStatus();
      const timer = setInterval(fetchStatus, 700);
      window.addEventListener('beforeunload', () => clearInterval(timer));
    })();
  </script>
</body>
</html>"""


class Job:
    def __init__(self, do_render=False, max_urls=0):
        self.visited = set()
        self.q = queue.Queue()
        self.lock = threading.Lock()
        self.count = self.ok = self.err = 0
        self.do_render = do_render
        self.max_urls = max_urls
        self._snippet_buffer = []
        self._snippet_lock = threading.Lock()
        self._buffer_flush_every = 100
        self._existing = set()
        self._css_cache = []
        self._js_cache = []
        self._cache_built = False

        base = os.path.join(ROOT, safe_dirname(HOST))
        self.snippets_dir = os.path.join(ROOT, "_snippets", safe_dirname(HOST))
        self.gallery_dir = os.path.join(ROOT, "_gallery", safe_dirname(HOST))
        self.meta_dir = os.path.join(ROOT, "_meta", safe_dirname(HOST))
        self.errors_path = os.path.join(base, "_errors.log")
        for d in (base, self.snippets_dir, self.gallery_dir, self.meta_dir):
            os.makedirs(d, exist_ok=True)
        self.index_path = os.path.join(self.snippets_dir, "INDEX.md")
        self._index_lock = threading.Lock()
        if not os.path.exists(self.index_path):
            with open(self.index_path, "w", encoding="utf-8") as f:
                f.write(f"# Snippets — {HOST}\n\n")
        self._preload_existing()

    def _preload_existing(self):
        site_root = os.path.join(ROOT, safe_dirname(HOST))
        if not os.path.isdir(site_root):
            self._cache_built = True
            return
        for dirpath, _, files in os.walk(site_root):
            for name in files:
                full = os.path.join(dirpath, name)
                self._existing.add(full)
                if name.endswith(".css"):
                    self._css_cache.append(full)
                elif name.endswith((".js", ".mjs")):
                    self._js_cache.append(full)
        self._cache_built = True

    def add(self, u):
        with self.lock:
            if u in self.visited:
                return
            if self.max_urls and len(self.visited) >= self.max_urls:
                return
            self.visited.add(u)
        self.q.put(u)

    def _log_err(self, url, msg):
        try:
            with open(self.errors_path, "a", encoding="utf-8") as f:
                f.write(f"{url}\t{msg}\n")
        except Exception:
            pass

    def _write_meta(self, url, status, ctype, size, assets):
        p = urllib.parse.urlparse(url)
        slug = (p.path or "/").strip("/").replace("/", "__") or "index"
        if p.query:
            slug += "__" + re.sub(r'[^A-Za-z0-9]', "_", p.query)[:40]
        fp = os.path.join(self.meta_dir, slug + ".json")
        try:
            with open(fp, "w", encoding="utf-8") as f:
                json.dump({"url": url, "status": status, "content_type": ctype,
                           "size_bytes": size, "asset_count": len(assets),
                           "assets": sorted(assets)}, f, indent=2)
        except Exception:
            pass

    def process(self, url):
        lp = local_path(url)
        os.makedirs(os.path.dirname(lp), exist_ok=True)
        ext = os.path.splitext(lp)[1].lower()

        if (self.do_render and RENDERER is not None
                and url.endswith("/") and lp not in self._existing):
            try:
                html, net_urls, final_url = RENDERER.render(url)
                with open(lp, "wb") as f:
                    f.write(html.encode("utf-8"))
                self._existing.add(lp)
                net_assets = set()
                for nu in net_urls:
                    nn = norm_url(nu, final_url)
                    if nn:
                        net_assets.add(nn)
                        self.add(nn)
                assets = extract_assets(html, final_url, "text/html")
                for a in assets:
                    self.add(a)
                title_m = RE_TITLE.search(html) or RE_H1.search(html)
                page_title = strip_tags(title_m.group(1)) if title_m else ""
                snips = extract_snippets(html)
                self._save_snippets(url, page_title, snips)
                try:
                    new_html = rewrite_links(html, final_url, lp)
                    with open(lp, "w", encoding="utf-8") as f:
                        f.write(new_html)
                except Exception:
                    pass
                self._write_meta(url, 200, "text/html", len(html), assets | net_assets)
                with self.lock:
                    self.count += 1
                    self.ok += 1
                DASH.hit("ok", len(html), len(self.visited), f"RENDER {url}")
                return
            except Exception as e:
                self._log_err(url, f"render: {e}")

        if lp in self._existing or os.path.isfile(lp):
            try:
                with open(lp, "rb") as f:
                    data = f.read()
            except Exception:
                data = b""
            self._existing.add(lp)
            with self.lock:
                self.count += 1
                self.ok += 1
            DASH.hit("skip", len(data), len(self.visited), f"SKIP {url}")
            if not data:
                return
            ctype = ""
            skipped = True
        else:
            try:
                data, ctype = fetch(url)
            except Exception as e:
                with self.lock:
                    self.err += 1
                self._log_err(url, str(e))
                DASH.hit("err", 0, len(self.visited), f"ERR  {url} {e}")
                return
            with open(lp, "wb") as f:
                f.write(data)
            self._existing.add(lp)
            with self.lock:
                self.count += 1
                self.ok += 1
            DASH.hit("ok", len(data), len(self.visited), f"OK   {url}")
            skipped = False

        textual = ext in TEXTUAL_EXT or any(
            k in (ctype or "").lower() for k in
            ("text", "json", "javascript", "css", "xml", "svg",
             "webmanifest", "x-javascript"))
        if not textual or not data:
            self._write_meta(url, 200, ctype, len(data), set())
            return

        try:
            text = data.decode("utf-8", errors="replace")
        except Exception:
            text = ""

        assets = extract_assets(text, url, ctype)
        for a in assets:
            self.add(a)

        if "html" in (ctype or "").lower() or ext in (".html", ".htm"):
            title_m = RE_TITLE.search(text) or RE_H1.search(text)
            page_title = strip_tags(title_m.group(1)) if title_m else ""
            snips = extract_snippets(text)
            self._save_snippets(url, page_title, snips)
            try:
                new_html = rewrite_links(text, url, lp)
                with open(lp, "w", encoding="utf-8") as f:
                    f.write(new_html)
            except Exception:
                pass

        self._write_meta(url, 200, ctype, len(data), assets)

    def _save_snippets(self, page_url, page_title, snippets):
        if not snippets:
            return
        if not self._cache_built:
            self._preload_existing()
        slug = (urllib.parse.urlparse(page_url).path or "/").strip("/").replace("/", "__") or "index"
        q = urllib.parse.urlparse(page_url).query
        if q:
            slug += "__" + re.sub(r'[^A-Za-z0-9]', "_", q)[:40]
        for sn in snippets:
            lang = sn["lang"] or "txt"
            fn_txt = f"{slug}__snip{sn['index']:03d}.{lang}.txt"
            txt_path = os.path.join(self.snippets_dir, fn_txt)
            with open(txt_path, "w", encoding="utf-8") as f:
                f.write(sn["code"])
            fn_html = f"{slug}__snip{sn['index']:03d}.html"
            gallery_path = os.path.join(self.gallery_dir, fn_html)
            with open(gallery_path, "w", encoding="utf-8") as f:
                f.write(build_preview(page_url, page_title, sn,
                                      self._css_cache, self._js_cache))
            with self._snippet_lock:
                self._snippet_buffer.append(
                    (page_url, page_title, sn, txt_path, gallery_path))
                if len(self._snippet_buffer) >= self._buffer_flush_every:
                    self._flush_snippet_buffer()

    def _flush_snippet_buffer(self):
        if not self._snippet_buffer:
            return
        buf = self._snippet_buffer
        self._snippet_buffer = []
        with open(self.index_path, "a", encoding="utf-8") as f:
            for page_url, page_title, sn, txt_path, gallery_path in buf:
                f.write(f"## {sn['index']:03d}  ·  `{sn['lang'] or '?'}`  ·  {page_title or page_url}\n\n")
                f.write(f"- source : <{page_url}>\n")
                f.write(f"- txt    : `{os.path.relpath(txt_path, self.snippets_dir)}`\n")
                f.write(f"- gallery: `{os.path.relpath(gallery_path, self.gallery_dir)}`\n\n")
                f.write("```" + (sn['lang'] or "") + "\n")
                f.write(sn["code"][:800])
                if len(sn["code"]) > 800:
                    f.write("\n… (truncated)")
                f.write("\n```\n\n")

    def run(self):
        self.add(START)
        while True:
            try:
                url = self.q.get(timeout=0.1)
            except queue.Empty:
                with self.lock:
                    if self.q.empty():
                        with self._snippet_lock:
                            self._flush_snippet_buffer()
                        return
                continue
            try:
                self.process(url)
            except Exception as e:
                with self.lock:
                    self.err += 1
                self._log_err(url, f"unexpected: {e}")
                DASH.hit("err", 0, len(self.visited), f"ERR  {url} {e}")
            finally:
                self.q.task_done()


def pre_resolve(host):
    try:
        socket.getaddrinfo(host, 443, proto=socket.IPPROTO_TCP)
    except Exception:
        pass


class Handler(http.server.SimpleHTTPRequestHandler):
    extensions_map = {
        **http.server.SimpleHTTPRequestHandler.extensions_map,
        ".js": "application/javascript", ".mjs": "application/javascript",
        ".wasm": "application/wasm", ".webmanifest": "application/manifest+json",
        ".svg": "image/svg+xml", ".woff2": "font/woff2",
        ".avif": "image/avif", ".onnx": "application/octet-stream",
        ".zip": "application/zip",
    }
    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()


def make_zip():
    zip_path = os.path.join(ROOT, "uiverse.zip")
    if os.path.exists(zip_path):
        try: os.remove(zip_path)
        except Exception: pass
    import zipfile
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for dirpath, _, files in os.walk(ROOT):
            for name in files:
                if name == "uiverse.zip":
                    continue
                full = os.path.join(dirpath, name)
                arc = os.path.relpath(full, ROOT)
                zf.write(full, arc)
    return zip_path


def dashboard_server(port):
    from http.server import BaseHTTPRequestHandler

    class DashHandler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            if self.path in ("/", "/index.html"):
                body = DASHBOARD_HTML.encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/status.json":
                s = DASH.status()
                h = int(s["elapsed"] // 3600)
                m = int((s["elapsed"] % 3600) // 60)
                sec = int(s["elapsed"] % 60)
                pct = 100.0 * s["done"] / max(1, s["visited"])
                payload = {
                    "elapsed_hms": f"{h:02d}:{m:02d}:{sec:02d}",
                    "ok": s["ok"], "skip": s["skip"], "err": s["err"],
                    "done": s["done"], "visited": s["visited"],
                    "rate_now": s["rate_now"], "rate_avg": s["rate_avg"],
                    "mb": s["mb"], "pct": pct,
                    "finished": s["finished"],
                    "tail": s["tail"],
                }
                body = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/download.zip":
                zip_path = os.path.join(ROOT, "uiverse.zip")
                if not os.path.exists(zip_path):
                    zip_path = make_zip()
                self.send_response(200)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Disposition", 'attachment; filename="uiverse.zip"')
                self.send_header("Content-Length", str(os.path.getsize(zip_path)))
                self.end_headers()
                with open(zip_path, "rb") as f:
                    while True:
                        chunk = f.read(65536)
                        if not chunk: break
                        self.wfile.write(chunk)
            else:
                self.send_response(404); self.end_headers()

    srv = http.server.ThreadingHTTPServer(("0.0.0.0", port), DashHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    print(f"Dashboard: http://0.0.0.0:{port}/")
    return srv


def serve(base_port):
    site = os.path.join(ROOT, safe_dirname(HOST))
    if not os.path.isdir(site):
        print("No crawled folder found at", site)
        return
    h = functools.partial(Handler, directory=site)
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", base_port), h)
    print(f"Serving {site}\nOpen http://localhost:{base_port}\nCtrl+C to stop")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


def main():
    global RENDERER, ROOT
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=ROOT)
    ap.add_argument("--threads-per-site", type=int, default=256)
    ap.add_argument("--max-urls", type=int, default=0)
    ap.add_argument("--render", action="store_true")
    ap.add_argument("--no-render", action="store_true")
    ap.add_argument("--no-serve", action="store_true")
    ap.add_argument("--serve-only", action="store_true")
    ap.add_argument("--base-port", type=int, default=8080)
    ap.add_argument("--dash-port", type=int, default=9090)
    ap.add_argument("--zip-at-end", action="store_true")
    ap.add_argument("--zip-during", action="store_true")
    args = ap.parse_args()
    ROOT = args.root

    dash_srv = None
    if not args.serve_only:
        dash_srv = dashboard_server(args.dash_port)

    try:
        if not args.serve_only:
            do_render = False
            if not args.no_render:
                try:
                    import playwright  # noqa
                    do_render = True
                except ImportError:
                    if args.render:
                        print("Playwright missing:\n  pip install playwright\n"
                              "  python -m playwright install chromium", file=sys.stderr)
                        sys.exit(1)
            if do_render:
                try:
                    RENDERER = Renderer()
                    print("Renderer: ON (fast mode)")
                except Exception as e:
                    print(f"Renderer failed ({e}); falling back.", file=sys.stderr)
                    RENDERER = None
                    do_render = False

            os.makedirs(ROOT, exist_ok=True)
            pre_resolve(HOST)
            job = Job(do_render=do_render, max_urls=args.max_urls)

            if args.zip_during:
                zip_thread_stop = threading.Event()
                def zip_loop():
                    while not zip_thread_stop.is_set():
                        time.sleep(120)
                        try:
                            make_zip()
                        except Exception:
                            pass
                threading.Thread(target=zip_loop, daemon=True).start()

            t0 = time.time()
            ws = [threading.Thread(target=job.run, daemon=True)
                  for _ in range(args.threads_per_site)]
            for t in ws:
                t.start()
            for t in ws:
                t.join()
            DASH.finished = True
            print(f"\nDONE {HOST}  ok={job.ok} err={job.err} visited={len(job.visited)} "
                  f"in {time.time()-t0:.1f}s")
            if args.zip_at_end or args.zip_during:
                zp = make_zip()
                print(f"ZIP: {zp} ({os.path.getsize(zp)/(1024*1024):.1f} MB)")
            if RENDERER is not None:
                RENDERER.close()
            POOL.drop_all()

        if not args.no_serve:
            serve(args.base_port)
    except KeyboardInterrupt:
        DASH.finished = True
        print("\ninterrupted")


if __name__ == "__main__":
    main()
