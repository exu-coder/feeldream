#!/usr/bin/env python3
import argparse, gzip, json, os, queue, re, socket, ssl, sys, threading, time, zlib
import http.client, http.server, functools, urllib.parse, hashlib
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
        self.running = True

    def hit(self, kind, nbytes=0, visited=0):
        with self.lock:
            if kind == "ok": self.ok += 1
            elif kind == "err": self.err += 1
            elif kind == "skip": self.skip += 1
            self.bytes += nbytes
            self.visited = visited or self.visited
            now = time.time()
            self.samples.append((now, self.ok + self.skip))
            if len(self.samples) > 200:
                self.samples = self.samples[-200:]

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
            }

    def render(self):
        s = self.status()
        h = int(s["elapsed"] // 3600)
        m = int((s["elapsed"] % 3600) // 60)
        sec = int(s["elapsed"] % 60)
        bar_w = 40
        filled = min(bar_w, int(bar_w * (s["done"] / max(1, s["visited"]))))
        bar = "█" * filled + "░" * (bar_w - filled)
        pct = 100.0 * s["done"] / max(1, s["visited"])
        return (f"\r[{bar}] {pct:5.1f}%  "
                f"{h:02d}:{m:02d}:{sec:02d}  "
                f"ok={s['ok']}  skip={s['skip']}  err={s['err']}  "
                f"rate={s['rate_now']:5.1f}/s (avg {s['rate_avg']:5.1f}/s)  "
                f"{s['mb']:7.1f} MB")


DASH = Dash()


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
                DASH.hit("ok", len(html), len(self.visited))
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
            DASH.hit("skip", len(data), len(self.visited))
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
                DASH.hit("err", 0, len(self.visited))
                return
            with open(lp, "wb") as f:
                f.write(data)
            self._existing.add(lp)
            with self.lock:
                self.count += 1
                self.ok += 1
            DASH.hit("ok", len(data), len(self.visited))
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
                DASH.hit("err", 0, len(self.visited))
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


def dashboard_loop(stop_event):
    while not stop_event.is_set():
        sys.stdout.write(DASH.render())
        sys.stdout.flush()
        time.sleep(0.5)
    sys.stdout.write("\n")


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
    html = """<!doctype html><html><head><meta charset="utf-8">
<title>uiverse crawler</title>
<style>
body{font-family:system-ui,sans-serif;background:#0b0b0f;color:#eaeaea;padding:24px;max-width:960px;margin:0 auto}
h1{font-size:18px;font-weight:600;margin:0 0 16px}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:16px}
.card{background:#16161c;border:1px solid #26262e;border-radius:12px;padding:14px}
.card .k{font-size:11px;color:#888;text-transform:uppercase;letter-spacing:.05em}
.card .v{font-size:22px;font-weight:600;margin-top:4px}
.bar{background:#16161c;border:1px solid #26262e;border-radius:12px;height:12px;overflow:hidden;margin-bottom:8px}
.bar > div{height:100%;background:linear-gradient(90deg,#0a84ff,#5e5ce6);transition:width .3s}
pre{background:#16161c;border:1px solid #26262e;border-radius:12px;padding:14px;font-size:12px;max-height:340px;overflow:auto;white-space:pre-wrap;word-break:break-all}
a.btn{display:inline-block;margin-top:14px;padding:10px 16px;background:#0a84ff;color:#fff;border-radius:10px;text-decoration:none;font-weight:600}
</style></head><body>
<h1>uiverse.io crawler — live dashboard</h1>
<div class="grid">
<div class="card"><div class="k">Elapsed</div><div class="v" id="elapsed">—</div></div>
<div class="card"><div class="k">Done</div><div class="v" id="done">—</div></div>
<div class="card"><div class="k">Rate</div><div class="v" id="rate">—</div></div>
<div class="card"><div class="k">Downloaded</div><div class="v" id="mb">—</div></div>
</div>
<div class="bar"><div id="prog" style="width:0%"></div></div>
<div class="grid">
<div class="card"><div class="k">OK</div><div class="v" id="ok">—</div></div>
<div class="card"><div class="k">Skipped (cached)</div><div class="v" id="skip">—</div></div>
<div class="card"><div class="k">Errors</div><div class="v" id="err">—</div></div>
<div class="card"><div class="k">Visited</div><div class="v" id="visited">—</div></div>
</div>
<pre id="log"></pre>
<a class="btn" href="/download.zip">Download full mirror (.zip)</a>
<script>
async function tick(){
  try{
    const r = await fetch('/status.json',{cache:'no-store'});
    const s = await r.json();
    document.getElementById('elapsed').textContent = s.elapsed_hms;
    document.getElementById('done').textContent = s.done;
    document.getElementById('rate').textContent = s.rate_now.toFixed(1)+'/s';
    document.getElementById('mb').textContent = s.mb.toFixed(1)+' MB';
    document.getElementById('ok').textContent = s.ok;
    document.getElementById('skip').textContent = s.skip;
    document.getElementById('err').textContent = s.err;
    document.getElementById('visited').textContent = s.visited;
    document.getElementById('prog').style.width = s.pct.toFixed(1)+'%';
    document.getElementById('log').textContent = s.tail;
  }catch(e){}
}
setInterval(tick, 500); tick();
</script></body></html>"""
    from http.server import BaseHTTPRequestHandler

    log_tail = []
    log_lock = threading.Lock()

    class DashHandler(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def do_GET(self):
            if self.path == "/":
                body = html.encode("utf-8")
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
                    "tail": "\n".join(log_tail[-80:]),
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
    return srv, log_tail, log_lock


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
    stop_event = threading.Event()
    if not args.serve_only:
        dash_srv, _, _ = dashboard_server(args.dash_port)
        dash_thread = threading.Thread(target=dashboard_loop, args=(stop_event,), daemon=True)
        dash_thread.start()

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
            stop_event.set()
            time.sleep(0.6)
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
        stop_event.set()
        print("\ninterrupted")


if __name__ == "__main__":
    main()
