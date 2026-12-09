# crawl_all.py — single-site deep offline-mirror crawler.
# Usage: python crawl_all.py https://daisyui.com/ --max-urls 0 --no-serve
#        python crawl_all.py daisyui.com --render --root ./offline-sites
# --max-urls 0 means unlimited (every reachable page/asset).
import argparse, gzip, json, os, queue, re, socket, ssl, sys, threading, time, zlib
import http.client, http.server, functools, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from html import escape as html_escape

# ============================================================================
# Sites
# ============================================================================
SITES = [
    "stylosheet.com", "btns.dev", "css-loaders.com",
    "codefronts.com/components", "library.aimran.es", "csslayout.io",
    "flyonui.com", "preline.co", "mambaui.com", "merakiui.com",
    "hyperui.dev", "daisyui.com", "tailspark.co", "flowrift.com",
    "ui.shadcn.com", "magicui.design", "ui.aceternity.com", "reactbits.dev",
    "21st.dev", "opensourceui.in", "animata.design", "animateui.xyz",
    "goodui.dev",
]

ROOT = os.environ.get("CRAWL_ROOT", "offline-sites")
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
               ".map", ".svg", ".xml", ".webmanifest", ".txt", ".md",
               ".yml", ".yaml")
JUNK = re.compile(r'[\s`${}()<>,\\|^\[\]]|%23|%20')

# ============================================================================
# Regex bank
# ============================================================================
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
RE_H1    = re.compile(r'<h1[^>]*>(.*?)</h1>', re.I | re.S)
RE_SNIP_LANG_CLASS = re.compile(
    r'class\s*=\s*["\'][^"\']*language-([A-Za-z0-9_+-]+)', re.I)
RE_ABS_URL = re.compile(r'((?:https?:)?//[^\s"\'()<>]+)', re.I)

# ============================================================================
# Utilities
# ============================================================================
def safe_dirname(n): return re.sub(r'[^A-Za-z0-9._-]', '_', n)

def norm_site(s):
    if "://" not in s: s = "https://" + s
    if not s.endswith("/"): s += "/"
    return s

def host_of(u): return urllib.parse.urlparse(u).netloc.lower()

def in_scope(h, d):
    h = h.lower(); return h == d or h.endswith("." + d)

def norm_url(u, base, domain):
    u = (u or "").strip().strip('"').strip("'")
    if not u or u.startswith(("data:", "mailto:", "tel:", "javascript:",
                              "#", "blob:", "about:")):
        return None
    try:
        absu = urllib.parse.urljoin(base, u)
        p = urllib.parse.urlparse(absu)
    except Exception:
        return None
    if p.scheme not in ("http", "https"): return None
    if not in_scope(p.netloc, domain): return None
    if JUNK.search(p.path): return None
    path = p.path or "/"
    if not path.endswith("/") and "." not in path.split("/")[-1]:
        path += "/"
    # Trap guard: reject paths with the same segment repeated 3x in a row
    # (e.g. a parked domain's /1/1/1/... self-link loop, which is infinite
    # even with --max-urls 0). Legitimate docs paths don't repeat like this.
    parts = [seg for seg in path.split("/") if seg]
    for i in range(len(parts) - 2):
        if parts[i] == parts[i + 1] == parts[i + 2]:
            return None
    return urllib.parse.urlunparse((p.scheme, p.netloc, path, "", p.query, ""))

def local_path(root, url):
    p = urllib.parse.urlparse(url)
    path = p.path or "/"
    if path.endswith("/") or path == "": path += "index.html"
    if not path.startswith("/"): path = "/" + path
    if p.query:
        q = re.sub(r'[^A-Za-z0-9._=-]', '_', p.query)[:80]
        path += "__" + q
    safe = "/".join(s.replace(":", "_").replace("@", "_") for s in path.split("/"))
    return os.path.join(root, safe_dirname(p.netloc), safe.lstrip("/"))

def rel_from(a_dir, b):
    try: return os.path.relpath(b, a_dir)
    except Exception: return b

def strip_tags(s): return re.sub(r'<[^>]+>', '', s).strip()

# ============================================================================
# Global connection pool — shared across ALL sites and ALL threads.
# One entry per (scheme, host). Each entry is a small LifoQueue of live
# connections. Threads borrow → use → return. No per-thread duplication.
# ============================================================================
class ConnPool:
    def __init__(self, per_host=64):
        self.per_host = per_host
        self.pools = {}          # (scheme, host) -> queue.LifoQueue
        self.lock = threading.Lock()

    def _get_q(self, key):
        with self.lock:
            q = self.pools.get(key)
            if q is None:
                q = queue.LifoQueue(maxsize=self.per_host)
                self.pools[key] = q
            return q

    def acquire(self, scheme, host):
        q = self._get_q((scheme, host))
        try:
            return q.get_nowait()
        except queue.Empty:
            if scheme == "https":
                return http.client.HTTPSConnection(host, timeout=25, context=ctx)
            return http.client.HTTPConnection(host, timeout=25)

    def release(self, scheme, host, conn):
        q = self._get_q((scheme, host))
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

POOL = ConnPool(per_host=64)

class HttpErr(Exception): pass

def fetch(url, depth=0):
    p = urllib.parse.urlparse(url)
    target = (p.path or "/") + ("?" + p.query if p.query else "")
    last = None
    for attempt in range(3):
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
            time.sleep(0.15 * (attempt + 1))
            continue

        if status in (301, 302, 303, 307, 308) and loc and depth < 6:
            return fetch(urllib.parse.urljoin(url, loc), depth + 1)
        if status >= 400:
            if status >= 500:
                last = HttpErr(f"HTTP {status}"); continue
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
                import brotli; data = brotli.decompress(data)
            except Exception: pass
        return data, ctype
    raise last if last else HttpErr("unknown")

# ============================================================================
# Renderer (Playwright) — one browser, one context per render call.
# ============================================================================
class Renderer:
    def __init__(self, record=False, record_dir=None):
        from playwright.sync_api import sync_playwright
        self._pw = sync_playwright().start()
        self.browser = self._pw.chromium.launch(headless=True)
        self._lock = threading.Lock()
        self.record = record
        self.record_dir = record_dir

    def render(self, url, timeout=30000):
        captured = []
        video_path = None
        with self._lock:
            args = {"user_agent": UA}
            if self.record:
                args["record_video_dir"] = self.record_dir
                args["record_video_size"] = {"width": 1280, "height": 800}
            context = self.browser.new_context(**args)
            page = context.new_page()
            page.on("request", lambda req: captured.append(req.url))
            try:
                page.goto(url, wait_until="networkidle", timeout=timeout)
                try: page.wait_for_load_state("networkidle", timeout=2000)
                except Exception: pass
                page.wait_for_timeout(500)
                html = page.content()
                final_url = page.url
                if self.record:
                    v = page.video
                    video_path = v.path() if v else None
            finally:
                try: context.close()
                except Exception: pass
        return html, captured, final_url, video_path

    def close(self):
        try: self.browser.close()
        except Exception: pass
        try: self._pw.stop()
        except Exception: pass

RENDERER = None

# ============================================================================
# Extraction
# ============================================================================
def extract_assets(text, base, domain, ctype=""):
    urls = set()
    for rx in (RE_ATTR, RE_SRCDOC):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base, domain)
            if n: urls.add(n)
    for m in RE_SRCSET.finditer(text):
        for part in m.group(1).split(","):
            bits = part.strip().split()
            if bits:
                n = norm_url(bits[0], base, domain)
                if n: urls.add(n)
    for rx_tag in (RE_LINK, RE_META):
        for tag in rx_tag.findall(text):
            for a in RE_ATTR.finditer(tag):
                n = norm_url(a.group(1), base, domain)
                if n: urls.add(n)
    # <meta property="og:image" content="..."> / twitter:* use content=, not href/src
    for tag in RE_META.findall(text):
        low = tag.lower()
        if "og:" in low or "twitter:" in low:
            m = re.search(r'content\s*=\s*["\']([^"\']+)["\']', tag, re.I)
            if m:
                n = norm_url(m.group(1), base, domain)
                if n: urls.add(n)
    for rx in (RE_CSS_URL, RE_CSS_IMPORT):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base, domain)
            if n: urls.add(n)
    for m in RE_STYLE.finditer(text):
        for mm in RE_CSS_URL.finditer(m.group(1)):
            n = norm_url(mm.group(1), base, domain)
            if n: urls.add(n)
    for m in RE_INLINE_STYLE.finditer(text):
        for mm in RE_CSS_URL.finditer(m.group(1)):
            n = norm_url(mm.group(1), base, domain)
            if n: urls.add(n)
    for rx in (RE_JS_PATH, RE_JS_IMPORT, RE_JS_NEWURL):
        for m in rx.finditer(text):
            n = norm_url(m.group(1), base, domain)
            if n: urls.add(n)
    if ("json" in ctype or base.endswith((".json", ".webmanifest", ".map"))
            or "ld+json" in text or "@context" in text):
        for m in RE_JSON_KEYS.finditer(text):
            n = norm_url(m.group(1), base, domain)
            if n: urls.add(n)
    return urls

RE_PRE_ANY = re.compile(r'<pre\b[^>]*>(.*?)</pre>', re.I | re.S)
RE_CODE_ANY = re.compile(r'<code\b[^>]*>(.*?)</code>', re.I | re.S)

def _unescape_code(raw):
    return (raw.replace("&lt;", "<").replace("&gt;", ">")
               .replace("&quot;", '"').replace("&#39;", "'")
               .replace("&amp;", "&"))

def _snip_lang(match_text, code):
    mm = RE_SNIP_LANG_CLASS.search(match_text)
    if mm: return mm.group(1).lower()
    c = code.lstrip()
    if c.startswith("<"): return "html"
    if c.startswith(("function ", "const ", "let ", "import ", "export ",
                     "var ", "=>")): return "js"
    if c.startswith(("class ", "@tailwind", ".", "#", "@")): return "css"
    if c.startswith(("tsx", "interface ", "type ", "enum ")): return "tsx"
    return ""

def extract_snippets(html):
    out = []
    seen = set()
    # Primary pass: <pre><code> and class-tagged <code> (original behaviour).
    taken_spans = []
    for i, m in enumerate(RE_CODE_BLOCK.finditer(html)):
        taken_spans.append(m.span())
        raw = m.group(1) or m.group(2) or ""
        if not raw.strip() or len(raw) > 250_000: continue
        code = _unescape_code(raw)
        seen.add(code)
        out.append({"index": i, "lang": _snip_lang(m.group(0), code), "code": code})
    # Full-source pass: plain <pre> blocks and standalone <code> blocks that
    # the primary pass misses. Anything overlapping an already-taken span is
    # skipped (avoids cleaned duplicates of highlighted blocks); the length
    # floor filters trivial inline mentions like <code>npm</code>.
    def _taken(pos):
        return any(s <= pos < e for s, e in taken_spans)
    for rx in (RE_PRE_ANY, RE_CODE_ANY):
        for m in rx.finditer(html):
            if _taken(m.start()): continue
            taken_spans.append(m.span())
            code = _unescape_code(strip_tags(m.group(1) or ""))
            if len(code.strip()) < 20 or len(code) > 250_000: continue
            if code in seen: continue
            seen.add(code)
            out.append({"index": len(out), "lang": _snip_lang(m.group(0), code),
                        "code": code})
    return out

# ============================================================================
# Preview builder + link rewriting
# ============================================================================
def build_preview(site, page_url, page_title, sn):
    site_root = os.path.join(site.root, safe_dirname(site.host))
    gallery_dir = site.gallery_dir
    # Cache the asset list (refreshed every 30s): walking the whole mirror
    # for every snippet made snippet-heavy sites quadratic.
    cache = getattr(site, "_asset_cache", None)
    now = time.time()
    if cache is not None and now - cache[0] < 30:
        css, js = cache[1], cache[2]
    else:
        css, js = [], []
        for dirpath, _, files in os.walk(site_root):
            for name in files:
                full = os.path.join(dirpath, name)
                rel = rel_from(gallery_dir, full)
                if name.endswith(".css"): css.append(rel)
                elif name.endswith((".js", ".mjs")): js.append(rel)
        try: site._asset_cache = (now, css, js)
        except Exception: pass
    css_tags = "\n".join(f'<link rel="stylesheet" href="{html_escape(c)}">' for c in css[:200])
    js_tags = "\n".join(f'<script src="{html_escape(j)}"></script>' for j in js[:200])
    body = sn["code"]
    if sn["lang"] == "css":
        body = f"<style>{body}</style>"
    elif sn["lang"] in ("js", "ts", "tsx", "jsx"):
        body = f"<script type='module'>{body}</script>"
    title = html_escape((page_title or "") + f" — snippet #{sn['index']}")
    return f"""<!doctype html>
<html><head>
<meta charset="utf-8"><title>{title}</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<!-- source: {html_escape(page_url)} -->
{css_tags}
{js_tags}
<style>
  body {{ margin:0; padding:2rem; background:#fafafa; font-family: system-ui, sans-serif; }}
  .demo-wrap {{ max-width: 960px; margin: 0 auto; }}
  .hdr {{ font: 12px/1.4 ui-monospace, monospace; color:#666; margin-bottom: 1rem; }}
  .hdr a {{ color:#2563eb; }}
</style>
</head><body><div class="demo-wrap">
  <div class="hdr">from <a href="{html_escape(page_url)}" target="_blank">{html_escape(page_url)}</a>
    &middot; snippet #{sn['index']} ({sn['lang'] or '?'})</div>
  {body}
</div></body></html>"""

def rewrite_links(html, page_url, file_path, site_root):
    domain = host_of(page_url)
    pat = re.compile(r'((?:https?:)?//' + re.escape(domain) + r'(?::\d+)?)([^\s"\'()<>]*)', re.I)
    def repl(m):
        full = m.group(1) + m.group(2)
        try:
            p = urllib.parse.urlparse(full if "://" in full else "https:" + full)
            target = local_path(site_root, urllib.parse.urlunparse(
                ("https", p.netloc, p.path or "/", "", p.query, "")))
            if os.path.exists(target):
                return rel_from(os.path.dirname(file_path), target)
        except Exception:
            pass
        return m.group(0)
    return pat.sub(repl, html)

# ============================================================================
# SiteJob
# ============================================================================
class SiteJob:
    def __init__(self, start, root, do_render=False, max_urls=0):
        self.start = start
        self.root = root
        self.host = host_of(start)
        self.domain = self.host[4:] if self.host.startswith("www.") else self.host
        self.visited = set()
        self.q = queue.Queue()
        self.lock = threading.Lock()
        self.count = self.ok = self.err = 0
        self.do_render = do_render
        self.max_urls = max_urls

        base = os.path.join(root, safe_dirname(self.host))
        self.snippets_dir = os.path.join(root, "_snippets", safe_dirname(self.host))
        self.gallery_dir  = os.path.join(root, "_gallery",  safe_dirname(self.host))
        self.meta_dir     = os.path.join(root, "_meta",     safe_dirname(self.host))
        self.errors_path  = os.path.join(base, "_errors.log")
        for d in (base, self.snippets_dir, self.gallery_dir, self.meta_dir):
            os.makedirs(d, exist_ok=True)
        self.index_path = os.path.join(self.snippets_dir, "INDEX.md")
        self._index_lock = threading.Lock()
        with self._index_lock:
            if not os.path.exists(self.index_path):
                with open(self.index_path, "w", encoding="utf-8") as f:
                    f.write(f"# Snippets — {self.host}\n\n")
        self._snip_buf = []   # batched (page_url, title, sn, txt_path, gallery_path)
        self._snip_lock = threading.Lock()

    def add(self, u):
        with self.lock:
            if u in self.visited: return
            # max_urls == 0 means unlimited: crawl every reachable URL.
            if self.max_urls and len(self.visited) >= self.max_urls: return
            self.visited.add(u)
        self.q.put(u)

    def _log_err(self, url, msg):
        try:
            with open(self.errors_path, "a", encoding="utf-8") as f:
                f.write(f"{url}\t{msg}\n")
        except Exception: pass

    def _write_meta(self, url, status, ctype, size, assets):
        p = urllib.parse.urlparse(url)
        slug = (p.path or "/").strip("/").replace("/", "__") or "index"
        if p.query: slug += "__" + re.sub(r'[^A-Za-z0-9]', "_", p.query)[:40]
        fp = os.path.join(self.meta_dir, slug + ".json")
        try:
            with open(fp, "w", encoding="utf-8") as f:
                json.dump({"url": url, "status": status, "content_type": ctype,
                           "size_bytes": size, "asset_count": len(assets),
                           "assets": sorted(assets)}, f, indent=2)
        except Exception: pass

    # ------------------------------------------------------------------
    def process(self, url):
        lp = local_path(self.root, url)
        os.makedirs(os.path.dirname(lp), exist_ok=True)
        ext = os.path.splitext(lp)[1].lower()

        # ---------------- render path ----------------
        # Re-render HTML pages even if a raw copy is already on disk: this
        # makes a second `--render` run (after a `--no-render` run) upgrade
        # pages to hydrated DOM, while non-HTML assets already saved are
        # still skipped by the plain-fetch path below (resume behaviour).
        if (self.do_render and RENDERER is not None
                and url.endswith("/")):
            try:
                html, net_urls, final_url, video = RENDERER.render(url)
                with open(lp, "wb") as f:
                    f.write(html.encode("utf-8"))
                with self.lock: self.count += 1; self.ok += 1; n = self.count
                print(f"[{self.host} {n}] RENDER {url}")
                if video and os.path.exists(video):
                    try:
                        import shutil; shutil.copyfile(video, lp + ".webm")
                    except Exception: pass
                net_assets = set()
                for nu in net_urls:
                    nn = norm_url(nu, final_url, self.domain)
                    if nn: net_assets.add(nn); self.add(nn)
                assets = extract_assets(html, final_url, self.domain, "text/html")
                for a in assets: self.add(a)
                title_m = RE_TITLE.search(html) or RE_H1.search(html)
                page_title = strip_tags(title_m.group(1)) if title_m else ""
                snips = extract_snippets(html)
                self._save_and_index_snippets(url, page_title, snips)
                try:
                    new_html = rewrite_links(html, final_url, lp,
                                              os.path.join(self.root, safe_dirname(self.host)))
                    with open(lp, "w", encoding="utf-8") as f:
                        f.write(new_html)
                except Exception as e:
                    self._log_err(url, f"rewrite: {e}")
                self._write_meta(url, 200, "text/html", len(html), assets | net_assets)
                return
            except Exception as e:
                self._log_err(url, f"render: {e}")
                # fall through to plain fetch

        # ---------------- plain fetch ----------------
        if os.path.isfile(lp):
            with open(lp, "rb") as f: data = f.read()
            ctype = ""; skipped = True
        else:
            try:
                data, ctype = fetch(url)
            except Exception as e:
                with self.lock: self.err += 1
                self._log_err(url, str(e))
                print(f"ERR [{self.host}] {url} {e}", file=sys.stderr)
                return
            with open(lp, "wb") as f: f.write(data)
            skipped = False

        with self.lock: self.count += 1; self.ok += 1; n = self.count
        print(f"[{self.host} {n}] {'SKIP' if skipped else 'OK'} {url}")

        textual = ext in TEXTUAL_EXT or any(
            k in (ctype or "").lower() for k in
            ("text", "json", "javascript", "css", "xml", "svg",
             "webmanifest", "x-javascript"))
        if not textual or not data:
            self._write_meta(url, 200, ctype, len(data), set())
            return

        try: text = data.decode("utf-8", errors="replace")
        except Exception: text = ""

        assets = extract_assets(text, url, self.domain, ctype)
        for a in assets: self.add(a)

        if "html" in (ctype or "").lower() or ext in (".html", ".htm"):
            title_m = RE_TITLE.search(text) or RE_H1.search(text)
            page_title = strip_tags(title_m.group(1)) if title_m else ""
            snips = extract_snippets(text)
            # Skip snippet indexing for files resumed from disk: they were
            # already indexed by the run that saved them (avoids INDEX.md
            # duplicates on a resumed run).
            if not skipped:
                self._save_and_index_snippets(url, page_title, snips)
            try:
                new_html = rewrite_links(text, url, lp,
                                          os.path.join(self.root, safe_dirname(self.host)))
                with open(lp, "w", encoding="utf-8") as f:
                    f.write(new_html)
            except Exception as e:
                self._log_err(url, f"rewrite: {e}")

        self._write_meta(url, 200, ctype, len(data), assets)

    def _save_and_index_snippets(self, page_url, page_title, snippets):
        if not snippets: return
        slug = (urllib.parse.urlparse(page_url).path or "/").strip("/").replace("/", "__") or "index"
        q = urllib.parse.urlparse(page_url).query
        if q: slug += "__" + re.sub(r'[^A-Za-z0-9]', "_", q)[:40]
        buf = []
        for sn in snippets:
            lang = sn["lang"] or "txt"
            fn_txt = f"{slug}__snip{sn['index']:03d}.{lang}.txt"
            txt_path = os.path.join(self.snippets_dir, fn_txt)
            with open(txt_path, "w", encoding="utf-8") as f:
                f.write(sn["code"])
            fn_html = f"{slug}__snip{sn['index']:03d}.html"
            gallery_path = os.path.join(self.gallery_dir, fn_html)
            with open(gallery_path, "w", encoding="utf-8") as f:
                f.write(build_preview(self, page_url, page_title, sn))
            buf.append((page_url, page_title, sn, txt_path, gallery_path))
        if buf:
            with self._snip_lock:
                with open(self.index_path, "a", encoding="utf-8") as f:
                    for page_url, page_title, sn, txt_path, gallery_path in buf:
                        f.write(f"## {sn['index']:03d}  ·  `{sn['lang'] or '?'}`  ·  {page_title or page_url}\n\n")
                        f.write(f"- source : <{page_url}>\n")
                        f.write(f"- txt    : `{os.path.relpath(txt_path, self.snippets_dir)}`\n")
                        f.write(f"- gallery: `{os.path.relpath(gallery_path, self.gallery_dir)}`\n\n")
                        f.write("```" + (sn['lang'] or "") + "\n")
                        f.write(sn["code"][:800])
                        if len(sn["code"]) > 800: f.write("\n… (truncated)")
                        f.write("\n```\n\n")

    def run(self):
        self.add(self.start)
        while True:
            try:
                url = self.q.get(timeout=0.25)
            except queue.Empty:
                with self.lock:
                    if self.q.empty(): return
                continue
            try:
                self.process(url)
            except Exception as e:
                with self.lock: self.err += 1
                self._log_err(url, f"unexpected: {e}")
                print(f"ERR [{self.host}] {url} {e}", file=sys.stderr)
            finally:
                self.q.task_done()

# ============================================================================
# Pre-resolve all hosts (parallel) so first request doesn't block 64 threads
# ============================================================================
def pre_resolve(hosts):
    def one(h):
        try: socket.getaddrinfo(h, 443, proto=socket.IPPROTO_TCP)
        except Exception: pass
    with ThreadPoolExecutor(max_workers=len(hosts)) as ex:
        list(ex.map(one, hosts))

# ============================================================================
# Orchestrator
# ============================================================================
def run_crawler(sites, root, parallel, threads_per_site, do_render, max_urls):
    os.makedirs(root, exist_ok=True)
    normed = [norm_site(s) for s in sites]
    jobs = [SiteJob(u, root, do_render, max_urls) for u in normed]
    print(f"Sites: {len(jobs)} | parallel: {parallel} | threads/site: {threads_per_site} "
          f"| render: {do_render} | max_urls: {max_urls if max_urls else 'unlimited'}")

    hosts = sorted({host_of(u) for u in normed})
    t_res = time.time()
    pre_resolve(hosts)
    print(f"DNS pre-resolved {len(hosts)} hosts in {time.time()-t_res:.2f}s")

    sem = threading.Semaphore(parallel)
    def site_runner(job):
        with sem:
            print(f"== START {job.host} ==")
            t0 = time.time()
            ws = [threading.Thread(target=job.run, daemon=True)
                  for _ in range(threads_per_site)]
            for t in ws: t.start()
            for t in ws: t.join()
            print(f"== DONE  {job.host}  ok={job.ok} err={job.err} "
                  f"visited={len(job.visited)} in {time.time()-t0:.1f}s ==")

    with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
        for f in [ex.submit(site_runner, j) for j in jobs]:
            f.result()

    print("\n=== ALL DONE ===")
    for j in jobs:
        print(f"  {j.host:35s} ok={j.ok:5d} err={j.err:3d} "
              f"snippets->{j.snippets_dir}")
    return jobs

# ============================================================================
# Server
# ============================================================================
class Handler(http.server.SimpleHTTPRequestHandler):
    extensions_map = {
        **http.server.SimpleHTTPRequestHandler.extensions_map,
        ".js": "application/javascript", ".mjs": "application/javascript",
        ".wasm": "application/wasm", ".webmanifest": "application/manifest+json",
        ".svg": "image/svg+xml", ".woff2": "font/woff2",
        ".avif": "image/avif", ".onnx": "application/octet-stream",
        ".webm": "video/webm",
    }
    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

def serve_all(root, base_port):
    sites = [d for d in os.listdir(root)
             if os.path.isdir(os.path.join(root, d)) and not d.startswith("_")]
    if not sites: print("No crawled sites under", root); return
    print("\nServing:")
    servers = []
    for i, d in enumerate(sorted(sites)):
        port = base_port + i
        h = functools.partial(Handler, directory=os.path.join(root, d))
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", port), h)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        servers.append(srv)
        print(f"  http://localhost:{port}   -> {d}")
    print("\nCtrl+C to stop")
    try:
        while True: time.sleep(1)
    except KeyboardInterrupt:
        for s in servers: s.shutdown()
        print("\nstopped")

# ============================================================================
# CLI
# ============================================================================
def main():
    global RENDERER
    ap = argparse.ArgumentParser(
        description="Single-site deep offline-mirror crawler")
    ap.add_argument("site", nargs="?",
                    help="single site to crawl, e.g. https://daisyui.com/ or daisyui.com")
    ap.add_argument("--root", default=ROOT)
    ap.add_argument("--parallel", type=int, default=0,
                    help="sites crawling at once (default: all of them; "
                         "use 1 for a single-site run)")
    ap.add_argument("--threads-per-site", type=int, default=64,
                    help="worker threads per site (default 64)")
    ap.add_argument("--max-urls", type=int, default=0,
                    help="max URLs per site (default 0 = unlimited)")
    ap.add_argument("--render", action="store_true")
    ap.add_argument("--no-render", action="store_true")
    ap.add_argument("--record", action="store_true")
    ap.add_argument("--only", nargs="+",
                    help="legacy: crawl matching entries from the built-in site list")
    ap.add_argument("--no-serve", action="store_true")
    ap.add_argument("--serve-only", action="store_true")
    ap.add_argument("--base-port", type=int, default=8080)
    args = ap.parse_args()

    if args.site:
        sites = [args.site]
    elif args.only:
        wanted = [w.lower() for w in args.only]
        sites = [s for s in SITES if any(w in s.lower() for w in wanted)]
    elif args.serve_only:
        sites = []
    else:
        ap.error("SITE argument required, e.g. "
                 "python crawl_all.py https://daisyui.com/")

    parallel = args.parallel if args.parallel > 0 else len(sites)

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
            rec_dir = os.path.join(args.root, "_videos") if args.record else None
            if rec_dir: os.makedirs(rec_dir, exist_ok=True)
            RENDERER = Renderer(record=args.record, record_dir=rec_dir)
            print("Renderer: ON (headless chromium)")
        except Exception as e:
            print(f"Renderer failed ({e}); falling back.", file=sys.stderr)
            RENDERER = None; do_render = False

    try:
        if not args.serve_only:
            jobs = run_crawler(sites, args.root, parallel,
                               args.threads_per_site, do_render, args.max_urls)
            # Total failure (nothing fetched successfully) is a failed run,
            # not a successful empty mirror.
            if jobs and sum(j.ok for j in jobs) == 0 and sum(j.err for j in jobs) > 0:
                print("Crawl failed for every URL (ok=0); exiting non-zero.",
                      file=sys.stderr)
                sys.exit(1)
        if not args.no_serve:
            serve_all(args.root, args.base_port)
    finally:
        if RENDERER is not None: RENDERER.close()
        POOL.drop_all()

if __name__ == "__main__":
    main()