# requirements:
#   aiogram>=3.4
#   aiohttp>=3.9
#   beautifulsoup4>=4.12
#   lxml>=5.0
#
# python 3.10+
# env: BOT_TOKEN=<fresh_token>  [ADMIN_ID=<int>]  [DB_PATH=/data/bot.db]
# run: python main.py

import asyncio
import json
import os
import re
import signal
import sys
import time
import zipfile
from collections import deque
from dataclasses import dataclass, field, asdict
from datetime import datetime
from io import BytesIO
from urllib.parse import urljoin, urlparse, urldefrag
from urllib.robotparser import RobotFileParser
import sqlite3

import aiohttp
from bs4 import BeautifulSoup
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import (
    Message, BufferedInputFile,
    ReplyKeyboardMarkup, KeyboardButton, ReplyKeyboardRemove,
)

# ================================================================== CONFIG
BOT_TOKEN = os.environ.get("BOT_TOKEN", "8838687356:AAF-QQkBQrPiiw_-WNCw27blF5ul96MMVgk")
ADMIN_ID = int(os.environ.get("ADMIN_ID", "7734153365") or "0")
DB_PATH = os.environ.get("DB_PATH", "bot_database.db")

if not BOT_TOKEN:
    print("❌ BOT_TOKEN env var required. Set it in Railway → Variables.")
    sys.exit(1)

MAX_PAGES = 500
MAX_DEPTH = 3
CONCURRENCY = 10
PER_HOST_DELAY = 0.25
REQUEST_TIMEOUT = 20
USER_AGENT = "Mozilla/5.0 (compatible; UltimateScraperBot/1.0)"

ZIP_PART_CAP_BYTES = 45 * 1024 * 1024
ZIP_PART_CAP_FILES = 2000
MAX_JS_FILES = 50
MAX_SPEC_PROBES = 25

# ================================================================== DB
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS users
                 (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, joined_date TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS usage
                 (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, url TEXT, action TEXT, timestamp TEXT)""")
    conn.commit()
    conn.close()

init_db()

def add_user(user_id, username, first_name):
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("INSERT OR IGNORE INTO users (user_id, username, first_name, joined_date) VALUES (?, ?, ?, ?)",
                  (user_id, username, first_name, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        conn.commit()
        conn.close()
    except Exception:
        pass

def log_usage(user_id, url, action):
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("INSERT INTO usage (user_id, url, action, timestamp) VALUES (?, ?, ?, ?)",
                  (user_id, url, action, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        conn.commit()
        conn.close()
    except Exception:
        pass

def db_stats():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM users"); u = c.fetchone()[0]
    c.execute("SELECT COUNT(*) FROM usage"); m = c.fetchone()[0]
    conn.close()
    return u, m

def all_user_ids():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id FROM users"); rows = c.fetchall()
    conn.close()
    return [r[0] for r in rows]

# ================================================================== MODELS
@dataclass
class Endpoint:
    url: str
    method: str = "GET"
    source: str = "link"
    found_on: str = ""
    status: int | None = None
    content_type: str = ""
    title: str = ""
    meta: dict = field(default_factory=dict)
    forms: list = field(default_factory=list)
    links: list = field(default_factory=list)
    text_preview: str = ""
    error: str = ""
    html: str = ""


@dataclass
class CrawlJob:
    start_url: str
    depth: int = MAX_DEPTH
    max_pages: int = MAX_PAGES
    same_domain: bool = True
    save_html: bool = False


@dataclass
class EndpointHit:
    url: str
    method: str = "GET"
    source: str = "link"
    found_on: str = ""
    params: list = field(default_factory=list)
    path_params: list = field(default_factory=list)
    confidence: float = 0.5
    evidence: str = ""


# ================================================================== DEOBFUSCATION (from bot 1)
def remove_obfuscation(html_text: str) -> str:
    try:
        decoded = re.sub(r'\\x([0-9A-Fa-f]{2})', lambda m: chr(int(m.group(1), 16)), html_text)
        decoded = re.sub(r'\\u([0-9A-Fa-f]{4})', lambda m: chr(int(m.group(1), 16)), decoded)
        eval_match = re.search(r'eval\(["\'](.+?)["\']\)', decoded, re.DOTALL)
        if eval_match:
            decoded = eval_match.group(1)
        return decoded
    except Exception as e:
        return f"❌ Failed to decode: {str(e)}"


async def fetch_html(session: aiohttp.ClientSession, url: str) -> tuple[str, str | None]:
    """Fetch a single URL, decode + deobfuscate. Returns (html, error)."""
    try:
        async with session.get(url, headers={"User-Agent": USER_AGENT},
                               timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
                               allow_redirects=True) as r:
            raw = await r.text(errors="ignore")
            return remove_obfuscation(raw), None
    except Exception as e:
        return "", str(e)[:200]


# ================================================================== UTILITIES
class RateLimiter:
    def __init__(self, delay: float):
        self.delay = delay
        self._last: dict[str, float] = {}
        self._lock = asyncio.Lock()

    async def wait(self, host: str):
        async with self._lock:
            now = time.monotonic()
            last = self._last.get(host, 0.0)
            wait = self.delay - (now - last)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last[host] = time.monotonic()


def is_same_domain(base: str, url: str) -> bool:
    return urlparse(base).netloc == urlparse(url).netloc


def normalize(base: str, url: str) -> str:
    url, _ = urldefrag(urljoin(base, url))
    return url


def extract_endpoints(base_url: str, html: str) -> list[Endpoint]:
    soup = BeautifulSoup(html, "lxml")
    out: list[Endpoint] = []

    title = soup.title.get_text(strip=True) if soup.title else ""
    meta = {}
    for m in soup.find_all("meta"):
        k = m.get("name") or m.get("property")
        if k:
            meta[k] = m.get("content", "")

    for a in soup.find_all("a", href=True):
        href = normalize(base_url, a["href"])
        if href.startswith(("http://", "https://")):
            out.append(Endpoint(url=href, source="link", found_on=base_url))

    forms = []
    for f in soup.find_all("form"):
        action = normalize(base_url, f.get("action", "")) if f.get("action") else base_url
        method = (f.get("method") or "GET").upper()
        fields_ = [i.get("name") for i in f.find_all(["input", "textarea", "select"]) if i.get("name")]
        forms.append({"action": action, "method": method, "fields": fields_})
        out.append(Endpoint(url=action, method=method, source="form", found_on=base_url))

    js_urls: set[str] = set()
    for s in soup.find_all("script"):
        txt = s.string or ""
        for pat in re.findall(r'["\'](https?://[^"\']+)["\']', txt):
            js_urls.add(pat)
        for pat in re.findall(r'["\'](/[^"\']+)["\']', txt):
            full = normalize(base_url, pat)
            if full.startswith(("http://", "https://")):
                js_urls.add(full)
    for u in js_urls:
        out.append(Endpoint(url=u, source="script", found_on=base_url))

    for el in soup.find_all(attrs={"data-url": True}):
        out.append(Endpoint(url=normalize(base_url, el["data-url"]), source="json", found_on=base_url))

    text = soup.get_text(" ", strip=True)[:500]
    for ep in out:
        ep.title = title; ep.meta = meta; ep.forms = forms; ep.text_preview = text
    return out


# ================================================================== CRAWLER
class Crawler:
    def __init__(self, job: CrawlJob):
        self.job = job
        self.limiter = RateLimiter(PER_HOST_DELAY)
        self.visited: set[str] = set()
        self.results: list[Endpoint] = []
        self.queue: deque[tuple[str, int]] = deque([(job.start_url, 0)])
        self._seen: set[str] = set()
        self.robots_cache: dict[str, RobotFileParser] = {}

    async def _allowed(self, session, url):
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        rp = self.robots_cache.get(origin)
        if rp is None:
            rp = RobotFileParser()
            rp.set_url(f"{origin}/robots.txt")
            try:
                async with session.get(f"{origin}/robots.txt",
                                       timeout=aiohttp.ClientTimeout(total=10)) as r:
                    if r.status == 200:
                        rp.parse((await r.text()).splitlines())
                    else:
                        rp.allow_all = True
            except Exception:
                rp.allow_all = True
            self.robots_cache[origin] = rp
        try:
            return rp.can_fetch(USER_AGENT, url)
        except Exception:
            return True

    async def _fetch(self, session, ep: Endpoint) -> str | None:
        if not await self._allowed(session, ep.url):
            ep.error = "robots-disallowed"
            return None
        await self.limiter.wait(urlparse(ep.url).netloc)
        try:
            async with session.get(ep.url, headers={"User-Agent": USER_AGENT},
                                   timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
                                   allow_redirects=True) as r:
                ep.status = r.status
                ep.content_type = r.headers.get("Content-Type", "")
                body = await r.text(errors="ignore")
                if self.job.save_html and "html" in ep.content_type:
                    ep.html = body
                if "html" in ep.content_type:
                    return body
                ep.text_preview = body[:500]
        except Exception as e:
            ep.error = str(e)[:200]
        return None

    async def run(self) -> list[Endpoint]:
        async with aiohttp.ClientSession() as session:
            while self.queue and len(self.visited) < self.job.max_pages:
                batch: list[tuple[Endpoint, int]] = []
                while self.queue and len(batch) < CONCURRENCY and len(self.visited) < self.job.max_pages:
                    url, depth = self.queue.popleft()
                    if url in self.visited:
                        continue
                    self.visited.add(url)
                    batch.append((Endpoint(url=url), depth))
                if not batch:
                    break

                async def worker(ep: Endpoint, depth: int):
                    html = await self._fetch(session, ep)
                    self.results.append(ep)
                    if html and depth < self.job.depth:
                        for child in extract_endpoints(ep.url, html):
                            if self.job.same_domain and not is_same_domain(self.job.start_url, child.url):
                                continue
                            if child.url in self._seen or child.url in self.visited:
                                continue
                            self._seen.add(child.url)
                            self.queue.append((child.url, depth + 1))

                await asyncio.gather(*(worker(ep, d) for ep, d in batch))
        return self.results


# ================================================================== HTML ARCHIVE v2
def _domain_folder(url: str) -> str:
    netloc = urlparse(url).netloc or "unknown"
    return re.sub(r'[^A-Za-z0-9._-]', '_', netloc) or "unknown"


def _rel_path(url: str) -> str:
    p = urlparse(url)
    domain = _domain_folder(url)
    path = p.path.strip("/")
    if not path:
        return f"{domain}/index.html"
    segs = [re.sub(r'[^A-Za-z0-9._-]', '_', s) for s in path.split("/") if s]
    if not segs:
        return f"{domain}/index.html"
    if not segs[-1].lower().endswith(".html"):
        segs[-1] += ".html"
    return f"{domain}/" + "/".join(segs)


class _ZipPart:
    def __init__(self, index: int):
        self.index = index
        self.buf = BytesIO()
        self.zf = zipfile.ZipFile(self.buf, "w", zipfile.ZIP_DEFLATED, compresslevel=6)
        self.bytes = 0
        self.files = 0
        self.names: set[str] = set()

    def can_add(self, raw_len, cap_bytes, cap_files):
        return (self.bytes + raw_len <= cap_bytes) and (self.files + 1 <= cap_files)

    def add(self, arcname: str, raw: bytes):
        base, ext = arcname.rsplit(".", 1) if "." in arcname else (arcname, "")
        cand = arcname
        i = 1
        while cand in self.names:
            cand = f"{base}_{i}.{ext}" if ext else f"{base}_{i}"
            i += 1
        self.names.add(cand)
        self.zf.writestr(cand, raw)
        self.bytes += len(raw)
        self.files += 1

    def close(self) -> BytesIO:
        self.zf.close(); self.buf.seek(0)
        return self.buf


def build_html_archives(results, cap_bytes=ZIP_PART_CAP_BYTES, cap_files=ZIP_PART_CAP_FILES):
    parts = [_ZipPart(1)]
    total_files = 0
    total_bytes = 0
    by_domain: dict[str, int] = {}

    for ep in results:
        if not ep.html:
            continue
        raw = ep.html.encode("utf-8", errors="ignore")
        if not parts[-1].can_add(len(raw), cap_bytes, cap_files):
            parts.append(_ZipPart(len(parts) + 1))
        parts[-1].add(_rel_path(ep.url), raw)
        total_files += 1
        total_bytes += len(raw)
        d = _domain_folder(ep.url)
        by_domain[d] = by_domain.get(d, 0) + 1

    archives = []
    manifest_parts = []
    multi = len(parts) > 1
    for p in parts:
        buf = p.close()
        if p.files == 0:
            continue
        fname = f"pages_html_part{p.index:02d}.zip" if multi else "pages_html.zip"
        archives.append((fname, buf))
        manifest_parts.append({"file": fname, "files": p.files, "uncompressed_bytes": p.bytes})

    manifest = {
        "parts": len(archives),
        "total_files": total_files,
        "total_uncompressed_bytes": total_bytes,
        "by_domain": by_domain,
        "layout": "folder-per-domain",
        "archives": manifest_parts,
    }
    return archives, manifest


def manifest_bytes(m: dict) -> BytesIO:
    return BytesIO(json.dumps(m, indent=2, ensure_ascii=False).encode())


# ================================================================== DEEP FINDER
ABS_URL_RE = re.compile(r'https?://[^\s"\'`<>)]+')
GQL_OP_RE = re.compile(r'(query|mutation|subscription)\s+(\w+)', re.I)
TEMPLATE_API_RE = re.compile(r'`(/[A-Za-z0-9_\-./{}$:]*\$\{[^}]+\}[A-Za-z0-9_\-./{}$:]*)`')
ROUTE_HINT_RE = re.compile(r'["\'](/[a-z0-9_\-/]{2,}(?:\?[^"\']*)?)["\']', re.I)

SPEC_PATHS = [
    "/robots.txt", "/sitemap.xml", "/sitemap_index.xml",
    "/openapi.json", "/swagger.json", "/api-docs", "/api/docs",
    "/swagger-ui.html", "/swagger-ui/", "/v1/openapi.json",
    "/v2/openapi.json", "/v3/api-docs", "/graphql", "/graphiql",
    "/.well-known/openapi.json", "/api/v1/openapi.json",
    "/api/swagger.json", "/docs", "/redoc",
]


def _dedupe_key(url, method):
    p = urlparse(url)
    path = re.sub(r'/\{[^}]+\}', '/{}', p.path)
    path = re.sub(r'/:\w+', '/{}', path)
    path = re.sub(r'/\d+', '/{}', path)
    return f"{method} {p.netloc}{path}"


def _extract_params(url):
    p = urlparse(url)
    qs = [k.split("=")[0] for k in (p.query.split("&") if p.query else []) if k]
    pp = re.findall(r'\{[^}]+\}|:\w+', p.path)
    return qs, pp


def _mine_js_text(txt, found_on, add, source="js"):
    if not txt:
        return
    for m in ABS_URL_RE.findall(txt):
        add(m, source, found_on, evidence="js absolute url", conf=0.7)
    for m in ROUTE_HINT_RE.findall(txt):
        if len(m) < 2 or m.startswith(("//", "/*")):
            continue
        add(m, source, found_on, evidence="js route hint", conf=0.6)
    for m in TEMPLATE_API_RE.findall(txt):
        add(m, source, found_on, evidence="js template api", conf=0.75)
    for op, name in GQL_OP_RE.findall(txt):
        add(f"{found_on}#gql:{op}:{name}", "graphql", found_on,
            evidence=f"graphql {op} {name}", method="POST", conf=0.7)


def _mine_robots(body, origin, found_on, add):
    for line in body.splitlines():
        line = line.strip()
        if line.lower().startswith(("allow:", "disallow:")):
            path = line.split(":", 1)[1].strip()
            if path and path != "/":
                add(origin + path, "robots", found_on, evidence=f"robots {line}", conf=0.8)
        if line.lower().startswith("sitemap:"):
            add(line.split(":", 1)[1].strip(), "sitemap", found_on,
                evidence="robots sitemap directive", conf=0.9)


def _mine_sitemap(body, origin, found_on, add):
    for m in re.findall(r'<loc>\s*([^<\s]+)\s*</loc>', body, re.I):
        add(m, "sitemap", found_on, evidence="sitemap <loc>", conf=0.85)


def _mine_openapi(body, origin, found_on, add):
    try:
        j = json.loads(body)
    except Exception:
        return
    for path, methods in (j.get("paths") or {}).items():
        if not isinstance(methods, dict):
            continue
        for m in methods.keys():
            if m.lower() in ("get", "post", "put", "patch", "delete", "head", "options"):
                add(origin + path, "spec", found_on,
                    evidence=f"openapi {m.upper()} {path}", method=m.upper(), conf=0.95)


async def find_endpoints_deep(session, start_url, results):
    hits: dict[str, EndpointHit] = {}
    base = urlparse(start_url)
    origin = f"{base.scheme}://{base.netloc}"

    def add(url, source, found_on, evidence="", method=None, conf=0.5):
        if not url or url.startswith(("javascript:", "mailto:", "tel:", "#")):
            return
        joined = urldefrag(urljoin(found_on or start_url, url))[0]
        if not joined.startswith(("http://", "https://")):
            return
        if urlparse(joined).netloc != base.netloc:
            return
        q, pp = _extract_params(joined)
        key = _dedupe_key(joined, method or "GET")
        if key in hits:
            h = hits[key]
            h.confidence = max(h.confidence, conf)
            if evidence and evidence not in h.evidence:
                h.evidence = (h.evidence + " | " + evidence)[:500]
            return
        e = EndpointHit(url=joined, source=source, found_on=found_on,
                        evidence=evidence[:300], params=q, path_params=pp, confidence=conf)
        if method:
            e.method = method
        elif source == "graphql":
            e.method = "POST"
        elif source == "js":
            m = re.search(r'\b(POST|PUT|PATCH|DELETE)\b', evidence, re.I)
            e.method = m.group(1).upper() if m else "GET"
        hits[key] = e

    js_files: list[str] = []
    for ep in results:
        if not ep.html:
            continue
        soup = BeautifulSoup(ep.html, "lxml")

        for a in soup.find_all("a", href=True):
            add(a["href"], "link", ep.url, evidence=f"a[href] on {ep.url}")

        for f in soup.find_all("form"):
            action = f.get("action") or ep.url
            method = (f.get("method") or "GET").upper()
            add(action, "form", ep.url, evidence=f"form {method} on {ep.url}",
                method=method, conf=0.9)
            fields_ = [i.get("name") for i in f.find_all(["input", "textarea", "select"])
                       if i.get("name")]
            joined = urldefrag(urljoin(ep.url, action))[0]
            for h in hits.values():
                if h.url == joined:
                    for fld in fields_:
                        if fld not in h.params:
                            h.params.append(fld)

        for s in soup.find_all("script", src=True):
            src = urljoin(ep.url, s["src"])
            if urlparse(src).netloc == base.netloc:
                js_files.append(src)

        for s in soup.find_all("script"):
            _mine_js_text(s.string or "", ep.url, add, source="js")

        for el in soup.find_all(attrs={"data-url": True}):
            add(el["data-url"], "js", ep.url, evidence="data-url attr")
        for el in soup.find_all(attrs={"data-endpoint": True}):
            add(el["data-endpoint"], "js", ep.url, evidence="data-endpoint attr")
        for link in soup.find_all("link", rel=lambda r: r and "sitemap" in r):
            add(link.get("href", ""), "sitemap", ep.url, evidence="link[rel=sitemap]")

    js_files = list(dict.fromkeys(js_files))[:MAX_JS_FILES]
    for js_url in js_files:
        try:
            async with session.get(js_url, timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT),
                                   headers={"User-Agent": USER_AGENT}) as r:
                if r.status == 200:
                    _mine_js_text(await r.text(errors="ignore"), js_url, add, source="js")
        except Exception:
            continue

    for i, path in enumerate(SPEC_PATHS):
        if i >= MAX_SPEC_PROBES:
            break
        url = origin + path
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10),
                                   headers={"User-Agent": USER_AGENT},
                                   allow_redirects=True) as r:
                if r.status >= 400:
                    continue
                body = await r.text(errors="ignore")
                if path.endswith("robots.txt"):
                    _mine_robots(body, origin, url, add)
                elif "sitemap" in path:
                    _mine_sitemap(body, origin, url, add)
                elif any(x in path for x in ("openapi", "swagger", "api-docs", "api/docs")):
                    _mine_openapi(body, origin, url, add)
                elif "graphql" in path or "graphiql" in path:
                    add(url, "graphql", url, evidence=f"graphql (HTTP {r.status})",
                        method="POST", conf=0.95)
        except Exception:
            continue

    try:
        introspect = {"query": "{ __schema { queryType { name } mutationType { name } } }"}
        async with session.post(origin + "/graphql", json=introspect,
                                timeout=aiohttp.ClientTimeout(total=10),
                                headers={"User-Agent": USER_AGENT, "Content-Type": "application/json"}) as r:
            if r.status == 200:
                j = await r.json()
                if j.get("data"):
                    add(origin + "/graphql", "graphql", origin + "/graphql",
                        evidence="GraphQL introspection succeeded", method="POST", conf=1.0)
    except Exception:
        pass

    return list(hits.values())


def merge_hits(results: list[Endpoint], hits: list[EndpointHit]) -> list[dict]:
    seen: dict[str, bool] = {}
    out: list[dict] = []
    for ep in results:
        key = f"{ep.method} {ep.url}"
        seen[key] = True
        out.append({
            "url": ep.url, "method": ep.method, "source": ep.source,
            "found_on": ep.found_on, "status": ep.status,
            "content_type": ep.content_type, "title": ep.title, "error": ep.error,
        })
    for h in hits:
        key = f"{h.method} {h.url}"
        if key in seen:
            continue
        seen[key] = True
        out.append({
            "url": h.url, "method": h.method, "source": h.source,
            "found_on": h.found_on, "params": h.params, "path_params": h.path_params,
            "confidence": h.confidence, "evidence": h.evidence,
            "status": None, "content_type": "", "title": "", "error": "",
        })
    return out


# ================================================================== BOT
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

admin_state: dict[int, str] = {}


def main_keyboard(is_admin: bool) -> ReplyKeyboardMarkup:
    rows = [
        [KeyboardButton(text="🔗 URL → HTML"), KeyboardButton(text="🕸 Crawl Endpoints")],
        [KeyboardButton(text="🧭 Deep Find"), KeyboardButton(text="📊 Stats")],
    ]
    if is_admin:
        rows.append([KeyboardButton(text="📢 Broadcast"), KeyboardButton(text="👥 Admin")])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)


def _parse_url_args(text: str) -> tuple[str, int, int, set[str]]:
    parts = text.split()
    url = parts[1] if len(parts) > 1 else ""
    if url and not url.startswith(("http://", "https://")):
        url = "https://" + url
    depth = MAX_DEPTH
    cap = MAX_PAGES
    flags: set[str] = set()
    depth_set = False
    for p in parts[2:]:
        pl = p.lower()
        if pl.isdigit():
            if not depth_set:
                depth = int(p); depth_set = True
            else:
                cap = int(p)
        else:
            flags.add(pl)
    return url, depth, cap, flags


async def _ship_jsonl(msg: Message, report: list[dict], name: str, caption: str):
    buf = BufferedInputFile(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in report).encode(),
        filename=name,
    )
    await msg.answer_document(buf, caption=caption)


async def _ship_archives(msg: Message, results: list[Endpoint]):
    archives, manifest = build_html_archives(results)
    if not archives:
        await msg.answer("no html captured — every page was non-html or errored")
        return
    await msg.answer_document(
        BufferedInputFile(manifest_bytes(manifest).read(), filename="manifest.json"),
        caption=(f"manifest: {manifest['total_files']} files, "
                 f"{manifest['parts']} part(s), "
                 f"{manifest['total_uncompressed_bytes'] // 1024} KiB uncompressed, "
                 f"layout={manifest['layout']}"),
    )
    for fname, buf in archives:
        await msg.answer_document(
            BufferedInputFile(buf.read(), filename=fname), caption=fname
        )


@dp.message(Command("start"))
async def cmd_start(msg: Message):
    u = msg.from_user
    add_user(u.id, u.username or "", u.first_name or "User")
    is_admin = (msg.chat.id == ADMIN_ID)
    welcome = (
        "╔════════════════════════╗\n"
        "   ⚡ 𝗨𝗟𝗧𝗜𝗠𝗔𝗧𝗘 𝗦𝗖𝗥𝗔𝗣𝗘𝗥 𝗕𝗢𝗧\n"
        "╚════════════════════════╝\n\n"
        "🔗 <b>URL → HTML</b> — single page, decoded .html\n"
        "🕸 <b>Crawl Endpoints</b> — BFS crawl, JSONL report\n"
        "🧭 <b>Deep Find</b> — JS bundles, sitemaps, OpenAPI, GraphQL\n"
        "📊 <b>Stats</b> — bot counters\n\n"
        "📌 Commands:\n"
        "<code>/html &lt;url&gt;</code> — single page .html\n"
        "<code>/scrape &lt;url&gt; [depth] [cap] [html] [deep]</code>\n"
        "<code>/endpoints &lt;url&gt; [depth] [cap]</code>\n"
        "<code>/stats</code>\n\n"
        "Or just paste a URL — single-page .html by default."
    )
    await msg.answer(welcome, parse_mode="HTML",
                     reply_markup=main_keyboard(is_admin))


@dp.message(F.text == "🔗 URL → HTML")
async def btn_url_html(msg: Message):
    await msg.answer("Send a URL — I fetch + deobfuscate, ship the .html.")


@dp.message(F.text == "🕸 Crawl Endpoints")
async def btn_crawl(msg: Message):
    await msg.answer("Send a URL — I crawl and ship endpoints.jsonl.\n"
                     "Optional: `url depth cap html deep`")


@dp.message(F.text == "🧭 Deep Find")
async def btn_deep(msg: Message):
    await msg.answer("Send a URL — I run the deep endpoint finder (JS, sitemaps, OpenAPI, GraphQL).")


@dp.message(F.text == "📊 Stats")
@dp.message(Command("stats"))
async def cmd_stats(msg: Message):
    u, m = db_stats()
    await msg.answer(
        f"📊 <b>Bot Stats</b>\n\n👥 Users: <code>{u}</code>\n⚡ Total usage: <code>{m}</code>",
        parse_mode="HTML",
    )


@dp.message(F.text == "👥 Admin")
async def btn_admin(msg: Message):
    if msg.chat.id != ADMIN_ID:
        return
    u, m = db_stats()
    await msg.answer(
        f"👥 <b>Admin Panel</b>\n\nUsers: <code>{u}</code>\nUsage: <code>{m}</code>\n"
        f"Admin ID: <code>{ADMIN_ID}</code>",
        parse_mode="HTML",
    )


@dp.message(F.text == "📢 Broadcast")
async def btn_broadcast(msg: Message):
    if msg.chat.id != ADMIN_ID:
        return
    admin_state[msg.chat.id] = "BROADCAST"
    await msg.answer("📢 Send the message text to broadcast (or /cancel to abort).")


@dp.message(Command("cancel"))
async def cmd_cancel(msg: Message):
    admin_state.pop(msg.chat.id, None)
    await msg.answer("✅ Broadcast cancelled.")


@dp.message(Command("html"))
async def cmd_html(msg: Message):
    """Single URL → decoded .html file (bot 1's core feature)."""
    parts = msg.text.split()
    if len(parts) < 2:
        await msg.answer("usage: /html <url>")
        return
    url = parts[1]
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    await _single_html(msg, url)


@dp.message(Command("scrape"))
async def cmd_scrape(msg: Message):
    if len(msg.text.split()) < 2:
        await msg.answer("usage: /scrape <url> [depth] [cap] [html] [deep]")
        return
    url, depth, cap, flags = _parse_url_args(msg.text)
    save_html = bool(flags & {"html", "1", "true"})
    do_deep = "deep" in flags
    log_usage(msg.chat.id, url, "scrape")

    status = await msg.answer(
        f"⏳ <b>Crawling</b>\n<code>{url}</code>\n"
        f"depth=<code>{depth}</code> cap=<code>{cap}</code> "
        f"html=<code>{save_html}</code> deep=<code>{do_deep}</code>",
        parse_mode="HTML",
    )
    t0 = time.monotonic()
    results = await Crawler(CrawlJob(url, depth, cap, save_html=save_html)).run()
    elapsed = time.monotonic() - t0

    base_report = [{k: v for k, v in asdict(e).items() if k != "html"} for e in results]
    await _ship_jsonl(msg, base_report, "endpoints.jsonl",
                      f"{len(results)} endpoints in {elapsed:.1f}s")

    if save_html:
        await _ship_archives(msg, results)

    if do_deep:
        async with aiohttp.ClientSession() as s:
            hits = await find_endpoints_deep(s, url, results)
        report = merge_hits(results, hits)
        by_source: dict[str, int] = {}
        for r in report:
            by_source[r["source"]] = by_source.get(r["source"], 0) + 1
        await msg.answer(f"deep: <code>{len(report)}</code> total — "
                         + ", ".join(f"{k}={v}" for k, v in sorted(by_source.items())),
                         parse_mode="HTML")
        await _ship_jsonl(msg, report, "endpoints_deep.jsonl",
                          f"{len(report)} endpoints (deep)")

    try:
        await status.delete()
    except Exception:
        pass


@dp.message(Command("endpoints"))
async def cmd_endpoints(msg: Message):
    if len(msg.text.split()) < 2:
        await msg.answer("usage: /endpoints <url> [depth] [cap]")
        return
    url, depth, cap, _ = _parse_url_args(msg.text)
    log_usage(msg.chat.id, url, "endpoints")

    status = await msg.answer(
        f"⏳ <b>Deep finder</b>\n<code>{url}</code>\n"
        f"depth=<code>{depth}</code> cap=<code>{cap}</code>",
        parse_mode="HTML",
    )
    t0 = time.monotonic()
    results = await Crawler(CrawlJob(url, depth, cap, save_html=True)).run()
    async with aiohttp.ClientSession() as s:
        hits = await find_endpoints_deep(s, url, results)
    elapsed = time.monotonic() - t0

    report = merge_hits(results, hits)
    by_source: dict[str, int] = {}
    by_method: dict[str, int] = {}
    for r in report:
        by_source[r["source"]] = by_source.get(r["source"], 0) + 1
        by_method[r["method"]] = by_method.get(r["method"], 0) + 1

    await msg.answer(
        f"✅ <b>sheathed</b> — {len(report)} endpoints in {elapsed:.1f}s\n"
        f"sources: {', '.join(f'{k}={v}' for k, v in sorted(by_source.items()))}\n"
        f"methods: {', '.join(f'{k}={v}' for k, v in sorted(by_method.items()))}",
        parse_mode="HTML",
    )
    await _ship_jsonl(msg, report, "endpoints_deep.jsonl",
                      f"{len(report)} endpoints (deep)")
    try:
        await status.delete()
    except Exception:
        pass


async def _single_html(msg: Message, url: str):
    """Fetch one URL, deobfuscate, ship .html (bot 1 style with progress)."""
    log_usage(msg.chat.id, url, "html")
    status = await msg.answer("⏳ 𝗜𝗻𝗶𝘁𝗶𝗮𝗹𝗶𝘇𝗶𝗻𝗴... [0%]\n[░░░░░░░░░░]")
    steps = [
        ("🔍 𝗙𝗲𝘁𝗰𝗵𝗶𝗻𝗴 𝗨𝗥𝗟... [30%]\n[███░░░░░░░]", 0.3),
        ("⚙️ 𝗣𝗿𝗼𝗰𝗲𝘀𝘀𝗶𝗻𝗴 𝗛𝗧𝗠𝗟... [60%]\n[██████░░░░]", 0.3),
    ]
    async with aiohttp.ClientSession() as s:
        html_data, err = await fetch_html(s, url)
    for text, delay in steps:
        await asyncio.sleep(delay)
        try:
            await status.edit_text(text)
        except Exception:
            pass
    await asyncio.sleep(0.2)
    try:
        await status.edit_text("🛡️ 𝗕𝘆𝗽𝗮𝘀𝘀𝗶𝗻𝗴 𝗢𝗯𝗳𝘂𝘀𝗰𝗮𝘁𝗶𝗼𝗻... [85%]\n[████████░░]")
    except Exception:
        pass
    await asyncio.sleep(0.2)

    if err:
        try:
            await status.delete()
        except Exception:
            pass
        await msg.answer(f"❌ <b>Fetch error</b>\n<code>{err}</code>", parse_mode="HTML")
        return

    try:
        await status.edit_text("✅ 𝗙𝗶𝗻𝗮𝗹𝗶𝘇𝗶𝗻𝗴... [100%]\n[██████████]")
    except Exception:
        pass

    parsed = urlparse(url)
    safe = re.sub(r'[^A-Za-z0-9._-]', '_', parsed.netloc) or "page"
    display = f"{safe}.html"
    raw = html_data.encode("utf-8", errors="ignore")
    size_kb = round(len(raw) / 1024, 1)

    await msg.answer_document(
        BufferedInputFile(raw, filename=display),
        caption=(f"✅ <b>HTML extraction complete</b>\n\n"
                 f"📁 <code>{display}</code>\n"
                 f"📦 <code>{size_kb} KB</code>"),
        parse_mode="HTML",
    )
    try:
        await status.delete()
    except Exception:
        pass


@dp.message(F.text.startswith("http://") | F.text.startswith("https://"))
async def on_bare_url(msg: Message):
    """Bare URL → single-page HTML (the default, fast cut)."""
    text = msg.text.strip()
    if text in admin_state.get(msg.chat.id, ""):
        return
    await _single_html(msg, text.split()[0])


@dp.message(F.text)
async def on_other_text(msg: Message):
    # admin broadcast capture
    if msg.chat.id == ADMIN_ID and admin_state.get(msg.chat.id) == "BROADCAST":
        admin_state.pop(msg.chat.id, None)
        text = msg.text
        users = all_user_ids()
        sent = 0
        for uid in users:
            try:
                await bot.send_message(uid, text)
                sent += 1
                await asyncio.sleep(0.05)
            except Exception:
                continue
        await msg.answer(f"✅ Broadcast sent to {sent}/{len(users)} users.")
        return
    if msg.text.startswith("/"):
        await msg.answer("❌ Unknown command. Try /start.")
        return
    await msg.answer("❌ Send a URL or use a menu button. /start for help.")


# ================================================================== ENTRY
async def main():
    print("🤖 Ultimate Scraper Bot starting...")
    print(f"🔑 token: {BOT_TOKEN[:10]}...")
    print(f"👤 admin: {ADMIN_ID}")
    print(f"💾 db: {DB_PATH}")

    # graceful shutdown
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    def _stop():
        print("🛑 signal — stopping")
        stop.set()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:
            pass

    poll_task = asyncio.create_task(dp.start_polling(bot))
    stop_task = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(
        [poll_task, stop_task], return_when=asyncio.FIRST_COMPLETED
    )
    for t in pending:
        t.cancel()
    await bot.session.close()
    print("🤖 Bot stopped.")


if __name__ == "__main__":
    asyncio.run(main())
