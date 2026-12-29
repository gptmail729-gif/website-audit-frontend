#!/usr/bin/env python3
"""
Website Technical + SEO Audit Toolkit v2 (Phase 1 + 2) - Saykat er jonno
Shoe Match (Ghost) + Aquarium Scope (WordPress) + jekono website

Kono pip install lagbe na. Sudhu Python 3.9+ (stdlib only). Read-only:
site e kono change kore na, sudhu pore report dey.

Babohar:
    python audit.py --site https://shoematch.io
    python audit.py --site https://shoematch.io --limit 20
    python audit.py --site https://aquariumscope.com
    python audit.py --url https://shoematch.io/about/
    python audit.py --site https://shoematch.io --keywords keywords.csv

Report: reports/<site>_<date>/ folder e HTML + onek CSV + summary.txt
  audit.csv                 proti page er sob check
  priority_fixes.csv        age konta fix korle lav beshi
  broken_internal_links.csv / broken_external_links.csv
  orphan_pages.csv          keu link kore na emon page + crawl depth
  similarity_pairs.csv      pray-ek content jora (template/cannibalization risk)
  link_suggestions.csv      kon page theke kothay internal link dewa uchit
  image_issues.csv          boro/vanga/alt-chara chobi
  hubs.csv                  pillar/hub page: coverage + bold future anchor
  sitemap_mismatch.csv      sitemap vs live page omil
  fix_queue.csv             impact onujayi sajano exact fix (top 10 = ajker)
  ignored_issues.csv        ignore list-e bad deya issue
  history_compare.csv       ager audit-er sathe new/fixed/unchanged tulona
  history_snapshot.json     ei audit-er snapshot (porer tulonar jonno)

Scaling Phase 1 (2026-12-22): parallel crawl --workers (default 8,
1 = sequential), retry with backoff 403/429/5xx/timeout-e (404 noy).
Top 3 (2026-12-22): history compare (--history), ignore list (--ignore),
prioritized fix queue. Colab-e history_snapshot.json download kore porer
bar upload korte hoy, session bondho hole Colab file muche fele.
"""

import argparse
import csv
import fnmatch
import hashlib
import html
import json
import math
import os
import re
import socket
import ssl
import sys
import threading
import time
import urllib.request
import urllib.error
import urllib.parse
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from pathlib import Path

USER_AGENT = "Mozilla/5.0 (compatible; SaykatAuditBot/2.0; +technical-audit)"
TIMEOUT = 20
STOPWORDS = set("the a an and or of to in on for with what which can you wear "
                "go goes best is are do does how when where your yours this that "
                "it its as at by from be will would should".split())
GENERIC_ANCHORS = {"click here", "here", "read more", "learn more", "this",
                   "link", "more", "see more", "details"}


# ------------------------------------------------------------------ fetch
class _RedirectRecorder(urllib.request.HTTPRedirectHandler):
    def __init__(self):
        self.chain = []

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        self.chain.append((code, newurl))
        return super().redirect_request(req, fp, code, msg, headers, newurl)


# Retry hisab (thread-safe): 403/429/5xx/timeout-e abar try kore
# false "broken" komano. 404/410 kokhono retry hoy na.
_RETRY_LOCK = threading.Lock()
RETRY_STATS = {"retries": 0, "recovered": 0}
RETRYABLE = {202, 403, 429, 500, 502, 503, 504}
# Bot-protection / rate-limit status: page thik thakte pare, crawler-ke
# atkeche. Broken/page-error hisebe gonona hobe na (gentle mode,
# 2026-12-22 colorofshoes 503/202).
BLOCKED_STATUSES = {202, 403, 429, 503}
# False-result fix (2026-12-25, Saykat approved):
SLOW_THRESHOLD_S = 2.5          # slow flag: dubar mepe duibari beshi hole
CANNIB_TITLE_THRESHOLD = 0.8    # title/H1 token Jaccard
CANNIB_CONTENT_THRESHOLD = 0.15  # content shingle Jaccard (boilerplate bad)
WEAK_BRIDGE_NEW_DAYS = 2        # lastmod <2 din: sotti notun post bridge-e dhora na
# (14 din chilo; lastmod=modification bole daily edit-e pray sob
# page bad jeto - 2026-12-25 shoematch-e 244/313 - tai 2 din)
# Gentle mode: dhire crawl (kom worker, delay, lomba retry backoff).
# CLI --gentle ba AUDIT_GENTLE=1 env, ba auto-detect-e chalu hoy.
GENTLE = {"on": os.environ.get("AUDIT_GENTLE") == "1"}


def set_gentle(on):
    GENTLE["on"] = bool(on)
    return GENTLE["on"]


def _retry_wait(headers, attempt):
    """Retry-After header thakle seta (max 10s, gentle-e 30s), na hole
    2s/5s backoff (gentle-e 5s/15s/30s)."""
    cap = 20.0 if GENTLE["on"] else 10.0
    for k, v in (headers or {}).items():
        if k.lower() == "retry-after":
            try:
                return min(max(float(v), 0.5), cap)
            except (TypeError, ValueError):
                pass
    if GENTLE["on"]:
        return (4.0, 10.0, 20.0)[min(attempt, 2)]
    return (2.0, 5.0)[min(attempt, 1)]


def _fetch_once(url):
    """(status, final_url, headers, body, seconds, error, redirect_chain)"""
    rec = _RedirectRecorder()
    opener = urllib.request.build_opener(rec)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT,
                                                 "Accept-Encoding": "identity"})
    start = time.time()
    try:
        with opener.open(req, timeout=TIMEOUT) as r:
            return r.status, r.geturl(), dict(r.headers), r.read(), \
                time.time() - start, "", rec.chain
    except urllib.error.HTTPError as e:
        try:
            body = e.read()
        except Exception:
            body = b""
        return e.code, e.geturl() or url, dict(e.headers or {}), body, \
            time.time() - start, str(e), rec.chain
    except Exception as e:
        return 0, url, {}, b"", time.time() - start, \
            f"{type(e).__name__}: {e}", rec.chain


def fetch(url, retries=None):
    """fetch + retry: 202/403/429/5xx ba network fail hole abar try
    (2 bar, gentle-e lomba backoff-e; recheck pass-e arek sujog). Sesh status
    BLOCKED_STATUSES-e thakle bot-protection, broken na."""
    if retries is None:
        retries = 2
    result = _fetch_once(url)
    for attempt in range(retries):
        status = result[0]
        if status not in RETRYABLE and status != 0:
            break
        with _RETRY_LOCK:
            RETRY_STATS["retries"] += 1
        time.sleep(_retry_wait(result[2], attempt))
        result = _fetch_once(url)
        if result[0] == 200:
            with _RETRY_LOCK:
                RETRY_STATS["recovered"] += 1
            break
    return result


def _head_once(url):
    """Chobi/external link er halka check: (status, size_bytes, final_url)"""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT},
                                 method="HEAD")
    try:
        with urllib.request.urlopen(req, timeout=12) as r:
            return r.status, int(r.headers.get("Content-Length") or 0), r.geturl()
    except urllib.error.HTTPError as e:
        if e.code in (403, 405, 501):  # HEAD bondho thakle GET diye try
            try:
                req2 = urllib.request.Request(
                    url, headers={"User-Agent": USER_AGENT,
                                  "Range": "bytes=0-2047"})
                with urllib.request.urlopen(req2, timeout=12) as r:
                    r.read(2048)
                    total = 0
                    cr = r.headers.get("Content-Range", "")
                    if "/" in cr and cr.rsplit("/", 1)[1].isdigit():
                        total = int(cr.rsplit("/", 1)[1])
                    return (200 if r.status in (200, 206) else r.status), \
                        total, r.geturl()
            except urllib.error.HTTPError as e2:
                return e2.code, 0, url
            except Exception:
                return 0, 0, url
        return e.code, 0, url
    except Exception:
        return 0, 0, url


def head_info(url, retries=None):
    """HEAD check + retry (202/403/429/5xx/timeout-e abar; gentle-e
    lomba backoff)."""
    if retries is None:
        retries = 2
    status, size, final = _head_once(url)
    for attempt in range(retries):
        if status not in RETRYABLE and status != 0:
            break
        with _RETRY_LOCK:
            RETRY_STATS["retries"] += 1
        time.sleep(_retry_wait({}, attempt))
        status, size, final = _head_once(url)
        if status == 200:
            with _RETRY_LOCK:
                RETRY_STATS["recovered"] += 1
            break
    return status, size, final


def _remeasure_response(url):
    """Slow page-er ditiyo map: halka GET (Range, prothom 2KB) diye
    response time abar mapa. Ekbar network deri holei 'slow' bola
    false result (2026-12-25 fix) - tai audit_page sudhu tokhoni
    slow flag dey jokhon ditiyo map-o threshold-er beshi.
    Retry nai (ekta extra request-i jothesto), gentle mode-e delay
    soho. Returns (status, seconds)."""
    if GENTLE["on"]:
        time.sleep(0.7)
    req = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT,
                      "Accept-Encoding": "identity",
                      "Range": "bytes=0-2047"})
    start = time.time()
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            r.read(2048)
            return r.status, time.time() - start
    except urllib.error.HTTPError as e:
        return e.code, time.time() - start
    except Exception:
        return 0, time.time() - start


_HEAD_CACHE = None
_HEAD_CACHE_NORM = {}
HEAD_SKIPPED = set()   # time budget-e skip howa URL (partial check)


def _head_norm(u):
    """Scheme/trailing-slash insensitive cache key: dashboard head_chunk
    ek scheme-e check kore thakle analyze onno scheme-e chaileo hit hobe
    (colorofshoes analyze-loop, 2026-12-22). Query rakha hoy (image)."""
    try:
        p = urllib.parse.urlparse(u)
        return (p.netloc.lower() + (p.path.rstrip("/") or "/") +
                (("?" + p.query) if p.query else ""))
    except Exception:
        return u


def _head_cache():
    """AUDIT_HEAD_CACHE env-e JSON file thakle sekhan theke agei check
    kora HEAD result ney (dashboard chunked mode: head_chunk diye agei
    check kore analyze-e pathay, jate combine step 5-min limit-e na
    atke). Cache-e na thaka URL normal check hoy."""
    global _HEAD_CACHE, _HEAD_CACHE_NORM
    if _HEAD_CACHE is None:
        _HEAD_CACHE = {}
        _HEAD_CACHE_NORM = {}
        path = os.environ.get("AUDIT_HEAD_CACHE")
        if path:
            try:
                raw = json.loads(Path(path).read_text(encoding="utf-8"))
                for u, v in raw.items():
                    try:
                        res = (int(v[0]), int(v[1] or 0), v[2] or u)
                    except Exception:
                        continue
                    _HEAD_CACHE[u] = res
                    _HEAD_CACHE_NORM.setdefault(_head_norm(u), res)
            except Exception:
                _HEAD_CACHE = {}
                _HEAD_CACHE_NORM = {}
    return _HEAD_CACHE


def parallel_head(urls, workers=8, budget_s=None):
    """HEAD check parallel. AUDIT_HEAD_BUDGET_S (ba budget_s) thakle
    budget sesh hole baki URL status -1 (skipped/partial) diye ferot
    jay — analyze kokhono unbounded HEAD-e atke timeout loop-e porbe
    na. Skipped URL broken hisebe gonona hoy na, summary-te PARTIAL
    note ashe."""
    out = {}
    if not urls:
        return out
    cache = _head_cache()
    todo = []
    for url in urls:
        hit = cache.get(url) or _HEAD_CACHE_NORM.get(_head_norm(url))
        if hit is not None:
            out[url] = hit
        else:
            todo.append(url)
    if cache:
        print(f"HEAD check: {len(urls)} URL, cache hit "
              f"{len(urls) - len(todo)}, live check {len(todo)}",
              flush=True)
    if not todo:
        return out
    if budget_s is None:
        try:
            budget_s = float(os.environ.get("AUDIT_HEAD_BUDGET_S") or 0)
        except ValueError:
            budget_s = 0
    if GENTLE["on"]:
        workers = min(workers, 3)
    def _head(u):
        if GENTLE["on"]:
            time.sleep(0.7)
        return head_info(u)
    if not budget_s:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            for url, res in zip(todo, ex.map(_head, todo)):
                out[url] = res
        return out
    from concurrent.futures import wait, FIRST_COMPLETED
    deadline = time.time() + budget_s
    ex = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = {ex.submit(_head, u): u for u in todo}
        pending = set(futures)
        while pending:
            timeout = deadline - time.time()
            if timeout <= 0:
                break
            done, pending = wait(pending, timeout=timeout,
                                 return_when=FIRST_COMPLETED)
            if not done:
                break
            for fut in done:
                u = futures[fut]
                try:
                    out[u] = fut.result()
                except Exception:
                    out[u] = (0, 0, u)
        for fut in pending:
            u = futures[fut]
            out[u] = (-1, 0, u)   # skipped: time budget sesh
            HEAD_SKIPPED.add(u)
        if pending:
            print(f"HEAD time budget ({budget_s:.0f}s) sesh: "
                  f"{len(pending)} URL check skip holo (partial), "
                  "broken hisebe dhora hobe na", flush=True)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    return out


def norm_url(u):
    p = urllib.parse.urlparse(u)
    return f"{p.scheme}://{p.netloc.lower()}{p.path.rstrip('/') or '/'}"


def clean_url(u):
    p = urllib.parse.urlparse(u)
    return urllib.parse.urlunparse((p.scheme, p.netloc, p.path, "", "", ""))


# ------------------------------------------------------------------ sitemap
def get_sitemap(site, delay=0.2):
    """Return (urls, {url: lastmod}, robots_text)"""
    site = site.rstrip("/")
    status, _, _, body, _, _, _ = fetch(site + "/robots.txt")
    robots = body.decode("utf-8", "ignore") if status == 200 else ""
    queue = [l.split(":", 1)[1].strip() for l in robots.splitlines()
             if l.lower().startswith("sitemap:")] or [site + "/sitemap.xml"]
    urls, lastmod, seen = [], {}, set()
    while queue:
        sm = queue.pop(0)
        if sm in seen:
            continue
        seen.add(sm)
        status, _, _, body, _, _, _ = fetch(sm)
        if status != 200 or not body:
            continue
        try:
            root = ET.fromstring(body)
        except ET.ParseError:
            continue
        is_index = root.tag.rsplit("}", 1)[-1] == "sitemapindex"
        for entry in root:  # sudhu direct loc, image:loc noy
            loc = mod = ""
            for child in entry:
                tag = child.tag.rsplit("}", 1)[-1]
                if tag == "loc" and child.text:
                    loc = child.text.strip()
                elif tag == "lastmod" and child.text:
                    mod = child.text.strip()
            if not loc:
                continue
            if is_index:
                queue.append(loc)
            elif not re.search(r"\.(jpg|jpeg|png|webp|gif|svg|ico)$",
                               loc.split("?")[0], re.I):
                urls.append(loc)
                if mod:
                    lastmod[loc] = mod
        time.sleep(delay)
    return list(dict.fromkeys(urls)), lastmod, robots


def robots_analysis(robots):
    issues, agent, disallows = [], None, defaultdict(list)
    sitemaps = 0
    for line in robots.splitlines():
        line = line.split("#")[0].strip()
        if not line or ":" not in line:
            continue
        k, v = [x.strip() for x in line.split(":", 1)]
        k = k.lower()
        if k == "user-agent":
            agent = v.lower()
        elif k == "disallow" and agent and v:
            disallows[agent].append(v)
        elif k == "sitemap":
            sitemaps += 1
    if not robots:
        issues.append("robots.txt nai ba load hoy ni")
    if sitemaps == 0 and robots:
        issues.append("robots.txt e sitemap declare kora nai")
    for path in disallows.get("*", []):
        if path in ("/", "/*"):
            issues.append("robots.txt sob crawler ke puro site block koreche!")
        elif any(path.startswith(p) for p in ("/wp-admin", "/ghost", "/admin")):
            pass  # admin block savabik
    ai_bots = [a for a in disallows if any(
        b in a for b in ("gptbot", "claudebot", "google-extended", "ccbot",
                         "perplexitybot", "bytespider"))]
    return issues, ai_bots


def ssl_expiry(host):
    try:
        ctx = ssl.create_default_context()
        with socket.create_connection((host, 443), timeout=10) as sock:
            with ctx.wrap_socket(sock, server_hostname=host) as s:
                cert = s.getpeercert()
        exp = datetime.strptime(cert["notAfter"], "%b %d %H:%M:%S %Y %Z")
        return (exp.replace(tzinfo=timezone.utc) -
                datetime.now(timezone.utc)).days
    except Exception:
        return None



def crawl_discover(site, max_pages=100, delay=0.2, workers=8):
    """Sitemap na thakle homepage theke internal link dhore page khuje.
    Batch-e parallel fetch, kintu order BFS onujayi-i thake."""
    host = urllib.parse.urlparse(site).netloc.lower()
    start = site.rstrip("/") + "/"
    if fetch(start)[0] == 0 and start.startswith("https://"):
        start = "http://" + start[len("https://"):]  # purono site, https nai
    seen, queue, found = {norm_url(start)}, deque([start]), []
    workers = max(1, workers)
    while queue and len(found) < max_pages:
        batch = [queue.popleft() for _ in range(min(workers, len(queue)))]
        if workers == 1:
            results = [fetch(batch[0])]
        else:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                results = list(ex.map(fetch, batch))
        for url, (status, final, _, body, _, _, _) in zip(batch, results):
            if len(found) >= max_pages:
                break
            if status != 200 or not body:
                continue
            found.append(url)
            parser = PageParser()
            try:
                parser.feed(body.decode("utf-8", "ignore"))
            except Exception:
                continue
            for link in parser.links:
                absu = clean_url(urllib.parse.urljoin(final, link["href"]))
                p = urllib.parse.urlparse(absu)
                if p.scheme in ("http", "https") and p.netloc.lower() == host \
                        and norm_url(absu) not in seen \
                        and not re.search(r"\.(jpg|jpeg|png|webp|gif|svg|pdf|zip|css|js)$", p.path, re.I):
                    seen.add(norm_url(absu))
                    queue.append(absu)
        if workers == 1:
            time.sleep(delay)
    return found

# ------------------------------------------------------------------ parser
class PageParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title, self._in_title = "", False
        self.meta = {}
        self.canonical, self.lang, self.charset = "", "", ""
        self.favicon = False
        self.blocks = []            # (tag, text) h1-h6 / p, order onujayi
        self._block, self._block_text = None, []
        self.images = []            # dict src/alt/width/height/loading
        self.links = []             # dict href/text/body(bool)
        self._link = None
        self.strong_texts = []
        self._strong = None
        self.jsonld = []
        self._jsonld = None
        self.resources = []         # script/link/img src (mixed content check)
        self._skip = 0
        self._chrome = 0            # header/nav/footer er vitore
        self.text_parts = []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "html":
            self.lang = a.get("lang") or ""
        elif tag in ("header", "nav", "footer"):
            self._chrome += 1
        elif tag in ("script", "style", "noscript"):
            if tag == "script":
                if "ld+json" in (a.get("type") or ""):
                    self._jsonld = []
                elif a.get("src"):
                    self.resources.append(a["src"])
            self._skip += 1
        elif tag == "title":
            self._in_title = True
        elif tag == "meta":
            if a.get("charset"):
                self.charset = a["charset"]
            key = (a.get("name") or a.get("property") or "").lower()
            if key:
                self.meta[key] = a.get("content") or ""
        elif tag == "link":
            rel = (a.get("rel") or "").lower()
            if rel == "canonical":
                self.canonical = a.get("href") or ""
            elif "icon" in rel:
                self.favicon = True
            elif a.get("href"):
                self.resources.append(a["href"])
        elif tag in ("h1", "h2", "h3", "h4", "h5", "h6", "p"):
            self._block, self._block_text = tag, []
        elif tag == "img":
            src = a.get("src") or a.get("data-src") or ""
            self.images.append({"src": src, "alt": a.get("alt"),
                                "width": a.get("width"), "height": a.get("height"),
                                "loading": (a.get("loading") or "").lower()})
            if src:
                self.resources.append(src)
        elif tag == "a" and a.get("href") is not None:
            self._link = {"href": a["href"], "text": [],
                          "body": self._chrome == 0}
        elif tag in ("strong", "b") and self._chrome == 0:
            self._strong = []

    def handle_endtag(self, tag):
        if tag in ("header", "nav", "footer") and self._chrome:
            self._chrome -= 1
        elif tag in ("script", "style", "noscript"):
            if self._skip:
                self._skip -= 1
            if tag == "script" and self._jsonld is not None:
                self.jsonld.append("".join(self._jsonld))
                self._jsonld = None
        elif tag == "title":
            self._in_title = False
        elif tag in ("h1", "h2", "h3", "h4", "h5", "h6", "p") \
                and self._block == tag:
            text = " ".join("".join(self._block_text).split())
            if text:
                self.blocks.append((tag, text))
            self._block = None
        elif tag == "a" and self._link is not None:
            self._link["text"] = " ".join("".join(self._link["text"]).split())
            self.links.append(self._link)
            self._link = None
        elif tag in ("strong", "b") and self._strong is not None:
            text = " ".join("".join(self._strong).split())
            if text:
                self.strong_texts.append(text)
            self._strong = None

    def handle_data(self, data):
        if self._jsonld is not None:
            self._jsonld.append(data)
            return
        if self._in_title:
            self.title += data
        if self._block:
            self._block_text.append(data)
        if self._link is not None:
            self._link["text"].append(data)
        if self._strong is not None:
            self._strong.append(data)
        if not self._skip:
            self.text_parts.append(data)


def sentences(text):
    return len([s for s in re.split(r"[.!?]+", text) if len(s.split()) >= 3])


def schema_check(jsonld_blocks):
    """Return (types, issues)"""
    types, issues = [], []
    for raw in jsonld_blocks:
        try:
            data = json.loads(raw)
        except Exception:
            issues.append("JSON-LD parse hoy na (vanga schema)")
            continue
        items = data if isinstance(data, list) else [data]
        for item in items:
            if not isinstance(item, dict):
                continue
            graph = item.get("@graph") or [item]
            for node in graph:
                if not isinstance(node, dict):
                    continue
                t = node.get("@type", "")
                if isinstance(t, list):
                    types += t
                    t = t[0] if t else ""
                elif t:
                    types.append(t)
                if t in ("Article", "BlogPosting", "NewsArticle"):
                    for field in ("headline", "author", "datePublished", "image"):
                        if not node.get(field):
                            issues.append(f"Article schema te {field} nai")
                if t in ("Organization", "Person") and not node.get("sameAs"):
                    issues.append(f"{t} schema te sameAs nai")
    return types, issues


# ------------------------------------------------------------------ per page
def audit_page(url, site_host):
    status, final, headers, body, secs, error, chain = fetch(url)
    page = {"url": url, "status": status, "final_url": final,
            "redirected": "yes" if norm_url(final) != norm_url(url) else "",
            "redirect_chain": len(chain),
            "response_sec": round(secs, 2), "response_sec_2": "",
            "slow_confirmed": "",
            "size_kb": round(len(body) / 1024),
            "title": "", "title_len": 0, "meta_len": 0, "canonical_ok": "",
            "noindex": "", "h1_count": 0, "h1": "", "h2_count": 0,
            "word_count": 0, "images": 0, "images_no_alt": 0,
            "internal_links": 0, "body_internal_links": 0,
            "external_links": 0, "incoming_links": 0, "crawl_depth": "",
            "internal_pagerank": 0, "schema_types": "", "og_title": "",
            "rule_violations": 0, "issues": "", "bot_blocked": "",
            "error": error if not status else "",
            "_internal": [], "_external": [], "_anchors": [],
            "_images": [], "_strong": [], "_text": "", "_meta_desc": "",
            "_headers": headers}
    if status != 200 or not body:
        if status in BLOCKED_STATUSES:
            page["bot_blocked"] = "yes"
            page["issues"] = (f"BOT-PROTECTION HTTP {status} "
                              "(site protection-e atkeche, page thik "
                              "thakte pare)")
        else:
            page["issues"] = f"HTTP {status}" if status else "FETCH FAILED"
        return page

    parser = PageParser()
    try:
        parser.feed(body.decode("utf-8", "ignore"))
    except Exception:
        pass
    meta = parser.meta
    headings = [(t, x) for t, x in parser.blocks if t != "p"]
    paras = [x for t, x in parser.blocks if t == "p"]
    page["title"] = " ".join(parser.title.split())
    page["title_len"] = len(page["title"])
    page["_meta_desc"] = " ".join((meta.get("description") or "").split())
    page["meta_len"] = len(page["_meta_desc"])
    page["canonical_ok"] = "yes" if parser.canonical and norm_url(
        urllib.parse.urljoin(final, parser.canonical)) == norm_url(final) \
        else ("missing" if not parser.canonical else "MISMATCH")
    page["noindex"] = "YES" if "noindex" in (meta.get("robots") or "").lower() else ""
    h1s = [x for t, x in headings if t == "h1"]
    page["h1_count"], page["h1"] = len(h1s), h1s[0] if h1s else ""
    page["h2_count"] = sum(1 for t, _ in headings if t == "h2")
    page["_text"] = " ".join(" ".join(parser.text_parts).split())
    page["word_count"] = len(page["_text"].split())
    page["images"] = len(parser.images)
    page["images_no_alt"] = sum(1 for i in parser.images
                                if not (i["alt"] or "").strip())
    page["_images"] = [{**i, "src": urllib.parse.urljoin(final, i["src"])}
                       for i in parser.images if i["src"]]
    page["og_title"] = "yes" if meta.get("og:title") else ""
    page["_strong"] = parser.strong_texts
    types, schema_issues = schema_check(parser.jsonld)
    page["schema_types"] = ",".join(sorted(set(types)))

    for link in parser.links:
        absu = urllib.parse.urljoin(final, link["href"])
        p = urllib.parse.urlparse(absu)
        if p.scheme not in ("http", "https") or p.path.startswith("/cdn-cgi/"):
            continue
        clean = clean_url(absu)
        if p.netloc.lower() == site_host:
            page["internal_links"] += 1
            page["_internal"].append(clean)
            if link["body"]:
                page["body_internal_links"] += 1
                page["_anchors"].append((clean, link["text"]))
        else:
            page["external_links"] += 1
            page["_external"].append(clean)

    # ---- Saykat er nijer niyom + content check
    violations = []
    long_paras = [p for p in paras if sentences(p) > 2]
    if long_paras:
        violations.append(f"{len(long_paras)} paragraph e 2 er beshi sentence")
    # heading er por por paragraph songkhya
    run = 0
    for tag, _ in parser.blocks:
        run = run + 1 if tag == "p" else 0
        if run == 5:
            violations.append("ek heading er niche 4 er beshi paragraph")
    intro = []
    for tag, text in parser.blocks:
        if tag in ("h2", "h3"):
            break
        if tag == "p":
            intro.append(text)
    page["_intro_paras"] = len(intro)
    faq_at = next((i for i, (t, x) in enumerate(headings)
                   if t == "h2" and re.search(r"faq|frequently asked", x, re.I)),
                  None)
    page["_faq_h3"] = 0
    if faq_at is not None:
        page["_faq_h3"] = sum(1 for t, _ in headings[faq_at + 1:] if t == "h3")
        if page["_faq_h3"] == 0:
            violations.append("FAQ ache kintu question H3 na")
    page["rule_violations"] = len(violations)

    # ---- issue list
    iss = []
    if not page["title"]:
        iss.append("title missing")
    elif page["title_len"] > 60:
        iss.append(f"title long ({page['title_len']})")
    elif page["title_len"] < 25:
        iss.append(f"title short ({page['title_len']})")
    if not page["_meta_desc"]:
        iss.append("meta description missing")
    elif page["meta_len"] > 160:
        iss.append(f"meta long ({page['meta_len']})")
    elif page["meta_len"] < 70:
        iss.append(f"meta short ({page['meta_len']})")
    if page["canonical_ok"] != "yes":
        iss.append(f"canonical {page['canonical_ok']}")
    if page["noindex"]:
        iss.append("NOINDEX")
    if page["h1_count"] == 0:
        iss.append("H1 missing")
    elif page["h1_count"] > 1:
        iss.append(f"H1 x{page['h1_count']}")
    levels = [int(t[1]) for t, _ in headings]
    if any(b - a > 1 for a, b in zip(levels, levels[1:])):
        iss.append("heading hierarchy skip (H2 theke soja H4 jatio)")
    dup_h2 = [x for x, n in Counter(x.lower() for t, x in headings
                                    if t == "h2").items() if n > 1]
    if dup_h2:
        iss.append(f"duplicate H2 ({len(dup_h2)})")
    # Listing page (tag/category/author/homepage/search/pagination)
    # e thin/alt/schema asol dosh na (post list dekhay, nijer content
    # na) - issue/health theke bad (2026-12-25 fix). Page list +
    # link graph-e thake.
    listing = is_listing_page(url)
    if page["word_count"] < 300 and not listing:
        iss.append(f"thin content ({page['word_count']} words)")
    if page["images_no_alt"] and not listing:
        iss.append(f"{page['images_no_alt']} image alt missing/empty")
    no_dim = sum(1 for i in parser.images if not (i["width"] and i["height"]))
    if parser.images and no_dim == len(parser.images):
        iss.append("kono chobitei width/height nai (CLS risk)")
    if page["body_internal_links"] == 0:
        iss.append("body te 0 internal link")
    if page["response_sec"] > SLOW_THRESHOLD_S:
        # Double-measure: ditiyo map-o beshi holei slow. Chunked
        # mode-e eta crawl_chunk-er bhetorei hoy (budget guard
        # remaining ferot dey), analyze-e live check hoy na.
        st2, secs2 = _remeasure_response(url)
        page["response_sec_2"] = round(secs2, 2)
        if st2 in (200, 206) and secs2 > SLOW_THRESHOLD_S:
            page["slow_confirmed"] = "yes"
            iss.append(f"slow ({page['response_sec']}s + "
                       f"{page['response_sec_2']}s, dubar mepe)")
    if not page["og_title"]:
        iss.append("og:title missing")
    if not types and not listing:
        iss.append("schema (JSON-LD) nai")
    if not listing:
        iss += schema_issues
    if not meta.get("viewport"):
        iss.append("viewport meta nai (mobile)")
    if not parser.lang:
        iss.append("html lang attribute nai")
    mixed = [r for r in parser.resources if r.startswith("http://")]
    if final.startswith("https://") and mixed:
        iss.append(f"mixed content ({len(mixed)} http resource)")
    if re.search(r"\b404\b|page not found", page["title"] + page["h1"], re.I) \
            or (page["word_count"] < 80 and
                "not found" in page["_text"].lower()):
        iss.append("SOFT 404 sombhabona (200 kintu not-found page)")
    if len(chain) > 1:
        iss.append(f"redirect chain ({len(chain)} hop)")
    path = urllib.parse.urlparse(url).path
    if len(url) > 100:
        iss.append(f"URL beshi lomba ({len(url)})")
    if path != path.lower():
        iss.append("URL e boro hater okkhor")
    if "_" in path:
        iss.append("URL e underscore")
    generic = sum(1 for _, t in page["_anchors"]
                  if t.lower() in GENERIC_ANCHORS)
    empty_anchor = sum(1 for _, t in page["_anchors"] if not t)
    if generic:
        iss.append(f"generic anchor text x{generic} (click here jatio)")
    if empty_anchor:
        iss.append(f"khali anchor text x{empty_anchor}")
    iss += [f"NIYOM: {v}" for v in violations]
    page["issues"] = "; ".join(dict.fromkeys(iss))
    return page


# ------------------------------------------------------------------ Phase 2
def shingles(text, n=5):
    words = [w for w in re.findall(r"[a-z0-9]+", text.lower())
             if w not in STOPWORDS]
    return {" ".join(words[i:i + n]) for i in range(max(0, len(words) - n + 1))}


def is_listing_page(url):
    """Homepage/archive/listing page kina (jekono CMS, generic pattern).

    Listing page e ek-i post list dekhay bole content/title mile jay,
    kintu asol post duplicate na. Tai similarity/cannibalization
    check e egulo ignore korte hobe, sudhu asol post page dhorte hobe.

    Ignore pattern (Ghost + WordPress + generic, site-specific na):
    - homepage: /
    - tag/category/author archive: /tag/ /tags/ /category/
      /categories/ /author/ (prothom segment hisebe)
    - archive/search listing: /archive/ /archives/ /search/
    - pagination: /page/<number> (sheshe, jekono jaygay)
    - date archive: /<year>/ /<year>/<month>/ /<year>/<month>/<day>/
    - WordPress query listing: ?s= ?paged= ?cat= ?tag= ?author=
      ?category_name= ?m= (date archive query)
    """
    parsed = urllib.parse.urlparse(url)
    path = parsed.path.rstrip("/") or "/"
    if path == "/":
        return True
    segments = [s.lower() for s in path.split("/") if s]
    if segments and segments[0] in (
            "tag", "tags", "category", "categories", "author",
            "archive", "archives", "search"):
        return True
    if re.search(r"/page/\d+$", path, re.I):
        return True
    # Date archive: /2026/ ba /2026/12/ ba /2026/12/22/
    if re.fullmatch(r"/\d{4}(/\d{1,2}(/\d{1,2})?)?", path):
        return True
    query_keys = {k.lower() for k, _ in
                  urllib.parse.parse_qsl(parsed.query)}
    if query_keys & {"s", "paged", "cat", "tag", "author",
                     "category_name", "m"}:
        return True
    return False


# Phase 3: similarity/cannibalization candidate hisab (report/debug er jonno)
SIMILARITY_STATS = {}


def _indexed_similar_pairs(items, threshold, stats_key):
    """Inverted index diye candidate jora, tarpor exact Jaccard.

    items: [(url, set), ...] — folafol all-pairs er sathe hubuhu ek.
    Element duto bhage bhag: rare (df <= K) ar common (df > K).
    1) Rare element share kora jora index theke candidate hoy
       (posting list kokhonoi K er beshi na, tai candidate bisforon
       hote pare na).
    2) Rare share na kora jorar overlap sudhu common element-ei hote
       pare. Jaccard >= t hole overlap >= t*|A| lagbei, tai jey
       page-er common element t*|A| er kom ("dense" na), tar asol
       jora obosshoi rare share korbe — 1 no. dhapai dhora porbe.
       Baki dense-dense jora common-element bitset diye exact hisab
       hoy (bit_count), set intersection er cheye onek druto.
    Tai kono asol jora bad pore na, ar boilerplate-heavy site-eo
    candidate set fule othe na.
    """
    items = [(u, s) for u, s in items if s]
    n = len(items)
    df = Counter()
    for _, s in items:
        df.update(s)
    cap = max(50, n // 50)
    common_bit = {}
    masks = []
    common_counts = []
    index = {}
    for i, (_, s) in enumerate(items):
        mask = 0
        common = 0
        for x in s:
            if df[x] > cap:
                common += 1
                bit = common_bit.get(x)
                if bit is None:
                    bit = common_bit[x] = len(common_bit)
                mask |= 1 << bit
            else:
                index.setdefault(x, []).append(i)
        masks.append(mask)
        common_counts.append(common)
    candidates = set()
    for posting in index.values():
        for a in range(len(posting)):
            base = posting[a] * n
            for b in range(a + 1, len(posting)):
                candidates.add(base + posting[b])
    pairs = []

    def check(i, j, inter):
        a, sa = items[i]
        b, sb = items[j]
        if min(len(sa), len(sb)) < threshold * max(len(sa), len(sb)):
            return
        union = len(sa) + len(sb) - inter
        sim = inter / union if union else 0
        if sim >= threshold:
            pairs.append((round(sim, 3), a, b))

    for code in candidates:
        i, j = divmod(code, n)
        check(i, j, len(items[i][1] & items[j][1]))
    dense = [i for i in range(n)
             if common_counts[i] >= math.ceil(threshold * len(items[i][1]))]
    dense_checked = 0
    for a in range(len(dense)):
        i = dense[a]
        for b in range(a + 1, len(dense)):
            j = dense[b]
            if i * n + j in candidates:
                continue
            dense_checked += 1
            # rare share nai, tai overlap = common bitset overlap-i
            check(i, j, (masks[i] & masks[j]).bit_count())
    SIMILARITY_STATS[stats_key] = {
        "pages": n,
        "all_pairs": n * (n - 1) // 2,
        "candidates": len(candidates),
        "dense_pages": len(dense),
        "dense_pairs_checked": dense_checked,
        "index_keys": len(index),
        "common_keys": len(common_bit),
        "max_posting": max((len(v) for v in index.values()), default=0),
    }
    return sorted(pairs, reverse=True)


def similarity_pairs(pages, threshold=0.30):
    """Boilerplate (nav/footer) bad diye content similarity jora.

    Listing page (homepage/tag/author/pagination) bad: sudhu asol
    post page gulor moddhe duplicate/similar dhora hobe.
    Phase 3: all-pairs er bodle inverted index (folafol ek-i).
    """
    sets = {p["url"]: shingles(p["_text"]) for p in pages
            if p["status"] == 200 and not is_listing_page(p["url"])}
    df = Counter()
    for s in sets.values():
        df.update(s)
    limit = max(3, int(len(sets) * 0.3))
    sets = {u: {x for x in s if df[x] <= limit} for u, s in sets.items()}
    items = [(u, s) for u, s in sets.items() if len(s) >= 20]
    return _indexed_similar_pairs(items, threshold, "similarity")


CANNIB_DETAILS = {}   # (url_a, url_b) -> content shingle similarity


def title_cannibalization(pages):
    """Live cannibalization risk jora (2026-12-25 stricter niyom).

    Sudhu title/H1 millei hobe na: programmatic site-e color-variant
    title ("Black Dress" vs "Navy Dress") mile, kintu intent alada -
    false alarm hoto. Ekhon lagbe DUTOI:
      title/H1 token Jaccard >= 0.8  AND
      content shingle Jaccard >= 0.15 (boilerplate bad diye)
    Ba exact eki normalized title (tokhon content na mille-o flag).
    Content khub chhoto (<20 shingle) hole proman nai bole sudhu
    exact-title jora-i flag hoy. Listing page bad.
    Returns [(title_similarity, url_a, url_b), ...] ager motoi;
    content similarity CANNIB_DETAILS-e thake report-er jonno.
    """
    def tokens(s):
        return {w for w in re.findall(r"[a-z0-9]+", s.lower())
                if w not in STOPWORDS}

    def norm_title(s):
        return " ".join(re.findall(r"[a-z0-9]+", s.lower()))

    content_pages = [p for p in pages if p["status"] == 200 and p["title"]
                     and not is_listing_page(p["url"])]
    items = [(p["url"], tokens(p["title"] + " " + p["h1"]))
             for p in content_pages]
    candidates = _indexed_similar_pairs(
        items, CANNIB_TITLE_THRESHOLD, "cannibalization")
    # Exact eki title: token set khali/chhoto hole index-e nao aste
    # pare, tai alada kore dhora.
    by_title = defaultdict(list)
    for p in content_pages:
        nt = norm_title(p["title"])
        if nt:
            by_title[nt].append(p["url"])
    exact_pairs = set()
    for urls in by_title.values():
        for i in range(len(urls)):
            for j in range(i + 1, len(urls)):
                exact_pairs.add(tuple(sorted((urls[i], urls[j]))))
    cand = {(a, b): s for s, a, b in candidates}
    for a, b in exact_pairs:
        cand.setdefault((a, b), 1.0)
        cand.setdefault((b, a), 1.0)
    if not cand:
        CANNIB_DETAILS.clear()
        return []
    # Content shingle set (similarity_pairs-er moto boilerplate bad)
    sets = {p["url"]: shingles(p.get("_text", ""))
            for p in content_pages}
    df = Counter()
    for s in sets.values():
        df.update(s)
    limit = max(3, int(len(sets) * 0.3))
    sets = {u: {x for x in s if df[x] <= limit}
            for u, s in sets.items()}
    CANNIB_DETAILS.clear()
    out = []
    seen = set()
    for (a, b), title_sim in cand.items():
        key = tuple(sorted((a, b)))
        if key in seen:
            continue
        seen.add(key)
        sa, sb = sets.get(a, set()), sets.get(b, set())
        if len(sa) >= 20 and len(sb) >= 20:
            union = len(sa) + len(sb) - len(sa & sb)
            content_sim = len(sa & sb) / union if union else 0
        else:
            content_sim = None   # proman deyar moto content nai
        CANNIB_DETAILS[key] = (round(content_sim, 3)
                               if content_sim is not None else "")
        if key in exact_pairs or (
                content_sim is not None
                and content_sim >= CANNIB_CONTENT_THRESHOLD):
            out.append((title_sim, a, b))
    return sorted(out, reverse=True)


def link_graph(pages, site_root):
    """Incoming, crawl depth (BFS), internal PageRank, orphan list."""
    by_norm = {norm_url(p["url"]): p for p in pages}
    outgoing = {}
    for p in pages:
        targets = {norm_url(u) for u in p["_internal"]} & set(by_norm)
        targets.discard(norm_url(p["url"]))
        outgoing[norm_url(p["url"])] = targets
        for t in targets:
            by_norm[t]["incoming_links"] += 1
    # BFS depth homepage theke
    root = norm_url(site_root)
    if root in by_norm:
        depth = {root: 0}
        queue = deque([root])
        while queue:
            cur = queue.popleft()
            for nxt in outgoing.get(cur, ()):
                if nxt not in depth:
                    depth[nxt] = depth[cur] + 1
                    queue.append(nxt)
        for u, d in depth.items():
            by_norm[u]["crawl_depth"] = d
    # PageRank (internal)
    nodes = list(by_norm)
    rank = {u: 1.0 / max(len(nodes), 1) for u in nodes}
    for _ in range(30):
        new = {u: 0.15 / max(len(nodes), 1) for u in nodes}
        dangling = sum(rank[u] for u in nodes if not outgoing[u])
        for u in nodes:
            new[u] += 0.85 * dangling / max(len(nodes), 1)
            for t in outgoing[u]:
                new[t] += 0.85 * rank[u] / len(outgoing[u])
        rank = new
    for u in nodes:
        by_norm[u]["internal_pagerank"] = round(rank[u] * 1000, 3)
    orphans = [p for p in pages if p["incoming_links"] == 0
               and norm_url(p["url"]) != root and p["status"] == 200]
    return orphans, outgoing


STATIC_SLUGS = {"about", "about-us", "contact", "contact-us",
                "privacy", "privacy-policy", "terms", "terms-of-service",
                "disclaimer", "cookie-policy", "sitemap", "search"}


def _parse_lastmod(value):
    """Sitemap lastmod -> aware datetime ba None."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        try:
            dt = datetime.strptime(str(value).strip()[:10], "%Y-%m-%d")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def hub_analysis(pages, outgoing, lastmod=None, now=None):
    """Pillar/hub auto-detect: body theke onek internal link jay emon page.
    Cluster->pillar backlink + bridge-link (3+) check.

    Weak bridge scope (2026-12-25 fix): 3/3 niyom sudhu asol
    cluster/content post-er jonno. Bad jay: hub/pillar nije
    (25+ outgoing), hub-like page (15+ body internal link - generic
    hub slug/title pattern-er bodle link achoron diye dhora, tai
    jekono site-e kaj kore), listing page (tag/category/author/
    homepage/search/pagination), static page (about/contact/
    privacy...), ar sitemap lastmod onujayi 2 diner kom boyosi
    notun post (bridge link bosanor somoy pay ni; lastmod
    modification date bole lomba window dile daily edit kora
    purono post-o bad jeto, tai matro 2 din).
    Returns (hub_rows, weak_bridge, excluded_stats)."""
    lastmod = lastmod or {}
    now = now or datetime.now(timezone.utc)
    by_norm = {norm_url(p["url"]): p for p in pages}
    hubs = [p for p in pages if p["status"] == 200
            and len(outgoing.get(norm_url(p["url"]), ())) >= 25]
    hub_norms = {norm_url(p["url"]) for p in hubs}
    hub_rows = []
    for h in hubs:
        linked = outgoing[norm_url(h["url"])]
        bold = [s for s in h["_strong"] if len(s.split()) >= 3]
        hub_rows.append({
            "hub_url": h["url"], "title": h["title"],
            "links_to_pages": len(linked),
            "bold_future_anchors": len(bold),
            "bold_examples": " | ".join(bold[:5])})
    excluded = {"hub": 0, "hub_like": 0, "listing": 0,
                "static": 0, "new_post": 0, "checked": 0}
    weak_bridge = []
    if hubs:
        for p in pages:
            u = norm_url(p["url"])
            if p["status"] != 200:
                continue
            if u in hub_norms:
                excluded["hub"] += 1
                continue
            if is_listing_page(p["url"]):
                excluded["listing"] += 1
                continue
            slug = urllib.parse.urlparse(p["url"]).path.strip("/").lower()
            if slug in STATIC_SLUGS:
                excluded["static"] += 1
                continue
            body_targets = {norm_url(x) for x, _ in p["_anchors"]}
            if len(body_targets & set(by_norm)) >= 15:
                excluded["hub_like"] += 1
                continue
            mod = _parse_lastmod(lastmod.get(p["url"])
                                 or lastmod.get(u))
            if mod and (now - mod) < timedelta(
                    days=WEAK_BRIDGE_NEW_DAYS):
                excluded["new_post"] += 1
                continue
            excluded["checked"] += 1
            to_hub = len(body_targets & hub_norms)
            to_posts = len([t for t in body_targets & set(by_norm)
                            if t not in hub_norms and t != u])
            if to_hub == 0 or to_posts < 2:
                weak_bridge.append({
                    "url": p["url"], "links_to_pillar": to_hub,
                    "links_to_other_posts": to_posts,
                    "problem": ("pillar backlink nai" if to_hub == 0 else
                                "bridge/sibling link kom (3/3 niyom)")})
    return hub_rows, weak_bridge, excluded


def link_suggestions(pages, pairs, outgoing):
    by_url = {p["url"]: p for p in pages}
    sugg = defaultdict(list)
    for sim, a, b in pairs:
        if norm_url(b) not in outgoing.get(norm_url(a), ()):
            sugg[a].append((sim, b))
        if norm_url(a) not in outgoing.get(norm_url(b), ()):
            sugg[b].append((sim, a))
    rows = []
    for src, cands in sugg.items():
        for sim, dst in sorted(cands, reverse=True)[:3]:
            anchor = by_url[dst]["h1"] or by_url[dst]["title"]
            rows.append({"from_page": src, "to_page": dst,
                         "similarity": sim, "suggested_anchor": anchor[:80]})
    return rows


def keyword_coverage(pages, keyword_file):
    kws = []
    with open(keyword_file, newline="", encoding="utf-8-sig") as f:
        for row in csv.reader(f):
            if row and row[0].strip() and row[0].lower() != "keyword":
                kws.append(row[0].strip())
    titles = " || ".join((p["title"] + " " + p["h1"]).lower() for p in pages)
    anchors = " || ".join(t.lower() for p in pages for _, t in p["_anchors"])
    bold = " || ".join(s.lower() for p in pages for s in p["_strong"])
    body = " || ".join(p["_text"].lower() for p in pages)
    rows = []
    for kw in kws:
        k = kw.lower()
        where = ("title/H1" if k in titles else
                 "anchor link" if k in anchors else
                 "bold future-anchor" if k in bold else
                 "body text" if k in body else "NOT COVERED")
        rows.append({"keyword": kw, "coverage": where})
    return rows


def _html_table(rows, limit=500, empty_title="Kono somossa nai",
                empty_desc="Ei check-e sob thik ache."):
    if not rows:
        return ('<div class="clean"><div class="clean-icon">✓</div>'
                f'<div><strong>{html.escape(empty_title)}</strong>'
                f'<div class="muted">{html.escape(empty_desc)}</div>'
                '</div></div>')
    fields = []
    for r in rows[:50]:
        for k in r:
            if k not in fields and not k.startswith("_"):
                fields.append(k)
    def col_cls(f):
        f = f.lower()
        if any(k in f for k in ("url", "page", "example", "all_pages",
                                "from", "to_", "target", "image", "src",
                                "canonical", "link")):
            return "col-url"
        if any(k in f for k in ("action", "desc", "issue", "title",
                                "anchor", "problem", "suggestion",
                                "keyword", "metric", "host")):
            return "col-wide"
        if any(k in f for k in ("rank", "impact", "count", "affected",
                                "effort", "status", "score", "links",
                                "anchors", "today", "depth", "words",
                                "similarity", "size", "sec")):
            return "col-num"
        return "col-mid"
    head = "".join(f'<th class="{col_cls(f)}">'
                   f'{html.escape(str(f).replace("_", " "))}</th>'
                   for f in fields)
    body = []
    for r in rows[:limit]:
        cells = []
        for f in fields:
            v = r.get(f, "")
            text = html.escape(str(v))
            if isinstance(v, str) and v.startswith("http"):
                short = text if len(text) <= 52 else text[:49] + "…"
                cells.append(f'<td class="{col_cls(f)}"><a href="{text}" '
                             f'target="_blank" rel="noopener" '
                             f'title="{text}">{short}</a></td>')
            else:
                cells.append(f'<td class="{col_cls(f)}">{text}</td>')
        body.append("<tr>" + "".join(cells) + "</tr>")
    note = (f'<div class="muted" style="margin-top:10px">Prothom {limit} ta '
            f'dekhano holo, baki CSV file-e ache.</div>'
            if len(rows) > limit else "")
    return (f'<div class="tbl-wrap"><table><thead><tr>{head}</tr></thead>'
            f'<tbody>{"".join(body)}</tbody></table></div>{note}')


def premium_html(site, pages, score, score_notes, priority, stats, notes,
                 sections=None):
    """Premium interactive dashboard: sidebar-e function click korlei
    oi function-er error/result dekhay. Sob section ek HTML file-e."""
    sections = sections or []
    host = urllib.parse.urlparse(site).netloc or site
    color = "#34d399" if score >= 90 else "#fbbf24" if score >= 75 \
        else "#fb923c" if score >= 55 else "#f87171"
    verdict = ("Darun obostha" if score >= 90 else
               "Valo, kichu fix lagbe" if score >= 75 else
               "Majhari, onek fix lagbe" if score >= 55 else
               "Kharap obostha, age priority fix gulo koren")
    import math
    circ = 2 * math.pi * 52
    dash = circ * score / 100
    gauge = f"""
    <svg width="140" height="140" viewBox="0 0 140 140">
      <circle cx="70" cy="70" r="52" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="13"/>
      <circle cx="70" cy="70" r="52" fill="none" stroke="{color}" stroke-width="13"
        stroke-linecap="round" stroke-dasharray="{dash:.1f} {circ:.1f}"
        transform="rotate(-90 70 70)"/>
      <text x="70" y="74" text-anchor="middle" font-size="38" font-weight="800" fill="#fff">{score}</text>
      <text x="70" y="94" text-anchor="middle" font-size="12" fill="#dbe4ff">/ 100</text>
    </svg>"""
    kpis = "".join(
        f'<button class="kpi" onclick="go(\'{target}\')">'
        f'<div class="kpi-num" style="color:{c}">{v}</div>'
        f'<div class="kpi-label">{html.escape(label)}</div></button>'
        for label, v, c, target in stats)
    max_score = max([r["priority_score"] for r in priority], default=1) or 1
    pri_rows = []
    for r in priority[:15]:
        sev = ("Critical" if r["priority_score"] >= 40 else
               "High" if r["priority_score"] >= 15 else
               "Medium" if r["priority_score"] >= 5 else "Low")
        pri_rows.append(f"""
        <div class="pri">
          <span class="badge {sev.lower()}">{sev}</span>
          <div class="pri-main"><div>{html.escape(r['issue'])}</div>
          <div class="bar"><div style="width:{r['priority_score'] * 100 // max_score}%"></div></div></div>
          <div class="pri-pages">{r['pages_affected']} page</div>
        </div>""")
    notes_html = "".join(f"<li>{html.escape(n)}</li>" for n in notes)
    deductions = "".join(f"<li>{html.escape(n)}</li>" for n in score_notes) \
        or "<li>Kono deduction nai</li>"

    nav = ['<button class="nav-item active" data-target="overview" '
           'onclick="go(\'overview\')"><span>Overview</span></button>']
    panels = [f"""
    <section class="panel active" id="panel-overview">
      <div class="hero">
        <div>{gauge}</div>
        <div><div class="hero-host">{html.escape(host)}</div>
        <div class="hero-verdict">{verdict}</div>
        <div class="hero-date">{datetime.now():%d %B %Y, %H:%M} · {len(pages)} page checked ·
        bam pasher function-e click korlei oi check-er error dekhba</div></div>
      </div>
      <div class="kpis">{kpis}</div>
      <div class="grid2">
        <div class="card"><h2>Priority Fix — age egulo</h2>
          {''.join(pri_rows) or '<div class="muted">Kono priority fix nai.</div>'}</div>
        <div>
          <div class="card"><h2>Score deduction</h2><ul>{deductions}</ul></div>
          <div class="card" style="margin-top:18px"><h2>Site notes</h2>
            <ul>{notes_html or '<li>Kono note nai</li>'}</ul></div>
        </div>
      </div>
    </section>"""]
    for sec in sections:
        rows = sec["rows"]
        badge_cls = "count ok" if not rows else "count"
        badge = sec.get("badge") or ("✓" if not rows else str(len(rows)))
        nav.append(
            f'<button class="nav-item" data-target="{sec["id"]}" '
            f'onclick="go(\'{sec["id"]}\')"><span>{html.escape(sec["title"])}</span>'
            f'<span class="{badge_cls}">{badge}</span></button>')
        panels.append(f"""
    <section class="panel" id="panel-{sec['id']}">
      <div class="card">
        <div class="sec-head"><div><h2>{html.escape(sec['title'])}</h2>
        <div class="muted">{html.escape(sec.get('desc', ''))}</div></div>
        <input class="search" type="search" placeholder="Search..."
          oninput="filterRows(this, 'panel-{sec['id']}')"></div>
        {_html_table(rows, empty_title=sec.get('empty_title', 'Kono somossa nai'),
                     empty_desc=sec.get('empty_desc', 'Ei check-e sob thik ache.'))}
      </div>
    </section>""")

    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>SEO Audit — {html.escape(host)}</title>
<script>(function(){{try{{var t=localStorage.getItem('audit-report-theme');
if(!t)t=matchMedia('(prefers-color-scheme: light)').matches?'light':'dark';
document.documentElement.dataset.theme=t;}}catch(e){{
document.documentElement.dataset.theme='dark';}}}})();</script>
<style>
:root{{--bg:#0b1020;--sidebar:#0e1430;--card:#141a33;--line:#232c52;
--line2:#1c2447;--text:#e8ecf6;--muted:#9aa6c7;--nav:#c4cdea;
--link:#93c5fd;--th-bg:#101736;--hover:#18204a;--input:#0b1020;
--count-bg:#26305e;--count-tx:#c7d2fe;--ok-bg:#064e3b;--ok-tx:#6ee7b7;
--clean-bg:#06281e;--clean-line:#065f46;--shadow:rgba(0,0,0,.35);
--crit-bg:#7f1d1d;--crit-tx:#fca5a5;--high-bg:#7c2d12;--high-tx:#fdba74;
--med-bg:#713f12;--med-tx:#fde68a;--low-bg:#1e3a5f;--low-tx:#93c5fd}}
html[data-theme="light"]{{--bg:#f4f6fb;--sidebar:#ffffff;--card:#ffffff;
--line:#dbe2f2;--line2:#e6ebf7;--text:#17203a;--muted:#5b6a8c;
--nav:#33415e;--link:#1d4ed8;--th-bg:#eef2fb;--hover:#f0f4ff;
--input:#ffffff;--count-bg:#e0e7ff;--count-tx:#3730a3;--ok-bg:#d1fae5;
--ok-tx:#065f46;--clean-bg:#ecfdf5;--clean-line:#6ee7b7;
--shadow:rgba(30,41,82,.14);--crit-bg:#fee2e2;--crit-tx:#991b1b;
--high-bg:#ffedd5;--high-tx:#9a3412;--med-bg:#fef3c7;--med-tx:#92400e;
--low-bg:#dbeafe;--low-tx:#1e40af}}
*{{box-sizing:border-box}}
html,body{{max-width:100%;overflow-x:hidden}}
body{{margin:0;font-family:'Segoe UI',system-ui,-apple-system,sans-serif;
background:var(--bg);color:var(--text);line-height:1.5;
transition:background .25s,color .25s}}
a{{color:var(--link);text-decoration:none;overflow-wrap:anywhere}}
a:hover{{text-decoration:underline}}
a:focus-visible,button:focus-visible,input:focus-visible{{
outline:3px solid #38bdf8;outline-offset:2px}}
.layout{{display:flex;min-height:100vh}}
.sidebar{{width:256px;flex:0 0 256px;background:var(--sidebar);
border-right:1px solid var(--line);padding:20px 14px;position:sticky;
top:0;height:100vh;overflow-y:auto;scrollbar-width:thin}}
.brand-row{{display:flex;align-items:center;justify-content:space-between;gap:10px}}
.brand{{font-size:19px;font-weight:800;padding:4px 10px 2px;
background:linear-gradient(90deg,#818cf8,#38bdf8);-webkit-background-clip:text;
background-clip:text;color:transparent;white-space:nowrap}}
.theme-btn{{flex:0 0 auto;background:var(--card);color:var(--text);
border:1px solid var(--line);border-radius:999px;padding:7px 12px;
font:inherit;font-size:13px;font-weight:700;cursor:pointer;white-space:nowrap}}
.theme-btn:hover{{border-color:#6366f1}}
.brand-sub{{color:var(--muted);font-size:12px;padding:0 10px 16px;
overflow-wrap:anywhere}}
.nav-list{{display:flex;flex-direction:column;gap:2px}}
.nav-item{{display:flex;justify-content:space-between;align-items:center;
gap:10px;width:100%;background:none;border:0;color:var(--nav);font:inherit;
font-size:14.5px;text-align:left;padding:10px 12px;border-radius:11px;
cursor:pointer;transition:background .18s,color .18s}}
.nav-item:hover{{background:var(--hover);color:var(--text)}}
.nav-item.active{{background:linear-gradient(90deg,#4f46e5,#2563eb);color:#fff;
box-shadow:0 8px 22px rgba(79,70,229,.35)}}
.count{{background:var(--count-bg);color:var(--count-tx);font-size:11.5px;
font-weight:700;padding:2px 8px;border-radius:999px;white-space:nowrap}}
.count.ok{{background:var(--ok-bg);color:var(--ok-tx)}}
.nav-item.active .count{{background:rgba(255,255,255,.22);color:#fff}}
.main{{flex:1 1 auto;min-width:0;padding:26px;max-width:1220px;
margin:0 auto;width:100%}}
.panel{{display:none;min-width:0}}
.panel.active{{display:block;animation:fade .32s ease}}
@keyframes fade{{from{{opacity:0;transform:translateY(10px)}}to{{opacity:1;transform:none}}}}
.hero{{display:flex;gap:28px;align-items:center;flex-wrap:wrap;color:#fff;
background:linear-gradient(135deg,#4f46e5,#7c3aed 55%,#0ea5e9);
border-radius:24px;padding:30px 34px;box-shadow:0 24px 60px rgba(79,70,229,.35)}}
.hero-host{{font-size:32px;font-weight:800;overflow-wrap:anywhere;line-height:1.15}}
.hero-verdict{{font-size:18px;font-weight:600;margin:4px 0}}
.hero-date{{color:#dbe4ff;font-size:13.5px}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));
gap:14px;margin:20px 0}}
.kpi{{background:var(--card);border:1px solid var(--line);border-radius:18px;
padding:20px;cursor:pointer;font:inherit;color:inherit;
transition:transform .18s,border-color .18s,box-shadow .18s}}
.kpi:hover{{transform:translateY(-3px);border-color:#6366f1;
box-shadow:0 14px 30px var(--shadow)}}
.kpi-num{{font-size:32px;font-weight:800}}
.kpi-label{{color:var(--muted);font-size:12.5px;text-transform:uppercase;
letter-spacing:.6px;margin-top:4px}}
.grid2{{display:grid;grid-template-columns:1.35fr 1fr;gap:18px}}
.card{{background:var(--card);border:1px solid var(--line);
border-radius:20px;padding:24px;min-width:0}}
.card h2{{margin:0 0 14px;font-size:18px}}
.card ul{{margin:0;padding-left:19px;line-height:1.75;color:var(--nav);
font-size:14.5px}}
.pri{{display:flex;gap:13px;align-items:center;flex-wrap:wrap;
padding:11px 0;border-bottom:1px solid var(--line2)}}
.pri:last-child{{border-bottom:0}}
.pri-main{{flex:1 1 220px;min-width:0;font-size:14.5px}}
.bar{{height:6px;background:var(--line2);border-radius:99px;
margin-top:7px;overflow:hidden}}
.bar>div{{height:100%;background:linear-gradient(90deg,#f59e0b,#ef4444);
border-radius:99px}}
.pri-pages{{color:var(--muted);font-size:13px;white-space:nowrap}}
.badge{{font-size:10.5px;font-weight:800;letter-spacing:.5px;
padding:4px 9px;border-radius:999px;text-transform:uppercase;white-space:nowrap}}
.badge.critical{{background:var(--crit-bg);color:var(--crit-tx)}}
.badge.high{{background:var(--high-bg);color:var(--high-tx)}}
.badge.medium{{background:var(--med-bg);color:var(--med-tx)}}
.badge.low{{background:var(--low-bg);color:var(--low-tx)}}
.sec-head{{display:flex;justify-content:space-between;gap:16px;
flex-wrap:wrap;margin-bottom:14px}}
.search{{background:var(--input);border:1px solid var(--line);
color:var(--text);border-radius:11px;padding:10px 14px;font:inherit;
font-size:14px;width:min(280px,100%);height:fit-content}}
.search:focus{{outline:2px solid #6366f1;border-color:transparent}}
.tbl-wrap{{overflow:auto;max-width:100%;max-height:76vh;
border:1px solid var(--line);border-radius:14px;scrollbar-width:thin;
-webkit-overflow-scrolling:touch}}
.tbl-wrap::-webkit-scrollbar{{height:10px;width:10px}}
.tbl-wrap::-webkit-scrollbar-thumb{{background:var(--line);border-radius:99px}}
table{{border-collapse:separate;border-spacing:0;width:max-content;
min-width:100%;font-size:13.5px}}
th{{text-align:left;color:var(--muted);font-size:11px;text-transform:uppercase;
letter-spacing:.8px;padding:11px 12px;background:var(--th-bg);
position:sticky;top:0;z-index:2;white-space:nowrap;
border-bottom:1px solid var(--line)}}
td{{padding:10px 12px;border-top:1px solid var(--line2);vertical-align:top;
overflow-wrap:break-word;word-break:normal;line-height:1.45}}
td:first-child,th:first-child{{border-top:0}}
.col-url{{min-width:230px;max-width:340px}}
.col-wide{{min-width:260px;max-width:460px}}
.col-mid{{min-width:140px;max-width:300px}}
.col-num{{min-width:84px;max-width:150px;white-space:nowrap}}
tbody tr{{transition:background .15s}}tbody tr:hover{{background:var(--hover)}}
.muted{{color:var(--muted);font-size:13.5px}}
.clean{{display:flex;gap:14px;align-items:center;background:var(--clean-bg);
border:1px solid var(--clean-line);border-radius:14px;padding:18px}}
.clean-icon{{width:38px;height:38px;flex:0 0 38px;border-radius:50%;
background:#059669;color:#fff;display:flex;align-items:center;
justify-content:center;font-size:19px;font-weight:800}}
@media(max-width:900px){{
.layout{{flex-direction:column}}
.sidebar{{width:100%;flex:none;height:auto;position:sticky;top:0;z-index:20;
padding:12px 14px;border-right:0;border-bottom:1px solid var(--line);
overflow:visible}}
.brand-sub{{padding:0 10px 10px}}
.nav-list{{flex-direction:row;overflow-x:auto;gap:6px;padding-bottom:6px;
scrollbar-width:thin;-webkit-overflow-scrolling:touch}}
.nav-item{{width:auto;flex:0 0 auto;padding:8px 12px;font-size:13.5px}}
.grid2{{grid-template-columns:1fr}}
.main{{padding:16px}}
.card{{padding:18px}}
.hero{{padding:24px}}
.hero-host{{font-size:26px}}
}}
@media(max-width:560px){{
.main{{padding:12px}}
.card{{padding:15px;border-radius:16px}}
.hero{{padding:20px;gap:16px;border-radius:18px}}
.hero-host{{font-size:22px}}
.kpis{{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}}
.kpi{{padding:15px}}.kpi-num{{font-size:26px}}
.search{{width:100%}}
.sec-head{{flex-direction:column}}
.col-url{{min-width:200px}}.col-wide{{min-width:220px}}
table{{font-size:13px}}
}}
@media print{{
:root{{--bg:#fff;--sidebar:#fff;--card:#fff;--line:#ddd;--line2:#eee;
--text:#111;--muted:#444;--nav:#222;--link:#1d4ed8;--th-bg:#f3f4f6;
--hover:#fff;--input:#fff}}
.sidebar,.search,.theme-btn{{display:none!important}}
.layout{{display:block}}.main{{max-width:none;padding:0}}
.panel{{display:block!important;page-break-inside:avoid;margin-bottom:22px}}
.tbl-wrap{{overflow:visible;max-height:none}}
table{{width:100%}}
.hero{{box-shadow:none}}
}}
</style></head><body>
<div class="layout">
  <aside class="sidebar">
    <div class="brand-row"><div class="brand">Website Audit</div>
    <button class="theme-btn" id="themeBtn" onclick="toggleTheme()"
      aria-label="Day / night mode"></button></div>
    <div class="brand-sub">{html.escape(host)} · {datetime.now():%d %b %Y}</div>
    <nav class="nav-list">{''.join(nav)}</nav>
  </aside>
  <main class="main">{''.join(panels)}</main>
</div>
<script>
function themeLabel(){{
  document.getElementById('themeBtn').textContent=
    document.documentElement.dataset.theme==='light'?'🌙 Night':'☀️ Day';
}}
function toggleTheme(){{
  var t=document.documentElement.dataset.theme==='light'?'dark':'light';
  document.documentElement.dataset.theme=t;
  try{{localStorage.setItem('audit-report-theme',t);}}catch(e){{}}
  themeLabel();
}}
themeLabel();
function go(id){{
  document.querySelectorAll('.panel').forEach(p=>p.classList.remove('active'));
  document.querySelectorAll('.nav-item').forEach(n=>n.classList.remove('active'));
  document.getElementById('panel-'+id).classList.add('active');
  var btn=document.querySelector('[data-target="'+id+'"]');
  if(btn)btn.classList.add('active');
  history.replaceState(null,'','#'+id);
  window.scrollTo({{top:0,behavior:'smooth'}});
}}
function filterRows(input,panelId){{
  var q=input.value.toLowerCase();
  document.querySelectorAll('#'+panelId+' tbody tr').forEach(function(tr){{
    tr.style.display=tr.textContent.toLowerCase().includes(q)?'':'none';
  }});
}}
if(location.hash){{var id=location.hash.slice(1);
  if(document.getElementById('panel-'+id))go(id);}}
</script></body></html>"""


SEVERITY = [
    ("HTTP", 10), ("FETCH FAILED", 10), ("NOINDEX", 10), ("SOFT 404", 9),
    ("canonical MISMATCH", 8), ("title missing", 8), ("H1 missing", 7),
    ("meta description missing", 6), ("thin content", 6),
    ("body te 0 internal link", 6), ("mixed content", 6),
    ("redirect chain", 5), ("schema (JSON-LD) nai", 4), ("title long", 3),
    ("meta long", 3), ("image alt", 3), ("slow", 3), ("NIYOM", 2),
]


def issue_weight(name):
    for key, w in SEVERITY:
        if name.startswith(key):
            return w
    return 2


def write_csv(path, rows, fields=None):
    if not rows and not fields:
        return
    fields = fields or list(rows[0].keys())
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def health_score(pages, broken_internal, sim_pairs, orphans,
                 ignore_rules=None):
    """Ignore list-e thaka issue score komabe na: proti deduction
    gonar age oi page+issue ignore kora kina check hoy."""
    rules = ignore_rules or []
    n = max(len(pages), 1)
    score, notes = 100.0, []

    def deduct(points, label):
        nonlocal score
        if points > 0.05:
            score -= points
            notes.append(f"-{points:.1f} {label}")

    def counted(pred, probes):
        return sum(1 for p in pages if p["status"] == 200 and pred(p)
                   and not any(match_ignore(rules, "all-pages", p["url"], pr)
                               for pr in probes))

    blocked = sum(1 for p in pages if p["status"] in BLOCKED_STATUSES)
    errors = sum(1 for p in pages if p["status"] != 200
                 and p["status"] not in BLOCKED_STATUSES
                 and not match_ignore(rules, "all-pages", p["url"],
                                      f"HTTP {p['status']}"))
    deduct(30 * errors / n, f"{errors} page error")
    if blocked:
        # Bot-protection health-e kata hoy na: page vanga na, crawler
        # atkeche. Note thake jate score-er sima bojha jay.
        notes.append(f"-0.0 {blocked} page bot-protection-e atkeche "
                     "(202/403/429/503) - health-e kata hoy ni, "
                     "kintu oi page-er data paowa jay ni")
    deduct(min(15, 2 * len(broken_internal)), f"{len(broken_internal)} broken internal link")
    deduct(10 * len(orphans) / n, f"{len(orphans)} orphan page")
    for label, pred, weight, probes in [
            ("noindex", lambda p: p["noindex"], 15, ["NOINDEX"]),
            ("canonical somossa", lambda p: p["canonical_ok"] != "yes", 10,
             ["canonical missing", "canonical MISMATCH"]),
            ("title/meta missing",
             lambda p: not p["title"] or not p["_meta_desc"], 8,
             ["title missing", "meta description missing"]),
            # Listing page-e thin/alt/schema dosh na (2026-12-25):
            # health thekeo kata hobe na.
            ("thin content",
             lambda p: 0 < p["word_count"] < 300
             and not is_listing_page(p["url"]), 8,
             ["thin content"]),
            ("alt missing",
             lambda p: p["images_no_alt"] > 0
             and not is_listing_page(p["url"]), 5,
             ["image alt missing/empty"]),
            ("schema nai",
             lambda p: not p["schema_types"]
             and not is_listing_page(p["url"]), 5,
             ["schema (JSON-LD) nai"]),
            # Slow: dubar mepe confirm holei (response_sec_2-o beshi)
            ("slow page",
             lambda p: p.get("slow_confirmed") == "yes", 5, ["slow"]),
            ("heading hierarchy skip",
             lambda p: "heading hierarchy" in p["issues"], 3,
             ["heading hierarchy skip"]),
            ("title/meta lomba",
             lambda p: "title long" in p["issues"]
             or "meta long" in p["issues"], 2,
             ["title long", "meta long"]),
            ("niyam violation", lambda p: p["rule_violations"] > 0, 2,
             ["NIYOM"])]:
        # title/meta missing: ektai ignore hole onnota thakle count hobe
        if label == "title/meta missing" and rules:
            cnt = sum(1 for p in pages if p["status"] == 200 and (
                (not p["title"] and not match_ignore(
                    rules, "all-pages", p["url"], "title missing")) or
                (not p["_meta_desc"] and not match_ignore(
                    rules, "all-pages", p["url"],
                    "meta description missing"))))
        elif label == "title/meta lomba" and rules:
            cnt = sum(1 for p in pages if p["status"] == 200 and (
                ("title long" in p["issues"] and not match_ignore(
                    rules, "all-pages", p["url"], "title long")) or
                ("meta long" in p["issues"] and not match_ignore(
                    rules, "all-pages", p["url"], "meta long"))))
        else:
            cnt = counted(pred, probes)
        deduct(weight * cnt / n, f"{cnt} page e {label}")
    # sim_pairs ekhon listing-page-bad (sudhu asol post jora), tai
    # ei deduction o filtered result onujayi hobe.
    deduct(min(10, len([s for s, _, _ in sim_pairs if s >= 0.7])),
           "beshi-similar content jora")
    titles = Counter(p["title"].lower() for p in pages
                     if p["title"] and not is_listing_page(p["url"]))
    dup_groups = sum(1 for v in titles.values() if v > 1)
    if rules and match_ignore(rules, "all-pages", "", "duplicate title"):
        dup_groups = 0
    deduct(min(8, 2 * dup_groups), "duplicate title group")
    listing_n = sum(1 for p in pages if p["status"] == 200
                    and is_listing_page(p["url"]))
    if listing_n:
        notes.append(f"-0.0 {listing_n} listing page (tag/category/"
                     "author/homepage) thin/alt/schema check theke "
                     "bad - ogulo dosh na")
    return max(0, round(score)), notes


# ------------------------------------------------- Top 3 (2026-12-22)
# 1) History compare  2) Ignore/false-positive list  3) Fix queue
SECTION_ALIASES = {"page": "all-pages", "pages": "all-pages",
                   "broken": "broken-internal", "orphan": "orphans",
                   "image": "image-issues", "images": "image-issues",
                   "bridge": "weak-bridge", "sitemap": "sitemap-mismatch",
                   "similar": "similarity", "site": "site-notes"}


def parse_ignore_file(path):
    """Ignore file: proti line-e ekta rule.
      # comment line (bad)
      heading hierarchy*                  -> issue text ba URL match
      all-pages: heading hierarchy*       -> sudhu oi section-e
      */tag/*                             -> URL pattern (* = wildcard)
      pattern | karon                     -> | er porer ongsho reason
    * na thakle substring match, * thakle wildcard match (case-insensitive).
    Section id: all-pages, broken-internal, broken-external, orphans,
    similarity, cannibalization, image-issues, weak-bridge,
    sitemap-mismatch, site-notes."""
    rules = []
    try:
        text = Path(path).read_text(encoding="utf-8-sig")
    except OSError:
        return rules
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        reason = ""
        if "|" in line:
            line, reason = [x.strip() for x in line.split("|", 1)]
        section, pattern = "", line
        head, sep, rest = line.partition(":")
        # "https://..." URL pattern-e section dhora hobe na
        if sep and rest and not rest.startswith("//") \
                and " " not in head.strip() and "/" not in head:
            section = SECTION_ALIASES.get(head.strip().lower(),
                                          head.strip().lower())
            pattern = rest.strip()
        if pattern:
            rules.append({"section": section, "pattern": pattern,
                          "reason": reason, "raw": raw.strip()})
    return rules


def _pattern_match(pattern, text):
    pattern, text = pattern.lower(), str(text).lower()
    if "*" in pattern or "?" in pattern:
        return fnmatch.fnmatch(text, pattern) or \
            fnmatch.fnmatch(text, "*" + pattern + "*")
    return pattern in text


def match_ignore(rules, section, url, issue):
    """Match hole rule dict, na hole None."""
    for rule in rules or []:
        if rule["section"] and not _pattern_match(rule["section"], section):
            continue
        if _pattern_match(rule["pattern"], issue) or \
                (url and _pattern_match(rule["pattern"], url)):
            return rule
    return None


def _ignored_row(ignored, section, url, issue, rule):
    ignored.append({"section": section, "url": url, "issue": issue,
                    "matched_rule": rule["raw"],
                    "reason": rule["reason"] or "-"})


def filter_ignored(rules, pages, broken_internal, broken_external, orphans,
                   sim_pairs, cannib, weak_bridge, mismatch, image_rows,
                   sec_notes, robots_issues, site):
    """Ignore match kora issue sob collection theke soriye ignored
    list-e rakhe. Page issue sorale p['issues'] notun kore sajay, tai
    priority count + health score dutotei ignore kaj kore."""
    ignored = []
    if not rules:
        return (ignored, broken_internal, broken_external, orphans,
                sim_pairs, cannib, weak_bridge, mismatch, image_rows,
                sec_notes, robots_issues)
    for p in pages:
        kept = []
        for issue in filter(None, p["issues"].split("; ")):
            rule = match_ignore(rules, "all-pages", p["url"], issue)
            if rule:
                _ignored_row(ignored, "all-pages", p["url"], issue, rule)
            else:
                kept.append(issue)
        p["issues"] = "; ".join(kept)

    def keep(rows, section, url_fn, issue_fn):
        out = []
        for r in rows:
            rule = match_ignore(rules, section, url_fn(r), issue_fn(r))
            if rule:
                _ignored_row(ignored, section, url_fn(r), issue_fn(r), rule)
            else:
                out.append(r)
        return out

    broken_internal = keep(
        broken_internal, "broken-internal", lambda r: r["broken_url"],
        lambda r: f"broken internal link (HTTP {r['status']})")
    broken_external = keep(
        broken_external, "broken-external", lambda r: r["broken_url"],
        lambda r: f"broken external link (HTTP {r['status']})")
    orphans = keep(orphans, "orphans", lambda p: p["url"],
                   lambda p: "orphan page (internal link pay na)")
    sim_pairs = keep(sim_pairs, "similarity",
                     lambda t: f"{t[1]} <-> {t[2]}",
                     lambda t: "similar content pair")
    cannib = keep(cannib, "cannibalization",
                  lambda t: f"{t[1]} <-> {t[2]}",
                  lambda t: "cannibalization risk pair")
    weak_bridge = keep(weak_bridge, "weak-bridge", lambda r: r["url"],
                       lambda r: r["problem"])
    mismatch = keep(mismatch, "sitemap-mismatch", lambda r: r["url"],
                    lambda r: r["problem"])
    kept_images = []
    for r in image_rows:
        problems = []
        for prob in r["problems"].split("; "):
            rule = match_ignore(rules, "image-issues", r["page"], prob) or \
                match_ignore(rules, "image-issues", r["image"], prob)
            if rule:
                _ignored_row(ignored, "image-issues", r["page"],
                             f"{prob} [{r['image']}]", rule)
            else:
                problems.append(prob)
        if problems:
            kept_images.append({**r, "problems": "; ".join(problems)})
    image_rows = kept_images
    sec_notes = keep(sec_notes, "site-notes", lambda r: site, lambda r: r)
    robots_issues = keep(robots_issues, "site-notes", lambda r: site,
                         lambda r: r)
    return (ignored, broken_internal, broken_external, orphans, sim_pairs,
            cannib, weak_bridge, mismatch, image_rows, sec_notes,
            robots_issues)


def _issue_key(section, url, issue):
    norm = re.sub(r"\(.*?\)", "", str(issue)).lower()
    norm = re.sub(r"\d+", "#", norm).strip()
    raw = f"{section}|{norm_url(url) if '://' in str(url) else url}|{norm}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def build_issue_records(pages, broken_internal, broken_external, orphans,
                        sim_pairs, cannib, weak_bridge, mismatch,
                        image_rows, sec_notes, robots_issues, site):
    """History snapshot-er jonno stable key-soho sob issue ek list-e."""
    records = []

    def add(section, url, issue):
        records.append({"key": _issue_key(section, url, issue),
                        "section": section, "url": url, "issue": issue})

    for p in pages:
        for issue in filter(None, p["issues"].split("; ")):
            add("all-pages", p["url"], issue)
    for r in broken_internal:
        add("broken-internal", r["broken_url"],
            f"broken internal link (HTTP {r['status']})")
    for r in broken_external:
        add("broken-external", r["broken_url"],
            f"broken external link (HTTP {r['status']})")
    for p in orphans:
        add("orphans", p["url"], "orphan page (internal link pay na)")
    for s, a, b in sim_pairs:
        add("similarity", f"{a} <-> {b}", "similar content pair")
    for s, a, b in cannib:
        add("cannibalization", f"{a} <-> {b}", "cannibalization risk pair")
    for r in weak_bridge:
        add("weak-bridge", r["url"], r["problem"])
    for r in mismatch:
        add("sitemap-mismatch", r["url"], r["problem"])
    for r in image_rows:
        for prob in r["problems"].split("; "):
            add("image-issues", r["page"], f"{prob} [{r['image']}]")
    for note in list(sec_notes) + list(robots_issues):
        add("site-notes", site, note)
    # eki key dubar thakle ekbar
    seen, unique = set(), []
    for r in records:
        if r["key"] not in seen:
            seen.add(r["key"])
            unique.append(r)
    return unique


def load_previous_snapshot(args, host):
    """Ager snapshot khuje: --history file/folder > reports/history/
    <host>_latest.json > cwd history_snapshot.json (Colab re-upload)."""
    candidates = []
    hist = getattr(args, "history", None)
    if hist:
        hp = Path(hist)
        if hp.is_dir():
            candidates += sorted(hp.glob(f"*{host.replace('.', '-')}*.json"))
            candidates += sorted(hp.glob("*.json"))
        else:
            candidates.append(hp)
    base = Path(__file__).parent
    candidates.append(base / "reports" / "history" /
                      f"{host.replace('.', '-')}_latest.json")
    candidates.append(Path.cwd() / "history_snapshot.json")
    candidates.append(Path.cwd() / "history" /
                      f"{host.replace('.', '-')}_latest.json")
    for cand in candidates:
        try:
            if cand.is_file():
                data = json.loads(cand.read_text(encoding="utf-8"))
                if isinstance(data, dict) and "issues" in data:
                    return data, str(cand)
        except (OSError, ValueError):
            continue
    return None, ""


def compare_history(previous, records, score, pages_checked, limit):
    """Returns (rows, info). Rows: summary + new + fixed issue."""
    if not previous:
        return [], {"first_run": True, "new": 0, "fixed": 0,
                    "unchanged": 0, "health_delta": None,
                    "previous_date": "", "scope_warning": ""}
    prev_by_key = {r["key"]: r for r in previous.get("issues", [])}
    cur_by_key = {r["key"]: r for r in records}
    new = [cur_by_key[k] for k in cur_by_key if k not in prev_by_key]
    fixed = [prev_by_key[k] for k in prev_by_key if k not in cur_by_key]
    unchanged = len(set(cur_by_key) & set(prev_by_key))
    prev_score = previous.get("health_score")
    delta = score - prev_score if isinstance(prev_score, (int, float)) \
        else None
    warning = ""
    if previous.get("pages_checked") not in (None, pages_checked) or \
            (previous.get("limit") or 0) != (limit or 0):
        warning = (f"Scope alada: ager audit {previous.get('pages_checked')}"
                   f" page (limit {previous.get('limit') or 0}), ebar "
                   f"{pages_checked} page (limit {limit or 0}) - "
                   "new/fixed hisab sei onujayi bujhte hobe")
    summary = (f"Health {prev_score} -> {score} "
               f"({delta:+d}) | New issue: {len(new)} | Fixed: "
               f"{len(fixed)} | Unchanged: {unchanged} | "
               f"Ager audit: {previous.get('date', '?')}")
    if warning:
        summary += f" | WARNING: {warning}"
    rows = [{"status": "summary", "section": "all", "url": "",
             "issue": summary}]
    rows += [{"status": "new", "section": r["section"], "url": r["url"],
              "issue": r["issue"]}
             for r in sorted(new, key=lambda x: (x["section"], x["url"]))]
    rows += [{"status": "fixed", "section": r["section"], "url": r["url"],
              "issue": r["issue"]}
             for r in sorted(fixed, key=lambda x: (x["section"], x["url"]))]
    return rows, {"first_run": False, "new": len(new), "fixed": len(fixed),
                  "unchanged": unchanged, "health_delta": delta,
                  "previous_date": previous.get("date", ""),
                  "scope_warning": warning}


# Fix queue: impact 0-100, beshi = age fix
IMPACT_OVERRIDES = [
    ("BOT-PROTECTION", 30),
    ("HTTP 404", 100), ("HTTP 5", 100), ("FETCH FAILED", 100),
    ("NOINDEX", 90), ("SOFT 404", 90), ("canonical", 80),
    ("title missing", 80), ("meta description missing", 75),
    ("H1 missing", 70), ("body te 0 internal link", 60),
    ("mixed content", 60), ("thin content", 55), ("viewport", 50),
    ("redirect chain", 45), ("slow", 40), ("schema", 35),
    ("image alt", 35), ("title long", 25), ("meta long", 25),
    ("width/height", 25), ("NIYOM", 20), ("duplicate H2", 20),
    ("generic anchor", 20), ("khali anchor", 20), ("og:title", 15),
    ("lang attribute", 15), ("heading hierarchy", 10),
]
MEDIUM_EFFORT = ("thin content", "NIYOM", "slow", "schema",
                 "heading hierarchy", "mixed content")


def _page_action(issue, url):
    low = issue.lower()
    if "bot-protection" in low:
        return ("Page browser-e khule kina dekho; thik thakle hosting/"
                "protection crawler atkacche - gentle mode-e abar audit "
                "koro, protection rule-e crawler allow koro")
    if low.startswith("http") or "fetch failed" in low:
        return "Page ta live koro ba sitemap/internal link theke soraw"
    if "noindex" in low:
        return "NOINDEX soraw (index howa uchit hole) ba sitemap theke bad daw"
    if "canonical" in low:
        return "Canonical nijer URL-e set koro"
    if "title missing" in low:
        return "SEO title likho (keyword-soho, 60 character-er moddhe)"
    if "title long" in low or "title short" in low:
        return "Title 25-60 character-e ano"
    if "meta description missing" in low:
        return "Meta description likho (70-160 character)"
    if "meta long" in low or "meta short" in low:
        return "Meta description 70-160 character-e ano"
    if "h1 missing" in low:
        return "Ekta H1 heading daw (post title-er moto)"
    if low.startswith("h1 x"):
        return "Ekta H1 rekhe bakigulo H2 koro"
    if "heading hierarchy" in low:
        return "Heading order thik koro (H2->H3, skip na) - theme hole ignore list-e daw"
    if "thin content" in low:
        return "Content baraw (kompokkhe 300+ word, asol tothyo diye)"
    if "image alt" in low:
        return "Chobir alt text likho (chobite ja ache, color-soho)"
    if "width/height" in low:
        return "Chobite width/height daw (CLS kombe)"
    if "0 internal link" in low:
        return "Body theke 3ta internal link daw (pillar + sibling + bridge)"
    if "slow" in low:
        return "Page slow: boro chobi compress + cache check koro"
    if "schema" in low:
        return "JSON-LD schema add/thik koro (Article + author)"
    if "og:title" in low:
        return "og:title meta add koro (social share-er jonno)"
    if "viewport" in low:
        return "Viewport meta add koro (mobile-er jonno)"
    if "mixed content" in low:
        return "http:// resource gulo https:// koro"
    if "redirect chain" in low:
        return "Redirect chain komiye direct final URL-e link koro"
    if "generic anchor" in low or "khali anchor" in low:
        return "Anchor text descriptive koro ('click here' bad)"
    if "duplicate h2" in low:
        return "Duplicate H2 alada kore likho"
    if "niyom" in low:
        return f"Nijer niyom thik koro: {issue}"
    if "soft 404" in low:
        return "Soft 404: page-e asol content daw ba sothik 404 koro"
    return f"Fix koro: {issue}"


def _issue_group_key(issue):
    """Issue text -> group key: number/parenthetical bad, jate eki
    somossa sob page-e ek group-e pore (title long (64) = title long)."""
    norm = re.sub(r"\(.*?\)", "", str(issue)).lower()
    norm = re.sub(r"\d+", "#", norm)
    return " ".join(norm.split()).strip(" :;")


def build_fix_queue(pages, broken_internal, broken_external, orphans,
                    sim_pairs, cannib, weak_bridge, mismatch, image_rows,
                    suggestions, hub_rows):
    """Impact onujayi sajano GROUPED fix list (2026-12-25 fix).

    Age eki somossa proti page-e alada row hoto (colorofshoes-e
    6,186 row) - bhoi dekhano sonkhya, kajer list na. Ekhon eki
    issue type ek row: "ei somossa N page-e", example page +
    puro page list (all_pages, CSV/Excel-e full). Queue count =
    grouped action. Broken link / cannibalization / similar jora
    prottekta alada target bole alada row-i thake.
    Prothom 10 = ajker fix. History snapshot-er issue key ager
    motoi per-page records theke hoy, tai tulona bhangbe na.
    """
    queue = []

    def add(impact, group, page, action, target="", anchor="",
            effort="quick", weight=0, key=None):
        queue.append({"impact": impact, "group": group, "page": page,
                      "action": action, "target_page": target,
                      "suggested_anchor": anchor, "effort": effort,
                      "_weight": weight,
                      "_key": key or (group, _issue_group_key(action))})

    for r in broken_internal:
        add(100, "Broken internal link", r["example_page"],
            f"Vanga link fix/soraw: {r['broken_url']} "
            f"(HTTP {r['status']}, {r['linked_from_count']} page theke "
            "link kora)", target=r["broken_url"],
            weight=r["linked_from_count"],
            key=("Broken internal link", r["broken_url"]))
    for r in mismatch:
        if "bot-protection" in r["problem"]:
            add(30, "Sitemap mismatch", r["url"],
                "Sitemap-e ache kintu bot-protection-e atkeche - page "
                "thik thakte pare, gentle mode-e recheck koro",
                key=("Sitemap mismatch", "bot-protection"))
            continue
        impact = 95 if "HTTP" in r["problem"] else 85
        add(impact, "Sitemap mismatch", r["url"],
            f"{r['problem']} - page live koro ba sitemap theke soraw",
            key=("Sitemap mismatch", _issue_group_key(r["problem"])))
    for s, a, b in cannib:
        add(85, "Cannibalization", a,
            f"Title/H1 pray-ek ({s}) + content-o mile: duto page-er "
            f"intent alada koro ba merge koro. Onno page: {b}",
            target=b, effort="medium",
            key=("Cannibalization", a, b))
    for r in broken_external:
        add(80, "Broken external link", r["example_page"],
            f"Bairer vanga link bodlaw/soraw: {r['broken_url']} "
            f"(HTTP {r['status']})", target=r["broken_url"],
            weight=r["linked_from_count"],
            key=("Broken external link", r["broken_url"]))
    for p in orphans:
        add(70, "Orphan page", p["url"],
            "Related post/pillar theke internal link daw "
            "(keu link kore na)", effort="medium",
            key=("Orphan page", "orphan"))
    for s, a, b in sim_pairs:
        add(65, "Similar content", a,
            f"Content {int(s * 100)}% eki rokom: alada angle-e rewrite "
            f"ba merge koro. Onno page: {b}", target=b, effort="medium",
            key=("Similar content", a, b))
    mismatch_urls = {m["url"] for m in mismatch}
    for p in pages:
        for issue in filter(None, p["issues"].split("; ")):
            if (issue.startswith("HTTP") or
                    issue.startswith("BOT-PROTECTION")) and \
                    p["url"] in mismatch_urls:
                continue  # sitemap mismatch hisebe upore ache
            impact = next((v for k, v in IMPACT_OVERRIDES
                           if issue.startswith(k) or k in issue),
                          issue_weight(issue) * 8)
            effort = "medium" if any(k in issue for k in MEDIUM_EFFORT) \
                else "quick"
            # Eki kajer alada naam ek group-e: page-issue alt ar
            # image-issue alt ek-i kaj; title long/short-o ek kaj.
            low = issue.lower()
            if "image alt" in low:
                add(impact, "Image", p["url"],
                    _page_action(issue, p["url"]), effort=effort,
                    key=("Image", "alt nai"))
            elif low.startswith(("title long", "title short")):
                add(impact, "Page issue", p["url"],
                    _page_action(issue, p["url"]), effort=effort,
                    key=("Page issue", "title length"))
            elif low.startswith(("meta long", "meta short")):
                add(impact, "Page issue", p["url"],
                    _page_action(issue, p["url"]), effort=effort,
                    key=("Page issue", "meta length"))
            else:
                add(impact, "Page issue", p["url"],
                    _page_action(issue, p["url"]), effort=effort,
                    key=("Page issue", _issue_group_key(issue)))
    sugg_by_from = {}
    for s in suggestions:
        sugg_by_from.setdefault(s["from_page"], s)
    top_hub = max(hub_rows, key=lambda h: h["links_to_pages"],
                  default=None)
    for r in weak_bridge:
        sugg = sugg_by_from.get(r["url"])
        if sugg:
            target, anchor = sugg["to_page"], sugg["suggested_anchor"]
        elif top_hub and norm_url(top_hub["hub_url"]) != norm_url(r["url"]):
            target = top_hub["hub_url"]
            anchor = (top_hub["title"] or "pillar guide")[:80]
        else:
            target, anchor = "", ""
        action = (f"Internal link daw ({r['problem']}): "
                  f"related sibling/pillar post-e link koro"
                  + (f", jemon {target}" if target else "")
                  + (f", anchor: '{anchor}'" if anchor else ""))
        add(35, "Weak bridge link", r["url"], action, target=target,
            anchor=anchor,
            key=("Weak bridge link", _issue_group_key(r["problem"])))
    for r in image_rows:
        for prob in r["problems"].split("; "):
            if "vanga chobi" in prob:
                add(70, "Image", r["page"],
                    f"Vanga chobi bodlaw: {r['image']}",
                    target=r["image"], key=("Image", "vanga chobi"))
            elif "alt nai" in prob:
                add(35, "Image", r["page"],
                    "Chobir alt text likho (chobite ja ache, color-soho)",
                    target=r["image"], key=("Image", "alt nai"))
            elif "boro chobi" in prob or "200KB" in prob:
                add(30, "Image", r["page"],
                    "Chobi compress koro (200KB-er niche ano)",
                    target=r["image"], effort="medium",
                    key=("Image", "boro chobi"))
            elif "WebP na" in prob:
                add(20, "Image", r["page"],
                    "WebP version daw (size kombe, speed barbe)",
                    target=r["image"], effort="medium",
                    key=("Image", "webp na"))
    # ---- grouping: eki key = ek row, page list miliye
    grouped = {}
    for r in queue:
        g = grouped.get(r["_key"])
        if g is None:
            g = grouped[r["_key"]] = {
                "impact": r["impact"], "group": r["group"],
                "action": r["action"], "effort": r["effort"],
                "target_page": r["target_page"],
                "suggested_anchor": r["suggested_anchor"],
                "_weight": r["_weight"], "_pages": []}
        g["impact"] = max(g["impact"], r["impact"])
        g["_weight"] += r["_weight"]
        if r["page"] not in g["_pages"]:
            g["_pages"].append(r["page"])
        if not g["target_page"] and r["target_page"]:
            g["target_page"] = r["target_page"]
            g["suggested_anchor"] = r["suggested_anchor"]
    rows = list(grouped.values())
    for g in rows:
        g["_pages"].sort()
        g["pages_affected"] = len(g["_pages"])
        # Beshi page-e hole weight-e egiye thakuk, kintu impact-i age
        g["_sort_weight"] = g["_weight"] + g["pages_affected"]
    rows.sort(key=lambda r: (-r["impact"], -r["_sort_weight"],
                             r["_pages"][0] if r["_pages"] else ""))
    out = []
    for i, g in enumerate(rows, 1):
        n = g["pages_affected"]
        action = (f"Ei somossa {n} page-e: {g['action']}"
                  if n > 1 else g["action"])
        out.append({"rank": i, "today_top10": "yes" if i <= 10 else "",
                    "impact": g["impact"], "group": g["group"],
                    "pages_affected": n,
                    "page": g["_pages"][0] if g["_pages"] else "",
                    "example_pages": " | ".join(g["_pages"][:5]),
                    "action": action,
                    "target_page": g["target_page"],
                    "suggested_anchor": g["suggested_anchor"],
                    "effort": g["effort"],
                    "all_pages": " | ".join(g["_pages"])})
    return out


# ------------------------------------------------- chunk crawl (Phase 2)
def _crawl_pages(urls, host, workers, delay, label=""):
    """Parallel page crawl, result sitemap order-ei (index diye bosano).
    Gentle auto-detect: prothom wave-e >20% page 202/403/429/503 hole
    baki crawl gentle mode-e (3 worker, 0.7s delay, lomba retry).
    Fast site-e prothom wave-i shesh ba block kom, tai ager motoi."""
    pages = [None] * len(urls)
    if GENTLE["on"]:
        workers = min(workers, 3)
        delay = max(delay, 0.7)
    done_total = 0
    idx = 0
    while idx < len(urls):
        wave_size = len(urls) - idx if done_total else \
            min(len(urls), max(workers * 3, 20))
        wave = urls[idx:idx + wave_size]
        if workers == 1:
            for j, url in enumerate(wave):
                pages[idx + j] = audit_page(url, host)
                done_total += 1
                print(f"{label}[{done_total}/{len(urls)}] "
                      f"{'OK ' if not pages[idx + j]['issues'] else '!! '}"
                      f"{pages[idx + j]['status']} {url}  "
                      f"{pages[idx + j]['issues'][:110]}", flush=True)
                time.sleep(delay)
        else:
            def _one(u):
                if GENTLE["on"]:
                    time.sleep(delay)
                return audit_page(u, host)
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futures = {ex.submit(_one, url): idx + j
                           for j, url in enumerate(wave)}
                for fut in as_completed(futures):
                    i = futures[fut]
                    pages[i] = fut.result()
                    done_total += 1
                    print(f"{label}[{done_total}/{len(urls)}] "
                          f"{'OK ' if not pages[i]['issues'] else '!! '}"
                          f"{pages[i]['status']} {urls[i]}  "
                          f"{pages[i]['issues'][:110]}", flush=True)
        idx += wave_size
        if idx < len(urls) and not GENTLE["on"]:
            seen = [pg for pg in pages if pg is not None]
            blocked = sum(1 for pg in seen
                          if pg["status"] in BLOCKED_STATUSES)
            if len(seen) >= 10 and blocked / len(seen) > 0.20:
                set_gentle(True)
                workers = min(workers, 3)
                delay = max(delay, 0.7)
                print(f"Site protection dicche ({blocked}/{len(seen)} "
                      "page 202/403/429/503) - gentle mode-e dhire "
                      "cholche (3 worker, delay soho)", flush=True)
    return pages


def _recheck_blocked(pages, host):
    """Bot-protection-e atka page ekbar dhire recheck (2 worker, delay).
    Recover hole (200) record bodle jay. Returns (recovered, still)."""
    blocked_idx = [i for i, pg in enumerate(pages)
                   if pg["status"] in BLOCKED_STATUSES]
    if not blocked_idx:
        return 0, 0
    was_gentle = GENTLE["on"]
    set_gentle(True)
    print(f"Bot-protection recheck: {len(blocked_idx)} page dhire "
          "abar check korchi (2 worker)...", flush=True)
    recovered = 0
    try:
        def _one(i):
            time.sleep(0.7)
            return i, audit_page(pages[i]["url"], host)
        with ThreadPoolExecutor(max_workers=2) as ex:
            for i, fresh in ex.map(_one, blocked_idx):
                if fresh["status"] == 200:
                    pages[i] = fresh
                    recovered += 1
    finally:
        set_gentle(was_gentle)
    still = len(blocked_idx) - recovered
    print(f"Recheck shesh: {recovered} page recover holo, {still} page "
          "ekhono protection-e atka (broken na, alada hisab)",
          flush=True)
    return recovered, still


def _save_chunk(path, pages):
    """Chunk state gzip JSON-e. Raw HTML na, audit_page-er extracted
    record-i thake (_text soho, similarity/keyword parity-r jonno;
    gzip-e size chhoto thake). Atomic: temp file -> rename, tai
    majhpothe kill hole ordhek chunk save hoy na."""
    import gzip
    data = json.dumps({"pages": pages}, ensure_ascii=False).encode("utf-8")
    tmp = path.with_suffix(".tmp")
    with gzip.open(tmp, "wb") as f:
        f.write(data)
    tmp.replace(path)


def _load_chunk(path):
    import gzip
    with gzip.open(path, "rt", encoding="utf-8") as f:
        pages = json.load(f)["pages"]
    for p in pages:  # JSON-e tuple list hoye jay, ferot tuple
        p["_anchors"] = [tuple(a) for a in p.get("_anchors", [])]
    return pages


def _chunked_crawl(args, site, host, urls, sitemap_urls, robots_issues,
                   ai_bots, workers, lastmod=None):
    """Chunk-e chunk-e crawl + save, resume support. Sob chunk shesh
    hole sob page ekshathe ferot dey - global analysis combine step-e
    ekbar-i hoy, tai orphan/similarity/hub hisab puro site-er."""
    chunk_size = max(1, args.chunk_size)
    chunks = [urls[i:i + chunk_size]
              for i in range(0, len(urls), chunk_size)]
    if getattr(args, "resume", None):
        chunk_dir = Path(args.resume)
        manifest = json.loads((chunk_dir / "manifest.json").read_text(
            encoding="utf-8"))
        if manifest["urls"] != urls:
            print("WARNING: resume manifest-er URL list ekhonkar sitemap "
                  "theke alada - manifest-er list-i use korchi "
                  "(chunk miliye rakhar jonno)")
            urls = manifest["urls"]
            chunks = [urls[i:i + chunk_size]
                      for i in range(0, len(urls), chunk_size)]
        print(f"RESUME: {chunk_dir} theke continue korchi "
              f"({len(chunks)} chunk, chunk-size {chunk_size})", flush=True)
    else:
        stamp = datetime.now().strftime("%Y-%m-%d_%H%M%S")
        chunk_dir = (Path(__file__).parent / "reports" /
                     f"{host.replace('.', '-')}_chunks_{stamp}")
        chunk_dir.mkdir(parents=True, exist_ok=True)
        manifest = {"site": site, "host": host, "urls": urls,
                    "sitemap_urls": sitemap_urls,
                    "lastmod": lastmod or {},
                    "robots_issues": robots_issues, "ai_bots": ai_bots,
                    "chunk_size": chunk_size,
                    "created": datetime.now().isoformat(timespec="seconds")}
        (chunk_dir / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=1),
            encoding="utf-8")
        print(f"Chunk mode: {len(urls)} page, {len(chunks)} chunk "
              f"(chunk-size {chunk_size}). State: {chunk_dir}\n"
              f"Majhpothe theme gele resume: --resume {chunk_dir}",
              flush=True)
    pages = []
    for idx, chunk_urls in enumerate(chunks, 1):
        path = chunk_dir / f"chunk_{idx:03d}.json.gz"
        if path.is_file():
            try:
                saved = _load_chunk(path)
                if [p["url"] for p in saved] == chunk_urls:
                    print(f"[Chunk {idx}/{len(chunks)}] save kora ache, "
                          f"skip ({len(saved)} page) - mot "
                          f"{len(pages) + len(saved)}/{len(urls)}",
                          flush=True)
                    pages += saved
                    continue
            except Exception as exc:
                print(f"[Chunk {idx}/{len(chunks)}] save file noshto "
                      f"({exc}), abar crawl korchi", flush=True)
        print(f"[Chunk {idx}/{len(chunks)}] crawl: {len(chunk_urls)} page "
              f"(mot {len(pages)}/{len(urls)} hoyeche)...", flush=True)
        chunk_pages = _crawl_pages(chunk_urls, host, workers, args.delay,
                                   label=f"  chunk {idx}: ")
        _save_chunk(path, chunk_pages)
        pages += chunk_pages
        print(f"[Chunk {idx}/{len(chunks)}] save holo "
              f"({path.stat().st_size // 1024}KB) - mot "
              f"{len(pages)}/{len(urls)} page", flush=True)
    print(f"Chunk crawl shesh: {len(pages)} page. Ekhon combine: "
          "global analysis (orphan/similarity/hub/bridge) puro "
          "site miliye ekbar hobe.", flush=True)
    return pages, chunk_dir


def _normalize_old_records(pages):
    """Purono checkpoint record-e notun niyom bosao (analyze-e live
    check charai): listing page-er thin/alt/schema issue ar ekbar-
    mapa slow issue soriye dey, jate purono checkpoint resume-eo
    false result na ashe. Fresh record-e egulo age thekei nai."""
    for p in pages:
        p.setdefault("response_sec_2", "")
        p.setdefault("slow_confirmed", "")
        p.setdefault("bot_blocked", "")
        listing = is_listing_page(p["url"])
        kept = []
        for issue in filter(None, p.get("issues", "").split("; ")):
            low = issue.lower()
            if listing and (low.startswith("thin content")
                            or "image alt missing" in low
                            or low.startswith("schema")
                            or "schema te" in low):
                continue
            if low.startswith("slow") and p.get("slow_confirmed") != "yes":
                continue
            kept.append(issue)
        p["issues"] = "; ".join(kept)


def provenance_violations(pages, host, crawl_urls, weak_bridge,
                          mismatch, orphans, broken_internal):
    """Report-e jawa prottek URL audited host-er kina jachai
    (seed/demo data dhuke gele ekhane dhora porbe - tool bug).
    Page row obosshoi crawl set-e thakte hobe; weak/mismatch/
    orphan/broken-internal URL obosshoi nijer host-er hobe
    (broken external + chobi CDN iccha korei bairer, bad).
    Returns violation list; caller report-e TOOL BUG note diye
    bairer row gulo fele dey."""
    crawl_norms = {norm_url(u) for u in crawl_urls}
    violations = []

    def host_of(u):
        return urllib.parse.urlparse(u).netloc.lower()

    for p in pages:
        if host_of(p["url"]) != host:
            violations.append(f"page row bairer host: {p['url']}")
        elif crawl_norms and norm_url(p["url"]) not in crawl_norms:
            violations.append(f"page row crawl set-e nai: {p['url']}")
    for label, rows, key in (
            ("weak-bridge", weak_bridge, "url"),
            ("sitemap-mismatch", mismatch, "url"),
            ("orphan", orphans, "url"),
            ("broken-internal", broken_internal, "broken_url")):
        for r in rows:
            if host_of(r[key]) != host:
                violations.append(f"{label} row bairer host: {r[key]}")
    return violations


def run_audit(args):
    with _RETRY_LOCK:
        RETRY_STATS.update(retries=0, recovered=0)
    workers = max(1, getattr(args, "workers", 8) or 8)
    if getattr(args, "gentle", False):
        set_gentle(True)
    if GENTLE["on"]:
        workers = min(workers, 3)
        args.delay = max(getattr(args, "delay", 0.3), 0.7)
        print("Gentle mode chalu: dhire crawl (kom worker, delay, "
              "lomba retry) - dhiro/protected site-er jonno", flush=True)
    robots_issues, ai_bots, lastmod, sitemap_urls = [], [], {}, []
    resume_manifest = None
    if getattr(args, "resume", None):
        resume_manifest = json.loads(
            (Path(args.resume) / "manifest.json").read_text(
                encoding="utf-8"))
        if not getattr(args, "chunk_size", 0):
            args.chunk_size = resume_manifest["chunk_size"]
        site = resume_manifest["site"]
        urls = resume_manifest["urls"]
        sitemap_urls = resume_manifest["sitemap_urls"]
        robots_issues = resume_manifest["robots_issues"]
        ai_bots = resume_manifest["ai_bots"]
        lastmod = resume_manifest.get("lastmod") or {}
        print(f"[Step 1/6] Resume mode: {site} "
              f"({len(urls)} page, manifest theke)", flush=True)
    elif args.url:
        urls, site = [args.url], args.url
    else:
        site = args.site.rstrip("/")
        if not site.startswith("http"):
            site = "https://" + site
        print(f"[Step 1/6] Website khujchi: {site} (sitemap + robots.txt)")
        sitemap_urls, lastmod, robots = get_sitemap(site)
        robots_issues, ai_bots = robots_analysis(robots)
        print(f"Sitemap e URL pelam: {len(sitemap_urls)}")
        if len(sitemap_urls) < 2:
            print("Sitemap nai/chhoto, homepage theke crawl kore page khujchi...")
            sitemap_urls = crawl_discover(
                site, max_pages=args.limit or 100000, workers=workers)
            print(f"Crawl kore page pelam: {len(sitemap_urls)}")
        if not sitemap_urls:
            print("Kono page pawa jayni. Link ta thik ache kina dekhen.")
            return None
        urls = sitemap_urls[:args.limit] if args.limit else sitemap_urls

    host = urllib.parse.urlparse(urls[0]).netloc.lower()
    site_root = f"https://{host}/"
    # Ignore list: --ignore file, na hole cwd-te ignore.txt thakle seta
    # (Colab-e upload kora file). Sample file auto-chalu hoy na.
    ignore_path = getattr(args, "ignore", None)
    if not ignore_path and (Path.cwd() / "ignore.txt").is_file():
        ignore_path = str(Path.cwd() / "ignore.txt")
    ignore_rules = parse_ignore_file(ignore_path) if ignore_path else []
    if ignore_rules:
        print(f"Ignore list: {len(ignore_rules)} rule ({ignore_path}) - "
              "match kora issue error count/score-e dhora hobe na")
    print(f"[Step 2/6] Page audit: {len(urls)} page check korchi "
          f"({workers} worker parallel; report order sitemap onujayi)...")
    if getattr(args, "chunk_size", 0) and not args.url:
        pages, chunk_dir = _chunked_crawl(
            args, site, host, urls, sitemap_urls, robots_issues,
            ai_bots, workers, lastmod=lastmod)
        urls = [p["url"] for p in pages]
    else:
        pages = _crawl_pages(urls, host, workers, args.delay)
    # Purono checkpoint record-e bot_blocked field nao thakte pare:
    # status dekhe sajiye ni, jate report/health sothik hoy.
    for pg in pages:
        if pg["status"] in BLOCKED_STATUSES:
            pg["bot_blocked"] = "yes"
            if pg.get("issues", "").startswith("HTTP "):
                pg["issues"] = (f"BOT-PROTECTION HTTP {pg['status']} "
                                "(site protection-e atkeche, page thik "
                                "thakte pare)")
        else:
            pg.setdefault("bot_blocked", "")
    _normalize_old_records(pages)
    # Recheck pass: resume/analyze path-e na (browser dashboard nije
    # chunk-e recheck kore; analyze-e live crawl timeout loop banabe).
    if not resume_manifest and not args.url:
        _recheck_blocked(pages, host)
    link_sources, ext_sources = defaultdict(list), defaultdict(list)
    for url, page in zip(urls, pages):
        for t in set(page["_internal"]):
            link_sources[t].append(url)
        for t in set(page["_external"]):
            ext_sources[t].append(url)

    # ---- broken internal / external, chobir size (parallel HEAD)
    broken_internal, broken_external, image_rows = [], [], []
    if not args.skip_broken and not args.url:
        known_ok = {norm_url(p["url"]) for p in pages if p["status"] == 200}
        to_check = [u for u in link_sources if norm_url(u) not in known_ok]
        print(f"\n[Step 3/6] Broken link check: {len(to_check)} internal URL...")
        for u, (st, _, _) in parallel_head(to_check, workers).items():
            if st != 200 and st != -1 and st not in BLOCKED_STATUSES:
                # -1 = budget skip, 202/403/429/503 = bot-protection;
                # dutoi broken na
                broken_internal.append({
                    "broken_url": u, "status": st,
                    "linked_from_count": len(link_sources[u]),
                    "example_page": link_sources[u][0]})
    if not args.skip_external and ext_sources:
        print(f"[Step 3/6] External link check: {len(ext_sources)} URL...")
        for u, (st, _, _) in parallel_head(list(ext_sources), workers).items():
            if st not in (200, -1) and st not in BLOCKED_STATUSES:
                # bot-protection / budget skip broken na
                broken_external.append({
                    "broken_url": u, "status": st,
                    "linked_from_count": len(ext_sources[u]),
                    "example_page": ext_sources[u][0]})
    if not args.skip_images:
        img_srcs = {i["src"] for p in pages for i in p["_images"]}
        print(f"[Step 4/6] Chobi check: {len(img_srcs)} unique chobi...")
        info = parallel_head(sorted(img_srcs), workers)
        for p in pages:
            for img in p["_images"]:
                st, size, _ = info.get(img["src"], (0, 0, ""))
                problems = []
                if st != 200 and st != -1 and st not in BLOCKED_STATUSES:
                    problems.append(f"vanga chobi (HTTP {st})")
                if size > 500_000:
                    problems.append(f"boro chobi {size // 1024}KB")
                elif size > 200_000:
                    problems.append(f"chobi {size // 1024}KB (200KB+)")
                if not (img["alt"] or "").strip() and \
                        not is_listing_page(p["url"]):
                    problems.append("alt nai")
                if size > 50_000 and not img["src"].split("?")[0].lower().endswith((".webp", ".avif", ".svg")):
                    problems.append("WebP na")
                if problems:
                    image_rows.append({"page": p["url"], "image": img["src"],
                                       "size_kb": size // 1024 if size else "",
                                       "problems": "; ".join(problems)})

    print("[Step 5/6] Internal linking, similarity, cannibalization analysis...")
    # ---- Phase 2 analysis
    orphans, outgoing = link_graph(pages, site_root)
    sim_pairs = similarity_pairs(pages) if len(pages) > 2 else []
    cannib = title_cannibalization(pages)
    hub_rows, weak_bridge, bridge_excluded = hub_analysis(
        pages, outgoing, lastmod=lastmod)
    title_pairs = list(cannib)
    suggestions = link_suggestions(pages, sim_pairs + title_pairs, outgoing)
    kw_rows = keyword_coverage(pages, args.keywords) if args.keywords else []

    # sitemap mismatch
    mismatch = []
    sitemap_norm = {norm_url(u) for u in sitemap_urls}
    for p in pages:
        if p["status"] in BLOCKED_STATUSES:
            mismatch.append({"url": p["url"], "problem":
                             f"sitemap e ache kintu bot-protection-e "
                             f"atkeche (HTTP {p['status']})"})
        elif p["status"] != 200:
            mismatch.append({"url": p["url"], "problem": f"sitemap e ache kintu HTTP {p['status']}"})
        elif p["noindex"]:
            mismatch.append({"url": p["url"], "problem": "sitemap e ache kintu NOINDEX"})
        elif p["canonical_ok"] == "MISMATCH":
            mismatch.append({"url": p["url"], "problem": "sitemap e ache kintu canonical onno page e"})
    if not args.limit:  # limit thakle ei hisab vul hobe
        for u in link_sources:
            if norm_url(u) not in sitemap_norm and \
                    not re.search(r"\.(jpg|png|webp|pdf|xml)$", u, re.I):
                mismatch.append({"url": u, "problem": "internal link ache kintu sitemap e nai"})

    # site-level: security header + SSL + www/http variant (homepage)
    home = next((p for p in pages if norm_url(p["url"]) == norm_url(site_root)),
                pages[0] if pages else None)
    sec_notes = []
    if home:
        h = {k.lower() for k in home["_headers"]}
        for header, label in [("strict-transport-security", "HSTS"),
                              ("x-content-type-options", "X-Content-Type-Options"),
                              ("referrer-policy", "Referrer-Policy")]:
            if header not in h:
                sec_notes.append(f"{label} header nai")
        if "x-frame-options" not in h and "content-security-policy" not in h:
            sec_notes.append("X-Frame-Options/CSP nai (clickjacking protection)")
    ssl_days = ssl_expiry(host)

    # Provenance guard: report-er URL audited host/crawl set-er
    # baire hole tool bug (seed/demo data) - row fele diye note.
    provenance_bad = provenance_violations(
        pages, host, urls, weak_bridge, mismatch, orphans,
        broken_internal)
    if provenance_bad:
        def _own(u):
            return urllib.parse.urlparse(u).netloc.lower() == host
        weak_bridge = [r for r in weak_bridge if _own(r["url"])]
        mismatch = [r for r in mismatch if _own(r["url"])]
        orphans = [p for p in orphans if _own(p["url"])]
        broken_internal = [r for r in broken_internal
                           if _own(r["broken_url"])]
        print(f"TOOL BUG provenance: {len(provenance_bad)} row "
              "audited host/crawl set-er baire, report theke bad "
              f"diyechi: {provenance_bad[:5]}", flush=True)
    # ---- Top 3: ignore filter (score/count-er age), tarpor score
    (ignored_rows, broken_internal, broken_external, orphans, sim_pairs,
     cannib, weak_bridge, mismatch, image_rows, sec_notes,
     robots_issues) = filter_ignored(
        ignore_rules, pages, broken_internal, broken_external, orphans,
        sim_pairs, cannib, weak_bridge, mismatch, image_rows, sec_notes,
        robots_issues, site)
    if ignored_rows:
        print(f"Ignore list-e bad gelo: {len(ignored_rows)} issue "
              "(Ignored Issues section-e ache)")
    score, score_notes = health_score(pages, broken_internal, sim_pairs,
                                      orphans, ignore_rules)
    issue_counter = Counter()
    for p in pages:
        for i in filter(None, p["issues"].split("; ")):
            issue_counter[re.sub(r"\(.*?\)", "", i).strip()] += 1
    priority = [{"issue": name, "pages_affected": n,
                 "severity": issue_weight(name),
                 "priority_score": n * issue_weight(name)}
                for name, n in issue_counter.items()]
    priority.sort(key=lambda r: -r["priority_score"])
    fix_queue = build_fix_queue(pages, broken_internal, broken_external,
                                orphans, sim_pairs, cannib, weak_bridge,
                                mismatch, image_rows, suggestions, hub_rows)
    issue_records = build_issue_records(
        pages, broken_internal, broken_external, orphans, sim_pairs,
        cannib, weak_bridge, mismatch, image_rows, sec_notes,
        robots_issues, site)
    previous_snapshot, previous_path = load_previous_snapshot(args, host)
    if previous_snapshot and previous_snapshot.get("host") not in (None, host):
        print(f"History snapshot onno site-er ({previous_snapshot.get('host')}),"
              " tulona bad dilam")
        previous_snapshot = None
    history_rows, history_info = compare_history(
        previous_snapshot, issue_records, score, len(pages),
        getattr(args, "limit", 0))

    # ---- report lekha
    stamp = datetime.now().strftime("%Y-%m-%d_%H%M%S")
    outdir = Path(__file__).parent / "reports" / f"{host.replace('.', '-')}_{stamp}"
    outdir.mkdir(parents=True, exist_ok=True)
    # History snapshot: report folder-e (download zip-e jabe) + reports/
    # history/<host>_latest.json (porer local run nijei tulona korbe).
    # Colab-e session bondho hole file muche jay, tai history_snapshot.json
    # download kore porer bar upload korte hobe (README dekho).
    section_counts = dict(Counter(r["section"] for r in issue_records))
    snapshot = {"version": 1, "date": datetime.now().isoformat(timespec="seconds"),
                "site": site, "host": host, "health_score": score,
                "pages_checked": len(pages),
                "limit": getattr(args, "limit", 0) or 0,
                "ignored_count": len(ignored_rows),
                "section_counts": section_counts, "issues": issue_records}
    snapshot_text = json.dumps(snapshot, ensure_ascii=False, indent=1)
    (outdir / "history_snapshot.json").write_text(snapshot_text,
                                                  encoding="utf-8")
    history_dir = Path(__file__).parent / "reports" / "history"
    history_dir.mkdir(parents=True, exist_ok=True)
    (history_dir / f"{host.replace('.', '-')}_latest.json").write_text(
        snapshot_text, encoding="utf-8")
    (history_dir / f"{host.replace('.', '-')}_{stamp}.json").write_text(
        snapshot_text, encoding="utf-8")
    public_fields = [k for k in pages[0] if not k.startswith("_")] if pages else []
    write_csv(outdir / "audit.csv", pages, public_fields)
    write_csv(outdir / "priority_fixes.csv", priority)
    write_csv(outdir / "broken_internal_links.csv", broken_internal)
    write_csv(outdir / "broken_external_links.csv", broken_external)
    write_csv(outdir / "orphan_pages.csv",
              [{"url": p["url"], "title": p["title"],
                "crawl_depth": p["crawl_depth"],
                "word_count": p["word_count"]} for p in orphans])
    write_csv(outdir / "similarity_pairs.csv",
              [{"similarity": s, "page_a": a, "page_b": b}
               for s, a, b in sim_pairs])
    write_csv(outdir / "cannibalization_pairs.csv",
              [{"title_similarity": s,
                "content_similarity": CANNIB_DETAILS.get(
                    tuple(sorted((a, b))), ""),
                "page_a": a, "page_b": b}
               for s, a, b in cannib])
    write_csv(outdir / "link_suggestions.csv", suggestions)
    write_csv(outdir / "image_issues.csv", image_rows)
    write_csv(outdir / "hubs.csv", hub_rows)
    write_csv(outdir / "weak_bridge_links.csv", weak_bridge)
    write_csv(outdir / "sitemap_mismatch.csv", mismatch)
    write_csv(outdir / "keyword_coverage.csv", kw_rows)
    write_csv(outdir / "fix_queue.csv", fix_queue,
              ["rank", "today_top10", "impact", "group",
               "pages_affected", "page", "example_pages", "action",
               "target_page", "suggested_anchor", "effort",
               "all_pages"])
    write_csv(outdir / "ignored_issues.csv", ignored_rows,
              ["section", "url", "issue", "matched_rule", "reason"])
    write_csv(outdir / "history_compare.csv", history_rows,
              ["status", "section", "url", "issue"])

    dup_titles = sum(1 for v in Counter(
        p["title"].lower() for p in pages if p["title"]).values() if v > 1)
    lines = [
        f"TECHNICAL + SEO AUDIT v2 - {site}",
        f"Date: {datetime.now():%Y-%m-%d %H:%M} | Pages checked: {len(pages)}",
        f"HEALTH SCORE: {score}/100 - " + (
            "darun obostha" if score >= 90 else
            "valo, kichu fix lagbe" if score >= 75 else
            "majhari, onek fix lagbe" if score >= 55 else
            "kharap obostha, age priority fix gulo koren"),
        *[f"  {n}" for n in score_notes],
        f"HTTP 200: {sum(1 for p in pages if p['status'] == 200)} | "
        f"Redirected: {sum(1 for p in pages if p['redirected'])} | "
        f"Errors: {sum(1 for p in pages if p['status'] != 200)}",
        (f"Chunk mode: proti chunk {args.chunk_size} page, sob chunk "
         "miliye ek report (global check puro site-er)"
         if getattr(args, "chunk_size", 0) else
         "Chunk mode: off (ekbare sob page)"),
        f"Crawl: {workers} worker parallel | Retry: {RETRY_STATS['retries']} bar "
        f"abar try, {RETRY_STATS['recovered']} ta recover hoyeche "
        "(403/429/5xx/timeout-e; 404 retry hoy na)",
        f"Avg response: {sum(p['response_sec'] for p in pages) / max(len(pages),1):.2f}s | "
        f"Avg words: {sum(p['word_count'] for p in pages) // max(len(pages),1)}",
        "",
        "PRIORITY FIX (age egulo):",
        *[f"  [{r['priority_score']:>4}] {r['issue']} - {r['pages_affected']} page"
          for r in priority[:12]],
        "",
        f"FIX QUEUE: mot {len(fix_queue)} kaj (grouped action, "
        f"{sum(r['pages_affected'] for r in fix_queue)} page-issue "
        "miliye), impact onujayi sajano. AJKER TOP 10:",
        *[f"  {r['rank']}. [impact {r['impact']}, {r['effort']}] "
          f"{r['page']} - {r['action']}" for r in fix_queue[:10]],
        "",
        ("HISTORY COMPARE: prothom audit, snapshot save holo "
         "(history_snapshot.json). Porer audit-e new/fixed/unchanged "
         "tulona ashbe. Colab-e file ta download kore rekho, porer bar "
         "upload kore HISTORY_FILE-e naam dio."
         if history_info["first_run"] else
         f"HISTORY COMPARE (ager audit {history_info['previous_date']}): "
         f"health delta {history_info['health_delta']:+d}, "
         f"new issue {history_info['new']}, fixed {history_info['fixed']}, "
         f"unchanged {history_info['unchanged']}"
         + (f" | WARNING: {history_info['scope_warning']}"
            if history_info["scope_warning"] else "")),
        f"IGNORED ISSUES: {len(ignored_rows)} "
        + ("(ignore list theke bad, score/count-e nai)"
           if ignored_rows else "(ignore list chalu nai ba match nai)"),
        "",
        f"Broken internal: {len(broken_internal)} | Broken external: {len(broken_external)}",
        (f"BOT-PROTECTION: {sum(1 for p in pages if p['status'] in BLOCKED_STATUSES)} "
         "page site protection-e atkeche (202/403/429/503) - egulo "
         "broken na, health-e kata hoy ni, kintu oi page-er bhetorer "
         "data paowa jay ni. Browser-e khulle thik thakte pare; "
         "gentle mode-e abar audit korle beshi data pawa jete pare."
         if any(p["status"] in BLOCKED_STATUSES for p in pages) else
         "BOT-PROTECTION: kono page atka pore ni"),
        f"Orphan page: {len(orphans)} | Duplicate title group: {dup_titles}",
        f"Similar content jora (30%+): {len(sim_pairs)} | "
        f"Cannibalization risk jora: {len(cannib)} "
        "(title 0.8+ ebong content 0.15+ mille, ba exact eki title)",
        f"Hub/pillar page: {len(hub_rows)} | Weak bridge-link page: "
        f"{len(weak_bridge)} (check hoyeche {bridge_excluded['checked']} "
        f"cluster post; bad: hub {bridge_excluded['hub']}, hub-like "
        f"{bridge_excluded['hub_like']}, listing "
        f"{bridge_excluded['listing']}, static "
        f"{bridge_excluded['static']}, notun post (<{WEAK_BRIDGE_NEW_DAYS} din) "
        f"{bridge_excluded['new_post']})",
        f"Link suggestion: {len(suggestions)} | Chobir somossa: {len(image_rows)}",
        f"Sitemap mismatch: {len(mismatch)}",
    ]
    if HEAD_SKIPPED:
        lines.append(f"PARTIAL CHECK: {len(HEAD_SKIPPED)} URL-er "
                     "HEAD check time budget-e skip hoyeche "
                     "(broken/image hisab angshik, baki sob check "
                     "puro). Abar audit chalale ogulo check hobe.")
    if getattr(args, "skip_external", False) or getattr(args, "skip_images", False):
        lines.append("PARTIAL CHECK: external link / chobi check "
                     "reduced mode-e skip hoyeche (analyze timeout "
                     "erate). Baki sob check puro.")
    if args.limit:
        lines.append("NOTE: --limit mode, tai orphan/hub/depth hisab angshik "
                     "(puro site na dekhle sothik hoy na)")
    if kw_rows:
        covered = sum(1 for r in kw_rows if r["coverage"] != "NOT COVERED")
        lines.append(f"Keyword coverage: {covered}/{len(kw_rows)} "
                     f"({covered * 100 // max(len(kw_rows),1)}%)")
    if robots_issues:
        lines += ["", "ROBOTS.TXT:"] + [f"  {i}" for i in robots_issues]
    if ai_bots:
        lines.append(f"AI crawler block kora ache: {', '.join(ai_bots)}")
    if sec_notes:
        lines += ["", "SECURITY HEADER:"] + [f"  {i}" for i in sec_notes]
    if ssl_days is not None:
        lines.append(f"SSL certificate meyad baki: {ssl_days} din")

    # ---- Phase 3: PageSpeed + GSC
    phase3_notes = []
    psi_rows, ctr_q, ctr_p, strike_q, strike_p, cannib_gsc = [], [], [], [], [], []
    if getattr(args, "pagespeed", False):
        print("\n[Phase 3] PageSpeed check (Google API, ektu somoy lagbe)...",
              flush=True)
        psi_targets = [site_root] + [
            p["url"] for p in sorted(
                pages, key=lambda p: -p.get("pagerank", 0))
            if norm_url(p["url"]) != norm_url(site_root)
            and p["status"] == 200][:max(args.psi_pages - 1, 0)]
        psi_rows = []
        for target in psi_targets:
            row = pagespeed_check(target, api_key=getattr(args, "psi_key", "") or "")
            psi_rows.append(row)
            if row.get("error"):
                print(f"  {target}: PageSpeed error - {row['error']}", flush=True)
            else:
                print(f"  {target}: score {row['score']}/100, "
                      f"LCP {row['lcp_lab_s']}s, CLS {row['cls_lab']}",
                      flush=True)
        write_csv(outdir / "pagespeed.csv", psi_rows)
        ok_psi = [r for r in psi_rows if not r.get("error")]
        if psi_rows and not ok_psi:
            lines += ["", "PAGESPEED: API key chara Google ekhon quota dey na "
                      "(429). Free key baniye --psi-key diye chalao - "
                      "step GSC_SETUP.md te ache."]
            phase3_notes.append("PageSpeed: free API key lagbe (GSC_SETUP.md)")
        if ok_psi:
            lines += ["", "PAGESPEED (mobile):"]
            for r in ok_psi:
                lines.append(
                    f"  {r['url']} score {r['score']}/100 | "
                    f"LCP {r['lcp_lab_s']}s (field {r['lcp_field_s'] or '-'}) | "
                    f"CLS {r['cls_lab']} | INP field {r['inp_field_ms'] or '-'}ms")
                if r["opportunities"]:
                    lines.append(f"    Speed fix: {r['opportunities']}")
            worst = min(ok_psi, key=lambda r: r["score"])
            phase3_notes.append(
                f"PageSpeed mobile: sobcheye kom {worst['score']}/100 "
                f"({worst['url']})")
    gsc_rows_all = []
    if getattr(args, "gsc_csv", None):
        gsc_path = Path(args.gsc_csv)
        csv_files = sorted(gsc_path.glob("*.csv")) if gsc_path.is_dir() \
            else [gsc_path]
        for f in csv_files:
            if f.exists():
                gsc_rows_all += gsc_csv_rows(f)
    if getattr(args, "gsc_api", None):
        try:
            gsc_rows_all += gsc_api_rows(
                args.gsc_credentials or "gsc_credentials.json", args.gsc_api)
        except Exception as exc:
            lines += ["", f"GSC API error: {exc}"]
    if gsc_rows_all:
        queries = [r for r in gsc_rows_all if r["query"] and not r["page"]] or \
                  [r for r in gsc_rows_all if r["query"]]
        page_rows = [r for r in gsc_rows_all if r["page"] and not r["query"]]
        ctr_q, strike_q = gsc_analyze(queries, "query")
        ctr_p, strike_p = gsc_analyze(page_rows, "page")
        cannib_gsc = gsc_query_cannibalization(gsc_rows_all)
        write_csv(outdir / "gsc_ctr_opportunities.csv", ctr_q + ctr_p)
        write_csv(outdir / "gsc_striking_distance.csv", strike_q + strike_p)
        write_csv(outdir / "gsc_query_cannibalization.csv", cannib_gsc)
        lines += ["", "SEARCH CONSOLE:"]
        if ctr_q or ctr_p:
            top = (ctr_q + ctr_p)[0]
            lines.append(
                f"  CTR opportunity: {len(ctr_q) + len(ctr_p)} ta - "
                f"sorboccho labh '{top['name']}' "
                f"(+{top['potential_extra_clicks']} click somvabbo, "
                f"position {top['position']}, CTR {top['ctr_%']}%)")
        if strike_q or strike_p:
            lines.append(
                f"  Striking distance (position 8-20): "
                f"{len(strike_q) + len(strike_p)} ta - ektu push dilei "
                "first page")
            for r in (strike_q + strike_p)[:5]:
                lines.append(f"    {r['name']} - position {r['position']}, "
                             f"{r['impressions']} impression")
        if cannib_gsc:
            lines.append(f"  Query cannibalization: {len(cannib_gsc)} query-te "
                         "nijer 2+ page lorchhe")
        phase3_notes.append(
            f"GSC: CTR opportunity {len(ctr_q) + len(ctr_p)}, "
            f"striking distance {len(strike_q) + len(strike_p)}, "
            f"query cannibalization {len(cannib_gsc)}")
    summary = "\n".join(lines)
    (outdir / "summary.txt").write_text(summary, encoding="utf-8")

    stats = [
        ("Pages checked", len(pages), "#93c5fd", "all-pages"),
        ("HTTP errors", sum(1 for p in pages if p["status"] != 200),
         "#f87171", "all-pages"),
        ("Broken internal", len(broken_internal), "#f87171", "broken-internal"),
        ("Broken external", len(broken_external), "#fb923c", "broken-external"),
        ("Orphan pages", len(orphans), "#fbbf24", "orphans"),
        ("Similar pairs", len(sim_pairs), "#c084fc", "similarity"),
        ("Cannibalization risk", len(cannib), "#f472b6", "cannibalization"),
        ("Image issues", len(image_rows), "#38bdf8", "image-issues"),
    ]
    notes = list(phase3_notes)
    notes += [f"Robots.txt: {i}" for i in robots_issues]
    if ai_bots:
        notes.append(f"AI crawler block kora ache: {', '.join(ai_bots)}")
    notes += [f"Security: {i}" for i in sec_notes]
    if ssl_days is not None:
        notes.append(f"SSL certificate meyad baki: {ssl_days} din")
    notes.append(f"Fix queue: {len(fix_queue)} grouped kaj "
                 f"({sum(r['pages_affected'] for r in fix_queue)} "
                 "page-issue miliye, prothom 10 = ajker fix)")
    if provenance_bad:
        notes.append(f"TOOL BUG provenance: {len(provenance_bad)} "
                     "row audited host/crawl set-er baire chhilo, "
                     "report theke bad deya hoyeche")
    _blocked_n = sum(1 for p in pages if p["status"] in BLOCKED_STATUSES)
    if _blocked_n:
        notes.append(f"Bot-protection: {_blocked_n} page atkeche "
                     "(broken na, health-e kata hoy ni; gentle "
                     "mode-e recheck koro)")
    notes.append("History: prothom audit, snapshot save holo"
                 if history_info["first_run"] else
                 f"History vs {history_info['previous_date']}: "
                 f"health {history_info['health_delta']:+d}, "
                 f"new {history_info['new']}, fixed {history_info['fixed']}, "
                 f"unchanged {history_info['unchanged']}")
    notes.append(f"Ignored issue: {len(ignored_rows)} (score/count-e nai)")
    notes.append(f"Hub/pillar page: {len(hub_rows)} | Weak bridge-link "
                 f"page: {len(weak_bridge)} (check "
                 f"{bridge_excluded['checked']} cluster post, bad: "
                 f"hub {bridge_excluded['hub']}, hub-like "
                 f"{bridge_excluded['hub_like']}, listing "
                 f"{bridge_excluded['listing']}, static "
                 f"{bridge_excluded['static']}, notun "
                 f"{bridge_excluded['new_post']})")
    notes.append(f"Link suggestion: {len(suggestions)} | Sitemap mismatch: {len(mismatch)}")
    if kw_rows:
        covered = sum(1 for r in kw_rows if r["coverage"] != "NOT COVERED")
        notes.append(f"Keyword coverage: {covered}/{len(kw_rows)}")
    if args.limit:
        notes.append("Limit mode: orphan/hub/depth hisab angshik")
    page_rows = [{"url": p["url"], "status": p["status"],
                  "title": p["title"], "issues": p["issues"],
                  "words": p["word_count"], "h1": p["h1_count"],
                  "internal_links": p["body_internal_links"],
                  "incoming": p.get("incoming_links", ""),
                  "pagerank": p.get("pagerank", ""),
                  "depth": p.get("crawl_depth", ""),
                  "response_s": p["response_sec"]} for p in pages]
    sections = [
        {"id": "priority", "title": "Priority Fixes",
         "desc": "Age egulo fix koro, score onujayi sajano", "rows": priority},
        {"id": "fix-queue", "title": "Fix Queue (Top 10 Today)",
         "desc": "Grouped kajer list: eki somossa ek row-e "
                 "(pages_affected + example_pages + all_pages); "
                 "prothom 10 (today_top10=yes) ajkei koro, baki pore",
         "rows": fix_queue,
         "badge": str(min(10, len(fix_queue))) + " today",
         "empty_title": "Fix queue khali",
         "empty_desc": "Kono fix lagbe na, sob thik ache."},
        {"id": "all-pages", "title": "All Pages",
         "desc": "Proti page-er obostha, issue soho", "rows": page_rows},
        {"id": "broken-internal", "title": "Broken Internal Links",
         "desc": "Nijer site-er vanga link, kon page theke soho",
         "rows": broken_internal},
        {"id": "broken-external", "title": "Broken External Links",
         "desc": "Baire jawa vanga link", "rows": broken_external},
        {"id": "orphans", "title": "Orphan Pages",
         "desc": "Kono internal link pay na emon page",
         "rows": [{"url": p["url"], "title": p["title"],
                   "crawl_depth": p["crawl_depth"],
                   "word_count": p["word_count"]} for p in orphans]},
        {"id": "similarity", "title": "Similar Content",
         "desc": "30%+ eki rokom content jora",
         "rows": [{"similarity": s, "page_a": a, "page_b": b}
                  for s, a, b in sim_pairs]},
        {"id": "cannibalization", "title": "Cannibalization Risk",
         "desc": "Title/H1 0.8+ ebong content 0.15+ mile emon jora "
                 "(ba exact eki title); sudhu color-variant title-e "
                 "flag hoy na",
         "rows": [{"title_similarity": s,
                   "content_similarity": CANNIB_DETAILS.get(
                       tuple(sorted((a, b))), ""),
                   "page_a": a, "page_b": b}
                  for s, a, b in cannib]},
        {"id": "link-suggestions", "title": "Link Suggestions",
         "desc": "Kothay, ki anchor diye internal link deya uchit",
         "rows": suggestions},
        {"id": "image-issues", "title": "Image Issues",
         "desc": "Boro/vanga/alt-chhara chobi", "rows": image_rows},
        {"id": "hubs", "title": "Hubs / Pillars",
         "desc": "Pillar page coverage ar bold future-anchor",
         "rows": hub_rows},
        {"id": "weak-bridge", "title": "Weak Bridge Links",
         "desc": "Bridge-link 3/3 puron hoy ni emon page",
         "rows": weak_bridge},
        {"id": "sitemap-mismatch", "title": "Sitemap Mismatch",
         "desc": "Sitemap ar bastob obosthar goromil", "rows": mismatch},
        {"id": "history-compare", "title": "History Compare",
         "desc": "Ager audit-er sathe tulona: new / fixed / unchanged "
                 "issue + health delta",
         "rows": history_rows,
         "badge": ("1st run" if history_info["first_run"] else
                   f"+{history_info['new']}/-{history_info['fixed']}"),
         "empty_title": "Prothom audit - tulona nai",
         "empty_desc": "Snapshot save hoyeche (history_snapshot.json). "
                       "Porer audit theke new/fixed/unchanged dekhabe. "
                       "Colab-e file ta download kore porer bar upload koro."},
        {"id": "ignored-issues", "title": "Ignored Issues",
         "desc": "Ignore list-e bad deya issue - error count/health "
                 "score-e dhora hoy ni",
         "rows": ignored_rows,
         "empty_title": "Ignored issue nai",
         "empty_desc": "Ignore list chalu nai ba kono issue match kore ni. "
                       "ignore.sample.txt dekhe nijer ignore.txt banao."},
        {"id": "keyword-coverage", "title": "Keyword Coverage",
         "desc": "Keyword list dile coverage", "rows": kw_rows},
        {"id": "pagespeed", "title": "PageSpeed / Core Web Vitals",
         "desc": "Mobile score, LCP, CLS, INP (API key lagbe)",
         "rows": psi_rows},
        {"id": "gsc-ctr", "title": "GSC CTR Opportunities",
         "desc": "Impression beshi, click kom - title fix candidate",
         "rows": ctr_q + ctr_p},
        {"id": "gsc-striking", "title": "GSC Striking Distance",
         "desc": "Position 8-20, first page-er kachakachi",
         "rows": strike_q + strike_p},
        {"id": "gsc-cannibalization", "title": "GSC Query Cannibalization",
         "desc": "Ek query-te nijer 2+ page lorchhe", "rows": cannib_gsc},
    ]
    overview_rows = [
        {"item": "Website", "value": site},
        {"item": "Health score", "value": f"{score}/100"},
        {"item": "Pages checked", "value": len(pages)},
        {"item": "Date", "value": f"{datetime.now():%Y-%m-%d %H:%M}"},
    ] + [{"item": label, "value": v} for label, v, _c, _t in stats] \
      + [{"item": "Note", "value": n} for n in notes]
    write_xlsx(outdir / "report.xlsx",
               [("Overview", f"SEO Audit - {host} ({score}/100)",
                 overview_rows)]
               + [(s["title"], s["title"], s["rows"]) for s in sections])
    doc = premium_html(site, pages, score, score_notes, priority, stats,
                       notes, sections)
    (outdir / "report.html").write_text(doc, encoding="utf-8")

    make_pdf(outdir / "report.pdf", f"SEO Audit - {host}",
             summary.splitlines())
    print("\n[Step 6/6] FINAL RESULT")
    print("=" * 60)
    print(summary)
    print(f"\nReport folder: {outdir} (report.html + report.xlsx + report.pdf + CSV)")
    return {"site": site, "host": host, "pages": pages, "score": score,
            "priority": priority, "outdir": outdir,
            "broken_internal": len(broken_internal),
            "broken_external": len(broken_external),
            "orphans": len(orphans), "sim_pairs": len(sim_pairs),
            "cannib": len(cannib), "fix_queue": len(fix_queue),
            "weak_bridge": len(weak_bridge),
            "bridge_excluded": bridge_excluded,
            "provenance_violations": provenance_bad,
            "ignored": len(ignored_rows), "history": history_info,
            "workers": workers, "retries": RETRY_STATS["retries"],
            "recovered": RETRY_STATS["recovered"]}





# ------------------------------------------------------------------ Excel
def _col_letter(n):
    s = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def write_xlsx(path, sheets):
    """Premium design Excel report, stdlib diye (kono library lage na).
    sheets: [(sheet_name, title, rows)] rows = list of dict."""
    import zipfile
    from xml.sax.saxutils import escape as xesc

    def cell(ref, value, style):
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return f'<c r="{ref}" s="{style}"><v>{value}</v></c>'
        text = xesc(str(value if value is not None else ""))
        return (f'<c r="{ref}" s="{style}" t="inlineStr">'
                f'<is><t xml:space="preserve">{text}</t></is></c>')

    sheet_xmls, used_names = [], set()
    for raw_name, title, rows in sheets:
        name = re.sub(r"[\[\]:*?/\\]", " ", str(raw_name))[:31].strip() or "Sheet"
        base, i = name, 2
        while name.lower() in used_names:
            name = f"{base[:28]} {i}"
            i += 1
        used_names.add(name.lower())
        fields = []
        for r in rows[:50]:
            for k in r:
                if k not in fields and not k.startswith("_"):
                    fields.append(k)
        if not fields:
            fields = ["result"]
            rows = [{"result": "Kono somossa nai - ei check-e sob thik ache"}]
        ncols = len(fields)
        widths = []
        for f in fields:
            longest = max([len(str(f))] +
                          [len(str(r.get(f, ""))) for r in rows[:200]])
            widths.append(min(max(longest + 3, 13), 58))
        cols = "".join(f'<col min="{i+1}" max="{i+1}" width="{w}" '
                       f'customWidth="1"/>' for i, w in enumerate(widths))
        xml_rows = [
            f'<row r="1" ht="30" customHeight="1">'
            f'{cell("A1", title, 1)}</row>',
            f'<row r="2" ht="22" customHeight="1">' + "".join(
                cell(f"{_col_letter(i+1)}2",
                     str(f).replace("_", " ").title(), 2)
                for i, f in enumerate(fields)) + "</row>"]
        for ri, r in enumerate(rows, start=3):
            style = 3 if ri % 2 else 4
            xml_rows.append(f'<row r="{ri}">' + "".join(
                cell(f"{_col_letter(ci+1)}{ri}", r.get(f, ""), style)
                for ci, f in enumerate(fields)) + "</row>")
        last = f"{_col_letter(ncols)}{len(rows) + 2}"
        merge = f'<mergeCells count="1"><mergeCell ref="A1:{_col_letter(ncols)}1"/></mergeCells>' \
            if ncols > 1 else ""
        sheet_xmls.append((name, f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<sheetViews><sheetView workbookViewId="0" showGridLines="0">
<pane ySplit="2" topLeftCell="A3" activePane="bottomLeft" state="frozen"/>
</sheetView></sheetViews>
<cols>{cols}</cols>
<sheetData>{''.join(xml_rows)}</sheetData>
<autoFilter ref="A2:{last}"/>{merge}
</worksheet>"""))

    styles = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<fonts count="3">
<font><sz val="11"/><name val="Calibri"/><color rgb="FF1E293B"/></font>
<font><b/><sz val="15"/><name val="Calibri"/><color rgb="FFFFFFFF"/></font>
<font><b/><sz val="11"/><name val="Calibri"/><color rgb="FFFFFFFF"/></font>
</fonts>
<fills count="5">
<fill><patternFill patternType="none"/></fill>
<fill><patternFill patternType="gray125"/></fill>
<fill><patternFill patternType="solid"><fgColor rgb="FF4F46E5"/></patternFill></fill>
<fill><patternFill patternType="solid"><fgColor rgb="FF1E293B"/></patternFill></fill>
<fill><patternFill patternType="solid"><fgColor rgb="FFEEF2FF"/></patternFill></fill>
</fills>
<borders count="2"><border/><border>
<bottom style="thin"><color rgb="FFE2E8F0"/></bottom></border></borders>
<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
<cellXfs count="5">
<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
<xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1">
<alignment vertical="center"/></xf>
<xf numFmtId="0" fontId="2" fillId="3" borderId="0" xfId="0" applyFont="1" applyFill="1">
<alignment vertical="center" wrapText="1"/></xf>
<xf numFmtId="0" fontId="0" fillId="0" borderId="1" xfId="0" applyBorder="1">
<alignment vertical="center" wrapText="1"/></xf>
<xf numFmtId="0" fontId="0" fillId="4" borderId="1" xfId="0" applyFill="1" applyBorder="1">
<alignment vertical="center" wrapText="1"/></xf>
</cellXfs></styleSheet>"""

    workbook_sheets = "".join(
        f'<sheet name="{xesc(name, {chr(34): "&quot;"})}" sheetId="{i+1}" '
        f'r:id="rId{i+1}"/>'
        for i, (name, _) in enumerate(sheet_xmls))
    workbook = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
 xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
<sheets>{workbook_sheets}</sheets></workbook>"""
    rels = "".join(
        f'<Relationship Id="rId{i+1}" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        f'Target="worksheets/sheet{i+1}.xml"/>'
        for i in range(len(sheet_xmls)))
    rels += (f'<Relationship Id="rId{len(sheet_xmls)+1}" '
             'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" '
             'Target="styles.xml"/>')
    workbook_rels = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
{rels}</Relationships>"""
    overrides = "".join(
        f'<Override PartName="/xl/worksheets/sheet{i+1}.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        for i in range(len(sheet_xmls)))
    content_types = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
{overrides}</Types>"""
    root_rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>"""
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("[Content_Types].xml", content_types)
        z.writestr("_rels/.rels", root_rels)
        z.writestr("xl/workbook.xml", workbook)
        z.writestr("xl/_rels/workbook.xml.rels", workbook_rels)
        z.writestr("xl/styles.xml", styles)
        for i, (_, xml) in enumerate(sheet_xmls):
            z.writestr(f"xl/worksheets/sheet{i+1}.xml", xml)

# ------------------------------------------------------------------ Phase 3
def pagespeed_check(url, strategy="mobile", api_key=""):
    """Google PageSpeed Insights API (free, key charao chole, quota simito)."""
    api = ("https://www.googleapis.com/pagespeedonline/v5/runPagespeed"
           f"?url={urllib.parse.quote(url, safe='')}&strategy={strategy}"
           "&category=performance"
           + (f"&key={api_key}" if api_key else ""))
    try:
        req = urllib.request.Request(api, headers={"User-Agent": "Mozilla/5.0 WebsiteAuditTool"})
        with urllib.request.urlopen(req, timeout=120) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
    except Exception as exc:
        return {"url": url, "strategy": strategy, "error": str(exc)[:120]}
    if "error" in data:
        return {"url": url, "strategy": strategy,
                "error": str(data["error"].get("message", ""))[:120]}
    lh = data.get("lighthouseResult", {})
    audits = lh.get("audits", {})

    def val(key):
        return audits.get(key, {}).get("numericValue")

    field = data.get("loadingExperience", {}).get("metrics", {})

    def field_val(key, scale=1):
        m = field.get(key, {})
        return round(m["percentile"] / scale, 3) if "percentile" in m else ""

    opps = []
    for key, audit in audits.items():
        details = audit.get("details", {})
        saving = details.get("overallSavingsMs") or 0
        if saving >= 300 and audit.get("score") is not None and audit["score"] < 0.9:
            opps.append(f"{audit.get('title', key)} (~{round(saving)}ms)")
    return {
        "url": url, "strategy": strategy,
        "score": round((lh.get("categories", {}).get("performance", {})
                        .get("score") or 0) * 100),
        "lcp_lab_s": round((val("largest-contentful-paint") or 0) / 1000, 2),
        "cls_lab": round(val("cumulative-layout-shift") or 0, 3),
        "tbt_ms": round(val("total-blocking-time") or 0),
        "fcp_s": round((val("first-contentful-paint") or 0) / 1000, 2),
        "speed_index_s": round((val("speed-index") or 0) / 1000, 2),
        "lcp_field_s": field_val("LARGEST_CONTENTFUL_PAINT_MS", 1000),
        "cls_field": field_val("CUMULATIVE_LAYOUT_SHIFT_SCORE", 100),
        "inp_field_ms": field_val("INTERACTION_TO_NEXT_PAINT"),
        "field_category": data.get("loadingExperience", {})
                              .get("overall_category", ""),
        "opportunities": "; ".join(sorted(opps)[:5]),
        "error": "",
    }


EXPECTED_CTR = {1: 28, 2: 15, 3: 11, 4: 8, 5: 7, 6: 5, 7: 4, 8: 3.5,
                9: 3, 10: 2.5, 15: 1.5, 20: 1}


def expected_ctr(position):
    keys = sorted(EXPECTED_CTR)
    for k in keys:
        if position <= k:
            return EXPECTED_CTR[k]
    return 0.5


def _num(value):
    try:
        return float(str(value).replace("%", "").replace(",", "").strip() or 0)
    except ValueError:
        return 0.0


def gsc_analyze(rows, label):
    """GSC Performance row theke CTR opportunity + striking distance."""
    ctr_opp, striking = [], []
    for r in rows:
        clicks, imp = _num(r.get("clicks")), _num(r.get("impressions"))
        ctr, pos = _num(r.get("ctr")), _num(r.get("position"))
        if ctr <= 1 and imp:  # 0.05 format hole % banano
            ctr = round(100 * clicks / imp, 2)
        name = r.get("query") or r.get("page") or ""
        exp = expected_ctr(pos) if pos else 0
        if imp >= 100 and pos and pos <= 20 and ctr < exp * 0.6:
            ctr_opp.append({
                "type": label, "name": name, "clicks": int(clicks),
                "impressions": int(imp), "ctr_%": ctr, "position": pos,
                "expected_ctr_%": exp,
                "potential_extra_clicks": int(imp * (exp - ctr) / 100)})
        if 8 <= pos <= 20 and imp >= 50:
            striking.append({
                "type": label, "name": name, "clicks": int(clicks),
                "impressions": int(imp), "ctr_%": ctr, "position": pos})
    ctr_opp.sort(key=lambda x: -x["potential_extra_clicks"])
    striking.sort(key=lambda x: -x["impressions"])
    return ctr_opp, striking


def gsc_csv_rows(path):
    """GSC export CSV (Queries.csv/Pages.csv) ba API-format CSV pora."""
    import csv as csv_mod
    with open(path, encoding="utf-8-sig", newline="") as f:
        raw = list(csv_mod.DictReader(f))
    rows = []
    for r in raw:
        low = {k.strip().lower(): v for k, v in r.items() if k}
        rows.append({
            "query": low.get("top queries") or low.get("query") or "",
            "page": low.get("top pages") or low.get("page") or "",
            "clicks": low.get("clicks", 0),
            "impressions": low.get("impressions", 0),
            "ctr": low.get("ctr", 0),
            "position": low.get("position", 0)})
    return rows


def gsc_query_cannibalization(rows):
    """Ek query te nijer 2+ page impression pele cannibalization risk."""
    by_query = {}
    for r in rows:
        # Listing page bad: sudhu asol post page er cannibalization.
        if r.get("query") and r.get("page") \
                and not is_listing_page(r["page"]):
            by_query.setdefault(r["query"], []).append(r)
    out = []
    for query, pages in by_query.items():
        pages = [p for p in pages if _num(p["impressions"]) >= 20]
        if len(pages) >= 2:
            pages.sort(key=lambda p: -_num(p["impressions"]))
            out.append({
                "query": query, "pages": len(pages),
                "total_impressions": int(sum(_num(p["impressions"])
                                             for p in pages)),
                "page_1": pages[0]["page"],
                "page_1_position": _num(pages[0]["position"]),
                "page_2": pages[1]["page"],
                "page_2_position": _num(pages[1]["position"])})
    out.sort(key=lambda x: -x["total_impressions"])
    return out


def gsc_api_rows(credentials_path, property_url, days=90):
    """Service account diye GSC API (Colab-e google-auth thake).
    Setup: GSC_SETUP.md dekho."""
    try:
        from google.oauth2 import service_account
        from googleapiclient.discovery import build
    except ImportError:
        raise RuntimeError(
            "google-auth library nai. Colab-e thake, PC-te: "
            "pip install google-api-python-client google-auth. "
            "Na hole GSC theke CSV export diye --gsc-csv use koro.")
    creds = service_account.Credentials.from_service_account_file(
        credentials_path,
        scopes=["https://www.googleapis.com/auth/webmasters.readonly"])
    service = build("searchconsole", "v1", credentials=creds)
    end = datetime.now().date()
    start = end - timedelta(days=days)
    resp = service.searchanalytics().query(
        siteUrl=property_url,
        body={"startDate": str(start), "endDate": str(end),
              "dimensions": ["query", "page"], "rowLimit": 5000}).execute()
    return [{"query": r["keys"][0], "page": r["keys"][1],
             "clicks": r["clicks"], "impressions": r["impressions"],
             "ctr": round(r["ctr"] * 100, 2),
             "position": round(r["position"], 1)}
            for r in resp.get("rows", [])]

# ------------------------------------------------------------------ PDF
def _pdf_escape(text):
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def make_pdf(path, title, lines):
    """Stdlib diye simple kintu sundor PDF report (kono library lage na)."""
    import textwrap
    wrapped = []
    for line in lines:
        line = line.encode("ascii", "ignore").decode()
        wrapped += textwrap.wrap(line, 92) or [""]
    per_page = 42
    chunks = [wrapped[i:i + per_page]
              for i in range(0, len(wrapped), per_page)] or [[]]
    objects = []

    def add(obj):
        objects.append(obj if isinstance(obj, bytes) else obj.encode())
        return len(objects)

    font = add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    font_b = add("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>")
    page_ids = []
    for idx, chunk in enumerate(chunks):
        stream = ["0.31 0.27 0.90 rg 0 762 612 80 re f",
                  "1 1 1 rg BT /F2 19 Tf 42 800 Td "
                  f"({_pdf_escape(title[:52])}) Tj ET",
                  "0.85 0.87 1 rg BT /F1 10.5 Tf 42 780 Td "
                  f"(Website Audit Toolkit - page {idx + 1}/{len(chunks)}) Tj ET",
                  "0.08 0.10 0.20 rg"]
        y = 728
        for line in chunk:
            bold = line.isupper() and len(line) > 4 or line.startswith("HEALTH")
            stream.append(f"BT /{'F2' if bold else 'F1'} 10.5 Tf 42 {y} Td "
                          f"({_pdf_escape(line)}) Tj ET")
            y -= 16
        data = "\n".join(stream).encode()
        content = add(b"<< /Length " + str(len(data)).encode() +
                      b" >>\nstream\n" + data + b"\nendstream")
        page_ids.append((content, idx))
    pages_id_placeholder = len(objects) + len(page_ids) + 1
    real_page_ids = []
    for content, _ in page_ids:
        real_page_ids.append(add(
            f"<< /Type /Page /Parent {pages_id_placeholder} 0 R "
            f"/MediaBox [0 0 612 842] /Contents {content} 0 R "
            f"/Resources << /Font << /F1 {font} 0 R /F2 {font_b} 0 R >> >> >>"))
    kids = " ".join(f"{i} 0 R" for i in real_page_ids)
    pages_id = add(f"<< /Type /Pages /Kids [{kids}] /Count {len(real_page_ids)} >>")
    assert pages_id == pages_id_placeholder
    catalog = add(f"<< /Type /Catalog /Pages {pages_id} 0 R >>")
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for i, obj in enumerate(objects, 1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n".encode() + obj + b"\nendobj\n"
    xref = len(out)
    out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    for off in offsets:
        out += f"{off:010d} 00000 n \n".encode()
    out += (f"trailer\n<< /Size {len(objects) + 1} /Root {catalog} 0 R >>\n"
            f"startxref\n{xref}\n%%EOF").encode()
    Path(path).write_bytes(bytes(out))


# ------------------------------------------------------------------ compare
def site_metrics(result):
    pages = result["pages"]
    n = max(len(pages), 1)
    ok = [p for p in pages if p["status"] == 200]
    return {
        "Health score": (result["score"], True),
        "Pages checked": (len(pages), True),
        "HTTP errors": (sum(1 for p in pages if p["status"] != 200), False),
        "Avg words/page": (sum(p["word_count"] for p in pages) // n, True),
        "Avg response (s)": (round(sum(p["response_sec"] for p in pages) / n, 2), False),
        "Broken internal links": (result["broken_internal"], False),
        "Broken external links": (result["broken_external"], False),
        "Orphan pages": (result["orphans"], False),
        "Similar content pairs": (result["sim_pairs"], False),
        "Cannibalization risk pairs": (result["cannib"], False),
        "Title/meta missing %": (round(100 * sum(
            1 for p in ok if not p["title"] or not p["_meta_desc"]) / max(len(ok), 1)), False),
        "Image alt missing %": (round(100 * sum(
            1 for p in ok if p["images_no_alt"]) / max(len(ok), 1)), False),
        "Schema missing %": (round(100 * sum(
            1 for p in ok if not p["schema_types"]) / max(len(ok), 1)), False),
        "Avg internal links/page": (round(
            sum(p["body_internal_links"] for p in pages) / n, 1), True),
        "Avg images/page": (round(sum(p["images"] for p in pages) / n, 1), True),
    }


def compare_report(a, b):
    ma, mb = site_metrics(a), site_metrics(b)
    rows, wins_a, wins_b = [], 0, 0
    for metric, (va, higher_better) in ma.items():
        vb = mb[metric][0]
        if va == vb:
            winner = "Draw"
        elif (va > vb) == higher_better:
            winner, wins_a = a["host"], wins_a + 1
        else:
            winner, wins_b = b["host"], wins_b + 1
        rows.append({"metric": metric, a["host"]: va, b["host"]: vb,
                     "winner": winner})
    stamp = datetime.now().strftime("%Y-%m-%d_%H%M")
    outdir = Path(__file__).parent / "reports" / \
        f"compare_{a['host'].replace('.', '-')}_vs_{b['host'].replace('.', '-')}_{stamp}"
    outdir.mkdir(parents=True, exist_ok=True)
    write_csv(outdir / "compare.csv", rows)

    verdict = (f"{a['host']} egiye ({wins_a}-{wins_b})" if wins_a > wins_b else
               f"{b['host']} egiye ({wins_b}-{wins_a})" if wins_b > wins_a
               else f"Draw ({wins_a}-{wins_b})")
    lines = [f"COMPETITOR COMPARE: {a['host']} vs {b['host']}",
             f"Date: {datetime.now():%Y-%m-%d %H:%M}",
             f"VERDICT: {verdict}",
             f"Health: {a['host']} {a['score']}/100 | {b['host']} {b['score']}/100",
             ""]
    for r in rows:
        lines.append(f"{r['metric']}: {a['host']}={r[a['host']]} | "
                     f"{b['host']}={r[b['host']]} | Winner: {r['winner']}")
    lines += ["", f"{a['host']} TOP FIX:"]
    lines += [f"  {r['issue']} ({r['pages_affected']} page)"
              for r in a["priority"][:5]]
    lines += ["", f"{b['host']} TOP FIX:"]
    lines += [f"  {r['issue']} ({r['pages_affected']} page)"
              for r in b["priority"][:5]]
    summary = "\n".join(lines)
    (outdir / "summary.txt").write_text(summary, encoding="utf-8")
    write_xlsx(outdir / "report.xlsx", [
        ("Compare", f"{a['host']} vs {b['host']} - {verdict}", rows),
        (a["host"][:31], f"{a['host']} top fix", a["priority"][:15]),
        (b["host"][:31], f"{b['host']} top fix", b["priority"][:15])])
    make_pdf(outdir / "report.pdf",
             f"Compare: {a['host']} vs {b['host']}", lines)

    def card(result, wins):
        return (f'<div class="site"><div class="host">{html.escape(result["host"])}</div>'
                f'<div class="big">{result["score"]}<span>/100</span></div>'
                f'<div class="muted">Health score · {wins} metric e egiye</div></div>')

    trs = "".join(
        f'<tr><td>{html.escape(r["metric"])}</td>'
        f'<td class="{"win" if r["winner"] == a["host"] else ""}">{r[a["host"]]}</td>'
        f'<td class="{"win" if r["winner"] == b["host"] else ""}">{r[b["host"]]}</td>'
        f'<td>{html.escape(r["winner"])}</td></tr>' for r in rows)
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Compare — {html.escape(a['host'])} vs {html.escape(b['host'])}</title>
<script>(function(){{try{{var t=localStorage.getItem('audit-report-theme');
if(!t)t=matchMedia('(prefers-color-scheme: light)').matches?'light':'dark';
document.documentElement.dataset.theme=t;}}catch(e){{}}}})();</script>
<style>
:root{{--bg:#0b1020;--card:#141a33;--line:#232c52;--line2:#1c2447;
--text:#e8ecf6;--muted:#9aa6c7;--link:#93c5fd;--win:#6ee7b7}}
html[data-theme="light"]{{--bg:#f4f6fb;--card:#fff;--line:#dbe2f2;
--line2:#e6ebf7;--text:#17203a;--muted:#5b6a8c;--link:#1d4ed8;--win:#047857}}
*{{box-sizing:border-box}}html,body{{max-width:100%;overflow-x:hidden}}
body{{margin:0;font-family:'Segoe UI',system-ui,sans-serif;background:var(--bg);color:var(--text)}}
.theme-btn{{position:fixed;top:14px;right:14px;z-index:10;background:var(--card);
color:var(--text);border:1px solid var(--line);border-radius:999px;
padding:8px 14px;font:inherit;font-weight:700;cursor:pointer}}
.tbl-wrap{{overflow-x:auto;max-width:100%}}
@media(max-width:640px){{.sites{{grid-template-columns:1fr!important}}
.hero h1{{font-size:23px!important;overflow-wrap:anywhere}}
.wrap{{padding:18px 12px 44px!important}}table{{min-width:520px}}}}
@media print{{.theme-btn{{display:none}}body{{background:#fff;color:#111}}}}
.wrap{{max-width:1000px;margin:0 auto;padding:28px 20px 60px}}
.hero{{background:linear-gradient(135deg,#4f46e5,#7c3aed 55%,#0ea5e9);border-radius:24px;padding:34px;text-align:center;box-shadow:0 24px 60px rgba(79,70,229,.35)}}
.hero h1{{margin:0 0 8px;font-size:30px}}.verdict{{font-size:19px;font-weight:700}}
.sites{{display:grid;grid-template-columns:1fr 1fr;gap:18px;margin:22px 0}}
.site{{background:var(--card);border:1px solid var(--line);border-radius:20px;padding:26px;text-align:center}}
.host{{font-size:17px;font-weight:700;color:var(--link);word-break:break-all}}
.big{{font-size:58px;font-weight:800;margin:8px 0}}.big span{{font-size:20px;color:var(--muted)}}
.muted{{color:var(--muted);font-size:13px}}
.panel{{background:var(--card);border:1px solid var(--line);border-radius:20px;padding:24px}}
table{{border-collapse:collapse;width:100%;font-size:14.5px}}
th{{text-align:left;color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:1px;padding:10px;border-bottom:1px solid var(--line)}}
td{{padding:12px 10px;border-bottom:1px solid var(--line2)}}
td.win{{color:var(--win);font-weight:800}}
</style></head><body>
<button class="theme-btn" id="themeBtn" onclick="toggleTheme()"></button>
<div class="wrap">
<div class="hero"><h1>{html.escape(a['host'])} vs {html.escape(b['host'])}</h1>
<div class="verdict">{html.escape(verdict)}</div>
<div class="muted" style="color:#dbe4ff">{datetime.now():%d %B %Y, %H:%M}</div></div>
<div class="sites">{card(a, wins_a)}{card(b, wins_b)}</div>
<div class="panel"><div class="tbl-wrap"><table>
<tr><th>Metric</th><th>{html.escape(a['host'])}</th><th>{html.escape(b['host'])}</th><th>Winner</th></tr>
{trs}</table></div></div>
</div><script>
function themeLabel(){{document.getElementById('themeBtn').textContent=
document.documentElement.dataset.theme==='light'?'🌙 Night':'☀️ Day';}}
function toggleTheme(){{var t=document.documentElement.dataset.theme==='light'?'dark':'light';
document.documentElement.dataset.theme=t;
try{{localStorage.setItem('audit-report-theme',t);}}catch(e){{}}themeLabel();}}
themeLabel();
</script></body></html>"""
    (outdir / "report.html").write_text(doc, encoding="utf-8")
    print("\n" + "=" * 60)
    print(summary)
    print(f"\nCompare report folder: {outdir}")
    return outdir


def main():
    ap = argparse.ArgumentParser(
        description="Technical + SEO audit (read-only, jekono website)")
    ap.add_argument("--site", help="jemon https://shoematch.io")
    ap.add_argument("--compare", help="competitor website, pasapasi tulona hobe")
    ap.add_argument("--url", help="sudhu ekta page check")
    ap.add_argument("--limit", type=int, default=0,
                    help="koyta page (0 = unlimited, sob page)")
    ap.add_argument("--delay", type=float, default=0.3,
                    help="sequential mode-e page-er majhe biroti "
                         "(parallel mode-e lage na)")
    ap.add_argument("--workers", type=int, default=8,
                    help="eksathe koyta page crawl hobe (default 8; "
                         "1 = ager sequential). Beshi dile site-e "
                         "chap barbe, 8-i nirapod")
    ap.add_argument("--gentle", action="store_true",
                    help="dhiro/protected site-er jonno gentle mode: "
                         "3 worker, 0.7s delay, lomba retry backoff. "
                         "Auto-detect-o ache: prothom wave-e >20% "
                         "202/403/429/503 hole nijei chalu hoy")
    ap.add_argument("--keywords", help="keyword CSV, coverage check er jonno")
    ap.add_argument("--skip-images", action="store_true")
    ap.add_argument("--skip-external", action="store_true")
    ap.add_argument("--skip-broken", action="store_true")
    ap.add_argument("--pagespeed", action="store_true",
                    help="PageSpeed/Core Web Vitals check (Phase 3)")
    ap.add_argument("--psi-key", help="PageSpeed API key (free, GSC_SETUP.md)")
    ap.add_argument("--psi-pages", type=int, default=5,
                    help="koyta page PageSpeed test hobe")
    ap.add_argument("--gsc-csv", help="GSC export CSV file ba folder")
    ap.add_argument("--gsc-api", help="GSC property, jemon sc-domain:shoematch.io")
    ap.add_argument("--gsc-credentials", help="service account JSON path")
    ap.add_argument("--history",
                    help="ager audit-er history_snapshot.json file ba "
                         "folder (na dile reports/history theke nije khujbe)")
    ap.add_argument("--ignore",
                    help="ignore.txt file: match kora issue error "
                         "count/score theke bad (ignore.sample.txt dekho)")
    ap.add_argument("--chunk-size", type=int, default=0,
                    help="boro site-er jonno: proti chunk-e koyta page "
                         "crawl kore save hobe (jemon 500). 0 = ekbare "
                         "sob (ager moto). Sheshe sob chunk miliye ekta "
                         "report hobe")
    ap.add_argument("--resume",
                    help="theme jawa chunk audit-er folder "
                         "(reports/<host>_chunks_...): save kora chunk "
                         "skip kore baki theke continue hobe")
    args = ap.parse_args()
    if not args.site and not args.url and not args.resume:
        print("WEBSITE AUDIT TOOL - jekono website er link din,")
        print("eke eke sob audit kore final result diye dibo.\n")
        try:
            link = input("Website link (jemon shoematch.io): ").strip()
            rival = input("Competitor link (na thakle Enter): ").strip()
            limit_in = input("Koyta page? (Enter = sob/unlimited): ").strip()
        except EOFError:
            link, rival, limit_in = "", "", ""
        if not link:
            ap.print_help()
            return 1
        args.site, args.compare = link, rival or None
        if limit_in.isdigit():
            args.limit = int(limit_in)

    result_a = run_audit(args)
    if result_a is None:
        return 1
    if args.compare:
        print(f"\n{'#' * 60}\n# COMPETITOR AUDIT: {args.compare}\n{'#' * 60}")
        import copy
        args_b = copy.copy(args)
        args_b.site, args_b.compare, args_b.url = args.compare, None, None
        args_b.resume = None
        result_b = run_audit(args_b)
        if result_b is None:
            return 1
        compare_report(result_a, result_b)
    return 0


if __name__ == "__main__":
    sys.exit(main())
