"""Website Audit — Vercel-only Python function (no Render backend).

POST /api/audit, NDJSON stream {"log": ...} lines, then one final
{"done": true, ...} (or {"done": false, "error": ...}).

Modes (req["mode"], default = single-shot, unchanged behaviour):
  (none)       {site, competitor, limit, pagespeed, psi_key,
                theme_ignore, history_snapshot, ignore_rules}
               -> final {health, summary, report_html, history_snapshot,
                  zip_base64, xlsx_base64, sizes}
                  (report_html / xlsx_base64 inline only while the
                  final line stays under the size cap; otherwise the
                  dashboard extracts them from zip_base64)
  "plan"       {site, limit}
               -> {site, host, urls, total, sitemap_urls, robots_issues,
                  ai_bots, source}   (sitemap list; browser decides
                  single-shot vs chunked from total)
  "crawl_chunk"{site, urls[], budget_s?, accept_gzip?,
                workers?, delay?, gentle?}
               -> {records | records_gzip_b64, remaining_urls,
                  done_count, elapsed_s, retries, recovered,
                  block_stats{blocked,total,rate}}
               Gentle mode: workers<=3, delay>=0.7s/request, lomba
               retry backoff (engine). Browser block rate dekhe
               auto gentle chalu kore (202/403/429/503 >20%).
               Time-guarded: stops collecting after budget_s (default
               210, cap 240) and returns what finished + the rest, so a
               slow site can never eat the whole 300s function limit.
  "head_chunk" {urls[], budget_s?, workers?, delay?, gentle?}
               -> {results {url: [status, size, final]}, remaining_urls}
               Same time guard, for broken-link / image HEAD checks.
  "analyze"    {site, plan{urls,sitemap_urls,robots_issues,ai_bots},
                records | records_gzip_b64, head_results?,
                limit, pagespeed, psi_key, theme_ignore,
                history_snapshot, ignore_rules}
               -> same final payload as single-shot. Rebuilds the
               engine's chunk state in /tmp and runs engine --resume,
               so global analysis (orphan/similarity/hub/bridge) is
               computed once over ALL pages, identical to single-shot.
               head_results are fed to the engine via a cache file
               (AUDIT_HEAD_CACHE) so pre-checked URLs are not re-HEADed.

Vercel Hobby functions max out at 300s (vercel.json maxDuration).
The filesystem is read-only except /tmp, and audit_engine.py writes
reports/ next to itself — so the engine is copied into a fresh /tmp
workdir per request and run there as a subprocess.
The PageSpeed key is passed per-request, scrubbed from logs, never stored.
"""
import base64
import gzip
import io
import json
import os
import re
import shutil
import queue
import subprocess
import sys
import threading
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlparse
import xml.etree.ElementTree as ET

# Imported so Vercel's Python bundler includes the engine file in the
# function bundle (subprocess path references alone may not be traced).
# Also used directly for plan / crawl_chunk / head_chunk.
try:
    from . import audit_engine  # noqa: F401  (package-style, local tests)
except Exception:  # Vercel loads api/audit.py as a top-level module
    try:
        import audit_engine  # noqa: F401
    except Exception:
        audit_engine = None

ENGINE_SRC = Path(__file__).parent / "audit_engine.py"
# Keep the final NDJSON line safely under Vercel's ~4.5MB response cap.
MAX_FINAL_BYTES = 3_800_000
WORKERS = 8
DEFAULT_BUDGET_S = 210
MAX_BUDGET_S = 240


def clean_url(raw):
    url = (raw or "").strip()
    if not url:
        raise ValueError("Website link dao")
    if "://" not in url:
        url = "https://" + url
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("Shudhu http/https website link cholbe")
    return url


BLOCKED_STATUSES = {202, 403, 429, 503}


def _gentle_params(req):
    """(workers, delay, gentle) request theke, safe range-e clamp.
    Gentle hole workers max 3, delay min 0.7s. Engine global gentle
    flag-o set kore (retry backoff-er jonno); warm instance-e porer
    request abar nijer flag set kore, tai leak hoy na."""
    gentle = bool(req.get("gentle"))
    try:
        workers = int(req.get("workers") or WORKERS)
    except (TypeError, ValueError):
        workers = WORKERS
    try:
        delay = float(req.get("delay") or 0)
    except (TypeError, ValueError):
        delay = 0.0
    workers = max(1, min(workers, WORKERS))
    delay = max(0.0, min(delay, 2.0))
    if gentle:
        workers = min(workers, 3)
        delay = max(delay, 0.7)
    if audit_engine is not None:
        audit_engine.set_gentle(gentle)
    return workers, delay, gentle


def _block_stats(statuses):
    total = len(statuses)
    blocked = sum(1 for st in statuses if st in BLOCKED_STATUSES)
    return {"blocked": blocked, "total": total,
            "rate": round(blocked / total, 3) if total else 0}


def _budget(req):
    try:
        b = float(req.get("budget_s") or DEFAULT_BUDGET_S)
    except (TypeError, ValueError):
        b = DEFAULT_BUDGET_S
    return max(5.0, min(b, MAX_BUDGET_S))


def _pack_records(records, accept_gzip):
    """Records -> response fields. gzip+base64 is ~5x smaller (page
    _text dominates); plain list when the browser cannot gunzip."""
    raw = json.dumps(records, ensure_ascii=False).encode("utf-8")
    if accept_gzip:
        gz = gzip.compress(raw)
        return {"records_gzip_b64": base64.b64encode(gz).decode("ascii"),
                "records_bytes": len(raw), "records_gzip_bytes": len(gz)}
    return {"records": records, "records_bytes": len(raw),
            "records_gzip_bytes": None}


def _unpack_records(req):
    if req.get("records_gzip_b64"):
        raw = gzip.decompress(base64.b64decode(req["records_gzip_b64"]))
        return json.loads(raw.decode("utf-8"))
    return req.get("records") or []


# ------------------------------------------------------------------- plan
def _parse_sitemap_body(body):
    """(page_urls, sub_sitemap_urls, {url: lastmod}) one sitemap body."""
    root = ET.fromstring(body)
    is_index = root.tag.rsplit("}", 1)[-1] == "sitemapindex"
    pages, subs, lastmod = [], [], {}
    for entry in root:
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
            subs.append(loc)
        elif not re.search(r"\.(jpg|jpeg|png|webp|gif|svg|ico)$",
                           loc.split("?")[0], re.I):
            pages.append(loc)
            if mod:
                lastmod[loc] = mod
    return pages, subs, lastmod


def _fallback_sitemap(site, robots):
    """Engine get_sitemap follows robots.txt exactly; some sites declare
    an http:// sitemap that bot-protection 202s while the https:// twin
    works (colorofshoes.com, 2026-12-22). Retry https-upgraded and
    common sitemap paths before giving up to crawl-discover."""
    host = urlparse(site).netloc.lower()
    base = f"https://{host}"
    candidates = []
    for line in (robots or "").splitlines():
        if line.lower().startswith("sitemap:"):
            declared = line.split(":", 1)[1].strip()
            candidates.append("https://" + declared.split("://", 1)[-1]
                              if "://" in declared else declared)
    candidates += [base + p for p in (
        "/sitemap_index.xml", "/sitemap.xml", "/post-sitemap.xml",
        "/page-sitemap.xml", "/wp-sitemap.xml")]
    # Bot-protection (sgcaptcha 202) is intermittent on some sites:
    # retry the whole candidate set a few rounds with pauses.
    seen, queue, urls, lastmod = set(), list(dict.fromkeys(candidates)), [], {}
    attempts = {}
    while queue and len(seen) < 60:
        sm = queue.pop(0)
        attempts[sm] = attempts.get(sm, 0) + 1
        status, _, _, body, _, _, _ = audit_engine.fetch(sm)
        if status != 200 or not body:
            if attempts[sm] < 3:
                time.sleep(4)
                queue.append(sm)
            continue
        if sm in seen:
            continue
        seen.add(sm)
        try:
            pages, subs, mods = _parse_sitemap_body(body)
        except ET.ParseError:
            continue
        urls += pages
        lastmod.update(mods)
        for sub in subs:  # https-upgrade sub-sitemaps too
            queue.append("https://" + sub.split("://", 1)[-1]
                         if "://" in sub else sub)
    return list(dict.fromkeys(urls)), lastmod


def plan_site(req, emit):
    site = clean_url(req.get("site")).rstrip("/")
    limit = int(req.get("limit") or 0)
    emit({"log": f"[Step 1/6] Website khujchi: {site} (sitemap + robots.txt)"})
    sitemap_urls, lastmod, robots = audit_engine.get_sitemap(site)
    robots_issues, ai_bots = audit_engine.robots_analysis(robots)
    source = "sitemap"
    if len(sitemap_urls) < 2:
        emit({"log": "Sitemap prothom try-te pelam na, https/common "
                     "sitemap path diye abar khujchi..."})
        sitemap_urls, lastmod = _fallback_sitemap(site, robots)
        if len(sitemap_urls) >= 2:
            source = "sitemap-fallback"
    if len(sitemap_urls) < 2:
        emit({"log": "Sitemap nai/chhoto, homepage theke crawl kore "
                     "page khujchi..."})
        sitemap_urls = audit_engine.crawl_discover(
            site, max_pages=limit or 1000, workers=WORKERS)
        source = "crawl-discover"
    if not sitemap_urls:
        raise ValueError("Kono page pawa jayni. Link ta thik ache kina dekhen.")
    urls = sitemap_urls[:limit] if limit else sitemap_urls
    host = urlparse(urls[0]).netloc.lower()
    emit({"log": f"Sitemap e URL pelam: {len(sitemap_urls)} "
                 f"(audit hobe {len(urls)} page, source: {source})"})
    return {"done": True, "mode": "plan", "site": site, "host": host,
            "urls": urls, "total": len(urls),
            "sitemap_urls": sitemap_urls, "robots_issues": robots_issues,
            "ai_bots": ai_bots, "source": source,
            # lastmod: weak-bridge notun-post (<14 din) bad deyar jonno;
            # checkpoint-e plan soho save hoy, analyze manifest-e jay.
            "lastmod": {u: lastmod[u] for u in urls if u in lastmod}}


# ------------------------------------------------------------- crawl chunk
def crawl_chunk(req, emit):
    site = clean_url(req.get("site"))
    urls = [u for u in (req.get("urls") or []) if isinstance(u, str)]
    if not urls:
        raise ValueError("crawl_chunk: urls khali")
    host = urlparse(urls[0]).netloc.lower()
    budget = _budget(req)
    started = time.time()
    deadline = started + budget
    with audit_engine._RETRY_LOCK:
        audit_engine.RETRY_STATS.update(retries=0, recovered=0)
    workers, delay, gentle = _gentle_params(req)
    if gentle:
        emit({"log": "Gentle mode: dhire crawl cholche "
                     f"({workers} worker, {delay}s delay)"})
    def _one(u):
        if delay:
            time.sleep(delay)
        return audit_engine.audit_page(u, host)
    records_by_idx = {}
    ex = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = {ex.submit(_one, u): i for i, u in enumerate(urls)}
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
                i = futures[fut]
                try:
                    records_by_idx[i] = fut.result()
                except Exception as exc:  # audit_page rarely raises
                    records_by_idx[i] = {
                        "url": urls[i], "status": 0,
                        "issues": "FETCH FAILED", "error": str(exc),
                        "_internal": [], "_external": [], "_anchors": [],
                        "_images": [], "_text": "", "_headers": {}}
                p = records_by_idx[i]
                emit({"log": f"[{len(records_by_idx)}/{len(urls)}] "
                             f"{p.get('status')} {urls[i]}"})
    finally:
        # Do not wait for stragglers: their URLs go back as remaining and
        # are re-crawled next chunk. In serverless the sandbox freezes
        # after the response anyway.
        ex.shutdown(wait=False, cancel_futures=True)
    records = [records_by_idx[i] for i in sorted(records_by_idx)]
    remaining = [u for i, u in enumerate(urls) if i not in records_by_idx]
    elapsed = round(time.time() - started, 1)
    emit({"log": f"Chunk crawl: {len(records)}/{len(urls)} page holo "
                 f"{elapsed}s-e, baki {len(remaining)}"})
    out = {"done": True, "mode": "crawl_chunk",
           "remaining_urls": remaining, "done_count": len(records),
           "elapsed_s": elapsed, "gentle": gentle,
           "block_stats": _block_stats([r.get("status") for r in records]),
           "retries": audit_engine.RETRY_STATS["retries"],
           "recovered": audit_engine.RETRY_STATS["recovered"]}
    out.update(_pack_records(records, bool(req.get("accept_gzip"))))
    return out


# -------------------------------------------------------------- head chunk
def head_chunk(req, emit):
    urls = [u for u in (req.get("urls") or []) if isinstance(u, str)]
    if not urls:
        return {"done": True, "mode": "head_chunk", "results": {},
                "remaining_urls": [], "elapsed_s": 0}
    budget = _budget(req)
    started = time.time()
    deadline = started + budget
    workers, delay, gentle = _gentle_params(req)
    def _one(u):
        if delay:
            time.sleep(delay)
        return audit_engine.head_info(u)
    results = {}
    ex = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = {ex.submit(_one, u): u for u in urls}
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
                    st, size, final = fut.result()
                except Exception:
                    st, size, final = 0, 0, u
                results[u] = [st, size, final]
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    remaining = [u for u in urls if u not in results]
    elapsed = round(time.time() - started, 1)
    emit({"log": f"HEAD check: {len(results)}/{len(urls)} URL holo "
                 f"{elapsed}s-e, baki {len(remaining)}"})
    return {"done": True, "mode": "head_chunk", "results": results,
            "remaining_urls": remaining, "elapsed_s": elapsed,
            "gentle": gentle,
            "block_stats": _block_stats([v[0] for v in results.values()])}


# ------------------------------------------------- shared report finalising
def _option_args(req, workdir):
    """CLI args + files for ignore/history/pagespeed options."""
    cmd, psi_key = [], (req.get("psi_key") or "").strip()
    limit = int(req.get("limit") or 0)
    if limit:
        cmd += ["--limit", str(limit)]
    if req.get("pagespeed"):
        cmd.append("--pagespeed")
        if psi_key:
            cmd += ["--psi-key", psi_key]
    ignore_lines = []
    if req.get("theme_ignore", True):
        ignore_lines.append(
            "all-pages: heading hierarchy* | Ghost theme byline H4, asol error na")
    if (req.get("ignore_rules") or "").strip():
        ignore_lines.append(req["ignore_rules"].strip())
    if ignore_lines:
        ignore_file = workdir / "ignore.txt"
        ignore_file.write_text("\n".join(ignore_lines) + "\n",
                               encoding="utf-8")
        cmd += ["--ignore", str(ignore_file)]
    if req.get("history_snapshot"):
        history_file = workdir / "history_snapshot_prev.json"
        history_file.write_text(json.dumps(req["history_snapshot"]),
                                encoding="utf-8")
        cmd += ["--history", str(history_file)]
    return cmd, psi_key


def _finalise_report(workdir, emit, elapsed):
    reports_root = workdir / "reports"
    candidates = []
    if reports_root.exists():
        candidates = [p for p in reports_root.glob("*")
                      if p.is_dir() and p.name != "history"
                      and "_chunks_" not in p.name]
    if not candidates:
        emit({"done": False, "error": "Audit shesh hoyni, uporer log dekho",
              "elapsed_s": elapsed})
        return
    report_dir = max(candidates, key=lambda p: p.stat().st_mtime)
    summary_file = report_dir / "summary.txt"
    summary = summary_file.read_text(encoding="utf-8") \
        if summary_file.exists() else ""
    m = re.search(r"HEALTH SCORE:\s*(\d+)", summary)
    health = int(m.group(1)) if m else None
    html_file = report_dir / "report.html"
    report_html = html_file.read_text(encoding="utf-8") \
        if html_file.exists() else ""
    history_snapshot = None
    history_file = report_dir / "history_snapshot.json"
    if history_file.exists():
        try:
            history_snapshot = json.loads(
                history_file.read_text(encoding="utf-8"))
        except Exception:
            history_snapshot = None
    xlsx_file = report_dir / "report.xlsx"
    xlsx_bytes = xlsx_file.read_bytes() if xlsx_file.exists() else b""
    xlsx_b64 = base64.b64encode(xlsx_bytes).decode("ascii") \
        if xlsx_bytes else None
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for f in sorted(report_dir.iterdir()):
            if f.is_file():
                zf.write(f, arcname=f.name)
    zip_bytes = buf.getvalue()
    zip_b64 = base64.b64encode(zip_bytes).decode("ascii")
    final = {"done": True, "health": health, "summary": summary,
             "history_snapshot": history_snapshot, "zip_base64": zip_b64,
             "elapsed_s": elapsed,
             "sizes": {"report_html": len(report_html.encode("utf-8")),
                       "zip": len(zip_bytes),
                       "xlsx": len(xlsx_bytes)}}
    # Inline HTML + Excel only if the whole final line stays under
    # the cap; the zip is essential, HTML/Excel can be extracted
    # from it by the frontend. Excel (small) wins over HTML (big)
    # when only one of them fits.
    base = len(zip_b64) + len(summary.encode("utf-8"))
    html_len = len(report_html.encode("utf-8"))
    xlsx_len = len(xlsx_b64) if xlsx_b64 else 0
    if base + html_len + xlsx_len <= MAX_FINAL_BYTES:
        final["report_html"] = report_html
        final["xlsx_base64"] = xlsx_b64
    elif xlsx_b64 and base + xlsx_len <= MAX_FINAL_BYTES:
        final["report_html"] = None
        final["xlsx_base64"] = xlsx_b64
    elif base + html_len <= MAX_FINAL_BYTES:
        final["report_html"] = report_html
        final["xlsx_base64"] = None
    else:
        final["report_html"] = None
        final["xlsx_base64"] = None
    emit(final)


def _run_engine(cmd, workdir, emit, psi_key, env_extra=None,
                timeout_s=None):
    """Run engine subprocess, streaming log lines. Returns (rc, elapsed)."""
    started = time.time()
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    proc = subprocess.Popen(cmd, cwd=workdir, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, env=env)
    # Reader thread + deadline: checking the clock only between stdout
    # lines never fires while the engine is stuck in a silent HEAD
    # phase, so the old guard could not stop the 300s platform kill.
    lines_q = queue.Queue()

    def _reader():
        try:
            for line in proc.stdout:
                lines_q.put(line.rstrip())
        except Exception:
            pass
        lines_q.put(None)

    threading.Thread(target=_reader, daemon=True).start()
    deadline = started + timeout_s if timeout_s else None
    timed_out = False
    try:
        while True:
            wait_s = 5.0
            if deadline:
                wait_s = min(wait_s, max(0.1, deadline - time.time()))
            try:
                line = lines_q.get(timeout=wait_s)
            except queue.Empty:
                line = ""
                if deadline and time.time() > deadline:
                    timed_out = True
                    proc.kill()
                    emit({"log": "Analyze time budget sesh, engine "
                                 "thamano holo (checkpoint save ache)"})
                    break
                continue
            if line is None:
                break
            if psi_key and psi_key in line:
                line = line.replace(psi_key, "***")
            emit({"log": line})
        proc.wait(timeout=10)
    except Exception:
        proc.kill()
        raise
    if timed_out:
        return -9, round(time.time() - started, 1)
    return proc.returncode, round(time.time() - started, 1)



def _head_norm(u):
    """Mirror engine _head_norm: scheme/trailing-slash insensitive."""
    p = urlparse(u or "")
    return (p.netloc.lower() + (p.path.rstrip("/") or "/") +
            (("?" + p.query) if p.query else ""))


def required_head_urls(records):
    """Exact set engine analyze will HEAD-check: internal targets not
    known-200 + all external + all image srcs. Server-side derivation
    so a stale/partial browser head queue can never strand analyze in
    an unbounded live HEAD loop (colorofshoes 2026-12-22)."""
    known_ok = {audit_engine.norm_url(r["url"]) for r in records
                if r.get("status") == 200 and r.get("url")}
    required = []
    seen = set()
    for r in records:
        for t in r.get("_internal") or []:
            if audit_engine.norm_url(t) not in known_ok and t not in seen:
                seen.add(t); required.append(t)
        for t in r.get("_external") or []:
            if t not in seen:
                seen.add(t); required.append(t)
        for img in r.get("_images") or []:
            src = img.get("src")
            if src and src not in seen:
                seen.add(src); required.append(src)
    return required

# ----------------------------------------------------------------- analyze
def analyze(req, emit):
    """Combine: rebuild engine chunk state from browser-held records and
    run engine --resume. Global analysis runs once over all pages."""
    site = clean_url(req.get("site")).rstrip("/")
    plan = req.get("plan") or {}
    urls = plan.get("urls") or []
    records = _unpack_records(req)
    if not urls or not records:
        raise ValueError("analyze: plan/records nai")
    by_url = {}
    for r in records:
        if isinstance(r, dict) and r.get("url"):
            by_url[r["url"]] = r
    missing = [u for u in urls if u not in by_url]
    if missing:
        emit({"done": False, "mode": "analyze", "retryable": True,
              "error": f"analyze: {len(missing)} page-er record ekhono "
                       "ashe ni, crawl baki ache",
              "missing_count": len(missing)})
        return
    ordered = [by_url[u] for u in urls]
    host = urlparse(urls[0]).netloc.lower()
    chunk_size = 100
    workdir = Path(tempfile.mkdtemp(prefix="audit-", dir="/tmp"))
    try:
        engine = workdir / "audit_engine.py"
        shutil.copyfile(ENGINE_SRC, engine)
        chunk_dir = workdir / "chunks"
        chunk_dir.mkdir()
        manifest = {"site": site, "host": host, "urls": urls,
                    "sitemap_urls": plan.get("sitemap_urls") or urls,
                    "lastmod": plan.get("lastmod") or {},
                    "robots_issues": plan.get("robots_issues") or [],
                    "ai_bots": plan.get("ai_bots") or [],
                    "chunk_size": chunk_size}
        (chunk_dir / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
        for idx in range(0, len(ordered), chunk_size):
            part = ordered[idx:idx + chunk_size]
            data = json.dumps({"pages": part},
                              ensure_ascii=False).encode("utf-8")
            path = chunk_dir / f"chunk_{idx // chunk_size + 1:03d}.json.gz"
            with gzip.open(path, "wb") as f:
                f.write(data)
        head_results = req.get("head_results") or {}
        # Self-heal: if the browser head queue missed URLs the engine
        # will check, ask for exactly those instead of live-HEADing
        # them unbounded inside analyze (the 2026-12-22 loop). Old
        # checkpoints resume fine: missing is derived from records.
        required = required_head_urls(ordered)
        have_norm = {_head_norm(u) for u in head_results}
        missing_head = [u for u in required
                        if u not in head_results
                        and _head_norm(u) not in have_norm]
        if missing_head and not req.get("allow_partial_head"):
            emit({"log": f"HEAD check baki: {len(missing_head)} URL "
                         "age check hoyni, ogulo chunk-e check kore "
                         "tarpor analysis hobe"})
            emit({"done": False, "mode": "analyze", "retryable": True,
                  "missing_head_urls": missing_head[:2000],
                  "missing_head_count": len(missing_head),
                  "error": "HEAD check baki ache, auto complete hobe"})
            return
        cmd = [sys.executable, "-u", str(engine), "--resume",
               str(chunk_dir), "--chunk-size", str(chunk_size)]
        if req.get("reduced_checks"):
            cmd += ["--skip-external", "--skip-images"]
            emit({"log": "Reduced mode: external/chobi check skip, "
                         "baki analysis puro hobe"})
        opt_cmd, psi_key = _option_args(req, workdir)
        cmd += opt_cmd
        # Hard HEAD budget inside analyze: worst case partial, never
        # a platform timeout loop.
        env_extra = {"AUDIT_HEAD_BUDGET_S": "120"}
        if req.get("gentle"):
            env_extra["AUDIT_GENTLE"] = "1"
        if head_results:
            cache_file = workdir / "head_cache.json"
            cache_file.write_text(json.dumps(head_results),
                                  encoding="utf-8")
            env_extra["AUDIT_HEAD_CACHE"] = str(cache_file)
            emit({"log": f"HEAD cache: {len(head_results)} URL agei check "
                         "kora, analyze-e abar check hobe na"})
        emit({"log": f"[Step 5/6] Combine: {len(ordered)} page miliye "
                     "global analysis cholche..."})
        rc, elapsed = _run_engine(cmd, workdir, emit, psi_key,
                                  env_extra=env_extra, timeout_s=240)
        if rc != 0:
            emit({"done": False, "mode": "analyze", "retryable": True,
                  "analyze_timeout": rc == -9,
                  "error": "Analyze shesh hoyni, checkpoint theke abar "
                           "try hobe", "elapsed_s": elapsed})
            return
        _finalise_report(workdir, emit, elapsed)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


# -------------------------------------------------------------- single-shot
def run_audit(req, emit):
    """Mode dispatch; no mode = original single-shot audit."""
    mode = req.get("mode")
    if mode == "plan":
        emit(plan_site(req, emit))
        return
    if mode == "crawl_chunk":
        emit(crawl_chunk(req, emit))
        return
    if mode == "head_chunk":
        emit(head_chunk(req, emit))
        return
    if mode == "analyze":
        analyze(req, emit)
        return

    site = clean_url(req.get("site"))
    competitor = clean_url(req["competitor"]) if req.get("competitor") else None
    workdir = Path(tempfile.mkdtemp(prefix="audit-", dir="/tmp"))
    try:
        engine = workdir / "audit_engine.py"
        shutil.copyfile(ENGINE_SRC, engine)
        cmd = [sys.executable, "-u", str(engine), "--site", site]
        if req.get("gentle"):
            cmd.append("--gentle")
        if competitor:
            cmd += ["--compare", competitor]
        opt_cmd, psi_key = _option_args(req, workdir)
        cmd += opt_cmd
        rc, elapsed = _run_engine(cmd, workdir, emit, psi_key,
                                  timeout_s=270)
        if rc != 0:
            emit({"done": False,
                  "error": "Audit shesh hoyni, uporer log dekho",
                  "elapsed_s": elapsed})
            return
        _finalise_report(workdir, emit, elapsed)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"ok": True, "service": "website-audit-vercel-only",
                           "max_duration_s": 300,
                           "modes": ["single", "plan", "crawl_chunk",
                                     "head_chunk", "analyze"]}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            req = None
        self.send_response(200 if req is not None else 400)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        def emit(obj):
            self.wfile.write((json.dumps(obj, ensure_ascii=False) + "\n")
                             .encode("utf-8"))
            self.wfile.flush()

        if req is None:
            emit({"done": False, "error": "Request body thik JSON na"})
            return
        try:
            run_audit(req, emit)
        except ValueError as exc:
            emit({"done": False, "error": str(exc)})
        except Exception as exc:  # noqa: BLE001
            emit({"done": False, "error": f"Server error: {exc}",
                  "retryable": True})

    def log_message(self, *args):  # keep function logs clean
        pass
