"""Website Audit — Vercel-only Python function (no Render backend).

POST /api/audit  {site, competitor, limit, pagespeed, psi_key,
                  theme_ignore, history_snapshot, ignore_rules}
Streams NDJSON: {"log": "..."} lines while the audit runs, then one
final {"done": true, health, summary, report_html, history_snapshot,
zip_base64, sizes} line (or {"done": false, "error": ...}).

Vercel Hobby functions max out at 300s (vercel.json maxDuration).
The filesystem is read-only except /tmp, and audit_engine.py writes
reports/ next to itself — so the engine is copied into a fresh /tmp
workdir per request and run there as a subprocess.
The PageSpeed key is passed per-request, scrubbed from logs, never stored.
"""
import base64
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import urlparse

# Imported so Vercel's Python bundler includes the engine file in the
# function bundle (subprocess path references alone may not be traced).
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


def run_audit(req, emit):
    """Run the engine, calling emit(dict) for each NDJSON line."""
    site = clean_url(req.get("site"))
    competitor = clean_url(req["competitor"]) if req.get("competitor") else None
    limit = int(req.get("limit") or 0)
    psi_key = (req.get("psi_key") or "").strip()

    workdir = Path(tempfile.mkdtemp(prefix="audit-", dir="/tmp"))
    try:
        engine = workdir / "audit_engine.py"
        shutil.copyfile(ENGINE_SRC, engine)

        cmd = [sys.executable, "-u", str(engine), "--site", site]
        if competitor:
            cmd += ["--compare", competitor]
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
            ignore_file.write_text("\n".join(ignore_lines) + "\n", encoding="utf-8")
            cmd += ["--ignore", str(ignore_file)]

        if req.get("history_snapshot"):
            history_file = workdir / "history_snapshot_prev.json"
            history_file.write_text(json.dumps(req["history_snapshot"]),
                                    encoding="utf-8")
            cmd += ["--history", str(history_file)]

        started = time.time()
        proc = subprocess.Popen(cmd, cwd=workdir, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)
        for line in proc.stdout:
            line = line.rstrip()
            if psi_key and psi_key in line:
                line = line.replace(psi_key, "***")
            emit({"log": line})
        proc.wait()
        elapsed = round(time.time() - started, 1)

        reports_root = workdir / "reports"
        candidates = []
        if reports_root.exists():
            candidates = [p for p in reports_root.glob("*")
                          if p.is_dir() and p.name != "history"]
        if proc.returncode != 0 or not candidates:
            emit({"done": False,
                  "error": "Audit shesh hoyni, uporer log dekho",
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
        history_file = report_dir / "history_snapshot.json"
        history_snapshot = None
        if history_file.exists():
            try:
                history_snapshot = json.loads(
                    history_file.read_text(encoding="utf-8"))
            except Exception:
                history_snapshot = None

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for f in sorted(report_dir.iterdir()):
                if f.is_file():
                    zf.write(f, arcname=f.name)
        zip_bytes = buf.getvalue()
        zip_b64 = base64.b64encode(zip_bytes).decode("ascii")

        final = {
            "done": True,
            "health": health,
            "summary": summary,
            "history_snapshot": history_snapshot,
            "zip_base64": zip_b64,
            "elapsed_s": elapsed,
            "sizes": {"report_html": len(report_html.encode("utf-8")),
                      "zip": len(zip_bytes)},
        }
        # Inline HTML only if the whole final line stays under the cap;
        # otherwise the frontend extracts report.html from the zip.
        if len(report_html.encode("utf-8")) + len(zip_b64) \
                + len(summary.encode("utf-8")) <= MAX_FINAL_BYTES:
            final["report_html"] = report_html
        else:
            final["report_html"] = None
        emit(final)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"ok": True, "service": "website-audit-vercel-only",
                           "max_duration_s": 300}).encode("utf-8")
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
            emit({"done": False, "error": f"Server error: {exc}"})

    def log_message(self, *args):  # keep function logs clean
        pass
