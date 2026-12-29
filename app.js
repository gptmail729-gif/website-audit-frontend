// Website Audit dashboard — Vercel-only (dashboard + Python function).
// POST /api/audit -> NDJSON stream {"log":...} ... {"done":true,...}
// Premium UI: elapsed timer, phase/progress from log lines, last-2
// audits in localStorage, in-browser snapshot compare.

"use strict";

/* ---------- pure helpers (node-testable) ---------- */

function formatElapsed(sec) {
  sec = Math.max(0, Math.floor(sec));
  const m = String(Math.floor(sec / 60)).padStart(2, "0");
  const s = String(sec % 60).padStart(2, "0");
  return m + ":" + s;
}

const PHASES = {
  1: { label: "Sitemap + robots খুঁজছি", base: 4 },
  2: { label: "Page audit চলছে", base: 12 },
  3: { label: "Broken link check চলছে", base: 68 },
  4: { label: "ছবি check চলছে", base: 78 },
  5: { label: "Internal linking + similarity analysis", base: 88 },
  6: { label: "Report তৈরি হচ্ছে", base: 96 },
};

// Parse one engine log line -> progress info (null fields = unknown).
// Engine lines: "[Step 2/6] Page audit: 242 page check korchi...",
// "Sitemap e URL pelam: 242", "[Chunk 2/5] ... mot 100/242 hoyeche",
// "[Step 3/6] Broken link check: 12 internal URL...", etc.
function parseProgressLine(line) {
  const out = { step: null, totalPages: null, donePages: null,
                phase: null, basePct: null };
  if (!line) return out;
  let m = line.match(/\[Step (\d)\/6\]/);
  if (m) {
    out.step = parseInt(m[1], 10);
    const p = PHASES[out.step];
    if (p) { out.phase = p.label; out.basePct = p.base; }
  }
  m = line.match(/Sitemap e URL pelam:\s*(\d+)/) ||
      line.match(/Crawl kore page pelam:\s*(\d+)/) ||
      line.match(/Page audit:\s*(\d+) page/);
  if (m) out.totalPages = parseInt(m[1], 10);
  m = line.match(/mot (\d+)\/(\d+) hoyeche/) ||
      line.match(/mot (\d+)\/(\d+)\)/);
  if (m) {
    out.donePages = parseInt(m[1], 10);
    out.totalPages = parseInt(m[2], 10);
    out.step = 2; out.phase = PHASES[2].label;
  }
  if (/FINAL RESULT/.test(line)) {
    out.step = 6; out.phase = PHASES[6].label; out.basePct = 98;
  }
  return out;
}

// Overall % from phase + elapsed. Step 2 (crawl) is the long part:
// estimate crawl duration at ~0.45s/page (242 pages ~60-110s live),
// creep from 12% to 66% across it. Chunk lines give exact fraction.
function estimateProgress(state, elapsedSec) {
  const { step, totalPages, donePages } = state;
  if (donePages != null && totalPages) {
    return Math.min(66, 12 + 54 * (donePages / totalPages));
  }
  if (!step) return Math.min(4, elapsedSec / 5);
  if (step === 2) {
    const expected = Math.max(12, (totalPages || 100) * 0.45);
    const frac = Math.min(1, elapsedSec / expected);
    return 12 + 54 * frac;
  }
  const base = (PHASES[step] || {}).base ?? 50;
  return Math.min(99, base + Math.min(6, elapsedSec / 30));
}

function estimateEtaSec(state, elapsedSec, pct) {
  if (pct < 8 || pct >= 99 || elapsedSec < 5) return null;
  const total = elapsedSec / (pct / 100);
  return Math.max(0, Math.round(total - elapsedSec));
}

// Slim a history snapshot for localStorage while keeping every field
// the engine --history compare needs (version/date/site/host/
// health_score/pages_checked/limit/section_counts/issues[key,...]).
function slimSnapshot(snap) {
  if (!snap || typeof snap !== "object") return null;
  return {
    version: snap.version ?? 1,
    date: snap.date || new Date().toISOString(),
    site: snap.site || "",
    host: snap.host || "",
    health_score: snap.health_score ?? null,
    pages_checked: snap.pages_checked ?? null,
    limit: snap.limit ?? 0,
    ignored_count: snap.ignored_count ?? 0,
    section_counts: snap.section_counts || {},
    issues: (snap.issues || []).map((r) => ({
      key: r.key, section: r.section, url: r.url,
      issue: String(r.issue || "").slice(0, 220),
    })),
  };
}

function parseFixQueueCount(summary) {
  const m = String(summary || "").match(/FIX QUEUE: mot (\d+) kaj/);
  return m ? parseInt(m[1], 10) : null;
}

/* ---------- audit library (left sidebar, pure helpers) ---------- */
// Every finished audit's HTML + Excel is kept in IndexedDB in this
// browser (max LIBRARY_MAX, oldest auto-removed). Pure list logic
// here so it can be unit-tested in node.
const LIBRARY_MAX = 10;

function sortLibrary(entries) {
  return [...(entries || [])].sort((a, b) =>
    String(b.date || "").localeCompare(String(a.date || "")) ||
    (b.id || 0) - (a.id || 0));
}
// Newest first, cap at max; returns what to keep and what to delete.
function capLibrary(entries, max) {
  const sorted = sortLibrary(entries);
  const lim = max || LIBRARY_MAX;
  return { kept: sorted.slice(0, lim), removed: sorted.slice(lim) };
}
function removeFromLibrary(entries, id) {
  return (entries || []).filter((e) => e.id !== id);
}
function libraryFileName(site, dateIso, ext) {
  let host = String(site || "audit");
  try { host = new URL(host).hostname; } catch { /* keep raw */ }
  host = host.replace(/[^a-z0-9.-]+/gi, "-").replace(/^-+|-+$/g, "")
         || "audit";
  const day = String(dateIso || "").slice(0, 10) || "audit";
  return host + "-" + day + "." + ext;
}
function formatBytes(n) {
  if (!n && n !== 0) return "";
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return Math.round(n / 1024) + " KB";
  return (n / (1024 * 1024)).toFixed(1) + " MB";
}

// Browser compare of two snapshots, same key logic as engine
// compare_history: new = in new not old, fixed = in old not new.
function compareSnapshots(oldSnap, newSnap) {
  const oldByKey = new Map((oldSnap.issues || []).map((r) => [r.key, r]));
  const newByKey = new Map((newSnap.issues || []).map((r) => [r.key, r]));
  const added = [...newByKey.values()].filter((r) => !oldByKey.has(r.key));
  const fixed = [...oldByKey.values()].filter((r) => !newByKey.has(r.key));
  const unchanged = [...newByKey.keys()].filter((k) => oldByKey.has(k)).length;
  const sortFn = (a, b) =>
    (a.section + a.url).localeCompare(b.section + b.url);
  added.sort(sortFn); fixed.sort(sortFn);
  const sections = {};
  const count = (snap) => {
    const c = {};
    for (const r of snap.issues || []) c[r.section] = (c[r.section] || 0) + 1;
    return c;
  };
  const oc = count(oldSnap), nc = count(newSnap);
  for (const s of new Set([...Object.keys(oc), ...Object.keys(nc)])) {
    sections[s] = { old: oc[s] || 0, new: nc[s] || 0,
                    delta: (nc[s] || 0) - (oc[s] || 0) };
  }
  const oh = oldSnap.health_score, nh = newSnap.health_score;
  return {
    healthOld: oh ?? null, healthNew: nh ?? null,
    healthDelta: (typeof oh === "number" && typeof nh === "number")
      ? nh - oh : null,
    added, fixed, unchanged, sections,
    oldDate: oldSnap.date || "", newDate: newSnap.date || "",
    oldSite: oldSnap.site || oldSnap.host || "",
    newSite: newSnap.site || newSnap.host || "",
    oldPages: oldSnap.pages_checked ?? null,
    newPages: newSnap.pages_checked ?? null,
  };
}


/* ---------- auto-chunk + checkpoint (pure, node-testable) ---------- */

const CHUNK_THRESHOLD = 200;   // page count above this -> chunked flow
const AUTO_RETRY_MAX = 6;      // consecutive auto-retries before banner

function shrinkChunkSize(size) {
  return Math.max(5, Math.floor((size || 60) / 2));
}

// Grow fast chunks, shrink slow ones; target ~75s per chunk request.
function adaptChunkSize(size, doneCount, elapsedSec, requested) {
  if (doneCount < requested) return shrinkChunkSize(size); // partial return
  if (elapsedSec < 25) return Math.min(100, Math.ceil(size * 1.5));
  if (elapsedSec > 150) return shrinkChunkSize(size);
  return size;
}

function retryDelaySec(failures) {
  return [3, 8, 20, 30, 30, 30][Math.min(failures - 1, 5)] || 30;
}
function shouldAutoRetry(failures) {
  return failures <= AUTO_RETRY_MAX;
}

/* Gentle mode: dhiro/protected site (202/403/429/503 beshi) hole
   kom worker + delay diye dhire crawl, jate server block na kore. */
const BLOCKED_STATUSES = [202, 403, 429, 503];
const GENTLE_PARAMS = { workers: 3, delay: 0.7, chunkSize: 30,
                        headBatch: 100 };
function blockStats(records) {
  const list = records || [];
  const blocked = list.filter((r) =>
    BLOCKED_STATUSES.includes(r.status)).length;
  return { blocked, total: list.length,
           rate: list.length ? blocked / list.length : 0 };
}
function shouldGentle(stats) {
  return !!stats && stats.total >= 10 && stats.rate > 0.20;
}
function gentleApiParams(job) {
  return job && job.gentle
    ? { gentle: true, workers: GENTLE_PARAMS.workers,
        delay: GENTLE_PARAMS.delay }
    : { gentle: false, workers: 8, delay: 0 };
}
function blockedUrls(job) {
  return (job.records || [])
    .filter((r) => BLOCKED_STATUSES.includes(r.status))
    .map((r) => r.url);
}
// Recheck result: shudhu recover howa (200) record bodlay; ekhono
// atka thakle ager record-i thake. Returns recovered count.
function applyRecheckResult(job, records) {
  const byUrl = new Map((job.records || []).map((r) => [r.url, r]));
  let recovered = 0;
  for (const r of records || []) {
    if (r && r.url && r.status === 200 && byUrl.has(r.url) &&
        BLOCKED_STATUSES.includes(byUrl.get(r.url).status)) {
      byUrl.set(r.url, r);
      recovered += 1;
    }
  }
  const order = job.plan ? job.plan.urls : [...byUrl.keys()];
  job.records = order.filter((u) => byUrl.has(u)).map((u) => byUrl.get(u));
  return recovered;
}
// Old checkpoint-e gentle/recheck field nao thakte pare: default bosao.
function ensureJobDefaults(job, options) {
  if (job.gentle === undefined) job.gentle = !!(options && options.gentle);
  if (job.recheckDone === undefined) job.recheckDone = false;
  if (!Array.isArray(job.recheckDoneUrls)) job.recheckDoneUrls = [];
  if (!job.chunkSize) job.chunkSize = job.gentle ? 30 : 60;
  if (!job.headBatch) job.headBatch = 250;
  if (!job.headResults) job.headResults = {};
  if (!Array.isArray(job.records)) job.records = [];
  return job;
}

function makeJob(site, plan, gentle) {
  return { site, plan: plan || null, records: [],
           chunkSize: gentle ? GENTLE_PARAMS.chunkSize : 60,
           headQueue: null, headResults: {}, headBatch: 250,
           gentle: !!gentle, recheckDone: false, recheckDoneUrls: [],
           done: false, resultSummary: null };
}
function makeCheckpoint(options, jobs, historySnapshot) {
  return { version: 1, created: new Date().toISOString(), options,
           jobs, jobIndex: 0, historySnapshot: historySnapshot || null };
}
function remainingUrls(job) {
  if (!job.plan) return [];
  const done = new Set((job.records || []).map((r) => r.url));
  return job.plan.urls.filter((u) => !done.has(u));
}
function applyCrawlResult(job, records) {
  const byUrl = new Map((job.records || []).map((r) => [r.url, r]));
  for (const r of records || []) if (r && r.url) byUrl.set(r.url, r);
  const order = job.plan ? job.plan.urls : [...byUrl.keys()];
  job.records = order.filter((u) => byUrl.has(u)).map((u) => byUrl.get(u));
  return job.records.length;
}
function normUrlClient(u) {
  try {
    const p = new URL(u);
    return p.protocol + "//" + p.host.toLowerCase() +
           (p.pathname.replace(/\/+$/, "") || "/");
  } catch { return u; }
}
// URLs the engine will HEAD-check in analyze: internal targets not
// already known-200, all external targets, all image srcs.
function deriveHeadQueue(records) {
  const knownOk = new Set(records.filter((r) => r.status === 200)
                                 .map((r) => normUrlClient(r.url)));
  const queue = new Set();
  for (const r of records) {
    for (const t of r._internal || []) {
      if (!knownOk.has(normUrlClient(t))) queue.add(t);
    }
    for (const t of r._external || []) queue.add(t);
    for (const img of r._images || []) if (img.src) queue.add(img.src);
  }
  return [...queue];
}
// Resume-safe: always union the saved queue with a fresh derivation
// from records, so URLs a stale queue missed still get HEAD-checked
// before analyze (old checkpoints keep working, format unchanged).
function mergeHeadQueue(savedQueue, records) {
  const merged = new Set(savedQueue || []);
  for (const u of deriveHeadQueue(records || [])) merged.add(u);
  return [...merged];
}
function checkpointSummary(cp) {
  const jobs = cp.jobs || [];
  const job = jobs[Math.min(cp.jobIndex || 0, jobs.length - 1)] || {};
  const total = job.plan ? job.plan.total : 0;
  const done = job.plan ? total - remainingUrls(job).length : 0;
  return { site: job.site || cp.options?.site || "", total, done,
           jobs: jobs.length, jobIndex: cp.jobIndex || 0 };
}

if (typeof module !== "undefined" && module.exports) {
  module.exports = { formatElapsed, parseProgressLine, estimateProgress,
    estimateEtaSec, slimSnapshot, parseFixQueueCount, compareSnapshots,
    CHUNK_THRESHOLD, AUTO_RETRY_MAX, shrinkChunkSize, adaptChunkSize,
    retryDelaySec, shouldAutoRetry, makeJob, makeCheckpoint,
    remainingUrls, applyCrawlResult, deriveHeadQueue,
    mergeHeadQueue, checkpointSummary,
    BLOCKED_STATUSES, GENTLE_PARAMS, blockStats, shouldGentle,
    gentleApiParams, blockedUrls, applyRecheckResult,
    ensureJobDefaults,
    LIBRARY_MAX, sortLibrary, capLibrary, removeFromLibrary,
    libraryFileName, formatBytes };
}

/* ---------- browser UI ---------- */
if (typeof document !== "undefined") {
  const $ = (id) => document.getElementById(id);
  const msg = (t) => { $("msg").textContent = t || ""; };

  /* ----- in-page confirm modal (native confirm dialog বাদ:
     browser automation ওটা auto-cancel করে, দেখতেও ভালো না) ----- */
  let confirmOpen = false;
  function showConfirm(opts) {
    const o = opts || {};
    return new Promise((resolve) => {
      if (confirmOpen) { resolve(false); return; }
      confirmOpen = true;
      const prevFocus = document.activeElement;
      const backdrop = document.createElement("div");
      backdrop.className = "modal-backdrop";
      const box = document.createElement("div");
      box.className = "modal-box glass";
      box.setAttribute("role", "alertdialog");
      box.setAttribute("aria-modal", "true");
      box.setAttribute("aria-labelledby", "modalTitle");
      box.setAttribute("aria-describedby", "modalText");
      const title = document.createElement("h2");
      title.id = "modalTitle";
      title.className = "modal-title";
      title.textContent = o.title || "নিশ্চিত তো?";
      const text = document.createElement("p");
      text.id = "modalText";
      text.className = "modal-text";
      text.textContent = o.message || "";
      const actions = document.createElement("div");
      actions.className = "modal-actions";
      const cancelBtn = document.createElement("button");
      cancelBtn.type = "button";
      cancelBtn.className = "modal-btn modal-cancel";
      cancelBtn.textContent = o.cancelText || "না, থাক";
      const okBtn = document.createElement("button");
      okBtn.type = "button";
      okBtn.className = "modal-btn " +
        (o.danger === false ? "modal-ok" : "modal-danger");
      okBtn.textContent = o.confirmText || "হ্যাঁ";
      actions.append(cancelBtn, okBtn);
      box.append(title, text, actions);
      backdrop.appendChild(box);
      document.body.appendChild(backdrop);
      document.body.classList.add("modal-open");
      let done = false;
      const finish = (val) => {
        if (done) return;
        done = true;
        confirmOpen = false;
        document.removeEventListener("keydown", onKey, true);
        backdrop.remove();
        document.body.classList.remove("modal-open");
        if (prevFocus && prevFocus.focus) prevFocus.focus();
        resolve(val);
      };
      const onKey = (ev) => {
        if (ev.key === "Escape") { ev.preventDefault(); finish(false); }
        else if (ev.key === "Tab") {
          // Focus modal-এর ভেতরেই রাখো (cancel <-> confirm)।
          ev.preventDefault();
          (document.activeElement === okBtn ? cancelBtn : okBtn).focus();
        }
      };
      document.addEventListener("keydown", onKey, true);
      backdrop.addEventListener("mousedown", (ev) => {
        if (ev.target === backdrop) finish(false);
      });
      cancelBtn.addEventListener("click", () => finish(false));
      okBtn.addEventListener("click", () => finish(true));
      // Default focus cancel-এ: ভুল করে Enter চাপলেও delete হবে না।
      cancelBtn.focus();
    });
  }
  const STORE_KEY = "websiteAuditLast2V1";
  let pendingHistory = null;   // stored snapshot chosen for next run
  let pendingLabel = "";

  async function checkBackend() {
    const pill = $("backendStatus");
    try {
      const r = await fetch("/api/audit",
        { signal: AbortSignal.timeout(15000) });
      if (!r.ok) throw new Error("status " + r.status);
      pill.textContent = "Audit engine চালু ✅ (Vercel, max ৫ মিনিট/audit)";
      pill.className = "status-pill ok";
    } catch {
      pill.textContent = "Engine check হয়নি — Audit চেপে দেখো";
      pill.className = "status-pill bad";
    }
  }
  checkBackend();

  /* ----- last-2 storage ----- */
  function loadStored() {
    try {
      const arr = JSON.parse(localStorage.getItem(STORE_KEY) || "[]");
      return Array.isArray(arr) ? arr.slice(0, 2) : [];
    } catch { return []; }
  }
  function saveStored(list) {
    // Quota-safe: shrink summary, then drop to 1 entry, before failing.
    const attempts = [
      list,
      list.map((e) => ({ ...e, summary: (e.summary || "").slice(0, 800) })),
      list.slice(0, 1),
    ];
    for (const a of attempts) {
      try {
        localStorage.setItem(STORE_KEY, JSON.stringify(a));
        return a;
      } catch { /* try smaller */ }
    }
    return null;
  }
  async function storeAudit(site, final, competitor, libraryOnly) {
    // One id/date shared by last-2 entry and library entry, so
    // deleting from the library also clears the last-2 card.
    const preset = { id: Date.now(), date: new Date().toISOString() };
    // Last-2 compare card keeps the main site only; the library
    // (below) saves every audit, competitor included.
    if (final.history_snapshot && !libraryOnly) {
      const entry = {
        id: preset.id,
        date: preset.date,
        site,
        health: final.health ?? null,
        fixQueue: parseFixQueueCount(final.summary),
        summary: (final.summary || "").slice(0, 6000),
        snapshot: slimSnapshot(final.history_snapshot),
      };
      const list = [entry, ...loadStored()].slice(0, 2);
      const saved = saveStored(list);
      if (!saved) {
        msg("Audit শেষ, কিন্তু browser storage ভরা বলে save হয়নি — " +
            "history file download করে রেখে দাও।");
      }
      renderStored();
    }
    // Left-sidebar library: HTML + Excel files in IndexedDB.
    await addToLibrary(site, final, competitor, preset);
  }
  function fmtDate(iso) {
    try {
      return new Date(iso).toLocaleString("bn-BD",
        { dateStyle: "medium", timeStyle: "short" });
    } catch { return iso || ""; }
  }
  function downloadJson(obj, name) {
    const a = document.createElement("a");
    a.href = URL.createObjectURL(new Blob(
      [JSON.stringify(obj, null, 2)], { type: "application/json" }));
    a.download = name;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 4000);
  }
  function esc(s) {
    return String(s ?? "").replace(/[&<>"']/g,
      (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;",
                '"': "&quot;", "'": "&#39;" }[c]));
  }

  function renderStored() {
    const list = loadStored();
    const box = $("storedList");
    if (!list.length) {
      box.innerHTML = '<div class="empty">এখনো কোনো audit save নেই — ' +
        "একটা audit চালালেই এখানে থাকবে।</div>";
    } else {
      box.innerHTML = list.map((e, i) => `
        <div class="stored-item">
          <div class="stored-top">
            <div><b>${esc(e.site)}</b><br>
              <span class="muted">${esc(fmtDate(e.date))}` +
              `${e.snapshot?.pages_checked ? " · " +
                e.snapshot.pages_checked + " page" : ""}` +
              `${e.fixQueue != null ? " · fix queue " + e.fixQueue : ""}</span></div>
            <div class="stored-health">${e.health ?? "–"}<small>/100</small></div>
          </div>
          <div class="stored-actions">
            <button data-act="use" data-i="${i}">পরের audit-এ compare-এ ব্যবহার</button>
            <button data-act="dl" data-i="${i}">⬇️ history file</button>
            <button data-act="del" data-i="${i}">মুছে ফেলো</button>
          </div>
        </div>`).join("");
    }
    // compare selects
    const opts = list.map((e, i) =>
      `<option value="${i}">${esc(fmtDate(e.date))} · ${esc(e.site)} · ` +
      `health ${e.health ?? "–"}</option>`).join("");
    $("compareOld").innerHTML =
      '<option value="">— save করা থেকে বাছো —</option>' + opts;
    $("compareNew").innerHTML =
      '<option value="">— save করা থেকে বাছো —</option>' + opts;
    if (list.length >= 2) { $("compareOld").value = "1"; $("compareNew").value = "0"; }
    else if (list.length === 1) { $("compareNew").value = "0"; }
  }

  $("storedList").addEventListener("click", (ev) => {
    const btn = ev.target.closest("button[data-act]");
    if (!btn) return;
    const list = loadStored();
    const entry = list[parseInt(btn.dataset.i, 10)];
    if (!entry) return;
    if (btn.dataset.act === "dl") {
      downloadJson(entry.snapshot, "history_snapshot.json");
    } else if (btn.dataset.act === "use") {
      pendingHistory = entry.snapshot;
      pendingLabel = fmtDate(entry.date) + " · " + entry.site;
      $("pendingHistoryText").textContent =
        "পরের audit-এ compare হবে এই history দিয়ে: " + pendingLabel;
      $("pendingHistory").hidden = false;
      window.scrollTo({ top: 0, behavior: "smooth" });
      msg("ঠিক আছে — এখন Audit চাপলেই আগেরটার সাথে compare হবে।");
    } else if (btn.dataset.act === "del") {
      list.splice(parseInt(btn.dataset.i, 10), 1);
      saveStored(list);
      renderStored();
    }
  });
  $("clearPending").addEventListener("click", () => {
    pendingHistory = null;
    $("pendingHistory").hidden = true;
  });
  renderStored();

  /* ----- audit library: left sidebar, HTML+Excel in IndexedDB ----- */
  const LIB_MIGRATED_KEY = "websiteAuditLibraryMigratedV1";
  let libraryEntries = [];
  let librarySelectedId = null;
  let librarySeq = 0;
  function libMsg(t) {
    const el = $("libraryMsg");
    if (el) el.textContent = t || "";
  }
  async function libLoadAll() {
    try {
      return sortLibrary(
        await idbOp("readonly", (st) => st.getAll(), "library") || []);
    } catch { return null; }
  }
  async function libPut(entry) {
    await idbOp("readwrite", (st) => st.put(entry), "library");
  }
  async function libDelete(id) {
    await idbOp("readwrite", (st) => st.delete(id), "library");
  }
  // Quota-safe save: full files -> HTML only -> meta only.
  async function libSaveEntry(entry) {
    const attempts = [
      entry,
      { ...entry, xlsx: null, xlsxSize: 0 },
      { ...entry, xlsx: null, xlsxSize: 0, html: null, htmlSize: 0 },
    ];
    let lastErr = null;
    for (const a of attempts) {
      try { await libPut(a); return a; } catch (e) { lastErr = e; }
    }
    throw lastErr || new Error("library save failed");
  }
  async function extractReportFiles(final) {
    let html = final.report_html || null;
    let xlsx = final.xlsx_base64
      ? b64ToBlob(final.xlsx_base64,
          "application/vnd.openxmlformats-officedocument" +
          ".spreadsheetml.sheet")
      : null;
    if ((!html || !xlsx) && final.zip_base64 && window.JSZip) {
      try {
        const zip = await JSZip.loadAsync(
          b64ToBlob(final.zip_base64, "application/zip"));
        if (!html) {
          const e = zip.file("report.html");
          if (e) html = await e.async("string");
        }
        if (!xlsx) {
          const e = zip.file("report.xlsx");
          if (e) xlsx = await e.async("blob");
        }
      } catch { /* files stay missing, meta still saved */ }
    }
    return { html, xlsx };
  }
  async function addToLibrary(site, final, competitor, preset) {
    const { html, xlsx } = await extractReportFiles(final);
    librarySeq += 1;
    let id = preset ? preset.id : Date.now();
    while (libraryEntries.some((e) => e.id === id)) id += 1;
    const entry = {
      id,
      date: preset ? preset.date : new Date().toISOString(),
      site,
      competitor: competitor || null,
      health: final.health ?? null,
      fixQueue: parseFixQueueCount(final.summary),
      pages: final.history_snapshot?.pages_checked ?? null,
      summary: (final.summary || "").slice(0, 6000),
      snapshot: final.history_snapshot
        ? slimSnapshot(final.history_snapshot) : null,
      html, xlsx,
      htmlSize: html ? new Blob([html]).size : 0,
      xlsxSize: xlsx ? xlsx.size : 0,
    };
    try {
      const saved = await libSaveEntry(entry);
      if (saved !== entry) {
        libMsg("⚠️ Browser storage-এ জায়গা কম — এই audit-এর " +
          (!saved.html ? "HTML+Excel file" : "Excel file") +
          " save হয়নি, শুধু তথ্য আছে। পুরনো audit মুছে জায়গা করো।");
      }
      const all = await libLoadAll();
      if (all) {
        const { kept, removed } = capLibrary(all, LIBRARY_MAX);
        for (const r of removed) {
          try { await libDelete(r.id); } catch { /* already gone */ }
        }
        libraryEntries = kept;
        if (removed.length) {
          libMsg("সবচেয়ে পুরনো " + removed.length +
            "টা audit নিজে থেকে মুছে গেছে (সর্বোচ্চ " +
            LIBRARY_MAX + "টা থাকে)।");
        }
      }
    } catch {
      libMsg("⚠️ এই browser-এ audit list save হয়নি (storage " +
        "বন্ধ/ভরা) — report zip download করে রেখে দাও।");
    }
    renderLibrary();
  }
  function renderLibrary() {
    const box = $("libraryList");
    if (!box) return;
    const count = $("libraryCount");
    if (count) {
      count.textContent = libraryEntries.length
        ? "(" + libraryEntries.length + ")" : "";
    }
    if (!libraryEntries.length) {
      box.innerHTML = '<div class="empty">এখনো কোনো audit save ' +
        "নেই — একটা audit শেষ হলেই তার HTML+Excel এখানে জমা হবে।</div>";
      return;
    }
    box.innerHTML = libraryEntries.map((e) => `
      <div class="lib-item${e.id === librarySelectedId ? " selected" : ""}">
        <button type="button" class="lib-head" data-lib-act="toggle"
          data-id="${e.id}" title="Summary দেখো/লুকাও">
          <span class="lib-site">${esc(e.site)}` +
          `${e.competitor ? " ⚖️ " + esc(e.competitor) : ""}</span>
          <span class="lib-health">${e.health ?? "–"}<small>/100</small></span>
        </button>
        <div class="lib-meta muted">${esc(fmtDate(e.date))}` +
        `${e.pages ? " · " + e.pages + " page" : ""}` +
        `${e.fixQueue != null ? " · fix queue " + e.fixQueue : ""}</div>
        ${e.html || e.xlsx
          ? `<div class="lib-meta muted">` +
            `${e.html ? "HTML " + formatBytes(e.htmlSize) : ""}` +
            `${e.html && e.xlsx ? " · " : ""}` +
            `${e.xlsx ? "Excel " + formatBytes(e.xlsxSize) : ""}</div>`
          : '<div class="lib-meta lib-nofile">file নেই (আগের save — ' +
            "শুধু তথ্য আছে)</div>"}
        <div class="lib-actions">
          <button data-lib-act="html" data-id="${e.id}"` +
          `${e.html ? "" : " disabled"}>📊 HTML খোলো</button>
          <button data-lib-act="xlsx" data-id="${e.id}"` +
          `${e.xlsx ? "" : " disabled"}>⬇️ Excel</button>
          ${e.snapshot
            ? `<button data-lib-act="use" data-id="${e.id}">` +
              "compare-এ ব্যবহার</button>" : ""}
          <button data-lib-act="del" data-id="${e.id}" class="lib-del"
            title="মুছে ফেলো" aria-label="মুছে ফেলো">🗑️</button>
        </div>
        ${e.id === librarySelectedId && e.summary
          ? `<pre class="lib-summary">${esc(e.summary)}</pre>` : ""}
      </div>`).join("");
  }
  const libraryListEl = $("libraryList");
  if (libraryListEl) {
    libraryListEl.addEventListener("click", async (ev) => {
      const btn = ev.target.closest("button[data-lib-act]");
      if (!btn || btn.disabled) return;
      const id = Number(btn.dataset.id);
      const entry = libraryEntries.find((e) => e.id === id);
      if (!entry) return;
      const act = btn.dataset.libAct;
      if (act === "toggle") {
        librarySelectedId = librarySelectedId === id ? null : id;
        renderLibrary();
      } else if (act === "html" && entry.html) {
        const url = URL.createObjectURL(
          new Blob([entry.html], { type: "text/html" }));
        window.open(url, "_blank");
        setTimeout(() => URL.revokeObjectURL(url), 60000);
      } else if (act === "xlsx" && entry.xlsx) {
        const a = document.createElement("a");
        a.href = URL.createObjectURL(entry.xlsx);
        a.download = libraryFileName(entry.site, entry.date, "xlsx");
        a.click();
        setTimeout(() => URL.revokeObjectURL(a.href), 4000);
      } else if (act === "use" && entry.snapshot) {
        pendingHistory = entry.snapshot;
        pendingLabel = fmtDate(entry.date) + " · " + entry.site;
        $("pendingHistoryText").textContent =
          "পরের audit-এ compare হবে এই history দিয়ে: " + pendingLabel;
        $("pendingHistory").hidden = false;
        window.scrollTo({ top: 0, behavior: "smooth" });
        msg("ঠিক আছে — এখন Audit চাপলেই আগেরটার সাথে compare হবে।");
      } else if (act === "del") {
        const sure = await showConfirm({
          title: "🗑️ Audit মুছে ফেলবে?",
          message: "এই audit-টা মুছে ফেলবে? " +
            "তার HTML+Excel file-ও মুছে যাবে।",
          confirmText: "হ্যাঁ, মুছে ফেলো",
          cancelText: "না, থাক",
        });
        if (!sure) return;
        try { await libDelete(id); } catch { /* list still updates */ }
        libraryEntries = removeFromLibrary(libraryEntries, id);
        if (librarySelectedId === id) librarySelectedId = null;
        // Same entry may sit in the last-2 compare card: drop there too.
        const stored = loadStored().filter((e) => e.id !== id);
        saveStored(stored);
        renderStored();
        renderLibrary();
        libMsg("মুছে ফেলা হয়েছে।");
      }
    });
  }
  const libraryToggleEl = $("libraryToggle");
  if (libraryToggleEl) {
    libraryToggleEl.addEventListener("click", () => {
      const side = $("librarySidebar");
      if (side) side.classList.toggle("open");
    });
  }
  async function initLibrary() {
    let all = await libLoadAll();
    if (all === null) {
      libMsg("⚠️ এই browser-এ IndexedDB নেই — আগের audit-এর " +
        "HTML+Excel save হবে না, zip download করে রেখে দাও।");
      renderLibrary();
      return;
    }
    // One-time migration of the old last-2 entries (meta+snapshot
    // only, no files). Flag stops deleted entries coming back.
    if (!localStorage.getItem(LIB_MIGRATED_KEY)) {
      try { localStorage.setItem(LIB_MIGRATED_KEY, "1"); } catch { /* ok */ }
      const have = new Set(all.map((e) => e.id));
      for (const e of loadStored()) {
        if (have.has(e.id)) continue;
        const entry = {
          id: e.id, date: e.date, site: e.site, competitor: null,
          health: e.health ?? null, fixQueue: e.fixQueue ?? null,
          pages: e.snapshot?.pages_checked ?? null,
          summary: e.summary || "", snapshot: e.snapshot || null,
          html: null, xlsx: null, htmlSize: 0, xlsxSize: 0,
          migrated: true,
        };
        try { await libPut(entry); all.push(entry); } catch { /* skip */ }
      }
      const { kept, removed } = capLibrary(all, LIBRARY_MAX);
      for (const r of removed) {
        try { await libDelete(r.id); } catch { /* already gone */ }
      }
      all = kept;
    }
    libraryEntries = sortLibrary(all);
    renderLibrary();
  }
  initLibrary();

  /* ----- compare ----- */
  async function snapshotFrom(selectId, fileId) {
    const f = $(fileId).files[0];
    if (f) {
      const data = JSON.parse(await f.text());
      if (!data || !Array.isArray(data.issues)) {
        throw new Error("Upload করা ফাইলটা history_snapshot না");
      }
      return slimSnapshot(data);
    }
    const idx = $(selectId).value;
    if (idx === "") return null;
    const entry = loadStored()[parseInt(idx, 10)];
    return entry ? entry.snapshot : null;
  }
  function issueListHtml(title, rows, cap) {
    if (!rows.length) return `<h3>${title} (0)</h3><p class="muted">নেই 🎉</p>`;
    const items = rows.slice(0, cap).map((r) =>
      `<li><span class="sec">[${esc(r.section)}]</span> ${esc(r.issue)}<br>` +
      `<span class="muted">${esc(r.url)}</span></li>`).join("");
    const more = rows.length > cap
      ? `<p class="muted">আরও ${rows.length - cap}টা আছে (প্রথম ${cap}টা দেখালাম)</p>` : "";
    return `<h3>${title} (${rows.length})</h3>` +
      `<ul class="issue-list">${items}</ul>${more}`;
  }
  $("compareBtn").addEventListener("click", async () => {
    const box = $("compareResult");
    try {
      const oldS = await snapshotFrom("compareOld", "compareOldFile");
      const newS = await snapshotFrom("compareNew", "compareNewFile");
      if (!oldS || !newS) {
        box.hidden = false;
        box.innerHTML = '<p class="msg">দুটো audit-ই বাছো বা upload করো</p>';
        return;
      }
      const c = compareSnapshots(oldS, newS);
      const delta = c.healthDelta == null ? "–"
        : (c.healthDelta > 0 ? "+" : "") + c.healthDelta;
      const secRows = Object.entries(c.sections)
        .sort((a, b) => Math.abs(b[1].delta) - Math.abs(a[1].delta))
        .map(([s, v]) => `<tr><td>${esc(s)}</td><td>${v.old}</td>` +
          `<td>${v.new}</td><td>${v.delta > 0 ? "+" : ""}${v.delta}</td></tr>`)
        .join("");
      const scopeWarn = (c.oldPages && c.newPages && c.oldPages !== c.newPages)
        ? `<p class="msg">⚠️ Page সংখ্যা আলাদা (${c.oldPages} বনাম ` +
          `${c.newPages}) — new/fixed হিসাব সেই অনুযায়ী বুঝতে হবে।</p>` : "";
      box.innerHTML = `
        <p class="muted">${esc(fmtDate(c.oldDate))} (${esc(c.oldSite)})
          → ${esc(fmtDate(c.newDate))} (${esc(c.newSite)})</p>
        ${scopeWarn}
        <div class="compare-stats">
          <div class="stat ${c.healthDelta >= 0 ? "good" : "bad"}">
            <b>${c.healthOld ?? "–"} → ${c.healthNew ?? "–"}</b>
            <small>health (${delta})</small></div>
          <div class="stat bad"><b>${c.added.length}</b><small>নতুন issue</small></div>
          <div class="stat good"><b>${c.fixed.length}</b><small>fixed হয়েছে</small></div>
          <div class="stat warn"><b>${c.unchanged}</b><small>আগের মতোই</small></div>
        </div>
        <h3>Section অনুযায়ী</h3>
        <table class="section-table"><tr><th>Section</th><th>আগে</th>
          <th>এখন</th><th>পার্থক্য</th></tr>${secRows}</table>
        ${issueListHtml("🆕 নতুন issue", c.added, 50)}
        ${issueListHtml("✅ Fixed issue", c.fixed, 50)}`;
      box.hidden = false;
      box.scrollIntoView({ behavior: "smooth" });
    } catch (e) {
      box.hidden = false;
      box.innerHTML = `<p class="msg">${esc(e.message || e)}</p>`;
    }
  });

  /* ----- run audit ----- */
  async function readHistoryFile() {
    const f = $("historyFile").files[0];
    if (f) {
      try { return JSON.parse(await f.text()); }
      catch {
        throw new Error("history ফাইলটা ঠিক JSON না — " +
          "আগের audit-এর history_snapshot.json দাও");
      }
    }
    return pendingHistory;
  }
  function b64ToBlob(b64, type) {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    return new Blob([bytes], { type });
  }
  function animateGauge(health) {
    const arc = $("gaugeArc");
    const circ = 2 * Math.PI * 68;
    const frac = Math.max(0, Math.min(1, (health || 0) / 100));
    arc.style.stroke = health >= 90 ? "#34e39a"
      : health >= 70 ? "#ffc46b" : "#ff7d9c";
    requestAnimationFrame(() => {
      arc.style.strokeDashoffset = String(circ * (1 - frac));
    });
    // count-up number
    const el = $("healthScore");
    const t0 = performance.now();
    const tick = (t) => {
      const p = Math.min(1, (t - t0) / 1100);
      el.textContent = Math.round((health || 0) * p);
      if (p < 1) requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }
  async function showResult(d, site, elapsedSec) {
    animateGauge(d.health ?? 0);
    $("summary").textContent = d.summary || "";
    $("resultMeta").textContent =
      site + " · সময় লেগেছে " + formatElapsed(elapsedSec) + " মিনিট";
    const zipBlob = b64ToBlob(d.zip_base64, "application/zip");
    $("downloadZip").href = URL.createObjectURL(zipBlob);
    $("downloadZip").download = "audit-report.zip";
    let html = d.report_html;
    if (!html && window.JSZip) {
      const zip = await JSZip.loadAsync(zipBlob);
      const entry = zip.file("report.html");
      if (entry) html = await entry.async("string");
    }
    if (html) {
      $("openReport").href =
        URL.createObjectURL(new Blob([html], { type: "text/html" }));
    }
    if (d.history_snapshot) {
      $("downloadHistory").href = URL.createObjectURL(new Blob(
        [JSON.stringify(d.history_snapshot, null, 2)],
        { type: "application/json" }));
      $("downloadHistory").download = "history_snapshot.json";
    }
    $("resultCard").hidden = false;
    $("resultCard").scrollIntoView({ behavior: "smooth" });
  }

  /* ----- checkpoint storage (IndexedDB, localStorage fallback) ----- */
  const CP_KEY = "websiteAuditCheckpointV1";
  function idbOpen() {
    return new Promise((resolve, reject) => {
      if (!window.indexedDB) return reject(new Error("no idb"));
      // v2 adds the audit library store; v1 checkpoint ("kv") kept.
      const rq = indexedDB.open("websiteAuditDB", 2);
      rq.onupgradeneeded = () => {
        const db = rq.result;
        if (!db.objectStoreNames.contains("kv")) {
          db.createObjectStore("kv");
        }
        if (!db.objectStoreNames.contains("library")) {
          db.createObjectStore("library", { keyPath: "id" });
        }
      };
      rq.onsuccess = () => resolve(rq.result);
      rq.onerror = () => reject(rq.error);
      rq.onblocked = () => reject(new Error("idb blocked"));
    });
  }
  async function idbOp(mode, fn, store) {
    const db = await idbOpen();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(store || "kv", mode);
      const rq = fn(tx.objectStore(store || "kv"));
      rq.onsuccess = () => resolve(rq.result);
      rq.onerror = () => reject(rq.error);
      tx.oncomplete = () => db.close();
      tx.onerror = () => reject(tx.error);
    });
  }
  async function cpSave(cp) {
    try {
      await idbOp("readwrite", (st) => st.put(cp, CP_KEY));
      return true;
    } catch {
      try {
        localStorage.setItem(CP_KEY, JSON.stringify(cp));
        return true;
      } catch {
        msg("⚠️ Browser storage-এ checkpoint save হয়নি (জায়গা নেই) — " +
            "tab খোলা রাখো, বন্ধ হলে progress হারাবে।");
        return false;
      }
    }
  }
  async function cpLoad() {
    try {
      const cp = await idbOp("readonly", (st) => st.get(CP_KEY));
      if (cp) return cp;
    } catch { /* fall through */ }
    try {
      return JSON.parse(localStorage.getItem(CP_KEY) || "null");
    } catch { return null; }
  }
  async function cpClear() {
    try { await idbOp("readwrite", (st) => st.delete(CP_KEY)); } catch {}
    try { localStorage.removeItem(CP_KEY); } catch {}
  }

  /* ----- gzip record packing (5x smaller payloads) ----- */
  const canGzip = typeof CompressionStream !== "undefined" &&
                  typeof DecompressionStream !== "undefined";
  async function gzipB64(text) {
    const stream = new Blob([text]).stream()
      .pipeThrough(new CompressionStream("gzip"));
    const buf = await new Response(stream).arrayBuffer();
    const bytes = new Uint8Array(buf);
    let bin = "";
    for (let i = 0; i < bytes.length; i += 32768) {
      bin += String.fromCharCode(...bytes.subarray(i, i + 32768));
    }
    return btoa(bin);
  }
  async function gunzipB64(b64) {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    const stream = new Blob([bytes]).stream()
      .pipeThrough(new DecompressionStream("gzip"));
    return await new Response(stream).text();
  }
  async function packRecords(records) {
    if (canGzip) {
      return { records_gzip_b64: await gzipB64(JSON.stringify(records)) };
    }
    return { records };
  }
  async function unpackRecords(final) {
    if (final.records_gzip_b64) {
      return JSON.parse(await gunzipB64(final.records_gzip_b64));
    }
    return final.records || [];
  }

  /* ----- run UI (timer/progress/log) ----- */
  let stopRequested = false;
  function makeUi() {
    const state = { step: null, totalPages: null, donePages: null };
    const startedAt = Date.now();
    const logLines = [];
    let finished = false;
    const ui = {
      state, startedAt,
      log(line) {
        logLines.push(line);
        $("log").textContent = logLines.slice(-160).join("\n");
        $("log").scrollTop = $("log").scrollHeight;
        const p = parseProgressLine(line);
        if (p.step) state.step = p.step;
        if (p.totalPages && !state.lockTotal) state.totalPages = p.totalPages;
        if (p.donePages != null && !state.lockTotal) {
          state.donePages = p.donePages;
        }
        if (p.phase && !state.lockPhase) {
          $("phaseLabel").textContent = p.phase + "…";
        }
        ui.paint();
      },
      phase(text, step) {
        $("phaseLabel").textContent = text;
        if (step) state.step = step;
        ui.paint();
      },
      progress(done, total) {
        state.donePages = done;
        state.totalPages = total;
        state.lockTotal = true;
        ui.paint();
      },
      finish() { finished = true; state.step = 6; ui.paint(); },
      paint() {
        const elapsed = (Date.now() - startedAt) / 1000;
        $("timer").textContent = formatElapsed(elapsed);
        const pct = finished ? 100 : estimateProgress(state, elapsed);
        $("progressBar").style.width = pct.toFixed(1) + "%";
        $("progressPct").textContent = Math.round(pct) + "%";
        const eta = estimateEtaSec(state, elapsed, pct);
        $("etaLabel").textContent = finished ? "শেষ ✅"
          : eta != null ? "আরও ~" + formatElapsed(eta) + " লাগতে পারে" : "";
        const meta = [];
        if (state.totalPages) {
          meta.push(state.donePages != null
            ? state.donePages + "/" + state.totalPages + " page"
            : "মোট " + state.totalPages + " page");
        }
        meta.push("চলছে " + formatElapsed(elapsed));
        $("progressMeta").textContent = meta.join(" · ");
        document.querySelectorAll("#steps span").forEach((el) => {
          const s = parseInt(el.dataset.step, 10);
          el.className = finished || (state.step && s < state.step) ? "done"
            : s === state.step ? "active" : "";
        });
      },
    };
    ui.timerId = setInterval(ui.paint, 250);
    ui.paint();
    return ui;
  }
  function beginRunUi() {
    $("runBtn").disabled = true;
    $("resultCard").hidden = true;
    $("logCard").hidden = false;
    $("log").textContent = "Audit শুরু হচ্ছে…";
    $("stopBtn").hidden = false;
    stopRequested = false;
    msg("");
    return makeUi();
  }
  function endRunUi(ui) {
    clearInterval(ui.timerId);
    ui.paint();
    $("runBtn").disabled = false;
    $("stopBtn").hidden = true;
  }
  $("stopBtn").addEventListener("click", () => {
    stopRequested = true;
    msg("থামানো হচ্ছে — চলতি chunk শেষ হলেই থামবে, progress save থাকবে। " +
        "আবার খুললে নিজে থেকেই চালু হবে।");
  });
  const sleep = (sec) => new Promise((r) => setTimeout(r, sec * 1000));

  /* ----- API call (NDJSON) ----- */
  async function apiCall(payload, ui) {
    const r = await fetch("/api/audit", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!r.ok || !r.body) throw new Error("Server error " + r.status);
    const reader = r.body.getReader();
    const decoder = new TextDecoder();
    let buf = "", final = null;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
      let nl;
      while ((nl = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        let obj;
        try { obj = JSON.parse(line); } catch { continue; }
        if (obj.log !== undefined) ui.log(obj.log);
        else if (obj.done !== undefined) final = obj;
      }
    }
    if (!final) {
      const e = new Error("connection কেটে গেছে (timeout হতে পারে)");
      e.retryable = true;
      throw e;
    }
    if (!final.done) {
      const e = new Error(final.error || "Audit ব্যর্থ হয়েছে, log দেখো");
      e.retryable = !!final.retryable;
      e.final = final;
      throw e;
    }
    return final;
  }

  // Auto-retry wrapper: failure -> wait, shrink chunk, try again —
  // no click needed while the tab stays open. Gives up after
  // AUTO_RETRY_MAX consecutive failures (checkpoint banner then).
  async function withAutoRetry(label, ui, shrink, fn) {
    let failures = 0;
    for (;;) {
      if (stopRequested) throw new Error("__STOPPED__");
      try {
        return await fn();
      } catch (e) {
        if (e.message === "__STOPPED__") throw e;
        failures += 1;
        if (!shouldAutoRetry(failures)) throw e;
        const wait = retryDelaySec(failures);
        if (shrink) shrink();
        ui.phase("⚠️ " + label + " আটকেছে (" + e.message + ") — " +
                 wait + " সেকেন্ডে নিজে থেকেই আবার try হবে " +
                 "(try " + failures + "/" + AUTO_RETRY_MAX + ", " +
                 "ছোট chunk-এ)", ui.state.step);
        ui.log("Auto-retry " + failures + ": " + label + " — " + e.message);
        await sleep(wait);
      }
    }
  }

  /* ----- chunked flow with checkpoint ----- */
  async function runChunked(cp, ui) {
    const finals = [];
    for (let ji = 0; ji < cp.jobs.length; ji++) {
      const job = ensureJobDefaults(cp.jobs[ji], cp.options);
      cp.jobIndex = ji;
      const tag = cp.jobs.length > 1
        ? (ji === 0 ? "নিজের site: " : "Competitor: ") : "";
      if (job.done && job.resultSummary) { finals.push(null); continue; }

      if (!job.plan) {
        ui.phase(tag + "Sitemap + robots খুঁজছি…", 1);
        job.plan = await withAutoRetry("plan", ui, null, () =>
          apiCall({ mode: "plan", site: job.site,
                    limit: cp.options.limit }, ui));
        await cpSave(cp);
      }
      const total = job.plan.total;
      ui.log(tag + "মোট " + total + " page — chunk-এ chunk-এ audit হবে, " +
             "প্রতিটা chunk শেষে progress save হবে।");
      if (job.gentle) {
        ui.log(tag + "🐢 Gentle mode চালু — ধীরে crawl হবে " +
               "(৩ worker, delay সহ), যাতে site protection না দেয়।");
      }

      // crawl phase
      let remaining = remainingUrls(job);
      while (remaining.length) {
        const slice = remaining.slice(0, job.gentle
          ? Math.min(job.chunkSize, GENTLE_PARAMS.chunkSize)
          : job.chunkSize);
        const chunkNo = Math.floor((total - remaining.length) /
                                   job.chunkSize) + 1;
        const chunkTotal = Math.ceil(total / job.chunkSize);
        ui.phase(tag + "Chunk " + chunkNo + "/" + chunkTotal +
                 " চলছে — " + (total - remaining.length) + "/" + total +
                 " page হয়েছে", 2);
        ui.progress(total - remaining.length, total);
        const t0 = Date.now();
        const final = await withAutoRetry("chunk crawl", ui,
          () => { job.chunkSize = shrinkChunkSize(job.chunkSize); },
          () => apiCall({ mode: "crawl_chunk", site: job.site,
                          urls: slice, budget_s: 210,
                          ...gentleApiParams(job),
                          accept_gzip: canGzip }, ui));
        const records = await unpackRecords(final);
        applyCrawlResult(job, records);
        if (!job.gentle && shouldGentle(blockStats(job.records))) {
          job.gentle = true;
          job.chunkSize = Math.min(job.chunkSize,
                                   GENTLE_PARAMS.chunkSize);
          const bs = blockStats(job.records);
          ui.log("🐢 Site protection দিচ্ছে (" + bs.blocked + "/" +
                 bs.total + " page 202/403/429/503) — gentle mode-এ " +
                 "ধীরে চলছে, যাতে server block না করে।");
          ui.phase(tag + "Gentle mode: ধীরে audit চলছে…", 2);
        }
        job.chunkSize = job.gentle
          ? Math.min(GENTLE_PARAMS.chunkSize,
                     adaptChunkSize(job.chunkSize, records.length,
                       (Date.now() - t0) / 1000, slice.length))
          : adaptChunkSize(job.chunkSize, records.length,
              (Date.now() - t0) / 1000, slice.length);
        await cpSave(cp);
        remaining = remainingUrls(job);
        ui.progress(total - remaining.length, total);
        ui.log("✅ Checkpoint save: " + (total - remaining.length) +
               "/" + total + " page। এখন tab বন্ধ হলেও এখান থেকে " +
               "আবার চালু হবে।");
        if (stopRequested) throw new Error("__STOPPED__");
      }

      // recheck pass: protection-e atka page ekbar dhire abar check.
      // Checkpoint-e recheckDoneUrls thake, tai majhpothe thamleo
      // hoye jawa recheck abar hobe na. Old checkpoint-e field na
      // thakle ensureJobDefaults bosiye dey, recheck cholbe.
      if (!job.recheckDone) {
        let recheckLeft = blockedUrls(job).filter(
          (u) => !job.recheckDoneUrls.includes(u));
        if (recheckLeft.length) {
          ui.log(tag + "🐢 Bot-protection-এ আটকানো " +
                 recheckLeft.length + " page ধীরে recheck হচ্ছে…");
        }
        while (recheckLeft.length) {
          const batch = recheckLeft.slice(0, GENTLE_PARAMS.chunkSize);
          ui.phase(tag + "Protection recheck — " +
                   (blockedUrls(job).length - recheckLeft.length) +
                   "/" + blockedUrls(job).length + " page", 2);
          const wasGentle = job.gentle;
          job.gentle = true;
          let final;
          try {
            final = await withAutoRetry("protection recheck", ui, null,
              () => apiCall({ mode: "crawl_chunk", site: job.site,
                              urls: batch, budget_s: 210,
                              gentle: true, workers: 2, delay: 0.7,
                              accept_gzip: canGzip }, ui));
          } finally { job.gentle = wasGentle || job.gentle; }
          const records = await unpackRecords(final);
          const recovered = applyRecheckResult(job, records);
          for (const u of batch) {
            if (!job.recheckDoneUrls.includes(u)) {
              job.recheckDoneUrls.push(u);
            }
          }
          if (recovered) {
            ui.log("✅ Recheck-এ " + recovered + " page recover হলো।");
          }
          await cpSave(cp);
          recheckLeft = blockedUrls(job).filter(
            (u) => !job.recheckDoneUrls.includes(u));
          if (stopRequested) throw new Error("__STOPPED__");
        }
        job.recheckDone = true;
        const still = blockedUrls(job).length;
        if (still) {
          ui.log(tag + "⚠️ " + still + " page এখনো bot-protection-এ " +
                 "আটকানো — broken ধরা হবে না, report-এ আলাদা হিসাব " +
                 "আসবে, health-এ কাটা হবে না।");
        }
        await cpSave(cp);
      }

      // head-check phase (broken internal/external + images)
      // Union with fresh derivation: a checkpoint saved by older
      // code (or before late records) cannot strand analyze.
      job.headQueue = mergeHeadQueue(job.headQueue, job.records);
      job.headResults = job.headResults || {};
      await cpSave(cp);
      let headLeft = job.headQueue.filter((u) => !(u in job.headResults));
      while (headLeft.length) {
        const batch = headLeft.slice(0, job.gentle ? Math.min(job.headBatch || 250, GENTLE_PARAMS.headBatch) : (job.headBatch || 250));
        ui.phase(tag + "Broken link + ছবি check — " +
                 (job.headQueue.length - headLeft.length) + "/" +
                 job.headQueue.length + " URL", 3);
        const final = await withAutoRetry("link/image check", ui,
          () => { job.headBatch = Math.max(25,
                    Math.floor((job.headBatch || 250) / 2)); },
          () => apiCall({ mode: "head_chunk", urls: batch,
                          budget_s: 210, ...gentleApiParams(job) }, ui));
        Object.assign(job.headResults, final.results || {});
        if (!job.gentle && final.block_stats &&
            shouldGentle(final.block_stats)) {
          job.gentle = true;
          job.headBatch = Math.min(job.headBatch || 250,
                                   GENTLE_PARAMS.headBatch);
          ui.log("🐢 Link check-এ site protection দিচ্ছে — gentle " +
                 "mode-এ ধীরে চলছে।");
        }
        await cpSave(cp);
        headLeft = job.headQueue.filter((u) => !(u in job.headResults));
        if (stopRequested) throw new Error("__STOPPED__");
      }

      // analyze / combine phase, with recovery instead of blind
      // retry: missing HEAD URLs -> head_chunk them, then analyze;
      // analyze timeout x2 -> one reduced-checks attempt; then stop
      // to the manual banner (checkpoint preserved). Never loops.
      ui.phase(tag + "সব page মিলিয়ে analysis + report তৈরি হচ্ছে…", 5);
      ui.progress(total, total);
      const packed = await packRecords(job.records);
      let final = null, analyzeTimeouts = 0, reduced = false;
      for (let attempt = 0; attempt < 6 && !final; attempt++) {
        try {
          final = await apiCall({ mode: "analyze", site: job.site,
            plan: job.plan, ...packed, head_results: job.headResults,
            reduced_checks: reduced, gentle: job.gentle,
            limit: cp.options.limit,
            pagespeed: cp.options.pagespeed,
            psi_key: $("psiKey").value.trim() || null,
            theme_ignore: cp.options.themeIgnore,
            history_snapshot: ji === 0 ? cp.historySnapshot : null,
            ignore_rules: cp.options.ignoreRules }, ui);
        } catch (e) {
          const miss = e.final && e.final.missing_head_urls;
          if (miss && miss.length) {
            ui.log("HEAD check বাকি " + miss.length +
                   " URL — chunk-এ check করে আবার analysis হবে");
            let left = miss.filter((u) => !(u in job.headResults));
            while (left.length) {
              const batch = left.slice(0, job.gentle ? Math.min(job.headBatch || 250, GENTLE_PARAMS.headBatch) : (job.headBatch || 250));
              const hf = await withAutoRetry("link/image check", ui,
                () => { job.headBatch = Math.max(25,
                          Math.floor((job.headBatch || 250) / 2)); },
                () => apiCall({ mode: "head_chunk", urls: batch,
                                budget_s: 210,
                                ...gentleApiParams(job) }, ui));
              Object.assign(job.headResults, hf.results || {});
              job.headQueue = mergeHeadQueue(job.headQueue, job.records);
              await cpSave(cp);
              left = miss.filter((u) => !(u in job.headResults));
              if (stopRequested) throw new Error("__STOPPED__");
            }
            continue;
          }
          const isTimeout = (e.final && e.final.analyze_timeout) ||
                            /connection কেটে/.test(e.message || "");
          if (isTimeout && !reduced) {
            analyzeTimeouts += 1;
            if (analyzeTimeouts >= 2) {
              reduced = true;
              ui.log("Analysis ২ বার timeout — এবার external/ছবি " +
                     "check বাদ দিয়ে (reduced) শেষ করা হবে");
              continue;
            }
            ui.log("Analysis timeout — একবার আবার try হচ্ছে");
            await sleep(5);
            continue;
          }
          throw e;   // manual banner, checkpoint preserved
        }
      }
      if (!final) throw new Error("Analysis বারবার আটকেছে");
      job.done = true;
      job.resultSummary = { health: final.health, summary: final.summary };
      await cpSave(cp);
      finals.push(final);
    }
    return finals;
  }

  async function finishChunked(cp, ui, finals) {
    const main = finals[0];
    ui.finish();
    ui.phase("Audit শেষ ✅", 6);
    await cpClear();
    hideResumeBanner();
    // Library: save every audit finished in this session (main +
    // competitor), each with its own HTML+Excel.
    for (let i = 0; i < finals.length; i++) {
      if (finals[i]) {
        await storeAudit(cp.jobs[i].site, finals[i], null, i > 0);
      }
    }
    if (main) {
      await showResult(main, cp.options.site,
                       (Date.now() - ui.startedAt) / 1000);
    } else if (cp.jobs[0].resultSummary) {
      // Resumed after main site finished: zip was in the old tab.
      $("summary").textContent = cp.jobs[0].resultSummary.summary || "";
      animateGauge(cp.jobs[0].resultSummary.health ?? 0);
      $("resultCard").hidden = false;
      msg("নিজের site-এর audit আগের session-এ শেষ হয়েছিল — summary " +
          "দেখানো হলো, report zip পেতে আবার audit চালাও।");
    }
    if (cp.jobs.length > 1 && cp.jobs[1].resultSummary) {
      msg("Competitor (" + cp.jobs[1].site + ") health: " +
          cp.jobs[1].resultSummary.health + "/100 · নিজের site: " +
          (cp.jobs[0].resultSummary?.health ?? "–") + "/100। " +
          "বড় site বলে compare report-এর বদলে দুটো আলাদা audit হয়েছে।");
    }
  }

  async function executeCheckpoint(cp) {
    const ui = beginRunUi();
    try {
      const finals = await runChunked(cp, ui);
      await finishChunked(cp, ui, finals);
    } catch (e) {
      if (e.message === "__STOPPED__") {
        ui.phase("থামানো হয়েছে — progress save আছে", ui.state.step);
        msg("ঠিক আছে, থামলাম। Page আবার খুললেই নিজে থেকে চালু হবে, " +
            "বা নিচের banner থেকে এখনই চালু করতে পারো।");
        showResumeBanner(cp, false);
      } else {
        ui.phase("Audit থেমে গেছে — progress save আছে", ui.state.step);
        msg("বারবার try করেও এগোয়নি (" + (e.message || e) + ")। " +
            "Progress save আছে — কিছুক্ষণ পরে banner থেকে আবার চালু করো।");
        showResumeBanner(cp, false);
      }
    } finally {
      endRunUi(ui);
    }
  }

  /* ----- resume banner + auto-resume countdown ----- */
  let autoResumeUsed = false;   // auto-resume only once per page load
  let countdownTimer = null;
  function hideResumeBanner() {
    $("resumeBanner").hidden = true;
    if (countdownTimer) { clearInterval(countdownTimer); countdownTimer = null; }
  }
  function showResumeBanner(cp, auto) {
    const s = checkpointSummary(cp);
    $("resumeText").innerHTML =
      "আগের audit অসম্পূর্ণ: <b>" + esc(s.site) + "</b> — " +
      s.done + "/" + s.total + " page হয়েছে" +
      (s.jobs > 1 ? " (মোট " + s.jobs + "টা site)" : "") +
      "। যেখান থেকে থেমেছিল সেখান থেকেই বাকিটা হবে, হয়ে যাওয়া " +
      "page আবার audit হবে না।";
    $("resumeBanner").hidden = false;
    $("resumeStopBtn").hidden = !auto;
    $("resumeHint").innerHTML = auto
      ? "কিছু না করলে <b id=\"resumeCountdown\">৫</b> সেকেন্ডে নিজে " +
        "থেকেই চালু হবে। Audit চলার সময় এই tab খোলা রাখতে হবে।"
      : "চালু করতে button চাপো। Audit চলার সময় এই tab খোলা রাখতে হবে — " +
        "tab বন্ধ হলে কাজ থামবে, কিন্তু progress save থাকবে।";
    if (countdownTimer) { clearInterval(countdownTimer); countdownTimer = null; }
    if (auto && !autoResumeUsed) {
      autoResumeUsed = true;
      let left = 5;
      countdownTimer = setInterval(() => {
        left -= 1;
        const el = $("resumeCountdown");
        if (el) el.textContent = String(Math.max(left, 0));
        if (left <= 0) {
          clearInterval(countdownTimer);
          countdownTimer = null;
          hideResumeBanner();
          executeCheckpoint(cp);
        }
      }, 1000);
      $("resumeNowBtn").onclick = () => {
        hideResumeBanner();
        executeCheckpoint(cp);
      };
      $("resumeStopBtn").onclick = () => showResumeBanner(cp, false);
    } else {
      $("resumeNowBtn").onclick = () => {
        hideResumeBanner();
        executeCheckpoint(cp);
      };
    }
    $("resumeDiscardBtn").onclick = async () => {
      hideResumeBanner();
      await cpClear();
      msg("অসম্পূর্ণ audit বাদ দেওয়া হলো।");
    };
    $("resumeBanner").scrollIntoView({ behavior: "smooth" });
  }
  (async () => {
    const cp = await cpLoad();
    if (cp && cp.jobs && cp.jobs.some((j) => !j.done)) {
      showResumeBanner(cp, true);
    }
  })();

  /* ----- run button: plan first, then single-shot or auto-chunk ----- */
  $("runBtn").addEventListener("click", async () => {
    const site = $("site").value.trim();
    if (!site) { msg("আগে website link দাও"); return; }
    const competitor = $("competitor").value.trim() || null;
    const options = {
      site, competitor,
      limit: parseInt($("limit").value || "0", 10),
      pagespeed: $("pagespeed").checked,
      gentle: $("gentleMode") ? $("gentleMode").checked : false,
      themeIgnore: $("themeIgnore").checked,
      ignoreRules: $("ignoreRules").value.trim() || null,
    };
    let historySnapshot;
    try {
      historySnapshot = await readHistoryFile();
    } catch (e) { msg(e.message); return; }

    const ui = beginRunUi();
    try {
      ui.phase("Sitemap + robots খুঁজছি…", 1);
      const plan = await withAutoRetry("plan", ui, null, () =>
        apiCall({ mode: "plan", site, limit: options.limit }, ui));
      let compPlan = null;
      if (competitor) {
        compPlan = await withAutoRetry("competitor plan", ui, null, () =>
          apiCall({ mode: "plan", site: competitor,
                    limit: options.limit }, ui));
      }
      const big = plan.total > CHUNK_THRESHOLD ||
                  (compPlan && compPlan.total > CHUNK_THRESHOLD);
      if (!big) {
        // Small site: original single-shot (compare report included).
        ui.log("ছোট site (" + plan.total + " page) — একবারেই audit হবে।");
        const final = await apiCall({
          site, competitor, limit: options.limit,
          pagespeed: options.pagespeed, gentle: options.gentle,
          psi_key: $("psiKey").value.trim() || null,
          theme_ignore: options.themeIgnore,
          history_snapshot: historySnapshot,
          ignore_rules: options.ignoreRules,
        }, ui);
        ui.finish();
        ui.phase("Audit শেষ ✅", 6);
        await storeAudit(site, final, competitor);
        await showResult(final, site, (Date.now() - ui.startedAt) / 1000);
        return;
      }
      ui.log("বড় site (" + plan.total + " page) — auto-chunk mode: " +
             "ভাগে ভাগে audit, প্রতিটা ভাগ শেষে checkpoint save, " +
             "connection কাটলে নিজে থেকে আবার try। Tab খোলা রাখো।");
      const jobs = [makeJob(site, plan, options.gentle)];
      if (competitor) {
        jobs.push(makeJob(competitor, compPlan, options.gentle));
      }
      const cp = makeCheckpoint(options, jobs, historySnapshot);
      await cpSave(cp);
      const finals = await runChunked(cp, ui);
      await finishChunked(cp, ui, finals);
    } catch (e) {
      if (e.message === "__STOPPED__") {
        ui.phase("থামানো হয়েছে — progress save আছে", ui.state.step);
        const cp = await cpLoad();
        if (cp) showResumeBanner(cp, false);
      } else {
        ui.phase("Audit থেমে গেছে", ui.state.step);
        const cp = await cpLoad();
        if (cp && cp.jobs.some((j) => !j.done)) {
          msg("থেমে গেছে (" + (e.message || e) + "), কিন্তু progress " +
              "save আছে — banner থেকে আবার চালু করো।");
          showResumeBanner(cp, false);
        } else {
          msg(e.message || "কিছু একটা ভুল হয়েছে, আবার try করো");
        }
      }
    } finally {
      endRunUi(ui);
    }
  });
}


/* Day/night theme toggle (choice saved in browser) */
(function initThemeToggle() {
  if (typeof document === 'undefined') return;  // node unit tests
  var btn = document.getElementById('themeBtn');
  if (!btn) return;
  function label() {
    btn.textContent = document.documentElement.dataset.theme === 'light'
      ? '🌙 Night' : '☀️ Day';
  }
  btn.addEventListener('click', function () {
    var t = document.documentElement.dataset.theme === 'light' ? 'dark' : 'light';
    document.documentElement.dataset.theme = t;
    try { localStorage.setItem('audit-dashboard-theme', t); } catch (e) {}
    label();
  });
  label();
})();
