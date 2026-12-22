// ============================================================
// CONFIG: Render backend deploy-এর পর এখানে আসল URL বসাও
// যেমন: "https://website-audit.onrender.com"  (শেষে / দিও না)
// ============================================================
const BACKEND_URL = "https://website-audit-7vg2.onrender.com";

// Backend = Render FastAPI service. REST job API:
//   GET  /                              health {ok, busy}
//   POST /audit                         {site, competitor, limit,
//                                        pagespeed, psi_key,
//                                        theme_ignore, history_snapshot,
//                                        ignore_rules} -> {job_id}
//   GET  /audit/{id}                    status, log_tail, summary,
//                                       health_score
//   GET  /audit/{id}/report.html        premium HTML report
//   GET  /audit/{id}/report.zip         HTML+Excel+PDF+CSV zip
//   GET  /audit/{id}/history_snapshot.json

const $ = (id) => document.getElementById(id);
const msg = (t) => { $("msg").textContent = t || ""; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const placeholder = () => BACKEND_URL.includes("YOUR-BACKEND");

// Render free service ঘুমিয়ে থাকলে জাগতে ~১ মিনিট লাগে —
// তাই status check ধৈর্য ধরে কয়েকবার retry করো।
async function fetchBackend(path, opts = {}, { wake = false } = {}) {
  const tries = wake ? 12 : 1;          // wake: ~২ মিনিট পর্যন্ত অপেক্ষা
  let lastErr;
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(BACKEND_URL + path,
                            { ...opts, signal: AbortSignal.timeout(20000) });
      if (r.status === 502 || r.status === 503) throw new Error("waking");
      return r;
    } catch (e) {
      lastErr = e;
      if (i < tries - 1) {
        msg("Backend ঘুমিয়ে আছে, জাগানো হচ্ছে… Render free-তে ~১ মিনিট লাগতে পারে, অপেক্ষা করো");
        await sleep(10000);
      }
    }
  }
  throw lastErr;
}

async function checkBackend() {
  const pill = $("backendStatus");
  if (placeholder()) {
    pill.textContent = "Backend URL বসানো হয়নি — app.js-এর BACKEND_URL-এ Render-এর link বসাও";
    pill.className = "status-pill bad";
    return;
  }
  try {
    const r = await fetchBackend("/");
    if (!r.ok) throw new Error("status " + r.status);
    const d = await r.json();
    pill.textContent = d.busy ? "Backend চালু ✅ (একটা audit চলছে)" : "Backend চালু ✅";
    pill.className = "status-pill ok";
  } catch {
    pill.textContent = "Backend ঘুমিয়ে আছে — Audit চাপলে জাগতে ~১ মিনিট লাগতে পারে";
    pill.className = "status-pill bad";
  }
}
checkBackend();

// history_snapshot.json ফাইল পড়ে JSON হিসেবে পাঠাও (upload endpoint নেই)
async function readHistoryFile() {
  const f = $("historyFile").files[0];
  if (!f) return null;
  try {
    return JSON.parse(await f.text());
  } catch {
    throw new Error("history ফাইলটা ঠিক JSON না — আগের audit-এর history_snapshot.json দাও");
  }
}

$("runBtn").addEventListener("click", async () => {
  const site = $("site").value.trim();
  if (!site) { msg("আগে website link দাও"); return; }
  if (placeholder()) {
    msg("Backend URL এখনো বসানো হয়নি — app.js-এর BACKEND_URL-এ Render-এর link বসাও");
    return;
  }
  $("runBtn").disabled = true;
  $("resultCard").hidden = true;
  $("logCard").hidden = false;
  $("log").textContent = "Backend জাগানো হচ্ছে (ঘুমিয়ে থাকলে ~১ মিনিট)…";
  msg("");
  try {
    const payload = {
      site,
      competitor: $("competitor").value.trim() || null,
      limit: parseInt($("limit").value || "0", 10),
      pagespeed: $("pagespeed").checked,
      psi_key: $("psiKey").value.trim() || null,
      theme_ignore: $("themeIgnore").checked,
      history_snapshot: await readHistoryFile(),
      ignore_rules: $("ignoreRules").value.trim() || null,
    };
    const r = await fetchBackend("/audit", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    }, { wake: true });
    msg("");
    if (r.status === 429) {
      const d = await r.json().catch(() => ({}));
      throw new Error(d.message || "একটা audit already চলছে, একটু পরে আবার try করো");
    }
    if (!r.ok) {
      const d = await r.json().catch(() => ({}));
      throw new Error(d.detail || ("Backend error " + r.status));
    }
    const { job_id } = await r.json();

    // poll: শেষ না হওয়া পর্যন্ত প্রতি ৩ সেকেন্ডে status + live log
    for (;;) {
      await sleep(3000);
      const sr = await fetchBackend(`/audit/${job_id}`);
      if (!sr.ok) throw new Error("Job status পাওয়া গেল না (status " + sr.status + ") — server restart হয়ে থাকতে পারে, আবার try করো");
      const s = await sr.json();
      if (Array.isArray(s.log_tail) && s.log_tail.length) {
        $("log").textContent = s.log_tail.join("\n");
        $("log").scrollTop = $("log").scrollHeight;
      }
      if (s.status === "done") {
        $("healthScore").textContent = s.health_score ?? "–";
        $("summary").textContent = s.summary || "";
        $("openReport").href = `${BACKEND_URL}/audit/${job_id}/report.html`;
        $("downloadZip").href = `${BACKEND_URL}/audit/${job_id}/report.zip`;
        $("downloadHistory").href = `${BACKEND_URL}/audit/${job_id}/history_snapshot.json`;
        $("resultCard").hidden = false;
        $("resultCard").scrollIntoView({ behavior: "smooth" });
        break;
      }
      if (s.status === "error") {
        throw new Error(s.error || "Audit ব্যর্থ হয়েছে, log দেখো");
      }
    }
  } catch (e) {
    msg(e.message || "কিছু একটা ভুল হয়েছে, আবার try করো");
  } finally {
    $("runBtn").disabled = false;
    checkBackend();
  }
});
