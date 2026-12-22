// Vercel-only version: dashboard + Python audit function ek project-ei.
// POST /api/audit -> NDJSON stream: {"log": ...} line, sheshe
// {"done": true, health, summary, report_html, history_snapshot,
//  zip_base64} ba {"done": false, "error": ...}.
// Vercel free function max 300s (5 min) — boro site-e timeout hote pare.

const $ = (id) => document.getElementById(id);
const msg = (t) => { $("msg").textContent = t || ""; };

async function checkBackend() {
  const pill = $("backendStatus");
  try {
    const r = await fetch("/api/audit", { signal: AbortSignal.timeout(15000) });
    if (!r.ok) throw new Error("status " + r.status);
    pill.textContent = "Audit engine চালু ✅ (Vercel function, max ৫ মিনিট/audit)";
    pill.className = "status-pill ok";
  } catch {
    pill.textContent = "Engine check হয়নি — Audit চেপে দেখো, প্রথমবার একটু সময় লাগতে পারে";
    pill.className = "status-pill bad";
  }
}
checkBackend();

async function readHistoryFile() {
  const f = $("historyFile").files[0];
  if (!f) return null;
  try {
    return JSON.parse(await f.text());
  } catch {
    throw new Error("history ফাইলটা ঠিক JSON না — আগের audit-এর history_snapshot.json দাও");
  }
}

function b64ToBlob(b64, type) {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  return new Blob([bytes], { type });
}

async function showResult(d) {
  $("healthScore").textContent = d.health ?? "–";
  $("summary").textContent = d.summary || "";
  const zipBlob = b64ToBlob(d.zip_base64, "application/zip");
  $("downloadZip").href = URL.createObjectURL(zipBlob);
  $("downloadZip").download = "audit-report.zip";

  let html = d.report_html;
  if (!html && window.JSZip) {
    // Boro report hole server HTML inline pathay na — zip theke ber koro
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

$("runBtn").addEventListener("click", async () => {
  const site = $("site").value.trim();
  if (!site) { msg("আগে website link দাও"); return; }
  $("runBtn").disabled = true;
  $("resultCard").hidden = true;
  $("logCard").hidden = false;
  $("log").textContent = "Audit শুরু হচ্ছে…";
  msg("");
  const startedAt = Date.now();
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
    const r = await fetch("/api/audit", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!r.ok || !r.body) throw new Error("Server error " + r.status);

    // NDJSON stream: line dhore dhore log, shesh line-e final result
    const reader = r.body.getReader();
    const decoder = new TextDecoder();
    let buf = "", final = null;
    const logLines = [];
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
        if (obj.log !== undefined) {
          logLines.push(obj.log);
          $("log").textContent = logLines.slice(-120).join("\n");
          $("log").scrollTop = $("log").scrollHeight;
        } else if (obj.done !== undefined) {
          final = obj;
        }
      }
    }
    if (!final) {
      const mins = Math.round((Date.now() - startedAt) / 60000);
      throw new Error(
        "Audit শেষ হওয়ার আগেই connection কেটে গেছে (" + mins + " মিনিট চলেছে)। " +
        "Vercel free function-এর সীমা ৫ মিনিট — site বড় হলে page limit কমিয়ে " +
        "আবার try করো, বা Render version-টা ব্যবহার করো।");
    }
    if (!final.done) throw new Error(final.error || "Audit ব্যর্থ হয়েছে, log দেখো");
    await showResult(final);
  } catch (e) {
    msg(e.message || "কিছু একটা ভুল হয়েছে, আবার try করো");
  } finally {
    $("runBtn").disabled = false;
  }
});
