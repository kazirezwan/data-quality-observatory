import { lineChart } from "./charts.js";

const $ = (id) => document.getElementById(id);
const get = (n) => fetch(`data/${n}.json`).then((r) => r.json());
const [status, history, incidents, trends] = await Promise.all(["status", "history", "incidents", "trends"].map(get));
const esc = (s) => String(s ?? "").replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]);
const B = { pass: "b-good", warn: "b-warn", fail: "b-bad", error: "b-bad" };
const badge = (s) => `<span class="badge ${B[s]}">${s}</span>`;
const t = (iso) => (iso ? String(iso).replace("T", " ").slice(0, 16) : "—");

const ageH = (Date.now() - Date.parse(status.generated_at)) / 3.6e6;
$("fresh").innerHTML = `Last run ${t(status.generated_at)} UTC ${ageH > 14 ? '<span class="badge b-bad">stale</span>' : '<span class="badge b-good">fresh</span>'}`;
$("board").innerHTML = Object.entries(status.datasets).map(([k, d]) => `
  <div class="kpi ds ${d.status}"><b style="font-size:17px"><a href="${d.url}">${esc(d.title)}</a></b>
  <div style="margin:6px 0">${badge(d.status)} <span>${d.checks - d.failing}/${d.checks} checks passing</span></div>
  <span>refresh every ${d.cadence_h} h · <a href="https://github.com/kazirezwan/${d.repo}">repo</a></span></div>`).join("");

const rows = status.results.slice().sort((a, b) => a.dataset.localeCompare(b.dataset));
$("checks").innerHTML = `<thead><tr><th>dataset</th><th>check</th><th>kind</th><th>status</th><th class="num">value</th><th>detail</th><th>7 days</th></tr></thead><tbody>${rows.map((r) => {
  const strip = (history[`${r.dataset}|${r.check}`] || []).map(([when, s]) => `<i class="s-${s}" title="${t(when)} ${s}"></i>`).join("");
  return `<tr><td>${r.dataset}</td><td>${esc(r.check)}</td><td>${r.kind}</td><td>${badge(r.status)}</td><td class="num">${r.value ?? esc(r.value_text) ?? ""}</td><td class="msg">${esc(r.message)}<br><span class="small">${esc(r.threshold)}</span></td><td><span class="strip">${strip}</span></td></tr>`;
}).join("")}</tbody>`;

$("incidents").innerHTML = `<thead><tr><th>dataset</th><th>check</th><th>worst</th><th>opened</th><th>resolved</th><th class="num">runs</th><th>last message</th></tr></thead><tbody>${incidents.slice(0, 30).map((i) => `<tr><td>${i.dataset}</td><td>${esc(i.check)}</td><td>${badge(i.worst)}</td><td>${t(i.opened_at)}</td><td>${i.resolved_at ? t(i.resolved_at) : '<span class="badge b-bad">open</span>'}</td><td class="num">${i.runs}</td><td class="msg">${esc(i.last_message)}</td></tr>`).join("") || '<tr><td colspan="7" class="muted">No incidents.</td></tr>'}</tbody>`;

const vol = trends.filter((r) => ["hourly_rows", "events_tracked", "stored_rows", "active_currencies"].includes(r.check));
const series = [...new Set(vol.map((r) => `${r.dataset}: ${r.check}`))].map((name) => ({
  name, points: vol.filter((r) => `${r.dataset}: ${r.check}` === name).map((r) => [Date.parse(r.run_at), r.value]),
}));
if (series.some((s) => s.points.length >= 3)) {
  const host = $("volume"); host.innerHTML = "";
  for (const s of series) { const d = document.createElement("div"); d.style.marginBottom = "8px"; host.append(d); lineChart(d, { series: [s], yLabel: s.name, height: 150, zero: false }); }
} else $("volume").innerHTML = '<p class="muted">Trends appear after a few runs.</p>';
