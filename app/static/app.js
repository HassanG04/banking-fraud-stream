"use strict";
const byId = id => document.getElementById(id);
const money = new Intl.NumberFormat(undefined, {style: "currency", currency: "EUR"});
const number = new Intl.NumberFormat();
const clock = (value, seconds = false) => new Date(value).toLocaleTimeString([], {
  hour: "2-digit", minute: "2-digit", ...(seconds ? {second: "2-digit"} : {})
});
let current, view = "queue", request = 0;
function showRows() {
  const isQueue = view === "queue";
  byId("table-title").textContent = isQueue ? "Priority queue" : "Live feed";
  byId("table-note").textContent = isQueue ? "Highest-scoring alerts in the selected window" : "Most recently received transactions";
  for (const id of ["feed", "queue"]) byId(id).setAttribute("aria-pressed", String(id === view));
  const body = byId("rows");
  body.replaceChildren();
  const rows = current?.[view] || [];
  if (!rows.length) {
    const cell = body.insertRow().insertCell();
    cell.colSpan = 6; cell.className = "empty";
    cell.textContent = current ? (isQueue ? "No alerts in this window." : "Waiting for scored transactions.") : "Loading transactions…";
    return;
  }
  for (const item of rows) {
    const row = body.insertRow();
    for (const value of [clock(item.received_at, true), item._id.slice(0, 13), money.format(item.Amount),
                         item.score.toFixed(3), item.priority, item.action]) {
      const cell = row.insertCell();
      if (value === item.priority) {
        const badge = document.createElement("span");
        badge.className = "badge " + item.priority; badge.textContent = value; cell.append(badge);
      } else cell.textContent = value;
    }
    row.cells[1].title = item._id + " · " + item.source;
  }
}
function draw(series) {
  const ns = "http://www.w3.org/2000/svg", svg = document.createElementNS(ns, "svg");
  svg.setAttribute("viewBox", "0 0 600 130"); svg.setAttribute("preserveAspectRatio", "none");
  const max = Math.max(1, ...series.map(b => b.total)), width = 600 / series.length;
  series.forEach((bucket, idx) => {
    for (const [key, color] of [["total", "#83c8c4"], ["alerts", "#b95328"]]) {
      const bar = document.createElementNS(ns, "rect"), h = 124 * bucket[key] / max;
      for (const [k,v] of Object.entries({x: idx * width + 2, y: 130-h, width: width-4, height:h, fill:color})) bar.setAttribute(k,v);
      const tip = document.createElementNS(ns,"title");
      tip.textContent = clock(bucket.time) + ": " + bucket.total + " transactions, " + bucket.alerts + " alerts";
      bar.append(tip); svg.append(bar);
    }
  });
  byId("chart").replaceChildren(svg);
  byId("chart").setAttribute("aria-label", "Transactions per minute. Peak " + max + " on the displayed scale.");
  byId("start").textContent = clock(series[0].time);
  byId("end").textContent = clock(series[series.length-1].time);
}
function render(data) {
  current = data;
  if (data.preview) {
    byId("context").textContent = "Preview only · Simulated cards and rule scores · Kafka, Spark and MongoDB are bypassed";
  }
  const total = data.series.reduce((s,b) => s+b.total, 0), alerts = data.series.reduce((s,b) => s+b.alerts, 0);
  const latest = data.feed[0], age = latest ? Date.parse(data.as_of)-Date.parse(latest.received_at) : Infinity;
  const status = byId("status");
  status.textContent = age < 20000 ? (data.preview ? "●  Preview" : "●  Live") : latest ? "Stream delayed" : "Awaiting events";
  status.className = "status " + (age < 20000 ? "live" : "delayed");
  for (const [id,value] of Object.entries({total:number.format(total), alerts:number.format(alerts),
    urgent:number.format(data.mix.Urgent || 0), amount:money.format(data.flagged_amount),
    rate:total ? (100 * alerts / total).toFixed(1) + "% of transactions" : "No scored transactions",
    quality:data.preview ? "In-memory simulation" : "Rejected records · " + data.rejected,
    age:latest ? "Newest event at snapshot · " + Math.max(0, age / 1000).toFixed(1) + " s old" : "Waiting for events",
    updated:"Snapshot · " + clock(data.as_of,true),
    model:latest ? "Latest model · " + latest.model : "Waiting for model output"})) byId(id).textContent = value;
  for (const key of ["Urgent","Review","Routine"]) byId("m"+key).textContent = number.format(data.mix[key] || 0);
  draw(data.series); showRows();
}
async function refresh() {
  const ticket = ++request;
  try {
    const response = await fetch("/api/live?minutes=" + byId("window").value,
      {cache:"no-store", signal:AbortSignal.timeout(8000)});
    if (!response.ok) throw new Error("Unavailable");
    const data = await response.json();
    if (ticket === request) render(data);
  } catch {
    if (ticket === request) {
      byId("status").textContent = "Disconnected · retrying";
      byId("status").className = "status delayed";
    }
  }
}
for (const id of ["feed","queue"]) byId(id).onclick = () => {view = id; showRows();};
byId("window").onchange = refresh;
async function poll() { await refresh(); setTimeout(poll, 2000); }
showRows(); poll();
