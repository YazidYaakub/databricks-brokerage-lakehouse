"use strict";
const $ = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("en-US");
const show = (v) => (typeof v === "number" ? number.format(v) : v);

function element(tag, attributes = {}, text) {
  const svg = ["svg", "g", "rect", "path", "line", "text", "circle"].includes(tag);
  const e = svg ? document.createElementNS("http://www.w3.org/2000/svg", tag) : document.createElement(tag);
  for (const [k, v] of Object.entries(attributes)) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  return e;
}

function row(table, cells, numbersFrom) {
  const tr = element("tr");
  cells.forEach((c, i) => tr.append(element("td", i >= numbersFrom ? { class: "n" } : {}, show(c))));
  $(table).tBodies[0].append(tr);
}

function duration(seconds) {
  const minutes = Math.round(seconds / 60);
  return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
}

const CHECKS = [
  ["accounts", "Accounts, latest state"],
  ["account_history", "Accounts, full history"],
  ["client_orders", "Client orders accepted"],
  ["holdings", "Final holdings"],
  ["cash_entries", "Deposits and withdrawals"],
  ["breaks", "Differences from the bank statement"],
  ["quarantine", "Rejected records, by reason"],
];
const LATE = {
  minute_bars: "Minute bars",
  orders_filled_that_day: "Orders filled that day",
  average_slippage_bps: "Average slippage (hundredths of a percent)",
  closing_price: "Closing price used (USDT)",
  positions_value: "Value of customers' positions (USDT)",
  open_breaks: "Open differences from the bank statement",
};

function columns(title, unit, data) {
  const W = Math.min(960, document.querySelector("main").clientWidth - 40), H = 190, left = 46, bottom = 24, top = 10;
  const max = Math.max(...data.map((d) => d.value));
  const magnitude = 10 ** Math.floor(Math.log10(max));
  const step = [1, 2, 5, 10].map((m) => (m * magnitude) / 2).find((s) => max / s <= 4);
  const ceiling = Math.ceil(max / step) * step;
  const y = (v) => H - bottom - (v / ceiling) * (H - bottom - top);
  const short = (v) => (v >= 1e6 ? `${v / 1e6}M` : show(v));
  const svg = element("svg", { viewBox: `0 0 ${W} ${H}`, role: "group", "aria-label": title });
  for (let v = 0; v <= ceiling; v += step) {
    svg.append(element("line", { x1: left, x2: W, y1: y(v), y2: y(v) }));
    svg.append(element("text", { x: left - 8, y: y(v) + 4, "text-anchor": "end" }, short(v)));
  }
  const slot = (W - left) / data.length;
  const width = Math.min(24, slot - 2);
  const every = Math.ceil(data.length / (W / 90));
  data.forEach((d, i) => {
    const x = left + slot * i + (slot - width) / 2;
    const h = y(0) - y(d.value), r = Math.min(4, h);
    const label = `${d.label}: ${show(d.value)} ${unit}`;
    const hit = element("rect", { class: "hit", x: left + slot * i, y: top, width: slot, height: y(0) - top, tabindex: 0, role: "img", "aria-label": label });
    const place = () => {
      const box = hit.getBoundingClientRect();
      $("tip").textContent = label;
      $("tip").hidden = false;
      const half = $("tip").offsetWidth / 2;
      const middle = Math.min(Math.max(box.left + box.width / 2, half + 4), innerWidth - half - 4);
      $("tip").style.left = `${middle - half + scrollX}px`;
      $("tip").style.top = `${box.top + scrollY - 30}px`;
    };
    const hide = () => { $("tip").hidden = true; };
    hit.addEventListener("pointerenter", place);
    hit.addEventListener("focus", place);
    hit.addEventListener("pointerleave", hide);
    hit.addEventListener("blur", hide);
    svg.append(hit, element("path", {
      class: "bar", "pointer-events": "none",
      d: `M${x},${y(0)}v${-(h - r)}q0,${-r} ${r},${-r}h${width - 2 * r}q${r},0 ${r},${r}v${h - r}z`,
    }));
    if (i % every === 0) {
      svg.append(element("text", { x: x + width / 2, y: H - 6, "text-anchor": "middle" }, d.short));
    }
  });
  $("charts").append(element("h3", {}, title), svg);
}

function render(run, about) {
  const trades = run.rows["silver.market_trades"];
  const days = run.positions.days;
  const pairs = Object.keys(run.market.pairs).length;
  $("about").textContent =
    `${about.label}, recorded on ${about.recorded}: ${days} days of November 2026, ${pairs} trading pairs.`;
  const headline = [
    ["Real market trades", show(trades)],
    ["Client orders filled", show(run.fills.filled)],
    ["Job time", duration(about.job_seconds)],
  ];
  if (about.cost_usd) headline.push(["Azure cost, all test runs included", `$${about.cost_usd.toFixed(2)}`]);
  for (const [name, value] of headline) {
    const group = element("div");
    group.append(element("dt", {}, name), element("dd", {}, value));
    $("headline").append(group);
  }

  const bars = run.market.binance_bars;
  row("checks", ["Minute bars", "Binance's own one-minute bars", bars.compared, bars.different], 2);
  const skipped = run.fills.skipped_a_trade + run.fills.not_a_market_trade + run.fills.too_early;
  row("checks", ["Fills", "Binance's trade numbers: no earlier trade skipped", run.fills.filled, skipped], 2);
  for (const [key, name] of CHECKS) {
    const c = run.truth[key];
    row("checks", [name, "The generator's known answers", c.compared, c.different], 2);
  }

  const late = run.late;
  $("late-text").textContent =
    `The ${late.pair} trades and the bank statement for ${late.day} were held back until every other day was done. ` +
    "When they arrived, the affected tables corrected themselves.";
  for (const [key, name] of Object.entries(LATE)) {
    const [before, after] = [late.before[key], late.after[key]].map((v) =>
      typeof v === "string" ? new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }).format(v) : v);
    row("late", [name, before, after], 1);
  }

  const batches = run.batches.map((b) => ({
    batch: b.batch,
    late: b.batch.endsWith("-late"),
    seconds: Math.round(Object.values(b.seconds).reduce((a, s) => a + s, 0)),
    trades: run.market.batches?.[b.batch],
  })).sort((a, b) => a.late - b.late || a.batch.localeCompare(b.batch));
  const label = (b) => (b.late ? "Late files" : b.batch);
  const short = (b) => (b.late ? "Late" : String(Number(b.batch.slice(8))));
  const series = (key) => batches.map((b) => ({ label: label(b), short: short(b), value: b[key] }));
  if (batches.every((b) => b.trades)) columns("Market trades in each day's files", "trades", series("trades"));
  columns("Seconds to process each day", "seconds", series("seconds"));
  for (const b of batches) row("days", [label(b), b.trades ?? "–", b.seconds], 1);

  for (const [table, rows] of Object.entries(run.rows)) {
    const [layer, name] = table.split(".");
    row("tables", [layer[0].toUpperCase() + layer.slice(1), name.replaceAll("_", " "), rows], 2);
  }
  $("results").hidden = false;
}

const load = (file) => fetch(file).then((r) => (r.ok ? r.json() : Promise.reject(new Error(`${file}: ${r.status}`))));
Promise.all([load("results/run.json"), load("results/about.json")])
  .then(([run, about]) => { render(run, about); if (run.market.batches && run.late) startReplay(run); })
  .catch((e) => { $("about").textContent = `The results could not be loaded (${e.message}).`; });
