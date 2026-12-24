"use strict";
// Plays the recorded Run as an animation. Every number comes from results/run.json; only the speed is changed.
// Everything on screen is worked out from one value, the playback time, so pausing and dragging just work.
function startReplay(run) {
  const NODES = {
    binance: { title: "Binance trades" },
    files: { title: "Brokerage files" },
    lake: { title: "Landing area" },
    bronze: { title: "Raw copy", says: "Auto Loader finds the new files in the data lake and copies them into Delta Lake tables, exactly as they came." },
    market: { title: "Market trades", says: "Apache Spark cleans the trades and adds them up into minute bars." },
    accounts: { title: "Accounts", says: "A Delta Lake MERGE puts account changes back in the right order." },
    orders: { title: "Client orders", says: "Each client order is checked against its account." },
    fills: { title: "Fills", says: "Spark matches each order to the first market trade after it." },
    positions: { title: "Positions", says: "Each customer's holdings and profit are worked out." },
    ledger: { title: "Bank check", says: "The books are compared with the bank statement." },
  };
  const STEPS = ["bronze", "market", "accounts", "orders", "fills", "positions", "ledger"];
  const EDGES = [
    ["binance", "lake"], ["files", "lake"], ["lake", "bronze"], ["bronze", "market"], ["bronze", "accounts"], ["bronze", "orders"],
    ["accounts", "orders"], ["market", "fills"], ["orders", "fills"], ["fills", "positions"], ["fills", "ledger"], ["bronze", "ledger"],
  ];
  // The frames show where things live: everything but the sources is stored in the data lake, and Spark works on the tables.
  const WIDE = {
    w: 1060, h: 440, bw: 134, bh: 54, across: true,
    at: { binance: [68, 150], files: [68, 280], lake: [262, 215], bronze: [452, 215], market: [640, 120], orders: [640, 215], accounts: [640, 310], fills: [808, 167], positions: [976, 120], ledger: [976, 285] },
    heads: [["Sources", 68, 82], ["Bronze", 452, 82], ["Silver", 724, 82], ["Gold", 976, 82]],
    frames: [["Azure Data Lake Storage", 180, 2, 878, 436, 262], ["Apache Spark on Azure Databricks, Delta Lake tables", 370, 36, 680, 372, 710]],
  };
  const TALL = {
    w: 340, h: 640, bw: 98, bh: 50, across: false,
    at: { binance: [90, 28], files: [250, 28], lake: [170, 138], bronze: [170, 268], market: [62, 372], orders: [170, 372], accounts: [278, 372], fills: [116, 476], positions: [72, 580], ledger: [262, 580] },
    heads: [],
    frames: [["Azure Data Lake Storage", 1, 76, 338, 562, 170], ["Apache Spark, Delta Lake tables", 7, 192, 326, 438, 170]],
  };

  const days = run.batches.filter((b) => !b.batch.endsWith("-late")).sort((a, b) => a.batch.localeCompare(b.batch));
  const late = run.batches.find((b) => b.batch.endsWith("-late"));
  const trades = (b) => run.market.batches[b.batch];
  const total = (b) => Object.values(b.seconds).reduce((a, s) => a + s, 0);
  const dayName = (id) => `${Number(id.slice(8, 10))} November`;
  const million = (n) => `${(n / 1e6).toFixed(1)} million`;
  const busiest = days.reduce((a, b) => (trades(b) > trades(a) ? b : a));
  const quietest = days.reduce((a, b) => (trades(b) < trades(a) ? b : a));
  const heldBack = days.findIndex((b) => b.batch === run.late.day);

  // Playback seconds: the first day is slow enough to read, the held-back day pauses, the late files take their time.
  let clock = 0;
  const scenes = [...days.map((b, i) => [b, i === 0 ? 14 : i === heldBack ? 4.5 : 1.3]), [late, 10]].map(([b, length], i) => {
    const scene = { b, i, start: clock, length, late: b === late };
    clock += length;
    return scene;
  });
  const END = clock;
  const calm = matchMedia("(prefers-reduced-motion: reduce)");

  let layout, parts, bars, now = calm.matches ? END : 0, playing = false, last = 0;

  function build() {
    const width = $("replay").clientWidth;
    layout = width < 640 ? TALL : WIDE;
    const { w, h, bw, bh, at, across, heads, frames } = layout;
    const svg = $("diagram");
    svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
    svg.querySelectorAll("g").forEach((g) => g.remove());
    const areas = element("g"), lines = element("g"), dots = element("g"), boxes = element("g");
    svg.append(areas, lines, dots, boxes);
    for (const [text, x, y, width, height, middle] of frames) {
      areas.append(element("rect", { class: "area", x, y, width, height, rx: 12 }), element("text", { class: "place", x: middle, y: y + 22, "text-anchor": "middle" }, text));
    }
    parts = { nodes: {}, edges: [] };
    for (const [text, x, y] of heads) boxes.append(element("text", { class: "layer", x, y, "text-anchor": "middle" }, text));
    for (const [from, to] of EDGES) {
      const [a, b] = at[from], [c, d] = at[to];
      let path;
      if (from === "accounts") path = across ? `M${a},${b - bh / 2}V${d + bh / 2}` : `M${a - bw / 2},${b}H${c + bw / 2}`;
      else if (from === "bronze" && to === "ledger") {
        path = across ? `M${a},${b + bh / 2}V${h - 64}q0,14 14,14H${c - 14}q14,0 14,-14V${d + bh / 2}`
          : `M${a + bw / 2},${b}Q224,${b} 224,${b + 30}V${d - 60}Q224,${d - 42} ${c - 14},${d - bh / 2}`;
      } else if (across) {
        const x1 = a + bw / 2, x2 = c - bw / 2, m = (x1 + x2) / 2;
        path = `M${x1},${b}C${m},${b} ${m},${d} ${x2},${d}`;
      } else {
        const y1 = b + bh / 2, y2 = d - bh / 2, m = (y1 + y2) / 2;
        path = `M${a},${y1}C${a},${m} ${c},${m} ${c},${y2}`;
      }
      const line = element("path", { class: "edge", d: path });
      lines.append(line);
      const real = from === "binance" || from === "lake" || to === "market" || from === "market";
      const balls = Array.from({ length: 14 }, () => element("circle", { r: across ? 3.5 : 3, class: real ? "dot real" : "dot" }));
      dots.append(...balls);
      parts.edges.push({ from, to, line, balls, real, length: line.getTotalLength() });
    }
    for (const [id, node] of Object.entries(NODES)) {
      const [x, y] = at[id];
      const g = element("g", { class: "node" });
      const sub = element("text", { class: "sub", x, y: y + 16, "text-anchor": "middle" });
      g.append(element("rect", { x: x - bw / 2, y: y - bh / 2, width: bw, height: bh, rx: 8 }),
        element("text", { x, y: y - 3, "text-anchor": "middle" }, node.title), sub);
      boxes.append(g);
      parts.nodes[id] = { g, sub };
    }

    // One bar per day. The part that arrived late is drawn on top of its own day.
    const strip = $("strip"), H = 84, slot = width / days.length, max = trades(busiest) * 1.05;
    strip.setAttribute("viewBox", `0 0 ${width} ${H}`);
    strip.replaceChildren();
    const size = (n) => (n / max) * (H - 18);
    bars = days.map((b, i) => {
      const x = slot * i + 1, high = size(trades(b));
      const place = { x, y: H - 18 - high, width: slot - 2, height: high, rx: 2 };
      const bar = element("rect", { class: "played", ...place });
      strip.append(element("rect", { class: "ahead", ...place }), bar);
      if (i % (width < 640 ? 7 : 5) === 0 || i === heldBack) {
        if (i === heldBack || Math.abs(i - heldBack) > 1) strip.append(element("text", { x: x + (slot - 2) / 2, y: H - 3, "text-anchor": "middle" }, String(i + 1)));
      }
      return { bar, ...place };
    });
    const day = bars[heldBack], extra = Math.max(7, size(trades(late)));
    bars.gap = element("rect", { class: "gap", x: day.x + 0.5, y: day.y - extra - 2, width: day.width - 1, height: extra, rx: 2 });
    strip.append(bars.gap);
  }

  function slots(items) {
    $("counters").replaceChildren(...items.map(([name, value, was]) => {
      const group = element("div");
      const dd = element("dd", {}, value);
      if (was !== undefined) dd.prepend(element("s", {}, was), " ");
      group.append(element("dt", {}, name), dd);
      return group;
    }));
  }

  function draw() {
    const t = Math.min(now, END);
    const scene = scenes.findLast((s) => t >= s.start);
    const done = t >= END;
    const { b } = scene;
    const share = done ? 1 : (t - scene.start) / scene.length;

    // Which step is running, from the recorded seconds of that day.
    let step = -1, inside = 0, passed = 0;
    if (!done) {
      const at = share * total(b);
      for (const [i, name] of STEPS.entries()) {
        if (at < passed + b.seconds[name]) { step = i; inside = (at - passed) / b.seconds[name]; break; }
        passed += b.seconds[name];
      }
    }

    for (const [id, { g, sub }] of Object.entries(parts.nodes)) {
      const i = STEPS.indexOf(id);
      const source = i < 0;
      g.classList.toggle("on", source ? step === 0 : i === step);
      let text;
      if (id === "binance") text = scene.late ? "SOLUSDT, late" : `${million(trades(b))}`;
      else if (id === "lake") text = "new files";
      else if (id === "files") text = scene.late ? "bank statement" : scene.i === heldBack ? "no statement" : "orders, cash";
      else text = done || i < step ? `${b.seconds[id].toFixed(0)} s` : i === step ? `${(inside * b.seconds[id]).toFixed(0)} s` : "–";
      if (sub.textContent !== text) sub.textContent = text;
    }

    const volume = trades(b) / trades(busiest);
    for (const edge of parts.edges) {
      const on = step >= 0 && (edge.to === STEPS[step] || (step === 0 && edge.to === "lake"));
      edge.line.classList.toggle("on", on);
      const count = edge.real ? Math.max(3, Math.round(volume * edge.balls.length)) : 4;
      edge.balls.forEach((ball, i) => {
        const show = on && !calm.matches && i < count;
        ball.style.opacity = show ? 1 : 0;
        if (!show) return;
        const p = edge.line.getPointAtLength(((t * 0.9 + i / count) % 1) * edge.length);
        ball.setAttribute("cx", p.x);
        ball.setAttribute("cy", p.y);
      });
    }

    bars.forEach(({ bar, y, height }, i) => {
      const part = i < scene.i || done ? 1 : i === scene.i ? share : 0;
      bar.setAttribute("height", height * part);
      bar.setAttribute("y", y + height * (1 - part));
    });
    bars.gap.style.opacity = t >= scenes[heldBack].start ? 1 : 0;
    bars.gap.classList.toggle("filled", scene.late && (done || step > 0));

    const before = days.slice(0, scene.i);
    const sum = (f) => before.reduce((a, x) => a + f(x), 0);
    let title = scene.late ? "The late files arrive" : dayName(b.batch), says;
    if (done) {
      title = "The month is done";
      says = `${show(run.rows["silver.market_trades"])} real trades processed. Every check below found 0 differences.`;
    } else if (scene.late) {
      says = step < 1 ? `The missing ${run.late.pair} trades and bank statement for ${dayName(run.late.day)} are here.`
        : `Only what ${dayName(run.late.day)} affects is worked out again.`;
    } else if (scene.i === heldBack) says = `The ${run.late.pair} trades and the bank statement did not arrive. The pipeline carries on without them.`;
    else if (scene.i === 0) says = NODES[STEPS[Math.max(step, 0)]].says;
    else {
      const note = b === busiest ? "The busiest day: " : b === quietest ? "The quietest day: " : "";
      says = `${note}${million(trades(b))} trades, processed in ${Math.round(total(b))} seconds.`;
    }
    $("scene").textContent = title;
    $("says").textContent = says;

    if (scene.late) {
      // Each corrected number appears when the step that produces it has finished.
      const { before: was, after: is } = run.late;
      const ready = (name) => done || step > STEPS.indexOf(name);
      const percent = (v) => `${Number((v / 100).toPrecision(v < 1 ? 1 : 3))}%`; // recorded in hundredths of a percent
      const fixed = (name, key, format = show) => {
        const [x, y] = [was[key], is[key]].map((v) => format(Number(v)));
        return ready(name) ? [y, x] : [x];
      };
      slots([
        [`Orders filled, ${dayName(run.late.day)}`, ...fixed("fills", "orders_filled_that_day")],
        ["Average slippage", ...fixed("fills", "average_slippage_bps", percent)],
        ["Open bank differences", ...fixed("ledger", "open_breaks")],
      ]);
    } else {
      slots([
        ["Days done", `${scene.i} of ${days.length}`],
        ["Real trades processed", show(Math.round(sum(trades) + (step > 1 ? 1 : step === 1 ? inside : 0) * trades(b)))],
        ["Processing time", duration(sum(total) + share * total(b))],
      ]);
    }

    $("seek").value = t;
    $("seek").setAttribute("aria-valuetext", title);
    $("play").textContent = playing ? "Pause" : done ? "Play again" : t > 0 ? "Continue" : "Play the month";
  }

  function frame(stamp) {
    if (!playing) return;
    now += Math.min(Math.max(stamp - last, 0) / 1000, 0.1); // the first frame can predate play()
    last = stamp;
    if (now >= END) { now = END; playing = false; }
    draw();
    if (playing) requestAnimationFrame(frame);
  }
  function play() {
    if (now >= END) now = 0;
    playing = true;
    last = performance.now();
    requestAnimationFrame(frame);
    draw();
  }

  $("play").addEventListener("click", () => { if (playing) { playing = false; draw(); } else play(); });
  $("seek").max = END;
  $("seek").step = END / 59; // about one day per arrow key
  $("seek").addEventListener("input", (e) => { playing = false; now = Number(e.target.value); draw(); });
  $("replay").hidden = false;
  build();
  draw();
  let wide = $("replay").clientWidth;
  addEventListener("resize", () => {
    if ($("replay").clientWidth === wide) return;
    wide = $("replay").clientWidth;
    build();
    draw();
  });
  if (!calm.matches) play();
}
