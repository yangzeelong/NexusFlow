const state = {
  schemas: [],
  schemaByType: {},
  graph: {
    name: "web_demo",
    messageQueueCapacity: 16,
    queueFullPolicy: "block",
    enableMessageMetrics: false,
    modules: [],
    connections: [],
  },
  selectedNodeName: null,
  pipelineId: null,
  running: false,
  ws: null,
  lastSnapshot: null,
  lastMetrics: { counters: {}, summaries: {} },
  prevModuleTotals: {},
  prevSnapTsMs: 0,
  moduleRates: {},
  lastLogSeq: 0,
  connectingFrom: null,
  activeTab: "logs",
  view: { panX: 0, panY: 0, scale: 1.0 },
};

const el = (id) => document.getElementById(id);

function applyViewportTransform() {
  const vp = el("viewport");
  if (!vp) return;
  vp.style.transform = `translate(${state.view.panX}px, ${state.view.panY}px) scale(${state.view.scale})`;
  const badge = el("zoomBadge");
  if (badge) badge.textContent = `${Math.round(state.view.scale * 100)}%`;
}

function resetView() {
  state.view = { panX: 0, panY: 0, scale: 1.0 };
  applyViewportTransform();
}

function switchDrawerTab(tab) {
  state.activeTab = tab;
  el("tabLogs").classList.toggle("active", tab === "logs");
  el("tabMetrics").classList.toggle("active", tab === "metrics");
  el("eventLog").classList.toggle("hidden", tab !== "logs");
  el("metricsPanel").classList.toggle("hidden", tab !== "metrics");
  if (tab === "metrics") renderMetrics();
}

function renderMetrics() {
  const panel = el("metricsPanel");
  if (!panel) return;
  panel.innerHTML = "";
  const counters = state.lastMetrics?.counters || {};
  const summaries = state.lastMetrics?.summaries || {};
  const counterEntries = Object.entries(counters);
  const summaryEntries = Object.entries(summaries);

  const leftCol = document.createElement("div");
  const cTitle = document.createElement("div");
  cTitle.className = "palette-cat";
  cTitle.textContent = "Counters";
  leftCol.appendChild(cTitle);
  if (counterEntries.length === 0) {
    const empty = document.createElement("div");
    empty.className = "metrics-empty";
    empty.textContent = "No counters yet.";
    leftCol.appendChild(empty);
  } else {
    const tbl = document.createElement("table");
    tbl.className = "metrics-table";
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    for (const h of ["Name", "Total"]) {
      const th = document.createElement("th");
      th.textContent = h;
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    for (const [k, v] of counterEntries) {
      const tr = document.createElement("tr");
      const td1 = document.createElement("td");
      td1.textContent = k;
      const td2 = document.createElement("td");
      td2.textContent = String(v);
      tr.appendChild(td1);
      tr.appendChild(td2);
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    leftCol.appendChild(tbl);
  }

  const rightCol = document.createElement("div");
  const sTitle = document.createElement("div");
  sTitle.className = "palette-cat";
  sTitle.textContent = "Sample Summaries";
  rightCol.appendChild(sTitle);
  if (summaryEntries.length === 0) {
    const empty = document.createElement("div");
    empty.className = "metrics-empty";
    empty.textContent = "No sample summaries yet.";
    rightCol.appendChild(empty);
  } else {
    const tbl = document.createElement("table");
    tbl.className = "metrics-table";
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    for (const h of ["Name", "Items", "Avg", "P95", "P99", "Max"]) {
      const th = document.createElement("th");
      th.textContent = h;
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = document.createElement("tbody");
    for (const [k, s] of summaryEntries) {
      const tr = document.createElement("tr");
      const cells = [
        k,
        String(s.itemsTotal ?? 0),
        Number(s.average ?? 0).toFixed(3),
        Number(s.p95 ?? 0).toFixed(3),
        Number(s.p99 ?? 0).toFixed(3),
        Number(s.max ?? 0).toFixed(3),
      ];
      for (const c of cells) {
        const td = document.createElement("td");
        td.textContent = c;
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    rightCol.appendChild(tbl);
  }

  panel.appendChild(leftCol);
  panel.appendChild(rightCol);
}

function appendLog(level, message) {
  const log = el("eventLog");
  const line = document.createElement("div");
  line.className = `log-${level}`;
  const ts = new Date().toLocaleTimeString();
  line.textContent = `[${ts}] [${level}] ${message}`;
  log.appendChild(line);
  log.scrollTop = log.scrollHeight;
}

function showError(msg) {
  const b = el("errorBanner");
  if (!msg) {
    b.classList.add("hidden");
    b.textContent = "";
  } else {
    b.classList.remove("hidden");
    b.textContent = msg;
  }
}

function setRunState(label, cls = "") {
  const pill = el("runStatePill");
  pill.textContent = label;
  pill.className = `status-pill ${cls}`;
  el("btnStart").disabled = state.running;
  el("btnStop").disabled = !state.running;
  el("btnPush").disabled = !state.running;
}

function buildGraphDocument() {
  return {
    schemaVersion: "1.0",
    graph: {
      name: state.graph.name,
      messageQueueCapacity: Number(state.graph.messageQueueCapacity),
      queueFullPolicy: state.graph.queueFullPolicy,
      enableMessageMetrics: Boolean(state.graph.enableMessageMetrics),
      modules: state.graph.modules.map((m) => ({
        name: m.name,
        class: m.class,
        config: { ...m.config },
        ui: { x: Math.round(m.ui.x), y: Math.round(m.ui.y) },
      })),
      connections: state.graph.connections.map((c) => ({ from: c.from, to: c.to })),
    },
  };
}

function loadDemoGraph() {
  if (state.running) return;
  state.graph = {
    name: "vision_demo",
    messageQueueCapacity: 16,
    queueFullPolicy: "block",
    enableMessageMetrics: false,
    modules: [
      { name: "src", class: "PassiveSource", config: {}, ui: { x: 60, y: 140 } },
      { name: "scale", class: "ScaleNode", config: { factor: 2.0, delayMs: 0 }, ui: { x: 320, y: 140 } },
      { name: "offset", class: "OffsetNode", config: { bias: 1.0 }, ui: { x: 580, y: 140 } },
      { name: "sink", class: "SinkNode", config: { maxHistory: 50 }, ui: { x: 840, y: 140 } },
    ],
    connections: [
      { from: "src", to: "scale" },
      { from: "scale", to: "offset" },
      { from: "offset", to: "sink" },
    ],
  };
  state.selectedNodeName = null;
  state.lastSnapshot = null;
  state.lastMetrics = { counters: {}, summaries: {} };
  state.moduleRates = {};
  showError(null);
  renderAll();
  if (state.activeTab === "metrics") renderMetrics();
  appendLog("INFO", "Loaded demo 4-stage pipeline.");
}

function addNodeFromSchema(schema) {
  if (state.running) {
    appendLog("ERROR", "Stop the running pipeline before editing topology.");
    return;
  }
  let idx = 1;
  const base = schema.type.toLowerCase().replace(/node$/, "");
  let name = `${base}_${idx}`;
  while (state.graph.modules.some((m) => m.name === name)) {
    idx += 1;
    name = `${base}_${idx}`;
  }
  const cfg = {};
  for (const p of schema.params || []) {
    if (p.default !== undefined) cfg[p.name] = p.default;
  }
  const offset = (state.graph.modules.length % 6) * 35;
  state.graph.modules.push({
    name,
    class: schema.type,
    config: cfg,
    ui: { x: 80 + offset * 2, y: 80 + offset },
  });
  state.selectedNodeName = name;
  renderAll();
}

function renderPalette() {
  const container = el("modulePalette");
  container.innerHTML = "";
  const groups = {};
  for (const s of state.schemas) {
    const cat = s.category || "other";
    (groups[cat] = groups[cat] || []).push(s);
  }
  for (const [cat, items] of Object.entries(groups)) {
    const h = document.createElement("div");
    h.className = "palette-cat";
    h.textContent = cat;
    container.appendChild(h);
    for (const s of items) {
      const card = document.createElement("div");
      card.className = "palette-item";
      const nameDiv = document.createElement("div");
      nameDiv.className = "mod-name";
      nameDiv.textContent = s.type;
      const descDiv = document.createElement("div");
      descDiv.className = "mod-desc";
      descDiv.textContent = s.description || "";
      card.appendChild(nameDiv);
      card.appendChild(descDiv);
      card.onclick = () => addNodeFromSchema(s);
      container.appendChild(card);
    }
  }
}

function getModuleTelemetry(name) {
  if (!state.lastSnapshot || !state.lastSnapshot.modules) return null;
  return state.lastSnapshot.modules.find((m) => m.name === name) || null;
}

function getEdgeTelemetry(from, to) {
  if (!state.lastSnapshot || !state.lastSnapshot.edges) return null;
  return state.lastSnapshot.edges.find((e) => e.from === from && e.to === to) || null;
}

function renderNodes() {
  const layer = el("nodeLayer");
  layer.innerHTML = "";
  for (const mod of state.graph.modules) {
    const node = document.createElement("div");
    node.className = "node";
    if (state.selectedNodeName === mod.name) node.classList.add("selected");

    const tele = getModuleTelemetry(mod.name);
    if (tele && tele.failedTotal > 0) node.classList.add("error");

    node.style.left = `${mod.ui.x}px`;
    node.style.top = `${mod.ui.y}px`;

    const rate = state.moduleRates[mod.name];
    const rateStr = rate !== undefined ? ` ${rate.toFixed(1)}/s` : "";
    const metricText = tele
      ? `ok:${tele.succeededTotal}${rateStr} err:${tele.failedTotal}`
      : "ready";

    const portIn = document.createElement("div");
    portIn.className = "port port-in";
    portIn.dataset.port = "in";

    const header = document.createElement("div");
    header.className = "node-header";
    const titleDiv = document.createElement("div");
    titleDiv.className = "node-title";
    titleDiv.textContent = mod.name;
    const typeDiv = document.createElement("div");
    typeDiv.className = "node-type";
    typeDiv.textContent = mod.class;
    header.appendChild(titleDiv);
    header.appendChild(typeDiv);

    const bodyDiv = document.createElement("div");
    bodyDiv.className = "node-body";
    const paramSpan = document.createElement("span");
    paramSpan.textContent = `${Object.keys(mod.config).length} params`;
    const metricsSpan = document.createElement("span");
    metricsSpan.className = "node-metrics";
    metricsSpan.textContent = metricText;
    bodyDiv.appendChild(paramSpan);
    bodyDiv.appendChild(metricsSpan);

    const portOut = document.createElement("div");
    portOut.className = "port port-out";
    portOut.dataset.port = "out";

    node.appendChild(portIn);
    node.appendChild(header);
    node.appendChild(bodyDiv);
    node.appendChild(portOut);

    node.addEventListener("mousedown", (ev) => {
      if (ev.target.classList.contains("port")) return;
      ev.stopPropagation();
      state.selectedNodeName = mod.name;
      renderInspector();
      document.querySelectorAll(".node").forEach((n) => n.classList.remove("selected"));
      node.classList.add("selected");

      const startX = ev.clientX;
      const startY = ev.clientY;
      const origX = mod.ui.x;
      const origY = mod.ui.y;
      const onMove = (mEv) => {
        const invScale = 1.0 / (state.view.scale || 1.0);
        mod.ui.x = Math.max(10, origX + (mEv.clientX - startX) * invScale);
        mod.ui.y = Math.max(10, origY + (mEv.clientY - startY) * invScale);
        node.style.left = `${mod.ui.x}px`;
        node.style.top = `${mod.ui.y}px`;
        renderEdges();
      };
      const onUp = () => {
        window.removeEventListener("mousemove", onMove);
        window.removeEventListener("mouseup", onUp);
      };
      window.addEventListener("mousemove", onMove);
      window.addEventListener("mouseup", onUp);
    });

    const outPort = node.querySelector(".port-out");
    outPort.addEventListener("mousedown", (ev) => {
      ev.stopPropagation();
      if (state.running) return;
      state.connectingFrom = mod.name;
    });

    const inPort = node.querySelector(".port-in");
    inPort.addEventListener("mouseup", (ev) => {
      ev.stopPropagation();
      if (state.running || !state.connectingFrom) return;
      const from = state.connectingFrom;
      state.connectingFrom = null;
      if (from === mod.name) return;
      const dup = state.graph.connections.some((c) => c.from === from && c.to === mod.name);
      if (!dup) {
        state.graph.connections.push({ from, to: mod.name });
        renderEdges();
      }
    });

    layer.appendChild(node);
  }
}

function renderEdges() {
  const svg = el("edgeLayer");
  svg.innerHTML = "";
  const byName = Object.fromEntries(state.graph.modules.map((m) => [m.name, m]));

  for (const conn of state.graph.connections) {
    const src = byName[conn.from];
    const dst = byName[conn.to];
    if (!src || !dst) continue;

    const x1 = src.ui.x + 196;
    const y1 = src.ui.y + 34;
    const x2 = dst.ui.x;
    const y2 = dst.ui.y + 34;
    const dx = Math.max(50, Math.abs(x2 - x1) * 0.5);
    const d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;

    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    path.setAttribute("d", d);
    path.setAttribute("class", "edge-path");

    const tele = getEdgeTelemetry(conn.from, conn.to);
    if (tele && tele.capacity > 0) {
      const ratio = tele.size / tele.capacity;
      if (ratio >= 0.85) path.classList.add("hot");
      else if (ratio >= 0.5) path.classList.add("warn");
    }

    path.addEventListener("mousedown", (ev) => ev.stopPropagation());
    path.addEventListener("click", (ev) => {
      ev.stopPropagation();
      if (state.running) return;
      state.graph.connections = state.graph.connections.filter(
        (c) => !(c.from === conn.from && c.to === conn.to)
      );
      renderEdges();
    });
    svg.appendChild(path);

    if (tele) {
      const mx = (x1 + x2) / 2;
      const my = (y1 + y2) / 2 - 6;
      const bg = document.createElementNS("http://www.w3.org/2000/svg", "rect");
      bg.setAttribute("x", mx - 38);
      bg.setAttribute("y", my - 11);
      bg.setAttribute("width", 76);
      bg.setAttribute("height", 16);
      bg.setAttribute("class", "edge-label-bg");
      svg.appendChild(bg);

      const txt = document.createElementNS("http://www.w3.org/2000/svg", "text");
      txt.setAttribute("x", mx);
      txt.setAttribute("y", my + 1);
      txt.setAttribute("class", "edge-label");
      txt.textContent = `${tele.size}/${tele.capacity} m:${tele.maxSize}`;
      svg.appendChild(txt);
    }
  }
}

function renderInspector() {
  const title = el("inspectorTitle");
  const body = el("inspectorBody");
  body.innerHTML = "";

  const mod = state.graph.modules.find((m) => m.name === state.selectedNodeName);
  if (!mod) {
    title.textContent = "Graph Settings";

    const fName = document.createElement("div");
    fName.className = "field";
    const lName = document.createElement("label");
    lName.textContent = "Graph Name";
    const iName = document.createElement("input");
    iName.value = state.graph.name;
    iName.oninput = (e) => (state.graph.name = e.target.value);
    fName.appendChild(lName);
    fName.appendChild(iName);

    const fCap = document.createElement("div");
    fCap.className = "field";
    const lCap = document.createElement("label");
    lCap.textContent = "Edge Queue Capacity";
    const iCap = document.createElement("input");
    iCap.type = "number";
    iCap.min = "1";
    iCap.value = String(state.graph.messageQueueCapacity);
    iCap.oninput = (e) => (state.graph.messageQueueCapacity = Math.max(1, parseInt(e.target.value || "1", 10)));
    fCap.appendChild(lCap);
    fCap.appendChild(iCap);

    const fPol = document.createElement("div");
    fPol.className = "field";
    const lPol = document.createElement("label");
    lPol.textContent = "Queue Full Policy";
    const sPol = document.createElement("select");
    for (const optVal of ["block", "drop", "dropOldest"]) {
      const opt = document.createElement("option");
      opt.value = optVal;
      opt.textContent = optVal;
      opt.selected = state.graph.queueFullPolicy === optVal;
      sPol.appendChild(opt);
    }
    sPol.onchange = (e) => (state.graph.queueFullPolicy = e.target.value);
    fPol.appendChild(lPol);
    fPol.appendChild(sPol);

    body.appendChild(fName);
    body.appendChild(fCap);
    body.appendChild(fPol);
    return;
  }

  title.textContent = `Node: ${mod.name}`;
  const schema = state.schemaByType[mod.class] || { params: [] };

  const nameField = document.createElement("div");
  nameField.className = "field";
  const nameLabel = document.createElement("label");
  nameLabel.textContent = "Instance Name";
  const nameInput = document.createElement("input");
  nameInput.value = mod.name;
  nameInput.disabled = state.running;
  nameField.appendChild(nameLabel);
  nameField.appendChild(nameInput);
  body.appendChild(nameField);
  nameInput.onchange = (e) => {
    const newName = e.target.value.trim();
    if (!newName || state.graph.modules.some((m) => m.name === newName)) {
      e.target.value = mod.name;
      return;
    }
    const oldName = mod.name;
    mod.name = newName;
    state.selectedNodeName = newName;
    for (const c of state.graph.connections) {
      if (c.from === oldName) c.from = newName;
      if (c.to === oldName) c.to = newName;
    }
    renderAll();
  };

  for (const p of schema.params || []) {
    const f = document.createElement("div");
    f.className = "field";
    const val = mod.config[p.name] !== undefined ? mod.config[p.name] : p.default ?? "";
    const lbl = document.createElement("label");
    lbl.textContent = `${p.name} (${p.type})`;
    const inp = document.createElement("input");
    inp.type = p.type === "int" || p.type === "float" ? "number" : "text";
    inp.step = "any";
    inp.value = String(val);
    inp.disabled = state.running;
    inp.oninput = (e) => {
      if (p.type === "int") mod.config[p.name] = parseInt(e.target.value || "0", 10);
      else if (p.type === "float") mod.config[p.name] = parseFloat(e.target.value || "0");
      else mod.config[p.name] = e.target.value;
    };
    f.appendChild(lbl);
    f.appendChild(inp);
    body.appendChild(f);
  }

  if (!state.running) {
    const delBtn = document.createElement("button");
    delBtn.className = "btn btn-danger";
    delBtn.textContent = "Delete Node";
    delBtn.onclick = () => {
      state.graph.modules = state.graph.modules.filter((m) => m.name !== mod.name);
      state.graph.connections = state.graph.connections.filter(
        (c) => c.from !== mod.name && c.to !== mod.name
      );
      state.selectedNodeName = null;
      renderAll();
    };
    body.appendChild(delBtn);
  }
}

function renderAll() {
  renderNodes();
  renderEdges();
  renderInspector();
}

async function apiJson(url, options = {}) {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const data = await res.json();
  if (!res.ok) {
    const err = data?.detail?.error?.message || data?.detail || res.statusText;
    throw new Error(typeof err === "string" ? err : JSON.stringify(err));
  }
  return data;
}

function connectTelemetry(pipelineId) {
  if (state.ws) state.ws.close();
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/api/pipelines/${pipelineId}/telemetry?intervalMs=400`);
  state.ws = ws;
  el("telemetryMeta").textContent = `Connected (${pipelineId})`;

  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.type !== "snapshot") return;
    const nowMs = msg.tsMs || Date.now();
    if (state.prevSnapTsMs > 0 && nowMs > state.prevSnapTsMs) {
      const dtSec = (nowMs - state.prevSnapTsMs) / 1000.0;
      const nextRates = {};
      for (const m of msg.snapshot.modules || []) {
        const prev = state.prevModuleTotals[m.name];
        if (prev !== undefined) {
          nextRates[m.name] = Math.max(0, (m.processTotal - prev) / dtSec);
        }
      }
      state.moduleRates = nextRates;
    }
    state.prevSnapTsMs = nowMs;
    state.prevModuleTotals = Object.fromEntries(
      (msg.snapshot.modules || []).map((m) => [m.name, m.processTotal])
    );
    state.lastSnapshot = msg.snapshot;
    if (msg.metrics) {
      state.lastMetrics = msg.metrics;
      if (state.activeTab === "metrics") renderMetrics();
    }

    for (const rec of msg.logs || []) {
      if (rec.seq > state.lastLogSeq) {
        state.lastLogSeq = rec.seq;
        appendLog(rec.level || "INFO", `[C++] ${rec.message}`);
      }
    }

    if (msg.snapshot.code !== "SUCCESS") {
      showError(`Runtime Error (${msg.snapshot.code}): ${msg.snapshot.msg}`);
      setRunState("FAILED", "failed");
    }
    el("telemetryMeta").textContent = `Live | id=${pipelineId} | code=${msg.snapshot.code}`;
    renderNodes();
    renderEdges();
  };
  ws.onclose = () => {
    el("telemetryMeta").textContent = "Disconnected";
  };
}

async function handleStart() {
  showError(null);
  let createdId = null;
  try {
    const created = await apiJson("/api/pipelines", {
      method: "POST",
      body: JSON.stringify(buildGraphDocument()),
    });
    createdId = created.pipelineId;
    state.pipelineId = createdId;
    state.prevModuleTotals = {};
    state.prevSnapTsMs = 0;
    state.moduleRates = {};
    state.lastMetrics = { counters: {}, summaries: {} };
    state.lastLogSeq = 0;
    if (state.activeTab === "metrics") renderMetrics();
    await apiJson(`/api/pipelines/${createdId}/start`, { method: "POST" });
    state.running = true;
    setRunState("RUNNING", "running");
    appendLog("INFO", `Started pipeline '${created.name}' (id=${createdId}).`);
    connectTelemetry(createdId);
    renderInspector();
  } catch (err) {
    if (createdId) {
      try {
        await apiJson(`/api/pipelines/${createdId}`, { method: "DELETE" });
      } catch (_) {}
      state.pipelineId = null;
    }
    showError(err.message);
    appendLog("ERROR", err.message);
  }
}

async function handleStop() {
  if (!state.pipelineId) return;
  try {
    const res = await apiJson(`/api/pipelines/${state.pipelineId}/stop`, { method: "POST" });
    state.lastSnapshot = res.snapshot;
    await apiJson(`/api/pipelines/${state.pipelineId}`, { method: "DELETE" });
    if (state.ws) state.ws.close();
    state.ws = null;
    state.pipelineId = null;
    state.running = false;
    setRunState("STOPPED", "");
    appendLog("INFO", `Stopped in ${res.snapshot.stopPipelineMs} ms.`);
    renderAll();
  } catch (err) {
    showError(err.message);
    appendLog("ERROR", err.message);
  }
}

async function handlePush() {
  if (!state.pipelineId) return;
  const passive = state.graph.modules.find((m) => state.schemaByType[m.class]?.isPassiveSource);
  if (!passive) {
    showError("No PassiveSource node found in graph.");
    return;
  }
  try {
    const raw = el("pushPayload").value.trim();
    const payload = JSON.parse(raw);
    const res = await apiJson(`/api/pipelines/${state.pipelineId}/push`, {
      method: "POST",
      body: JSON.stringify({ sourceName: passive.name, payload }),
    });
    appendLog("INFO", `Push(${passive.name}) -> ${res.result}`);
  } catch (err) {
    showError(err.message);
    appendLog("ERROR", err.message);
  }
}

async function bootstrap() {
  const health = await apiJson("/api/health");
  el("versionBadge").textContent = `v${health.version}`;
  const mods = await apiJson("/api/modules");
  state.schemas = mods.modules;
  state.schemaByType = Object.fromEntries(mods.modules.map((m) => [m.type, m]));
  renderPalette();
  loadDemoGraph();

  el("canvasWrap").addEventListener("mousedown", (ev) => {
    if (ev.button !== 0) return;
    if (ev.target.closest("#errorBanner") || ev.target.classList.contains("edge-path")) return;
    state.selectedNodeName = null;
    state.connectingFrom = null;
    renderAll();

    const startX = ev.clientX;
    const startY = ev.clientY;
    const origPanX = state.view.panX;
    const origPanY = state.view.panY;
    const onMove = (mEv) => {
      state.view.panX = origPanX + (mEv.clientX - startX);
      state.view.panY = origPanY + (mEv.clientY - startY);
      applyViewportTransform();
    };
    const onUp = () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  });

  el("canvasWrap").addEventListener(
    "wheel",
    (ev) => {
      ev.preventDefault();
      const rect = el("canvasWrap").getBoundingClientRect();
      const mx = ev.clientX - rect.left;
      const my = ev.clientY - rect.top;
      const oldScale = state.view.scale;
      const factor = ev.deltaY < 0 ? 1.1 : 1 / 1.1;
      const nextScale = Math.min(2.5, Math.max(0.35, oldScale * factor));
      state.view.panX = mx - ((mx - state.view.panX) / oldScale) * nextScale;
      state.view.panY = my - ((my - state.view.panY) / oldScale) * nextScale;
      state.view.scale = nextScale;
      applyViewportTransform();
    },
    { passive: false }
  );

  el("btnDemo").onclick = loadDemoGraph;
  el("btnResetView").onclick = resetView;
  el("tabLogs").onclick = () => switchDrawerTab("logs");
  el("tabMetrics").onclick = () => switchDrawerTab("metrics");
  el("btnStart").onclick = handleStart;
  el("btnStop").onclick = handleStop;
  el("btnPush").onclick = handlePush;
  applyViewportTransform();

  el("btnValidate").onclick = async () => {
    showError(null);
    const res = await apiJson("/api/pipelines/validate", {
      method: "POST",
      body: JSON.stringify(buildGraphDocument()),
    });
    if (res.valid) appendLog("INFO", "Graph validation passed.");
    else {
      showError(res.error.message);
      appendLog("ERROR", res.error.message);
    }
  };

  el("btnExport").onclick = () => {
    const blob = new Blob([JSON.stringify(buildGraphDocument(), null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `${state.graph.name || "pipeline"}.json`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };

  el("btnImport").onclick = () => {
    if (state.running) {
      appendLog("ERROR", "Stop the running pipeline before importing JSON.");
      return;
    }
    el("fileInput").click();
  };
  el("fileInput").onchange = async (e) => {
    const file = e.target.files[0];
    e.target.value = "";
    if (!file) return;
    try {
      const text = await file.text();
      const doc = JSON.parse(text);
      if (!doc || !doc.graph || !Array.isArray(doc.graph.modules)) {
        throw new Error("Invalid JSON graph: missing graph.modules array.");
      }
      doc.graph.modules = doc.graph.modules.map((m, i) => ({
        name: String(m.name || `node_${i + 1}`),
        class: String(m.class || ""),
        config: m.config && typeof m.config === "object" ? m.config : {},
        ui: m.ui && typeof m.ui === "object" ? m.ui : { x: 60 + i * 240, y: 120 },
      }));
      doc.graph.connections = Array.isArray(doc.graph.connections) ? doc.graph.connections : [];
      state.graph = doc.graph;
      state.selectedNodeName = null;
      state.lastSnapshot = null;
      state.lastMetrics = { counters: {}, summaries: {} };
      state.moduleRates = {};
      showError(null);
      renderAll();
      if (state.activeTab === "metrics") renderMetrics();
      appendLog("INFO", `Imported graph '${doc.graph.name}'.`);
    } catch (err) {
      showError(err.message);
      appendLog("ERROR", `Import failed: ${err.message}`);
    }
  };
}

bootstrap().catch((err) => appendLog("ERROR", `Bootstrap failed: ${err.message}`));
