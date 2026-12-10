(() => {
  "use strict";

  const FIXED_TELEMETRY_COLS = [
    "time", "channel", "device", "publish_mode", "device_type", "device_name"
  ];
  const HIDDEN_TELEMETRY_COLS = new Set(["serial_number"]);
  const FIXED_ALERT_COLS = ["time", "channel", "device", "rule_name", "severity", "status", "message", "publish_mode"];
  const CHART_PALETTE = [
    "#2563eb", "#059669", "#d97706", "#dc2626", "#7c3aed",
    "#0891b2", "#db2777", "#65a30d", "#ea580c", "#4f46e5"
  ];
  const THEME_STORAGE_KEY = "kepware_explorer_theme";

  const state = {
    activeTab: "onboarding",
    telemetryRows: [],
    alertRows: [],
    snapshots: [],
    onboardedDevices: [],
    numericTags: [],
    selectedTags: new Set(),
    tagsInitialized: false,
    discoveredChannels: new Set(),
    discoveredDevices: new Set(),
    refreshTimerId: null,
    chartMeta: null
  };

  const els = {
    mqttPill: document.getElementById("mqttPill"),
    influxPill: document.getElementById("influxPill"),
    lastUpdatedPill: document.getElementById("lastUpdatedPill"),
    autoRefreshSelect: document.getElementById("autoRefreshSelect"),
    refreshNowBtn: document.getElementById("refreshNowBtn"),
    themeToggleBtn: document.getElementById("themeToggleBtn"),

    kpiTarget: document.getElementById("kpiTarget"),
    kpiCycleWrites: document.getElementById("kpiCycleWrites"),
    kpiOnChangeWrites: document.getElementById("kpiOnChangeWrites"),
    kpiFailedWrites: document.getElementById("kpiFailedWrites"),
    kpiMessagesReceived: document.getElementById("kpiMessagesReceived"),
    kpiLiveDevices: document.getElementById("kpiLiveDevices"),
    snapshotCountBadge: document.getElementById("snapshotCountBadge"),
    onboardedCountBadge: document.getElementById("onboardedCountBadge"),

    channelOptions: document.getElementById("channelOptions"),
    deviceOptions: document.getElementById("deviceOptions"),

    tabButtons: Array.from(document.querySelectorAll(".tab-btn")),
    tabPanels: {
      telemetry: document.getElementById("tab-telemetry"),
      snapshots: document.getElementById("tab-snapshots"),
      alerts: document.getElementById("tab-alerts"),
      onboarding: document.getElementById("tab-onboarding")
    },

    telemetryFilterForm: document.getElementById("telemetryFilterForm"),
    filterChannel: document.getElementById("filterChannel"),
    filterDevice: document.getElementById("filterDevice"),
    filterDeviceType: document.getElementById("filterDeviceType"),
    filterMode: document.getElementById("filterMode"),
    filterRange: document.getElementById("filterRange"),
    filterLimit: document.getElementById("filterLimit"),
    filterMvel: document.getElementById("filterMvel"),
    customWindowFields: document.getElementById("customWindowFields"),
    filterStart: document.getElementById("filterStart"),
    filterStop: document.getElementById("filterStop"),
    exportCsvBtn: document.getElementById("exportCsvBtn"),
    resetFiltersBtn: document.getElementById("resetFiltersBtn"),
    telemetryError: document.getElementById("telemetryError"),

    tagSelector: document.getElementById("tagSelector"),
    selectAllTagsBtn: document.getElementById("selectAllTagsBtn"),
    clearTagsBtn: document.getElementById("clearTagsBtn"),
    chartSubtitle: document.getElementById("chartSubtitle"),
    telemetryChart: document.getElementById("telemetryChart"),
    chartEmpty: document.getElementById("chartEmpty"),
    chartTooltip: document.getElementById("chartTooltip"),

    telemetryRowBadge: document.getElementById("telemetryRowBadge"),
    telemetryQuickSearch: document.getElementById("telemetryQuickSearch"),
    telemetryTable: document.getElementById("telemetryTable"),
    telemetryEmpty: document.getElementById("telemetryEmpty"),

    refreshSnapshotsBtn: document.getElementById("refreshSnapshotsBtn"),
    snapshotsError: document.getElementById("snapshotsError"),
    snapshotsGrid: document.getElementById("snapshotsGrid"),
    snapshotsEmpty: document.getElementById("snapshotsEmpty"),

    alertKpiTriggered: document.getElementById("alertKpiTriggered"),
    alertKpiInfluxWrites: document.getElementById("alertKpiInfluxWrites"),
    alertKpiActive: document.getElementById("alertKpiActive"),
    alertKpiTable: document.getElementById("alertKpiTable"),
    alertsFilterForm: document.getElementById("alertsFilterForm"),
    alertChannel: document.getElementById("alertChannel"),
    alertDevice: document.getElementById("alertDevice"),
    alertSeverity: document.getElementById("alertSeverity"),
    alertStatus: document.getElementById("alertStatus"),
    alertRange: document.getElementById("alertRange"),
    alertLimit: document.getElementById("alertLimit"),
    exportAlertsCsvBtn: document.getElementById("exportAlertsCsvBtn"),
    alertsError: document.getElementById("alertsError"),
    alertsRowBadge: document.getElementById("alertsRowBadge"),
    alertsQuickSearch: document.getElementById("alertsQuickSearch"),
    alertsTable: document.getElementById("alertsTable"),
    alertsEmpty: document.getElementById("alertsEmpty"),

    onboardingUploadForm: document.getElementById("onboardingUploadForm"),
    onboardingCsvFile: document.getElementById("onboardingCsvFile"),
    previewOnboardingBtn: document.getElementById("previewOnboardingBtn"),
    importOnboardingBtn: document.getElementById("importOnboardingBtn"),
    onboardingError: document.getElementById("onboardingError"),
    onboardingNotice: document.getElementById("onboardingNotice"),
    onboardingReportCard: document.getElementById("onboardingReportCard"),
    onboardingReportTitle: document.getElementById("onboardingReportTitle"),
    onboardingSummaryPills: document.getElementById("onboardingSummaryPills"),
    onboardingReportTable: document.getElementById("onboardingReportTable"),
    onboardedDevicesBadge: document.getElementById("onboardedDevicesBadge"),
    onboardingQuickSearch: document.getElementById("onboardingQuickSearch"),
    refreshOnboardedBtn: document.getElementById("refreshOnboardedBtn"),
    onboardedDevicesTable: document.getElementById("onboardedDevicesTable"),
    onboardedDevicesEmpty: document.getElementById("onboardedDevicesEmpty")
  };

  function escapeHtml(value) {
    return String(value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  async function fetchJson(url, options = {}) {
    const response = await fetch(url, {
      ...options,
      headers: { Accept: "application/json", ...(options.headers || {}) }
    });
    const rawText = await response.text();
    let payload = null;
    if (rawText) {
      try {
        payload = JSON.parse(rawText);
      } catch (_) {
        payload = null;
      }
    }
    if (!response.ok) {
      const msg = (payload && (payload.message || payload.error)) || rawText || `HTTP ${response.status}`;
      const code = payload && payload.errorCode ? `[${payload.errorCode}] ` : "";
      const corr = payload && payload.correlationId ? ` (correlationId: ${payload.correlationId})` : "";
      throw new Error(`${code}${msg}${corr}`);
    }
    return payload;
  }

  function showError(bannerEl, err) {
    bannerEl.textContent = err instanceof Error ? err.message : String(err);
    bannerEl.classList.remove("hidden");
  }

  function clearError(bannerEl) {
    bannerEl.textContent = "";
    bannerEl.classList.add("hidden");
  }

  function formatNumber(val) {
    if (typeof val !== "number" || !Number.isFinite(val)) {
      return String(val);
    }
    if (Number.isInteger(val)) {
      return val.toLocaleString();
    }
    return Number(val.toFixed(4)).toString();
  }

  function formatTimestamp(isoString) {
    if (!isoString) {
      return { display: "--", title: "" };
    }
    const date = new Date(isoString);
    if (Number.isNaN(date.getTime())) {
      return { display: String(isoString), title: String(isoString) };
    }
    const pad = (n, w = 2) => String(n).padStart(w, "0");
    const display =
      `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ` +
      `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`;
    return { display, title: isoString };
  }

  function formatShortTime(isoString) {
    const date = new Date(isoString);
    if (Number.isNaN(date.getTime())) {
      return String(isoString || "");
    }
    const pad = (n) => String(n).padStart(2, "0");
    return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
  }

  function registerSuggestions(rows) {
    let changed = false;
    for (const row of rows) {
      if (row.channel && !state.discoveredChannels.has(row.channel)) {
        state.discoveredChannels.add(row.channel);
        changed = true;
      }
      if (row.device && !state.discoveredDevices.has(row.device)) {
        state.discoveredDevices.add(row.device);
        changed = true;
      }
    }
    if (!changed) {
      return;
    }
    els.channelOptions.innerHTML = Array.from(state.discoveredChannels)
      .sort()
      .map((c) => `<option value="${escapeHtml(c)}"></option>`)
      .join("");
    els.deviceOptions.innerHTML = Array.from(state.discoveredDevices)
      .sort()
      .map((d) => `<option value="${escapeHtml(d)}"></option>`)
      .join("");
  }

  function setPill(el, text, kind) {
    el.textContent = text;
    el.className = `pill pill-${kind}`;
  }

  async function loadStatus() {
    const status = await fetchJson("/api/telemetry/status");
    const mqttText = !status.mqttEnabled
      ? "MQTT: Disabled"
      : status.mqttConnected
        ? "MQTT: Connected"
        : "MQTT: Disconnected";
    const mqttKind = !status.mqttEnabled ? "neutral" : status.mqttConnected ? "ok" : "err";
    setPill(els.mqttPill, mqttText, mqttKind);

    const influxText = status.influxDbEnabled
      ? `InfluxDB 3: Ready (${status.influxDbDatabase || "--"})`
      : "InfluxDB 3: Disabled";
    setPill(els.influxPill, influxText, status.influxDbEnabled ? "ok" : "warn");

    els.lastUpdatedPill.textContent = `Updated: ${formatShortTime(new Date().toISOString())}`;

    els.kpiTarget.textContent = `${status.influxDbDatabase || "--"} / ${status.influxDbTable || "--"}`;
    els.kpiTarget.title = status.influxDbHost || "";
    els.kpiCycleWrites.textContent = formatNumber(status.cycleWrites ?? 0);
    els.kpiOnChangeWrites.textContent = formatNumber(status.onChangeWrites ?? 0);
    els.kpiFailedWrites.textContent = formatNumber(status.failedWrites ?? 0);
    els.kpiMessagesReceived.textContent = formatNumber(status.messagesReceived ?? 0);

    const snapshots = Array.isArray(status.snapshots) ? status.snapshots : [];
    state.snapshots = snapshots;
    els.kpiLiveDevices.textContent = String(snapshots.length);
    els.snapshotCountBadge.textContent = String(snapshots.length);

    registerSuggestions(snapshots);
    if (state.activeTab === "snapshots") {
      renderSnapshots(snapshots);
    }
  }

  function buildTelemetryParams({ forExport = false } = {}) {
    const params = new URLSearchParams();
    const channel = els.filterChannel.value.trim();
    const device = els.filterDevice.value.trim();
    const deviceType = els.filterDeviceType ? els.filterDeviceType.value.trim() : "";
    const mode = els.filterMode.value;
    const range = els.filterRange.value;
    const limit = els.filterLimit.value;

    if (channel) params.set("channel", channel);
    if (device) params.set("device", device);
    if (deviceType) params.set("deviceType", deviceType);
    if (mode) params.set("mode", mode);

    if (range === "custom") {
      const start = els.filterStart.value.trim();
      const stop = els.filterStop.value.trim();
      if (!start) {
        throw new Error("Start timestamp is required when Time Range is set to Custom UTC window.");
      }
      params.set("start", start);
      if (stop) params.set("stop", stop);
    } else if (range) {
      params.set("range", range);
    }

    params.set("limit", forExport ? String(Math.max(Number(limit) || 1000, 1000)) : limit);

    if (forExport) {
      const expr = els.filterMvel.value.trim();
      if (expr) params.set("expression", expr);
    }
    return params;
  }

  async function loadTelemetry() {
    clearError(els.telemetryError);
    try {
      const params = buildTelemetryParams();
      const rows = await fetchJson(`/api/telemetry/query?${params.toString()}`);
      state.telemetryRows = Array.isArray(rows) ? rows : [];
      registerSuggestions(state.telemetryRows);
      updateNumericTags(state.telemetryRows);
      renderTagSelector();
      renderTelemetryTable();
      renderChart();
    } catch (err) {
      showError(els.telemetryError, err);
    }
  }

  function updateNumericTags(rows) {
    const numericSet = new Set();
    for (const row of rows) {
      for (const [key, value] of Object.entries(row)) {
        if (FIXED_TELEMETRY_COLS.includes(key) || HIDDEN_TELEMETRY_COLS.has(key)) continue;
        if (typeof value === "number" && Number.isFinite(value)) {
          numericSet.add(key);
        }
      }
    }
    const tags = Array.from(numericSet).sort((a, b) => a.localeCompare(b));
    state.numericTags = tags;

    if (!state.tagsInitialized && tags.length > 0) {
      tags.slice(0, 4).forEach((t) => state.selectedTags.add(t));
      state.tagsInitialized = true;
    } else {
      for (const existing of Array.from(state.selectedTags)) {
        if (!numericSet.has(existing)) {
          state.selectedTags.delete(existing);
        }
      }
    }
  }

  function getTagColor(tagName) {
    const idx = Math.max(0, state.numericTags.indexOf(tagName));
    return CHART_PALETTE[idx % CHART_PALETTE.length];
  }

  function renderTagSelector() {
    if (state.numericTags.length === 0) {
      els.tagSelector.innerHTML = "";
      return;
    }
    els.tagSelector.innerHTML = state.numericTags
      .map((tag) => {
        const checked = state.selectedTags.has(tag);
        const color = getTagColor(tag);
        return `
          <label class="tag-chip ${checked ? "selected" : ""}">
            <input type="checkbox" data-tag="${escapeHtml(tag)}" ${checked ? "checked" : ""} />
            <span class="chip-swatch" style="background:${color}"></span>
            <span class="mono">${escapeHtml(tag)}</span>
          </label>
        `;
      })
      .join("");
  }

  function hasDisplayValue(val) {
    return val !== null && val !== undefined && val !== "";
  }

  function collectColumns(rows, fixedOrder, hiddenCols = null) {
    const present = new Set();
    const populated = new Set();
    for (const row of rows) {
      for (const [k, v] of Object.entries(row)) {
        if (hiddenCols && hiddenCols.has(k)) continue;
        present.add(k);
        if (hasDisplayValue(v)) {
          populated.add(k);
        }
      }
    }
    const visible = populated.size > 0 ? populated : present;
    const ordered = fixedOrder.filter((col) => visible.has(col));
    const extras = Array.from(visible)
      .filter((col) => !fixedOrder.includes(col))
      .sort((a, b) => a.localeCompare(b));
    return [...ordered, ...extras];
  }

  function formatCellHtml(col, val) {
    if (val === null || val === undefined || val === "") {
      return '<span style="color:var(--text-subtle)">--</span>';
    }
    if (col === "time" || col.endsWith("_at")) {
      const ts = formatTimestamp(val);
      return `<span class="mono" title="${escapeHtml(ts.title)}">${escapeHtml(ts.display)}</span>`;
    }
    if (col === "publish_mode") {
      const kind = val === "CYCLE" ? "info" : "teal";
      return `<span class="pill pill-${kind}">${escapeHtml(val)}</span>`;
    }
    if (col === "severity") {
      const kind = val === "CRITICAL" ? "err" : val === "WARNING" ? "warn" : "info";
      return `<span class="pill pill-${kind}">${escapeHtml(val)}</span>`;
    }
    if (col === "status") {
      const kind = val === "OPEN" ? "err" : val === "ACKNOWLEDGED" ? "warn" : "ok";
      return `<span class="pill pill-${kind}">${escapeHtml(val)}</span>`;
    }
    if (typeof val === "number") {
      return escapeHtml(formatNumber(val));
    }
    if (typeof val === "boolean") {
      return `<span class="pill ${val ? "pill-ok" : "pill-neutral"}">${val}</span>`;
    }
    return escapeHtml(val);
  }

  function filterRowsBySearch(rows, searchText) {
    const query = searchText.trim().toLowerCase();
    if (!query) return rows;
    return rows.filter((row) =>
      Object.values(row).some((v) => v !== null && v !== undefined && String(v).toLowerCase().includes(query))
    );
  }

  function renderDynamicTable({ rows, fixedOrder, hiddenCols = null, tableEl, emptyEl, badgeEl, searchText }) {
    const filtered = filterRowsBySearch(rows, searchText);
    const total = rows.length;
    badgeEl.textContent = filtered.length === total ? `${total} rows` : `${filtered.length} / ${total} rows`;

    const thead = tableEl.querySelector("thead");
    const tbody = tableEl.querySelector("tbody");

    if (filtered.length === 0) {
      thead.innerHTML = "";
      tbody.innerHTML = "";
      emptyEl.classList.remove("hidden");
      return;
    }

    emptyEl.classList.add("hidden");
    const cols = collectColumns(filtered, fixedOrder, hiddenCols);

    thead.innerHTML = `<tr>${cols.map((c) => `<th>${escapeHtml(c)}</th>`).join("")}</tr>`;
    tbody.innerHTML = filtered
      .map((row) => {
        const cells = cols
          .map((col) => {
            const val = row[col];
            const isNum = typeof val === "number";
            return `<td class="${isNum ? "num" : ""}">${formatCellHtml(col, val)}</td>`;
          })
          .join("");
        return `<tr>${cells}</tr>`;
      })
      .join("");
  }

  function renderTelemetryTable() {
    renderDynamicTable({
      rows: state.telemetryRows,
      fixedOrder: FIXED_TELEMETRY_COLS,
      hiddenCols: HIDDEN_TELEMETRY_COLS,
      tableEl: els.telemetryTable,
      emptyEl: els.telemetryEmpty,
      badgeEl: els.telemetryRowBadge,
      searchText: els.telemetryQuickSearch.value
    });
  }

  function renderChart() {
    const canvas = els.telemetryChart;
    const activeTags = state.numericTags.filter((t) => state.selectedTags.has(t));

    // Query returns newest-first; plot chronologically (oldest -> newest)
    const points = state.telemetryRows
      .slice()
      .reverse()
      .map((row, idx) => {
        const ms = Date.parse(row.time);
        return {
          idx,
          timeMs: Number.isFinite(ms) ? ms : idx,
          rawTime: row.time || "",
          row
        };
      });

    if (points.length === 0 || activeTags.length === 0) {
      state.chartMeta = null;
      const ctx = canvas.getContext("2d");
      ctx.clearRect(0, 0, canvas.width, canvas.height);
      els.chartEmpty.textContent =
        points.length === 0
          ? "No numeric telemetry points to plot for the selected filters."
          : "Select at least one tag above to display its trend.";
      els.chartEmpty.classList.remove("hidden");
      els.chartTooltip.classList.add("hidden");
      els.chartSubtitle.textContent = "Select numeric tags to plot chronologically";
      return;
    }

    els.chartEmpty.classList.add("hidden");
    els.chartSubtitle.textContent = `Plotting ${activeTags.length} tag(s) across ${points.length} point(s)`;

    const rect = canvas.parentElement.getBoundingClientRect();
    const width = Math.max(300, Math.floor(rect.width));
    const height = Math.max(220, Math.floor(rect.height));
    const dpr = window.devicePixelRatio || 1;
    canvas.width = width * dpr;
    canvas.height = height * dpr;

    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const pad = { top: 16, right: 20, bottom: 32, left: 62 };
    const plotW = Math.max(40, width - pad.left - pad.right);
    const plotH = Math.max(40, height - pad.top - pad.bottom);

    let yMin = Infinity;
    let yMax = -Infinity;
    for (const pt of points) {
      for (const tag of activeTags) {
        const val = pt.row[tag];
        if (typeof val === "number" && Number.isFinite(val)) {
          if (val < yMin) yMin = val;
          if (val > yMax) yMax = val;
        }
      }
    }

    if (!Number.isFinite(yMin) || !Number.isFinite(yMax)) {
      els.chartEmpty.classList.remove("hidden");
      return;
    }
    if (yMin === yMax) {
      const delta = Math.abs(yMin) > 0 ? Math.abs(yMin) * 0.1 : 1;
      yMin -= delta;
      yMax += delta;
    } else {
      const margin = (yMax - yMin) * 0.08;
      yMin -= margin;
      yMax += margin;
    }

    const styles = getComputedStyle(document.documentElement);
    const gridColor = styles.getPropertyValue("--grid-line").trim() || "rgba(148,163,184,0.25)";
    const textColor = styles.getPropertyValue("--text-subtle").trim() || "#64748b";

    // Horizontal grid & Y ticks
    const yTicks = 5;
    ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (let i = 0; i <= yTicks; i++) {
      const ratio = i / yTicks;
      const y = pad.top + plotH - ratio * plotH;
      const val = yMin + ratio * (yMax - yMin);

      ctx.strokeStyle = gridColor;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();

      ctx.fillStyle = textColor;
      ctx.fillText(formatNumber(val), pad.left - 8, y);
    }

    const xAt = (i) =>
      points.length === 1 ? pad.left + plotW / 2 : pad.left + (i / (points.length - 1)) * plotW;
    const yAt = (val) => pad.top + plotH - ((val - yMin) / (yMax - yMin)) * plotH;

    // X-axis ticks
    const xTickCount = Math.min(points.length, 6);
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    for (let i = 0; i < xTickCount; i++) {
      const idx =
        xTickCount === 1
          ? 0
          : Math.round((i * (points.length - 1)) / (xTickCount - 1));
      const x = xAt(idx);
      ctx.fillStyle = textColor;
      ctx.fillText(formatShortTime(points[idx].rawTime), x, pad.top + plotH + 8);
    }

    // Series lines
    for (const tag of activeTags) {
      const color = getTagColor(tag);
      ctx.strokeStyle = color;
      ctx.fillStyle = color;
      ctx.lineWidth = 2;
      ctx.beginPath();
      let started = false;
      let drawnCount = 0;
      for (let i = 0; i < points.length; i++) {
        const val = points[i].row[tag];
        if (typeof val !== "number" || !Number.isFinite(val)) {
          started = false;
          continue;
        }
        const x = xAt(i);
        const y = yAt(val);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
        drawnCount++;
      }
      ctx.stroke();

      if (points.length <= 35 || drawnCount <= 2) {
        for (let i = 0; i < points.length; i++) {
          const val = points[i].row[tag];
          if (typeof val !== "number" || !Number.isFinite(val)) continue;
          ctx.beginPath();
          ctx.arc(xAt(i), yAt(val), 3, 0, Math.PI * 2);
          ctx.fill();
        }
      }
    }

    state.chartMeta = { points, activeTags, pad, plotW, plotH, width, height, xAt };
  }

  function handleChartMouseMove(event) {
    const meta = state.chartMeta;
    if (!meta || meta.points.length === 0) {
      els.chartTooltip.classList.add("hidden");
      return;
    }

    const rect = els.telemetryChart.getBoundingClientRect();
    const mouseX = event.clientX - rect.left;
    const mouseY = event.clientY - rect.top;

    if (
      mouseX < meta.pad.left - 8 ||
      mouseX > meta.pad.left + meta.plotW + 8 ||
      mouseY < meta.pad.top ||
      mouseY > meta.pad.top + meta.plotH
    ) {
      els.chartTooltip.classList.add("hidden");
      return;
    }

    let nearestIdx = 0;
    let bestDist = Infinity;
    for (let i = 0; i < meta.points.length; i++) {
      const dist = Math.abs(meta.xAt(i) - mouseX);
      if (dist < bestDist) {
        bestDist = dist;
        nearestIdx = i;
      }
    }

    const pt = meta.points[nearestIdx];
    const ts = formatTimestamp(pt.rawTime);
    const rowsHtml = meta.activeTags
      .map((tag) => {
        const val = pt.row[tag];
        const color = getTagColor(tag);
        const formatted = typeof val === "number" ? formatNumber(val) : "--";
        return `
          <div class="tooltip-row">
            <span class="tooltip-name">
              <span class="chip-swatch" style="background:${color}"></span>
              <span class="mono">${escapeHtml(tag)}</span>
            </span>
            <strong class="mono">${escapeHtml(formatted)}</strong>
          </div>
        `;
      })
      .join("");

    els.chartTooltip.innerHTML = `
      <div class="tooltip-time mono">${escapeHtml(ts.display)}</div>
      ${rowsHtml}
    `;
    els.chartTooltip.classList.remove("hidden");

    const tipW = els.chartTooltip.offsetWidth || 190;
    const left = mouseX + 14 + tipW > meta.width ? Math.max(8, mouseX - tipW - 14) : mouseX + 14;
    const top = Math.max(8, Math.min(meta.height - 90, mouseY - 12));
    els.chartTooltip.style.left = `${left}px`;
    els.chartTooltip.style.top = `${top}px`;
  }

  async function loadSnapshots() {
    clearError(els.snapshotsError);
    try {
      const snapshots = await fetchJson("/api/telemetry/snapshots");
      state.snapshots = Array.isArray(snapshots) ? snapshots : [];
      els.snapshotCountBadge.textContent = String(state.snapshots.length);
      els.kpiLiveDevices.textContent = String(state.snapshots.length);
      registerSuggestions(state.snapshots);
      renderSnapshots(state.snapshots);
    } catch (err) {
      showError(els.snapshotsError, err);
    }
  }

  function renderSnapshots(snapshots) {
    if (!snapshots || snapshots.length === 0) {
      els.snapshotsGrid.innerHTML = "";
      els.snapshotsEmpty.classList.remove("hidden");
      return;
    }

    els.snapshotsEmpty.classList.add("hidden");
    els.snapshotsGrid.innerHTML = snapshots
      .map((snap) => {
        const ts = formatTimestamp(snap.lastUpdatedAt);
        const statusClass = snap.complete ? "pill-ok" : "pill-warn";
        const statusLabel = snap.complete
          ? `Complete (${snap.tagCount}/${snap.expectedTags})`
          : `Buffering (${snap.tagCount}/${snap.expectedTags})`;
        const tagEntries = Object.entries(snap.tags || {}).sort(([a], [b]) => a.localeCompare(b));
        const tagRows = tagEntries
          .map(
            ([tag, val]) => `
              <tr>
                <td class="mono">${escapeHtml(tag)}</td>
                <td class="num">${typeof val === "number" ? escapeHtml(formatNumber(val)) : escapeHtml(val)}</td>
              </tr>
            `
          )
          .join("");

        return `
          <article class="card snapshot-card">
            <div class="snapshot-head">
              <div>
                <h3 class="snapshot-title mono">${escapeHtml(snap.channel)}.${escapeHtml(snap.device)}</h3>
                <div class="snapshot-meta mono" title="${escapeHtml(ts.title)}">Last update: ${escapeHtml(ts.display)}</div>
              </div>
              <span class="pill ${statusClass}">${escapeHtml(statusLabel)}</span>
            </div>
            <div class="snapshot-tags">
              <table>
                <thead><tr><th>Tag</th><th style="text-align:right">Value</th></tr></thead>
                <tbody>${tagRows || '<tr><td colspan="2" class="empty-state">No tags</td></tr>'}</tbody>
              </table>
            </div>
            <div class="snapshot-foot">
              <button
                type="button"
                class="btn btn-secondary btn-xs view-device-btn"
                data-channel="${escapeHtml(snap.channel)}"
                data-device="${escapeHtml(snap.device)}">
                View in InfluxDB 3
              </button>
            </div>
          </article>
        `;
      })
      .join("");
  }

  async function loadAlerts() {
    clearError(els.alertsError);
    try {
      const [status, rows] = await Promise.all([
        fetchJson("/api/alerts/status"),
        fetchAlertsTimeseries()
      ]);

      els.alertKpiTriggered.textContent = formatNumber(status.alertsTriggered ?? 0);
      els.alertKpiInfluxWrites.textContent = formatNumber(status.influxAlertWrites ?? 0);
      els.alertKpiActive.textContent = formatNumber(status.activeFiringAlerts ?? 0);
      els.alertKpiTable.textContent = status.influxDbAlertsTable || "--";

      state.alertRows = Array.isArray(rows) ? rows : [];
      renderAlertsTable();
    } catch (err) {
      showError(els.alertsError, err);
    }
  }

  function buildAlertParams() {
    const params = new URLSearchParams();
    const channel = els.alertChannel.value.trim();
    const device = els.alertDevice.value.trim();
    const severity = els.alertSeverity.value;
    const status = els.alertStatus.value;
    const range = els.alertRange.value;
    const limit = els.alertLimit.value;

    if (channel) params.set("channel", channel);
    if (device) params.set("device", device);
    if (severity) params.set("severity", severity);
    if (status) params.set("status", status);
    if (range) params.set("range", range);
    if (limit) params.set("limit", limit);
    return params;
  }

  async function fetchAlertsTimeseries() {
    const params = buildAlertParams();
    return fetchJson(`/api/alerts/timeseries?${params.toString()}`);
  }

  function renderAlertsTable() {
    renderDynamicTable({
      rows: state.alertRows,
      fixedOrder: FIXED_ALERT_COLS,
      tableEl: els.alertsTable,
      emptyEl: els.alertsEmpty,
      badgeEl: els.alertsRowBadge,
      searchText: els.alertsQuickSearch.value
    });
  }

  function switchTab(tabName) {
    state.activeTab = tabName;
    els.tabButtons.forEach((btn) => {
      const active = btn.dataset.tab === tabName;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
    });

    Object.entries(els.tabPanels).forEach(([name, panel]) => {
      const active = name === tabName;
      panel.classList.toggle("active", active);
      panel.classList.toggle("hidden", !active);
      panel.hidden = !active;
    });

    if (tabName === "telemetry") {
      loadTelemetry();
    } else if (tabName === "snapshots") {
      loadSnapshots();
    } else if (tabName === "alerts") {
      loadAlerts();
    } else if (tabName === "onboarding") {
      loadOnboardedDevices();
    }
  }

  async function loadOnboardedDevices() {
    clearError(els.onboardingError);
    try {
      const devices = await fetchJson("/api/onboarding/devices");
      state.onboardedDevices = Array.isArray(devices) ? devices : [];
      if (els.onboardedCountBadge) {
        els.onboardedCountBadge.textContent = String(state.onboardedDevices.length);
      }
      registerSuggestions(
        state.onboardedDevices.map((d) => ({ channel: d.kepwareChannel, device: d.kepwareDevice }))
      );
      renderOnboardedDevices();
    } catch (err) {
      showError(els.onboardingError, err);
    }
  }

  function renderOnboardedDevices() {
    const query = (els.onboardingQuickSearch ? els.onboardingQuickSearch.value : "").trim().toLowerCase();
    const rows = state.onboardedDevices.filter((d) => {
      if (!query) return true;
      return [d.serialNumber, d.deviceName, d.deviceType, d.kepwareChannel, d.kepwareDevice]
        .some((v) => v && String(v).toLowerCase().includes(query));
    });

    els.onboardedDevicesBadge.textContent =
      rows.length === state.onboardedDevices.length
        ? `${rows.length} devices`
        : `${rows.length} / ${state.onboardedDevices.length} devices`;

    const tbody = els.onboardedDevicesTable.querySelector("tbody");
    if (rows.length === 0) {
      tbody.innerHTML = "";
      els.onboardedDevicesEmpty.classList.remove("hidden");
      return;
    }

    els.onboardedDevicesEmpty.classList.add("hidden");
    tbody.innerHTML = rows
      .map((d) => {
        const statusKind = d.status === "PROVISIONED" ? "ok" : d.status === "PARTIAL" ? "warn" : "err";
        const modeKind = d.publishMode === "CYCLE" ? "info" : "teal";
        const monitors = Array.isArray(d.monitors) ? d.monitors.map((m) => m.metricName) : [];
        const ts = formatTimestamp(d.updatedAt);
        return `
          <tr>
            <td class="mono">${escapeHtml(d.serialNumber)}</td>
            <td>${escapeHtml(d.deviceName)}</td>
            <td><span class="pill pill-neutral">${escapeHtml(d.deviceType)}</span></td>
            <td><span class="pill pill-${modeKind}">${escapeHtml(d.publishMode || "--")}</span></td>
            <td><span class="pill pill-${statusKind}" title="${escapeHtml(d.lastError || "")}">${escapeHtml(d.status)}</span></td>
            <td class="mono">${escapeHtml(monitors.join(", ") || "--")}</td>
            <td class="mono" title="${escapeHtml(ts.title)}">${escapeHtml(ts.display)}</td>
            <td class="onboarding-actions-cell">
              <button type="button" class="btn btn-secondary btn-xs view-onboarded-btn"
                title="View Telemetry"
                data-serial="${escapeHtml(d.serialNumber)}"
                data-channel="${escapeHtml(d.kepwareChannel)}"
                data-device="${escapeHtml(d.kepwareDevice)}">Telemetry</button>
              <a class="btn btn-ghost btn-xs" href="/api/onboarding/devices/${encodeURIComponent(d.serialNumber)}/export/csv">CSV</a>
              <button type="button" class="btn btn-danger btn-xs delete-onboarded-btn"
                data-serial="${escapeHtml(d.serialNumber)}"
                data-name="${escapeHtml(d.deviceName || d.serialNumber)}"
                data-channel="${escapeHtml(d.kepwareChannel || "")}">Delete</button>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  async function deleteOnboardedDevice(serialNumber, deviceName, channel, triggerBtn) {
    const label = deviceName && deviceName !== serialNumber
      ? `${deviceName} (${serialNumber})`
      : serialNumber;
    const confirmed = window.confirm(
      `Delete onboarded device "${label}"?\n\n`
      + `This will remove its Kepware IoT Gateway items, its dedicated channel (${channel || serialNumber}), `
      + "and the onboarding registry record. Historical telemetry in InfluxDB 3 will be kept."
    );
    if (!confirmed) return;

    clearError(els.onboardingError);
    if (els.onboardingNotice) clearError(els.onboardingNotice);
    if (triggerBtn) {
      triggerBtn.disabled = true;
      triggerBtn.textContent = "Deleting...";
    }
    try {
      const result = await fetchJson(
        `/api/onboarding/devices/${encodeURIComponent(serialNumber)}?deleteFromKepware=true`,
        { method: "DELETE" }
      );
      if (els.onboardingNotice) {
        const itemCount = Array.isArray(result.deletedIotItems) ? result.deletedIotItems.length : 0;
        const channelNote = result.kepwareChannelDeleted
          ? `channel ${result.kepwareChannel} deleted`
          : `channel ${result.kepwareChannel} was already absent`;
        const warnText = Array.isArray(result.warnings) && result.warnings.length > 0
          ? ` (${result.warnings.join("; ")})`
          : "";
        els.onboardingNotice.textContent =
          `Deleted ${result.serialNumber}: removed ${itemCount} IoT item(s), ${channelNote}${warnText}.`;
        els.onboardingNotice.classList.remove("hidden");
      }
      await loadOnboardedDevices();
      loadStatus();
    } catch (err) {
      showError(els.onboardingError, err);
      if (triggerBtn) {
        triggerBtn.disabled = false;
        triggerBtn.textContent = "Delete";
      }
    }
  }

  async function submitOnboardingCsv(dryRun) {
    clearError(els.onboardingError);
    if (els.onboardingNotice) clearError(els.onboardingNotice);
    const file = els.onboardingCsvFile && els.onboardingCsvFile.files && els.onboardingCsvFile.files[0];
    if (!file) {
      showError(els.onboardingError, "Please choose a CSV file to upload.");
      return;
    }

    const formData = new FormData();
    formData.append("file", file);

    els.previewOnboardingBtn.disabled = true;
    els.importOnboardingBtn.disabled = true;
    try {
      const response = await fetch(`/api/onboarding/import?dryRun=${dryRun ? "true" : "false"}`, {
        method: "POST",
        body: formData
      });
      const rawText = await response.text();
      let payload = null;
      if (rawText) {
        try {
          payload = JSON.parse(rawText);
        } catch (_) {
          payload = null;
        }
      }
      if (!response.ok) {
        const msg = (payload && (payload.message || payload.error)) || rawText || `HTTP ${response.status}`;
        throw new Error(msg);
      }
      renderOnboardingReport(payload);
      if (!dryRun) {
        await loadOnboardedDevices();
      }
    } catch (err) {
      showError(els.onboardingError, err);
    } finally {
      els.previewOnboardingBtn.disabled = false;
      els.importOnboardingBtn.disabled = false;
    }
  }

  function renderOnboardingReport(report) {
    if (!report) return;
    els.onboardingReportCard.classList.remove("hidden");
    els.onboardingReportTitle.textContent = report.dryRun
      ? `Dry-Run Preview (${report.totalCsvRows} CSV rows)`
      : `Import Complete (${report.totalCsvRows} CSV rows)`;

    els.onboardingSummaryPills.innerHTML = [
      `<span class="pill pill-ok">${report.dryRun ? "Planned Create" : "Created"}: ${report.created}</span>`,
      `<span class="pill pill-info">${report.dryRun ? "Planned Update" : "Updated"}: ${report.updated}</span>`,
      `<span class="pill pill-neutral">Unchanged: ${report.unchanged}</span>`,
      `<span class="pill ${report.failed > 0 ? "pill-err" : "pill-neutral"}">Failed: ${report.failed}</span>`
    ].join("");

    const tbody = els.onboardingReportTable.querySelector("tbody");
    const items = Array.isArray(report.results) ? report.results : [];
    tbody.innerHTML = items
      .map((r) => {
        const actionKind =
          r.action === "FAILED"
            ? "err"
            : r.action === "UNCHANGED"
              ? "neutral"
              : r.action === "UPDATED" || r.action === "PLANNED_UPDATE"
                ? "info"
                : "ok";
        const monitors = [
          ...(r.monitorsCreated || []).map((m) => `+${m}`),
          ...(r.monitorsExisting || [])
        ];
        const target = r.kepwareDevice || "--";
        const notes = [
          r.error ? `ERROR: ${r.error}` : null,
          ...(r.warnings || []).map((w) => `WARN: ${w}`)
        ]
          .filter(Boolean)
          .join(" | ");
        return `
          <tr>
            <td class="mono">${escapeHtml(r.serialNumber || "--")}</td>
            <td>${escapeHtml(r.deviceType || "--")}</td>
            <td>${escapeHtml(r.deviceName || "--")}</td>
            <td><span class="pill pill-${actionKind}">${escapeHtml(r.action)}</span></td>
            <td>${r.publishMode ? `<span class="pill pill-${r.publishMode === "CYCLE" ? "info" : "teal"}">${escapeHtml(r.publishMode)}</span>` : "--"}</td>
            <td class="mono">${escapeHtml(target)}</td>
            <td class="mono">${escapeHtml(monitors.join(", ") || "--")}</td>
            <td>${escapeHtml(notes || "OK")}</td>
          </tr>
        `;
      })
      .join("");
  }

  async function refreshActiveView() {
    try {
      await loadStatus();
    } catch (err) {
      showError(els.telemetryError, err);
    }
    if (state.activeTab === "telemetry") {
      await loadTelemetry();
    } else if (state.activeTab === "snapshots") {
      await loadSnapshots();
    } else if (state.activeTab === "alerts") {
      await loadAlerts();
    } else if (state.activeTab === "onboarding") {
      await loadOnboardedDevices();
    }
  }

  function configureAutoRefresh() {
    if (state.refreshTimerId !== null) {
      clearInterval(state.refreshTimerId);
      state.refreshTimerId = null;
    }
    const intervalMs = Number(els.autoRefreshSelect.value) || 0;
    if (intervalMs > 0) {
      state.refreshTimerId = setInterval(() => {
        refreshActiveView();
      }, intervalMs);
    }
  }

  function applyTheme(theme) {
    const isDark = theme === "dark";
    document.documentElement.setAttribute("data-theme", isDark ? "dark" : "light");
    els.themeToggleBtn.textContent = isDark ? "Light mode" : "Dark mode";
    localStorage.setItem(THEME_STORAGE_KEY, isDark ? "dark" : "light");
    if (state.activeTab === "telemetry") {
      renderChart();
    }
  }

  function bindEvents() {
    els.tabButtons.forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
    });

    els.refreshNowBtn.addEventListener("click", refreshActiveView);
    els.autoRefreshSelect.addEventListener("change", configureAutoRefresh);
    els.themeToggleBtn.addEventListener("click", () => {
      const current = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
      applyTheme(current === "dark" ? "light" : "dark");
    });

    els.filterRange.addEventListener("change", () => {
      const isCustom = els.filterRange.value === "custom";
      els.customWindowFields.classList.toggle("hidden", !isCustom);
    });

    els.telemetryFilterForm.addEventListener("submit", (e) => {
      e.preventDefault();
      loadTelemetry();
    });

    els.resetFiltersBtn.addEventListener("click", () => {
      els.telemetryFilterForm.reset();
      els.filterRange.value = "-15m";
      els.filterLimit.value = "50";
      els.customWindowFields.classList.add("hidden");
      els.telemetryQuickSearch.value = "";
      loadTelemetry();
    });

    els.exportCsvBtn.addEventListener("click", () => {
      clearError(els.telemetryError);
      try {
        const params = buildTelemetryParams({ forExport: true });
        window.location.href = `/api/telemetry/export/csv?${params.toString()}`;
      } catch (err) {
        showError(els.telemetryError, err);
      }
    });

    els.tagSelector.addEventListener("change", (e) => {
      const input = e.target;
      if (input && input.matches("input[type='checkbox'][data-tag]")) {
        const tag = input.dataset.tag;
        if (input.checked) {
          state.selectedTags.add(tag);
        } else {
          state.selectedTags.delete(tag);
        }
        renderTagSelector();
        renderChart();
      }
    });

    els.selectAllTagsBtn.addEventListener("click", () => {
      state.numericTags.forEach((t) => state.selectedTags.add(t));
      renderTagSelector();
      renderChart();
    });

    els.clearTagsBtn.addEventListener("click", () => {
      state.selectedTags.clear();
      renderTagSelector();
      renderChart();
    });

    els.telemetryQuickSearch.addEventListener("input", renderTelemetryTable);

    els.telemetryChart.addEventListener("mousemove", handleChartMouseMove);
    els.telemetryChart.addEventListener("mouseleave", () => {
      els.chartTooltip.classList.add("hidden");
    });

    els.refreshSnapshotsBtn.addEventListener("click", loadSnapshots);
    els.snapshotsGrid.addEventListener("click", (e) => {
      const btn = e.target.closest(".view-device-btn");
      if (!btn) return;
      els.filterChannel.value = btn.dataset.channel || "";
      els.filterDevice.value = btn.dataset.device || "";
      switchTab("telemetry");
    });

    els.alertsFilterForm.addEventListener("submit", (e) => {
      e.preventDefault();
      loadAlerts();
    });

    els.alertsQuickSearch.addEventListener("input", renderAlertsTable);

    els.exportAlertsCsvBtn.addEventListener("click", () => {
      const params = buildAlertParams();
      params.set("source", "influxdb");
      window.location.href = `/api/alerts/export/csv?${params.toString()}`;
    });

    if (els.onboardingUploadForm) {
      els.onboardingUploadForm.addEventListener("submit", (e) => {
        e.preventDefault();
        submitOnboardingCsv(false);
      });
      els.previewOnboardingBtn.addEventListener("click", () => submitOnboardingCsv(true));
      els.refreshOnboardedBtn.addEventListener("click", loadOnboardedDevices);
      els.onboardingQuickSearch.addEventListener("input", renderOnboardedDevices);
      els.onboardedDevicesTable.addEventListener("click", (e) => {
        const viewBtn = e.target.closest(".view-onboarded-btn");
        if (viewBtn) {
          els.filterChannel.value = viewBtn.dataset.channel || "";
          els.filterDevice.value = viewBtn.dataset.device || "";
          if (els.filterDeviceType) els.filterDeviceType.value = "";
          switchTab("telemetry");
          return;
        }
        const deleteBtn = e.target.closest(".delete-onboarded-btn");
        if (deleteBtn) {
          deleteOnboardedDevice(
            deleteBtn.dataset.serial,
            deleteBtn.dataset.name,
            deleteBtn.dataset.channel,
            deleteBtn
          );
        }
      });
    }

    if (typeof ResizeObserver !== "undefined") {
      const observer = new ResizeObserver(() => {
        if (state.activeTab === "telemetry") {
          renderChart();
        }
      });
      observer.observe(els.telemetryChart.parentElement);
    } else {
      window.addEventListener("resize", () => {
        if (state.activeTab === "telemetry") {
          renderChart();
        }
      });
    }
  }

  function init() {
    const savedTheme = localStorage.getItem(THEME_STORAGE_KEY) || "light";
    applyTheme(savedTheme);
    bindEvents();
    refreshActiveView();
  }

  init();
})();
