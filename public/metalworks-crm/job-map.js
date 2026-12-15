(() => {
  const TIME_ZONE = "America/Chicago";
  const MAX_ROUTE_STOPS = 9;

  const state = {
    range: "week",
    data: null,
    selectedId: "",
    leafletMap: null,
    leafletMarkers: new Map(),
    leafletLayer: null,
    fullscreenFallback: false,
  };

  const boundsFallback = {
    north: 42.18,
    south: 41.35,
    west: -88.45,
    east: -87.35,
  };

  const shopBase = {
    id: "cmw-shop-base",
    label: "Taller",
    name: "Chicago Metal Works & Fencing",
    address: "2059 Desplaines St, Blue Island, IL",
    lat: 41.6576,
    lng: -87.6804,
  };

  // Colors by what the visit is, so the legend on the map explains every pin.
  const kinds = {
    visit: { label: "Visita", color: "#0a84ff" },
    job: { label: "Trabajo", color: "#1f9d55" },
    followup: { label: "Seguimiento", color: "#f08c00" },
  };

  const $ = (selector) => document.querySelector(selector);
  const $$ = (selector) => Array.from(document.querySelectorAll(selector));

  function escapeHtml(value = "") {
    // `?? ""` keeps a count of 0 visible; `|| ""` turned it into a blank box.
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function toDate(value = "") {
    const date = value ? new Date(value) : null;
    return date && !Number.isNaN(date.getTime()) ? date : null;
  }

  function dayKey(value = "") {
    const date = toDate(value);
    return date ? new Intl.DateTimeFormat("en-CA", { timeZone: TIME_ZONE }).format(date) : "";
  }

  function formatTime(value = "", mode = "dateTime") {
    const date = toDate(value);
    if (!date) return "Sin hora";
    if (mode === "date") return "Todo el día";
    return date.toLocaleTimeString("es-US", { timeZone: TIME_ZONE, hour: "numeric", minute: "2-digit" });
  }

  function formatDayLabel(key = "") {
    if (!key) return "Sin fecha";
    const today = dayKey(new Date().toISOString());
    const tomorrow = dayKey(new Date(Date.now() + 864e5).toISOString());
    if (key === today) return "Hoy";
    if (key === tomorrow) return "Mañana";
    // Noon keeps the date on the same day in Chicago whatever the browser's zone.
    const label = new Date(`${key}T12:00:00Z`).toLocaleDateString("es-US", {
      timeZone: "UTC",
      weekday: "long",
      day: "numeric",
      month: "short",
    });
    return label.charAt(0).toUpperCase() + label.slice(1);
  }

  function formatDateTime(value = "", mode = "dateTime") {
    const key = dayKey(value);
    if (!key) return "Sin fecha";
    return `${formatDayLabel(key)} · ${formatTime(value, mode)}`;
  }

  function formatMoney(value = 0) {
    const amount = Number(value || 0);

    if (!Number.isFinite(amount) || amount <= 0) {
      return "";
    }

    return amount.toLocaleString("en-US", {
      style: "currency",
      currency: "USD",
      maximumFractionDigits: 0,
    });
  }

  function getAddress(item = {}) {
    return item.address || item.location || [item.city, item.zipCode].filter(Boolean).join(" ");
  }

  function buildMapsUrl(item = {}) {
    return `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(getAddress(item) || item.fullName || "Chicago")}`;
  }

  function getItemKind(item = {}) {
    const type = String(item.appointmentType || "").toLowerCase();
    if (/job|install|work/.test(type)) return "job";
    if (/follow|call/.test(type)) return "followup";
    return "visit";
  }

  function getKindLabel(item = {}) {
    return item.appointmentTypeLabel && getItemKind(item) !== "followup"
      ? item.appointmentTypeLabel
      : kinds[getItemKind(item)].label;
  }

  // Google Maps directions from the shop through one day's visits and jobs, in time order.
  // Follow-ups are calls, so they stay out of the route.
  function buildRouteUrl(items = []) {
    const stops = items
      .filter((item) => item.mapPoint && getItemKind(item) !== "followup")
      .map((item) => item.mapPoint.query || getAddress(item))
      .filter(Boolean)
      .slice(0, MAX_ROUTE_STOPS + 1);

    if (!stops.length) return "";

    const params = new URLSearchParams({
      api: "1",
      origin: shopBase.address,
      destination: stops[stops.length - 1],
      travelmode: "driving",
    });
    if (stops.length > 1) params.set("waypoints", stops.slice(0, -1).join("|"));
    return `https://www.google.com/maps/dir/?${params}`;
  }

  function getMappedItems() {
    return (state.data?.items || []).filter((item) => item.mapPoint);
  }

  function getPointStyle(point = null, bounds = boundsFallback) {
    if (!point) {
      return "";
    }

    const x = ((point.lng - bounds.west) / (bounds.east - bounds.west)) * 100;
    const y = ((bounds.north - point.lat) / (bounds.north - bounds.south)) * 100;
    const clampedX = Math.max(2, Math.min(95, x));
    const clampedY = Math.max(3, Math.min(94, y));

    return `left:${clampedX.toFixed(2)}%;top:${clampedY.toFixed(2)}%;`;
  }

  function getMarkerColor(item = {}) {
    return kinds[getItemKind(item)].color;
  }

  function buildDetailLine(item = {}) {
    const money = formatMoney(item.estimateAmount);
    return [item.appointmentAssignedTo ? `Va ${item.appointmentAssignedTo}` : "", money].filter(Boolean).join(" · ");
  }

  function buildPopupHtml(item = {}, index = 0) {
    const address = getAddress(item);
    const crmUrl = `/metalworks-crm/?lead=${encodeURIComponent(item.id)}`;
    const calendarUrl = item.googleCalendarEventHtmlLink || "";
    const detail = buildDetailLine(item);

    return `
      <div class="crm-job-map-popup">
        <div class="crm-job-map-popup-kicker">${index + 1} · ${escapeHtml(getKindLabel(item))}</div>
        <strong>${escapeHtml(item.fullName || "Lead sin nombre")}</strong>
        <span>${escapeHtml(formatDateTime(item.startsAt, item.scheduleMode))}</span>
        <p>${escapeHtml(item.projectType || "Trabajo")}</p>
        <p>${escapeHtml(address || "Dirección pendiente")}</p>
        ${detail ? `<p>${escapeHtml(detail)}</p>` : ""}
        <div>
          <a href="${escapeHtml(crmUrl)}">Abrir en CRM</a>
          <a href="${escapeHtml(buildMapsUrl(item))}" target="_blank" rel="noopener">Google Maps</a>
          ${calendarUrl ? `<a href="${escapeHtml(calendarUrl)}" target="_blank" rel="noopener">Calendario</a>` : ""}
        </div>
      </div>
    `;
  }

  function buildBasePopupHtml() {
    const mapsUrl = `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(shopBase.address)}`;

    return `
      <div class="crm-job-map-popup">
        <div class="crm-job-map-popup-kicker">${escapeHtml(shopBase.label)}</div>
        <strong>${escapeHtml(shopBase.name)}</strong>
        <p>${escapeHtml(shopBase.address)}</p>
        <div>
          <a href="${escapeHtml(mapsUrl)}" target="_blank" rel="noopener">Google Maps</a>
        </div>
      </div>
    `;
  }

  function ensureLeafletMap() {
    const realMapNode = $("[data-job-map-real]");
    const canvasNode = $("[data-job-map-canvas]");

    if (!realMapNode || typeof window.L === "undefined") {
      return false;
    }

    if (state.leafletMap) {
      window.setTimeout(() => state.leafletMap.invalidateSize(), 0);
      return true;
    }

    canvasNode?.classList.add("has-real-map");
    state.leafletMap = window.L.map(realMapNode, {
      center: [41.878, -87.73],
      zoom: 10,
      minZoom: 8,
      maxZoom: 18,
      scrollWheelZoom: true,
    });
    window.L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
      maxZoom: 19,
    }).addTo(state.leafletMap);
    state.leafletLayer = window.L.layerGroup().addTo(state.leafletMap);

    window.setTimeout(() => state.leafletMap.invalidateSize(), 0);
    return true;
  }

  function buildMarkerIcon(item = {}, index = 0) {
    const selected = item.id === state.selectedId;
    return window.L.divIcon({
      className: `crm-job-map-leaflet-marker${selected ? " is-selected" : ""}`,
      html: `<span style="--marker-color:${escapeHtml(getMarkerColor(item))}"><b>${index + 1}</b></span>`,
      iconSize: [30, 30],
      iconAnchor: [15, 34],
      popupAnchor: [0, -34],
    });
  }

  function renderLeafletMarkers({ fit = true } = {}) {
    if (!ensureLeafletMap() || !state.leafletLayer) {
      return false;
    }

    const mappedItems = getMappedItems();
    state.leafletLayer.clearLayers();
    state.leafletMarkers.clear();

    const baseMarker = window.L.marker([shopBase.lat, shopBase.lng], {
      title: shopBase.label,
      zIndexOffset: -100,
      icon: window.L.divIcon({
        className: "crm-job-map-leaflet-marker crm-job-map-leaflet-marker-base",
        html: `<span><b>CMW</b></span>`,
        iconSize: [42, 30],
        iconAnchor: [21, 15],
        popupAnchor: [0, -16],
      }),
    });
    baseMarker.bindPopup(buildBasePopupHtml(), {
      closeButton: true,
      maxWidth: 300,
    });
    baseMarker.addTo(state.leafletLayer);

    const latLngs = [[shopBase.lat, shopBase.lng]];
    mappedItems.forEach((item, index) => {
      const point = item.mapPoint;
      const marker = window.L.marker([point.lat, point.lng], {
        title: item.fullName || "Cita",
        zIndexOffset: item.id === state.selectedId ? 1000 : 0,
        icon: buildMarkerIcon(item, index),
      });

      marker.bindPopup(buildPopupHtml(item, index), {
        closeButton: true,
        maxWidth: 300,
      });
      marker.on("click", () => selectItem(item.id, { fromMap: true }));
      marker.addTo(state.leafletLayer);
      state.leafletMarkers.set(item.id, marker);
      latLngs.push([point.lat, point.lng]);
    });

    if (!fit) {
      return true;
    }

    if (latLngs.length > 1) {
      state.leafletMap.fitBounds(latLngs, { padding: [48, 48], maxZoom: 12 });
    } else {
      state.leafletMap.setView(latLngs[0], 11);
    }

    return true;
  }

  function renderStats() {
    const statsNode = $("[data-job-map-stats]");
    const stats = state.data?.stats || { total: 0, mapped: 0, unmapped: 0 };
    const generatedAt = state.data?.generatedAt ? formatTime(state.data.generatedAt) : "";

    if (!statsNode) {
      return;
    }

    const total = Number(stats.total || 0);
    const parts = [
      total === 1 ? "1 cita" : `${total} citas`,
      stats.unmapped ? `${stats.unmapped} sin dirección` : "",
      generatedAt ? `actualizado ${generatedAt}` : "",
    ].filter(Boolean);
    statsNode.classList.remove("is-error");
    statsNode.textContent = parts.join(" · ");
  }

  function resizeMapSoon() {
    if (!state.leafletMap) {
      return;
    }

    window.setTimeout(() => {
      state.leafletMap.invalidateSize();
      const marker = state.selectedId ? state.leafletMarkers.get(state.selectedId) : null;
      if (marker) {
        state.leafletMap.panTo(marker.getLatLng(), { animate: false });
      }
    }, 160);
  }

  function isMapFullscreen() {
    const targetNode = $("[data-job-map-fullscreen-target]");
    return document.fullscreenElement === targetNode || state.fullscreenFallback;
  }

  function syncFullscreenButton() {
    const button = $("[data-job-map-fullscreen]");
    const targetNode = $("[data-job-map-fullscreen-target]");
    const fullscreen = isMapFullscreen();

    targetNode?.classList.toggle("is-map-fullscreen", state.fullscreenFallback);
    document.body.classList.toggle("is-job-map-fullscreen-fallback", state.fullscreenFallback);

    if (!button) {
      return;
    }

    button.textContent = fullscreen ? "Salir de pantalla completa" : "Pantalla completa";
    button.setAttribute("aria-label", fullscreen ? "Salir de pantalla completa" : "Expandir mapa a pantalla completa");
    button.setAttribute("aria-pressed", fullscreen ? "true" : "false");
  }

  async function toggleMapFullscreen() {
    const targetNode = $("[data-job-map-fullscreen-target]");

    if (!targetNode) {
      return;
    }

    if (document.fullscreenElement === targetNode) {
      await document.exitFullscreen?.();
      syncFullscreenButton();
      resizeMapSoon();
      return;
    }

    if (state.fullscreenFallback) {
      state.fullscreenFallback = false;
      syncFullscreenButton();
      resizeMapSoon();
      return;
    }

    if (targetNode.requestFullscreen) {
      try {
        await targetNode.requestFullscreen();
      } catch (error) {
        state.fullscreenFallback = true;
      }
    } else {
      state.fullscreenFallback = true;
    }

    syncFullscreenButton();
    resizeMapSoon();
  }

  function renderPins({ fit = true } = {}) {
    const pinsNode = $("[data-job-map-pins]");
    const emptyNode = $("[data-job-map-empty]");
    const items = state.data?.items || [];
    const mappedItems = getMappedItems();
    const bounds = state.data?.bounds || boundsFallback;
    const renderedLeaflet = renderLeafletMarkers({ fit });

    if (emptyNode) {
      emptyNode.hidden = items.length > 0;
    }

    if (!pinsNode) {
      return;
    }

    if (renderedLeaflet) {
      pinsNode.innerHTML = "";
      return;
    }

    pinsNode.innerHTML = `
      <div
        class="crm-job-map-pin crm-job-map-pin-base"
        style="${getPointStyle({ lat: shopBase.lat, lng: shopBase.lng }, bounds)}"
        aria-label="${escapeHtml(shopBase.label)} ${escapeHtml(shopBase.address)}"
      >
        <span>CMW</span>
      </div>
      ${mappedItems
        .map((item, index) => `
          <button
            class="crm-job-map-pin ${item.id === state.selectedId ? "is-selected" : ""}"
            type="button"
            style="${getPointStyle(item.mapPoint, bounds)}--pin-color:${escapeHtml(getMarkerColor(item))};"
            data-job-map-select="${escapeHtml(item.id)}"
            aria-label="${escapeHtml(item.fullName || "Cita")} ${escapeHtml(formatDateTime(item.startsAt, item.scheduleMode))}"
          >
            <span>${index + 1}</span>
          </button>
        `)
        .join("")}
    `;
  }

  function renderItemCard(item = {}, number = 0) {
    const address = getAddress(item);
    const crmUrl = `/metalworks-crm/?lead=${encodeURIComponent(item.id)}`;
    const calendarUrl = item.googleCalendarEventHtmlLink || "";
    const detail = buildDetailLine(item);
    const kind = getItemKind(item);

    return `
      <article class="crm-job-map-card ${item.id === state.selectedId ? "is-selected" : ""}" data-kind="${kind}">
        <button class="crm-job-map-card-main" type="button" data-job-map-select="${escapeHtml(item.id)}">
          <span class="crm-job-map-card-index" style="--kind-color:${kinds[kind].color}">${number || "·"}</span>
          <span class="crm-job-map-card-title">
            <strong>${escapeHtml(item.fullName || "Lead sin nombre")}</strong>
            <time>${escapeHtml(formatTime(item.startsAt, item.scheduleMode))}</time>
          </span>
        </button>
        <div class="crm-job-map-card-body">
          <p>${escapeHtml(getKindLabel(item))} · ${escapeHtml(item.projectType || "Trabajo")}</p>
          <p>${escapeHtml(address || "Dirección pendiente")}</p>
          ${detail ? `<p>${escapeHtml(detail)}</p>` : ""}
        </div>
        <div class="crm-job-map-card-actions">
          <a href="${escapeHtml(crmUrl)}">Abrir en CRM</a>
          ${address ? `<a href="${escapeHtml(buildMapsUrl(item))}" target="_blank" rel="noopener">Google Maps</a>` : ""}
          ${calendarUrl ? `<a href="${escapeHtml(calendarUrl)}" target="_blank" rel="noopener">Calendario</a>` : ""}
        </div>
      </article>
    `;
  }

  function renderDayGroups(items = [], numbers = new Map()) {
    const days = new Map();
    items.forEach((item) => {
      const key = dayKey(item.startsAt);
      if (!days.has(key)) days.set(key, []);
      days.get(key).push(item);
    });

    return Array.from(days, ([key, dayItems]) => {
      const routeUrl = buildRouteUrl(dayItems);
      return `
        <div class="crm-job-map-day">
          <h2>${escapeHtml(formatDayLabel(key))}</h2>
          ${routeUrl ? `<a href="${escapeHtml(routeUrl)}" target="_blank" rel="noopener">Ruta del día ›</a>` : ""}
        </div>
        ${dayItems.map((item) => renderItemCard(item, numbers.get(item.id))).join("")}
      `;
    }).join("");
  }

  function renderLists() {
    const listNode = $("[data-job-map-list]");
    const unmappedPanel = $("[data-job-map-unmapped-panel]");
    const unmappedNode = $("[data-job-map-unmapped]");
    const items = state.data?.items || [];
    const mappedItems = items.filter((item) => item.mapPoint);
    const unmappedItems = items.filter((item) => !item.mapPoint);
    const numbers = new Map(mappedItems.map((item, index) => [item.id, index + 1]));

    if (listNode) {
      listNode.innerHTML = mappedItems.length
        ? renderDayGroups(mappedItems, numbers)
        : `<p class="crm-job-map-empty-copy">No hay citas con dirección en estas fechas.</p>`;
    }

    if (unmappedPanel) {
      unmappedPanel.hidden = unmappedItems.length === 0;
    }

    if (unmappedNode) {
      unmappedNode.innerHTML = unmappedItems.map((item) => renderItemCard(item)).join("");
    }
  }

  function setRange(range = "week") {
    state.range = range;
    $$("[data-job-map-range]").forEach((button) => {
      const active = button.dataset.jobMapRange === range;
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-pressed", active ? "true" : "false");
    });
    loadJobMap();
  }

  function selectItem(id = "", { fromMap = false } = {}) {
    state.selectedId = id;
    renderPins({ fit: false });
    renderLists();

    const marker = state.leafletMarkers.get(id);
    if (marker && state.leafletMap) {
      state.leafletMap.panTo(marker.getLatLng(), { animate: true, duration: 0.35 });
      marker.openPopup();
    }

    if (fromMap) {
      document.querySelector(`.crm-job-map-card.is-selected`)?.scrollIntoView({ block: "nearest", behavior: "smooth" });
    }
  }

  async function loadJobMap() {
    const statsNode = $("[data-job-map-stats]");

    if (statsNode) {
      statsNode.classList.remove("is-error");
      statsNode.textContent = "Cargando mapa…";
    }

    try {
      const response = await fetch(`/api/metalworks-crm/job-map?range=${encodeURIComponent(state.range)}`, {
        credentials: "same-origin",
      });
      const data = await response.json().catch(() => null);

      if (response.status === 401) {
        const returnTarget = `${window.location.pathname || ""}${window.location.search || ""}`;
        window.location.href = `/metalworks-crm/login/?next=${encodeURIComponent(returnTarget)}`;
        return;
      }

      if (!response.ok) {
        throw new Error(data?.error || data?.message || "No pude cargar el mapa.");
      }

      state.data = data || {};
      // Numbers on the map follow the time of each visit.
      state.data.items = [...(state.data.items || [])].sort(
        (a, b) => (toDate(a.startsAt)?.getTime() ?? Infinity) - (toDate(b.startsAt)?.getTime() ?? Infinity),
      );
      state.selectedId = "";
      renderStats();
      renderPins();
      renderLists();
    } catch (error) {
      state.data = { items: [], stats: { total: 0, mapped: 0, unmapped: 0 } };
      renderPins();
      renderLists();
      if (statsNode) {
        statsNode.classList.add("is-error");
        statsNode.textContent = error?.message || "No pude cargar el mapa.";
      }
    }
  }

  document.addEventListener("click", (event) => {
    const rangeButton = event.target.closest("[data-job-map-range]");
    if (rangeButton) {
      setRange(rangeButton.dataset.jobMapRange || "week");
      return;
    }

    const selectButton = event.target.closest("[data-job-map-select]");
    if (selectButton) {
      selectItem(selectButton.dataset.jobMapSelect || "");
      return;
    }

    if (event.target.closest("[data-job-map-refresh]")) {
      loadJobMap();
      return;
    }

    if (event.target.closest("[data-job-map-fullscreen]")) {
      toggleMapFullscreen();
    }
  });

  document.addEventListener("fullscreenchange", () => {
    if (document.fullscreenElement) {
      state.fullscreenFallback = false;
    }
    syncFullscreenButton();
    resizeMapSoon();
  });

  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && state.fullscreenFallback) {
      state.fullscreenFallback = false;
      syncFullscreenButton();
      resizeMapSoon();
    }
  });

  syncFullscreenButton();
  loadJobMap();
})();
