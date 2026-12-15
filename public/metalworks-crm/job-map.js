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
    client: { label: "Cliente", color: "#7543bb" },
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
    if (!date) return "Sin cita";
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

  const field = { gps:null, rows:[], generation:0, vector:null, pins:[], popup:null, failed:false, trips:0 };
  const note = text => { $("#field-status").textContent=text; };
  function miles(a,b) {
    const rad=n=>n*Math.PI/180;
    const h=Math.sin(rad(b.lat-a.lat)/2)**2+Math.cos(rad(a.lat))*Math.cos(rad(b.lat))*Math.sin(rad(b.lng-a.lng)/2)**2;
    return 3958.76*2*Math.asin(Math.sqrt(Math.min(1,h)));
  }
  function navLinks(item) {
    const q=item.routeAddress;
    if (!q) return '<span>Falta calle o ciudad</span>';
    const address=encodeURIComponent(q);
    return '<a rel="noreferrer" target="_blank" href="https://maps.apple.com/?dirflg=d&amp;daddr='+address+'">Apple Maps</a>'+
      '<a rel="noreferrer" target="_blank" href="https://www.google.com/maps/dir/?api=1&amp;travelmode=driving&amp;destination='+address+'">Google Maps</a>'+
      '<button class="trip-link" data-travel="'+escapeHtml(item.id)+'">Tiempo con tráfico</button>';
  }

  function updateField(fit=true) {
    const term=$("#find").value.trim().toLowerCase();
    const limit=Number($("#radius").value);
    const data=state.data || {};
    const rows=field.rows.filter(item=>[item.fullName,item.city,item.zipCode,getAddress(item),item.projectType]
      .join(" ").toLowerCase().includes(term));
    for(const item of rows) item.distance=field.gps && item.mapPoint ? miles(field.gps,item.mapPoint) : null;
    data.items=rows.filter(i=>!field.gps || !limit || i.distance==null || i.distance<=limit);
    if (field.gps) data.items.sort((a,b)=>(a.distance??Infinity)-(b.distance??Infinity));
    const approximate=data.items.filter(i=>i.mapPoint && i.mapPoint.source!=="parcel").length;
    data.stats={total:data.items.length,unmapped:data.items.filter(i=>!i.mapPoint).length,approximate};
    state.data=data;
    if (!data.items.some(i=>i.id===state.selectedId)) state.selectedId="";
    renderStats();
    renderPins({fit});
    renderLists();
  }

  function nearMe() {
    if (field.gps) {
      field.gps=null;
      $("#near").setAttribute("aria-pressed","false");
      $("#radius").hidden=true;
      note("");
      updateField();
      return;
    }
    if (!navigator.geolocation) return note("Ubicación no disponible. Busca por ciudad o ZIP.");
    $("#near").disabled=true;
    note("Buscando tu ubicación…");
    navigator.geolocation.getCurrentPosition(({coords})=>{
      $("#near").disabled=false;
      field.gps={lat:coords.latitude,lng:coords.longitude};
      $("#radius").hidden=false;
      $("#near").setAttribute("aria-pressed","true");
      note("Millas en línea recta. El símbolo ≈ indica una zona aproximada.");
      if (state.range!=="clients") setRange("clients"); else updateField();
    },()=>{
      $("#near").disabled=false;
      note("Sin permiso o señal de ubicación. Busca por ciudad o ZIP.");
    },{timeout:12000,maximumAge:30000,enableHighAccuracy:true});
  }

  async function lookup(body) {
    const r=await fetch("/api/metalworks-crm/job-map/lookup",{method:"POST",credentials:"same-origin",
      headers:{"Content-Type":"application/json"},body:JSON.stringify(body),signal:AbortSignal.timeout(24000)});
    const data=await r.json().catch(()=>null);
    if(!r.ok || !data) throw Error(data?.error || (r.status===429?"Espera un minuto para volver a consultar.":"Consulta no disponible."));
    return data;
  }

  async function verifyStreets() {
    const gen=field.generation;
    // Check across the radius boundary too: the ZIP center can be several miles off.
    const term=$("#find").value.trim().toLowerCase();
    const queue=field.rows.filter(i=>i.routeAddress && i.mapPoint?.source!=="parcel" && !i.checked &&
      [i.fullName,i.city,i.zipCode,getAddress(i),i.projectType].join(" ").toLowerCase().includes(term))
      .sort((a,b)=>(a.distance??Infinity)-(b.distance??Infinity)).slice(0,12);
    if (!queue.length) return note("Sin más calles por verificar. Revisa número, calle y ciudad en las fichas pendientes.");
    $("#verify").disabled=true;
    let done=0,ok=0,failed=0;
    note("Consultando direcciones en Cook County…");
    async function worker() {
      while (queue.length && gen===field.generation) {
        const item=queue.shift();
        try {
          const {point}=await lookup({kind:"parcel",id:item.id});
          if (gen!==field.generation) return;
          item.checked=true;
          if (point) {item.mapPoint=point;ok++;}
        } catch {failed++;}
        if (gen===field.generation) note("Calles revisadas: "+(++done));
      }
    }
    await Promise.all([worker(),worker(),worker()]);
    if (gen!==field.generation) return;
    $("#verify").disabled=false;
    updateField();
    note(ok+" de "+done+" ubicadas por parcela en Cook County. "+(failed?"Algunas consultas fallaron. ":"")+"Las demás siguen por verificar.");
  }

  function openTrip(id) {
    const target=field.rows.find(i=>i.id===id);
    if (!target?.routeAddress) return;
    const select=$("#origin");
    $("#satellite").href="https://www.google.com/maps/@?api=1&map_action=map&basemap=satellite&layer=traffic&zoom=12&center="+encodeURIComponent(target.mapPoint ? target.mapPoint.lat+","+target.mapPoint.lng : "41.878,-87.63");
    $("#satellite").textContent=target.mapPoint?.source==="parcel"?"Satélite y tráfico de la parcela ↗":"Satélite y tráfico de la zona ↗";
    select.replaceChildren(new Option("Taller · Blue Island",""));
    for (const row of field.rows) if(row.id!==id && row.routeAddress)
      select.add(new Option(row.fullName+" · "+row.routeAddress,row.id));
    $("#destination").textContent="Destino · "+target.routeAddress;
    function reset() {
      field.trips++;
      $("#calculate").disabled=false;
      $("#eta").textContent="Se consulta el trayecto al pulsar Calcular.";
      const origin=field.rows.find(i=>i.id===select.value)?.routeAddress || shopBase.address;
      $("#drive").href="https://www.google.com/maps/dir/?"+new URLSearchParams({api:1,origin,destination:target.routeAddress,travelmode:"driving"});
    }
    select.onchange=reset;
    reset();
    $("#calculate").onclick=async()=>{
      const token=++field.trips;
      $("#calculate").disabled=true;
      $("#eta").textContent="Consultando el tráfico…";
      try {
        const t=await lookup({kind:"travel",id,originId:select.value});
        if(token!==field.trips) return;
        $("#eta").textContent=t.minutes+" min en auto · "+(t.scheduled?"Salida sugerida ":"Salida ahora ")+t.leave+
          " · Llegada "+t.arrival+(t.late?" · Llegarías tarde.":t.scheduled?" · Margen de "+t.margin+" min.":"");
      } catch (e) {if(token===field.trips) $("#eta").textContent=e.message;}
      finally {if(token===field.trips) $("#calculate").disabled=false;}
    };
    $("#trip").showModal();
  }

  function viewPadding() {
    const height=$("[data-job-map-canvas]").clientHeight;
    const legend=$(".crm-job-map-legend");
    const inset=legend.offsetHeight + (parseFloat(getComputedStyle(legend).bottom)||0);
    return {left:42,right:42,top:Math.min(85,height*.29),bottom:Math.min(inset+28,height*.38)};
  }

  function vectorPins(fit) {
    if (field.failed || !window.maplibregl) return false;
    const lib=window.maplibregl;
    if (!field.vector) {
      const el=$("#vector");
      function fallback() {
        if(field.failed) return;
        field.failed=true;
        field.vector?.remove();
        field.vector=null;
        el.hidden=true;
        renderPins();
      }
      try {
        const map=new lib.Map({container:el,style:"https://tiles.openfreemap.org/styles/liberty",
          center:[-87.72,41.87],zoom:9,attributionControl:true});
        field.vector=map;
        map.addControl(new lib.NavigationControl({showCompass:false}),"top-left");
        const timer=setTimeout(fallback,14000);
        map.once("load",()=>clearTimeout(timer));
        map.once("remove",()=>clearTimeout(timer));
        map.on("error",()=>{if(!map.getStyle()?.layers?.length) fallback();});
      } catch {fallback();return true;}
    }
    const map=field.vector;
    $("[data-job-map-canvas]").classList.add("has-real-map");
    $("[data-job-map-real]").hidden=true;
    field.popup?.remove();
    field.pins.forEach(m=>m.remove());
    field.pins=[];
    const bounds=new lib.LngLatBounds();
    function pin(point,text,label,color,fn,extra="") {
      const el=document.createElement("button");
      el.className="city-pin "+extra;
      el.style.backgroundColor=color;
      el.textContent=text;
      el.title=label;
      el.setAttribute("aria-label",label);
      el.onclick=e=>{e.stopPropagation();fn();};
      const coords=[point.lng,point.lat];
      field.pins.push(new lib.Marker({element:el}).setLngLat(coords).addTo(map));
      return coords;
    }
    const popup=(point,html)=>{field.popup?.remove();field.popup=new lib.Popup({offset:20,maxWidth:"295px"})
      .setLngLat([point.lng,point.lat]).setHTML(html).addTo(map);};
    const shop=pin(shopBase,"CMW","Taller","#192a40",()=>popup(shopBase,buildBasePopupHtml()),"shop");
    if(!field.gps) bounds.extend(shop);
    if(field.gps) bounds.extend(pin(field.gps,"●","Mi ubicación","#085cc8",()=>map.flyTo({center:[field.gps.lng,field.gps.lat],zoom:13}),"here"));
    const groups=new Map();
    const items=getMappedItems();
    items.forEach((item,index)=>{
      const p=item.mapPoint;
      const k=p.lat+","+p.lng;
      if(!groups.has(k)) groups.set(k,[]);
      groups.get(k).push({item,index});
    });
    groups.forEach(group=>{
      const active=group.find(g=>g.item.id===state.selectedId);
      const {item,index}=active || group[0];
      const p=item.mapPoint;
      const multi=group.length>1;
      const label=multi?group.length+" clientes en la zona":item.fullName;
      const coords=pin(p,multi?group.length+"×":index+1,label,getMarkerColor(item),()=>{
        if(!multi) return selectItem(item.id,{fromMap:true});
        popup(p,'<div class="pin-list">'+group.map(g=>'<button data-job-map-select="'+escapeHtml(g.item.id)+'">'+(g.index+1)+' · '+escapeHtml(g.item.fullName)+'</button>').join("")+'</div>');
      },(active?"active ":"")+(p.source==="parcel"?"":"approx"));
      bounds.extend(coords);
      if(active && !fit) {
        map.easeTo({center:coords,duration:300});
        popup(p,buildPopupHtml(item,index));
      }
    });
    if(fit) {
      const padding=viewPadding();
      if (bounds.getNorth()===bounds.getSouth() && bounds.getEast()===bounds.getWest())
        map.jumpTo({center:bounds.getCenter(),zoom:field.gps?12:10});
      else map.fitBounds(bounds,{padding,retainPadding:false,maxZoom:field.gps?13:11,duration:0});
    }
    return true;
  }

  function getAddress(item = {}) {
    return item.address || item.location || [item.city, item.zipCode].filter(Boolean).join(" ");
  }

  function buildMapsUrl(item = {}) {
    return `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(getAddress(item) || item.fullName || "Chicago")}`;
  }

  function getItemKind(item = {}) {
    if (item.scheduleMode==="none") return "client";
    const type = String(item.appointmentType || "").toLowerCase();
    if (/job|install|work/.test(type)) return "job";
    if (/follow|call/.test(type)) return "followup";
    return "visit";
  }

  function getKindLabel(item = {}) {
    if(item.scheduleMode==="none") return "Cliente";
    return item.appointmentTypeLabel && getItemKind(item) !== "followup"
      ? item.appointmentTypeLabel
      : kinds[getItemKind(item)].label;
  }

  // Google Maps directions from the shop through one day's visits and jobs, in time order.
  // Follow-ups are calls, so they stay out of the route.
  function buildRouteUrl(items = []) {
    const stops = items
      .filter((item) => item.mapPoint && item.routeAddress !== "" && getItemKind(item) !== "followup")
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
        <p>${escapeHtml(address || "Dirección pendiente") + (item.mapPoint?.source==="parcel"?" · Parcela":" · Ubicación por verificar")}</p>
        ${detail ? `<p>${escapeHtml(detail)}</p>` : ""}
        <div>
          <a href="${escapeHtml(crmUrl)}">Abrir en CRM</a>
          ${navLinks(item)}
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

    realMapNode.hidden=false;
    $("#vector").hidden=true;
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

    const latLngs = field.gps ? [[field.gps.lat,field.gps.lng]] : [[shopBase.lat, shopBase.lng]];
    if (field.gps) window.L.circleMarker(latLngs[0],{radius:9,color:"white",fillColor:"#085cc8",fillOpacity:1}).addTo(state.leafletLayer);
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
      const pad=viewPadding();
      state.leafletMap.fitBounds(latLngs, { paddingTopLeft:[pad.left,pad.top],paddingBottomRight:[pad.right,pad.bottom],maxZoom:12 });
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
      state.range==="clients" ? (total===1?"1 cliente":total+" clientes") : total === 1 ? "1 cita" : `${total} citas`,
      stats.approximate ? "≈ "+stats.approximate+" por zona" : "",
      state.data?.limited ? "Últimos 600 registros" : "",
      stats.unmapped ? `${stats.unmapped} por ubicar` : "",
      generatedAt ? `actualizado ${generatedAt}` : "",
    ].filter(Boolean);
    statsNode.classList.remove("is-error");
    statsNode.textContent = parts.join(" · ");
  }

  function resizeMapSoon() {
    if (field.vector) setTimeout(()=>{
      field.vector?.resize();
      if (field.vector && !state.selectedId) vectorPins(true);
    },180);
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
    const renderedLeaflet = vectorPins(fit) || renderLeafletMarkers({ fit });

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
            <time>${item.distance!=null ? (item.mapPoint?.source==="parcel"?"":"≈ ")+item.distance.toFixed(1)+" mi" : escapeHtml(formatTime(item.startsAt, item.scheduleMode))}</time>
          </span>
        </button>
        <div class="crm-job-map-card-body">
          <p>${escapeHtml(getKindLabel(item))} · ${escapeHtml(item.projectType || "Trabajo")}</p>
          <p>${escapeHtml(address || "Dirección pendiente") + (item.mapPoint?.source==="parcel"?" · Parcela":" · Ubicación por verificar")}</p>
          ${detail ? `<p>${escapeHtml(detail)}</p>` : ""}
        </div>
        <div class="crm-job-map-card-actions">
          <a href="${escapeHtml(crmUrl)}">Abrir en CRM</a>
          ${navLinks(item)}
          ${calendarUrl ? `<a href="${escapeHtml(calendarUrl)}" target="_blank" rel="noopener">Calendario</a>` : ""}
        </div>
      </article>
    `;
  }

  function renderDayGroups(items = [], numbers = new Map()) {
    if (field.gps || state.range==="clients") return items.map(item=>renderItemCard(item,numbers.get(item.id))).join("");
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
        : `<p class="crm-job-map-empty-copy">Sin puntos en esta selección. Prueba otro radio o verifica las calles.</p>`;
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
    document.body.classList.toggle("clients",range==="clients");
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

    if (fromMap && innerWidth>900 && !isMapFullscreen()) {
      document.querySelector(`.crm-job-map-card.is-selected`)?.scrollIntoView({ block: "nearest", behavior: "smooth" });
    }
  }

  async function loadJobMap() {
    const gen=++field.generation;
    $("#verify").disabled=true;
    const statsNode = $("[data-job-map-stats]");
    if (!field.gps) note("");

    if (statsNode) {
      statsNode.classList.remove("is-error");
      statsNode.textContent = "Cargando mapa…";
    }

    try {
      const response = await fetch(`/api/metalworks-crm/job-map?range=${encodeURIComponent(state.range)}`, {
        credentials: "same-origin",
      });
      const data = await response.json().catch(() => null);

      if(gen!==field.generation) return;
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
      field.rows=state.data.items;
      state.selectedId = "";
      $("#verify").disabled=false;
      updateField();
    } catch (error) {
      if(gen!==field.generation) return;
      field.rows=[];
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
    const travel=event.target.closest("[data-travel]");
    if (travel) {openTrip(travel.dataset.travel);return;}
    const rangeButton = event.target.closest("[data-job-map-range]");
    if (rangeButton) {
      setRange(rangeButton.dataset.jobMapRange || "week");
      return;
    }

    const selectButton = event.target.closest("[data-job-map-select]") ||
      event.target.closest(".crm-job-map-card-body")?.parentElement.querySelector("[data-job-map-select]");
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

  $("#near").onclick=nearMe;
  $("#verify").onclick=verifyStreets;
  $("#radius").onchange=()=>updateField();
  $("#find").oninput=()=>{state.selectedId="";updateField();};
  $("#overview").onclick=()=>{
    if (field.vector) field.vector.fitBounds([[-88.16,41.55],[-87.48,42.12]],{padding:24});
    else state.leafletMap?.fitBounds([[41.55,-88.16],[42.12,-87.48]]);
  };
  $("#tv").onclick=()=>{
    const on=document.body.classList.toggle("tv");
    $("#tv").setAttribute("aria-pressed",String(on));
    $("#tv").textContent=on?"Salir de TV":"Modo TV";
    resizeMapSoon();
  };
  syncFullscreenButton();
  loadJobMap();
})();
