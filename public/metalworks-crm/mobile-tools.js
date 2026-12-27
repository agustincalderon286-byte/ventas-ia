// CRM helpers are loaded before app.js. Only start them after a verified staff session.
const mobileTools = (() => {
  const ownerKey = "cmwf_recent_staff_v1";
  const draftPrefix = "cmwf_edit_v1:";
  const duration = 24 * 60 * 60 * 1000;
  const status = document.querySelector("[data-mobile-status]");
  let statusTimer, staff = "", stream, timer, queueDb, active, running = false, pending = [];
  let offline = false;
  const lead = () => state.leadDetail?.lead?.id || "";
  const owner = () => readStoredJson(ownerKey)?.email;
  const allowed = () => staff && staff === owner();
  function notify(message, delay = 3000) {
    clearTimeout(statusTimer);
    status.textContent = message || (offline ? "Sin conexión · Solo datos recientes y borradores" : "");
    status.hidden = !status.textContent;
    if (message && delay) statusTimer = setTimeout(() => notify(""), delay);
  }
  function localUser() {
    const last = readStoredJson(ownerKey);
    return last && Date.now() < last.until ? last : null;
  }
  function clean() {
    stream?.close();
    active?.abort();
    staff = "";
    writeStoredJson(ownerKey, null);
    try {
      for (const k of Object.keys(localStorage)) if (k.startsWith(draftPrefix)) localStorage.removeItem(k);
    } catch {}
    if (navigator.serviceWorker?.controller) navigator.serviceWorker.controller.postMessage("clear-crm");
    return transaction(store => store.clear()).catch(() => {});
  }

  // Restore only edited fields over the latest server values. Never send a draft automatically.
  function key(id, type) { return draftPrefix + JSON.stringify([staff, id, type]); }
  function read(id, type) {
    const draft = readStoredJson(key(id, type));
    return draft && allowed() && Date.now() - draft.time < duration ? draft.values : {};
  }
  function keep(id, type, values) {
    if (!id) return;
    if (!allowed()) return notify("No hay almacenamiento local para este borrador.");
    try {
      localStorage.setItem(key(id, type), JSON.stringify({ time: Date.now(), values }));
    } catch {
      notify("Sin espacio para guardar el borrador en este dispositivo.", 6000);
    }
  }
  function remove(id, type) {
    if (staff && id) writeStoredJson(key(id, type), null);
  }
  function remember(id, type, field) {
    if (!field?.name || ["password", "file", "hidden", "submit"].includes(field.type)) return;
    const value = field.type === "checkbox"
      ? Array.from(field.form.querySelectorAll("input[type=checkbox]")).filter(x => x.name === field.name && x.checked).map(x => x.value)
      : field.value;
    keep(id, type, { ...read(id, type), [field.name]: value });
  }
  function restore(form, id, type) {
    let restored = false;
    for (const [name, value] of Object.entries(read(id, type))) {
      const field = form?.elements.namedItem(name);
      if (field && Array.isArray(value)) {
        for (const box of form.querySelectorAll("input[type=checkbox]")) if (box.name === name) box.checked = value.includes(box.value);
        restored = true;
      } else if (field && typeof value === "string" && field.value !== value) {
        field.value = value;
        restored = true;
      }
    }
    return restored;
  }
  function restoreSms(thread) {
    const draft = read(thread.leadId, "sms");
    if (draft.recipient !== thread.recipient || !draft.text || customerSmsInput.value) return;
    customerSmsInput.value = draft.text;
    thread.requestId = draft.requestId || "";
    resizeCustomerSmsInput();
  }
  function rememberSms(thread) {
    if (!thread?.recipient) return;
    if (!customerSmsInput.value) return remove(thread.leadId, "sms");
    keep(thread.leadId, "sms", { recipient: thread.recipient, text: customerSmsInput.value, requestId: thread.requestId });
  }

  // Persist the original Blob before processing. One file at a time keeps memory bounded on phones.
  function db() {
    return queueDb ||= new Promise((resolve, reject) => {
      const request = indexedDB.open("cmwf_uploads", 1);
      request.onupgradeneeded = () => request.result.createObjectStore("media", { keyPath: "id" });
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
    });
  }
  async function transaction(operation, mode = "readwrite") {
    const database = await db();
    return new Promise((resolve, reject) => {
      const tx = database.transaction("media", mode);
      const request = operation(tx.objectStore("media"));
      tx.oncomplete = () => resolve(request?.result);
      tx.onabort = () => reject(tx.error);
    });
  }
  const retry = document.querySelector("[data-retry-media]");
  const cancel = document.querySelector("[data-cancel-media]");
  function showQueue() {
    const list = pending.filter(item => item.leadId === lead());
    const failed = list.find(item => item.error);
    retry.hidden = !failed || running;
    cancel.hidden = !list.length || running;
    if (list.length) {
      setPhotoUploadFeedback(failed?.error || (offline ? "En espera de conexión" : "Subiendo") + " · " + list.length + " pendiente(s)", failed ? "error" : "muted");
    } else setPhotoUploadFeedback("", "");
  }
  async function listQueue() {
    const items = await transaction(store => store.getAll(), "readonly");
    pending = items.filter(item => item.staff === staff).sort((a,b) => a.time - b.time);
    showQueue();
  }
  async function enqueue(leadId, files, visitCapture) {
    if (!allowed() || !leadId) throw Error("Vuelve a iniciar sesión para subir archivos.");
    const items = files.map(file => {
      if (file.type.startsWith("audio/") && file.size > 12 * 1024 * 1024) throw Error("El audio admite hasta 12 MB por archivo.");
      if (!file.size || file.size > 100 * 1024 * 1024) throw Error("Selecciona archivos de hasta 100 MB que no estén vacíos.");
      return { id: crypto.randomUUID(), staff, leadId, file, time: Date.now(), error: "", visitCapture };
    });
    await transaction(store => items.forEach(item => store.add(item)));
    notify("Archivos en cola. Puedes seguir trabajando.");
    await listQueue();
    void drain();
  }
  async function upload(item) {
    let file = item.file;
    if (file.type.startsWith("image/")) [file] = await prepareCrmPhotoFilesForUpload([file]);
    if (!allowed() || staff !== item.staff) throw Error("Inicia sesión otra vez.");
    active = new AbortController();
    const timeout = setTimeout(() => active?.abort(), 300000);
    try {
      const response = await fetch("/api/metalworks-crm/v1/leads/" + encodeURIComponent(item.leadId) + "/media", {
        method: "POST", credentials: "same-origin", body: file, signal: active.signal,
        headers: { "Content-Type": file.type, "X-File-Name": encodeURIComponent(file.name),
          "X-Crm-Staff": encodeURIComponent(item.staff),
          ...((file.type.startsWith("audio/") || item.visitCapture) && { "X-Upload-Id": item.id }),
          ...(item.visitCapture && { "X-Visit-Session-Id": item.visitCapture.sessionId }),
          ...(item.visitCapture?.offsetMs !== undefined && { "X-Visit-Offset-Ms": String(item.visitCapture.offsetMs) }) },
      });
      const result = await response.json().catch(() => null);
      if (!response.ok || !result?.ok) throw Error(result?.error || "No se pudo subir el archivo. Revisa tu sesión y reintenta.");
    } finally {
      clearTimeout(timeout);
      active = null;
    }
  }
  async function processQueue() {
    while (allowed()) {
      await listQueue();
      const item = pending.find(entry => !entry.error);
      if (!item || offline || !navigator.onLine || !allowed()) break;
      try {
        await upload(item);
      } catch (error) {
        if (!allowed() || !navigator.onLine || offline) break;
        if ((error instanceof TypeError || error.name === "AbortError") && !item.retried) {
          item.retried = true;
          await transaction(store => store.put(item));
          await new Promise(resolve => setTimeout(resolve, 3000));
          continue;
        }
        item.error = error.message || "Error de carga. Reintenta.";
        await transaction(store => store.put(item));
        notify("Quedaron archivos pendientes. Revisa Captura de visita en la ficha.", 6000);
        continue;
      }
      await transaction(store => store.delete(item.id));
      if (allowed() && item.leadId === lead() && state.selectedLeadId === item.leadId) {
        void loadLeadDetail(item.leadId).catch(() => {});
      }
      notify("Archivo guardado en su ficha.");
    }
  }
  async function drain() {
    if (running || !allowed()) return;
    running = true;
    try {
      if (navigator.locks) await navigator.locks.request("cmwf_uploads", processQueue);
      else await processQueue();
    } catch {
      notify("No se pudo acceder a la cola de archivos del dispositivo.");
    } finally {
      running = false;
      showQueue();
    }
  }
  async function updateQueue(clear) {
    if (running || !allowed()) return;
    const items = pending.filter(item => item.leadId === lead());
    if (clear && !confirm("¿Cancelar los archivos pendientes de esta ficha?")) return;
    await transaction(store => items.forEach(item => clear ? store.delete(item.id) :
      store.put({ ...item, error: "", retried: false })));
    await listQueue();
    void drain();
  }

  function connect() {
    stream?.close();
    if (!window.EventSource || offline || !allowed() || document.hidden) return;
    stream = new EventSource("/api/metalworks-crm/events");
    stream.onopen = () => { if (phoneThreadVisible()) void refreshCustomerSms(); };
    stream.onmessage = event => {
      if (!allowed()) return;
      if (event.data === "sms") {
        if (customerSmsThread?.loading) customerSmsThread.pending = true;
        else if (lead()) void refreshCustomerSms();
      }
      clearTimeout(timer);
      timer = setTimeout(() => {
        if (document.hidden || !allowed()) return;
        if (state.view === "leads") void refreshDashboardSafely();
        else if (applicantSmsThreadVisible()) void loadApplicantDetail(state.selectedApplicantId).catch(() => {});
      }, 350);
    };
  }
  function gestures() {
    let start, busy = false;
    document.addEventListener("touchstart", event => {
      start = null;
      if (event.touches.length !== 1 || !isMobileCrmLayout() || event.target.closest("input,textarea,button,select,a,video,[contenteditable],dialog")) return;
      const { clientX: x, clientY: y } = event.touches[0];
      let top = window.scrollY <= 0;
      for (let el = event.target; el; el = el.parentElement) if (el.scrollTop > 0) top = false;
      start = { x, y, top, pane: resolveMobilePane() };
    }, { passive: true });
    document.addEventListener("touchcancel", () => { start = null; });
    document.addEventListener("touchend", async event => {
      const from = start;
      start = null;
      if (!from || event.touches.length || busy || from.pane !== resolveMobilePane()) return;
      const dx = event.changedTouches[0].clientX - from.x;
      const dy = event.changedTouches[0].clientY - from.y;
      if (from.pane === "workspace" && from.x <= 48 && dx > 80 && dx > Math.abs(dy)*2) {
        mobileBackButton?.click();
      } else if (from.top && window.scrollY <= 0 && dy > 90 && dy > Math.abs(dx)*2) {
        busy = true;
        notify("Actualizando…", 0);
        try { await Promise.all([refreshDashboardSafely(), phoneThreadVisible() && refreshPhoneThread()]); }
        finally { busy = false; notify(""); }
      }
    }, { passive: true });
  }
  function allowExit() {
    let hasLocal = pending.length > 0;
    try { hasLocal ||= Object.keys(localStorage).some(k => k.startsWith(draftPrefix)); } catch {}
    return !hasLocal || confirm("Al cerrar sesión se borrarán los borradores locales y las cargas pendientes. ¿Salir?");
  }
  function renew(me) {
    if (!staff || staff !== me.email || (owner() && owner() !== staff)) return;
    writeStoredJson(ownerKey, { email: staff, profile: me.profile,
      until: Math.min(Date.parse(me.sessionExpires) || Date.now() + CRM_CACHE_MAX_AGE_MS, Date.now() + CRM_CACHE_MAX_AGE_MS) });
  }
  function start(me, local) {
    if (owner() && owner() !== me.email) clearCachedCrmLeadData();
    if (!owner()) CRM_CACHED_LEAD_DATA_KEYS.forEach(k => writeStoredJson(k, null));
    staff = me.email;
    offline = local;
    if (!local) renew(me);
    try {
      for (const k of Object.keys(localStorage)) {
        if (k.startsWith(draftPrefix) && !(readStoredJson(k)?.time > Date.now() - duration)) localStorage.removeItem(k);
      }
    } catch {}
    notify("");
    manualLeadForm?.addEventListener("input", e => remember("new", "manual", e.target));
    liveChatForm?.addEventListener("input", e => remember(lead(), "web", e.target));
    documentDictation?.addEventListener("input", () => keep(lead(), "dictation", { text: documentDictation.value }));
    const failed = () => notify("No se pudo actualizar la cola de archivos.");
    retry.onclick = () => updateQueue(false).catch(failed);
    cancel.onclick = () => updateQueue(true).catch(failed);
    gestures();
    connect();
    void drain();
    window.addEventListener("offline", () => { offline = true; stream?.close(); notify(""); });
    window.addEventListener("online", () => {
      if (local) return location.reload();
      offline = false;
      notify("");
      connect();
      void drain();
    });
    window.addEventListener("storage", e => {
      if (e.key === ownerKey && owner() !== staff) { staff = ""; stream?.close(); active?.abort(); location.reload(); }
    });
    window.addEventListener("pagehide", () => stream?.close());
    window.addEventListener("pageshow", e => { if (e.persisted) { connect(); void drain(); } });
    document.addEventListener("visibilitychange", () => {
      connect();
      if (!document.hidden) {
        if (local && !localUser()) return location.reload();
        void drain();
      }
    });
    if (!local && navigator.serviceWorker) {
      navigator.serviceWorker.register(CRM_SERVICE_WORKER_PATH, { scope: CRM_SERVICE_WORKER_SCOPE }).catch(() => {});
    }
  }
  return { start, clean, renew, allowExit, offline: () => offline, notify, keep, read, remove, remember, restore, restoreSms, rememberSms, localUser, enqueue, showQueue };
})();
