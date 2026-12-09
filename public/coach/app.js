async function apiRequest(url, options = {}) {
  const requestId = options.requestId || (options.offlineQueue ? createTecOfflineId(options.offlineKind || "request") : "");
  const config = {
    method: options.method || "GET",
    credentials: "same-origin",
    headers: {
      ...(options.body ? { "Content-Type": "application/json" } : {}),
      ...(requestId ? { "X-TEC-Request-ID": requestId } : {}),
      ...(options.body?.accountId ? { "X-TEC-Account-ID": String(options.body.accountId) } : {}),
      ...(options.headers || {})
    }
  };

  if (options.body) {
    config.body = JSON.stringify(options.body);
  }
  if (options.offlineQueue && options.queueFirst) {
    await queueTecOfflineRequest({ id: requestId, kind: options.offlineKind || "request", url, method: config.method, headers: config.headers, body: options.body || null });
    return { ...(options.offlineFallback || {}), offlineQueued: true, requestId };
  }

  const controller = options.timeoutMs ? new AbortController() : null;
  const timeout = controller ? window.setTimeout(() => controller.abort(), options.timeoutMs) : null;
  if (controller) config.signal = controller.signal;

  try {
    const response = await fetch(url, config);
    const data = await response.json().catch(() => ({}));

    if (!response.ok) {
      const error = new Error(data.error || "No pude completar esa accion.");
      error.status = response.status;
      throw error;
    }

    return data;
  } catch (error) {
    const canQueue =
      options.offlineQueue === true &&
      (!navigator.onLine || error?.name === "TypeError" || Number(error?.status || 0) >= 500);

    if (!canQueue) {
      throw error;
    }

    await queueTecOfflineRequest({
      id: requestId,
      kind: options.offlineKind || "request",
      url,
      method: config.method,
      headers: config.headers,
      body: options.body || null
    });

    return {
      ...(options.offlineFallback || {}),
      offlineQueued: true,
      requestId
    };
  } finally {
    if (timeout) window.clearTimeout(timeout);
  }
}

const COACH_CHAT_API_URL = "/chat";
const COACH_CHAT_SESSION_KEY = "agustin-coach-chat-session-id";
const COACH_CHAT_OWNER_KEY = "tec-coach-chat-account-v1";
const COACH_ACTIVE_SELLER_KEY = "tec-coach-active-seller";
const COACH_CHAT_VISITOR_KEY = "agustin-coach-visitor-id";
const COACH_WORKSPACE_TAB_KEY = "agustin-coach-workspace-tab";
const coachMessageUnreadState = { accountId: "", internal: 0, team: 0 };
let coachTeamChatController = null;
function renderCoachUnreadBadge() {
  const total = coachMessageUnreadState.internal + coachMessageUnreadState.team;
  document.querySelectorAll("[data-coach-unread-badge]").forEach(node => { node.hidden = !total; node.textContent = String(total); });
  document.querySelectorAll("[data-messages-total-unread]").forEach(node => { node.textContent = String(total); });
  document.querySelectorAll("[data-team-chat-unread-summary]").forEach(node => { node.textContent = String(coachMessageUnreadState.team); });
}
function initCoachTeamChatWorkspace(user) {
  coachTeamChatController?.destroy();
  const accountId = String(user?.id || "");
  coachMessageUnreadState.accountId = accountId;
  coachMessageUnreadState.internal = 0;
  coachMessageUnreadState.team = 0;
  renderCoachUnreadBadge();
  coachTeamChatController = window.TecTeamChat?.init({
    userId: accountId, request: apiRequest, enableTeamRooms: true,
    teamOwnerId: window.location?.search ? new URLSearchParams(window.location.search).get("teamChatOwnerId") || "" : "",
    onUnreadCount(count) {
      if (coachMessageUnreadState.accountId !== accountId) return;
      coachMessageUnreadState.team = Math.max(0, Number(count) || 0);
      renderCoachUnreadBadge();
    }
  }) || null;
  for (const [selector, target] of [["[data-coach-open-team-chat]", "[data-team-chat-root]"], ["[data-coach-open-news]", "[data-coach-news-card]"]]) {
    document.querySelectorAll(selector).forEach(button => button.addEventListener("click", () => {
      document.querySelector(target)?.scrollIntoView({ block: "start", behavior: "smooth" });
    }));
  }
}

if ("serviceWorker" in navigator && window.location.pathname.startsWith("/coach/")) {
  window.addEventListener("load", () => {
    navigator.serviceWorker
      .register("/coach/sw.js?v=20261025-native-offline2", { scope: "/coach/" })
      .then(async registration => {
        window.TecPwaSafety?.watchUpdates(registration);
        await navigator.serviceWorker.ready;
        registration.active?.postMessage({ type: "CACHE_CURRENT_COACH_APP" });
      })
      .catch(() => null);
  });
}
const COACH_ACTIVE_CRM_RECORD_KEY = "agustin-coach-active-crm-record";
const COACH_ACTIVE_HEALTH_SURVEY_KEY = "agustin-coach-active-health-survey";
const COACH_ACTIVE_PROGRAM_414_KEY = "agustin-coach-active-program-414";
const COACH_ACTIVE_ORDER_CALC_KEY = "agustin-coach-active-order-calc";
const COACH_ACTIVE_DECISION_KEY = "agustin-coach-active-decision";
const COACH_ACTIVE_DEMO_OUTCOME_KEY = "agustin-coach-active-demo-outcome";
const COACH_DEMO_STAGE_KEY = "agustin-coach-demo-stage";
const COACH_DEMO_EVENTS_KEY = "agustin-coach-demo-events";
const TEC_OFFLINE_DB_NAME = "tec-coach-offline";
const TEC_OFFLINE_DB_VERSION = 1;
const TEC_VIEWER_CACHE_KEY = "viewer";
const TEC_CATALOG_CACHE_KEY = "catalog";
let tecOfflineDbPromise = null;
let tecOutboxFlushPromise = null;
let coachOfflineCatalogPromise = null;
const tecActiveRecordingIds = new Set();
const tecRecordingSyncTasks = new Map();

function createTecOfflineId(prefix = "item") {
  const randomPart = window.crypto?.randomUUID?.() || `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  return `${String(prefix || "item").replace(/[^a-z0-9_-]/gi, "-")}-${randomPart}`.slice(0, 100);
}

function openTecOfflineDb() {
  if (!window.indexedDB) {
    return Promise.reject(new Error("Este navegador no permite almacenamiento offline."));
  }

  if (!tecOfflineDbPromise) {
    tecOfflineDbPromise = new Promise((resolve, reject) => {
      const request = window.indexedDB.open(TEC_OFFLINE_DB_NAME, TEC_OFFLINE_DB_VERSION);
      request.addEventListener("upgradeneeded", () => {
        const db = request.result;
        if (!db.objectStoreNames.contains("outbox")) {
          const store = db.createObjectStore("outbox", { keyPath: "id" });
          store.createIndex("createdAt", "createdAt");
        }
        if (!db.objectStoreNames.contains("cache")) {
          db.createObjectStore("cache", { keyPath: "key" });
        }
        if (!db.objectStoreNames.contains("recordings")) {
          const store = db.createObjectStore("recordings", { keyPath: "localId" });
          store.createIndex("createdAt", "createdAt");
        }
        if (!db.objectStoreNames.contains("audioChunks")) {
          const store = db.createObjectStore("audioChunks", { keyPath: "key" });
          store.createIndex("localId", "localId");
        }
      });
      request.addEventListener("success", () => resolve(request.result));
      request.addEventListener("error", () => reject(request.error || new Error("No pude abrir la memoria offline.")));
    });
  }

  return tecOfflineDbPromise;
}

async function tecNativeStore(method, ...args) {
  await globalThis.window?.TecNativeOffline.initialize(openTecOfflineDb);
  return globalThis.window?.TecNativeOffline[method](...args);
}

async function tecOfflineStoreRequest(storeName, mode, action) {
  const db = await openTecOfflineDb();
  return await new Promise((resolve, reject) => {
    const transaction = db.transaction(storeName, mode);
    const store = transaction.objectStore(storeName);
    let request = null;
    try {
      request = action(store);
    } catch (error) {
      reject(error);
      return;
    }
    transaction.addEventListener("complete", () => resolve(request.result));
    transaction.addEventListener("abort", () => reject(transaction.error || new Error("No pude guardar en la memoria offline.")));
    transaction.addEventListener("error", () => reject(transaction.error || new Error("No pude usar la memoria offline.")));
  });
}

const tecOfflinePut = (storeName, value) => globalThis.window?.TecNativeOffline ? tecNativeStore("put", storeName, value) : tecOfflineStoreRequest(storeName, "readwrite", store => store.put(value));
const tecOfflineGet = (storeName, key) => globalThis.window?.TecNativeOffline ? tecNativeStore("get", storeName, key) : tecOfflineStoreRequest(storeName, "readonly", store => store.get(key));
const tecOfflineGetAll = storeName => globalThis.window?.TecNativeOffline ? tecNativeStore("all", storeName) : tecOfflineStoreRequest(storeName, "readonly", store => store.getAll());
const tecOfflineDelete = (storeName, key) => globalThis.window?.TecNativeOffline ? tecNativeStore("remove", storeName, key) : tecOfflineStoreRequest(storeName, "readwrite", store => store.delete(key));
const materializeTecAudioBlob = value => globalThis.window?.TecNativeOffline ? globalThis.window?.TecNativeOffline.blob(value) : Promise.resolve(value);

function appendTecNativeAudioControl(card, chunks, label, filename, urls, playable = true) {
  const button = document.createElement("button");
  button.type = "button"; button.className = "secondary-button"; button.textContent = label;
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      // Only the selected segment enters web memory, not the entire demo.
      const parts = [];
      for (const chunk of chunks) parts.push(await materializeTecAudioBlob(chunk.blob));
      const audio = new Blob(parts, { type: chunks[0]?.mimeType || parts[0]?.type });
      const url = URL.createObjectURL(audio); urls.push(url);
      if (playable) {
        const player = document.createElement("audio"); player.controls = true; player.preload = "none"; player.src = url;
        player.setAttribute("aria-label", label); card.append(player);
      }
      const link = document.createElement("a"); link.href = url; link.download = filename;
      link.className = "secondary-button"; link.textContent = "Exportar copia del audio"; card.append(link);
      button.remove();
    } catch { button.textContent = "No pude leer el audio. Reintentar (la copia se conserva)"; button.disabled = false; }
  });
  card.append(button);
}

async function verifyTecNativeSyncOwner(email) {
  if (!globalThis.window?.TecNativeOffline) return;
  const live = await apiRequest("/api/coach/me", { timeoutMs: 10000 });
  if (!live.authenticated || String(live.user?.storageIdentity || live.user?.email || "").trim().toLowerCase() !== email) {
    throw Object.assign(new Error("Entra con la cuenta que creó los pendientes. Las copias locales se conservan."), { status: 401 });
  }
}

window.prepareTecNativeOffline = async () => {
  if (!globalThis.window?.TecNativeOffline || !navigator.onLine) throw new Error("Necesitas conexión para preparar la app.");
  const viewer = await getTecCachedViewer();
  await verifyTecNativeSyncOwner(String(viewer?.user?.storageIdentity || viewer?.user?.email || "").toLowerCase());
  const products = await loadCoachOfflineCatalog({ refresh: true });
  if (!products.length) throw new Error("No pude descargar los productos.");
  await Promise.all(["/api/coach/leads", ownFourteenSheetsUrl(viewer.user.id), "/api/coach/health-surveys"].map(tecNativeCachedList));
  const registration = await Promise.race([navigator.serviceWorker.ready, new Promise((_, reject) =>
    setTimeout(() => reject(new Error("No pude preparar la pantalla local. Reabre TEC con conexión.")), 15000))]);
  const worker = navigator.serviceWorker.controller || registration.active;
  if (!worker) throw new Error("Reabre el Coach con conexión para preparar la pantalla.");
  await new Promise((resolve, reject) => {
    const channel = new MessageChannel();
    const timer = setTimeout(() => { channel.port1.close(); reject(new Error("La pantalla aún no está preparada.")); }, 90000);
    channel.port1.onmessage = event => { clearTimeout(timer); channel.port1.close(); event.data?.ok ? resolve() : reject(new Error("Preparación incompleta.")); };
    worker.postMessage({ type: "PREPARE_NATIVE_OFFLINE" }, [channel.port2]);
  });
  const giftImages = Array.from(document.querySelectorAll("[data-program-gift-visual] img"), image => image.getAttribute("src")).filter(path => path?.startsWith("/coach/assets/catalog/"));
  return globalThis.window?.TecNativeOffline.prepareCatalogs([...new Set([...products.map(p => p.imagen_producto).filter(Boolean), ...giftImages])]);
};

async function tecNativeCachedList(url) {
  // This historical inbox is shared with existing offline workflows. Private
  // ticket records are served through a separate, online-only account query.
  const historicalOnly = data => url === "/api/coach/leads" && Array.isArray(data?.leads)
    ? { ...data, leads: data.leads.filter(lead => !lead.personalTicket) } : data;
  if (!globalThis.window?.TecNativeOffline) return historicalOnly(await apiRequest(url));
  const viewer = await getTecCachedViewer();
  const email = String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase();
  if (!email) throw new Error("Entra con tu cuenta para consultar los datos guardados.");
  const key = `offline-list:${email}:${url}`;
  try {
    // Prevent caching a changed server session under the previous account.
    await verifyTecNativeSyncOwner(email);
    const data = historicalOnly(await apiRequest(url, { timeoutMs: 8000 }));
    await tecOfflinePut("cache", { key, ownerEmail: email, value: data, savedAt: new Date().toISOString() });
    return data;
  } catch (error) {
    if ([401, 403].includes(error.status)) throw error;
    const stored = await tecOfflineGet("cache", key);
    if (stored?.ownerEmail === email && stored.value) return { ...historicalOnly(stored.value), offline: true };
    throw error;
  }
}

async function getTecCachedViewer() {
  if (globalThis.window?.TecSessionLock?.locked()) return null;
  const entry = await tecOfflineGet("cache", TEC_VIEWER_CACHE_KEY).catch(() => null);
  return entry?.value ? { ...entry.value, offlineVerifiedAt: entry.verifiedAt || entry.savedAt } : null;
}

async function cacheTecViewer(value = null) {
  if (globalThis.window?.TecSessionLock?.locked()) return;
  if (!value?.authenticated || !(value?.user?.storageIdentity || value?.user?.email)) {
    return;
  }
  resetCoachChatForAccount(value.user.id || value.user._id);
  try { window.localStorage.setItem(COACH_ACTIVE_SELLER_KEY, String(value.user.id || value.user._id)); } catch {}
  await tecOfflinePut("cache", {
    key: TEC_VIEWER_CACHE_KEY,
    value,
    verifiedAt: new Date().toISOString(),
    savedAt: new Date().toISOString()
  }).catch(() => null);
}

async function clearTecCachedViewer() {
  resetCoachChatForAccount("");
  try { window.localStorage.removeItem(COACH_ACTIVE_SELLER_KEY); } catch {}
  await tecOfflineDelete("cache", TEC_VIEWER_CACHE_KEY).catch(() => null);
}

async function queueTecOfflineRequest(item = {}) {
  const viewer = await getTecCachedViewer().catch(() => null);
  const accountId = String(viewer?.user?.id || viewer?.user?._id || "");
  if (item.body?.accountId && String(item.body.accountId) !== accountId) {
    throw new Error("La cuenta cambió. Conserva el formulario y entra con la cuenta que lo creó.");
  }
  const entry = {
    id: item.id || createTecOfflineId(item.kind || "request"),
    kind: item.kind || "request",
    url: item.url || "",
    method: item.method || "POST",
    headers: item.headers || {},
    body: item.body || null,
    formSnapshot: item.formSnapshot || null,
    ownerEmail: String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase(),
    ownerAccountId: accountId,
    attempts: 0,
    lastError: "",
    createdAt: new Date().toISOString()
  };
  if (item.draftKey) {
    if (!entry.ownerEmail || String(item.body?.accountId || "") !== String(viewer?.user?.id || viewer?.user?._id || "")) {
      throw new Error("La cuenta cambió. Conservamos el borrador sin enviarlo.");
    }
    if (globalThis.window?.TecNativeOffline) {
      await tecNativeStore("batch", [
        { op: "put", store: "outbox", value: entry },
        { op: "deleteRevision", store: "cache", key: item.draftKey, revision: item.formSnapshot?.revision }
      ]);
    } else {
    const db = await openTecOfflineDb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction(["outbox", "cache"], "readwrite");
      tx.objectStore("outbox").put(entry);
      const reading = tx.objectStore("cache").get(item.draftKey);
      reading.addEventListener("success", () => {
        if (reading.result?.value?.revision === item.formSnapshot?.revision) tx.objectStore("cache").delete(item.draftKey);
      });
      tx.addEventListener("complete", resolve);
      tx.addEventListener("abort", () => reject(tx.error || new Error("No pude guardar el pendiente en este dispositivo.")));
      tx.addEventListener("error", () => reject(tx.error || new Error("No pude guardar el pendiente en este dispositivo.")));
    });
    }
  } else {
    await tecOfflinePut("outbox", entry);
  }
  window.dispatchEvent(new CustomEvent("tec:offline-status"));
  navigator.serviceWorker?.ready
    ?.then(registration => registration.sync?.register?.("tec-sync-outbox"))
    .catch(() => null);
}

async function getTecOfflinePendingCount() {
  const [outbox, recordings] = await Promise.all([
    tecOfflineGetAll("outbox").catch(() => []),
    tecOfflineGetAll("recordings").catch(() => [])
  ]);
  const viewer = await getTecCachedViewer();
  const email = String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase();
  if (!email) return 0;
  // Active capture is normal work, not an offline failure or a retryable upload.
  return outbox.filter(item => item.ownerEmail === email).length + recordings.filter(item => item.ownerEmail === email &&
    window.TecPwaSafety.recordingCanRetry(item, tecActiveRecordingIds)).length;
}

function attachTecOfflineForm(form, options) {
  if (!window.TecOfflineForms?.attach) {
    const warning = document.createElement("p");
    warning.textContent = "No pude cargar el guardado local. Reabre el Coach con internet antes de llenar este formulario.";
    warning.className = "tec-form-status";
    warning.dataset.state = "error";
    form.append(warning);
    form.querySelector('[type="submit"]')?.setAttribute("disabled", "");
    return { hasDraft: () => false, submit: async () => { throw new Error(warning.textContent); } };
  }
  form.dataset.tecVisitId = getTecVisitId();
  const controller = window.TecOfflineForms.attach(form, { ...options, storage: {
    get: tecOfflineGet, put: tecOfflinePut, all: tecOfflineGetAll, remove: tecOfflineDelete,
    viewer: getTecCachedViewer, queue: queueTecOfflineRequest, flush: flushTecOfflineOutbox, id: createTecOfflineId
  } });
  form._tecOfflineController = controller;
  return controller;
}

function getTecVisitId() {
  let id = window.sessionStorage.getItem("tec-current-visit");
  if (!id) { id = createTecOfflineId("visit"); window.sessionStorage.setItem("tec-current-visit", id); }
  return id;
}

function initTecNewClient(user) {
  const button = document.querySelector("[data-coach-new-client]");
  if (!button) return;
  const note = document.createElement("p"); note.className = "mini-note"; note.setAttribute("role", "status"); button.parentElement.after(note);
  let archiveUrl = "";
  const scopes = ["[data-health-survey-form]", "[data-fourteen-sheet-form]", "[data-native-lead-form]", "[data-demo-outcome-form]", "[data-water-check-form]", "[data-order-calc]", "[data-decision-tool]", "[data-buyer-profile-tool]"];
  button.addEventListener("click", async () => {
    if (document.querySelector('[data-demo-recorder]')?.dataset.captureBusy === "true") {
      note.textContent = "Finaliza la grabación actual (también si está pausada) antes de cambiar de cliente."; return;
    }
    if (document.querySelector('[data-coach-app-page] button[disabled][data-loading="true"], [data-coach-chat-form][data-loading="true"]')) {
      note.textContent = "Espera a que termine el envío o la respuesta del Coach antes de cambiar de cliente."; return;
    }
    if (!window.confirm("¿Empezar con un nuevo cliente? Se limpiarán encuesta, calculadora, notas y contexto de esta visita. Los registros guardados, envíos pendientes y grabaciones NO se borran. Conservaremos una copia local de los datos actuales.")) return;
    button.disabled = true;
    try {
      const snapshot = scopes.map(selector => ({ selector, fields: Array.from(document.querySelector(selector)?.querySelectorAll("input,select,textarea") || []).filter(field => !["password", "file"].includes(field.type) && !field.closest("[data-fourteen-photo-preview]")).map(field => ({ name: field.name || field.id || "", value: field.value, checked: field.checked })) }));
      const email = String(user.storageIdentity || user.email || "").toLowerCase();
      const archive = { key: `visit-archive:${email}:${createTecOfflineId('visit')}`, ownerEmail: email, savedAt: new Date().toISOString(), value: snapshot };
      await tecOfflinePut("cache", archive);
      const forms = scopes.map(selector => document.querySelector(selector)).filter(node => node?.tagName === "FORM");
      window.sessionStorage.setItem("tec-current-visit", createTecOfflineId("visit"));
      forms.forEach(form => { form.dataset.tecVisitId = getTecVisitId(); });
      for (const form of forms) {
        if (form._tecOfflineController) await form._tecOfflineController.startNewVisit();
        else form.reset();
      }
      setActiveCoachHealthSurveyContext(null); setActiveCoachCrmContext(null); setActiveCoachProgram414Context(null);
      setActiveCoachOrderCalcContext(null); setActiveCoachDecisionContext(null); setActiveCoachDemoOutcomeContext(null);
      window.sessionStorage.removeItem(COACH_CHAT_SESSION_KEY);
      window.sessionStorage.removeItem(COACH_DEMO_EVENTS_KEY);
      window.sessionStorage.removeItem(COACH_DEMO_STAGE_KEY);
      syncCoachDemoContextBroadcast();
      document.querySelector("[data-order-calc]")?.resetForNewClient?.();
      document.querySelector("[data-decision-tool-reset]")?.click();
      document.querySelector("[data-buyer-profile-reset]")?.click();
      document.querySelectorAll('[data-coach-chat-messages],[data-coach-chat-messages-floating]').forEach(node => node.replaceChildren());
      document.querySelectorAll('[data-coach-chat-input],[data-coach-chat-input-floating]').forEach(node => { node.value = ""; });
      renderActiveLeadContext(null);
      window.dispatchEvent(new CustomEvent("coach:new-client"));
      window.dispatchEvent(new CustomEvent("coach:visit-change"));
      note.textContent = "Listo para un nuevo cliente. Pendientes y grabaciones conservados. ";
      const link = document.createElement("a"); link.textContent = "Descargar copia de la visita anterior";
      if (archiveUrl) URL.revokeObjectURL(archiveUrl);
      archiveUrl = URL.createObjectURL(new Blob([JSON.stringify(archive, null, 2)], { type: "application/json" }));
      link.href = archiveUrl; link.download = "TEC-visita-anterior.json"; note.append(link);
      button.scrollIntoView({ behavior: "smooth", block: "center" });
    } catch (error) { note.textContent = "No pude preparar el nuevo cliente con seguridad. Revisa el espacio local; no borres la aplicación."; }
    finally { button.disabled = false; }
  });
}
async function completeTecOfflineForm(item, data) {
  if (globalThis.window?.TecNativeOffline) return tecNativeStore("batch", [
    { op: "put", store: "cache", value: { key: `form-result:${item.ownerEmail}:${item.id}`, ownerEmail: item.ownerEmail,
      kind: item.kind, requestId: item.id, value: data, body: item.body, savedAt: new Date().toISOString() } },
    { op: "delete", store: "outbox", key: item.id }
  ]);
  const db = await openTecOfflineDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction(["cache", "outbox"], "readwrite");
    tx.objectStore("cache").put({ key: `form-result:${item.ownerEmail}:${item.id}`, ownerEmail: item.ownerEmail,
      kind: item.kind, requestId: item.id, value: data, body: item.body, savedAt: new Date().toISOString() });
    tx.objectStore("outbox").delete(item.id);
    tx.addEventListener("complete", resolve);
    tx.addEventListener("abort", () => reject(tx.error || new Error("No pude guardar la confirmación local.")));
    tx.addEventListener("error", () => reject(tx.error || new Error("No pude guardar la confirmación local.")));
  });
}

async function recordTecOfflineFormError(item, error) {
  if (globalThis.window?.TecNativeOffline) return tecNativeStore("batch", [{ op: "updateExisting", store: "outbox", key: item.id,
    fields: { attempts: Number(item.attempts || 0) + 1, lastError: String(error.message || "No pude sincronizar.").slice(0, 240),
      lastStatus: Number(error.status || 0), lastAttemptAt: new Date().toISOString() } }]);
  const db = await openTecOfflineDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction("outbox", "readwrite");
    const store = tx.objectStore("outbox");
    const request = store.get(item.id);
    request.addEventListener("success", () => {
      // The other synchronizer may already have committed the confirmation.
      if (request.result) store.put({ ...request.result, attempts: Number(request.result.attempts || 0) + 1,
        lastError: String(error.message || "No pude sincronizar.").slice(0, 240), lastStatus: Number(error.status || 0), lastAttemptAt: new Date().toISOString() });
    });
    tx.addEventListener("complete", resolve);
    tx.addEventListener("abort", () => reject(tx.error));
    tx.addEventListener("error", () => reject(tx.error));
  });
}

async function flushTecOfflineOutbox() {
  if (!navigator.onLine) {
    window.dispatchEvent(new CustomEvent("tec:offline-status"));
    return { synced: 0, pending: await getTecOfflinePendingCount() };
  }

  if (tecOutboxFlushPromise) {
    return await tecOutboxFlushPromise;
  }

  tecOutboxFlushPromise = (async () => {
    const viewer = await getTecCachedViewer().catch(() => null);
    const viewerEmail = String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase();
    if (globalThis.window?.TecNativeOffline) await verifyTecNativeSyncOwner(viewerEmail);
    const items = (await tecOfflineGetAll("outbox").catch(() => [])).sort((a, b) =>
      String(a.createdAt || "").localeCompare(String(b.createdAt || "")) || Number(a.kind === "property-lead") - Number(b.kind === "property-lead")
    );
    let synced = 0;

    for (const item of items) {
      const viewerId = String(viewer?.user?.id || viewer?.user?._id || "");
      const differentOwner = [item.ownerAccountId, item.body?.accountId].some(id => id && String(id) !== viewerId);
      if (!item.ownerEmail || !viewerEmail || item.ownerEmail !== viewerEmail || differentOwner) {
        continue;
      }

      const controller = typeof AbortController === "function" && typeof setTimeout === "function" ? new AbortController() : null;
      const timer = controller ? setTimeout(() => controller.abort(), 20000) : null;
      try {
        const response = await fetch(item.url, {
          ...(controller ? { signal: controller.signal } : {}),
          method: item.method || "POST",
          credentials: "same-origin",
          headers: {
            ...(item.body ? { "Content-Type": "application/json" } : {}),
            ...(item.headers || {}),
            "X-TEC-Request-ID": item.id,
            "X-TEC-Account-ID": String(item.body?.accountId || item.ownerAccountId || viewer.user.id || viewer.user._id || "")
          },
          ...(item.body ? { body: JSON.stringify(item.body) } : {})
        });

        if (!response.ok) {
          const payload = await response.json().catch(() => ({}));
          throw Object.assign(new Error(payload.error || `No pude sincronizar (${response.status}).`), { status: response.status });
        }

        if (["health-survey", "recruitment", "demo-outcome", "lead", "programa-4-en-14"].includes(item.kind)) {
          await completeTecOfflineForm(item, await response.json());
        } else {
          await tecOfflineDelete("outbox", item.id);
        }
        synced += 1;
      } catch (error) {
        if (globalThis.window?.TecNativeOffline || ["health-survey", "recruitment", "demo-outcome", "lead", "programa-4-en-14"].includes(item.kind)) {
          await recordTecOfflineFormError(item, error).catch(() => null);
        } else await tecOfflinePut("outbox", {
          ...item,
          attempts: Number(item.attempts || 0) + 1,
          lastError: String(error.message || "No pude sincronizar.").slice(0, 240),
          lastAttemptAt: new Date().toISOString()
        }).catch(() => null);
        if (!navigator.onLine || ["TypeError", "AbortError"].includes(error?.name) || [401, 403].includes(error?.status)) {
          break;
        }
      } finally {
        if (timer) clearTimeout(timer);
      }
    }

    const recordingSync = await syncTecOfflineRecordings().catch(() => ({ synced: 0 }));
    synced += Number(recordingSync.synced || 0);
    window.dispatchEvent(new CustomEvent("tec:offline-status", { detail: { synced } }));
    window.dispatchEvent(new CustomEvent("coach-crm-refresh-request", { detail: { synced } }));
    return { synced, pending: await getTecOfflinePendingCount() };
  })();

  try {
    return await tecOutboxFlushPromise;
  } finally {
    tecOutboxFlushPromise = null;
  }
}

function initTecOfflineStatus() {
  if (!document.body || document.querySelector("[data-tec-offline-status]")) {
    return;
  }

  const status = document.createElement("button");
  status.type = "button";
  status.className = "tec-offline-status";
  status.dataset.tecOfflineStatus = "";
  status.hidden = true;
  status.setAttribute("aria-live", "polite");
  document.body.appendChild(status);

  const render = async event => {
    if (status.dataset.busy === "true") return;
    const pending = await getTecOfflinePendingCount().catch(() => 0);
    const online = navigator.onLine;
    status.hidden = online && pending === 0;
    status.dataset.state = online ? (pending ? "syncing" : "online") : "offline";
    status.textContent = !online
      ? `Sin internet · ${pending ? `${pending} pendiente${pending === 1 ? "" : "s"}` : "revisa el estado de cada formulario"}`
      : pending
        ? `${pending} pendiente${pending === 1 ? "" : "s"} · toca para reintentar`
        : event?.detail?.synced
          ? "Todo sincronizado"
          : "Conectado";
    if (online && !pending && event?.detail?.synced) {
      status.hidden = false;
      window.setTimeout(() => {
        status.hidden = true;
      }, 3500);
    }
  };

  // The seller must see that the tap did something: «Enviando…» while it works, then the result.
  status.addEventListener("click", async () => {
    if (!navigator.onLine || status.dataset.busy === "true") return;
    status.dataset.busy = "true";
    status.textContent = "Enviando…";
    let result = null;
    try {
      result = await flushTecOfflineOutbox();
    } catch {
      result = { pending: 1 };
    }
    status.dataset.busy = "false";
    if (result?.pending) {
      status.textContent = `No se pudo enviar todavía · ${result.pending} pendiente${result.pending === 1 ? "" : "s"}. Está guardado en el teléfono.`;
      window.setTimeout(() => render().catch(() => null), 4000);
    } else {
      await render({ detail: { synced: Math.max(1, Number(result?.synced || 0)) } }).catch(() => null);
    }
  });
  window.addEventListener("tec:offline-status", render);
  navigator.serviceWorker?.addEventListener?.("message", event => {
    if (event.data?.type === "TEC_OFFLINE_SYNC") {
      window.dispatchEvent(new CustomEvent("tec:offline-status", { detail: { synced: Number(event.data.synced || 0) } }));
    }
  });
  window.addEventListener("online", () => flushTecOfflineOutbox().catch(() => render()));
  window.addEventListener("offline", render);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && navigator.onLine) {
      flushTecOfflineOutbox().catch(() => render());
    }
  });
  // iOS can resume without an online event. Retry while foregrounded; never
  // promise background execution after the OS suspends the app.
  if (globalThis.window?.TecNativeOffline) window.setInterval(() => {
    if (!document.hidden && navigator.onLine) flushTecOfflineOutbox().catch(() => null);
  }, 60000);
  render();
}

function normalizeTecCatalogText(value = "") {
  return String(value || "")
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[^a-z0-9ñ]+/g, " ")
    .trim();
}

async function loadCoachOfflineCatalog({ refresh = false } = {}) {
  if (coachOfflineCatalogPromise && !refresh) {
    return await coachOfflineCatalogPromise;
  }

  coachOfflineCatalogPromise = (async () => {
    let products = [];
    try {
      const data = await apiRequest("/api/coach/catalog-offline", { timeoutMs: 8000 });
      products = Array.isArray(data.products) ? data.products : [];
      if (products.length) {
        await tecOfflinePut("cache", {
          key: TEC_CATALOG_CACHE_KEY,
          value: products,
          version: data.version || "",
          savedAt: new Date().toISOString()
        }).catch(() => null);
      }
    } catch (error) {
      const cached = await tecOfflineGet("cache", TEC_CATALOG_CACHE_KEY).catch(() => null);
      products = Array.isArray(cached?.value) ? cached.value : [];
    }

    if (products.length && navigator.serviceWorker) {
      const registration = await navigator.serviceWorker.ready.catch(() => null);
      const worker = navigator.serviceWorker.controller || registration?.active;
      worker?.postMessage({
          type: "CACHE_CATALOG_ASSETS",
          urls: Array.from(new Set(products.map(item => String(item.imagen_producto || "").trim()).filter(Boolean)))
        });
    }

    return products;
  })();

  try {
    return await coachOfflineCatalogPromise;
  } finally {
    if (refresh) {
      coachOfflineCatalogPromise = null;
    }
  }
}

let coachOfflineSearchProducts = null;
let coachOfflineSearchIndex = [];
async function searchCoachOfflineCatalog(rawQuery = "") {
  const products = await loadCoachOfflineCatalog();
  const search = globalThis.TecProductSearch;
  if (!search) return [];
  if (products !== coachOfflineSearchProducts) {
    coachOfflineSearchProducts = products;
    coachOfflineSearchIndex = search.createIndex(products);
  }
  return search.search(coachOfflineSearchIndex, rawQuery).map(result => result.item);
}

async function saveTecOfflineRecording(recording = {}) {
  const viewer = await getTecCachedViewer().catch(() => null);
  const current = recording.localId ? await tecOfflineGet("recordings", recording.localId).catch(() => null) : null;
  const next = {
    ...(current || {}),
    ...recording,
    localId: recording.localId || current?.localId || createTecOfflineId("recording"),
    ownerEmail: recording.ownerEmail || current?.ownerEmail || String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase(),
    createdAt: current?.createdAt || recording.createdAt || new Date().toISOString(),
    updatedAt: new Date().toISOString()
  };
  await tecOfflinePut("recordings", next);
  window.dispatchEvent(new CustomEvent("tec:offline-status"));
  return next;
}

async function saveTecOfflineAudioChunk({ localId, index, blob, durationSeconds, mimeType = "audio/webm" } = {}) {
  if (!localId || !Number.isInteger(index) || !blob?.size) {
    throw new Error("No pude proteger ese fragmento de audio.");
  }
  const key = `${localId}:${String(index).padStart(4, "0")}`;
  await tecOfflinePut("audioChunks", {
    key,
    localId,
    index,
    blob,
    durationSeconds: Math.max(1, Number(durationSeconds || 0)),
    mimeType: mimeType || blob.type || "audio/webm",
    sizeBytes: blob.size,
    createdAt: new Date().toISOString()
  });
  return key;
}

async function getTecOfflineAudioChunks(localId = "") {
  const chunks = await tecOfflineGetAll("audioChunks");
  return chunks.filter(item => item.localId === localId && !item.draft).sort((a, b) => Number(a.index || 0) - Number(b.index || 0));
}

async function finalizeTecAudioSegment(chunk) {
  if (globalThis.window?.TecNativeOffline) return tecNativeStore("batch", [
    { op: "put", store: "audioChunks", value: { ...chunk, key: `${chunk.localId}:${String(chunk.index).padStart(4, "0")}`,
      finalized: true, sizeBytes: chunk.blob.size, createdAt: new Date().toISOString() } },
    { op: "deletePrefix", store: "audioChunks", key: `${chunk.localId}:${String(chunk.index).padStart(4, "0")}:part:` }
  ]);
  const db = await openTecOfflineDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction("audioChunks", "readwrite");
    const store = tx.objectStore("audioChunks");
    const prefix = `${chunk.localId}:${String(chunk.index).padStart(4, "0")}:part:`;
    store.put({ ...chunk, key: `${chunk.localId}:${String(chunk.index).padStart(4, "0")}`, finalized: true,
      sizeBytes: chunk.blob.size, createdAt: new Date().toISOString() });
    const request = store.openKeyCursor(IDBKeyRange.bound(prefix, `${prefix}\uffff`));
    request.addEventListener("success", () => {
      const cursor = request.result;
      if (cursor) { store.delete(cursor.primaryKey); cursor.continue(); }
    });
    tx.addEventListener("complete", resolve);
    tx.addEventListener("abort", () => reject(tx.error || new Error("No pude proteger el segmento completo.")));
    tx.addEventListener("error", () => reject(tx.error || new Error("No pude proteger el segmento completo.")));
  });
}

async function getTecAudioTail(localId) {
  return (await tecOfflineGetAll("audioChunks")).filter(item => item.localId === localId && item.draft)
    .sort((a, b) => a.key.localeCompare(b.key));
}

async function withTecRecordingLock(localId, action) {
  if (navigator.locks?.request) {
    return navigator.locks.request(`tec-audio:${localId}`, { ifAvailable: true }, lock => lock ? action() : null);
  }
  return action();
}

async function holdTecRecordingLock(localId) {
  if (!navigator.locks?.request) return () => {};
  return new Promise((resolve, reject) => {
    let held;
    held = navigator.locks.request(`tec-audio:${localId}`, { ifAvailable: true }, async lock => {
      if (!lock) throw new Error("Esta grabación está abierta en otra ventana.");
      await new Promise(release => resolve(async () => { release(); await held; }));
    }).catch(reject);
  });
}

async function uploadTecStoredAudioChunk(serverSessionId, chunk, { retryId = "" } = {}) {
  // Store receipts separately from the audio. Native copies can remain on disk
  // without decoding or rewriting their binary contents.
  const receiptKey = `demo-audio-receipts:${serverSessionId}`;
  const receipt = await tecOfflineGet("cache", receiptKey).catch(() => null);
  const confirmed = receipt?.confirmed || {};
  if (Object.hasOwn(confirmed, chunk.index) && (!retryId || confirmed[chunk.index] === retryId)) return;

  const response = await fetch(`/api/coach/demo-analyses/${encodeURIComponent(serverSessionId)}/chunks`, {
    method: "POST",
    credentials: "same-origin",
    headers: {
      "Content-Type": chunk.mimeType || chunk.blob?.type || "audio/webm",
      "X-Coach-Chunk-Index": String(chunk.index),
      "X-Coach-Chunk-Duration": String(Math.max(1, Math.round(Number(chunk.durationSeconds || 0)))),
      ...(retryId ? { "X-Coach-Retry-Empty": "1", "X-Coach-Retry-Id": retryId } : {})
    },
    body: globalThis.window?.TecNativeOffline ? await materializeTecAudioBlob(chunk.blob) : chunk.blob
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(data.error || "No pude subir un fragmento guardado.");
    error.status = response.status;
    throw error;
  }
  if (data.ok !== true || !["transcribed", "staged"].includes(data.chunk?.status) || data.chunk.index !== chunk.index) {
    throw Object.assign(new Error("El servidor no confirmó el segmento. La copia local se conserva."), { status: 502 });
  }
  // An unavailable receipt store can cost another upload on recovery. The
  // server deduplicates it, and we never discard the original audio here.
  await tecOfflinePut("cache", { key: receiptKey, confirmed: { ...confirmed, [chunk.index]: retryId } }).catch(() => null);
}

async function syncTecOfflineRecording(localId = "") {
  if (tecRecordingSyncTasks.has(localId)) return tecRecordingSyncTasks.get(localId);
  const task = withTecRecordingLock(localId, () => syncTecOfflineRecordingUnlocked(localId));
  tecRecordingSyncTasks.set(localId, task);
  try { return await task; } finally { tecRecordingSyncTasks.delete(localId); }
}

async function syncTecOfflineRecordingUnlocked(localId = "") {
  if (!navigator.onLine || !localId) {
    throw new Error("Sin conexion para sincronizar la grabacion.");
  }

  let recording = await tecOfflineGet("recordings", localId);
  if (!recording || tecActiveRecordingIds.has(localId)) {
    return null;
  }

  if (!["ready", "syncing", "queued-local"].includes(recording.status)) return null;

  const viewer = await getTecCachedViewer().catch(() => null);
  const viewerEmail = String(viewer?.user?.storageIdentity || viewer?.user?.email || "").trim().toLowerCase();
  if (!recording.ownerEmail || !viewerEmail || recording.ownerEmail !== viewerEmail || recording.consentConfirmed !== true) {
    return null;
  }
  if (globalThis.window?.TecNativeOffline) await verifyTecNativeSyncOwner(viewerEmail);

  async function settleTecRecording(recording, analysis) {
    const localId = recording.localId;
    if (!analysis?.id || analysis.id !== recording.serverSessionId) {
      throw Object.assign(new Error("El servidor no confirmó el análisis. Tu audio se conserva."), { status: 502 });
    }
    const receiptKey = `demo-audio-receipts:${recording.serverSessionId}`;
    if (analysis.status === "queued_local") {
      if (recording.status !== "queued-local") {
        await saveTecOfflineRecording({ ...recording, status: "queued-local", lastError: "", lastStatus: 0 });
      }
      return analysis;
    }
    if (analysis.status === "needs_audio" || (recording.status === "queued-local" && analysis.status === "error")) {
      const status = analysis.status === "needs_audio" ? "needs-audio" : "local-error";
      if (status === "local-error") await tecOfflineDelete("cache", receiptKey).catch(() => null);
      await saveTecOfflineRecording({ ...recording, status, retryEmpty: false, retryId: "",
        lastError: analysis.error || "", lastStatus: 0 });
      window.dispatchEvent(new CustomEvent("tec:offline-status", { detail: { recordingId: localId, analysis } }));
      return analysis;
    }
    if (analysis.status !== "completed" || !analysis.report) {
      throw Object.assign(new Error("El servidor todavía no confirmó el reporte completo. La grabación sigue pendiente."), { status: 502 });
    }
    if (recording.analyzeCompletePartsOnly || (await getTecAudioTail(localId)).length) {
      await saveTecOfflineRecording({ ...recording, status: "partial-synced", analysisId: analysis.id });
    } else if (globalThis.window?.TecNativeOffline) {
      await saveTecOfflineRecording({ ...recording, status: "synced", analysisId: analysis.id, lastError: "", lastStatus: 0 });
    } else {
      for (const chunk of await getTecOfflineAudioChunks(localId)) await tecOfflineDelete("audioChunks", chunk.key);
      await tecOfflineDelete("recordings", localId);
      await tecOfflineDelete("cache", receiptKey).catch(() => null);
    }
    window.dispatchEvent(new CustomEvent("tec:offline-status", { detail: { synced: 1, recordingId: localId, analysis } }));
    return analysis;
  }

  if (recording.status === "queued-local") {
    try {
      const data = await apiRequest(`/api/coach/demo-analyses/${encodeURIComponent(recording.serverSessionId)}`, { timeoutMs: 8000 });
      return await settleTecRecording(recording, data.analysis);
    } catch (error) {
      if (error.status !== 404) throw error;
      await saveTecOfflineRecording({ ...recording, status: "local-removed", lastError: "" });
      return null;
    }
  }

  const tail = await getTecAudioTail(localId);
  if (tail.length && !recording.analyzeCompletePartsOnly) {
    await saveTecOfflineRecording({ ...recording, status: "needs-review", lastError: "El último segmento se interrumpió. Revisa la copia local antes de analizar." });
    return null;
  }

  // Older clients persisted the retry flag without an operation ID.
  const retryId = recording.retryEmpty ? recording.retryId || createTecOfflineId("retranscripcion") : "";
  recording = await saveTecOfflineRecording({ ...recording, status: "syncing", retryId });

  let failureStage = "session";
  try {
    if (!recording.serverSessionId) {
      const created = await apiRequest("/api/coach/demo-analyses", {
        method: "POST",
        body: {
          consentConfirmed: true,
          knownOutcome: recording.knownOutcome || "unknown",
          startedAt: recording.startedAt || recording.createdAt,
          ...(recording.closeVisitId ? { closeVisitId:recording.closeVisitId, closeCrmId:recording.closeCrmId || "" } : {}),
          ...(recording.autoSave || {}),
          clientRecordingId: recording.localId, localQueueVersion: 1
        }, timeoutMs: 15000
      });
      recording = await saveTecOfflineRecording({
        ...recording,
        serverSessionId: created.analysis?.id || "",
        status: "syncing"
      });
    }

    if (!recording.serverSessionId) {
      throw new Error("No pude crear la sesion para enviar el audio.");
    }

    failureStage = "transcription";
    const chunks = await getTecOfflineAudioChunks(localId);
    const invalidChunks = chunks.filter(chunk => (chunk.blob?.size || 0) < 32);
    const partial = recording.analyzeCompletePartsOnly === true;
    if (invalidChunks.length && !partial) {
      throw Object.assign(new Error("Hay segmentos sin audio utilizable. Revisa la grabación y elige analizar solo los segmentos válidos."), { status: 422, captureInterrupted: true });
    }
    const includedChunks = chunks.filter(chunk => (chunk.blob?.size || 0) >= 32);
    if (partial && !includedChunks.length) throw Object.assign(new Error("No hay segmentos válidos en este dispositivo para analizar."), { status: 422, captureInterrupted: true });
    for (const chunk of includedChunks) {
      await uploadTecStoredAudioChunk(recording.serverSessionId, chunk, { retryId });
    }

    failureStage = "analysis";
    const completed = await apiRequest(
      `/api/coach/demo-analyses/${encodeURIComponent(recording.serverSessionId)}/complete`,
      {
        method: "POST",
        body: {
          knownOutcome: recording.knownOutcome || "unknown",
          audioReviewVersion: 1,
          recordingGaps: recording.recordingGaps || [],
          ...(partial ? { allowPartial: true, includedChunkIndexes: includedChunks.map(chunk => Number(chunk.index)),
            expectedChunkIndexes: includedChunks.map(chunk => Number(chunk.index)) } : Number(recording.protectedChunks) > 0 ? {
            expectedChunkIndexes: Array.from({ length: Number(recording.protectedChunks) }, (_, index) => index)
          } : {})
        }
      }
    );
    return await settleTecRecording(recording, completed.analysis);
  } catch (error) {
    // The server can explicitly report missing transcriptions. Let the next
    // sync recover them from the original audio even if a local receipt exists.
    if (failureStage === "analysis" && error.status === 409) {
      await tecOfflineDelete("cache", `demo-audio-receipts:${recording.serverSessionId}`).catch(() => null);
    }
    await saveTecOfflineRecording({
      ...recording,
      status: error.captureInterrupted || error.status === 422 ? "needs-review" : "ready",
      attempts: Number(recording.attempts || 0) + 1,
      lastError: String(error.message || "No pude sincronizar la grabacion.").slice(0, 240),
      lastStatus: Number(error.status || 0), lastErrorName: error.name || "Error", failureStage,
      lastAttemptAt: new Date().toISOString()
    }).catch(() => null);
    throw error;
  }
}

async function syncTecOfflineRecordings() {
  return syncTecRecordingsByStatus(["ready", "syncing", "queued-local"]);
}

async function syncTecRecordingsByStatus(statuses) {
  if (!navigator.onLine) {
    return { synced: 0 };
  }
  const recordings = (await tecOfflineGetAll("recordings").catch(() => []))
    .filter(item => statuses.includes(item.status) && !tecActiveRecordingIds.has(item.localId))
    .sort((a, b) => String(a.createdAt || "").localeCompare(String(b.createdAt || "")));
  let synced = 0;
  for (const recording of recordings) {
    try {
      const result = await syncTecOfflineRecording(recording.localId);
      if (result?.status === "completed") synced += 1;
    } catch (error) {
      if (!navigator.onLine || error?.status === 401 || error?.status === 403) {
        break;
      }
    }
  }
  return { synced };
}
// Durante esta etapa el portal principal se concentra en ayudar al representante
// dentro de la casa: demo, objeciones y cierre. Los demas modulos siguen
// existiendo en el codigo y se pueden reactivar cuando toque ampliar el flujo.
const COACH_FOCUSED_WORKSPACE_TAB = "cierre";
const DAILY_PRIZE_DURATION_MS = 5 * 60 * 1000;
const COACH_DEMO_STAGE_CONFIG = [
  {
    id: "rompe_hielo",
    label: "Rompe hielo",
    copy: "Conecta primero y deja que la conversacion agarre confianza.",
    coachReply:
      "Rompe de hielo activo. Habla de donde son, en que trabajan, cuantos anos tienen aqui y solo busca conectar. Todavia no cierres ni expliques todo."
  },
  {
    id: "entrega_regalo",
    label: "Entrega regalo",
    copy: "Cumple primero y usa el regalo como puente natural para lo que sigue.",
    coachReply:
      "Entrega de regalo activa. Cumple primero, crea confianza y conecta ese regalo con el programa de regalos para abrir la siguiente parte."
  },
  {
    id: "programa_4_14",
    label: "Programa 4 en 14",
    copy: "Pide referencias con claridad y deja bien explicado como se gana el regalo.",
    coachReply:
      "Programa 4 en 14 activo. Pide hasta 10 referencias y recuerda que el regalo se gana si logran 4 demos en 14 dias."
  },
  {
    id: "cita_instantanea",
    label: "Cita instantanea",
    copy: "Aqui solo buscas dia y hora. La meta es apartar la cita.",
    coachReply:
      "Cita instantanea activa. Haz que el anfitrion diga hola y te pase el telefono. Tu solo busca dia y hora, no vendas producto."
  },
  {
    id: "encuesta_salud",
    label: "Encuesta",
    copy: "Recoge informacion util para personalizar mejor la presentacion y el cierre.",
    coachReply:
      "Encuesta de salud activa. Llenala simple, escucha mucho y deja que sus respuestas te preparen los cierres de despues."
  },
  {
    id: "demo_producto",
    label: "Demo",
    copy: "Aqui presentas productos, pruebas y valor segun lo que mas le sirve a esa casa.",
    coachReply:
      "Demo activa. Ensena catalogo, uso diario, pruebas de agua y conecta lo visto con lo que mas les serviria en su casa."
  },
  {
    id: "cierre_final",
    label: "Cierre",
    copy: "Aqui ya puedes usar todas las herramientas para pedir decision con claridad.",
    coachReply:
      "Cierre activo. Ya puedes usar calculadora, balance, descuentos, regalos y apoyo del jefe para pedir decision con claridad."
  },
  {
    id: "invitacion_negocio",
    label: "Invitacion al negocio",
    copy: "Ultimo paso para presentar la oportunidad solo si viste apertura real.",
    coachReply:
      "Invitacion al negocio activa. Ofrece la oportunidad con calma y segun la apertura que viste en la casa, sin mezclarla temprano con la venta principal."
  }
];
const DAILY_PRIZE_OFFERS = {
  "305": {
    code: "305",
    type: "discount",
    title: "Descuento especial",
    copy: "Activalo solo cuando ya viste interes real y quieras ayudarles a tomar la decision hoy.",
    note: "Confirma el descuento autorizado y aplícalo manualmente al pedido. TEC no cambia los importes ni envía promociones a RoyalOne."
  },
  "14407": {
    code: "14407",
    type: "gift",
    title: "Regalo especial",
    copy: "Usalo cuando la compra ya va en serio y quieras cerrar con valor extra, no como gancho temprano.",
    note: "Condición indicada: compra arriba de $2500. Confirma que el pedido y el regalo cumplan los términos autorizados; TEC no los valida ni aplica automáticamente."
  }
};
const FOURTEEN_SHEET_DEFAULT_REFERRALS = 4;
const FOURTEEN_SHEET_MAX_REFERRALS = 11;
const COACH_LEAD_STATUS_OPTIONS = [
  { value: "nuevo", label: "Nuevo" },
  { value: "contactado", label: "Contactado" },
  { value: "agendado", label: "Agendado" },
  { value: "cliente", label: "Cliente" },
  { value: "archivado", label: "Archivado" }
];
const COACH_LEAD_SOURCE_LABELS = {
  captura_manual: "Captura manual",
  campana_digital: "Campana digital",
  rifa_digital: "Rifa digital",
  programa_4_en_14: "Programa 4 en 14",
  contactos_compartidos: "Contactos compartidos",
  chef_personal: "Chef personal",
  llamada: "Llamada",
  demo: "Demo",
  referencia: "Referencia",
  evento: "Evento",
  otro: "Otro"
};
const COACH_LEAD_DESTINATION_LABELS = {
  carpeta_privada: "Solo mi carpeta privada",
  correo_personal: "Mi correo personal",
  google_sheets: "Google Sheets / Apps Script",
  webhook_crm: "Webhook / CRM"
};
const COACH_LEAD_NEXT_ACTION_OPTIONS = [
  { value: "", label: "Sin proxima accion" },
  { value: "llamar", label: "Llamar" },
  { value: "whatsapp", label: "WhatsApp" },
  { value: "cita", label: "Agendar cita" },
  { value: "demo", label: "Preparar demo" },
  { value: "seguimiento", label: "Dar seguimiento" },
  { value: "correo", label: "Mandar correo" }
];
const COACH_CRM_SOURCE_LABELS = {
  lead: "Lead",
  programa_4_en_14: "4 en 14",
  reclutamiento: "Reclutamiento"
};
const COACH_CRM_STATUS_LABELS = {
  nuevo: "Nuevo",
  intentando: "Intentando",
  no_atendio: "No atendio",
  seguimiento: "Seguimiento",
  cita_agendada: "Cita agendada",
  reagendada: "Reagendada",
  ya_afuera: "Ya afuera",
  entro_a_casa: "Entro a casa",
  demo_hecha: "Demo hecha",
  venta: "Venta",
  no_venta: "No venta"
};
const COACH_PLAN_CONFIG = {
  basico: {
    name: "Plan Básico de $30",
    copy: "El Coach completo para un vendedor: 40 minutos de voz y 5 demos en la nube al mes.",
    signupLabel: "Crear cuenta y continuar al Básico",
    memberLabel: "Continuar con el plan Básico",
    memberCopy: "Tu cuenta ya existe. Solo falta abrir el plan Básico para activar tu Coach."
  },
  monthly: {
    name: "Plan Equipo de $50",
    copy: "Tú y hasta 2 subcuentas: 150 minutos de voz y 15 demos en la nube al mes para todos.",
    signupLabel: "Crear cuenta y continuar al plan Equipo",
    memberLabel: "Continuar con el plan Equipo",
    memberCopy: "Tu cuenta ya existe. Solo falta abrir el plan Equipo para activar tu Coach."
  },
  annual: {
    name: "Plan Equipo anual de $500",
    copy: "Todo lo del plan Equipo por 12 meses. Ahorras 2 meses al pagar anual.",
    signupLabel: "Crear cuenta y continuar al anual",
    memberLabel: "Continuar con el plan anual",
    memberCopy: "Tu cuenta ya existe. Solo falta abrir el plan anual para activar tu Coach."
  },
  distribuidor: {
    name: "Plan Distribuidor de $100",
    copy: "Tú y hasta 5 subcuentas: 350 minutos de voz y 40 demos en la nube al mes para todos.",
    signupLabel: "Crear cuenta y continuar al plan Distribuidor",
    memberLabel: "Continuar con el plan Distribuidor",
    memberCopy: "Tu cuenta ya existe. Solo falta abrir el plan Distribuidor para activar tu Coach."
  }
};
const ORDER_CALC_PRODUCT_COUNT = 3;
const DECISION_TOOL_ROW_COUNT = 5;
const BUYER_PROFILE_OPTIONS = [
  { value: "0", label: "Elige una opcion" },
  { value: "1", label: "Poco" },
  { value: "2", label: "Algo" },
  { value: "3", label: "Mucho" },
  { value: "4", label: "Muchisimo" }
];
const BUYER_PROFILE_QUESTIONS = [
  {
    id: "family_health",
    title: "Que tanto te importa cuidar la salud de tu casa?",
    hint: "Sirve para ver si lo mueve la familia y el bienestar.",
    group: "family"
  },
  {
    id: "family_clean_cooking",
    title: "Que tanto te importa cocinar con menos grasa?",
    hint: "Ayuda a saber si le importa una cocina mas limpia.",
    group: "family"
  },
  {
    id: "money_savings",
    title: "Que tanto te importa ahorrar con el tiempo?",
    hint: "Mide si le pesa el ahorro y el valor real.",
    group: "money"
  },
  {
    id: "money_durable",
    title: "Que tanto te importa comprar algo que dure?",
    hint: "Mide si piensa a largo plazo.",
    group: "money"
  },
  {
    id: "practical_speed",
    title: "Que tanto te ayudaria cocinar mas rapido?",
    hint: "Nos dice si quiere facilidad y menos vuelta.",
    group: "practical"
  },
  {
    id: "practical_daily",
    title: "Que tanto usarias esto en tu dia a dia?",
    hint: "Mide si lo ve util de verdad.",
    group: "practical"
  },
  {
    id: "proof_evidence",
    title: "Antes de comprar, que tanto ocupas ver pruebas?",
    hint: "Nos dice si primero necesita confiar.",
    group: "proof"
  },
  {
    id: "proof_water",
    title: "Que tanto te ayudaria ver datos del agua de tu zona?",
    hint: "Mide si le ayuda ver evidencia concreta.",
    group: "proof"
  }
];
const DAILY_PRIZE_DEFAULT_STATE = {
  code: "",
  offerCode: "",
  status: "idle",
  startedAt: "",
  expiresAt: "",
  claimedAt: ""
};

function buildCoachId(prefix) {
  if (window.crypto && typeof window.crypto.randomUUID === "function") {
    return `${prefix}-${window.crypto.randomUUID()}`;
  }

  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function resetCoachChatForAccount(accountId = "") {
  try {
    const owner = String(accountId || "");
    if (!owner || window.sessionStorage.getItem(COACH_CHAT_OWNER_KEY) !== owner) {
      window.sessionStorage.removeItem(COACH_CHAT_SESSION_KEY);
      if (owner) window.sessionStorage.setItem(COACH_CHAT_OWNER_KEY, owner);
      else window.sessionStorage.removeItem(COACH_CHAT_OWNER_KEY);
      window.dispatchEvent?.(new Event("tec:coach-session-change"));
    }
  } catch { /* Storage denial must not block login or saving a form. */ }
}

function getCoachChatSessionId() {
  const saved = window.sessionStorage.getItem(COACH_CHAT_SESSION_KEY);

  if (saved) {
    return saved;
  }

  const newId = buildCoachId("coach-session");
  window.sessionStorage.setItem(COACH_CHAT_SESSION_KEY, newId);
  return newId;
}

function getCoachVisitorId() {
  const saved = window.localStorage.getItem(COACH_CHAT_VISITOR_KEY);

  if (saved) {
    return saved;
  }

  const newId = buildCoachId("coach-visitor");
  window.localStorage.setItem(COACH_CHAT_VISITOR_KEY, newId);
  return newId;
}

function setMessage(target, message, state = "info") {
  if (!target) {
    return;
  }

  target.textContent = message;
  target.dataset.state = state;
  target.classList.add("is-visible");
}

function clearMessage(target) {
  if (!target) {
    return;
  }

  target.textContent = "";
  target.dataset.state = "info";
  target.classList.remove("is-visible");
}

function setButtonLoading(button, loading, label = "Procesando...") {
  if (!button) {
    return;
  }

  if (!button.dataset.defaultLabel) {
    button.dataset.defaultLabel = button.textContent;
  }

  button.disabled = loading;
  button.dataset.loading = loading ? "true" : "false";
  button.textContent = loading ? label : button.dataset.defaultLabel;
}

function formatDate(dateString) {
  if (!dateString) {
    return "Sin fecha";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "Sin fecha";
  }

  return new Intl.DateTimeFormat("es-US", {
    year: "numeric",
    month: "long",
    day: "numeric"
  }).format(date);
}

function hasCoachAccess(user = null) {
  return Boolean(user && (user.accessGranted || user.subscriptionActive));
}

function getCoachPortalMode(user = null) {
  const explicitMode = String(user?.portalMode || "").trim().toLowerCase();

  if (explicitMode) {
    return explicitMode;
  }

  return window.location.pathname.startsWith("/coach/telemarketing") ? "telemarketing" : "default";
}

function getCoachHomePath(user = null) {
  const explicitPath = String(user?.homePath || "").trim();

  if (explicitPath) {
    return explicitPath;
  }

  return getCoachPortalMode(user) === "telemarketing" ? "/coach/telemarketing/" : "/coach/app/";
}

function getCoachEffectiveOwnerId(user = null) {
  return String(user?.ownerUserId || user?.teamOwnerUserId || user?.id || "").trim();
}

function syncCoachManagerUi(user = null) {
  const canManageTeam = Boolean(user?.managesTeam);
  const canViewTeam = Boolean(user?.canViewTeam || canManageTeam);
  const canUseTerritory = Boolean(user && user.accountType !== "seat");
  const canViewControlTower = Boolean(user?.canViewControlTower);
  const portalMode = getCoachPortalMode(user);
  const isTelemarketing = portalMode === "telemarketing";
  const brandSubtitle = isTelemarketing
    ? "Cabina privada para seguimiento, llamadas y conversion del equipo."
    : "Area privada para distribuidores";
  const activeKicker = isTelemarketing ? "Canal telemarketing" : "Coach activo";
  const statusCopy = isTelemarketing ? "CRM listo" : "Listo";
  const workspaceCopy = isTelemarketing
    ? "Portal operativo para telemarketing. Aqui trabajas tu CRM asignado y el tablero 4 en 14 sin salir del flujo."
    : "";

  document.documentElement.dataset.coachPortalMode = portalMode;
  document.documentElement.dataset.coachTeamManager = canManageTeam ? "true" : "false";
  document.documentElement.dataset.coachTeamViewer = canViewTeam ? "true" : "false";
  document.documentElement.dataset.coachTeamSeatCreator = !isTelemarketing && (canManageTeam || user?.canCreateDirectSeller) ? "true" : "false";
  document.title = isTelemarketing ? "Telemarketing | TEC" : "Coach Privado | TEC Total Elite Coaching";

  document.querySelectorAll("[data-coach-home-link]").forEach(node => {
    node.href = getCoachHomePath(user);
  });

  document.querySelectorAll("[data-coach-brand-subtitle]").forEach(node => {
    node.textContent = brandSubtitle;
  });

  document.querySelectorAll("[data-coach-active-kicker]").forEach(node => {
    node.textContent = activeKicker;
  });

  document.querySelectorAll("[data-coach-chat-status]").forEach(node => {
    node.textContent = statusCopy;
  });

  document.querySelectorAll("[data-coach-workspace-copy]").forEach(node => {
    node.textContent = workspaceCopy;
  });

  document.querySelectorAll("[data-coach-workspace-tab]").forEach(node => {
    const tabId = String(node.dataset.coachWorkspaceTab || "").trim();
    const focusedTabs = canViewTeam
      ? [COACH_FOCUSED_WORKSPACE_TAB, "actividad", "mapa", "audiolibros", "equipo"]
      : [COACH_FOCUSED_WORKSPACE_TAB, "actividad", "mapa", "audiolibros"];
    node.hidden = isTelemarketing ? !["crm", "program414", "audiolibros"].includes(tabId) : !focusedTabs.includes(tabId);
  });

  document.querySelectorAll("[data-telemarketing-hide]").forEach(node => {
    node.hidden = isTelemarketing;
  });

  document.querySelectorAll("[data-team-manager-only]").forEach(node => {
    if (isTelemarketing || !canManageTeam) {
      node.hidden = true;
      return;
    }

    if (node.dataset.coachWorkspaceSection) {
      node.hidden = true;
      return;
    }

    node.hidden = false;
  });

  document.querySelectorAll("[data-team-viewer-only]").forEach(node => {
    node.hidden = isTelemarketing || !canViewTeam || Boolean(node.dataset.coachWorkspaceSection);
  });

  document.querySelectorAll("[data-territory-access-only]").forEach(node => {
    if (isTelemarketing || !canUseTerritory) {
      node.hidden = true;
      return;
    }

    if (node.dataset.coachWorkspaceSection) {
      node.hidden = true;
      return;
    }

    node.hidden = false;
  });

  document.querySelectorAll("[data-control-tower-link]").forEach(node => {
    node.hidden = isTelemarketing || !canViewControlTower;
  });

  document.querySelectorAll("[data-tec-chef-admin-link]").forEach(node => { node.hidden = false; });
  document.querySelectorAll("[data-open-chef-share], [data-chef-self-open-link]").forEach(node => { node.hidden = true; });

  // Equipo y territorio pueden habilitarse segun el rol. Reafirmamos el modo
  // enfocado despues de esas reglas para que no reaparezcan como pestañas.
  if (!isTelemarketing) {
    document.querySelectorAll("[data-coach-workspace-tab]").forEach(node => {
      const tabId = String(node.dataset.coachWorkspaceTab || "").trim();
      const focusedTabs = canViewTeam
        ? [COACH_FOCUSED_WORKSPACE_TAB, "actividad", "mapa", "audiolibros", "equipo"]
        : [COACH_FOCUSED_WORKSPACE_TAB, "actividad", "mapa", "audiolibros"];
      node.hidden = !focusedTabs.includes(tabId);
    });
  }
  const leadFolder = document.querySelector("[data-personal-lead-folder]");
  const prospectingTab = document.querySelector('[data-coach-workspace-tab="prospeccion"]');
  const activityTab = document.querySelector('[data-coach-workspace-tab="actividad"]');
  if (leadFolder && !isTelemarketing && activityTab && !activityTab.hidden) {
    leadFolder.dataset.coachWorkspaceSection = prospectingTab && !prospectingTab.hidden ? "prospeccion" : "actividad";
  }
}

function formatDateTime(dateString) {
  if (!dateString) {
    return "Sin fecha";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "Sin fecha";
  }

  return new Intl.DateTimeFormat("es-US", {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
    hour12: true
  }).format(date);
}

function formatMoney(value) {
  return `$${(Number(value) || 0).toFixed(2)}`;
}

function autoResizeTextarea(textarea) {
  if (!textarea) {
    return;
  }

  textarea.style.height = "auto";
  textarea.style.height = `${Math.min(textarea.scrollHeight, 180)}px`;
}

async function copyTextToClipboard(text) {
  if (navigator.clipboard?.writeText) {
    await navigator.clipboard.writeText(text);
    return true;
  }

  const tempInput = document.createElement("textarea");
  tempInput.value = text;
  tempInput.setAttribute("readonly", "readonly");
  tempInput.style.position = "absolute";
  tempInput.style.left = "-9999px";
  document.body.appendChild(tempInput);
  tempInput.select();
  const copied = document.execCommand("copy");
  document.body.removeChild(tempInput);
  return copied;
}

function buildCoachAbsoluteUrl(path = "") {
  const safePath = String(path || "").trim();

  if (!safePath) {
    return "";
  }

  if (/^https?:\/\//i.test(safePath)) {
    return safePath;
  }

  return `${window.location.origin}${safePath.startsWith("/") ? safePath : `/${safePath}`}`;
}

function sanitizePin4(value = "") {
  return String(value || "")
    .replace(/\D/g, "")
    .slice(0, 4);
}

function readFileAsDataUrl(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result || ""));
    reader.onerror = () => reject(new Error("No pude leer ese archivo."));
    reader.readAsDataURL(file);
  });
}

function sanitizeZipCode(value = "") {
  return String(value || "").replace(/\D/g, "").slice(0, 5);
}

function getCoachDemoStageMeta(stageId = "") {
  return (
    COACH_DEMO_STAGE_CONFIG.find(item => item.id === String(stageId || "").trim()) ||
    COACH_DEMO_STAGE_CONFIG[0]
  );
}

function getCoachDemoStageId() {
  try {
    return getCoachDemoStageMeta(window.sessionStorage.getItem(COACH_DEMO_STAGE_KEY) || "").id;
  } catch (error) {
    return COACH_DEMO_STAGE_CONFIG[0].id;
  }
}

function sanitizeCoachDemoEvent(event = null) {
  if (!event || typeof event !== "object") {
    return null;
  }

  const id = String(event.id || "").trim().slice(0, 80);
  const label = String(event.label || "").trim().slice(0, 120);
  const detail = String(event.detail || "").trim().slice(0, 220);
  const occurredAt = String(event.occurredAt || new Date().toISOString()).trim();

  if (!label) {
    return null;
  }

  return {
    id,
    label,
    detail,
    occurredAt
  };
}

function getCoachDemoEvents() {
  try {
    const raw = window.sessionStorage.getItem(COACH_DEMO_EVENTS_KEY);
    const parsed = raw ? JSON.parse(raw) : [];
    return Array.isArray(parsed) ? parsed.map(sanitizeCoachDemoEvent).filter(Boolean).slice(0, 8) : [];
  } catch (error) {
    return [];
  }
}

function syncCoachDemoContextBroadcast() {
  window.dispatchEvent(
    new CustomEvent("coach:demo-sync", {
      detail: {
        stageId: getCoachDemoStageId(),
        events: getCoachDemoEvents()
      }
    })
  );
}

function setCoachDemoStageId(stageId = "") {
  const safeStage = getCoachDemoStageMeta(stageId).id;
  window.sessionStorage.setItem(COACH_DEMO_STAGE_KEY, safeStage);
  syncCoachDemoContextBroadcast();
}

function registerCoachDemoEvent(event = null) {
  const safeEvent = sanitizeCoachDemoEvent(event);

  if (!safeEvent) {
    return;
  }

  const current = getCoachDemoEvents();
  const [latest] = current;
  const isRepeat =
    latest &&
    latest.id === safeEvent.id &&
    latest.label === safeEvent.label &&
    latest.detail === safeEvent.detail;

  const nextEvents = isRepeat ? current : [safeEvent, ...current].slice(0, 8);
  window.sessionStorage.setItem(COACH_DEMO_EVENTS_KEY, JSON.stringify(nextEvents));
  syncCoachDemoContextBroadcast();
}

function isCoachWorkspaceAvailable(button) {
  if (!button) return false;
  if (!button.hidden) return true;
  // The compact header replaces the Messages tab in the normal Coach portal.
  return button.dataset.coachWorkspaceTab === "mensajes" &&
    document.documentElement.dataset.coachPortalMode !== "telemarketing" &&
    Boolean(document.querySelector("[data-coach-open-messages]:not([hidden])"));
}

function initCoachWorkspaceTabs() {
  const tabButtons = Array.from(document.querySelectorAll("[data-coach-workspace-tab]"));
  const workspaceSections = Array.from(document.querySelectorAll("[data-coach-workspace-section]"));

  if (!tabButtons.length || !workspaceSections.length) {
    return;
  }

  const visibleTabButtons = tabButtons.filter(button => !button.hidden);
  const validTabs = new Set(tabButtons.filter(isCoachWorkspaceAvailable).map(button => button.dataset.coachWorkspaceTab).filter(Boolean));
  const defaultTab = visibleTabButtons[0]?.dataset.coachWorkspaceTab || "cierre";
  const savedTab = window.location?.search && new URLSearchParams(window.location.search).get("openTeamChat") === "1" ? "mensajes" : window.sessionStorage.getItem(COACH_WORKSPACE_TAB_KEY);
  let activeTab = window.TecVisitHeader?.initialWorkspace(savedTab, defaultTab) || savedTab || defaultTab;

  if (!validTabs.has(activeTab)) {
    activeTab = defaultTab;
  }

  for (const button of tabButtons) {
    const name = button.dataset.coachWorkspaceTab;
    const sections = workspaceSections.filter(section => section.dataset.coachWorkspaceSection === name);
    button.id ||= 'tec-tab-' + name;
    button.setAttribute('role', 'tab');
    sections.forEach((section, index) => {
      section.id ||= 'tec-panel-' + name + '-' + index;
      section.setAttribute('role', 'tabpanel');
      section.setAttribute('aria-labelledby', button.id);
    });
    button.setAttribute('aria-controls', sections.map(section => section.id).join(' '));
    button.addEventListener('keydown', event => {
      const visible = tabButtons.filter(item => !item.hidden);
      const i = visible.indexOf(button);
      const destinations = {ArrowRight:(i+1)%visible.length, ArrowLeft:(i+visible.length-1)%visible.length, Home:0, End:visible.length-1};
      if (!Object.hasOwn(destinations, event.key)) return;
      event.preventDefault();
      const next = visible[destinations[event.key]];
      next.click();
      next.focus({preventScroll:true});
    });
  }
  const syncWorkspace = nextTab => {
    const safeTab = validTabs.has(nextTab) ? nextTab : defaultTab;

    tabButtons.forEach(button => {
      const isActive = button.dataset.coachWorkspaceTab === safeTab;
      button.classList.toggle("is-active", isActive);
      button.tabIndex = isActive || (safeTab === 'mensajes' && button === visibleTabButtons[0]) ? 0 : -1;
      button.setAttribute("aria-selected", isActive ? "true" : "false");
    });

    workspaceSections.forEach(section => {
      const managerOnly = section.hasAttribute("data-team-manager-only") && document.documentElement.dataset.coachTeamManager !== "true";
      const viewerOnly = section.hasAttribute("data-team-viewer-only") && document.documentElement.dataset.coachTeamViewer !== "true";
      const creatorOnly = section.hasAttribute("data-team-seat-creator-only") && document.documentElement.dataset.coachTeamSeatCreator !== "true";
      section.hidden = section.dataset.coachWorkspaceSection !== safeTab || managerOnly || viewerOnly || creatorOnly;
    });

    window.sessionStorage.setItem(COACH_WORKSPACE_TAB_KEY, safeTab);
    if (safeTab === "audiolibros" || window.location.hash === "#audiolibros") {
      const url = new URL(window.location.href);
      url.hash = safeTab === "audiolibros" ? "audiolibros" : "";
      window.history.replaceState(null, "", url);
    }
    const workspaceTitle = document.querySelector("[data-coach-workspace-title]");
    if (workspaceTitle) workspaceTitle.textContent = tabButtons.find(button => button.dataset.coachWorkspaceTab === safeTab)?.textContent.trim() || "Cierre";
    document.querySelectorAll("[data-coach-open-messages]").forEach(button => {
      button.setAttribute("aria-pressed", safeTab === "mensajes" ? "true" : "false");
    });
    const journey = document.querySelector(".coach-journey");
    if (journey) journey.hidden = safeTab !== "cierre";
    window.dispatchEvent(new CustomEvent("coach:workspace-change", { detail: { workspace: safeTab } }));
  };

  tabButtons.forEach(button => {
    button.addEventListener("click", () => {
      const nextTab = button.dataset.coachWorkspaceTab || defaultTab;
      syncWorkspace(nextTab);
      document.querySelector("[data-coach-workspace-title]")?.focus?.({preventScroll:true});
      window.scrollTo?.({top:0, left:0, behavior:'instant'});
      const labelMeta =
        {
          crm: {
            label: "Cambio a modo CRM",
            detail: "Entraste a la vista operativa para telemarketing, seguimiento y embudo."
          },
          program414: {
            label: "Cambio a modo 4 en 14",
            detail: "Entraste al tablero agrupado de anfitriones y referencias del programa."
          },
          prospeccion: {
            label: "Cambio a modo prospeccion",
            detail: "Entraste al lado de captar leads y trabajar calle."
          },
          marketing: {
            label: "Cambio a modo marketing",
            detail: "Entraste al centro para preparar integraciones, campanas, publicaciones y leads futuros."
          },
          agenda: {
            label: "Cambio a modo agenda",
            detail: "Entraste a la vista rapida de citas y resultados del representante."
          },
          equipo: {
            label: "Cambio a modo equipo",
            detail: "Entraste al panel para mover subcuentas y revisar produccion del equipo."
          },
          actividad: {
            label: "Cambio a Mi actividad",
            detail: "Entraste a tus encuestas guardadas, análisis y resultados."
          },
          mapa: {
            label: "Cambio a mapa de propiedades",
            detail: "Entraste al mapa para preparar un recorrido desde tu cita."
          },
          territorio: {
            label: "Cambio a modo territorio",
            detail: "Entraste al panel territorial para invitar cuentas y revisar actividad compartida."
          },
          cierre: {
            label: "Cambio a modo cierre",
            detail: "Entraste al lado de demo, objeciones y cierre."
          }
        }[nextTab] || {
          label: "Cambio de area",
          detail: "Entraste a otra area del Coach."
        };

      registerCoachDemoEvent({
        id: `workspace_${nextTab}`,
        label: labelMeta.label,
        detail: labelMeta.detail
      });
    });
  });

  syncWorkspace(activeTab);
}

function setCoachWorkspaceTab(nextTab = "cierre") {
  const button = document.querySelector(`[data-coach-workspace-tab="${String(nextTab || "").trim()}"]`);

  if (!isCoachWorkspaceAvailable(button)) {
    return false;
  }

  button.click();
  return true;
}

function buildCoachActiveCrmContext(record = null) {
  if (!record?.id) {
    return null;
  }

  return {
    id: String(record.id || "").trim(),
    crmRecordId: String(record.crmRecordId || "").trim(),
    ownerUserId: String(record.ownerUserId || "").trim(),
    leadName: String(record.leadName || "").trim(),
    phone: String(record.phone || "").trim(),
    email: String(record.email || "").trim(),
    address: String(record.address || "").trim(),
    city: String(record.city || "").trim(),
    zipCode: String(record.zipCode || "").trim(),
    sourceType: String(record.sourceType || "").trim(),
    linkedHealthSurveyId: String(record.linkedHealthSurveyId || "").trim(),
    latestProgramSheetId: String(record.latestProgramSheetId || "").trim(),
    latestDemoOutcomeId: String(record.latestDemoOutcomeId || "").trim()
  };
}

function getActiveCoachCrmContext() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_CRM_RECORD_KEY);
    return raw ? buildCoachActiveCrmContext(JSON.parse(raw)) : null;
  } catch (error) {
    return null;
  }
}

function renderActiveCoachCrmContext(context = null) {
  const safeContext = context?.id ? context : null;
  const defaultCopy = "Si entras desde CRM o Agenda, esta herramienta queda conectada a la casa activa.";
  const nameCopy = safeContext?.leadName
    ? `${safeContext.leadName}${safeContext.phone ? ` · ${formatLeadPhone(safeContext.phone)}` : ""}`
    : "";
  const nextCopy = nameCopy
    ? `Casa activa del CRM: ${nameCopy}. Todo lo que guardes aqui regresara a ese mismo registro.`
    : defaultCopy;

  document.querySelectorAll("[data-coach-crm-context-note]").forEach(node => {
    node.textContent = nextCopy;
  });
}

function setActiveCoachCrmContext(context = null) {
  const next = context?.id ? context : null;

  if (next) {
    window.sessionStorage.setItem(COACH_ACTIVE_CRM_RECORD_KEY, JSON.stringify(next));
  } else {
    window.sessionStorage.removeItem(COACH_ACTIVE_CRM_RECORD_KEY);
  }

  renderActiveCoachCrmContext(next);
  window.dispatchEvent(new CustomEvent("coach:visit-change"));
}

function prefillCoachHealthSurveyFromCrm(record = null) {
  const form = document.querySelector("[data-health-survey-form]");

  if (!form || !record?.id) {
    return;
  }

  const surveyId = String(form.elements.namedItem("surveyId")?.value || "").trim();

  if (!surveyId) {
    setNamedFieldValue(form, "fullName", record.leadName || "");
    setNamedFieldValue(form, "phone", normalizeLeadPhone(record.phone || ""));
  }
}

function prefillCoachProgram414FromCrm(record = null) {
  const form = document.querySelector("[data-fourteen-sheet-form]");

  if (!form || !record?.id) {
    return;
  }

  const hostNameValue = String(form.elements.namedItem("hostName")?.value || "").trim();
  const hostPhoneValue = String(form.elements.namedItem("hostPhone")?.value || "").trim();

  if (!hostNameValue) {
    setNamedFieldValue(form, "hostName", record.leadName || "");
  }

  if (!hostPhoneValue) {
    setNamedFieldValue(form, "hostPhone", normalizeLeadPhone(record.phone || ""));
  }
}

function syncCoachLinkedContextsForCrmRecord(record = null) {
  if (!record?.id) {
    return;
  }

  const recordPhone = normalizeLeadPhone(record.phone || "");
  const surveyContext = getActiveCoachHealthSurveyContext();
  const programContext = getActiveCoachProgram414Context();

  if (
    surveyContext?.id &&
    surveyContext.id !== record.linkedHealthSurveyId &&
    recordPhone &&
    normalizeLeadPhone(surveyContext.phone || "") !== recordPhone
  ) {
    setActiveCoachHealthSurveyContext(null);
  }

  if (
    programContext?.sheetId &&
    programContext.sheetId !== record.latestProgramSheetId &&
    recordPhone &&
    normalizeLeadPhone(programContext.hostPhone || "") !== recordPhone
  ) {
    setActiveCoachProgram414Context(null);
  }
}

function openCoachCrmLinkedTool(tool = "", record = null) {
  const safeTool = String(tool || "").trim().toLowerCase();
  const safeRecord = buildCoachActiveCrmContext(record);

  if (!safeTool || !safeRecord?.id) {
    return;
  }

  setActiveCoachCrmContext(safeRecord);
  syncCoachLinkedContextsForCrmRecord(safeRecord);
  setCoachWorkspaceTab("cierre");

  if (safeTool === "survey") {
    setCoachDemoStageId("encuesta_salud");
    const toggle = document.querySelector("[data-health-survey-toggle]");
    const wrap = document.querySelector("[data-health-survey-wrap]");

    if (wrap?.hidden) {
      toggle?.click();
    }

    prefillCoachHealthSurveyFromCrm(safeRecord);
    wrap?.scrollIntoView({ behavior: "smooth", block: "start" });
    return;
  }

  if (safeTool === "program414") {
    setCoachDemoStageId("programa_4_14");
    const toggle = document.querySelector("[data-fourteen-sheet-toggle]");
    const wrap = document.querySelector("[data-fourteen-sheet-wrap]");

    if (wrap?.hidden) {
      toggle?.click();
    }

    prefillCoachProgram414FromCrm(safeRecord);
    wrap?.scrollIntoView({ behavior: "smooth", block: "start" });
    return;
  }

  if (safeTool === "close") {
    setCoachDemoStageId("cierre_final");
    document.querySelector("[data-demo-outcome-form]")?.scrollIntoView({ behavior: "smooth", block: "start" });
  }
}

function normalizeLeadPhone(value = "") {
  const digits = String(value || "").replace(/\D/g, "");

  if (!digits) {
    return "";
  }

  if (digits.length === 11 && digits.startsWith("1")) {
    return digits.slice(1);
  }

  return digits;
}

function leadDialPhone(value = "") {
  const raw = String(value).trim();
  if (raw.startsWith("+")) return "+" + raw.replace(/\D/g, "");
  const digits = normalizeLeadPhone(raw);
  return digits ? "+1" + digits : "";
}

function formatLeadNextActionLabel(value = "") {
  const found = COACH_LEAD_NEXT_ACTION_OPTIONS.find(option => option.value === value);
  return found?.label || "Sin proxima accion";
}

function formatLeadDestinationLabel(type = "") {
  return COACH_LEAD_DESTINATION_LABELS[type] || COACH_LEAD_DESTINATION_LABELS.carpeta_privada;
}

function formatDateInputValue(dateString) {
  if (!dateString) {
    return "";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "";
  }

  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function formatDateOnlyInputValue(value = "") {
  const safeValue = String(value || "").trim();

  if (!safeValue) {
    return "";
  }

  if (/^\d{4}-\d{2}-\d{2}$/.test(safeValue)) {
    return safeValue;
  }

  return formatDateInputValue(safeValue);
}

function formatCoachBirthdayLabel(value = "") {
  const safeValue = formatDateOnlyInputValue(value);

  if (!safeValue) {
    return "";
  }

  const [year, month, day] = safeValue.split("-");
  return [month, day, year].filter(Boolean).join("/");
}

function formatTimeInputValue(dateString) {
  if (!dateString) {
    return "";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "";
  }

  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");
  return `${hours}:${minutes}`;
}

function buildLeadDateTimeValue(dateValue = "", timeValue = "") {
  if (!dateValue) {
    return "";
  }

  const safeTime = timeValue || "09:00";
  const parsed = new Date(`${dateValue}T${safeTime}`);
  return Number.isNaN(parsed.getTime()) ? "" : parsed.toISOString();
}

function addDaysToDateInputValue(dateValue = "", days = 0) {
  if (!dateValue) {
    return "";
  }

  const parsed = new Date(`${dateValue}T12:00:00`);

  if (Number.isNaN(parsed.getTime())) {
    return "";
  }

  parsed.setDate(parsed.getDate() + Number(days || 0));
  return formatDateInputValue(parsed.toISOString());
}

function formatDateOnlyLabel(dateValue = "") {
  if (!dateValue) {
    return "";
  }

  const parsed = new Date(`${dateValue}T12:00:00`);

  if (Number.isNaN(parsed.getTime())) {
    return dateValue;
  }

  return new Intl.DateTimeFormat("en-US", {
    month: "2-digit",
    day: "2-digit",
    year: "numeric"
  }).format(parsed);
}

function formatLeadPhone(value = "") {
  if (String(value).trim().startsWith("+") && !leadDialPhone(value).startsWith("+1")) return value;
  const digits = normalizeLeadPhone(value);

  if (digits.length === 10) {
    return `(${digits.slice(0, 3)}) ${digits.slice(3, 6)}-${digits.slice(6)}`;
  }

  return value || "Sin telefono";
}

function formatLeadStatusLabel(status = "") {
  const found = COACH_LEAD_STATUS_OPTIONS.find(option => option.value === status);
  return found?.label || "Nuevo";
}

function formatLeadSourceLabel(source = "") {
  return COACH_LEAD_SOURCE_LABELS[source] || "Captura manual";
}

function formatCoachCrmSourceLabel(sourceType = "") {
  return COACH_CRM_SOURCE_LABELS[sourceType] || "Lead";
}

function formatCoachCrmStatusLabel(status = "") {
  return COACH_CRM_STATUS_LABELS[status] || "Nuevo";
}

function formatDateTimeLocalValue(dateString) {
  if (!dateString) {
    return "";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "";
  }

  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");
  return `${year}-${month}-${day}T${hours}:${minutes}`;
}

function formatDateTimeEditable12(dateString) {
  if (!dateString) {
    return "";
  }

  const date = new Date(dateString);

  if (Number.isNaN(date.getTime())) {
    return "";
  }

  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  const year = date.getFullYear();
  const hours24 = date.getHours();
  const hours12 = hours24 % 12 || 12;
  const minutes = String(date.getMinutes()).padStart(2, "0");
  const meridiem = hours24 >= 12 ? "PM" : "AM";
  return `${month}/${day}/${year} ${hours12}:${minutes} ${meridiem}`;
}

function parseCoachFlexibleDateTimeValue(rawValue = "") {
  const safeValue = String(rawValue || "").trim();

  if (!safeValue) {
    return { iso: "", valid: true };
  }

  let parsed = new Date(safeValue);

  if (Number.isNaN(parsed.getTime()) && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(safeValue)) {
    parsed = new Date(safeValue);
  }

  if (Number.isNaN(parsed.getTime())) {
    const match = safeValue.match(
      /^(\d{1,2})[\/\-](\d{1,2})[\/\-](\d{2,4})(?:\s+|\s*T\s*)(\d{1,2}):(\d{2})(?:\s*([AaPp][Mm]))?$/
    );

    if (match) {
      const [, monthRaw, dayRaw, yearRaw, hourRaw, minuteRaw, meridiemRaw] = match;
      let year = Number(yearRaw);
      if (year < 100) {
        year += 2000;
      }
      let hours = Number(hourRaw);
      const minutes = Number(minuteRaw);
      const meridiem = String(meridiemRaw || "").toUpperCase();

      if (meridiem === "PM" && hours < 12) {
        hours += 12;
      }

      if (meridiem === "AM" && hours === 12) {
        hours = 0;
      }

      parsed = new Date(year, Number(monthRaw) - 1, Number(dayRaw), hours, minutes);
    }
  }

  if (Number.isNaN(parsed.getTime())) {
    return { iso: "", valid: false };
  }

  return { iso: parsed.toISOString(), valid: true };
}

function buildAbsoluteAppUrl(pathOrUrl = "") {
  const safeValue = String(pathOrUrl || "").trim();

  if (!safeValue) {
    return "";
  }

  if (/^https?:\/\//i.test(safeValue)) {
    return safeValue;
  }

  const normalizedPath = safeValue.startsWith("/") ? safeValue : `/${safeValue}`;
  return `${window.location.origin}${normalizedPath}`;
}

function buildShareQrImageUrl(pathOrUrl = "") {
  const absoluteUrl = buildAbsoluteAppUrl(pathOrUrl);

  if (!absoluteUrl) {
    return "/chef/share-qr.svg";
  }

  return `https://api.qrserver.com/v1/create-qr-code/?size=280x280&data=${encodeURIComponent(absoluteUrl)}`;
}

function buildChefQrImageUrl(pathOrUrl = "") {
  return buildShareQrImageUrl(pathOrUrl);
}

function escapeHtml(value = "") {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function getCheckedValues(root, fieldName) {
  return Array.from(root.querySelectorAll(`input[name="${fieldName}"]:checked`))
    .map(input => String(input.value || "").trim())
    .filter(Boolean);
}

function setCheckedValues(root, fieldName, values = []) {
  const selected = new Set((Array.isArray(values) ? values : []).map(item => String(item || "").trim()));
  root.querySelectorAll(`input[name="${fieldName}"]`).forEach(input => {
    input.checked = selected.has(String(input.value || "").trim());
  });
}

function setNamedFieldValue(form, fieldName, value) {
  const field = form.elements.namedItem(fieldName);

  if (!field) {
    return;
  }

  if (typeof field.value !== "undefined") {
    field.value = value ?? "";
  }
}

function createOrderCalcProductCard(index) {
  return `
    <section class="order-calc-product" data-order-calc-product>
      <div class="order-calc-product-head">
        <div>
          <strong>Producto ${index}</strong>
          <span>Calcula total, descuento y balance estimado.</span>
        </div>
        <div class="order-calc-product-total" data-order-calc-gross>$0.00</div>
      </div>

      <figure class="order-calc-product-visual" data-order-calc-visual hidden>
        <button type="button" class="order-calc-image-open" data-order-calc-image-open aria-label="Ampliar imagen del producto" aria-haspopup="dialog">
          <img data-order-calc-visual-image src="" alt="" loading="lazy" />
          <span class="order-calc-image-hint" aria-hidden="true">⤢ Ampliar</span>
        </button>
        <figcaption>
          <strong data-order-calc-visual-title>Producto Royal Prestige</strong>
          <span data-order-calc-visual-meta>Imagen del catalogo INNOVE</span>
        </figcaption>
      </figure>

      <div class="order-calc-media-actions">
        <div data-order-calc-videos hidden></div>
        <div data-order-calc-model hidden></div>
      </div>
      <div class="order-calc-grid">
        <label class="order-calc-field order-calc-field-name">
          <span>Nombre del producto</span>
          <input type="text" data-order-calc-name placeholder="Ej. Olla de presion" autocomplete="off" />
          <div class="order-calc-match" data-order-calc-match>Escribe nombre o codigo para sugerir precio base.</div>
          <div class="order-calc-suggestions" data-order-calc-suggestions hidden></div>
        </label>
        <label class="order-calc-field">
          <span>Precio</span>
          <input type="number" min="0" step="0.01" data-order-calc-price placeholder="0.00" />
        </label>
        <label class="order-calc-field">
          <span>Anticipo</span>
          <input type="number" min="0" step="0.01" data-order-calc-down placeholder="0.00" />
        </label>
        <label class="order-calc-field">
          <span>Descuento fijo</span>
          <input type="number" min="0" step="0.01" data-order-calc-desc-fixed placeholder="0.00" />
        </label>
        <label class="order-calc-field">
          <span>Descuento %</span>
          <input type="number" min="0" max="100" step="0.01" data-order-calc-desc-percent placeholder="0" />
        </label>
      </div>

      <p class="order-calc-validation" id="order-calc-product-validation-${index}" data-order-calc-product-validation hidden></p>
      <div class="order-calc-metrics">
        <div class="order-calc-metric">
          <span>Total bruto</span>
          <strong data-order-calc-total>$0.00</strong>
        </div>
        <div class="order-calc-metric">
          <span>Descuento aplicado</span>
          <strong data-order-calc-savings>$0.00</strong>
        </div>
        <div class="order-calc-metric is-balance">
          <span>Balance individual</span>
          <strong data-order-calc-balance>$0.00</strong>
        </div>
        <div class="order-calc-metric">
          <span>Mensual estimado</span>
          <strong data-order-calc-monthly>$0.00</strong>
        </div>
        <div class="order-calc-metric">
          <span>Semanal estimado</span>
          <strong data-order-calc-weekly>$0.00</strong>
        </div>
        <div class="order-calc-metric">
          <span>Diario estimado</span>
          <strong data-order-calc-daily>$0.00</strong>
        </div>
      </div>
      <p class="order-calc-summary-note" data-order-calc-breakdown></p>
    </section>
  `;
}

async function searchTecProductCatalog(query) {
  if (String(query || "").trim().length < 3) return [];
  if (navigator.onLine) {
    try { const data = await apiRequest(`/api/coach/catalog-prices?query=${encodeURIComponent(query)}`); return Array.isArray(data.matches) ? data.matches : []; }
    catch { /* Cached catalog works offline as well. */ }
  }
  return searchCoachOfflineCatalog(query);
}

function initSurveyProductPicker() {
  const form = document.querySelector("[data-health-survey-form]");
  if (!form || form.getSelectedCatalogProducts) return;
  const calc = document.querySelector("[data-order-calc]");
  const inputs = [1, 2, 3].map(index => form.elements.namedItem(`topProduct${index}`));
  const selected = [null, null, null];
  form.getSelectedCatalogProducts = () => selected.map((match, index) => match?.nombre_producto === inputs[index]?.value ? match : null);
  const refreshers = [];
  inputs.forEach((input, index) => {
    if (!input) return;
    // Also support an older cached HTML shell while the new script is installed.
    input.parentElement.classList.add("tec-survey-product");
    calc?.clearSurveyProduct?.(index);
    const code = document.createElement("input"); code.type = "hidden"; code.name = `topProductCode${index + 1}`;
    const search = document.createElement("button"); search.type = "button"; search.className = "secondary-button tec-survey-product-search";
    search.textContent = "Buscar productos"; search.setAttribute("aria-label", `Buscar productos para producto ${index + 1}`);
    const results = document.createElement("div"); results.className = "order-calc-suggestions"; results.hidden = true;
    results.id = `survey-product-options-${index + 1}`;
    results.setAttribute("aria-label", `Opciones para producto ${index + 1}`);
    search.setAttribute("aria-controls", results.id); search.setAttribute("aria-expanded", "false");
    input.setAttribute("aria-controls", results.id); input.setAttribute("aria-expanded", "false");
    input.setAttribute("autocomplete", "off");
    const visual = document.createElement("div"); visual.className = "tec-survey-product-visual"; visual.hidden = true;
    visual.setAttribute("data-survey-product-visual", "");
    const note = document.createElement("span"); note.className = "mini-note"; note.setAttribute("role", "status");
    note.textContent = "Escribe 3 letras y elige una tarjeta con foto. Sin precios.";
    input.parentElement.append(code, search, results, visual, note);
    let revision = 0, timer, observedValue = input.value;
    const showResults = open => { results.hidden = !open; input.setAttribute("aria-expanded", String(open)); search.setAttribute("aria-expanded", String(open)); };
    const invalidateSelection = () => {
      selected[index] = null; code.value = ""; visual.hidden = true;
      calc?.clearSurveyProduct?.(index);
    };
    const select = match => {
      revision++; clearTimeout(timer);
      input.value = match.nombre_producto || "";
      observedValue = input.value;
      code.value = match.codigo_producto || ""; selected[index] = match;
      visual.replaceChildren(); visual.hidden = false;
      if (match.imagen_producto) {
        const zoom = document.createElement("button"); zoom.type = "button"; zoom.className = "tec-survey-image-open";
        zoom.setAttribute("data-survey-image-open", ""); zoom.setAttribute("aria-haspopup", "dialog");
        zoom.setAttribute("aria-label", `Ampliar imagen de ${match.nombre_producto || "producto seleccionado"}`);
        zoom.setAttribute("data-image-title", match.nombre_producto || "Producto Royal Prestige");
        zoom.setAttribute("data-image-detail", match.codigo_producto || "");
        const image = document.createElement("img"); image.src = match.imagen_producto; image.alt = match.nombre_producto || "Producto"; image.loading = "lazy";
        const hint = document.createElement("span"); hint.className = "tec-survey-image-hint"; hint.textContent = "⤢ Ampliar"; hint.setAttribute("aria-hidden", "true");
        zoom.append(image, hint); visual.append(zoom);
      }
      const label = document.createElement("span"); label.textContent = `${match.nombre_producto || ""} · ${match.codigo_producto || ""}`; visual.append(label);
      const videos = document.createElement("div"); videos.setAttribute("data-survey-product-videos", "");
      visual.append(videos);
      globalThis.TecProductVideos?.mount(videos, match, { origin: "la encuesta" });
      showResults(false); results.replaceChildren();
      calc?.applySurveyProduct?.(index, match);
      note.textContent = "Producto seleccionado y enviado a la calculadora. Para cambiarlo, busca y elige otra tarjeta.";
      input.dispatchEvent(new Event("change", { bubbles: true }));
    };
    const lookup = async (restore = false) => {
      clearTimeout(timer);
      const id = ++revision, query = input.value.trim();
      if (query.length < 3) { showResults(false); note.textContent = "Escribe al menos 3 letras del nombre o código y toca Buscar productos."; return; }
      showResults(true); results.textContent = "Buscando productos…";
      try {
        const matches = await searchTecProductCatalog(query);
        if (id !== revision || input.value.trim() !== query) return;
        if (restore) {
          const exact = matches.filter(item => String(item.nombre_producto).toLowerCase() === query.toLowerCase());
          const match = exact.find(item => code.value && item.codigo_producto === code.value) || (exact.length === 1 ? exact[0] : null);
          if (match) { select(match); return; }
        }
        results.replaceChildren(); showResults(true);
        note.textContent = matches.length ? "Toca la tarjeta del producto exacto para enviarlo a la calculadora." : "No hay coincidencias. Prueba otro nombre o código.";
        for (const match of matches) {
          const button = document.createElement("button"); button.type = "button"; button.className = "order-calc-suggestion";
          const media = document.createElement("span"); media.className = "order-calc-suggestion-media";
          if (match.imagen_producto) { const image = document.createElement("img"); image.src = match.imagen_producto; image.alt = ""; image.loading = "lazy"; media.append(image); }
          else media.textContent = "Sin foto";
          const label = document.createElement("span"); label.className = "order-calc-suggestion-copy";
          const name = document.createElement("strong"); name.textContent = match.nombre_producto || "Producto";
          const detail = document.createElement("span"); detail.textContent = `${match.codigo_producto || "Sin código"} · Elegir producto`;
          label.append(name, detail); button.append(media, label);
          button.addEventListener("click", () => select(match)); results.append(button);
        }
        if (!matches.length) results.textContent = "No hay coincidencias. Prueba otro nombre o código.";
      } catch { if (id === revision) { showResults(false); note.textContent = "No pude consultar el catálogo. Toca Buscar productos para reintentar; no se seleccionó ningún producto."; } }
    };
    input.addEventListener("input", () => { observedValue = input.value; revision++; clearTimeout(timer); invalidateSelection(); showResults(false); note.textContent = "Elige un producto de la lista para copiarlo a la calculadora."; timer = setTimeout(() => lookup(), 260); });
    input.addEventListener("focus", () => { if (input.value.trim().length >= 3) lookup(); });
    // Blur fires change before a suggestion's click. Do not replace the tapped card.
    input.addEventListener("change", () => { if (observedValue !== input.value) { observedValue = input.value; invalidateSelection(); lookup(); } });
    input.addEventListener("keydown", event => { if (event.key === "Escape") { revision++; showResults(false); } if (event.key === "Enter") { event.preventDefault(); lookup(); } });
    search.addEventListener("click", () => lookup());
    refreshers.push(() => { revision++; clearTimeout(timer); selected[index] = null; calc?.clearSurveyProduct?.(index); visual.hidden = true; showResults(false); if (input.value) lookup(true); });
  });
  form.refreshProductPicker = () => refreshers.forEach(refresh => refresh());
  form.addEventListener("reset", () => { setTimeout(() => form.refreshProductPicker(), 0); });
  form.refreshProductPicker();
}

function initOrderCalculator() {
  const root = document.querySelector("[data-order-calc]");

  if (!root) {
    return;
  }

  const productsContainer = root.querySelector("[data-order-calc-products]");
  if (productsContainer && !productsContainer.children.length) {
    productsContainer.innerHTML = Array.from({ length: ORDER_CALC_PRODUCT_COUNT }, (_, index) =>
      createOrderCalcProductCard(index + 1)
    ).join("");
  }

  const productCards = Array.from(root.querySelectorAll("[data-order-calc-product]"));
  const summaryDown = root.querySelector("[data-order-calc-down-total]");
  const summaryDescFixed = root.querySelector("[data-order-calc-desc-fixed-total]");
  const summaryDescPercent = root.querySelector("[data-order-calc-desc-percent-total]");
  const paymentCountInput = root.querySelector("[data-order-calc-payment-count]");
  const totalNode = root.querySelector("[data-order-calc-summary-total]");
  const downNode = root.querySelector("[data-order-calc-summary-down]");
  const discountNode = root.querySelector("[data-order-calc-summary-discount]");
  const balanceNode = root.querySelector("[data-order-calc-summary-balance]");
  const monthlyNode = root.querySelector("[data-order-calc-summary-monthly]");
  const weeklyNode = root.querySelector("[data-order-calc-summary-weekly]");
  const dailyNode = root.querySelector("[data-order-calc-summary-daily]");
  const submitContextButton = root.querySelector("[data-order-calc-submit-context]");
  const validationNode = root.querySelector("[data-order-calc-validation]");
  if (!window.TecOrderCalculator?.calculateOrder) {
    if (validationNode) {
      validationNode.hidden = false;
      validationNode.textContent = "No se pudo cargar la calculadora. Vuelve a abrir el Coach con conexión para actualizarla.";
    }
    if (submitContextButton) submitContextButton.disabled = true;
    return;
  }
  const { calculateOrder, defaultPaymentCount, installmentRates } = window.TecOrderCalculator;
  if (paymentCountInput) {
    paymentCountInput.innerHTML = Object.entries(installmentRates).map(([count, rate]) =>
      `<option value="${count}">${count} pagos mensuales · ${(rate / 100).toFixed(2)}%</option>`).join("");
    paymentCountInput.value = String(defaultPaymentCount);
  }
  const numericFields = {
    basePrice: "[data-order-calc-price]", down: "[data-order-calc-down]",
    descFixed: "[data-order-calc-desc-fixed]", descPercent: "[data-order-calc-desc-percent]",
    extraDown: "[data-order-calc-down-total]", extraDescFixed: "[data-order-calc-desc-fixed-total]",
    extraDescPercent: "[data-order-calc-desc-percent-total]", paymentCount: "[data-order-calc-payment-count]"
  };
  const readValue = input => input?.validity?.badInput ? "NaN" : input?.value || "";
  const getCalculation = () => calculateOrder({
    paymentCount: paymentCountInput?.value,
    products: productCards.map(card => ({
      name: card.querySelector("[data-order-calc-name]")?.value || "",
      code: card.dataset.orderCalcCatalogCode || "",
      ...Object.fromEntries(["basePrice", "down", "descFixed", "descPercent"].map(field =>
        [field, readValue(card.querySelector(numericFields[field]))]))
    })),
    summary: { extraDown: readValue(summaryDown), extraDescFixed: readValue(summaryDescFixed),
      extraDescPercent: readValue(summaryDescPercent) }
  });
  const catalogSearchCache = new Map();

  const normalizeCatalogLookupText = value =>
    String(value || "")
      .toLowerCase()
      .normalize("NFD")
      .replace(/[\u0300-\u036f]/g, "")
      .replace(/[^a-z0-9ñ]+/g, " ")
      .trim();

  const setProgrammaticInputValue = (input, value, source, sourceKey = "orderCalcSource") => {
    if (!input) {
      return;
    }

    input.dataset.skipManualMark = "true";
    input.value = value ?? "";
    input.dataset[sourceKey] = source;
    window.requestAnimationFrame(() => {
      delete input.dataset.skipManualMark;
    });
  };

  const getProductNodes = card => ({
    nameInput: card.querySelector("[data-order-calc-name]"),
    priceInput: card.querySelector("[data-order-calc-price]"),
    matchNode: card.querySelector("[data-order-calc-match]"),
    suggestionsNode: card.querySelector("[data-order-calc-suggestions]"),
    visualNode: card.querySelector("[data-order-calc-visual]"),
    visualImage: card.querySelector("[data-order-calc-visual-image]"),
    visualTitle: card.querySelector("[data-order-calc-visual-title]"),
    visualMeta: card.querySelector("[data-order-calc-visual-meta]")
  });

  const clearCatalogVisual = card => {
    const { visualNode, visualImage } = getProductNodes(card);
    globalThis.TecProductVideos?.mount(card.querySelector("[data-order-calc-videos]"), null);
    globalThis.TecProductModels?.mount(card.querySelector("[data-order-calc-model]"), null);

    if (visualImage) {
      visualImage.removeAttribute("src");
      visualImage.alt = "";
    }

    if (visualNode) {
      visualNode.hidden = true;
    }
  };

  const renderCatalogVisual = (card, match) => {
    const { visualNode, visualImage, visualTitle, visualMeta } = getProductNodes(card);
    const imageUrl = String(match?.imagen_producto || "").trim();

    if (!visualNode || !visualImage || !imageUrl) {
      clearCatalogVisual(card);
      return;
    }

    visualImage.src = imageUrl;
    visualImage.alt = String(match?.imagen_producto_alt || `Imagen de ${match?.nombre_producto || "producto Royal Prestige"}`);
    if (visualTitle) {
      visualTitle.textContent = String(match?.nombre_producto || match?.catalogo_titulo || "Producto Royal Prestige");
    }
    if (visualMeta) {
      const pageCopy = Number(match?.catalogo_pagina) > 0 ? `Pagina ${match.catalogo_pagina}` : "Catalogo INNOVE";
      visualMeta.textContent = `${match?.codigo_producto || "Royal Prestige"} · ${pageCopy}`;
    }
    visualNode.hidden = false;
  };

  const setMatchMessage = (card, message = "", tone = "") => {
    const { matchNode } = getProductNodes(card);

    if (!matchNode) {
      return;
    }

    matchNode.textContent = message || "Escribe nombre o codigo para sugerir precio base.";
    matchNode.dataset.tone = tone || "neutral";
  };

  const hideSuggestions = card => {
    const { suggestionsNode } = getProductNodes(card);

    if (!suggestionsNode) {
      return;
    }

    suggestionsNode.hidden = true;
    suggestionsNode.innerHTML = "";
  };

  const applyCatalogMatch = (card, match, options = {}) => {
    const { nameInput, priceInput } = getProductNodes(card);

    if (!match || !nameInput || !priceInput) {
      return;
    }

    const shouldReplaceName = options.replaceName !== false;
    const shouldReplacePrice =
      options.forcePrice ||
      !String(priceInput.value || "").trim() ||
      priceInput.dataset.orderCalcPriceSource === "catalog";

    if (shouldReplaceName) {
      setProgrammaticInputValue(nameInput, match.nombre_producto || "", options.nameSource || "catalog");
    }

    if (shouldReplacePrice && Number.isFinite(Number(match.precio_base_catalogo))) {
      setProgrammaticInputValue(
        priceInput,
        String(match.precio_base_catalogo),
        options.priceSource || "catalog",
        "orderCalcPriceSource"
      );
    }

    card.dataset.orderCalcCatalogCode = String(match.codigo_producto || "").trim();
    card.dataset.orderCalcCatalogName = String(match.nombre_producto || "").trim();
    renderCatalogVisual(card, match);
    globalThis.TecProductVideos?.mount(card.querySelector("[data-order-calc-videos]"), match, { origin: "la calculadora" });
    globalThis.TecProductModels?.mount(card.querySelector("[data-order-calc-model]"), match);

    setMatchMessage(
      card,
      `${match.codigo_producto || "Sin codigo"} · Base ${formatMoney(Number(match.precio_base_catalogo) || 0)}`,
      "success"
    );
    hideSuggestions(card);
    recalculate();
  };

  const searchCatalog = async rawQuery => {
    const query = String(rawQuery || "").trim();

    if (query.length < 3) {
      return [];
    }

    const cacheKey = normalizeCatalogLookupText(query);
    if (catalogSearchCache.has(cacheKey)) {
      return catalogSearchCache.get(cacheKey);
    }

    const matches = await searchTecProductCatalog(query);
    catalogSearchCache.set(cacheKey, matches);
    return matches;
  };

  const renderSuggestions = (card, matches = []) => {
    const { suggestionsNode } = getProductNodes(card);

    if (!suggestionsNode) {
      return;
    }

    if (!matches.length) {
      hideSuggestions(card);
      return;
    }

    suggestionsNode.innerHTML = matches
      .map((match, index) => {
        const imageUrl = String(match.imagen_producto || "").trim();
        const imageMarkup = imageUrl
          ? `<img src="${escapeHtml(imageUrl)}" alt="" loading="lazy" />`
          : `<span class="order-calc-suggestion-placeholder" aria-hidden="true">RP</span>`;

        return `
          <button
            type="button"
            class="order-calc-suggestion${index === 0 ? " is-top" : ""}"
            data-order-calc-suggestion="${escapeHtml(match.codigo_producto || match.nombre_producto || "")}"
          >
            <span class="order-calc-suggestion-media">${imageMarkup}</span>
            <span class="order-calc-suggestion-copy">
              <strong>${escapeHtml(match.nombre_producto || "Producto sin nombre")}</strong>
              <span>${escapeHtml(match.codigo_producto || "Sin codigo")} · Base ${escapeHtml(
                formatMoney(Number(match.precio_base_catalogo) || 0)
              )}</span>
            </span>
          </button>
        `;
      })
      .join("");
    suggestionsNode.hidden = false;
    suggestionsNode._matches = matches;
  };

  const tryAutofillCatalogFromName = async (card, query, options = {}) => {
    const revision = (card._lookupRevision || 0) + 1; card._lookupRevision = revision;
    const safeQuery = String(query || "").trim();

    if (safeQuery.length < 3) {
      if (options.clearWhenShort) {
        hideSuggestions(card);
        setMatchMessage(card, "Escribe nombre o codigo para sugerir precio base.");
      }
      return;
    }

    try {
      const matches = await searchCatalog(safeQuery);
      if (card._lookupRevision !== revision || getProductNodes(card).nameInput?.value.trim() !== safeQuery) return;

      if (!matches.length) {
        renderSuggestions(card, []);
        setMatchMessage(card, "No encontre un match claro. Prueba con codigo o nombre mas exacto.", "warning");
        return;
      }

      renderSuggestions(card, matches);

      const queryNormalized = normalizeCatalogLookupText(safeQuery);
      const topMatch = matches[0];
      const topName = normalizeCatalogLookupText(topMatch.nombre_producto || "");
      const topCode = normalizeCatalogLookupText(topMatch.codigo_producto || "");
      const exactEnough =
        queryNormalized === topName ||
        queryNormalized === topCode ||
        (matches.length === 1 && (topName.includes(queryNormalized) || queryNormalized.includes(topName)));

      if (options.autoApplyTop && exactEnough) {
        applyCatalogMatch(card, topMatch, {
          replaceName: options.replaceName,
          forcePrice: options.forcePrice,
          nameSource: options.nameSource || "catalog",
          priceSource: options.priceSource || "catalog"
        });
        return;
      }

      setMatchMessage(card, "Elige una opcion para llenar nombre y precio base.", "neutral");
    } catch (error) {
      hideSuggestions(card);
      setMatchMessage(card, "No pude revisar el catalogo ahorita.", "warning");
    }
  };

  const syncProductsFromSurvey = context => {
    const surveyForm = document.querySelector("[data-health-survey-form]");
    if (surveyForm?.getSelectedCatalogProducts) {
      surveyForm.getSelectedCatalogProducts().forEach((match, index) => {
        if (match) root.applySurveyProduct?.(index, match);
        else root.clearSurveyProduct?.(index);
      });
      return;
    }
    const liveProducts = [1, 2, 3].map(index => surveyForm?.elements?.namedItem(`topProduct${index}`)?.value || "");
    const safeContext = context?.id ? context : liveProducts.some(Boolean) ? { id: `draft:${getTecVisitId()}`, topProducts: liveProducts } : getActiveCoachHealthSurveyContext();
    const topProducts = Array.isArray(safeContext?.topProducts)
      ? safeContext.topProducts.map(item => String(item || "").trim())
      : [];

    if (!topProducts.length) {
      return;
    }

    const lastSurveyId = root.dataset.orderCalcSurveyId || "";
    const nextSurveyId = safeContext?.id || "";
    const shouldRefreshAll = Boolean(nextSurveyId) && nextSurveyId !== lastSurveyId;

    productCards.forEach((card, index) => {
      const { nameInput, priceInput } = getProductNodes(card);

      if (!nameInput || !priceInput) {
        return;
      }

      const nextName = topProducts[index] || "";
      const currentValue = String(nameInput.value || "").trim();
      const isAutofill = nameInput.dataset.orderCalcSource === "survey";

      if (!nextName) {
        if (isAutofill) {
          card._lookupRevision = (card._lookupRevision || 0) + 1;
          setProgrammaticInputValue(nameInput, "", "survey");
          delete nameInput.dataset.orderCalcSource;
          if (priceInput.dataset.orderCalcPriceSource === "catalog") {
            setProgrammaticInputValue(priceInput, "", "catalog", "orderCalcPriceSource");
            delete priceInput.dataset.orderCalcPriceSource;
          }
          delete card.dataset.orderCalcCatalogCode; delete card.dataset.orderCalcCatalogName;
          clearCatalogVisual(card); hideSuggestions(card); recalculate();
        }
        return;
      }

      if (shouldRefreshAll || !currentValue || isAutofill) {
        setProgrammaticInputValue(nameInput, nextName, "survey");
        tryAutofillCatalogFromName(card, nextName, {
          autoApplyTop: true,
          replaceName: false,
          forcePrice: !String(priceInput.value || "").trim() || priceInput.dataset.orderCalcPriceSource === "catalog",
          nameSource: "survey",
          priceSource: "catalog"
        });
      }
    });

    if (nextSurveyId) {
      root.dataset.orderCalcSurveyId = nextSurveyId;
    }
  };

  const buildCurrentOrderCalcContext = () => {
    const calculation = getCalculation();
    if (!calculation.valid) return null;
    return buildCoachOrderCalcContext({
      ownerUserId: root.dataset.orderCalcOwnerUserId || "",
      products: calculation.products,
      summary: calculation.summary
    });
  };

  const syncOrderCalcCoachState = () => {
    const activeContext = getActiveCoachOrderCalcContext();
    const draftContext = buildCurrentOrderCalcContext();

    root._orderCalcDraftContext = draftContext;

    if (!activeContext?.signature) {
      renderActiveCoachOrderCalcContext(null);
      return;
    }

    if (!draftContext?.signature || draftContext.signature !== activeContext.signature) {
      renderActiveCoachOrderCalcContext({
        ...activeContext,
        isDirty: true
      });
      return;
    }

    renderActiveCoachOrderCalcContext(activeContext);
  };

  function recalculate() {
    const result = getCalculation();
    root.dataset.orderCalcValid = String(result.valid);
    root.querySelectorAll('input[type="number"], [data-order-calc-payment-count]').forEach(input => {
      input.setCustomValidity("");
      input.removeAttribute("aria-invalid");
      input.removeAttribute("aria-describedby");
    });
    result.errors.forEach(error => {
      const scope = error.scope === "summary" ? root : productCards[error.scope];
      const input = error.field ? scope?.querySelector(numericFields[error.field]) : null;
      if (input) {
        input.setCustomValidity(error.message);
        input.setAttribute("aria-invalid", "true");
        input.setAttribute("aria-describedby", error.scope === "summary" ? "order-calc-validation"
          : `order-calc-product-validation-${error.scope + 1}`);
      }
    });
    if (validationNode) {
      validationNode.hidden = result.valid;
      validationNode.textContent = [...new Set(result.errors.map(error =>
        typeof error.scope === "number" && !error.message.startsWith("Producto")
          ? `Producto ${error.scope + 1}: ${error.message}` : error.message))].join(" ");
    }
    if (submitContextButton) submitContextButton.disabled = !result.valid;
    const display = (node, value) => {
      if (node) node.textContent = result.valid ? formatMoney(value) : "—";
    };
    productCards.forEach((card, index) => {
      const product = result.products[index];
      const productError = card.querySelector("[data-order-calc-product-validation]");
      if (productError) {
        const messages = [...new Set(result.errors.filter(error => error.scope === index).map(error => error.message))];
        productError.hidden = !messages.length;
        productError.textContent = messages.join(" ");
      }
      Object.entries({ gross: "grossTotal", total: "grossTotal", savings: "discountAmount", balance: "balance",
        monthly: "monthly", weekly: "weekly", daily: "daily" }).forEach(([attribute, field]) =>
        display(card.querySelector(`[data-order-calc-${attribute}]`), product?.[field]));
      const breakdown = card.querySelector("[data-order-calc-breakdown]");
      if (breakdown) breakdown.textContent = result.valid
        ? `Base ${formatMoney(product.basePrice)} + impuesto estimado (10%) ${formatMoney(product.tax)} + envío estimado (5%) ${formatMoney(product.shipping)}.`
        : "Corrige los valores para ver el desglose.";
    });
    [[totalNode, "totalGross"], [downNode, "totalDown"], [discountNode, "totalDiscount"],
      [balanceNode, "balanceFinal"], [monthlyNode, "monthly"], [weeklyNode, "weekly"], [dailyNode, "daily"]]
      .forEach(([node, field]) => display(node, result.summary?.[field]));
    // An invalid draft must not leave a previously shared scenario active in chat.
    if (!result.valid && getActiveCoachOrderCalcContext()) setActiveCoachOrderCalcContext(null);
    syncOrderCalcCoachState();
  }

  root.querySelectorAll("input").forEach(input => {
    input.addEventListener("input", recalculate);
  });
  paymentCountInput?.addEventListener("change", recalculate);

  productCards.forEach(card => {
    const { nameInput, priceInput, suggestionsNode } = getProductNodes(card);

    nameInput?.addEventListener("input", () => {
      if (nameInput.dataset.skipManualMark === "true") {
        return;
      }

      nameInput.dataset.orderCalcSource = "manual";
      delete card.dataset.orderCalcCatalogCode;
      delete card.dataset.orderCalcCatalogName;
      clearCatalogVisual(card);
      window.clearTimeout(nameInput._lookupTimer);
      const query = String(nameInput.value || "").trim();

      if (query.length < 3) {
        hideSuggestions(card);
        setMatchMessage(card, "Escribe nombre o codigo para sugerir precio base.");
        return;
      }

      nameInput._lookupTimer = window.setTimeout(() => {
        tryAutofillCatalogFromName(card, query, {
          autoApplyTop: false,
          replaceName: false,
          forcePrice: false
        });
      }, 260);
    });

    nameInput?.addEventListener("blur", () => {
      const query = String(nameInput.value || "").trim();

      if (query.length >= 3) {
        tryAutofillCatalogFromName(card, query, {
          autoApplyTop: true,
          replaceName: true,
          forcePrice: false
        });
      }

      window.setTimeout(() => {
        hideSuggestions(card);
      }, 120);
    });

    priceInput?.addEventListener("input", () => {
      if (priceInput.dataset.skipManualMark === "true") {
        return;
      }

      priceInput.dataset.orderCalcPriceSource = "manual";
    });

    suggestionsNode?.addEventListener("mousedown", event => {
      event.preventDefault();
    });

    suggestionsNode?.addEventListener("click", event => {
      const button = event.target.closest("[data-order-calc-suggestion]");

      if (!button) {
        return;
      }

      const matches = Array.isArray(suggestionsNode._matches) ? suggestionsNode._matches : [];
      const matchKey = button.dataset.orderCalcSuggestion || "";
      const match = matches.find(
        item => String(item.codigo_producto || item.nombre_producto || "") === matchKey
      );

      if (!match) {
        return;
      }

      applyCatalogMatch(card, match, {
        replaceName: true,
        forcePrice: true,
        nameSource: "catalog",
        priceSource: "catalog"
      });
    });
  });

  recalculate();
  syncProductsFromSurvey();
  syncOrderCalcCoachState();

  submitContextButton?.addEventListener("click", () => {
    recalculate();
    if (root.dataset.orderCalcValid !== "true") {
      root.querySelector('[aria-invalid="true"]')?.focus();
      return;
    }
    const context = buildCurrentOrderCalcContext();

    if (!context?.signature) {
      renderActiveCoachOrderCalcContext({
        isDirty: true
      });
      document.querySelectorAll("[data-order-calc-context-note]").forEach(node => {
        node.textContent = "Agrega al menos un producto o un escenario de pago antes de pasarlo al Coach.";
        node.dataset.state = "warning";
      });
      return;
    }

    const nextContext = buildCoachOrderCalcContext({
      ...context,
      activatedAt: new Date().toISOString(),
      ownerUserId: root.dataset.orderCalcOwnerUserId || context.ownerUserId || ""
    });

    setActiveCoachOrderCalcContext(nextContext);
    registerCoachDemoEvent({
      id: "order_calc_shared",
      label: "Escenario de pago enviado",
      detail: `Balance ${formatMoney(nextContext.summary.balanceFinal)} · Semanal ${formatMoney(nextContext.summary.weekly)}`
    });
    addCoachMessage(null, "assistant", buildCoachOrderCalcReply(nextContext));
  });

  root.dataset.orderCalcSyncReady = "true";
  root.syncProductsFromSurvey = syncProductsFromSurvey;
  root.applySurveyProduct = (index, match) => {
    if (!productCards[index]) return;
    productCards[index]._lookupRevision = (productCards[index]._lookupRevision || 0) + 1;
    applyCatalogMatch(productCards[index], match, { forcePrice: true, nameSource: "survey" });
  };
  root.clearSurveyProduct = index => {
    const card = productCards[index]; if (!card) return;
    const {nameInput, priceInput} = getProductNodes(card);
    if (nameInput?.dataset.orderCalcSource !== "survey") return;
    card._lookupRevision = (card._lookupRevision || 0) + 1;
    nameInput.value = ""; priceInput.value = "";
    delete nameInput.dataset.orderCalcSource; delete priceInput.dataset.orderCalcPriceSource;
    delete card.dataset.orderCalcCatalogCode; delete card.dataset.orderCalcCatalogName;
    clearCatalogVisual(card); hideSuggestions(card); setMatchMessage(card); recalculate();
  };
  root.resetForNewClient = () => {
    delete root.dataset.orderCalcSurveyId;
    productCards.forEach(card => {
      card._lookupRevision = (card._lookupRevision || 0) + 1;
      card.querySelectorAll("input").forEach(input => { clearTimeout(input._lookupTimer); input.value = ""; delete input.dataset.orderCalcSource; delete input.dataset.orderCalcPriceSource; });
      delete card.dataset.orderCalcCatalogCode; delete card.dataset.orderCalcCatalogName; clearCatalogVisual(card); hideSuggestions(card); setMatchMessage(card);
    });
    [summaryDown, summaryDescFixed, summaryDescPercent].forEach(input => { if (input) input.value = ""; });
    if (paymentCountInput) paymentCountInput.value = String(defaultPaymentCount);
    recalculate();
  };
  window.TecDemoCloseTools?.mountCalculator(root);
}

function createDecisionToolRow(kind, index) {
  const placeholder = kind === "pro" ? "Razón a favor" : "Objeción o freno";

  return `
    <div class="decision-tool-row">
      <label class="tec-sr-only" for="decision-${kind}-${index}">${placeholder} ${index}</label>
      <input id="decision-${kind}-${index}" type="text" data-decision-text data-decision-kind="${kind}" placeholder="${placeholder} ${index}" />
      <label class="tec-sr-only" for="decision-weight-${kind}-${index}">Peso de ${placeholder.toLowerCase()} ${index}, de 0 a 10</label>
      <select id="decision-weight-${kind}-${index}" data-decision-weight data-decision-kind="${kind}">
        <option value="0">Peso 0</option>
        <option value="1">1</option>
        <option value="2">2</option>
        <option value="3">3</option>
        <option value="4">4</option>
        <option value="5">5</option>
        <option value="6">6</option>
        <option value="7">7</option>
        <option value="8">8</option>
        <option value="9">9</option>
        <option value="10">10</option>
      </select>
    </div>
  `;
}

function initDecisionTool() {
  const wrap = document.querySelector("[data-decision-tool-wrap]");
  const root = document.querySelector("[data-decision-tool]");
  const toggle = document.querySelector("[data-decision-tool-toggle]");

  if (!root || !wrap || !toggle) {
    return;
  }

  const prosContainer = root.querySelector("[data-decision-pros]");
  const consContainer = root.querySelector("[data-decision-cons]");
  const runButton = root.querySelector("[data-decision-tool-run]");
  const resetButton = root.querySelector("[data-decision-tool-reset]");
  const totalProsNode = root.querySelector("[data-decision-total-pros]");
  const totalConsNode = root.querySelector("[data-decision-total-cons]");
  const percentNode = root.querySelector("[data-decision-percent]");
  const messageNode = root.querySelector("[data-decision-message]");
  const objectionNode = root.querySelector("[data-decision-objection]");
  const nextStepNode = root.querySelector("[data-decision-next-step]");
  const prosBar = root.querySelector("[data-decision-bar-pros]");
  const consBar = root.querySelector("[data-decision-bar-cons]");
  const submitContextButton = root.querySelector("[data-decision-tool-submit-context]");

  if (prosContainer && !prosContainer.children.length) {
    prosContainer.innerHTML = Array.from({ length: DECISION_TOOL_ROW_COUNT }, (_, index) =>
      createDecisionToolRow("pro", index + 1)
    ).join("");
  }

  if (consContainer && !consContainer.children.length) {
    consContainer.innerHTML = Array.from({ length: DECISION_TOOL_ROW_COUNT }, (_, index) =>
      createDecisionToolRow("con", index + 1)
    ).join("");
  }

  const syncDecisionToggle = open => {
    wrap.hidden = !open;
    toggle.setAttribute("aria-expanded", open ? "true" : "false");
    toggle.textContent = open ? "Cerrar balance" : "Abrir balance";
  };

  const buildCurrentDecisionContext = () => {
    const prosRows = Array.from(prosContainer?.querySelectorAll(".decision-tool-row") || []);
    const consRows = Array.from(consContainer?.querySelectorAll(".decision-tool-row") || []);
    const pros = [];
    const cons = [];
    let totalPros = 0;
    let totalCons = 0;
    let maxConValue = 0;
    let maxConText = "";

    prosRows.forEach((row, index) => {
      const text = String(row.querySelector("[data-decision-text]")?.value || "").trim();
      const weight = Number.parseInt(row.querySelector("[data-decision-weight]")?.value || "0", 10) || 0;
      if (text || weight > 0) {
        totalPros += weight;
        pros.push({
          slot: index + 1,
          text,
          weight
        });
      }
    });

    consRows.forEach((row, index) => {
      const text = String(row.querySelector("[data-decision-text]")?.value || "").trim();
      const weight = Number.parseInt(row.querySelector("[data-decision-weight]")?.value || "0", 10) || 0;
      if (text || weight > 0) {
        totalCons += weight;
        cons.push({
          slot: index + 1,
          text,
          weight
        });
      }
      if (weight > maxConValue) {
        maxConValue = weight;
        maxConText = text || "Objeción no especificada";
      }
    });

    const total = totalPros + totalCons;
    const percent = total > 0 ? Math.round((totalPros / total) * 100) : 0;
    const prosPercentOfMax = Math.min(100, Math.round((totalPros / (DECISION_TOOL_ROW_COUNT * 10)) * 100));
    const consPercentOfMax = Math.min(100, Math.round((totalCons / (DECISION_TOOL_ROW_COUNT * 10)) * 100));

    let message = "Agrega razones y objeciones para leer el cierre.";
    let nextStep = "Usalo cuando el cliente diga que lo quiere pensar.";
    let topObjection = maxConText || "Sin objecion principal todavia.";

    if (total > 0 && totalPros >= totalCons && percent >= 70) {
      message = "Los beneficios ya pesan mas que las objeciones.";
      nextStep = "Pide decision con calma y refuerza el valor que mas peso tiene.";
    } else if (total > 0 && totalPros >= totalCons) {
      message = "Hay inclinacion positiva, pero conviene rematar la objecion principal.";
      nextStep = "Resuelve el freno principal y vuelve a pedir el siguiente paso.";
    } else if (total > 0) {
      message = "La indecision sigue cargada hacia una objecion importante.";
      nextStep = "No cierres duro todavia. Resuelve la objecion principal antes de volver a pedir compra.";
    }

    return buildCoachDecisionContext({
      ownerUserId: root.dataset.decisionOwnerUserId || "",
      pros,
      cons,
      summary: {
        totalPros,
        totalCons,
        percent,
        message,
        topObjection,
        nextStep
      }
    });
  };

  const renderDecisionAnalysis = context => {
    const safeContext = buildCoachDecisionContext(context);
    const totalPros = safeContext?.summary?.totalPros || 0;
    const totalCons = safeContext?.summary?.totalCons || 0;
    const percent = safeContext?.summary?.percent || 0;
    const topObjection = safeContext?.summary?.topObjection || "Sin objecion principal todavia.";
    const message = safeContext?.summary?.message || "Agrega razones y objeciones para leer el cierre.";
    const nextStep = safeContext?.summary?.nextStep || "Usalo cuando el cliente diga que lo quiere pensar.";
    const prosPercentOfMax = Math.min(100, Math.round((totalPros / (DECISION_TOOL_ROW_COUNT * 10)) * 100));
    const consPercentOfMax = Math.min(100, Math.round((totalCons / (DECISION_TOOL_ROW_COUNT * 10)) * 100));

    if (totalProsNode) totalProsNode.textContent = String(totalPros);
    if (totalConsNode) totalConsNode.textContent = String(totalCons);
    if (percentNode) percentNode.textContent = `${percent}%`;
    if (messageNode) messageNode.textContent = message;
    if (objectionNode) objectionNode.textContent = topObjection;
    if (nextStepNode) nextStepNode.textContent = nextStep;
    if (prosBar) prosBar.style.width = `${prosPercentOfMax}%`;
    if (consBar) consBar.style.width = `${consPercentOfMax}%`;
  };

  const syncDecisionCoachState = () => {
    const activeContext = getActiveCoachDecisionContext();
    const draftContext = buildCurrentDecisionContext();

    root._decisionDraftContext = draftContext;

    if (!activeContext?.signature) {
      renderActiveCoachDecisionContext(null);
      return;
    }

    if (draftContext?.signature && draftContext.signature !== activeContext.signature) {
      renderActiveCoachDecisionContext({
        ...activeContext,
        isDirty: true
      });
      return;
    }

    renderActiveCoachDecisionContext(activeContext);
  };

  const analyze = () => {
    const context = buildCurrentDecisionContext();
    renderDecisionAnalysis(context);
    syncDecisionCoachState();

    if ((context?.summary?.totalPros || 0) + (context?.summary?.totalCons || 0) > 0) {
      registerCoachDemoEvent({
        id: "decision_balance",
        label: "Se corrio balance de decision",
        detail: `A favor ${context.summary.percent}%. Objecion principal: ${context.summary.topObjection}.`
      });
    }
  };

  const reset = () => {
    root.querySelectorAll("input").forEach(input => {
      input.value = "";
    });
    root.querySelectorAll("select").forEach(select => {
      select.value = "0";
    });
    analyze();
  };

  syncDecisionToggle(false);
  analyze();
  syncDecisionCoachState();

  toggle.addEventListener("click", () => {
    syncDecisionToggle(wrap.hidden);
  });

  runButton?.addEventListener("click", analyze);
  resetButton?.addEventListener("click", reset);

  root.querySelectorAll("input, select").forEach(field => {
    const eventName = field.tagName === "SELECT" ? "change" : "input";
    field.addEventListener(eventName, () => {
      renderDecisionAnalysis(buildCurrentDecisionContext());
      syncDecisionCoachState();
    });
  });

  submitContextButton?.addEventListener("click", () => {
    const context = buildCurrentDecisionContext();

    if (!context?.signature) {
      renderActiveCoachDecisionContext({
        isDirty: true
      });
      document.querySelectorAll("[data-decision-context-note]").forEach(node => {
        node.textContent = "Primero llena al menos una razon o una objecion con peso para pasarlo al Coach.";
        node.dataset.state = "warning";
      });
      return;
    }

    const nextContext = buildCoachDecisionContext({
      ...context,
      activatedAt: new Date().toISOString(),
      ownerUserId: root.dataset.decisionOwnerUserId || context.ownerUserId || ""
    });

    setActiveCoachDecisionContext(nextContext);
    registerCoachDemoEvent({
      id: "decision_shared",
      label: "Balance enviado",
      detail: `A favor ${nextContext.summary.percent}%. Objecion: ${nextContext.summary.topObjection}.`
    });
    addCoachMessage(null, "assistant", buildCoachDecisionReply(nextContext));
  });
}

function createBuyerProfileQuestionRow(question) {
  const options = BUYER_PROFILE_OPTIONS.map(
    option => `<option value="${option.value}">${option.label}</option>`
  ).join("");

  return `
    <label class="buyer-profile-row">
      <div>
        <strong>${question.title}</strong>
        <span>${question.hint}</span>
      </div>
      <select data-buyer-profile-score data-buyer-profile-group="${question.group}">
        ${options}
      </select>
    </label>
  `;
}

function initBuyerProfileTool() {
  const wrap = document.querySelector("[data-buyer-profile-wrap]");
  const root = document.querySelector("[data-buyer-profile-tool]");
  const toggle = document.querySelector("[data-buyer-profile-toggle]");

  if (!root || !wrap || !toggle) {
    return;
  }

  const questionsContainer = root.querySelector("[data-buyer-profile-questions]");
  const runButton = root.querySelector("[data-buyer-profile-run]");
  const resetButton = root.querySelector("[data-buyer-profile-reset]");
  const mainNode = root.querySelector("[data-buyer-profile-main]");
  const driverNode = root.querySelector("[data-buyer-profile-driver]");
  const scriptNode = root.querySelector("[data-buyer-profile-script]");
  const recommendationNode = root.querySelector("[data-buyer-profile-recommendation]");

  if (questionsContainer && !questionsContainer.children.length) {
    questionsContainer.innerHTML = BUYER_PROFILE_QUESTIONS.map(createBuyerProfileQuestionRow).join("");
  }

  const profiles = {
    family: {
      label: "Cliente de familia",
      driver: "Lo mueve cuidar a su casa, su comida y su bienestar.",
      script: "Habla simple. Conectalo con salud, familia, cocina limpia y uso diario.",
      recommendation: "Abre calidad del agua o comparte el Chef con recetas y apoyo."
    },
    money: {
      label: "Cliente de ahorro",
      driver: "Le importa que el dinero rinda y comprar algo que dure.",
      script: "Habla de valor real, ahorro a largo plazo y uso de todos los dias.",
      recommendation: "Abre la calculadora de pedido y ensena pagos claros."
    },
    practical: {
      label: "Cliente practico",
      driver: "Quiere cocinar mas rapido, batallar menos y usarlo seguido.",
      script: "Habla de tiempo, facilidad, limpieza y comodidad diaria.",
      recommendation: "Muestra una demo rapida o una receta sencilla."
    },
    proof: {
      label: "Cliente que ocupa pruebas",
      driver: "Necesita confiar primero y ver pruebas antes de avanzar.",
      script: "No cierres duro. Habla con calma y ensena pruebas, garantia y evidencia.",
      recommendation: "Abre balance de decision o calidad del agua para darle seguridad."
    }
  };

  const syncBuyerProfileToggle = open => {
    wrap.hidden = !open;
    toggle.setAttribute("aria-expanded", open ? "true" : "false");
    toggle.textContent = open ? "Cerrar lectura" : "Abrir lectura";
  };

  const applyProfile = profile => {
    const safeProfile = profile || {
      label: "Sin lectura todavia.",
      driver: "Completa la lectura para verlo.",
      script: "Usa preguntas sencillas y escucha bien.",
      recommendation: "Abre esta lectura cuando notes interes pero no claridad."
    };

    if (mainNode) {
      mainNode.textContent = safeProfile.label;
    }
    if (driverNode) {
      driverNode.textContent = safeProfile.driver;
    }
    if (scriptNode) {
      scriptNode.textContent = safeProfile.script;
    }
    if (recommendationNode) {
      recommendationNode.textContent = safeProfile.recommendation;
    }
  };

  const analyze = () => {
    const scores = {
      family: 0,
      money: 0,
      practical: 0,
      proof: 0
    };

    const selects = Array.from(root.querySelectorAll("[data-buyer-profile-score]"));

    selects.forEach(select => {
      const group = select.dataset.buyerProfileGroup;
      const value = Number.parseInt(select.value || "0", 10) || 0;
      if (Object.prototype.hasOwnProperty.call(scores, group)) {
        scores[group] += value;
      }
    });

    const ranking = Object.entries(scores).sort((left, right) => right[1] - left[1]);
    const [topKey, topValue] = ranking[0] || [];
    const [, secondValue] = ranking[1] || [];

    if (!topKey || topValue <= 0) {
      applyProfile();
      return;
    }

    const topProfile = profiles[topKey];
    const isMixed = typeof secondValue === "number" && topValue - secondValue <= 1 && secondValue > 0;

    if (!isMixed) {
      applyProfile(topProfile);
      registerCoachDemoEvent({
        id: "buyer_profile",
        label: "Se corrio lectura del cliente",
        detail: `Perfil dominante: ${topProfile.label}.`
      });
      return;
    }

    applyProfile({
      label: `${topProfile.label} con mezcla`,
      driver: `${topProfile.driver} Tambien trae otra motivacion muy cerca, asi que conviene escuchar mas antes de empujar cierre.`,
      script: `${topProfile.script} Haz una pregunta mas para confirmar que es lo que de verdad pesa hoy.`,
      recommendation: topProfile.recommendation
    });
    registerCoachDemoEvent({
      id: "buyer_profile",
      label: "Se corrio lectura del cliente",
      detail: `Perfil dominante: ${topProfile.label} con mezcla.`
    });
  };

  const reset = () => {
    root.querySelectorAll("[data-buyer-profile-score]").forEach(select => {
      select.value = "0";
    });
    applyProfile();
  };

  syncBuyerProfileToggle(false);
  applyProfile();

  toggle.addEventListener("click", () => {
    syncBuyerProfileToggle(wrap.hidden);
  });

  runButton?.addEventListener("click", analyze);
  resetButton?.addEventListener("click", reset);
}

function initDailyPrizeTool(user = null) {
  const wrap = document.querySelector("[data-daily-prize-wrap]");
  const root = document.querySelector("[data-daily-prize-tool]");
  const toggle = document.querySelector("[data-daily-prize-toggle]");

  if (!root || !wrap || !toggle) {
    return;
  }

  const codeInput = root.querySelector("[data-daily-prize-code]");
  const activateButton = root.querySelector("[data-daily-prize-activate]");
  const resetButton = root.querySelector("[data-daily-prize-reset]");
  const feedbackNode = root.querySelector("[data-daily-prize-feedback]");
  const resultNode = root.querySelector("[data-daily-prize-result]");
  const titleNode = root.querySelector("[data-daily-prize-title]");
  const timerNode = root.querySelector("[data-daily-prize-timer]");
  const copyNode = root.querySelector("[data-daily-prize-copy]");
  const noteOutputNode = root.querySelector("[data-daily-prize-note-output]");
  const progressNode = root.querySelector("[data-daily-prize-progress]");
  const claimButton = root.querySelector("[data-daily-prize-claim]");
  let timerInterval = null;
  let currentState = { ...DAILY_PRIZE_DEFAULT_STATE };
  const accountId = String(user?.id || user?.email || "").trim().toLowerCase();
  let storageKey = "";
  const contextNote = root.querySelector("[data-daily-prize-context]");
  const newVisitButton = root.querySelector("[data-daily-prize-new-visit]");
  const anonymousKey = `tec-offer-visit:${accountId}`;
  let anonymousVisit;
  try { anonymousVisit = window.sessionStorage.getItem(anonymousKey); } catch { /* Tab-only fallback. */ }
  const newAnonymousVisit = () => {
    anonymousVisit = createTecOfflineId("visit");
    try { window.sessionStorage.setItem(anonymousKey, anonymousVisit); } catch { /* Do not share an untracked visit across tabs. */ }
  };
  if (!anonymousVisit) newAnonymousVisit();
  const visitContext = () => {
    const crm = getActiveCoachCrmContext();
    const survey = getActiveCoachHealthSurveyContext();
    const sheet = getActiveCoachProgram414Context();
    if (crm?.id) return { id: `crm:${crm.id}`, label: crm.leadName || "Casa activa del CRM", linked: true };
    if (survey?.id) return { id: `survey:${survey.id}`, label: "Encuesta activa", linked: true };
    if (sheet?.sheetId) return { id: `sheet:${sheet.sheetId}:${sheet.referralIndex}`, label: "Referencia activa de 4 en 14", linked: true };
    return { id: anonymousVisit, label: "Visita sin cliente identificado, solo en esta ventana", linked: false };
  };

  const syncPrizeToggle = open => {
    wrap.hidden = !open;
    toggle.setAttribute("aria-expanded", open ? "true" : "false");
    toggle.textContent = open ? "Cerrar oferta" : "Abrir oferta";
  };

  const getStoredState = () => {
    try {
      const raw = window.localStorage.getItem(storageKey);
      const parsed = raw ? JSON.parse(raw) : null;
      return parsed && typeof parsed === "object" ? parsed : null;
    } catch (error) {
      return null;
    }
  };

  const saveStoredState = state => {
    if (!state || (state.status === "idle" && !state.offerCode && !state.code)) {
      window.localStorage.removeItem(storageKey);
      return;
    }

    window.localStorage.setItem(storageKey, JSON.stringify(state));
  };

  const persistState = () => {
    try { saveStoredState(currentState); return true; }
    catch { setFeedback("No se pudo conservar esta oferta en el dispositivo. No quedó confirmada; revisa el espacio y vuelve a intentarlo.", "error"); return false; }
  };

  const normalizeState = state => ({
    ...DAILY_PRIZE_DEFAULT_STATE,
    ...(state || {})
  });

  const getOffer = code => DAILY_PRIZE_OFFERS[String(code || "").trim()] || null;

  const stopTimer = () => {
    if (timerInterval) {
      window.clearInterval(timerInterval);
      timerInterval = null;
    }
  };

  const setFeedback = (message = "", state = "info") => {
    if (!feedbackNode) {
      return;
    }

    if (!message) {
      feedbackNode.hidden = true;
      feedbackNode.textContent = "";
      feedbackNode.dataset.state = "info";
      return;
    }

    feedbackNode.hidden = false;
    feedbackNode.textContent = message;
    feedbackNode.dataset.state = state;
  };

  const formatCountdown = remainingMs => {
    const totalSeconds = Math.max(0, Math.ceil(remainingMs / 1000));
    const minutes = Math.floor(totalSeconds / 60);
    const seconds = totalSeconds % 60;
    return `${minutes}:${String(seconds).padStart(2, "0")}`;
  };

  const updateTimerUi = remainingMs => {
    const clampedMs = Number.isFinite(remainingMs) ? Math.max(0, remainingMs) : 0;

    if (timerNode) {
      timerNode.textContent = formatCountdown(clampedMs);
    }

    if (progressNode) {
      const percent = Math.max(0, Math.min(100, (clampedMs / DAILY_PRIZE_DURATION_MS) * 100));
      progressNode.style.width = `${percent}%`;
    }
  };

  const applyStateToFields = state => {
    if (codeInput) {
      codeInput.value = state.code || state.offerCode || "";
    }
  };

  const markExpired = () => {
    currentState = {
      ...currentState,
      status: "expired"
    };
    persistState();
    renderState(currentState);
  };

  const startTimer = () => {
    stopTimer();

    const tick = () => {
      if (syncVisit()) return;
      const expiresAt = new Date(currentState.expiresAt).getTime();
      if (!Number.isFinite(expiresAt)) {
        markExpired();
        return;
      }

      const remainingMs = expiresAt - Date.now();

      if (remainingMs <= 0) {
        markExpired();
        return;
      }

      updateTimerUi(remainingMs);
    };

    tick();
    timerInterval = window.setInterval(tick, 1000);
  };

  const renderState = incomingState => {
    currentState = normalizeState(incomingState);
    const offer = getOffer(currentState.offerCode || currentState.code);

    applyStateToFields(currentState);

    if (!resultNode || !titleNode || !copyNode || !noteOutputNode || !claimButton) {
      return;
    }

    if (!offer || currentState.status === "idle") {
      stopTimer();
      resultNode.hidden = true;
      claimButton.disabled = true;
      updateTimerUi(DAILY_PRIZE_DURATION_MS);
      return;
    }

    const expiresAtMs = new Date(currentState.expiresAt).getTime();

    if (currentState.status === "active" && (!Number.isFinite(expiresAtMs) || expiresAtMs <= Date.now())) {
      currentState = {
        ...currentState,
        status: "expired"
      };
      persistState();
    }

    resultNode.hidden = false;
    titleNode.textContent = offer.title;
    copyNode.textContent = offer.copy;
    noteOutputNode.textContent = offer.note;

    if (currentState.status === "claimed") {
      stopTimer();
      claimButton.disabled = true;
      if (timerNode) {
        timerNode.textContent = "Marcada";
      }
      if (progressNode) {
        progressNode.style.width = "100%";
      }
      setFeedback("Oferta marcada para esta visita en este dispositivo. Confirma las condiciones y aplícala manualmente; no se reservó ni modificó un pedido en RoyalOne.", "success");
      return;
    }

    if (currentState.status === "expired") {
      stopTimer();
      claimButton.disabled = true;
      updateTimerUi(0);
      setFeedback("Terminó el tiempo de esta presentación. Confirma con tu líder si la promoción sigue disponible; TEC no verifica inventario.", "info");
      return;
    }

    claimButton.disabled = false;
    setFeedback("Oferta activa. El tiempo solo ayuda a tomar la decision en este momento.", "info");
    startTimer();
  };

  const syncVisit = () => {
    const visit = visitContext();
    const key = window.TecUi.offerStorageKey(accountId, visit.id);
    if (contextNote) contextNote.textContent = `Oferta vinculada a: ${visit.label}. No se comparte con otras cuentas o visitas.`;
    if (newVisitButton) newVisitButton.hidden = visit.linked;
    if (key === storageKey) return false;
    storageKey = key;
    stopTimer();
    setFeedback();
    currentState = normalizeState(getStoredState());
    renderState(currentState);
    return true;
  };
  syncVisit();
  syncPrizeToggle(false);

  window.addEventListener("coach:visit-change", syncVisit);
  window.addEventListener("coach:new-client", () => { newAnonymousVisit(); syncVisit(); });
  window.addEventListener("storage", event => {
    if (event.key === storageKey) { setFeedback(); renderState(normalizeState(getStoredState())); }
  });
  newVisitButton?.addEventListener("click", () => { newAnonymousVisit(); syncVisit(); });

  toggle.addEventListener("click", () => {
    syncVisit();
    syncPrizeToggle(wrap.hidden);
  });

  codeInput?.addEventListener("input", () => {
    codeInput.value = String(codeInput.value || "").replace(/[^\d]/g, "").slice(0, 12);
  });

  activateButton?.addEventListener("click", () => {
    syncVisit();
    const code = String(codeInput?.value || "").trim();
    const offer = getOffer(code);

    if (!offer) {
      currentState = {
        ...DAILY_PRIZE_DEFAULT_STATE,
        code
      };
      persistState();
      renderState(currentState);
      setFeedback("Codigo invalido. Usa 305 para descuento o 14407 para regalo.", "error");
      return;
    }

    currentState = {
      code,
      offerCode: offer.code,
      status: "active",
      startedAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + DAILY_PRIZE_DURATION_MS).toISOString(),
      claimedAt: ""
    };
    if (!persistState()) {
      currentState = { ...DAILY_PRIZE_DEFAULT_STATE };
      stopTimer();
      resultNode.hidden = true;
      claimButton.disabled = true;
      return;
    }
    renderState(currentState);
    registerCoachDemoEvent({
      id: "daily_prize_active",
      label: "Se activo oferta especial",
      detail: `${offer.title} con codigo ${offer.code}.`
    });
  });

  resetButton?.addEventListener("click", () => {
    stopTimer();
    currentState = { ...DAILY_PRIZE_DEFAULT_STATE };
    persistState();
    setFeedback("", "info");
    renderState(currentState);
    codeInput?.focus();
  });

  claimButton?.addEventListener("click", () => {
    if (syncVisit()) return;
    if (currentState.status !== "active") {
      return;
    }

    if (new Date(currentState.expiresAt).getTime() <= Date.now()) { markExpired(); return; }

    stopTimer();
    currentState = {
      ...currentState,
      status: "claimed",
      claimedAt: new Date().toISOString()
    };
    if (!persistState()) { currentState = { ...currentState, status: "active", claimedAt: "" }; startTimer(); return; }
    renderState(currentState);
    registerCoachDemoEvent({
      id: "daily_prize_claimed",
      label: "Se reclamo oferta especial",
      detail: getOffer(currentState.offerCode || currentState.code)?.title || "Oferta especial."
    });
  });
}

function initCoachDestinationSettings({
  selectors = {},
  endpoint = "/api/coach/lead-destination",
  initialDestination = null,
  successMessage = "Destino guardado. Esta parte ya se siente mas tuya.",
  baseSummary = "Tus leads se estan guardando aqui para que los trabajes con orden.",
  emailSummaryMissing = "Tu destino actual es correo personal, pero aun falta capturarlo.",
  emailSummary = email => `Tus leads se guardan en tu carpeta y tambien te llegan a ${email}.`,
  pendingUrlSummary = label => `${label} esta seleccionado, pero aun falta la URL.`,
  readySummary = label => `Tus leads se guardan en tu carpeta y tambien se mandan a ${label}.`,
  googleSheetsPlaceholder = "Ej. Mi hoja de rifa",
  emailPlaceholder = "Ej. Correo de trabajo",
  webhookPlaceholder = "Ej. Mi GoHighLevel o Mi CRM"
} = {}) {
  const form = document.querySelector(selectors.form);
  const typeSelect = document.querySelector(selectors.type);
  const labelInput = document.querySelector(selectors.label);
  const emailInput = document.querySelector(selectors.email);
  const urlInput = document.querySelector(selectors.url);
  const extraWrap = document.querySelector(selectors.extra);
  const emailField = document.querySelector(selectors.emailField);
  const urlField = document.querySelector(selectors.urlField);
  const currentNode = document.querySelector(selectors.current);
  const feedbackNode = document.querySelector(selectors.feedback);
  const saveButton = document.querySelector(selectors.save);

  if (!form || !typeSelect || !labelInput || !emailInput || !urlInput || !extraWrap || !currentNode) {
    return;
  }

  const buildSummary = destination => {
    const safeDestination = destination || {};
    const type = safeDestination.type || "carpeta_privada";
    const baseLabel = safeDestination.label || formatLeadDestinationLabel(type);

    if (type === "carpeta_privada") {
      return baseSummary;
    }

    if (type === "correo_personal") {
      if (!safeDestination.email) {
        return emailSummaryMissing;
      }

      return emailSummary(safeDestination.email);
    }

    if (!safeDestination.url) {
      return pendingUrlSummary(baseLabel);
    }

    return readySummary(baseLabel);
  };

  const syncExtraFields = () => {
    const type = typeSelect.value || "carpeta_privada";
    const needsExtra = type !== "carpeta_privada";
    const needsEmail = type === "correo_personal";
    const needsUrl = type === "google_sheets" || type === "webhook_crm";
    extraWrap.hidden = !needsExtra;
    if (emailField) {
      emailField.hidden = !needsEmail;
    }
    if (urlField) {
      urlField.hidden = !needsUrl;
    }
    emailInput.required = needsEmail;
    urlInput.required = needsUrl;
    labelInput.placeholder =
      type === "google_sheets"
        ? googleSheetsPlaceholder
        : type === "correo_personal"
          ? emailPlaceholder
          : webhookPlaceholder;
  };

  const applyDestination = destination => {
    const safeDestination = destination || { type: "carpeta_privada", label: "", url: "" };
    typeSelect.value = safeDestination.type || "carpeta_privada";
    labelInput.value = safeDestination.label && safeDestination.type !== "carpeta_privada" ? safeDestination.label : "";
    emailInput.value = safeDestination.email || "";
    urlInput.value = safeDestination.url || "";
    currentNode.textContent = buildSummary(safeDestination);
    syncExtraFields();
  };

  applyDestination(initialDestination);

  typeSelect.addEventListener("change", () => {
    syncExtraFields();
    clearMessage(feedbackNode);
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(saveButton, true, "Guardando...");

    try {
      const data = await apiRequest(endpoint, {
        method: "PUT",
        body: {
          type: typeSelect.value,
          label: labelInput.value,
          email: emailInput.value,
          url: urlInput.value
        }
      });

      applyDestination(data.destination);

      if (data.profile) {
        renderCoachProfile(data.profile);
      }

      setMessage(feedbackNode, successMessage, "success");
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(saveButton, false);
    }
  });
}

function initLeadDestinationSettings(initialDestination = null) {
  initCoachDestinationSettings({
    selectors: {
      form: "[data-lead-destination-form]",
      type: "[data-lead-destination-type]",
      label: "[data-lead-destination-label]",
      email: "[data-lead-destination-email]",
      url: "[data-lead-destination-url]",
      extra: "[data-lead-destination-extra]",
      emailField: "[data-lead-destination-email-field]",
      urlField: "[data-lead-destination-url-field]",
      current: "[data-lead-destination-current]",
      feedback: "[data-lead-destination-feedback]",
      save: "[data-lead-destination-save]"
    },
    endpoint: "/api/coach/lead-destination",
    initialDestination,
    successMessage: "Destino guardado. Esta parte ya se siente mas tuya."
  });
}

function initProgram414DestinationSettings(initialDestination = null) {
  initCoachDestinationSettings({
    selectors: {
      form: "[data-program-414-destination-form]",
      type: "[data-program-414-destination-type]",
      label: "[data-program-414-destination-label]",
      email: "[data-program-414-destination-email]",
      url: "[data-program-414-destination-url]",
      extra: "[data-program-414-destination-extra]",
      emailField: "[data-program-414-destination-email-field]",
      urlField: "[data-program-414-destination-url-field]",
      current: "[data-program-414-destination-current]",
      feedback: "[data-program-414-destination-feedback]",
      save: "[data-program-414-destination-save]"
    },
    endpoint: "/api/coach/program-414-destination",
    initialDestination,
    successMessage: "Destino 4 en 14 guardado. Ya puedes separarlo sin mezclar tus leads.",
    baseSummary: "Tu 4 en 14 sigue interno en Coach hasta que elijas otro destino.",
    emailSummaryMissing: "Tu destino 4 en 14 es correo personal, pero aun falta capturarlo.",
    emailSummary: email => `La hoja y sus referidos tambien se mandan a ${email}.`,
    pendingUrlSummary: label => `${label} esta seleccionado para 4 en 14, pero aun falta la URL.`,
    readySummary: label => `Tu hoja 4 en 14 y sus referidos individuales tambien se mandan a ${label}.`,
    googleSheetsPlaceholder: "Ej. Mi hoja 4 en 14",
    emailPlaceholder: "Ej. Correo del equipo",
    webhookPlaceholder: "Ej. Mi HighLevel 4 en 14"
  });
}

function initRecruitmentDestinationSettings(initialDestination = null) {
  initCoachDestinationSettings({
    selectors: {
      form: "[data-recruitment-destination-form]",
      type: "[data-recruitment-destination-type]",
      label: "[data-recruitment-destination-label]",
      email: "[data-recruitment-destination-email]",
      url: "[data-recruitment-destination-url]",
      extra: "[data-recruitment-destination-extra]",
      emailField: "[data-recruitment-destination-email-field]",
      urlField: "[data-recruitment-destination-url-field]",
      current: "[data-recruitment-destination-current]",
      feedback: "[data-recruitment-destination-feedback]",
      save: "[data-recruitment-destination-save]"
    },
    endpoint: "/api/coach/recruitment-destination",
    initialDestination,
    successMessage: "Destino de reclutamiento guardado. Ahora tus aplicaciones salen por separado.",
    baseSummary: "Las aplicaciones de trabajo siguen internas en Coach hasta que elijas otro destino.",
    emailSummaryMissing: "Tu destino de reclutamiento es correo personal, pero aun falta capturarlo.",
    emailSummary: email => `Tus aplicaciones de trabajo tambien se mandan a ${email}.`,
    pendingUrlSummary: label => `${label} esta seleccionado para reclutamiento, pero aun falta la URL.`,
    readySummary: label => `Tus aplicaciones de trabajo tambien se mandan a ${label}.`,
    googleSheetsPlaceholder: "Ej. Mi hoja de reclutamiento",
    emailPlaceholder: "Ej. Correo del reclutador",
    webhookPlaceholder: "Ej. Mi HighLevel Reclutamiento"
  });
}

function initCoachHighLevelSalesTrackingSettings(initialTracking = null) {
  const form = document.querySelector("[data-coach-hl-sales-form]");
  const enabledSelect = document.querySelector("[data-coach-hl-sales-enabled-input]");
  const wonStageInput = document.querySelector("[data-coach-hl-sales-won-stage-input]");
  const feedbackNode = document.querySelector("[data-coach-hl-sales-feedback]");
  const saveButton = document.querySelector("[data-coach-hl-sales-save]");
  const copyButton = document.querySelector("[data-coach-hl-sales-copy-webhook]");
  const webhookUrlInput = document.querySelector("[data-coach-hl-sales-webhook-url]");

  if (!form || !enabledSelect || !wonStageInput || !feedbackNode || !saveButton || !copyButton || !webhookUrlInput) {
    return;
  }

  const safeTracking = initialTracking || {};
  enabledSelect.value = safeTracking.enabled ? "on" : "off";
  wonStageInput.value = safeTracking.wonStageName || "";
  webhookUrlInput.value = buildCoachAbsoluteUrl(safeTracking.webhookPath || "");

  copyButton.addEventListener("click", async () => {
    clearMessage(feedbackNode);
    const url = String(webhookUrlInput.value || "").trim();

    if (!url) {
      setMessage(feedbackNode, "Activa el tracking primero para generar la URL.", "error");
      return;
    }

    try {
      await copyTextToClipboard(url);
      setMessage(feedbackNode, "Webhook copiado. Ya lo puedes pegar en HighLevel.", "success");
    } catch (error) {
      setMessage(feedbackNode, "No pude copiar la URL ahorita.", "error");
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(saveButton, true, "Guardando...");

    try {
      const data = await apiRequest("/api/coach/highlevel-sales-tracking", {
        method: "PUT",
        body: {
          enabled: enabledSelect.value === "on",
          wonStageName: wonStageInput.value
        }
      });

      if (data.profile) {
        renderCoachProfile(data.profile);
      }

      setMessage(feedbackNode, "Tracking guardado. Ya puedes compartir este webhook con tu cliente.", "success");
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(saveButton, false);
    }
  });
}

function createFourteenSheetReferralRow(index) {
  const row = document.createElement("section");
  row.className = "fourteen-sheet-referral";
  row.dataset.fourteenReferralRow = String(index);
  row.innerHTML = `
    <div class="fourteen-sheet-referral-head">
      <div>
        <strong>Referido ${index}</strong>
        <span>Nombre, teléfono y una nota corta si hace falta.</span>
      </div>
    </div>
    <div class="fourteen-sheet-referral-grid">
      <label class="native-lead-field">
        <span>Nombre</span>
        <input type="text" name="referralName${index}" placeholder="Nombre del referido" />
      </label>
      <label class="native-lead-field">
        <span>Teléfono</span>
        <input type="tel" name="referralPhone${index}" placeholder="7735551234" />
      </label>
      <label class="native-lead-field native-lead-field-full">
        <span>Dirección</span>
        <input
          type="text"
          name="referralAddress${index}"
          maxlength="240"
          placeholder="2059 Desplaines St Blue Island IL 60406"
          autocomplete="street-address"
          />
      </label>
      <label class="native-lead-field">
        <span>Ciudad o zona</span>
        <input type="text" name="referralCity${index}" maxlength="100" />
      </label>
      <label class="native-lead-field">
        <span>Relación con el anfitrión</span>
        <input type="text" name="referralRelationship${index}" maxlength="100" />
      </label>
      <label class="native-lead-field native-lead-field-full">
        <span>Notas</span>
        <input type="text" name="referralNotes${index}" maxlength="240" placeholder="Ej. mejor despues de las 6 pm" />
      </label>
    </div>
  `;
  return row;
}

function ownFourteenSheetsUrl(accountId) {
  return "/api/coach/program-4-in-14?scope=mine&accountId=" + encodeURIComponent(accountId);
}

function isActiveCoachSeller(accountId) {
  try {
    const sharedOwner = window.localStorage.getItem(COACH_ACTIVE_SELLER_KEY);
    return Boolean(accountId) && (!sharedOwner || sharedOwner === accountId) &&
      !window.TecSessionLock?.locked() && window.sessionStorage.getItem(COACH_CHAT_OWNER_KEY) === accountId;
  } catch { return false; }
}

function initFourteenSheetTool({ loadLeads, getOwnLeads, syncFolderToggle, openTicketFolder, user, visiting, reviewSheets }) {
  const wrap = document.querySelector("[data-fourteen-sheet-wrap]");
  const toggle = document.querySelector("[data-fourteen-sheet-toggle]");
  const form = document.querySelector("[data-fourteen-sheet-form]");
  const referralsRoot = document.querySelector("[data-fourteen-sheet-referrals]");
  const addButton = document.querySelector("[data-fourteen-sheet-add]");
  const feedbackNode = document.querySelector("[data-fourteen-sheet-feedback]");
  const savedWrap = document.querySelector("[data-fourteen-saved-wrap]");
  const savedSummary = document.querySelector("[data-fourteen-saved-summary]");
  const savedList = document.querySelector("[data-fourteen-saved-list]");
  const savedNote = document.querySelector("[data-fourteen-saved-note]");
  const savedRefresh = document.querySelector("[data-fourteen-saved-refresh]");
  const instantWrap = document.querySelector("[data-fourteen-instant-wrap]");
  const instantSummary = document.querySelector("[data-fourteen-instant-summary]");
  const instantList = document.querySelector("[data-fourteen-instant-list]");
  const instantDetail = document.querySelector("[data-fourteen-instant-detail]");
  const instantName = document.querySelector("[data-fourteen-instant-name]");
  const instantPhone = document.querySelector("[data-fourteen-instant-phone]");
  const instantStatus = document.querySelector("[data-fourteen-instant-status]");
  const instantHostScript = document.querySelector("[data-fourteen-instant-host-script]");
  const instantRepScript = document.querySelector("[data-fourteen-instant-rep-script]");
  const instantFocus = document.querySelector("[data-fourteen-instant-focus]");
  const instantNotes = document.querySelector("[data-fourteen-instant-notes]");
  const instantAppointment = document.querySelector("[data-fourteen-instant-appointment]");
  const instantFeedback = document.querySelector("[data-fourteen-instant-feedback]");
  const instantResultButtons = Array.from(document.querySelectorAll("[data-fourteen-instant-result]"));
  const state = {
    savedSheets: []
  };
  let skipNextResetFeedback = false;
  let activeSheet = null;
  let activeReferralIndex = -1;

  if (!wrap || !toggle || !form || !referralsRoot || !addButton) {
    return;
  }

  const syncToggle = open => {
    wrap.hidden = !open;
    toggle.setAttribute("aria-expanded", open ? "true" : "false");
    toggle.textContent = open ? "Cerrar hoja de TEC" : "Llenar el 4 en 14 en TEC";
  };

  const accountId = String(user?.id || user?._id || "");
  const isCurrentSeller = () => isActiveCoachSeller(accountId);
  window.addEventListener("storage", event => {
    if (event.key === COACH_ACTIVE_SELLER_KEY && event.newValue !== accountId) {
      wrap.hidden = true;
      window.location.reload();
    }
  });
  const sheetTools = window.TecReferralSheet;
  const existingNotice = form.querySelector("[data-fourteen-existing]");
  const showExistingPhones = () => {
    if (!existingNotice) return;
    let matches = [];
    if (isCurrentSeller()) {
      const previous = [...getOwnLeads(), ...state.savedSheets.flatMap(sheet => sheet.referrals || [])];
      const phones = new Set(previous.filter(row => row.phone).map(row => sheetTools.phoneKey(row.phone)));
      matches = sheetTools.readForm(form).referrals.filter(row => row.phone && phones.has(sheetTools.phoneKey(row.phone)));
    }
    existingNotice.hidden = matches.length === 0;
    existingNotice.textContent = matches.length
      ? "Estos teléfonos ya aparecen entre tus referidos. Revisa si son las mismas personas: " +
        matches.map(row => row.fullName || row.phone).join(", ") + "."
      : "";
  };
  form.addEventListener("input", showExistingPhones);

  const syncAddButton = () => {
    const currentCount = referralsRoot.querySelectorAll("[data-fourteen-referral-row]").length;
    addButton.disabled = currentCount >= FOURTEEN_SHEET_MAX_REFERRALS;
    addButton.textContent =
      currentCount >= FOURTEEN_SHEET_MAX_REFERRALS ? "Limite alcanzado" : "Agregar otro nombre";
  };

  const syncFourteenDateRange = (targetForm, { forceToday = false } = {}) => {
    if (!targetForm) {
      return;
    }

    const startInput = targetForm.querySelector('[data-fourteen-start-date]');
    const deadlineInput = targetForm.querySelector('[data-fourteen-deadline-date]');
    const noteNode = targetForm.querySelector('[data-fourteen-date-note]');

    if (!startInput || !deadlineInput) {
      return;
    }

    if (forceToday && !startInput.value) {
      startInput.value = formatDateInputValue(new Date().toISOString());
    }

    const deadlineValue = addDaysToDateInputValue(startInput.value, 14);
    deadlineInput.value = deadlineValue;

    if (noteNode) {
      noteNode.textContent =
        startInput.value && deadlineValue
          ? `Inicia ${formatDateOnlyLabel(startInput.value)} y vence ${formatDateOnlyLabel(deadlineValue)}.`
          : "Elige la fecha de inicio y el sistema calcula los 14 dias del programa.";
    }
  };

  const appendReferralRow = () => {
    const currentCount = referralsRoot.querySelectorAll("[data-fourteen-referral-row]").length;

    if (currentCount >= FOURTEEN_SHEET_MAX_REFERRALS) {
      syncAddButton();
      return;
    }

    referralsRoot.appendChild(createFourteenSheetReferralRow(currentCount + 1));
    syncAddButton();
  };

  const photoTool = document.querySelector("[data-fourteen-photo-tool]");
  const photoToggle = document.querySelector("[data-fourteen-photo-toggle]");
  const ticketPhotoToggle = document.querySelector("[data-jump-ticket-photo]");
  const photoLaunchers = [photoToggle, ticketPhotoToggle].filter(Boolean);
  const setPhotoExpanded = open => {
    for (const launcher of photoLaunchers) launcher.setAttribute("aria-expanded", String(open));
  };
  for (const launcher of photoLaunchers) {
    launcher.addEventListener("click", () => {
      if (!photoTool || photoTool.open) return;
      photoTool.showModal();
      setPhotoExpanded(true);
    });
  }
  photoTool?.querySelector("[data-fourteen-photo-close]")?.addEventListener("click", () => photoTool.close());
  photoTool?.addEventListener("close", () => setPhotoExpanded(false));
  window.TecReferralPhoto?.bind({
    form, container: photoTool || form, isCurrentSeller,
    openLeads: () => {
      if (photoTool?.open) photoTool.close();
      openTicketFolder();
    },
    reviewSheets,
    readPhoto: image => apiRequest("/api/coach/program-4-in-14/photo", {
      method:"POST", body:{photo:image, accountId}, timeoutMs:110000
    }),
    exportTickets: sheet => {
      if (!isCurrentSeller() || sheet.documentType !== "tickets") {
        return {exported:false, message:"Vuelve a abrir la lectura desde tu cuenta."};
      }
      sheetTools.download(sheet);
      return {exported:true};
    },
    createRequestId: () => createTecOfflineId("ticket"),
    saveTickets: visiting ? null : async (sheet, requestId) => {
      if (!isCurrentSeller() || sheet.documentType !== "tickets") throw new Error("Vuelve a abrir la lectura desde tu cuenta.");
      const receipt = await apiRequest("/api/coach/leads/from-tickets", {
        method: "POST", requestId, timeoutMs: 45000,
        body: { accountId, requestId, reviewed: true, referrals: sheet.referrals }
      });
      if (isCurrentSeller()) loadLeads().catch(() => null);
      return receipt;
    },
    apply: sheet => {
      if (!isCoachWorkspaceAvailable(document.querySelector('[data-coach-workspace-tab="cierre"]'))) {
        return { applied: false, message: "Abre el espacio de Cierre de tu cuenta para pasar estos referidos a la hoja." };
      }
      const result = sheetTools.applyPhoto(form, sheet, FOURTEEN_SHEET_MAX_REFERRALS, appendReferralRow);
      if (result.applied) {
        if (photoTool?.open) photoTool.close();
        setCoachWorkspaceTab("cierre");
        syncToggle(true);
        const firstField = form.querySelector("input:not([type=hidden])");
        (firstField || toggle).focus({ preventScroll: true });
        form.scrollIntoView({ block: "start", behavior: "smooth" });
      }
      return result;
    }
  });
  const exportSheet = (sheet, target) => {
    if (!isCurrentSeller()) return setMessage(target, "Vuelve a abrir la hoja desde tu cuenta.", "error");
    sheetTools.download(sheet);
    setMessage(target, "CSV preparado. La descarga contiene solo los referidos de esta hoja.", "success");
  };
  form.querySelector("[data-fourteen-csv]")?.addEventListener("click", () => {
    const sheet = sheetTools.readForm(form);
    const problem = sheetTools.review(sheet);
    if (problem) return setMessage(feedbackNode, problem, "error");
    exportSheet(sheet, feedbackNode);
  });
  const sheetsButton = form.querySelector("[data-fourteen-sheets]");
  if (sheetsButton && reviewSheets) {
    sheetsButton.hidden = false;
    sheetsButton.addEventListener("click", () => reviewSheets(sheetTools.readForm(form)));
  }

  const rebuildForm = ({ clearFeedback = true, resetFields = false } = {}) => {
    if (resetFields) {
      form.reset();
    }
    referralsRoot.innerHTML = "";
    for (let index = 0; index < FOURTEEN_SHEET_DEFAULT_REFERRALS; index += 1) {
      appendReferralRow();
    }
    if (clearFeedback) {
      clearMessage(feedbackNode);
    }
    syncFourteenDateRange(form, { forceToday: true });
    showExistingPhones();
  };

  const setInstantFeedback = (message = "", state = "info") => {
    if (!instantFeedback) {
      return;
    }

    if (!message) {
      clearMessage(instantFeedback);
      return;
    }

    setMessage(instantFeedback, message, state);
  };

  const renderSavedList = () => {
    if (!savedWrap || !savedSummary || !savedList) {
      return;
    }

    savedWrap.hidden = false;

    if (!state.savedSheets.length) {
      savedSummary.textContent = "Aqui aparecera tu hoja mas reciente para retomar cita instantanea.";
      savedList.innerHTML = '<div class="health-survey-folder-empty">Aun no hay hojas 4 en 14 guardadas.</div>';

      if (savedNote) {
        savedNote.textContent = "Cuando guardes una hoja, podras volver a abrirla desde aqui.";
      }
      return;
    }

    const latestSheet = state.savedSheets[0];
    savedSummary.textContent = `Ultima hoja: ${latestSheet.hostName || "Casa sin nombre"} · ${formatDateTime(
      latestSheet.updatedAt || latestSheet.createdAt
    )} · ${latestSheet.referralCount || latestSheet.referrals?.length || 0} referido(s).`;

    savedList.innerHTML = state.savedSheets
      .map((sheet, index) => {
        const chips = [
          sheet.hostPhone ? `<span class="health-survey-folder-chip">${escapeHtml(formatLeadPhone(sheet.hostPhone))}</span>` : "",
          sheet.giftSelected ? `<span class="health-survey-folder-chip">${escapeHtml(sheet.giftSelected)}</span>` : "",
          `<span class="health-survey-folder-chip">${escapeHtml(
            `${sheet.referralCount || sheet.referrals?.length || 0} referido(s)`
          )}</span>`,
          sheet.representativeName
            ? `<span class="health-survey-folder-chip">${escapeHtml(sheet.representativeName)}</span>`
            : ""
        ]
          .filter(Boolean)
          .join("");

        const isCurrent = activeSheet?.id === sheet.id;

        return `
          <article class="fourteen-saved-item ${isCurrent ? "is-current" : ""}" data-fourteen-saved-id="${escapeHtml(sheet.id)}">
            <div class="health-survey-folder-head">
              <div>
                <strong>${escapeHtml(sheet.hostName || "Casa sin nombre")}</strong>
                <span>${escapeHtml(formatDateTime(sheet.updatedAt || sheet.createdAt))}</span>
              </div>
              <span class="lead-status-badge">${index === 0 ? "Ultima hoja" : isCurrent ? "Hoja activa" : "Guardada"}</span>
            </div>
            <p class="health-survey-folder-copy">${escapeHtml(sheet.summary || "Sin resumen todavia.")}</p>
            <div class="health-survey-folder-meta">${chips}</div>
            <div class="health-survey-folder-actions">
              <button type="button" class="secondary-button" data-fourteen-saved-open>
                ${isCurrent ? "Trabajando esta" : "Abrir hoja"}
              </button>
              <button type="button" class="nav-button" data-fourteen-saved-csv>Descargar CSV</button>
              ${reviewSheets ? '<button type="button" class="nav-button" data-fourteen-saved-sheets>Revisar en Google Sheets</button>' : ""}
            </div>
          </article>
        `;
      })
      .join("");

    if (savedNote) {
      savedNote.textContent = "Elige la referencia que vas a trabajar para recibir apoyo mas preciso en la llamada.";
    }
  };

  const resetInstantSelection = ({ keepContext = false } = {}) => {
    activeReferralIndex = -1;

    if (instantDetail) {
      instantDetail.hidden = true;
    }

    if (instantNotes) {
      instantNotes.value = "";
    }

    if (instantAppointment) {
      instantAppointment.value = "";
    }

    if (!keepContext) {
      setActiveCoachProgram414Context(null);
    }

    setInstantFeedback("", "info");
  };
  window.addEventListener("coach:new-client", () => { photo?.reset(); activeSheet = null; resetInstantSelection(); rebuildForm({ resetFields: false }); renderSavedList(); });

  const activateSavedSheet = (sheet, options = {}) => {
    activeSheet = sheet?.id ? sheet : null;

    if (!activeSheet?.id) {
      renderSavedList();
      renderInstantZone(null);
      return;
    }

    const existingContext = getActiveCoachProgram414Context();
    const shouldKeepContext =
      options.preserveContextIfSameSheet !== false &&
      existingContext?.sheetId === activeSheet.id &&
      Number.isInteger(existingContext?.referralIndex) &&
      Boolean(activeSheet.referrals?.[existingContext.referralIndex]);

    if (shouldKeepContext) {
      activeReferralIndex = existingContext.referralIndex;
    } else {
      resetInstantSelection({ keepContext: false });
    }

    renderSavedList();
    renderInstantZone(activeSheet);

    if (options.scrollToInstant && instantWrap && !instantWrap.hidden) {
      instantWrap.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  };

  const loadSavedSheets = async ({ focusLatest = false, focusSheetId = "", scrollToInstant = false } = {}) => {
    const data = await tecNativeCachedList(ownFourteenSheetsUrl(accountId));
    if (!isCurrentSeller()) return;
    state.savedSheets = Array.isArray(data.sheets) ? data.sheets : [];
    showExistingPhones();

    let sheetToActivate = null;

    if (focusSheetId) {
      sheetToActivate = state.savedSheets.find(item => item.id === focusSheetId) || null;
    }

    if (!sheetToActivate && focusLatest) {
      sheetToActivate = state.savedSheets[0] || null;
    }

    if (sheetToActivate) {
      activateSavedSheet(sheetToActivate, { scrollToInstant });
      return;
    }

    activeSheet = null;
    resetInstantSelection({ keepContext: false });
    renderSavedList();
    renderInstantZone(null);
  };

  const renderInstantSelection = () => {
    if (!instantDetail || !instantName || !instantPhone || !instantStatus || !instantHostScript || !instantRepScript || !instantFocus) {
      return;
    }

    const referral = activeSheet?.referrals?.[activeReferralIndex];

    if (!referral) {
      resetInstantSelection();
      return;
    }

    instantDetail.hidden = false;
    instantName.textContent = referral.fullName || "Referencia";
    instantPhone.textContent = referral.phone ? formatLeadPhone(referral.phone) : "Sin telefono";
    instantStatus.textContent = formatProgram414StatusLabel(referral.instantCallStatus || "seleccionado");
    instantHostScript.textContent = referral.scripts?.hostScript || "Sin guion todavia.";
    instantRepScript.textContent = referral.scripts?.repScript || "Sin guion todavia.";
    instantFocus.textContent = referral.scripts?.focus || "Cierra la cita, no el producto.";
    if (instantNotes) {
      instantNotes.value = referral.instantCallNotes || "";
    }
    if (instantAppointment) {
      instantAppointment.value = referral.appointmentDetails || "";
    }

    Array.from(instantList?.querySelectorAll("[data-fourteen-instant-pick]") || []).forEach(button => {
      button.classList.toggle("is-active", Number.parseInt(button.dataset.fourteenInstantPick || "-1", 10) === activeReferralIndex);
    });
  };

  const renderInstantZone = sheet => {
    activeSheet = sheet?.id ? sheet : null;

    if (!instantWrap || !instantSummary || !instantList) {
      return;
    }

    if (!activeSheet?.id || !Array.isArray(activeSheet.referrals) || !activeSheet.referrals.length) {
      instantWrap.hidden = true;
      instantList.innerHTML = "";
      resetInstantSelection();
      return;
    }

    instantWrap.hidden = false;
    instantSummary.textContent = `Anfitrion: ${activeSheet.hostName || "Sin nombre"}. Ahora pregunta: ¿a cual de estas personas le podemos llamar ahorita mismo?`;
    instantList.innerHTML = activeSheet.referrals
      .map(
        referral => `
          <button
            type="button"
            class="fourteen-instant-picker"
            data-fourteen-instant-pick="${referral.index}"
          >
            <strong>${escapeHtml(referral.fullName || "Sin nombre")}</strong>
            <span>${escapeHtml(referral.phone ? formatLeadPhone(referral.phone) : "Sin telefono")} · ${escapeHtml(
              formatProgram414StatusLabel(referral.instantCallStatus || "")
            )}${referral.notes ? ` · ${escapeHtml(referral.notes)}` : ""}</span>
          </button>
        `
      )
      .join("");

    Array.from(instantList.querySelectorAll("[data-fourteen-instant-pick]")).forEach(button => {
      button.addEventListener("click", async () => {
        const nextIndex = Number.parseInt(button.dataset.fourteenInstantPick || "-1", 10);

        if (!Number.isInteger(nextIndex) || nextIndex < 0 || !activeSheet?.id) {
          return;
        }

        try {
          const data = await apiRequest(
            `/api/coach/program-4-in-14/${encodeURIComponent(activeSheet.id)}/referrals/${nextIndex}/instant-call`,
            {
              method: "PATCH",
              body: {
                accountId,
                activate: true
              }
            }
          );

          activeSheet = data.sheet || activeSheet;
          activeReferralIndex = nextIndex;
          const context = buildCoachProgram414Context(activeSheet, nextIndex);
          setActiveCoachProgram414Context(context);
          renderInstantZone(activeSheet);
          renderInstantSelection();

          if (context) {
            registerCoachDemoEvent({
              id: "program_414_pick",
              label: "Se eligio referencia para cita instantanea",
              detail: `${context.referral.fullName || "Referencia"} desde 4 en 14.`
            });
            addCoachMessage(null, "assistant", buildCoachProgram414Reply(context));
          }
        } catch (error) {
          setInstantFeedback(error.message, "error");
        }
      });
    });

    const existingContext = getActiveCoachProgram414Context();
    const shouldUseStoredContext =
      existingContext?.sheetId === activeSheet.id &&
      Number.isInteger(existingContext?.referralIndex) &&
      Boolean(activeSheet.referrals?.[existingContext.referralIndex]);

    if (shouldUseStoredContext) {
      activeReferralIndex = existingContext.referralIndex;
    } else if (!activeSheet.referrals[activeReferralIndex]) {
      resetInstantSelection({ keepContext: false });
    }

    renderInstantSelection();
  };

  syncToggle(false);
  rebuildForm();
  renderSavedList();
  renderInstantZone(null);
  syncFourteenDateRange(form, { forceToday: true });

  const nativeOfflineForm = globalThis.window?.TecNativeOffline && user ? attachTecOfflineForm(form, {
    user, kind: "programa-4-en-14", contextFields: ["activeCrmRecordId"],
    collect: () => ({ ...Object.fromEntries(new FormData(form)), captureMode: "tec_sheet", activeCrmRecordId: getActiveCoachCrmContext()?.id || "",
      referrals: sheetTools.readForm(form).referrals }),
    beforeRestore: fields => {
      const count = Math.min(FOURTEEN_SHEET_MAX_REFERRALS, Math.max(0, ...Object.keys(fields).map(k => Number(k.match(/^referralName(\d+)$/)?.[1] || 0))));
      while (referralsRoot.querySelectorAll("[data-fourteen-referral-row]").length < count) appendReferralRow();
    },
    onRestore: () => { syncFourteenDateRange(form); showExistingPhones(); },
    onSynced: async data => {
      setMessage(feedbackNode, "Hoja 4 en 14 confirmada por el servidor.", "success");
      await loadSavedSheets({ focusSheetId: data.sheet?.id || "" });
      await loadLeads();
    }
  }) : null;

  form.querySelector('[data-fourteen-start-date]')?.addEventListener("change", () => {
    syncFourteenDateRange(form);
  });

  toggle.addEventListener("click", async () => {
    const willOpen = wrap.hidden;
    syncToggle(willOpen);

    if (!willOpen) {
      return;
    }

    try {
      await loadSavedSheets({ focusLatest: true });
    } catch (error) {
      savedWrap && (savedWrap.hidden = false);
      if (savedSummary) {
        savedSummary.textContent = "No pude cargar tus hojas guardadas en este momento.";
      }
      if (savedList) {
        savedList.innerHTML = '<div class="health-survey-folder-empty">No pude cargar tus hojas 4 en 14.</div>';
      }
      if (savedNote) {
        savedNote.textContent = error.message || "Intenta otra vez en un momento.";
      }
    }
  });

  addButton.addEventListener("click", () => {
    appendReferralRow();
  });

  savedRefresh?.addEventListener("click", async () => {
    setButtonLoading(savedRefresh, true, "Actualizando...");

    try {
      await loadSavedSheets({
        focusLatest: !activeSheet?.id,
        focusSheetId: activeSheet?.id || ""
      });
    } catch (error) {
      if (savedNote) {
        savedNote.textContent = error.message || "No pude refrescar tus hojas.";
      }
    } finally {
      setButtonLoading(savedRefresh, false);
    }
  });

  savedList?.addEventListener("click", event => {
    const openButton = event.target.closest("[data-fourteen-saved-open], [data-fourteen-saved-csv], [data-fourteen-saved-sheets]");

    if (!openButton) {
      return;
    }

    const card = openButton.closest("[data-fourteen-saved-id]");
    const sheetId = card?.dataset.fourteenSavedId || "";
    const sheet = state.savedSheets.find(item => item.id === sheetId);

    if (!sheet) {
      return;
    }

    if (openButton.hasAttribute("data-fourteen-saved-sheets")) return reviewSheets?.(sheet);
    if (openButton.hasAttribute("data-fourteen-saved-csv")) return exportSheet(sheet, savedNote);
    activateSavedSheet(sheet, { scrollToInstant: true });
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);

    const submitButton = form.querySelector('button[type="submit"]');
    const formData = new FormData(form);
    if (!isCurrentSeller()) return setMessage(feedbackNode, "Vuelve a abrir la hoja desde tu cuenta.", "error");
    const sheet = sheetTools.readForm(form);
    const problem = sheetTools.review(sheet);
    if (problem) return setMessage(feedbackNode, problem, "error");
    const referrals = sheet.referrals;
    const payload = {
      captureMode: "tec_sheet",
      activeCrmRecordId: getActiveCoachCrmContext()?.id || "",
      hostName: formData.get("hostName"),
      hostPhone: formData.get("hostPhone"),
      giftSelected: formData.get("giftSelected"),
      representativeName: formData.get("representativeName"),
      representativePhone: formData.get("representativePhone"),
      startDate: formData.get("startDate"),
      deadlineDate: formData.get("deadlineDate"),
      notes: formData.get("notes"),
      referrals
    };

    setButtonLoading(submitButton, true, "Guardando...");

    try {
      const data = nativeOfflineForm ? await nativeOfflineForm.submit() : await apiRequest("/api/coach/program-4-in-14", {
        method: "POST",
        body: { ...payload, accountId: String(user.id || user._id) },
        offlineQueue: true,
        offlineKind: "programa-4-en-14",
        offlineFallback: {
          savedReferralCount: referrals.length,
          duplicateCount: 0,
          delivery: { attempted: false, queued: true }
        }
      });

      if (data.offlineQueued) {
        setMessage(
          feedbackNode,
          `Hoja protegida en este telefono con ${referrals.length} referido(s). TEC la enviara cuando vuelva el internet.`,
          "success"
        );
        if (!data.preserveDraft) {
          skipNextResetFeedback = true;
          rebuildForm({ clearFeedback: false, resetFields: true });
        }
        window.dispatchEvent(new CustomEvent("tec:offline-status"));
        return;
      }

      const duplicateCopy = data.duplicateCount
        ? ` ${data.duplicateCount} ya aparecían entre tus referidos.`
        : "";
      const deliveryCopy = data.delivery?.queued
        ? " Tambien voy mandando la hoja a tu destino."
        : data.delivery?.attempted
          ? " Ya intente mandarla a tu destino."
          : "";

      setMessage(
        feedbackNode,
        `Hoja guardada en tu carpeta con ${data.savedReferralCount ?? data.sheet?.referrals?.length ?? referrals.length} referido(s).${duplicateCopy}${deliveryCopy}`,
        "success"
      );
      await loadSavedSheets({
        focusSheetId: data.sheet?.id || "",
        scrollToInstant: true
      });
      window.dispatchEvent(new CustomEvent("coach-crm-refresh-request"));
      window.dispatchEvent(new CustomEvent("coach-agenda-refresh-request"));
      skipNextResetFeedback = true;
      rebuildForm({ clearFeedback: false, resetFields: true });
      await loadLeads();
      syncFolderToggle(true);
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  form.addEventListener("reset", () => {
    window.requestAnimationFrame(() => {
      if (skipNextResetFeedback) {
        skipNextResetFeedback = false;
        rebuildForm({ clearFeedback: false, resetFields: false });
        return;
      }

      rebuildForm({ clearFeedback: true, resetFields: false });
    });
  });

  instantResultButtons.forEach(button => {
    button.addEventListener("click", async () => {
      if (!activeSheet?.id || activeReferralIndex < 0) {
        setInstantFeedback("Primero elige a quien le van a marcar ahorita.", "error");
        return;
      }

      const nextStatus = String(button.dataset.fourteenInstantResult || "").trim();
      setButtonLoading(button, true, "Guardando...");

      try {
        const data = await apiRequest(
          `/api/coach/program-4-in-14/${encodeURIComponent(activeSheet.id)}/referrals/${activeReferralIndex}/instant-call`,
          {
            method: "PATCH",
            body: {
              accountId,
              instantCallStatus: nextStatus,
              instantCallNotes: instantNotes?.value || "",
              appointmentDetails: instantAppointment?.value || ""
            }
          }
        );

        activeSheet = data.sheet || activeSheet;
        const context = buildCoachProgram414Context(activeSheet, activeReferralIndex);
        setActiveCoachProgram414Context(context);
        renderInstantZone(activeSheet);
        renderInstantSelection();
        await loadLeads();
        window.dispatchEvent(new CustomEvent("coach-crm-refresh-request"));
        window.dispatchEvent(new CustomEvent("coach-agenda-refresh-request"));
        registerCoachDemoEvent({
          id: "program_414_result",
          label: "Se guardo resultado de cita instantanea",
          detail: `${formatProgram414StatusLabel(nextStatus)} con ${context?.referral?.fullName || "la referencia"}.`
        });

        setInstantFeedback(`Resultado guardado: ${formatProgram414StatusLabel(nextStatus)}.`, "success");
      } catch (error) {
        setInstantFeedback(error.message, "error");
      } finally {
        setButtonLoading(button, false);
      }
    });
  });
}

function initHealthSurveyTool(user) {
  const formWrap = document.querySelector("[data-health-survey-wrap]");
  const formToggle = document.querySelector("[data-health-survey-toggle]");
  const form = document.querySelector("[data-health-survey-form]");
  const feedbackNode = document.querySelector("[data-health-survey-feedback]");
  const saveButton = document.querySelector("[data-health-survey-save]");
  const chatMessages = document.querySelector("[data-coach-chat-messages]");
  const folderWrap = document.querySelector("[data-health-survey-folder-wrap]");
  const folderToggle = document.querySelector("[data-health-survey-folder-toggle]");
  const folderList = document.querySelector("[data-health-survey-folder-list]");
  const folderNote = document.querySelector("[data-health-survey-folder-note]");
  const totalNode = document.querySelector("[data-health-survey-total]");
  const healthNode = document.querySelector("[data-health-survey-health]");
  const waterNode = document.querySelector("[data-health-survey-water]");
  const creditNode = document.querySelector("[data-health-survey-credit]");

  if (!formWrap || !formToggle || !form || !folderWrap || !folderToggle || !folderList) {
    return;
  }

  const state = {
    surveys: []
  };

  const activateSurvey = (survey, options = {}) => {
    const context = buildCoachHealthSurveyContext(survey);

    if (!context) {
      return;
    }

    setActiveCoachHealthSurveyContext(context);

    registerCoachDemoEvent({
      id: "health_survey_active",
      label: options.announce ? "Se guardo encuesta de salud" : "Se activo encuesta de salud",
      detail: `${context.fullName || "Casa activa"}${context.salesAnalysis?.recommendedClose ? ` · ${context.salesAnalysis.recommendedClose}` : ""}.`
    });

    if (options.announce && context.salesAnalysis?.coachReply) {
      addCoachMessage(chatMessages, "assistant", context.salesAnalysis.coachReply);
    }
  };

  const syncFormToggle = open => {
    formWrap.hidden = !open;
    formToggle.setAttribute("aria-expanded", open ? "true" : "false");
    formToggle.textContent = open ? "Cerrar encuesta" : "Abrir encuesta";
  };

  const syncFolderToggle = open => {
    folderWrap.hidden = !open;
    folderToggle.setAttribute("aria-expanded", open ? "true" : "false");
    folderToggle.textContent = open ? "Cerrar carpeta" : "Abrir carpeta";
  };

  const resetFormState = () => {
    form.reset();
    setNamedFieldValue(form, "surveyId", "");
    setCheckedValues(form, "cookingMaterials", []);
    setCheckedValues(form, "familyConditions", []);
    clearMessage(feedbackNode);
  };

  const fillForm = survey => {
    form.reset();
    setNamedFieldValue(form, "surveyId", survey?.id || "");
    setNamedFieldValue(form, "fullName", survey?.fullName || "");
    setNamedFieldValue(form, "phone", survey?.phone || "");
    setNamedFieldValue(form, "secondName", survey?.secondName || "");
    setNamedFieldValue(form, "workingStatus", survey?.workingStatus || "");
    setNamedFieldValue(form, "heardRoyal", survey?.heardRoyal || "");
    setNamedFieldValue(form, "familyPriority", survey?.familyPriority || "");
    setNamedFieldValue(form, "qualityReason", survey?.qualityReason || "");
    setNamedFieldValue(form, "productLikingScore", survey?.productLikingScore || "");
    setNamedFieldValue(form, "cooksForCount", survey?.cooksForCount || "");
    setNamedFieldValue(form, "foodSpendWeekly", survey?.foodSpendWeekly || "");
    setNamedFieldValue(form, "mealPrepTime", survey?.mealPrepTime || "");
    setCheckedValues(form, "cookingMaterials", survey?.cookingMaterials || []);
    setCheckedValues(form, "familyConditions", survey?.familyConditions || []);
    setNamedFieldValue(form, "lowFatHealthy", survey?.lowFatHealthy || "");
    setNamedFieldValue(form, "lowFatHealthyReason", survey?.lowFatHealthyReason || "");
    setNamedFieldValue(form, "cookwareAffects", survey?.cookwareAffects || "");
    setNamedFieldValue(form, "cookwareAffectsReason", survey?.cookwareAffectsReason || "");
    setNamedFieldValue(form, "qualityInterest", survey?.qualityInterest || "");
    setNamedFieldValue(form, "qualityInterestReason", survey?.qualityInterestReason || "");
    setNamedFieldValue(form, "drinkingWaterType", survey?.drinkingWaterType || "");
    setNamedFieldValue(form, "cookingWaterType", survey?.cookingWaterType || "");
    setNamedFieldValue(form, "tapWaterConcern", survey?.tapWaterConcern || "");
    setNamedFieldValue(form, "waterSpendWeekly", survey?.waterSpendWeekly || "");
    setNamedFieldValue(form, "likesNaturalJuices", survey?.likesNaturalJuices || "");
    setNamedFieldValue(form, "juiceFrequency", survey?.juiceFrequency || "");
    setNamedFieldValue(form, "creditProblems", survey?.creditProblems || "");
    setNamedFieldValue(form, "creditImproveInterest", survey?.creditImproveInterest || "");
    setNamedFieldValue(form, "familyHealthInvestment", survey?.familyHealthInvestment || "");
    setNamedFieldValue(form, "weeklyBudget", survey?.weeklyBudget || "");
    setNamedFieldValue(form, "monthlyBudget", survey?.monthlyBudget || "");
    setNamedFieldValue(form, "topProduct1", survey?.topProducts?.[0] || "");
    setNamedFieldValue(form, "topProduct2", survey?.topProducts?.[1] || "");
    setNamedFieldValue(form, "topProduct3", survey?.topProducts?.[2] || "");
    form.refreshProductPicker?.();
    clearMessage(feedbackNode);
  };

  const collectPayload = () => {
    const formData = new FormData(form);
    const topProducts = [formData.get("topProduct1"), formData.get("topProduct2"), formData.get("topProduct3")]
      .map(item => String(item || "").trim())
      .filter(Boolean);

    return {
      visitId: form.dataset.tecVisitId || getTecVisitId(),
      surveyId: formData.get("surveyId"),
      activeCrmRecordId: getActiveCoachCrmContext()?.id || "",
      fullName: formData.get("fullName"),
      phone: formData.get("phone"),
      secondName: formData.get("secondName"),
      workingStatus: formData.get("workingStatus"),
      heardRoyal: formData.get("heardRoyal"),
      familyPriority: formData.get("familyPriority"),
      qualityReason: formData.get("qualityReason"),
      productLikingScore: formData.get("productLikingScore"),
      cooksForCount: formData.get("cooksForCount"),
      foodSpendWeekly: formData.get("foodSpendWeekly"),
      mealPrepTime: formData.get("mealPrepTime"),
      cookingMaterials: getCheckedValues(form, "cookingMaterials"),
      familyConditions: getCheckedValues(form, "familyConditions"),
      lowFatHealthy: formData.get("lowFatHealthy"),
      lowFatHealthyReason: formData.get("lowFatHealthyReason"),
      cookwareAffects: formData.get("cookwareAffects"),
      cookwareAffectsReason: formData.get("cookwareAffectsReason"),
      qualityInterest: formData.get("qualityInterest"),
      qualityInterestReason: formData.get("qualityInterestReason"),
      drinkingWaterType: formData.get("drinkingWaterType"),
      cookingWaterType: formData.get("cookingWaterType"),
      tapWaterConcern: formData.get("tapWaterConcern"),
      waterSpendWeekly: formData.get("waterSpendWeekly"),
      likesNaturalJuices: formData.get("likesNaturalJuices"),
      juiceFrequency: formData.get("juiceFrequency"),
      creditProblems: formData.get("creditProblems"),
      creditImproveInterest: formData.get("creditImproveInterest"),
      familyHealthInvestment: formData.get("familyHealthInvestment"),
      weeklyBudget: formData.get("weeklyBudget"),
      monthlyBudget: formData.get("monthlyBudget"),
      topProducts
    };
  };

  const renderFolderSummary = () => {
    if (totalNode) {
      totalNode.textContent = String(state.surveys.length);
    }

    if (healthNode) {
      healthNode.textContent = String(state.surveys.filter(item => item.familyPriority === "Salud").length);
    }

    if (waterNode) {
      waterNode.textContent = String(state.surveys.filter(item => item.tapWaterConcern === "Si").length);
    }

    if (creditNode) {
      creditNode.textContent = String(state.surveys.filter(item => item.creditImproveInterest === "Si").length);
    }
  };

  const renderFolderList = () => {
    folderList.innerHTML = "";
    renderFolderSummary();

    if (!state.surveys.length) {
      folderList.innerHTML = '<div class="health-survey-folder-empty">Aun no hay encuestas guardadas.</div>';
      if (folderNote) {
        folderNote.textContent = "Aqui apareceran las encuestas que vayas guardando.";
      }
      return;
    }

    const fragment = document.createDocumentFragment();

    state.surveys.forEach(survey => {
      const card = document.createElement("article");
      card.className = "health-survey-folder-item";
      card.dataset.healthSurveyId = survey.id;

      const chips = [
        survey.phone ? `<span class="health-survey-folder-chip">${escapeHtml(formatLeadPhone(survey.phone))}</span>` : "",
        survey.familyPriority ? `<span class="health-survey-folder-chip">${escapeHtml(survey.familyPriority)}</span>` : "",
        survey.weeklyBudget ? `<span class="health-survey-folder-chip">Semanal ${escapeHtml(survey.weeklyBudget)}</span>` : "",
        survey.monthlyBudget ? `<span class="health-survey-folder-chip">Mensual ${escapeHtml(survey.monthlyBudget)}</span>` : "",
        ...(Array.isArray(survey.topProducts) ? survey.topProducts.slice(0, 3).map(item => `<span class="health-survey-folder-chip">${escapeHtml(item)}</span>`) : [])
      ]
        .filter(Boolean)
        .join("");

      card.innerHTML = `
        <div class="health-survey-folder-head">
          <div>
            <strong>${escapeHtml(survey.fullName || "Casa sin nombre")}</strong>
            <span>${escapeHtml(formatDateTime(survey.updatedAt || survey.createdAt))}</span>
          </div>
          <span class="lead-status-badge">Encuesta guardada</span>
        </div>
        <p class="health-survey-folder-copy">${escapeHtml(survey.summary || "Sin resumen todavia.")}</p>
        <div class="health-survey-folder-meta">${chips}</div>
        <div class="health-survey-folder-actions">
          <button type="button" class="secondary-button" data-health-survey-open>Abrir encuesta</button>
        </div>
      `;

      fragment.appendChild(card);
    });

    folderList.appendChild(fragment);

    if (folderNote) {
      folderNote.textContent = `${state.surveys.length} encuesta(s) listas para consultar.`;
    }
  };

  const loadSurveys = async () => {
    const data = await tecNativeCachedList("/api/coach/health-surveys");
    state.surveys = Array.isArray(data.surveys) ? data.surveys : [];

    const currentContext = getActiveCoachHealthSurveyContext();

    if (currentContext?.id) {
      const refreshedSurvey = state.surveys.find(item => item.id === currentContext.id);

      if (refreshedSurvey) {
        setActiveCoachHealthSurveyContext(buildCoachHealthSurveyContext(refreshedSurvey));
      }
    }

    renderFolderList();
  };

  const offlineForm = attachTecOfflineForm(form, { user, kind: "health-survey", collect: collectPayload,
    contextFields: ["activeCrmRecordId", "visitId"], onRestore: () => { syncFormToggle(true); form.refreshProductPicker?.(); },
    onSynced: async (data, body) => {
      if (body.visitId === form.dataset.tecVisitId && !offlineForm.hasDraft() && !form.elements.namedItem("fullName")?.value &&
          String(getActiveCoachCrmContext()?.id || "") === String(body.activeCrmRecordId || "") && data.survey) {
        activateSurvey(data.survey, { announce: true });
        fillForm(data.survey);
      }
      await loadSurveys().catch(() => null);
    }
  });
  form.showClosedSurvey = survey => {
    activateSurvey(survey);
    fillForm(survey);
    loadSurveys().catch(() => null);
  };
  form.openDemoSurvey = async id => {
    await offlineForm.ready;
    if (offlineForm.hasDraft() && String(form.elements.namedItem("surveyId")?.value || "") !== id) {
      throw new Error("Termina la encuesta que tienes abierta para conservar ese borrador.");
    }
    if (!offlineForm.hasDraft()) {
      const data = await apiRequest(`/api/coach/health-surveys/${encodeURIComponent(id)}`);
      if (offlineForm.hasDraft()) throw new Error("La encuesta abierta cambió. Vuelve a intentarlo cuando termines el borrador.");
      form.showClosedSurvey(data.survey);
    }
    setCoachWorkspaceTab("cierre");
    setCoachDemoStageId("encuesta_salud");
    syncFormToggle(true);
    form.scrollIntoView({ behavior: "smooth", block: "start" });
  };

  syncFormToggle(false);
  syncFolderToggle(false);

  formToggle.addEventListener("click", () => {
    syncFormToggle(formWrap.hidden);
  });

  folderToggle.addEventListener("click", async () => {
    const willOpen = folderWrap.hidden;
    syncFolderToggle(willOpen);

    if (willOpen) {
      await loadSurveys().catch(() => {
        if (folderNote) {
          folderNote.textContent = "No pude cargar tu carpeta de encuestas.";
        }
      });
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(saveButton, true, "Guardando...");

    try {
      const payload = collectPayload();
      if (!String(payload.fullName || "").trim() || normalizeLeadPhone(payload.phone).length !== 10) {
        throw new Error("Escribe el nombre y un teléfono de 10 dígitos antes de guardar.");
      }
      const data = await offlineForm.submit();
      if (!data.preserveDraft) resetFormState();
      setMessage(feedbackNode, "Copia local guardada. El estado de envío y cualquier error aparecen debajo del formulario.", "success");
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(saveButton, false);
    }
  });

  form.querySelector('[type="reset"]')?.addEventListener("click", () => setNamedFieldValue(form, "surveyId", ""));

  folderList.addEventListener("click", event => {
    const openButton = event.target.closest("[data-health-survey-open]");

    if (!openButton) {
      return;
    }

    const card = openButton.closest("[data-health-survey-id]");
    const surveyId = card?.dataset.healthSurveyId || "";
    const survey = state.surveys.find(item => item.id === surveyId);

    if (!survey) {
      return;
    }

    setCoachWorkspaceTab("cierre");
    fillForm(survey);
    activateSurvey(survey);
    syncFormToggle(true);
    form.scrollIntoView({ behavior: "smooth", block: "start" });
  });
}

function initRecruitmentTool(user) {
  const formControllers = Array.from(document.querySelectorAll("[data-recruitment-root]"))
    .map(root => ({
      root,
      wrap: root.querySelector("[data-recruitment-wrap]"),
      toggle: root.querySelector("[data-recruitment-toggle]"),
      form: root.querySelector("[data-recruitment-form]"),
      feedbackNode: root.querySelector("[data-recruitment-feedback]"),
      saveButton: root.querySelector("[data-recruitment-save]")
    }))
    .filter(controller => controller.wrap && controller.toggle && controller.form && controller.feedbackNode);
  const folderWrap = document.querySelector("[data-recruitment-folder-wrap]");
  const folderToggle = document.querySelector("[data-recruitment-folder-toggle]");
  const folderList = document.querySelector("[data-recruitment-folder-list]");
  const folderNote = document.querySelector("[data-recruitment-folder-note]");
  const totalNode = document.querySelector("[data-recruitment-total]");
  const fullTimeNode = document.querySelector("[data-recruitment-full-time]");
  const drivingNode = document.querySelector("[data-recruitment-driving]");
  const salesNode = document.querySelector("[data-recruitment-sales]");

  if (!formControllers.length) {
    return;
  }

  const folderReady = Boolean(folderWrap && folderToggle && folderList);
  const state = {
    applications: []
  };

  const syncFormToggle = (controller, open) => {
    controller.wrap.hidden = !open;
    controller.toggle.setAttribute("aria-expanded", open ? "true" : "false");
    controller.toggle.textContent = open ? "Cerrar aplicacion" : "Abrir aplicacion";
  };

  const syncFolderToggle = open => {
    if (!folderReady) {
      return;
    }

    folderWrap.hidden = !open;
    folderToggle.setAttribute("aria-expanded", open ? "true" : "false");
    folderToggle.textContent = open ? "Cerrar carpeta" : "Abrir carpeta";
  };

  const resetControllerForm = controller => {
    controller.form.reset();
    setNamedFieldValue(controller.form, "applicationId", "");
    clearMessage(controller.feedbackNode);
  };

  const fillAllForms = application => {
    formControllers.forEach(controller => {
      controller.form.reset();
      setNamedFieldValue(controller.form, "applicationId", application?.id || "");
      setNamedFieldValue(controller.form, "fullName", application?.fullName || "");
      setNamedFieldValue(controller.form, "phone", application?.phone || "");
      setNamedFieldValue(controller.form, "email", application?.email || "");
      setNamedFieldValue(controller.form, "drives", application?.drives || "");
      setNamedFieldValue(controller.form, "hasCar", application?.hasCar || "");
      setNamedFieldValue(controller.form, "customerServiceExperience", application?.customerServiceExperience || "");
      setNamedFieldValue(controller.form, "workPreference", application?.workPreference || "");
      setNamedFieldValue(controller.form, "salesExperience", application?.salesExperience || "");
      setNamedFieldValue(controller.form, "about", application?.about || "");
      clearMessage(controller.feedbackNode);
    });
  };

  const collectPayload = form => {
    const formData = new FormData(form);

    return {
      applicationId: formData.get("applicationId"),
      fullName: formData.get("fullName"),
      phone: formData.get("phone"),
      email: formData.get("email"),
      drives: formData.get("drives"),
      hasCar: formData.get("hasCar"),
      customerServiceExperience: formData.get("customerServiceExperience"),
      workPreference: formData.get("workPreference"),
      salesExperience: formData.get("salesExperience"),
      about: formData.get("about")
    };
  };

  const getPreferredController = () => {
    const currentWorkspace = window.sessionStorage.getItem(COACH_WORKSPACE_TAB_KEY) || "cierre";
    const workspaceMatch = formControllers.find(controller => {
      const section = controller.root.dataset.coachWorkspaceSection || controller.root.closest("[data-coach-workspace-section]")?.dataset.coachWorkspaceSection || "";
      return section === currentWorkspace;
    });

    return workspaceMatch || formControllers[0];
  };

  const renderSummary = () => {
    if (totalNode) {
      totalNode.textContent = String(state.applications.length);
    }

    if (fullTimeNode) {
      fullTimeNode.textContent = String(
        state.applications.filter(item => item.workPreference === "Tiempo completo").length
      );
    }

    if (drivingNode) {
      drivingNode.textContent = String(state.applications.filter(item => item.drives === "Si").length);
    }

    if (salesNode) {
      salesNode.textContent = String(state.applications.filter(item => item.salesExperience === "Si").length);
    }
  };

  const renderList = () => {
    if (!folderReady) {
      return;
    }

    folderList.innerHTML = "";
    renderSummary();

    if (!state.applications.length) {
      folderList.innerHTML = '<div class="recruitment-folder-empty">Aun no hay aplicaciones guardadas.</div>';
      if (folderNote) {
        folderNote.textContent = "Aqui apareceran las aplicaciones de trabajo que vayas guardando.";
      }
      return;
    }

    const fragment = document.createDocumentFragment();

    state.applications.forEach(application => {
      const card = document.createElement("article");
      card.className = "recruitment-folder-item";
      card.dataset.recruitmentId = application.id;

      const chips = [
        application.phone ? `<span class="recruitment-folder-chip">${escapeHtml(formatLeadPhone(application.phone))}</span>` : "",
        application.email ? `<span class="recruitment-folder-chip">${escapeHtml(application.email)}</span>` : "",
        application.workPreference ? `<span class="recruitment-folder-chip">${escapeHtml(application.workPreference)}</span>` : "",
        application.drives ? `<span class="recruitment-folder-chip">Maneja: ${escapeHtml(application.drives)}</span>` : "",
        application.hasCar ? `<span class="recruitment-folder-chip">Auto: ${escapeHtml(application.hasCar)}</span>` : "",
        application.salesExperience ? `<span class="recruitment-folder-chip">Ventas: ${escapeHtml(application.salesExperience)}</span>` : ""
      ]
        .filter(Boolean)
        .join("");

      card.innerHTML = `
        <div class="recruitment-folder-head">
          <div>
            <strong>${escapeHtml(application.fullName || "Candidato sin nombre")}</strong>
            <span>${escapeHtml(formatDateTime(application.updatedAt || application.createdAt))}</span>
          </div>
          <span class="lead-status-badge">Aplicacion guardada</span>
        </div>
        <p class="recruitment-folder-copy">${escapeHtml(application.summary || "Sin resumen todavia.")}</p>
        <div class="recruitment-folder-meta">${chips}</div>
        <div class="recruitment-folder-actions">
          <button type="button" class="secondary-button" data-recruitment-open>Abrir aplicacion</button>
        </div>
      `;

      fragment.appendChild(card);
    });

    folderList.appendChild(fragment);

    if (folderNote) {
      folderNote.textContent = `${state.applications.length} aplicacion(es) listas para revisar.`;
    }
  };

  const loadApplications = async () => {
    const data = await apiRequest("/api/coach/recruitment-applications");
    state.applications = Array.isArray(data.applications) ? data.applications : [];
    renderList();
  };

  formControllers.forEach(controller => {
    syncFormToggle(controller, false);
  });
  syncFolderToggle(false);

  formControllers.forEach((controller, index) => {
    controller.offlineForm = attachTecOfflineForm(controller.form, { user, kind: "recruitment", slot: String(index),
      collect: () => collectPayload(controller.form), onRestore: () => syncFormToggle(controller, true),
      onSynced: () => loadApplications().catch(() => null) });
    controller.toggle.addEventListener("click", () => {
      syncFormToggle(controller, controller.wrap.hidden);
    });

    controller.form.addEventListener("submit", async event => {
      event.preventDefault();
      clearMessage(controller.feedbackNode);
      setButtonLoading(controller.saveButton, true, "Guardando...");

      try {
        const payload = collectPayload(controller.form);
        if (!String(payload.fullName || "").trim() || (!payload.phone && !payload.email)) throw new Error("Escribe el nombre y un teléfono o correo.");
        if (payload.phone && normalizeLeadPhone(payload.phone).length !== 10) throw new Error("Revisa el teléfono: debe tener 10 dígitos.");
        const data = await controller.offlineForm.submit();
        if (!data.preserveDraft) resetControllerForm(controller);
        setMessage(controller.feedbackNode, "Copia local guardada. El envío al servidor y a tu destino requiere conexión; revisa el estado de abajo.", "success");
      } catch (error) {
        setMessage(controller.feedbackNode, error.message, "error");
      } finally {
        setButtonLoading(controller.saveButton, false);
      }
    });

    controller.form.querySelector('[type="reset"]')?.addEventListener("click", () => setNamedFieldValue(controller.form, "applicationId", ""));
  });

  folderToggle?.addEventListener("click", async () => {
    const willOpen = folderWrap.hidden;
    syncFolderToggle(willOpen);

    if (willOpen) {
      await loadApplications().catch(() => {
        if (folderNote) {
          folderNote.textContent = "No pude cargar tu carpeta de aplicaciones.";
        }
      });
    }
  });

  folderList?.addEventListener("click", event => {
    const openButton = event.target.closest("[data-recruitment-open]");

    if (!openButton) {
      return;
    }

    const card = openButton.closest("[data-recruitment-id]");
    const applicationId = card?.dataset.recruitmentId || "";
    const application = state.applications.find(item => item.id === applicationId);

    if (!application) {
      return;
    }

    fillAllForms(application);

    const preferredController = getPreferredController();
    syncFormToggle(preferredController, true);
    preferredController.form.scrollIntoView({ behavior: "smooth", block: "start" });
  });
}

function initCoachPrivateResources() {
  const slotIds = ["catalogo_privado", "lista_precios_privada"];

  const getNodes = slotId => ({
    status: document.querySelector(`[data-private-resource-status="${slotId}"]`),
    toggle: document.querySelector(`[data-private-resource-toggle="${slotId}"]`),
    open: document.querySelector(`[data-private-resource-open="${slotId}"]`),
    remove: document.querySelector(`[data-private-resource-delete="${slotId}"]`),
    form: document.querySelector(`[data-private-resource-form="${slotId}"]`),
    file: document.querySelector(`[data-private-resource-file="${slotId}"]`),
    pin: document.querySelector(`[data-private-resource-pin="${slotId}"]`),
    save: document.querySelector(`[data-private-resource-save="${slotId}"]`),
    feedback: document.querySelector(`[data-private-resource-feedback="${slotId}"]`)
  });

  if (!slotIds.some(slotId => getNodes(slotId).status)) {
    return;
  }

  const state = {
    resources: {}
  };

  const syncFormVisibility = (slotId, open) => {
    const { form, toggle } = getNodes(slotId);

    if (!form || !toggle) {
      return;
    }

    form.hidden = !open;
    toggle.setAttribute("aria-expanded", open ? "true" : "false");

    const hasFile = Boolean(state.resources?.[slotId]?.hasFile);
    toggle.textContent = open ? "Cerrar carga" : hasFile ? "Reemplazar archivo" : "Subir archivo";
  };

  const renderSlot = slotId => {
    const nodes = getNodes(slotId);
    const resource = state.resources?.[slotId] || {};
    const defaultCopy =
      slotId === "catalogo_privado"
        ? "Aun no has subido tu catalogo privado."
        : "Aun no has subido tu lista de precios privada.";

    if (nodes.status) {
      nodes.status.textContent = resource.hasFile
        ? `${resource.fileName || "archivo-privado.pdf"} guardado ${formatDateTime(resource.uploadedAt)}. ${slotId === "catalogo_privado" ? "Disponible en tu cuenta." : "Protegido con PIN."}`
        : defaultCopy;
    }

    if (nodes.open) {
      nodes.open.disabled = !resource.hasFile;
    }

    if (nodes.remove) {
      nodes.remove.disabled = !resource.hasFile;
    }

    syncFormVisibility(slotId, !nodes.form?.hidden);
  };

  const loadResources = async () => {
    const data = await apiRequest("/api/coach/private-resources");
    state.resources = data.resources || {};
    slotIds.forEach(renderSlot);
  };

  const openResourceFile = async slotId => {
    const nodes = getNodes(slotId);
    const resource = state.resources?.[slotId];

    if (!resource?.hasFile) {
      setMessage(nodes.feedback, "Primero sube un archivo en ese espacio.", "error");
      return;
    }

    const unsupported = window.TecDocuments?.privateSupportMessage?.();
    if (unsupported) { setMessage(nodes.feedback, slotId === "catalogo_privado" ? unsupported.replace(/ y PIN/g, "") : unsupported, "info"); return; }

    clearMessage(nodes.feedback);
    if (!window.TecDocuments?.requestPin) {
      setMessage(nodes.feedback, "Actualiza el Coach para abrir el visor de documentos.", "error");
      return;
    }

    let pin = "";
    if (slotId !== "catalogo_privado") {
      try { pin = await window.TecDocuments.requestPin(); }
      catch { setMessage(nodes.feedback, "No se pudo abrir el control de PIN. Vuelve a abrir el Coach e inténtalo otra vez.", "error"); return; }
      if (pin === null) return;
      if (!/^\d{4}$/.test(pin || "")) { setMessage(nodes.feedback, "Necesitas un PIN válido de 4 números.", "error"); return; }
    }

    await window.TecDocuments.open({
      title: resource.fileName || "Documento privado",
      load: async signal => {
        const response = await fetch(`/api/coach/private-resources/${slotId}/file`, {
          method: "POST",
          credentials: "same-origin",
          cache: "no-store",
          signal,
          headers: {
            "Content-Type": "application/json"
          },
          body: JSON.stringify({ pin })
        });

        if (!response.ok) {
          const data = await response.json().catch(() => ({}));
          throw new Error(data.error || "No pude abrir ese archivo.");
        }

        // Account documents stay in memory only; never put them in public offline caches.
        return await response.blob();
      }
    });
  };

  slotIds.forEach(slotId => {
    const nodes = getNodes(slotId);

    if (!nodes.status) {
      return;
    }

    syncFormVisibility(slotId, false);

    nodes.pin?.addEventListener("input", () => {
      nodes.pin.value = sanitizePin4(nodes.pin.value);
    });

    nodes.toggle?.addEventListener("click", () => {
      syncFormVisibility(slotId, nodes.form?.hidden);
      clearMessage(nodes.feedback);
    });

    nodes.form?.addEventListener("submit", async event => {
      event.preventDefault();
      clearMessage(nodes.feedback);

      const file = nodes.file?.files?.[0];
      const pin = sanitizePin4(nodes.pin?.value || "");

      if (!file) {
        setMessage(nodes.feedback, "Selecciona un PDF antes de guardar.", "error");
        return;
      }

      if (!/\.pdf$/i.test(file.name) && file.type !== "application/pdf") {
        setMessage(nodes.feedback, "Solo puedo guardar archivos PDF.", "error");
        return;
      }

      if (slotId !== "catalogo_privado" && (!pin || pin.length !== 4)) {
        setMessage(nodes.feedback, "El PIN debe tener 4 numeros.", "error");
        return;
      }

      if (file.size > 8 * 1024 * 1024) {
        setMessage(nodes.feedback, "El PDF es demasiado pesado. Usa uno de hasta 8 MB.", "error");
        return;
      }

      setButtonLoading(nodes.save, true, "Guardando...");

      try {
        const fileData = await readFileAsDataUrl(file);
        const data = await apiRequest(`/api/coach/private-resources/${slotId}/upload`, {
          method: "POST",
          body: {
            fileName: file.name,
            fileData,
            pin
          }
        });

        state.resources[slotId] = data.resource || {};
        nodes.form.reset();
        syncFormVisibility(slotId, false);
        renderSlot(slotId);
        setMessage(nodes.feedback, slotId === "catalogo_privado" ? "Documento guardado en tu cuenta." : "Archivo guardado y protegido con PIN.", "success");
      } catch (error) {
        setMessage(nodes.feedback, error.message, "error");
      } finally {
        setButtonLoading(nodes.save, false);
      }
    });

    nodes.open?.addEventListener("click", () => {
      openResourceFile(slotId);
    });

    nodes.remove?.addEventListener("click", async () => {
      clearMessage(nodes.feedback);

      const confirmed = window.confirm(
        slotId === "catalogo_privado" ? "¿Quieres borrar este documento de tu cuenta?" : "Si borras este archivo, tambien se borra el PIN. Luego podras subirlo de nuevo con otro PIN. Quieres seguir?"
      );

      if (!confirmed) {
        return;
      }

      try {
        await apiRequest(`/api/coach/private-resources/${slotId}`, {
          method: "DELETE"
        });

        state.resources[slotId] = {};
        nodes.form?.reset();
        syncFormVisibility(slotId, false);
        renderSlot(slotId);
        setMessage(nodes.feedback, slotId === "catalogo_privado" ? "Documento borrado. Puedes subir uno nuevo." : "Archivo borrado. Ya puedes subir uno nuevo con otro PIN.", "success");
      } catch (error) {
        setMessage(nodes.feedback, error.message, "error");
      }
    });
  });

  loadResources().catch(() => {
    slotIds.forEach(slotId => {
      const nodes = getNodes(slotId);

      if (nodes.feedback) {
        setMessage(nodes.feedback, "No pude cargar tus archivos privados.", "error");
      }
    });
  });
}

function initCoachLeadWorkspace(user, sessionSwitch) {
  const captureWrap = document.querySelector("[data-native-lead-wrap]");
  const captureToggle = document.querySelector("[data-native-lead-toggle]");
  const captureForm = document.querySelector("[data-native-lead-form]");
  const captureFeedback = document.querySelector("[data-native-lead-feedback]");
  const folderWrap = document.querySelector("[data-lead-folder-wrap]");
  const folderToggle = document.querySelector("[data-lead-folder-toggle]");
  const leadList = document.querySelector("[data-coach-lead-list]");
  const leadListNote = document.querySelector("[data-coach-lead-list-note]");
  const exportButton = document.querySelector("[data-coach-leads-export]");
  const printButton = document.querySelector("[data-coach-leads-print]");
  const filterButtons = Array.from(document.querySelectorAll("[data-lead-filter]"));
  const panelButtons = Array.from(document.querySelectorAll("[data-lead-panel]"));
  const totalNode = document.querySelector("[data-coach-leads-total]");
  const newNode = document.querySelector("[data-coach-leads-new]");
  const bookedNode = document.querySelector("[data-coach-leads-booked]");
  const clientsNode = document.querySelector("[data-coach-leads-clients]");
  const panelRifaNode = document.querySelector("[data-coach-leads-panel-rifa]");
  const panel414Node = document.querySelector("[data-coach-leads-panel-414]");

  if (!captureWrap || !captureToggle || !captureForm || !folderWrap || !folderToggle || !leadList) {
    return;
  }

  const visiting = Boolean(sessionSwitch?.canReturn || sessionSwitch?.returnUser);
  const accountId = String(user.id || user._id || "");
  const reviewSheets = !visiting && window.TecSheetsTransfer
    ? sheet => window.TecSheetsTransfer.open(sheet, accountId, () => isActiveCoachSeller(accountId))
    : null;
  const isOwnRaffle = lead => lead?.personalTicket || (lead?.source === "rifa_digital" &&
    String(lead.generatedByUserId || lead.ownerUserId) === accountId);
  const state = {
    leads: [],
    filter: "todos",
    panel: "rifa_capture"
  };

  const syncCaptureToggle = open => {
    captureWrap.hidden = !open;
    captureToggle.setAttribute("aria-expanded", open ? "true" : "false");
    captureToggle.textContent = open ? "Cerrar captura" : "Abrir captura";
  };

  const syncFolderToggle = open => {
    folderWrap.hidden = !open;
    folderToggle.setAttribute("aria-expanded", open ? "true" : "false");
    folderToggle.textContent = open ? "Cerrar carpeta" : "Abrir carpeta";
  };

  const getLeadPanel = lead => (lead?.source === "programa_4_en_14" ? "program_4_14" : "rifa_capture");

  const getPanelLabel = panel =>
    panel === "program_4_14" ? "4 en 14" : "Rifa y captura";

  const getPanelLeads = () => state.leads.filter(lead => getLeadPanel(lead) === state.panel);

  const getFilteredLeads = () => {
    const panelLeads = getPanelLeads();

    if (state.filter === "todos") {
      return panelLeads;
    }

    return panelLeads.filter(lead => lead.status === state.filter);
  };

  const buildSummary = leads => {
    const items = Array.isArray(leads) ? leads : [];
    return {
      total: items.length,
      nuevo: items.filter(lead => lead.status === "nuevo").length,
      agendado: items.filter(lead => lead.status === "agendado").length,
      cliente: items.filter(lead => lead.status === "cliente").length
    };
  };

  const renderSummary = () => {
    const panelLeads = getPanelLeads();
    const summary = buildSummary(panelLeads);

    if (totalNode) totalNode.textContent = String(summary.total || 0);
    if (newNode) newNode.textContent = String(summary.nuevo || 0);
    if (bookedNode) bookedNode.textContent = String(summary.agendado || 0);
    if (clientsNode) clientsNode.textContent = String(summary.cliente || 0);
    if (panelRifaNode) {
      panelRifaNode.textContent = String(state.leads.filter(lead => getLeadPanel(lead) === "rifa_capture").length);
    }
    if (panel414Node) {
      panel414Node.textContent = String(state.leads.filter(lead => getLeadPanel(lead) === "program_4_14").length);
    }
  };

  const renderLeadList = () => {
    const filteredLeads = getFilteredLeads();
    leadList.innerHTML = "";

    filterButtons.forEach(button => {
      button.classList.toggle("is-active", button.dataset.leadFilter === state.filter);
    });
    panelButtons.forEach(button => {
      const isActive = button.dataset.leadPanel === state.panel;
      button.classList.toggle("is-active", isActive);
      button.setAttribute("aria-selected", isActive ? "true" : "false");
    });

    if (!filteredLeads.length) {
      leadList.innerHTML = `<div class="lead-folder-empty">No hay leads en este panel con ese filtro todavia.</div>`;
      if (leadListNote) {
        leadListNote.textContent = `No hay resultados en ${getPanelLabel(state.panel)}. Cambia el filtro o guarda uno nuevo.`;
      }
      return;
    }

    const fragment = document.createDocumentFragment();

    filteredLeads.forEach(lead => {
      const card = document.createElement("article");
      card.className = "lead-folder-item";
      card.dataset.coachLeadId = lead.id;

      const statusOptions = COACH_LEAD_STATUS_OPTIONS.map(option => {
        const selected = option.value === lead.status ? " selected" : "";
        return `<option value="${option.value}"${selected}>${option.label}</option>`;
      }).join("");
      const nextActionOptions = COACH_LEAD_NEXT_ACTION_OPTIONS.map(option => {
        const selected = option.value === (lead.nextAction || "") ? " selected" : "";
        return `<option value="${option.value}"${selected}>${option.label}</option>`;
      }).join("");

      const phoneHref = leadDialPhone(lead.phone);
      const smsAvailable = phoneHref && !lead.personalTicket;
      const dateCopy = formatDate(lead.createdAt);
      const nextActionCopy = lead.nextAction ? formatLeadNextActionLabel(lead.nextAction) : "Sin proxima accion";
      const nextActionAtCopy = lead.nextActionAt ? formatDateTime(lead.nextActionAt) : "Sin fecha";
      const metaChips = [
        lead.phone ? `<span class="lead-folder-meta-chip">${escapeHtml(formatLeadPhone(lead.phone))}</span>` : "",
        lead.email ? `<span class="lead-folder-meta-chip">${escapeHtml(lead.email)}</span>` : "",
        lead.interest ? `<span class="lead-folder-meta-chip">${escapeHtml(lead.interest)}</span>` : "",
        lead.source ? `<span class="lead-folder-meta-chip">${escapeHtml(formatLeadSourceLabel(lead.source))}</span>` : "",
        lead.city ? `<span class="lead-folder-meta-chip">${escapeHtml(lead.city)}</span>` : "",
        lead.zipCode ? `<span class="lead-folder-meta-chip">ZIP ${escapeHtml(lead.zipCode)}</span>` : ""
      ]
        .filter(Boolean)
        .join("");

      card.innerHTML = `
        <div class="lead-folder-head">
          <div>
            <strong>${escapeHtml(lead.fullName || "Nombre pendiente")}</strong>
            <span>Guardado ${escapeHtml(dateCopy)}</span>
          </div>
          <span class="lead-status-badge">${escapeHtml(formatLeadStatusLabel(lead.status))}</span>
        </div>
        <p class="lead-folder-copy">${escapeHtml(lead.summary || "Sin resumen todavia.")}</p>
        <div class="lead-folder-meta">${metaChips}</div>
        <div class="lead-folder-followup">
          <div class="lead-folder-followup-card">
            <span>Proxima accion</span>
            <strong>${escapeHtml(nextActionCopy)}</strong>
          </div>
          <div class="lead-folder-followup-card">
            <span>Cuando</span>
            <strong>${escapeHtml(nextActionAtCopy)}</strong>
          </div>
        </div>
        <div class="lead-folder-actions-row">
          ${reviewSheets && isOwnRaffle(lead) ? '<button type="button" class="nav-button" data-coach-ticket-sheets>Revisar en Google Sheets</button>' : ""}
          ${
            phoneHref
              ? `<a class="secondary-button" href="tel:${phoneHref}">Llamar</a>
                 ${smsAvailable ? '<button type="button" class="nav-button" data-coach-lead-sms-open>Abrir SMS</button>' : ""}`
              : ""
          }
          ${
            lead.email
              ? `<a class="nav-button" href="mailto:${encodeURIComponent(lead.email)}">Correo</a>`
              : ""
          }
        </div>
        ${
          smsAvailable
            ? `<div class="lead-folder-sms-wrap" data-coach-lead-sms-wrap hidden>
                 <label class="lead-folder-field lead-folder-field-full">
                   <span>Mensaje SMS</span>
                   <textarea
                     rows="3"
                     maxlength="480"
                     placeholder="Ej. Hola, soy tu representante. Queria confirmar si te queda bien que te llame hoy."
                     data-coach-lead-sms-message
                   ></textarea>
                 </label>
                 <div class="lead-folder-actions-row lead-folder-sms-actions">
                   <button type="button" class="nav-button" data-coach-lead-sms-cancel>Cerrar</button>
                   <button type="button" class="secondary-button" data-coach-lead-sms-send>Enviar SMS</button>
                 </div>
                 <div class="form-result" data-coach-lead-sms-feedback></div>
               </div>`
            : ""
        }
        <div class="lead-folder-followup-grid">
          <label class="lead-folder-field">
            <span>Proxima accion</span>
            <select data-coach-lead-next-action>
              ${nextActionOptions}
            </select>
          </label>
          <label class="lead-folder-field">
            <span>Dia</span>
            <input type="date" value="${escapeHtml(formatDateInputValue(lead.nextActionAt))}" data-coach-lead-date />
          </label>
          <label class="lead-folder-field">
            <span>Hora</span>
            <input type="time" value="${escapeHtml(formatTimeInputValue(lead.nextActionAt))}" data-coach-lead-time />
          </label>
          <label class="lead-folder-field lead-folder-field-full">
            <span>Nota rapida</span>
            <input type="text" maxlength="180" placeholder="Ej. prefiere despues de las 6 pm" data-coach-lead-note />
          </label>
        </div>
        <div class="lead-folder-actions-row lead-folder-status-row">
          <select data-coach-lead-status>
            ${statusOptions}
          </select>
          <button type="button" class="secondary-button" data-coach-lead-save>Guardar seguimiento</button>
        </div>
      `;

      fragment.appendChild(card);
    });

    leadList.appendChild(fragment);

    if (leadListNote) {
      leadListNote.textContent = `${filteredLeads.length} lead(s) en ${getPanelLabel(state.panel)}.`;
    }
  };

  const closeAllSmsComposer = () => {
    leadList.querySelectorAll("[data-coach-lead-sms-wrap]").forEach(node => {
      node.hidden = true;
    });
  };

  const toggleSmsComposer = (card, open) => {
    if (!card) {
      return;
    }

    const wrap = card.querySelector("[data-coach-lead-sms-wrap]");
    const textarea = card.querySelector("[data-coach-lead-sms-message]");
    const feedback = card.querySelector("[data-coach-lead-sms-feedback]");

    if (!wrap) {
      return;
    }

    if (open) {
      closeAllSmsComposer();
      wrap.hidden = false;
      clearMessage(feedback);
      window.setTimeout(() => {
        textarea?.focus();
      }, 40);
      return;
    }

    wrap.hidden = true;
    clearMessage(feedback);
  };

  const exportLeads = () => {
    const rows = [
      [
        "nombre",
        "telefono",
        "email",
        "ciudad",
        "zip_code",
        "interes",
        "fuente",
        "status",
        "proxima_accion",
        "proxima_fecha",
        "notas",
        "fecha"
      ]
    ];

    getFilteredLeads().forEach(lead => {
      rows.push([
        lead.fullName || "",
        lead.phone || "",
        lead.email || "",
        lead.city || "",
        lead.zipCode || "",
        lead.interest || "",
        formatLeadSourceLabel(lead.source),
        formatLeadStatusLabel(lead.status),
        formatLeadNextActionLabel(lead.nextAction || ""),
        lead.nextActionAt ? new Date(lead.nextActionAt).toISOString() : "",
        lead.notes || "",
        lead.createdAt ? new Date(lead.createdAt).toISOString() : ""
      ]);
    });

    const csv = rows
      .map(row =>
        row
          .map(value => `"${String(value || "").replace(/"/g, '""')}"`)
          .join(",")
      )
      .join("\n");

    const blob = new Blob([csv], { type: "text/csv;charset=utf-8;" });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = state.panel === "program_4_14" ? "coach-leads-4-en-14.csv" : "coach-leads-rifa-y-captura.csv";
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
  };

  const printLeads = () => {
    const filteredLeads = getFilteredLeads();

    if (!filteredLeads.length) {
      if (leadListNote) {
        leadListNote.textContent = "No hay leads en este filtro para imprimir.";
      }
      return;
    }

    const printWindow = window.open("", "_blank", "width=920,height=760");

    if (!printWindow) {
      return;
    }

    const rows = filteredLeads
      .map(
        lead => `
          <tr>
            <td>${escapeHtml(lead.fullName || "")}</td>
            <td>${escapeHtml(formatLeadPhone(lead.phone || ""))}</td>
            <td>${escapeHtml(lead.interest || "")}</td>
            <td>${escapeHtml(formatLeadStatusLabel(lead.status))}</td>
            <td>${escapeHtml(formatLeadSourceLabel(lead.source))}</td>
            <td>${escapeHtml(formatLeadNextActionLabel(lead.nextAction || ""))}</td>
            <td>${escapeHtml(lead.nextActionAt ? formatDateTime(lead.nextActionAt) : "")}</td>
            <td>${escapeHtml(lead.notes || "")}</td>
          </tr>
        `
      )
      .join("");

    printWindow.document.write(`
      <html>
        <head>
          <title>${getPanelLabel(state.panel)}</title>
          <style>
            body { font-family: Arial, sans-serif; padding: 24px; color: #111827; }
            h1 { margin: 0 0 16px; }
            table { width: 100%; border-collapse: collapse; }
            th, td { border: 1px solid #d1d5db; padding: 10px; text-align: left; vertical-align: top; }
            th { background: #f3f4f6; }
          </style>
        </head>
        <body>
          <h1>${getPanelLabel(state.panel)}</h1>
          <table>
            <thead>
              <tr>
                <th>Nombre</th>
                <th>Telefono</th>
                <th>Interes</th>
                <th>Status</th>
                <th>Fuente</th>
                <th>Proxima accion</th>
                <th>Cuando</th>
                <th>Notas</th>
              </tr>
            </thead>
            <tbody>${rows}</tbody>
          </table>
        </body>
      </html>
    `);
    printWindow.document.close();
    printWindow.focus();
    window.setTimeout(() => {
      printWindow.print();
    }, 250);
  };

  let listRevision = 0;
  let revoked = false;
  const clearLeadAccess = () => {
    if (revoked) return;
    revoked = true;
    listRevision++;
    state.leads = [];
    renderSummary();
    renderLeadList();
    syncFolderToggle(false);
  };
  const checkLeadAccess = () => {
    if (!isActiveCoachSeller(accountId)) clearLeadAccess();
    return !revoked;
  };
  window.addEventListener("storage", event => {
    if ((event.key === COACH_ACTIVE_SELLER_KEY && event.newValue !== accountId) ||
        event.key === "tec_coach_local_lock" || event.key === null) clearLeadAccess();
  });
  window.addEventListener("tec:coach-session-change", checkLeadAccess);
  window.addEventListener("focus", checkLeadAccess);
  window.addEventListener("pageshow", checkLeadAccess);
  document.addEventListener("visibilitychange", checkLeadAccess);
  const loadLeads = async () => {
    if (!checkLeadAccess()) return;
    const revision = ++listRevision;
    let data;
    try {
      if (visiting || !navigator.onLine) {
        data = await tecNativeCachedList("/api/coach/leads");
      } else {
        const [personal, history] = await Promise.allSettled([
          apiRequest("/api/coach/leads?accountId=" + encodeURIComponent(accountId), { timeoutMs: 10000 }),
          window.TecNativeOffline ? tecNativeCachedList("/api/coach/leads") : null
        ]);
        for (const result of [personal, history]) {
          if (result.status === "rejected" && [401, 403].includes(result.reason?.status)) throw result.reason;
        }
        if (personal.status === "fulfilled") data = personal.value;
        else if (history.status === "fulfilled" && history.value) data = history.value;
        else throw personal.reason;
      }
    } catch (error) {
      if ([401, 403].includes(error.status)) clearLeadAccess();
      throw error;
    }
    if (!checkLeadAccess() || revision !== listRevision) return;
    state.leads = Array.isArray(data.leads) ? data.leads : [];
    renderSummary();
    renderLeadList();
  };

  syncCaptureToggle(false);
  syncFolderToggle(false);
  const openTicketFolder = () => {
    const section = folderWrap.closest("[data-personal-lead-folder]");
    if (!section || !setCoachWorkspaceTab(section.dataset.coachWorkspaceSection)) return;
    state.panel = "rifa_capture";
    state.filter = "todos";
    syncFolderToggle(true);
    renderSummary();
    renderLeadList();
    folderToggle.focus({ preventScroll: true });
    folderToggle.scrollIntoView({ block: "start" });
    loadLeads().catch(() => {
      if (leadListNote) leadListNote.textContent = "No pude actualizar la carpeta. Vuelve a abrirla con conexión.";
    });
  };
  initFourteenSheetTool({ loadLeads, syncFolderToggle, openTicketFolder, user, visiting, reviewSheets,
    getOwnLeads: () => state.leads.filter(lead => String(lead.generatedByUserId || lead.ownerUserId) === String(user.id || user._id))
  });
  const nativeOfflineForm = globalThis.window?.TecNativeOffline && user ? attachTecOfflineForm(captureForm, {
    user, kind: "lead",
    collect: () => { const values = Object.fromEntries(new FormData(captureForm)); return { ...values, consentGiven: values.consentGiven === "on" }; },
    onSynced: async () => {
      setMessage(captureFeedback, "Lead confirmado por el servidor.", "success");
      await loadLeads();
    }
  }) : null;

  captureToggle.addEventListener("click", () => {
    syncCaptureToggle(captureWrap.hidden);
  });

  folderToggle.addEventListener("click", async () => {
    const willOpen = folderWrap.hidden;
    syncFolderToggle(willOpen);

    if (willOpen) {
      await loadLeads().catch(() => {
        if (leadListNote) {
          leadListNote.textContent = "No pude cargar tu carpeta de leads.";
        }
      });
    }
  });

  captureForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(captureFeedback);

    const submitButton = captureForm.querySelector('button[type="submit"]');
    const formData = new FormData(captureForm);
    const payload = {
      fullName: formData.get("fullName"),
      phone: formData.get("phone"),
      email: formData.get("email"),
      city: formData.get("city"),
      zipCode: formData.get("zipCode"),
      interest: formData.get("interest"),
      source: formData.get("source"),
      notes: formData.get("notes"),
      consentGiven: formData.get("consentGiven") === "on"
    };

    setButtonLoading(submitButton, true, "Guardando...");

    try {
      const data = nativeOfflineForm ? await nativeOfflineForm.submit() : await apiRequest("/api/coach/leads", {
        method: "POST",
        body: { ...payload, accountId: String(user.id || user._id) },
        offlineQueue: true,
        offlineKind: "lead",
        offlineFallback: {
          lead: {
            id: "",
            ...payload,
            status: "nuevo",
            createdAt: new Date().toISOString()
          },
          duplicate: false,
          delivery: { attempted: false, queued: true }
        }
      });

      if (data.offlineQueued) {
        setMessage(
          captureFeedback,
          "Lead protegido en este telefono. TEC lo enviara automaticamente cuando vuelva el internet.",
          "success"
        );
        if (!data.preserveDraft) captureForm.reset();
        window.dispatchEvent(new CustomEvent("tec:offline-status"));
        return;
      }

      const deliveryCopy = data.delivery?.queued
        ? " Tambien lo estoy mandando a tu destino."
        : data.delivery?.attempted
          ? " Ya intente mandarlo a tu destino."
          : "";

      setMessage(
        captureFeedback,
        data.duplicate
          ? `Este contacto ya existia. Lo actualice correctamente.${deliveryCopy}`
          : `Lead guardado correctamente.${deliveryCopy}`,
        "success"
      );
      captureForm.reset();
      await loadLeads();
      syncFolderToggle(true);
    } catch (error) {
      setMessage(captureFeedback, error.message, "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  captureForm.addEventListener("reset", () => {
    clearMessage(captureFeedback);
  });

  filterButtons.forEach(button => {
    button.addEventListener("click", () => {
      state.filter = button.dataset.leadFilter || "todos";
      renderLeadList();
    });
  });

  panelButtons.forEach(button => {
    button.addEventListener("click", () => {
      state.panel = button.dataset.leadPanel || "rifa_capture";
      renderSummary();
      renderLeadList();
    });
  });

  leadList.addEventListener("click", async event => {
    const sheetButton = event.target.closest("[data-coach-ticket-sheets]");
    if (sheetButton) {
      const id = sheetButton.closest("[data-coach-lead-id]")?.dataset.coachLeadId;
      const lead = state.leads.find(record => record.id === id && isOwnRaffle(record));
      if (lead && reviewSheets) reviewSheets({ documentType: "tickets", referrals: [{
        fullName: lead.fullName, phone: lead.phone, address:lead.address, city:lead.city, relationship:lead.relationship
      }] });
      return;
    }
    const smsOpenButton = event.target.closest("[data-coach-lead-sms-open]");

    if (smsOpenButton) {
      const card = smsOpenButton.closest("[data-coach-lead-id]");
      const wrap = card?.querySelector("[data-coach-lead-sms-wrap]");
      toggleSmsComposer(card, Boolean(wrap?.hidden));
      return;
    }

    const smsCancelButton = event.target.closest("[data-coach-lead-sms-cancel]");

    if (smsCancelButton) {
      const card = smsCancelButton.closest("[data-coach-lead-id]");
      toggleSmsComposer(card, false);
      return;
    }

    const smsSendButton = event.target.closest("[data-coach-lead-sms-send]");

    if (smsSendButton) {
      const card = smsSendButton.closest("[data-coach-lead-id]");
      const leadId = card?.dataset.coachLeadId || "";
      const smsInput = card?.querySelector("[data-coach-lead-sms-message]");
      const feedback = card?.querySelector("[data-coach-lead-sms-feedback]");
      const message = String(smsInput?.value || "").trim();

      if (!leadId) {
        return;
      }

      if (!message) {
        setMessage(feedback, "Escribe el mensaje antes de mandarlo.", "error");
        smsInput?.focus();
        return;
      }

      clearMessage(feedback);
      setButtonLoading(smsSendButton, true, "Enviando...");

      try {
        await apiRequest(`/api/coach/leads/${encodeURIComponent(leadId)}/sms`, {
          method: "POST",
          body: { message }
        });
        await loadLeads();
        if (leadListNote) {
          leadListNote.textContent = "SMS enviado correctamente.";
        }
      } catch (error) {
        setMessage(feedback, error.message, "error");
      } finally {
        setButtonLoading(smsSendButton, false);
      }

      return;
    }

    const saveButton = event.target.closest("[data-coach-lead-save]");

    if (!saveButton) {
      return;
    }

    const card = saveButton.closest("[data-coach-lead-id]");
    const leadId = card?.dataset.coachLeadId || "";
    const statusSelect = card?.querySelector("[data-coach-lead-status]");
    const nextActionSelect = card?.querySelector("[data-coach-lead-next-action]");
    const nextDateInput = card?.querySelector("[data-coach-lead-date]");
    const nextTimeInput = card?.querySelector("[data-coach-lead-time]");
    const noteInput = card?.querySelector("[data-coach-lead-note]");
    const nextStatus = statusSelect?.value || "nuevo";
    const nextAction = nextActionSelect?.value || "";
    const nextActionAt = buildLeadDateTimeValue(nextDateInput?.value || "", nextTimeInput?.value || "");
    const noteToAppend = noteInput?.value || "";

    if (!leadId) {
      return;
    }

    setButtonLoading(saveButton, true, "Guardando...");

    try {
      await apiRequest(`/api/coach/leads/${encodeURIComponent(leadId)}`, {
        method: "PATCH",
        body: {
          ...(state.leads.find(lead => lead.id === leadId)?.personalTicket ? { accountId } : {}),
          status: nextStatus,
          nextAction,
          nextActionAt,
          notes: noteToAppend
        }
      });
      await loadLeads();
    } catch (error) {
      if (leadListNote) {
        leadListNote.textContent = error.message;
      }
    } finally {
      setButtonLoading(saveButton, false);
    }
  });

  exportButton?.addEventListener("click", exportLeads);
  printButton?.addEventListener("click", printLeads);
}

function formatCoachCrmMoney(value = 0) {
  const amount = Number(value || 0);
  return amount.toLocaleString("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: amount % 1 === 0 ? 0 : 2
  });
}

function formatCoachCrmPercent(value = 0) {
  const safeValue = Number(value || 0);
  return `${Number.isFinite(safeValue) ? safeValue.toFixed(1).replace(/\.0$/, "") : "0"}%`;
}

function truncateCoachCrmCell(value = "", maxLength = 84) {
  const safeValue = String(value || "").trim();

  if (!safeValue || safeValue.length <= maxLength) {
    return safeValue;
  }

  return `${safeValue.slice(0, Math.max(0, maxLength - 1)).trim()}…`;
}

function buildCoachCrmHouseholdSummary(record = null, options = {}) {
  const includeZip = options?.includeZip !== false;
  const parts = [];
  const zipCode = String(record?.zipCode || "").trim();
  const areaNotes = truncateCoachCrmCell(record?.areaNotes || "", 84);
  const birthdayLabel = formatCoachBirthdayLabel(record?.birthday || "");
  const childrenCountValue = Number(record?.childrenCount);
  const hasChildrenCount = Number.isFinite(childrenCountValue) && childrenCountValue >= 0;

  if (includeZip && zipCode) {
    parts.push(`ZIP ${zipCode}`);
  }

  if (areaNotes) {
    parts.push(areaNotes);
  }

  if (birthdayLabel) {
    parts.push(`Cumple ${birthdayLabel}`);
  }

  if (hasChildrenCount) {
    parts.push(`${childrenCountValue} hijo${childrenCountValue === 1 ? "" : "s"}`);
  }

  return parts.join(" · ");
}

function normalizeCoachSearchText(value = "") {
  return String(value || "")
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .trim();
}

function isCoachDateWithinToday(value = "") {
  const date = new Date(value);

  if (Number.isNaN(date.getTime())) {
    return false;
  }

  const start = new Date();
  start.setHours(0, 0, 0, 0);
  const end = new Date(start);
  end.setDate(end.getDate() + 1);
  end.setMilliseconds(-1);
  return date >= start && date <= end;
}

function renderCoachMetricList(node, items = [], emptyCopy = "Todavia no hay datos para mostrar.") {
  if (!node) {
    return;
  }

  const safeItems = Array.isArray(items) ? items.filter(Boolean) : [];

  node.innerHTML = safeItems.length
    ? safeItems
        .map(
          item => `
            <article class="metric-list-item">
              <strong>${escapeHtml(item.label || "Equipo")}</strong>
              <span>${escapeHtml(item.secondary || "")}</span>
              <small>${escapeHtml(item.tertiary || "")}</small>
            </article>
          `
        )
        .join("")
    : `<div class="team-seat-empty">${escapeHtml(emptyCopy)}</div>`;
}

function formatCoachAgendaAddress(record = null) {
  const address = String(record?.address || "").trim();
  const locationMeta = formatCoachCrmLocationMeta(record);

  if (!address) {
    return locationMeta;
  }

  return locationMeta ? `${address} · ${locationMeta}` : address;
}

function normalizeCoachAddressMatchText(value = "") {
  return String(value || "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function coachAddressLooksComplete(address = "") {
  return /\b[A-Z]{2}\s+\d{5}(?:-\d{4})?\b/i.test(String(address || "").trim());
}

function coachAddressContainsLocation(address = "", location = "") {
  const addressKey = normalizeCoachAddressMatchText(address);
  const locationKey = normalizeCoachAddressMatchText(location);
  return Boolean(addressKey && locationKey && addressKey.includes(locationKey));
}

function formatCoachCrmLocationMeta(record = null) {
  const address = String(record?.address || "").trim();
  const city = String(record?.city || "").trim();
  const zipCode = String(record?.zipCode || "").trim();

  if (coachAddressLooksComplete(address)) {
    return "";
  }

  const parts = [];

  if (city && !coachAddressContainsLocation(address, city)) {
    parts.push(city);
  }

  if (zipCode && !coachAddressContainsLocation(address, zipCode)) {
    parts.push(`ZIP ${zipCode}`);
  }

  return parts.join(" · ");
}

function resolveCoachEditableAddressValue(record = null) {
  const address = String(record?.address || "").trim();

  if (address) {
    return address;
  }

  return [String(record?.city || "").trim(), String(record?.zipCode || "").trim()].filter(Boolean).join(", ");
}

function openCoachDateTimeInputPicker(input = null) {
  if (!input) {
    return;
  }

  input.focus();

  if (typeof input.showPicker === "function") {
    try {
      input.showPicker();
    } catch (error) {
      // Algunos navegadores restringen showPicker fuera de ciertos contextos.
    }
  }
}

function openCoachAgendaScheduleDialog({
  title = "Programar seguimiento",
  message = "Selecciona fecha, hora y nota.",
  initialDate = "",
  initialNote = "",
  confirmLabel = "Guardar"
} = {}) {
  return new Promise(resolve => {
    const overlay = document.createElement("div");
    overlay.className = "coach-floating-modal";
    overlay.innerHTML = `
      <div class="coach-floating-dialog" role="dialog" aria-modal="true" aria-label="${escapeHtml(title)}">
        <form class="coach-floating-form" data-coach-floating-form>
          <div class="eyebrow">Agenda</div>
          <h3>${escapeHtml(title)}</h3>
          <p>${escapeHtml(message)}</p>
          <label class="coach-floating-field">
            <span>Fecha y hora</span>
            <input
              type="datetime-local"
              class="crm-inline-input"
              value="${escapeHtml(formatDateTimeLocalValue(initialDate))}"
              data-coach-floating-datetime
            />
          </label>
          <label class="coach-floating-field">
            <span>Nota</span>
            <textarea
              class="crm-inline-input crm-inline-textarea coach-floating-textarea"
              rows="4"
              placeholder="Escribe una nota clara para el siguiente paso."
              data-coach-floating-note
            >${escapeHtml(initialNote || "")}</textarea>
          </label>
          <div class="form-result" data-coach-floating-feedback></div>
          <div class="dashboard-actions compact-top coach-floating-actions">
            <button type="button" class="nav-button" data-coach-floating-cancel>Cancelar</button>
            <button type="submit" class="primary-button">${escapeHtml(confirmLabel)}</button>
          </div>
        </form>
      </div>
    `;

    document.body.appendChild(overlay);

    const form = overlay.querySelector("[data-coach-floating-form]");
    const dateInput = overlay.querySelector("[data-coach-floating-datetime]");
    const noteInput = overlay.querySelector("[data-coach-floating-note]");
    const feedbackNode = overlay.querySelector("[data-coach-floating-feedback]");
    const cancelButton = overlay.querySelector("[data-coach-floating-cancel]");

    const cleanup = result => {
      document.removeEventListener("keydown", handleKeyDown, true);
      overlay.remove();
      resolve(result);
    };

    const handleKeyDown = event => {
      if (event.key === "Escape") {
        event.preventDefault();
        cleanup(null);
      }
    };

    document.addEventListener("keydown", handleKeyDown, true);

    overlay.addEventListener("click", event => {
      if (event.target === overlay) {
        cleanup(null);
      }
    });

    cancelButton?.addEventListener("click", () => cleanup(null));

    form?.addEventListener("submit", event => {
      event.preventDefault();
      clearMessage(feedbackNode);

      const parsed = parseCoachFlexibleDateTimeValue(dateInput?.value || "");

      if (!parsed.valid || !parsed.iso) {
        setMessage(feedbackNode, "Selecciona una fecha y hora validas.", "error");
        openCoachDateTimeInputPicker(dateInput);
        return;
      }

      cleanup({
        nextActionAt: parsed.iso,
        note: String(noteInput?.value || "").trim()
      });
    });

    window.requestAnimationFrame(() => {
      openCoachDateTimeInputPicker(dateInput);
    });
  });
}

async function buildCoachAgendaActionPayload(action = "", record = null) {
  const normalizedAction = String(action || "").trim().toLowerCase();

  if (!normalizedAction || !record?.id) {
    return null;
  }

  switch (normalizedAction) {
    case "outside":
      return {
        status: "ya_afuera",
        lastNote: "Representante ya esta afuera."
      };
    case "inside":
      return {
        status: "entro_a_casa",
        lastNote: "Representante entro a casa."
      };
    case "demo":
      return {
        status: "demo_hecha",
        lastNote: "Demo hecha."
      };
    case "no_answer": {
      const note = window.prompt("Anota algo rapido para dejar claro que paso.", record.lastNote || "");

      if (note === null) {
        return null;
      }

      return {
        status: "no_atendio",
        nextAction: "llamar",
        lastNote: String(note || "").trim() || "No atendio."
      };
    }
    case "follow_up": {
      const scheduleResult = await openCoachAgendaScheduleDialog({
        title: "Programar seguimiento",
        message: "Elige la fecha y hora del siguiente seguimiento.",
        initialDate: record.nextActionAt || record.appointmentAt || "",
        initialNote: record.lastNote || "",
        confirmLabel: "Guardar seguimiento"
      });

      if (!scheduleResult?.nextActionAt) {
        return null;
      }

      return {
        status: "seguimiento",
        nextAction: "seguimiento",
        nextActionAt: scheduleResult.nextActionAt,
        lastNote: scheduleResult.note || "Seguimiento programado desde Agenda."
      };
    }
    case "reschedule": {
      const scheduleResult = await openCoachAgendaScheduleDialog({
        title: "Reagendar cita",
        message: "Selecciona la nueva fecha y hora de la cita.",
        initialDate: record.appointmentAt || record.nextActionAt || "",
        initialNote: record.lastNote || "",
        confirmLabel: "Guardar reagenda"
      });

      if (!scheduleResult?.nextActionAt) {
        return null;
      }

      return {
        status: "reagendada",
        nextAction: "cita",
        nextActionAt: scheduleResult.nextActionAt,
        lastNote: scheduleResult.note || "Cita reagendada desde Agenda."
      };
    }
    case "sale": {
      const rawAmount = window.prompt("Cuanto se vendio?", record.saleAmount ? String(record.saleAmount) : "");

      if (rawAmount === null) {
        return null;
      }

      const amount = Number(String(rawAmount || "").replace(/[^0-9.]/g, ""));

      if (!Number.isFinite(amount) || amount <= 0) {
        window.alert("Escribe un monto valido mayor que cero.");
        return null;
      }

      const note = window.prompt("Nota rapida de la venta.", record.lastNote || "");

      if (note === null) {
        return null;
      }

      return {
        status: "venta",
        saleAmount: amount,
        lastNote: String(note || "").trim() || "Venta reportada desde Agenda."
      };
    }
    case "no_sale": {
      const note = window.prompt("Nota rapida para dejar claro por que no se vendio.", record.lastNote || "");

      if (note === null) {
        return null;
      }

      return {
        status: "no_venta",
        lastNote: String(note || "").trim() || "No venta reportada desde Agenda."
      };
    }
    default:
      return null;
  }
}

function buildCoachAgendaCard(record = null) {
  if (!record?.id) {
    return "";
  }

  const address = formatCoachAgendaAddress(record);
  const rawAddress = resolveCoachEditableAddressValue(record);
  const timeCopy = record.appointmentAt ? formatDateTimeShort(record.appointmentAt) : "Sin hora";
  const phoneCopy = record.phone ? formatLeadPhone(record.phone) : "";
  const sourceCopy = formatCoachCrmSourceLabel(record.sourceType);
  const ownerCopy = record.generatedByName ? `Lead de ${record.generatedByName}` : "";
  const repCopy = record.appointmentRepName || record.assignedTelemarketerName || "";
  const primaryActions = [
    record.phoneHref
      ? `<a class="secondary-button" href="tel:${escapeHtml(record.phoneHref)}">Llamar</a>`
      : "",
    record.mapsUrl
      ? `<a class="nav-button" href="${escapeHtml(record.mapsUrl)}" target="_blank" rel="noopener noreferrer">Google Maps</a>`
      : "",
    record.appleMapsUrl
      ? `<a class="nav-button" href="${escapeHtml(record.appleMapsUrl)}" target="_blank" rel="noopener noreferrer">Apple Maps</a>`
      : "",
    address
      ? `<button type="button" class="nav-button" data-agenda-copy-address="${escapeHtml(address)}">Copiar direccion</button>`
      : ""
  ]
    .filter(Boolean)
    .join("");

  const quickActions = [
    { action: "outside", label: "Ya afuera" },
    { action: "inside", label: "Entro a casa" },
    { action: "demo", label: "Demo hecha" },
    { action: "no_answer", label: "No atendio" },
    { action: "reschedule", label: "Reagendar" },
    { action: "follow_up", label: "Seguimiento" },
    { action: "sale", label: "Venta" },
    { action: "no_sale", label: "No venta" }
  ]
    .map(
      item => `
        <button
          type="button"
          class="nav-button"
          data-agenda-action="${escapeHtml(item.action)}"
          data-agenda-record-id="${escapeHtml(record.id)}"
        >
          ${escapeHtml(item.label)}
        </button>
      `
    )
    .join("");

  const metaChips = [phoneCopy, sourceCopy, ownerCopy, repCopy]
    .filter(Boolean)
    .map(item => `<span class="agenda-meta-chip">${escapeHtml(item)}</span>`)
    .join("");
  const routeCopy = address || "Completa direccion en el CRM para usar mapa o copiar ruta.";
  const noteCopy = record.lastNote || "Sin nota reciente.";
  const historyCopy = record.briefHistory || "Sin historial breve todavia.";
  const scheduleLocalValue = formatDateTimeLocalValue(record.appointmentAt || record.nextActionAt);
  const schedulePreview = record.appointmentAt || record.nextActionAt
    ? formatDateTime(record.appointmentAt || record.nextActionAt)
    : "Sin fecha cargada todavia.";

  return `
    <article class="agenda-card">
      <div class="agenda-card-topline">
        <span class="agenda-time-pill">${escapeHtml(timeCopy)}</span>
        <span class="team-seat-status" data-state="${escapeHtml(record.statusColor || "blue")}">
          ${escapeHtml(formatCoachCrmStatusLabel(record.status))}
        </span>
      </div>

      <div class="agenda-card-head agenda-card-head-executive">
        <div class="agenda-card-title-block">
          <div class="agenda-card-label">Agenda ejecutiva</div>
          <h3>${escapeHtml(record.leadName || "Sin nombre")}</h3>
          <p>${escapeHtml(historyCopy)}</p>
        </div>
        <div class="agenda-card-side-kpis">
          <div class="agenda-side-chip">
            <strong>Origen</strong>
            <span>${escapeHtml(formatCoachCrmSourceLabel(record.sourceType))}</span>
          </div>
          <div class="agenda-side-chip">
            <strong>Responsable</strong>
            <span>${escapeHtml(record.appointmentRepName || record.assignedTelemarketerName || record.generatedByName || "Sin asignar")}</span>
          </div>
        </div>
      </div>

      <div class="agenda-card-meta-row">
        ${metaChips || '<span class="agenda-meta-chip">Sin datos extra todavia.</span>'}
      </div>

      <div class="agenda-card-grid">
        <div class="agenda-route-card">
          <strong>Direccion de cita</strong>
          <span>${escapeHtml(routeCopy)}</span>
        </div>
        <div class="territory-inline-list agenda-card-notes">
          <div class="territory-inline-chip agenda-note-chip">
            <strong>Nota reciente</strong>
            <span>${escapeHtml(noteCopy)}</span>
          </div>
        </div>
      </div>

      <div class="agenda-card-action-block">
        <div class="agenda-card-action-head">
          <strong>Contacto y ruta</strong>
          <span>Llama, abre mapa o copia direccion antes de llegar.</span>
        </div>
        <div class="dashboard-actions compact-top agenda-card-actions">
          ${primaryActions || '<span class="mini-note">Completa telefono o direccion en el CRM para usar llamadas y mapa.</span>'}
        </div>
      </div>

      <div class="agenda-card-action-block">
        <div class="agenda-card-action-head">
          <strong>Editar cita</strong>
          <span>Actualiza direccion y fecha desde aqui para que el CRM y la agenda sigan iguales.</span>
        </div>
        <div class="agenda-card-edit-grid">
          <label class="agenda-edit-field agenda-edit-field-address">
            <span>Direccion</span>
            <input
              type="text"
              class="crm-inline-input"
              value="${escapeHtml(rawAddress)}"
              placeholder="Direccion o referencia"
              autocomplete="street-address"
              data-agenda-inline-address
            />
          </label>
          <label class="agenda-edit-field">
            <span>Fecha y hora</span>
            <div class="agenda-inline-datetime">
              <input
                type="datetime-local"
                class="crm-inline-input"
                value="${escapeHtml(scheduleLocalValue)}"
                data-agenda-inline-next-action-at
              />
              <button type="button" class="nav-button" data-agenda-open-picker>Abrir calendario</button>
            </div>
            <small>${escapeHtml(schedulePreview)}</small>
          </label>
          <div class="dashboard-actions compact-top agenda-card-actions agenda-edit-actions">
            <button type="button" class="primary-button" data-agenda-inline-save data-agenda-record-id="${escapeHtml(
              record.id
            )}">Guardar cita</button>
          </div>
        </div>
      </div>

      <div class="agenda-card-action-block">
        <div class="agenda-card-action-head">
          <strong>Resultado rapido</strong>
          <span>Mueve el estado de la cita y regresa el resultado al CRM.</span>
        </div>
        <div class="dashboard-actions compact-top agenda-card-actions">
          ${quickActions}
        </div>
      </div>
    </article>
  `;
}

function initCoachCrmWorkspace(user = null) {
  const portalMode = getCoachPortalMode(user);
  const isTelemarketingPortal = portalMode === "telemarketing";
  const summaryFeedback = document.querySelector("[data-crm-feedback]");
  const summaryTitle = document.querySelector("[data-crm-summary-title]");
  const summaryCopy = document.querySelector("[data-crm-summary-copy]");
  const sheetTitle = document.querySelector("[data-crm-sheet-title]");
  const sheetCopy = document.querySelector("[data-crm-sheet-copy]");
  const sourceFilter = document.querySelector("[data-crm-source-filter]");
  const statusFilter = document.querySelector("[data-crm-status-filter]");
  const assigneeFilter = document.querySelector("[data-crm-assignee-filter]");
  const searchFilter = document.querySelector("[data-crm-search-filter]");
  const viewTabButtons = Array.from(document.querySelectorAll("[data-crm-view-tab]"));
  const quickFilterButtons = Array.from(document.querySelectorAll("[data-crm-quick-filter]"));
  const refreshButton = document.querySelector("[data-crm-refresh]");
  const gridWrap = document.querySelector(".crm-grid-wrap");
  const gridHead = document.querySelector(".crm-grid-head");
  const recordList = document.querySelector("[data-crm-record-list]");
  const crmPaginationWrap = document.querySelector("[data-crm-pagination]");
  const crmPaginationCopy = document.querySelector("[data-crm-pagination-copy]");
  const crmPaginationPrev = document.querySelector("[data-crm-pagination-prev]");
  const crmPaginationNext = document.querySelector("[data-crm-pagination-next]");
  const detailEmpty = document.querySelector("[data-crm-detail-empty]");
  const detailPanel = document.querySelector("[data-crm-detail-panel]");
  const detailSource = document.querySelector("[data-crm-detail-source]");
  const detailName = document.querySelector("[data-crm-detail-name]");
  const detailMeta = document.querySelector("[data-crm-detail-meta]");
  const detailStatus = document.querySelector("[data-crm-detail-status]");
  const detailHistory = document.querySelector("[data-crm-detail-history]");
  const detailLastNote = document.querySelector("[data-crm-detail-last-note]");
  const detailCall = document.querySelector("[data-crm-detail-call]");
  const detailEmail = document.querySelector("[data-crm-detail-email]");
  const detailForm = document.querySelector("[data-crm-detail-form]");
  const detailStatusInput = document.querySelector("[data-crm-detail-status-input]");
  const detailNextAction = document.querySelector("[data-crm-detail-next-action]");
  const detailNextActionAt = document.querySelector("[data-crm-detail-next-action-at]");
  const detailAddress = document.querySelector("[data-crm-detail-address]");
  const detailZip = document.querySelector("[data-crm-detail-zip]");
  const detailAreaNotes = document.querySelector("[data-crm-detail-area-notes]");
  const detailBirthday = document.querySelector("[data-crm-detail-birthday]");
  const detailChildrenCount = document.querySelector("[data-crm-detail-children-count]");
  const detailTelemarketer = document.querySelector("[data-crm-detail-telemarketer]");
  const detailRepresentative = document.querySelector("[data-crm-detail-representative]");
  const detailHistoryInput = document.querySelector("[data-crm-detail-history-input]");
  const detailPrivateNotes = document.querySelector("[data-crm-detail-private-notes]");
  const detailLastNoteInput = document.querySelector("[data-crm-detail-last-note-input]");
  const detailSaleAmount = document.querySelector("[data-crm-detail-sale-amount]");
  const detailSave = document.querySelector("[data-crm-detail-save]");
  const detailFeedback = document.querySelector("[data-crm-detail-feedback]");
  const activityList = document.querySelector("[data-crm-activity-list]");
  const topTelemarketers = document.querySelector("[data-crm-top-telemarketers]");
  const topRepresentatives = document.querySelector("[data-crm-top-representatives]");
  const topTerritories = document.querySelector("[data-crm-top-territories]");
  const programGroupsWrap = document.querySelector("[data-crm-program-groups]");
  const programGroupsSummary = document.querySelector("[data-crm-program-groups-summary]");
  const programGroupList = document.querySelector("[data-crm-program-group-list]");
  const programFeedback = document.querySelector("[data-program-414-feedback]");
  const programRefreshButton = document.querySelector("[data-program-414-refresh]");
  const programSearchInput = document.querySelector("[data-program-414-search]");
  const programHostStatusFilter = document.querySelector("[data-program-414-host-status]");
  const programReferralStatusFilter = document.querySelector("[data-program-414-referral-status]");
  const programRepresentativeFilter = document.querySelector("[data-program-414-representative]");
  const programTotalHosts = document.querySelector("[data-program-414-total-hosts]");
  const programTotalReferrals = document.querySelector("[data-program-414-total-referrals]");
  const programTotalDemos = document.querySelector("[data-program-414-total-demos]");
  const programTotalFulfilled = document.querySelector("[data-program-414-total-fulfilled]");
  const programTotalSales = document.querySelector("[data-program-414-total-sales]");
  const programPaginationWrap = document.querySelector("[data-program-414-pagination]");
  const programPaginationCopy = document.querySelector("[data-program-414-pagination-copy]");
  const programPaginationPrev = document.querySelector("[data-program-414-pagination-prev]");
  const programPaginationNext = document.querySelector("[data-program-414-pagination-next]");
  const manualLeadToggle = document.querySelector("[data-crm-manual-lead-toggle]");
  const manualLeadWrap = document.querySelector("[data-crm-manual-lead-wrap]");
  const manualLeadForm = document.querySelector("[data-crm-manual-lead-form]");
  const manualLeadClose = document.querySelector("[data-crm-manual-lead-close]");
  const manualLeadFeedback = document.querySelector("[data-crm-manual-lead-feedback]");
  const manualProgramToggle = document.querySelector("[data-crm-manual-program-toggle]");
  const manualProgramWrap = document.querySelector("[data-crm-manual-program-wrap]");
  const manualProgramForm = document.querySelector("[data-crm-manual-program-form]");
  const manualProgramClose = document.querySelector("[data-crm-manual-program-close]");
  const manualProgramAdd = document.querySelector("[data-crm-manual-program-add]");
  const manualProgramReferrals = document.querySelector("[data-crm-manual-program-referrals]");
  const manualProgramFeedback = document.querySelector("[data-crm-manual-program-feedback]");
  const telemarketingPanelEyebrow = document.querySelector('[data-crm-panel-eyebrow="telemarketing"]');
  const telemarketingPanelTitle = document.querySelector('[data-crm-panel-title="telemarketing"]');
  const representativesPanelEyebrow = document.querySelector('[data-crm-panel-eyebrow="representatives"]');
  const representativesPanelTitle = document.querySelector('[data-crm-panel-title="representatives"]');
  const territoriesPanelEyebrow = document.querySelector('[data-crm-panel-eyebrow="territories"]');
  const territoriesPanelTitle = document.querySelector('[data-crm-panel-title="territories"]');
  const feedbackNodes = [summaryFeedback, programFeedback].filter(Boolean);

  if (gridHead) {
    gridHead.innerHTML = isTelemarketingPortal
      ? `
          <span>Estado</span>
          <span>Cliente</span>
          <span>De quien</span>
          <span>Ubicacion</span>
          <span>Proxima accion</span>
          <span>Seguimiento</span>
          <span>Nota</span>
          <span>Acciones</span>
        `
      : `
          <span>Estado</span>
          <span>Cliente</span>
          <span>Fuente</span>
          <span>Ciudad</span>
          <span>Telemarketing</span>
          <span>Representante</span>
          <span>Proxima accion</span>
          <span>Seguimiento</span>
          <span>Nota</span>
          <span>Acciones</span>
        `;
  }

  if (!summaryFeedback || !sourceFilter || !statusFilter || !assigneeFilter || !recordList || !detailPanel || !detailForm) {
    return;
  }

  const createDefaultPagination = pageSize => ({
    page: 1,
    pageSize,
    total: 0,
    totalPages: 1,
    hasPreviousPage: false,
    hasNextPage: false
  });

  const state = {
    summary: null,
    quickCounts: {
      all: 0,
      today: 0,
      follow_up: 0,
      appointments: 0,
      no_answer: 0,
      sales: 0
    },
    records: [],
    visibleRecords: [],
    programGroups: [],
    programGroupSummary: null,
    assignees: [],
    activeRecordId: "",
    activeDetail: null,
    quickFilter: "all",
    searchTerm: "",
    crmView: "lead",
    crmPagination: createDefaultPagination(isTelemarketingPortal ? 120 : 160),
    programSearchTerm: "",
    programPagination: createDefaultPagination(isTelemarketingPortal ? 12 : 18)
  };
  const autoSaveTimers = new Map();
  let crmSearchTimer = 0;
  let programSearchTimer = 0;

  const clearWorkspaceFeedback = () => {
    feedbackNodes.forEach(node => clearMessage(node));
  };

  const setWorkspaceFeedback = (message, type = "info") => {
    feedbackNodes.forEach(node => setMessage(node, message, type));
  };

  if (sourceFilter && !String(sourceFilter.value || "").trim()) {
    sourceFilter.value = "lead";
  }

  if (summaryTitle) {
    summaryTitle.textContent = isTelemarketingPortal ? "Cabina de seguimiento" : "Seguimiento nativo del equipo";
  }

  if (summaryCopy) {
    summaryCopy.textContent = isTelemarketingPortal
      ? "Aqui se concentra tu cartera asignada. Filtra rapido, encuentra la fila correcta y deja cada seguimiento listo para la siguiente llamada."
      : "Este panel concentra los leads sueltos y el reclutamiento para trabajar seguimiento sin mezclar el programa 4 en 14.";
  }

  if (sheetTitle) {
    sheetTitle.textContent = isTelemarketingPortal ? "Mesa de llamadas" : "Filtra y abre filas del CRM";
  }

  if (sheetCopy) {
    sheetCopy.textContent = isTelemarketingPortal
      ? "Usa busqueda viva, filtros rapidos y la tabla tipo hoja para moverte sin friccion entre llamadas, citas y notas."
      : "Usa filtros simples y toca una fila para abrir su detalle. Aqui se quedan los leads individuales y el reclutamiento.";
  }

  if (telemarketingPanelEyebrow) {
    telemarketingPanelEyebrow.textContent = isTelemarketingPortal ? "Tu pulso" : "Telemarketing";
  }

  if (telemarketingPanelTitle) {
    telemarketingPanelTitle.textContent = isTelemarketingPortal ? "Como viene tu cartera" : "Quien mas mueve el CRM";
  }

  if (representativesPanelEyebrow) {
    representativesPanelEyebrow.textContent = isTelemarketingPortal ? "Representantes" : "Representantes";
  }

  if (representativesPanelTitle) {
    representativesPanelTitle.textContent = isTelemarketingPortal ? "Con quien estas alimentando demos" : "Quien esta cerrando mas";
  }

  if (territoriesPanelEyebrow) {
    territoriesPanelEyebrow.textContent = isTelemarketingPortal ? "Radar" : "Territorio";
  }

  if (territoriesPanelTitle) {
    territoriesPanelTitle.textContent = isTelemarketingPortal ? "Donde esta cayendo mas movimiento" : "Donde se esta moviendo mas";
  }

  const setSummary = summary => {
    const safeSummary = summary || {};
    document.querySelectorAll("[data-crm-total]").forEach(node => {
      node.textContent = String(safeSummary.total || 0);
    });
    document.querySelectorAll("[data-crm-pending-today]").forEach(node => {
      node.textContent = String(safeSummary.pendingToday || 0);
    });
    document.querySelectorAll("[data-crm-appointments]").forEach(node => {
      node.textContent = String(safeSummary.appointments || 0);
    });
    document.querySelectorAll("[data-crm-sales]").forEach(node => {
      node.textContent = String(safeSummary.sales || 0);
    });
    document.querySelectorAll("[data-crm-source-leads]").forEach(node => {
      node.textContent = String(safeSummary.bySource?.lead || 0);
    });
    document.querySelectorAll("[data-crm-source-program]").forEach(node => {
      node.textContent = String(state.programGroupSummary?.totalHosts || safeSummary.bySource?.programa_4_en_14 || 0);
    });
    document.querySelectorAll("[data-crm-source-recruitment]").forEach(node => {
      node.textContent = String(safeSummary.bySource?.reclutamiento || 0);
    });
    document.querySelectorAll("[data-crm-sales-amount]").forEach(node => {
      node.textContent = formatCoachCrmMoney(safeSummary.soldAmount || 0);
    });
    document.querySelectorAll("[data-crm-close-rate]").forEach(node => {
      node.textContent = formatCoachCrmPercent(safeSummary.closeRate || 0);
    });
    document.querySelectorAll("[data-crm-appointment-close-rate]").forEach(node => {
      node.textContent = formatCoachCrmPercent(safeSummary.appointmentCloseRate || 0);
    });
    document.querySelectorAll("[data-crm-no-answer]").forEach(node => {
      node.textContent = String(safeSummary.noAnswerCount || 0);
    });
    document.querySelectorAll("[data-crm-follow-up]").forEach(node => {
      node.textContent = String(safeSummary.followUpCount || 0);
    });
    document.querySelectorAll("[data-crm-territory-count]").forEach(node => {
      node.textContent = String(safeSummary.territoryCount || 0);
    });

    document.querySelectorAll("[data-crm-personal-total]").forEach(node => {
      node.textContent = String(safeSummary.total || 0);
    });
    document.querySelectorAll("[data-crm-personal-today]").forEach(node => {
      node.textContent = String(safeSummary.pendingToday || 0);
    });
    document.querySelectorAll("[data-crm-personal-appointments]").forEach(node => {
      node.textContent = String(safeSummary.appointments || 0);
    });
    document.querySelectorAll("[data-crm-personal-follow-up]").forEach(node => {
      node.textContent = String(safeSummary.followUpCount || 0);
    });
    document.querySelectorAll("[data-crm-personal-close-rate]").forEach(node => {
      node.textContent = formatCoachCrmPercent(safeSummary.closeRate || 0);
    });
    document.querySelectorAll("[data-crm-personal-sold]").forEach(node => {
      node.textContent = formatCoachCrmMoney(safeSummary.soldAmount || 0);
    });

    renderCoachMetricList(
      topTelemarketers,
      isTelemarketingPortal
        ? [
            {
              label: "Pendientes de hoy",
              secondary: `${safeSummary.pendingToday || 0} filas para mover`,
              tertiary: `${safeSummary.followUpCount || 0} seguimiento · ${safeSummary.noAnswerCount || 0} no atendio`
            },
            {
              label: "Cartera activa",
              secondary: `${safeSummary.appointments || 0} citas · ${safeSummary.sales || 0} ventas`,
              tertiary: `${safeSummary.total || 0} registros · ${formatCoachCrmMoney(safeSummary.soldAmount || 0)}`
            }
          ]
        : (safeSummary.topTelemarketers || []).map(item => ({
            label: item.label || "Telemarketing",
            secondary: `${item.sales || 0} ventas · ${formatCoachCrmMoney(item.soldAmount || 0)}`,
            tertiary: `${item.appointments || 0} citas · ${item.total || 0} registros`
          })),
      isTelemarketingPortal ? "Tu pulso aparecera aqui conforme muevas la cartera." : "Todavia no hay telemarketing medible."
    );
    renderCoachMetricList(
      topRepresentatives,
      (safeSummary.topRepresentatives || []).map(item => ({
        label: item.label || "Representante",
        secondary: `${item.sales || 0} ventas · ${formatCoachCrmMoney(item.soldAmount || 0)}`,
        tertiary: `${item.appointments || 0} citas · ${item.completed || 0} completadas`
      })),
      "Todavia no hay representantes medibles."
    );
    renderCoachMetricList(
      topTerritories,
      (safeSummary.topTerritories || []).map(item => ({
        label: item.label || "Territorio",
        secondary: `${item.sales || 0} ventas · ${formatCoachCrmMoney(item.soldAmount || 0)}`,
        tertiary: `${item.appointments || 0} citas · ${item.total || 0} registros`
      })),
      "Todavia no hay territorios medibles."
    );
  };

  const buildQuickCounts = records => {
    const safeRecords = Array.isArray(records) ? records : [];

    return {
      all: safeRecords.length,
      today: safeRecords.filter(
        record => isCoachDateWithinToday(record.nextActionAt) || isCoachDateWithinToday(record.appointmentAt)
      ).length,
      follow_up: safeRecords.filter(record => ["seguimiento", "intentando"].includes(record.status)).length,
      appointments: safeRecords.filter(record =>
        ["cita_agendada", "reagendada", "ya_afuera", "entro_a_casa", "demo_hecha"].includes(record.status)
      ).length,
      no_answer: safeRecords.filter(record => record.status === "no_atendio").length,
      sales: safeRecords.filter(record => record.status === "venta").length
    };
  };

  const crmTelemarketingStatusPriority = {
    ya_afuera: 0,
    entro_a_casa: 1,
    reagendada: 2,
    cita_agendada: 3,
    seguimiento: 4,
    intentando: 5,
    nuevo: 6,
    no_atendio: 7,
    demo_hecha: 8,
    venta: 9,
    no_venta: 10
  };

  const getTelemarketingRecordTime = record => {
    const rawValue = record?.appointmentAt || record?.nextActionAt || record?.createdAt || "";
    const parsedValue = rawValue ? new Date(rawValue).getTime() : Number.NaN;
    return Number.isFinite(parsedValue) ? parsedValue : Number.POSITIVE_INFINITY;
  };

  const sortTelemarketingVisibleRecords = records => {
    const safeRecords = Array.isArray(records) ? [...records] : [];

    return safeRecords.sort((left, right) => {
      const leftTime = getTelemarketingRecordTime(left);
      const rightTime = getTelemarketingRecordTime(right);

      if (leftTime !== rightTime) {
        return leftTime - rightTime;
      }

      const leftStatusPriority = crmTelemarketingStatusPriority[left?.status] ?? 50;
      const rightStatusPriority = crmTelemarketingStatusPriority[right?.status] ?? 50;

      if (leftStatusPriority !== rightStatusPriority) {
        return leftStatusPriority - rightStatusPriority;
      }

      const leftCreatedAt = left?.createdAt ? new Date(left.createdAt).getTime() : 0;
      const rightCreatedAt = right?.createdAt ? new Date(right.createdAt).getTime() : 0;

      if (leftCreatedAt !== rightCreatedAt) {
        return rightCreatedAt - leftCreatedAt;
      }

      return String(left?.id || "").localeCompare(String(right?.id || ""), "es", { sensitivity: "base" });
    });
  };

  const keepCrmRowInView = recordId => {
    if (!recordId) {
      return;
    }

    const matchingRow = Array.from(
      document.querySelectorAll("[data-crm-record-list] [data-crm-record-id], [data-crm-program-group-list] [data-crm-record-id]")
    ).find(
      node => String(node.getAttribute("data-crm-record-id") || "").trim() === String(recordId || "").trim()
    );

    matchingRow?.scrollIntoView({ block: "nearest", behavior: "smooth" });
  };

  const renderQuickFilters = () => {
    const counts = state.quickCounts || {};
    quickFilterButtons.forEach(button => {
      const filterId = String(button.dataset.crmQuickFilter || "").trim();
      button.classList.toggle("is-active", filterId === state.quickFilter);
    });

    document.querySelectorAll("[data-crm-quick-count]").forEach(node => {
      const key = String(node.dataset.crmQuickCount || "").trim();
      node.textContent = String(counts[key] || 0);
    });
  };

  const syncCrmViewTabs = () => {
    viewTabButtons.forEach(button => {
      const tabValue = String(button.dataset.crmViewTab || "").trim();
      const isActive = tabValue === String(sourceFilter.value || "").trim();
      button.classList.toggle("is-active", isActive);
      button.setAttribute("aria-selected", isActive ? "true" : "false");
    });
  };

  const renderCrmPagination = () => {
    if (!crmPaginationWrap || !crmPaginationCopy || !crmPaginationPrev || !crmPaginationNext) {
      return;
    }

    const pagination = state.crmPagination || createDefaultPagination(isTelemarketingPortal ? 120 : 160);
    const shouldShow = Number(pagination.total || 0) > Number(pagination.pageSize || 0);

    crmPaginationWrap.hidden = !shouldShow;

    if (!shouldShow) {
      return;
    }

    const start = pagination.total ? (pagination.page - 1) * pagination.pageSize + 1 : 0;
    const end = Math.min(pagination.total || 0, pagination.page * pagination.pageSize);
    crmPaginationCopy.textContent = `Mostrando ${start}-${end} de ${pagination.total || 0} leads. Pagina ${pagination.page || 1} de ${pagination.totalPages || 1}.`;
    crmPaginationPrev.disabled = !pagination.hasPreviousPage;
    crmPaginationNext.disabled = !pagination.hasNextPage;
  };

  const renderProgramPagination = () => {
    if (!programPaginationWrap || !programPaginationCopy || !programPaginationPrev || !programPaginationNext) {
      return;
    }

    const pagination = state.programPagination || createDefaultPagination(isTelemarketingPortal ? 12 : 18);
    const shouldShow = Number(pagination.total || 0) > Number(pagination.pageSize || 0);

    programPaginationWrap.hidden = !shouldShow;

    if (!shouldShow) {
      return;
    }

    const start = pagination.total ? (pagination.page - 1) * pagination.pageSize + 1 : 0;
    const end = Math.min(pagination.total || 0, pagination.page * pagination.pageSize);
    programPaginationCopy.textContent = `Mostrando ${start}-${end} de ${pagination.total || 0} anfitriones. Pagina ${pagination.page || 1} de ${pagination.totalPages || 1}.`;
    programPaginationPrev.disabled = !pagination.hasPreviousPage;
    programPaginationNext.disabled = !pagination.hasNextPage;
  };

  const matchesQuickFilter = (record, quickFilter) => {
    switch (String(quickFilter || "").trim()) {
      case "today":
        return isCoachDateWithinToday(record.nextActionAt) || isCoachDateWithinToday(record.appointmentAt);
      case "follow_up":
        return ["seguimiento", "intentando"].includes(record.status);
      case "appointments":
        return ["cita_agendada", "reagendada", "ya_afuera", "entro_a_casa", "demo_hecha"].includes(record.status);
      case "no_answer":
        return record.status === "no_atendio";
      case "sales":
        return record.status === "venta";
      default:
        return true;
    }
  };

  const matchesSearchFilter = (record, searchTerm) => {
    const safeSearch = normalizeCoachSearchText(searchTerm);

    if (!safeSearch) {
      return true;
    }

    const haystack = normalizeCoachSearchText(
      [
        record.leadName,
        record.phone,
        record.email,
        record.city,
        record.zipCode,
        record.assignedTelemarketerName,
        record.appointmentRepName,
        record.lastNote,
        record.briefHistory
      ]
        .filter(Boolean)
        .join(" ")
    );

    return haystack.includes(safeSearch);
  };

  const renderAssigneeOptions = () => {
    const options = [`<option value="">Todos</option>`]
      .concat(
        state.assignees.map(
          item => `<option value="${escapeHtml(item.id || "")}">${escapeHtml(item.name || "Cuenta")}</option>`
        )
      )
      .join("");
    const filterValue = String(assigneeFilter.value || "").trim();
    assigneeFilter.innerHTML = options;
    assigneeFilter.value = state.assignees.some(item => item.id === filterValue) ? filterValue : "";

    const assignmentOptions = [`<option value="">Sin asignar</option>`]
      .concat(
        state.assignees.map(
          item =>
            `<option value="${escapeHtml(item.id || "")}">${escapeHtml(
              [item.name || "Cuenta", item.relationLabel || ""].filter(Boolean).join(" · ")
            )}</option>`
        )
      )
      .join("");
    detailTelemarketer.innerHTML = assignmentOptions;
    detailRepresentative.innerHTML = assignmentOptions;
    if (programRepresentativeFilter) {
      const programRepresentativeValue = String(programRepresentativeFilter.value || "").trim();
      programRepresentativeFilter.innerHTML = [`<option value="">Todos</option>`]
        .concat(
          state.assignees.map(
            item =>
              `<option value="${escapeHtml(item.id || "")}">${escapeHtml(
                [item.name || "Cuenta", item.relationLabel || ""].filter(Boolean).join(" · ")
              )}</option>`
          )
        )
        .join("");
      programRepresentativeFilter.value = state.assignees.some(item => item.id === programRepresentativeValue)
        ? programRepresentativeValue
        : "";
    }
  };

  const crmStatusValues = [
    "nuevo",
    "intentando",
    "no_atendio",
    "seguimiento",
    "cita_agendada",
    "reagendada",
    "ya_afuera",
    "entro_a_casa",
    "demo_hecha",
    "venta",
    "no_venta"
  ];

  const buildInlineStatusOptions = currentValue =>
    crmStatusValues
      .map(
        value =>
          `<option value="${escapeHtml(value)}"${value === currentValue ? " selected" : ""}>${escapeHtml(
            formatCoachCrmStatusLabel(value)
          )}</option>`
      )
      .join("");

  const buildInlineNextActionOptions = currentValue =>
    COACH_LEAD_NEXT_ACTION_OPTIONS.map(
      option =>
        `<option value="${escapeHtml(option.value)}"${option.value === currentValue ? " selected" : ""}>${escapeHtml(
          option.label
        )}</option>`
    ).join("");

  const buildInlineAssigneeOptions = currentValue =>
    [`<option value="">Sin asignar</option>`]
      .concat(
        state.assignees.map(
          item =>
            `<option value="${escapeHtml(item.id || "")}"${item.id === currentValue ? " selected" : ""}>${escapeHtml(
              [item.name || "Cuenta", item.relationLabel || ""].filter(Boolean).join(" · ")
            )}</option>`
        )
      )
      .join("");

  const getInlineRowPayload = row => {
    if (!row) {
      return null;
    }

  const nextActionInput = row.querySelector("[data-crm-inline-next-action-at]");
  const nextActionRaw = String(nextActionInput?.value || "").trim();
  const nextActionParsed = parseCoachFlexibleDateTimeValue(nextActionRaw);
  const addressInput = row.querySelector("[data-crm-inline-address]");
  const zipInput = row.querySelector("[data-crm-inline-zip]");
  const areaNotesInput = row.querySelector("[data-crm-inline-area-notes]");
  const birthdayInput = row.querySelector("[data-crm-inline-birthday]");
  const childrenCountInput = row.querySelector("[data-crm-inline-children-count]");
  const telemarketerInput = row.querySelector("[data-crm-inline-telemarketer]");
  const representativeInput = row.querySelector("[data-crm-inline-representative]");

  const payload = {
    status: row.querySelector("[data-crm-inline-status]")?.value || "nuevo",
      assignedTelemarketerUserId:
        telemarketerInput?.value || String(row.getAttribute("data-crm-assigned-telemarketer-id") || "").trim(),
    appointmentRepUserId:
      representativeInput?.value || String(row.getAttribute("data-crm-appointment-rep-id") || "").trim(),
    nextAction: row.querySelector("[data-crm-inline-next-action]")?.value || "",
    nextActionAt: nextActionParsed.iso,
    lastNote: row.querySelector("[data-crm-inline-note]")?.value || "",
    zipCode: zipInput?.value || "",
    areaNotes: areaNotesInput?.value || "",
    birthday: birthdayInput?.value || "",
    childrenCount: childrenCountInput?.value || "",
    _nextActionAtValid: nextActionParsed.valid
  };

    if (addressInput) {
      payload.address = addressInput.value || "";
    }

    return payload;
  };

  const buildInlineQuickActionPayload = (row, actionType) => {
    const payload = getInlineRowPayload(row);

    if (!payload) {
      return { payload: null, error: "No pude leer esa fila del CRM." };
    }

    const normalizedAction = String(actionType || "").trim();

    if (normalizedAction === "no_answer") {
      payload.status = "no_atendio";
      payload.nextAction = payload.nextAction || "llamar";
      return { payload, error: "" };
    }

    if (normalizedAction === "follow_up") {
      payload.status = "seguimiento";
      payload.nextAction = "seguimiento";
      return { payload, error: "" };
    }

    if (normalizedAction === "appointment") {
      if (!payload.nextActionAt) {
        return {
          payload: null,
          error: "Pon fecha y hora en Seguimiento antes de marcar una cita."
        };
      }

      payload.status = ["cita_agendada", "reagendada"].includes(payload.status) ? "reagendada" : "cita_agendada";
      payload.nextAction = "cita";
      return { payload, error: "" };
    }

    return { payload, error: "" };
  };

  const markInlineRowDirty = (row, dirty = true) => {
    if (!row) {
      return;
    }

    row.classList.toggle("is-dirty", dirty);
  };

  const clearInlineAutoSave = row => {
    const recordId = String(row?.getAttribute("data-crm-record-id") || "").trim();

    if (!recordId || !autoSaveTimers.has(recordId)) {
      return;
    }

    window.clearTimeout(autoSaveTimers.get(recordId));
    autoSaveTimers.delete(recordId);
  };

  const shouldDeferRowAutoSave = (row, nextTarget = null) => Boolean(row && nextTarget && row.contains(nextTarget));

  const saveInlineRow = async (row, saveButton, payload, successMessage = "Fila guardada en el CRM.") => {
    const recordId = String(row?.getAttribute("data-crm-record-id") || "").trim();

    if (!recordId) {
      return;
    }

    clearInlineAutoSave(row);

    if (payload && payload._nextActionAtValid === false) {
      setWorkspaceFeedback("No pude leer la fecha. Usa formato MM/DD/YYYY h:mm AM/PM.", "error");
      return;
    }

    const cleanPayload = payload && typeof payload === "object" ? { ...payload } : payload;
    if (cleanPayload && typeof cleanPayload === "object") {
      delete cleanPayload._nextActionAtValid;
    }

    clearWorkspaceFeedback();
    setButtonLoading(saveButton, true, "Guardando...");

    try {
      await apiRequest(`/api/coach/crm/records/${encodeURIComponent(recordId)}`, {
        method: "PATCH",
        body: cleanPayload
      });
      markInlineRowDirty(row, false);
      state.activeRecordId = recordId;
      await loadWorkspace(true);
      keepCrmRowInView(recordId);
      window.dispatchEvent(new CustomEvent("coach-agenda-refresh-request"));
      setWorkspaceFeedback(successMessage, "success");
    } catch (error) {
      setWorkspaceFeedback(error.message || "No pude guardar esa fila.", "error");
    } finally {
      setButtonLoading(saveButton, false);
    }
  };

  const scheduleTelemarketingAutoSave = (row, delay = 900, successMessage = "Cambio guardado.") => {
    if (!isTelemarketingPortal || !row) {
      return;
    }

    const recordId = String(row.getAttribute("data-crm-record-id") || "").trim();

    if (!recordId) {
      return;
    }

    clearInlineAutoSave(row);

    const timerId = window.setTimeout(() => {
      autoSaveTimers.delete(recordId);

      if (!row.classList.contains("is-dirty")) {
        return;
      }

      const saveButton = row.querySelector("[data-crm-inline-save]");
      saveInlineRow(row, saveButton, getInlineRowPayload(row), successMessage);
    }, delay);

    autoSaveTimers.set(recordId, timerId);
  };

  const renderDetail = detail => {
    const record = detail?.record || null;
    const activities = Array.isArray(detail?.activities) ? detail.activities : [];

    if (!record) {
      detailPanel.hidden = true;
      detailEmpty.hidden = false;
      detailName.textContent = "Sin seleccion";
      detailMeta.textContent = "Abre una fila para trabajarla.";
      detailHistory.textContent = "Sin historial breve todavia.";
      detailLastNote.textContent = "Sin nota reciente.";
      if (detailZip) {
        detailZip.value = "";
      }
      if (detailAreaNotes) {
        detailAreaNotes.value = "";
      }
      if (detailBirthday) {
        detailBirthday.value = "";
      }
      if (detailChildrenCount) {
        detailChildrenCount.value = "";
      }
      activityList.innerHTML = '<div class="team-seat-empty">Todavia no hay actividad guardada para esta fila.</div>';
      return;
    }

    const householdSummary = buildCoachCrmHouseholdSummary(record, { includeZip: false });
    detailPanel.hidden = false;
    detailEmpty.hidden = true;
    detailSource.textContent = formatCoachCrmSourceLabel(record.sourceType);
    detailName.textContent = record.leadName || "Registro CRM";
    detailMeta.textContent = [
      record.generatedByName ? `Lead de ${record.generatedByName}` : "",
      record.phone ? formatLeadPhone(record.phone) : "",
      record.email || "",
      formatCoachAgendaAddress(record),
      householdSummary
    ]
      .filter(Boolean)
      .join(" · ");
    detailStatus.textContent = formatCoachCrmStatusLabel(record.status);
    detailStatus.dataset.state = record.statusColor || "blue";
    detailHistory.textContent = record.briefHistory || "Sin historial breve todavia.";
    detailLastNote.textContent = record.lastNote || "Sin nota reciente.";

    if (detailCall) {
      const phoneHref = normalizeLeadPhone(record.phone || "");
      detailCall.hidden = !phoneHref;
      detailCall.href = phoneHref ? `tel:+1${phoneHref}` : "#";
    }

    if (detailEmail) {
      detailEmail.hidden = !record.email;
      detailEmail.href = record.email ? `mailto:${encodeURIComponent(record.email)}` : "#";
    }

    detailStatusInput.value = record.status || "nuevo";
    detailNextAction.innerHTML = COACH_LEAD_NEXT_ACTION_OPTIONS.map(
      option => `<option value="${escapeHtml(option.value)}">${escapeHtml(option.label)}</option>`
    ).join("");
    detailNextAction.value = record.nextAction || "";
    detailNextActionAt.value = formatDateTimeLocalValue(record.nextActionAt);
    if (detailAddress) {
      detailAddress.value = resolveCoachEditableAddressValue(record);
      detailAddress.autocomplete = "street-address";
    }
    if (detailZip) {
      detailZip.value = record.zipCode || "";
    }
    if (detailAreaNotes) {
      detailAreaNotes.value = record.areaNotes || "";
    }
    if (detailBirthday) {
      detailBirthday.value = formatDateOnlyInputValue(record.birthday || "");
    }
    if (detailChildrenCount) {
      detailChildrenCount.value =
        Number.isFinite(Number(record.childrenCount)) && Number(record.childrenCount) >= 0
          ? String(record.childrenCount)
          : "";
    }
    detailTelemarketer.value = record.assignedTelemarketerUserId || "";
    detailRepresentative.value = record.appointmentRepUserId || "";
    detailHistoryInput.value = record.briefHistory || "";
    detailPrivateNotes.value = record.privateNotes || "";
    detailLastNoteInput.value = "";
    detailSaleAmount.value = record.saleAmount ? String(record.saleAmount) : "";

    activityList.innerHTML = activities.length
      ? activities
          .map(
            item => `
              <article class="territory-result-card">
                <strong>${escapeHtml(item.actorName || "Coach")}</strong>
                <span>${escapeHtml(formatDateTimeShort(item.createdAt))}</span>
                <p>${escapeHtml(item.body || "")}</p>
              </article>
            `
          )
          .join("")
      : '<div class="team-seat-empty">Todavia no hay actividad guardada para esta fila.</div>';
  };

  const buildProgramGroupedReferralMarkup = (referral, group) => {
    const phoneHref = normalizeLeadPhone(referral.phone || "");
    const ownerCopy = group?.hostName ? `De parte de ${group.hostName}` : "Programa 4 en 14";
    const locationCopy = formatCoachAgendaAddress({
      address: referral.address || "",
      city: referral.city || "",
      zipCode: referral.zipCode || ""
    });
    const editableAddressValue = resolveCoachEditableAddressValue({
      address: referral.address || "",
      city: referral.city || "",
      zipCode: referral.zipCode || ""
    });
    const householdSummary = buildCoachCrmHouseholdSummary(referral, {
      includeZip: !(locationCopy || referral.zipCode)
    });
    const nextActionPreview = referral.nextActionAt
      ? formatDateTime(referral.nextActionAt)
      : referral.appointmentAt
        ? formatDateTime(referral.appointmentAt)
        : "Sin fecha";

    return `
      <article
        class="crm-grid-row crm-grid-row-telemarketing crm-program-referral-row"
        data-crm-record-id="${escapeHtml(referral.crmRecordId || "")}"
        data-crm-assigned-telemarketer-id="${escapeHtml(referral.assignedTelemarketerUserId || "")}"
        data-crm-appointment-rep-id="${escapeHtml(referral.appointmentRepUserId || "")}"
        data-crm-inline-row
      >
        <span class="crm-status-cell">
          <span class="crm-status-dot" data-tone="${escapeHtml(referral.statusColor || "blue")}"></span>
          <select class="crm-inline-select" data-crm-inline-status>
            ${buildInlineStatusOptions(referral.status || "nuevo")}
          </select>
        </span>
        <span class="crm-tele-block crm-tele-client-block">
          <div class="crm-tele-heading-row">
            <strong>${escapeHtml(referral.fullName || "Sin nombre")}</strong>
            <span class="crm-tele-pill">${escapeHtml(group?.giftSelected || "4 en 14")}</span>
          </div>
          <small>${escapeHtml(referral.phone ? formatLeadPhone(referral.phone) : referral.email || "Sin contacto")}</small>
          <small>${escapeHtml(ownerCopy)}</small>
          <small>${escapeHtml(locationCopy || "Ubicacion pendiente")}</small>
          ${householdSummary ? `<small>${escapeHtml(householdSummary)}</small>` : ""}
          <input
            class="crm-inline-input crm-inline-address-input"
            type="text"
            value="${escapeHtml(editableAddressValue)}"
            placeholder="Direccion o referencia"
            autocomplete="street-address"
            data-crm-inline-address
          />
          <div class="crm-tele-profile-grid">
            <label class="crm-tele-stack">
              <small>ZIP</small>
              <input
                class="crm-inline-input"
                type="text"
                inputmode="numeric"
                maxlength="10"
                value="${escapeHtml(referral.zipCode || "")}"
                placeholder="60623"
                data-crm-inline-zip
              />
            </label>
            <label class="crm-tele-stack">
              <small>Cumple</small>
              <input
                class="crm-inline-input"
                type="date"
                value="${escapeHtml(formatDateOnlyInputValue(referral.birthday || ""))}"
                data-crm-inline-birthday
              />
            </label>
            <label class="crm-tele-stack">
              <small>Hijos</small>
              <input
                class="crm-inline-input"
                type="number"
                min="0"
                step="1"
                value="${
                  Number.isFinite(Number(referral.childrenCount)) && Number(referral.childrenCount) >= 0
                    ? escapeHtml(String(referral.childrenCount))
                    : ""
                }"
                placeholder="0"
                data-crm-inline-children-count
              />
            </label>
            <label class="crm-tele-stack crm-tele-stack-wide">
              <small>Zona / referencia</small>
              <input
                class="crm-inline-input"
                type="text"
                maxlength="240"
                value="${escapeHtml(referral.areaNotes || "")}"
                placeholder="Ej. Esquina, 2do piso, cerca de la escuela"
                data-crm-inline-area-notes
              />
            </label>
          </div>
          <small>${escapeHtml(group?.remainingToReward > 0 ? `Faltan ${group.remainingToReward} demos para el regalo` : "Anfitrion cumplido")}</small>
        </span>
        <span class="crm-tele-block crm-tele-agenda-block">
          <div class="crm-tele-inline-grid">
            <label>
              <small>Representante</small>
              <select class="crm-inline-select" data-crm-inline-representative>
                ${buildInlineAssigneeOptions(referral.appointmentRepUserId || "")}
              </select>
            </label>
            <label>
              <small>Proxima accion</small>
              <select class="crm-inline-select" data-crm-inline-next-action>
                ${buildInlineNextActionOptions(referral.nextAction || "")}
              </select>
            </label>
          </div>
          <label class="crm-tele-stack">
            <small>Seguimiento / cita</small>
            <div class="crm-inline-datetime-wrap">
              <input
                class="crm-inline-input"
                type="datetime-local"
                value="${escapeHtml(formatDateTimeLocalValue(referral.nextActionAt || referral.appointmentAt))}"
                data-crm-inline-next-action-at
              />
              <button type="button" class="nav-button crm-inline-picker-button" data-crm-inline-open-picker>Abrir calendario</button>
            </div>
          </label>
          <small>${escapeHtml(nextActionPreview)}</small>
        </span>
        <span class="crm-tele-block crm-tele-note-block">
          <label class="crm-tele-stack">
            <small>Notas operativas</small>
            <textarea
              class="crm-inline-input crm-inline-textarea"
              rows="4"
              placeholder="${escapeHtml(truncateCoachCrmCell(referral.lastNote || referral.briefHistory || "", 92) || "Nota rapida")}"
              data-crm-inline-note
            >${escapeHtml(referral.lastNote || "")}</textarea>
          </label>
          <small>${escapeHtml(truncateCoachCrmCell(referral.briefHistory || referral.notes || "", 150) || "Sin historial breve")}</small>
        </span>
        <span class="crm-inline-actions crm-inline-actions-telemarketing">
          <span class="crm-inline-action-grid crm-inline-action-grid-telemarketing">
            ${
              phoneHref
                ? `<a class="crm-inline-action-chip" href="tel:+1${escapeHtml(phoneHref)}">Llamar</a>`
                : '<span class="crm-inline-action-chip is-disabled">Sin telefono</span>'
            }
            <button type="button" class="crm-inline-action-chip" data-crm-inline-appointment>Cita</button>
            <button type="button" class="crm-inline-action-chip" data-crm-inline-no-answer>No atendio</button>
            <button type="button" class="crm-inline-action-chip" data-crm-inline-follow-up>Seguimiento</button>
            <button type="button" class="secondary-button" data-crm-inline-open>Detalle</button>
            <button type="button" class="nav-button" data-crm-inline-save>Guardar</button>
          </span>
        </span>
      </article>
    `;
  };

  const toggleCrmManualWrap = (targetWrap, targetToggle, shouldOpen = false) => {
    if (!targetWrap) {
      return;
    }

    targetWrap.hidden = !shouldOpen;
    if (targetToggle) {
      targetToggle.setAttribute("aria-expanded", shouldOpen ? "true" : "false");
    }
  };

  const rebuildCrmManualProgramForm = () => {
    if (!manualProgramReferrals || !manualProgramForm) {
      return;
    }

    manualProgramForm.reset();
    manualProgramReferrals.innerHTML = "";
    for (let index = 0; index < FOURTEEN_SHEET_DEFAULT_REFERRALS; index += 1) {
      manualProgramReferrals.appendChild(createFourteenSheetReferralRow(index + 1));
    }
    const startInput = manualProgramForm.querySelector('[data-fourteen-start-date]');
    const deadlineInput = manualProgramForm.querySelector('[data-fourteen-deadline-date]');
    const noteNode = manualProgramForm.querySelector('[data-fourteen-date-note]');
    if (startInput && !startInput.value) {
      startInput.value = formatDateInputValue(new Date().toISOString());
    }
    if (deadlineInput) {
      deadlineInput.value = addDaysToDateInputValue(startInput?.value || "", 14);
    }
    if (noteNode) {
      noteNode.textContent = startInput?.value && deadlineInput?.value
        ? `Inicia ${formatDateOnlyLabel(startInput.value)} y vence ${formatDateOnlyLabel(deadlineInput.value)}.`
        : "Elige la fecha de inicio y el sistema calcula automaticamente el vencimiento a 14 dias.";
    }
  };

  const matchesProgramGroupSearch = group => {
    const safeSearch = normalizeCoachSearchText(state.programSearchTerm);

    if (!safeSearch) {
      return true;
    }

    const haystack = normalizeCoachSearchText(
      [
        group?.hostName,
        group?.hostPhone,
        group?.giftSelected,
        group?.representativeName,
        group?.notes,
        group?.summary,
        ...(Array.isArray(group?.referrals)
          ? group.referrals.flatMap(referral => [
              referral?.fullName,
              referral?.phone,
              referral?.address,
              referral?.lastNote,
              referral?.briefHistory,
              referral?.appointmentRepName
            ])
          : [])
      ]
        .filter(Boolean)
        .join(" ")
    );

    return haystack.includes(safeSearch);
  };

  const matchesProgramGroupFilters = group => {
    const hostStatusValue = String(programHostStatusFilter?.value || "").trim();
    const referralStatusValue = String(programReferralStatusFilter?.value || "").trim();
    const representativeValue = String(programRepresentativeFilter?.value || "").trim();

    if (hostStatusValue && String(group?.hostStatus || "").trim() !== hostStatusValue) {
      return false;
    }

    const referrals = Array.isArray(group?.referrals) ? group.referrals : [];

    if (referralStatusValue && !referrals.some(referral => String(referral?.status || "").trim() === referralStatusValue)) {
      return false;
    }

    if (
      representativeValue &&
      !referrals.some(
        referral => String(referral?.appointmentRepUserId || "").trim() === representativeValue
      ) &&
      !state.assignees.some(
        item =>
          String(item?.id || "").trim() === representativeValue &&
          String(item?.name || "").trim() === String(group?.representativeName || "").trim()
      )
    ) {
      return false;
    }

    return true;
  };

  const renderProgramGroupMetrics = summary => {
    const totals = summary || {};
    if (programTotalHosts) {
      programTotalHosts.textContent = String(totals.totalHosts || 0);
    }
    if (programTotalReferrals) {
      programTotalReferrals.textContent = String(totals.totalReferrals || 0);
    }
    if (programTotalDemos) {
      programTotalDemos.textContent = String(totals.totalCompletedDemos || 0);
    }
    if (programTotalFulfilled) {
      programTotalFulfilled.textContent = String(totals.fulfilledHosts || 0);
    }
    if (programTotalSales) {
      programTotalSales.textContent = String(totals.totalSales || 0);
    }
  };

  const renderProgramGroups = () => {
    if (!programGroupList || !programGroupsSummary) {
      return;
    }
    const displayedGroups = Array.isArray(state.programGroups) ? state.programGroups : [];
    const summary = state.programGroupSummary || {
      totalHosts: 0,
      openHosts: 0,
      fulfilledHosts: 0,
      totalReferrals: 0,
      totalCompletedDemos: 0,
      totalSales: 0
    };

    renderProgramGroupMetrics(summary);

    if (programGroupsWrap) {
      programGroupsWrap.hidden = false;
    }
    programGroupsSummary.innerHTML = `
      <span class="health-survey-folder-chip">${escapeHtml(String(summary.totalHosts || 0))} anfitriones</span>
      <span class="health-survey-folder-chip">${escapeHtml(String(summary.totalCompletedDemos || 0))} demos hechas</span>
      <span class="health-survey-folder-chip">${escapeHtml(String(summary.fulfilledHosts || 0))} cumplidos</span>
    `;

    if (!displayedGroups.length) {
      programGroupList.innerHTML =
        '<div class="team-seat-empty">No encontre programas 4 en 14 para esta vista.</div>';
      renderProgramPagination();
      return;
    }

    programGroupList.innerHTML = displayedGroups
      .map(group => {
        const deadlineCopy = group.deadlineAt ? formatDateTime(group.deadlineAt) : "Sin fecha";
        const hostPhoneCopy = group.hostPhone ? formatLeadPhone(group.hostPhone) : "Sin telefono";
        const statusTone =
          group.hostStatus === "cumplido" || group.hostStatus === "regalo_entregado"
            ? "green"
            : group.hostStatus === "vencido"
              ? "rose"
              : "amber";

        return `
          <article class="territory-result-card crm-program-host-card">
            <div class="territory-card-head">
              <div>
                <div class="eyebrow">Anfitrion 4 en 14</div>
                <strong>${escapeHtml(group.hostName || "Sin anfitrion")}</strong>
                <p>${escapeHtml([hostPhoneCopy, group.generatedByName ? `Subido por ${group.generatedByName}` : ""].filter(Boolean).join(" · "))}</p>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(statusTone)}">${escapeHtml(
                formatProgram414HostStatusLabel(group.hostStatus)
              )}</span>
            </div>

            <div class="crm-program-host-meta">
              <span class="health-survey-folder-chip">Regalo: ${escapeHtml(group.giftSelected || "Sin regalo")}</span>
              <span class="health-survey-folder-chip">Representante: ${escapeHtml(group.representativeName || "Sin asignar")}</span>
              <span class="health-survey-folder-chip">Periodo: ${escapeHtml(group.startWindow || "Sin periodo")}</span>
              <span class="health-survey-folder-chip">Vence: ${escapeHtml(deadlineCopy)}</span>
              <span class="health-survey-folder-chip">${escapeHtml(String(group.completedDemoCount || 0))}/4 demos</span>
              <span class="health-survey-folder-chip">${escapeHtml(String(group.salesCount || 0))} ventas</span>
              ${
                group.rewardReady
                  ? '<span class="health-survey-folder-chip is-success">Regalo ganado</span>'
                  : `<span class="health-survey-folder-chip">Faltan ${escapeHtml(String(group.remainingToReward || 0))}</span>`
              }
            </div>

            <div class="crm-program-referral-list">
              ${group.referrals
                .map(referral => buildProgramGroupedReferralMarkup(referral, group))
                .join("")}
            </div>
          </article>
        `;
      })
      .join("");
    renderProgramPagination();
  };

  const renderList = () => {
    const visibleRecords = Array.isArray(state.visibleRecords) ? state.visibleRecords : [];

    if (!state.records.length) {
      recordList.innerHTML = '<div class="team-seat-empty">Todavia no hay registros en este CRM.</div>';
      renderCrmPagination();
      return;
    }

    if (!visibleRecords.length) {
      recordList.innerHTML =
        '<div class="team-seat-empty">No encontre filas con esos filtros. Prueba otra busqueda o limpia un filtro rapido.</div>';
      renderCrmPagination();
      return;
    }

    recordList.innerHTML = visibleRecords
      .map(record => {
        const isActive = record.id === state.activeRecordId;
        const cityCopy = formatCoachCrmLocationMeta(record);
        const locationCopy = formatCoachAgendaAddress(record);
        const editableAddressValue = resolveCoachEditableAddressValue(record);
        const householdSummary = buildCoachCrmHouseholdSummary(record, {
          includeZip: !(cityCopy || locationCopy)
        });
        const ownerCopy = record.generatedByName || "Cuenta principal";
        const notePlaceholder = truncateCoachCrmCell(record.lastNote || record.briefHistory || "", 92);
        const phoneHref = normalizeLeadPhone(record.phone || "");
        const nextActionPreview = record.nextActionAt ? formatDateTime(record.nextActionAt) : "Sin fecha";

        if (isTelemarketingPortal) {
          return `
            <article
              class="crm-grid-row crm-grid-row-telemarketing${isActive ? " is-active" : ""}"
              data-crm-record-id="${escapeHtml(record.id || "")}"
              data-crm-assigned-telemarketer-id="${escapeHtml(record.assignedTelemarketerUserId || "")}"
              data-crm-appointment-rep-id="${escapeHtml(record.appointmentRepUserId || "")}"
              data-crm-inline-row
            >
              <span class="crm-status-cell">
                <span class="crm-status-dot" data-tone="${escapeHtml(record.statusColor || "blue")}"></span>
                <select class="crm-inline-select" data-crm-inline-status>
                  ${buildInlineStatusOptions(record.status || "nuevo")}
                </select>
              </span>
              <span class="crm-tele-block crm-tele-client-block">
                <div class="crm-tele-heading-row">
                  <strong>${escapeHtml(record.leadName || "Sin nombre")}</strong>
                  <span class="crm-tele-pill">${escapeHtml(formatCoachCrmSourceLabel(record.sourceType))}</span>
                </div>
                <small>${escapeHtml(record.phone ? formatLeadPhone(record.phone) : record.email || "Sin contacto")}</small>
                <small>${escapeHtml(ownerCopy)}</small>
                <small>${escapeHtml(cityCopy || (locationCopy ? "Direccion lista" : "Ubicacion pendiente"))}</small>
                ${householdSummary ? `<small>${escapeHtml(householdSummary)}</small>` : ""}
                <input
                  class="crm-inline-input crm-inline-address-input"
                  type="text"
                  value="${escapeHtml(editableAddressValue)}"
                  placeholder="Direccion o referencia"
                  autocomplete="street-address"
                  data-crm-inline-address
                />
                <div class="crm-tele-profile-grid">
                  <label class="crm-tele-stack">
                    <small>ZIP</small>
                    <input
                      class="crm-inline-input"
                      type="text"
                      inputmode="numeric"
                      maxlength="10"
                      value="${escapeHtml(record.zipCode || "")}"
                      placeholder="60623"
                      data-crm-inline-zip
                    />
                  </label>
                  <label class="crm-tele-stack">
                    <small>Cumple</small>
                    <input
                      class="crm-inline-input"
                      type="date"
                      value="${escapeHtml(formatDateOnlyInputValue(record.birthday || ""))}"
                      data-crm-inline-birthday
                    />
                  </label>
                  <label class="crm-tele-stack">
                    <small>Hijos</small>
                    <input
                      class="crm-inline-input"
                      type="number"
                      min="0"
                      step="1"
                      value="${
                        Number.isFinite(Number(record.childrenCount)) && Number(record.childrenCount) >= 0
                          ? escapeHtml(String(record.childrenCount))
                          : ""
                      }"
                      placeholder="0"
                      data-crm-inline-children-count
                    />
                  </label>
                  <label class="crm-tele-stack crm-tele-stack-wide">
                    <small>Zona / referencia</small>
                    <input
                      class="crm-inline-input"
                      type="text"
                      maxlength="240"
                      value="${escapeHtml(record.areaNotes || "")}"
                      placeholder="Ej. Casa azul, edificio de ladrillo, cerca de Kedzie"
                      data-crm-inline-area-notes
                    />
                  </label>
                </div>
                <small>${escapeHtml(locationCopy || "Sin direccion todavia")}</small>
              </span>
              <span class="crm-tele-block crm-tele-agenda-block">
                <div class="crm-tele-inline-grid">
                  <label>
                    <small>Representante</small>
                    <select class="crm-inline-select" data-crm-inline-representative>
                      ${buildInlineAssigneeOptions(record.appointmentRepUserId || "")}
                    </select>
                  </label>
                  <label>
                    <small>Proxima accion</small>
                    <select class="crm-inline-select" data-crm-inline-next-action>
                      ${buildInlineNextActionOptions(record.nextAction || "")}
                    </select>
                  </label>
                </div>
                <label class="crm-tele-stack">
                  <small>Seguimiento / cita</small>
                  <div class="crm-inline-datetime-wrap">
                    <input
                      class="crm-inline-input"
                      type="datetime-local"
                      value="${escapeHtml(formatDateTimeLocalValue(record.nextActionAt))}"
                      data-crm-inline-next-action-at
                    />
                    <button type="button" class="nav-button crm-inline-picker-button" data-crm-inline-open-picker>Abrir calendario</button>
                  </div>
                </label>
                <small>${escapeHtml(nextActionPreview)}</small>
              </span>
              <span class="crm-tele-block crm-tele-note-block">
                <label class="crm-tele-stack">
                  <small>Notas operativas</small>
                  <textarea
                    class="crm-inline-input crm-inline-textarea"
                    rows="4"
                    placeholder="${escapeHtml(notePlaceholder || "Nota rapida")}"
                    data-crm-inline-note
                  >${escapeHtml(record.lastNote || "")}</textarea>
                </label>
                <small>${escapeHtml(truncateCoachCrmCell(record.briefHistory || "", 150) || "Sin historial breve")}</small>
              </span>
              <span class="crm-inline-actions crm-inline-actions-telemarketing">
                <span class="crm-inline-action-grid crm-inline-action-grid-telemarketing">
                  ${
                    phoneHref
                      ? `<a class="crm-inline-action-chip" href="tel:+1${escapeHtml(phoneHref)}">Llamar</a>`
                      : '<span class="crm-inline-action-chip is-disabled">Sin telefono</span>'
                  }
                  <button type="button" class="crm-inline-action-chip" data-crm-inline-appointment>Cita</button>
                  <button type="button" class="crm-inline-action-chip" data-crm-inline-no-answer>No atendio</button>
                  <button type="button" class="crm-inline-action-chip" data-crm-inline-follow-up>Seguimiento</button>
                  <button type="button" class="secondary-button" data-crm-inline-open>Detalle</button>
                  <button type="button" class="nav-button" data-crm-inline-save>Guardar</button>
                </span>
              </span>
            </article>
          `;
        }

        return `
          <article
            class="crm-grid-row${isActive ? " is-active" : ""}"
            data-crm-record-id="${escapeHtml(record.id || "")}"
            data-crm-assigned-telemarketer-id="${escapeHtml(record.assignedTelemarketerUserId || "")}"
            data-crm-appointment-rep-id="${escapeHtml(record.appointmentRepUserId || "")}"
            data-crm-inline-row
          >
            <span class="crm-status-cell">
              <span class="crm-status-dot" data-tone="${escapeHtml(record.statusColor || "blue")}"></span>
              <select class="crm-inline-select" data-crm-inline-status>
                ${buildInlineStatusOptions(record.status || "nuevo")}
              </select>
            </span>
            <span>
              <strong>${escapeHtml(record.leadName || "Sin nombre")}</strong>
              <small>${escapeHtml(record.phone ? formatLeadPhone(record.phone) : record.email || "Sin contacto")}</small>
              <small>${escapeHtml(`Lead de ${ownerCopy}`)}</small>
            </span>
            <span>${escapeHtml(formatCoachCrmSourceLabel(record.sourceType))}</span>
            <span>
              <strong>${escapeHtml(record.city || "Sin ciudad")}</strong>
              <small>${escapeHtml(locationCopy || "Ubicacion pendiente")}</small>
            </span>
            <span>
              <select class="crm-inline-select" data-crm-inline-telemarketer>
                ${buildInlineAssigneeOptions(record.assignedTelemarketerUserId || "")}
              </select>
            </span>
            <span>
              <select class="crm-inline-select" data-crm-inline-representative>
                ${buildInlineAssigneeOptions(record.appointmentRepUserId || "")}
              </select>
            </span>
            <span>
              <select class="crm-inline-select" data-crm-inline-next-action>
                ${buildInlineNextActionOptions(record.nextAction || "")}
              </select>
              <small>${escapeHtml(record.lastContactAt ? `Ultimo toque ${formatDateTimeShort(record.lastContactAt)}` : "Sin toque reciente")}</small>
            </span>
            <span>
              <input
                class="crm-inline-input"
                type="datetime-local"
                value="${escapeHtml(formatDateTimeLocalValue(record.nextActionAt))}"
                data-crm-inline-next-action-at
              />
              <small>${escapeHtml(nextActionPreview)}</small>
            </span>
            <span>
              <input
                class="crm-inline-input"
                type="text"
                value="${escapeHtml(record.lastNote || "")}"
                placeholder="${escapeHtml(notePlaceholder || "Nota rapida")}"
                data-crm-inline-note
              />
              <small>${escapeHtml(truncateCoachCrmCell(record.briefHistory || "", 74) || "Sin historial breve")}</small>
            </span>
            <span class="crm-inline-actions">
              <span class="crm-inline-action-grid">
                ${
                  phoneHref
                    ? `<a class="crm-inline-action-chip" href="tel:+1${escapeHtml(phoneHref)}">Llamar</a>`
                    : '<span class="crm-inline-action-chip is-disabled">Sin telefono</span>'
                }
                <button type="button" class="crm-inline-action-chip" data-crm-inline-appointment>Cita</button>
                <button type="button" class="crm-inline-action-chip" data-crm-inline-no-answer>No atendio</button>
                <button type="button" class="crm-inline-action-chip" data-crm-inline-follow-up>Seguimiento</button>
              </span>
              <span class="crm-inline-action-grid crm-inline-action-grid-meta">
                <button type="button" class="secondary-button" data-crm-inline-open>Detalle</button>
                <button type="button" class="nav-button" data-crm-inline-save>Guardar</button>
              </span>
            </span>
          </article>
        `;
      })
      .join("");
    renderCrmPagination();
  };

  const applyClientFilters = async (preserveActive = true) => {
    const filteredRecords = Array.isArray(state.records) ? [...state.records] : [];
    state.visibleRecords = isTelemarketingPortal ? sortTelemarketingVisibleRecords(filteredRecords) : filteredRecords;
    renderQuickFilters();

    const nextActiveId =
      preserveActive && state.visibleRecords.some(item => item.id === state.activeRecordId)
        ? state.activeRecordId
        : state.visibleRecords[0]?.id || "";
    const activeChanged = nextActiveId !== state.activeRecordId;
    state.activeRecordId = nextActiveId;
    renderList();

    if (!nextActiveId) {
      state.activeDetail = null;
      renderDetail(null);
      return;
    }

    if (activeChanged || !state.activeDetail?.record || state.activeDetail.record.id !== nextActiveId) {
      await loadDetail(nextActiveId);
    } else {
      renderDetail(state.activeDetail);
    }

    renderList();
  };

  const buildQuery = () => {
    const params = new URLSearchParams();
    if (sourceFilter.value) {
      params.set("sourceType", sourceFilter.value);
    }
    if (statusFilter.value) {
      params.set("status", statusFilter.value);
    }
    if (assigneeFilter.value) {
      params.set("assignedToUserId", assigneeFilter.value);
    }
    if (state.searchTerm) {
      params.set("search", state.searchTerm);
    }
    if (state.quickFilter && state.quickFilter !== "all") {
      params.set("quickFilter", state.quickFilter);
    }
    params.set("page", String(state.crmPagination.page || 1));
    params.set("pageSize", String(state.crmPagination.pageSize || (isTelemarketingPortal ? 120 : 160)));
    params.set("excludeSourceType", "programa_4_en_14");
    return params.toString();
  };

  const buildProgramQuery = () => {
    const params = new URLSearchParams();

    if (state.programSearchTerm) {
      params.set("search", state.programSearchTerm);
    }
    if (programHostStatusFilter?.value) {
      params.set("hostStatus", programHostStatusFilter.value);
    }
    if (programReferralStatusFilter?.value) {
      params.set("referralStatus", programReferralStatusFilter.value);
    }
    if (programRepresentativeFilter?.value) {
      params.set("representativeUserId", programRepresentativeFilter.value);
    }

    params.set("page", String(state.programPagination.page || 1));
    params.set("pageSize", String(state.programPagination.pageSize || (isTelemarketingPortal ? 12 : 18)));
    return params.toString();
  };

  const loadDetail = async recordId => {
    if (!recordId) {
      state.activeRecordId = "";
      state.activeDetail = null;
      renderDetail(null);
      renderList();
      return;
    }

    const data = await apiRequest(`/api/coach/crm/records/${encodeURIComponent(recordId)}`);
    state.activeRecordId = recordId;
    state.activeDetail = data || null;
    renderDetail(state.activeDetail);
    renderList();
  };

  const loadCrmWorkspace = async (preserveActive = true) => {
    const query = buildQuery();
    const data = await apiRequest(`/api/coach/crm/records${query ? `?${query}` : ""}`);
    state.summary = data.summary || null;
    state.quickCounts = data.quickCounts || {
      all: 0,
      today: 0,
      follow_up: 0,
      appointments: 0,
      no_answer: 0,
      sales: 0
    };
    state.records = Array.isArray(data.records)
      ? data.records.filter(record => String(record?.sourceType || "").trim() !== "programa_4_en_14")
      : [];
    state.assignees = Array.isArray(data.assignees) ? data.assignees : [];
    state.crmPagination = data.pagination || createDefaultPagination(isTelemarketingPortal ? 120 : 160);
    syncCrmViewTabs();
    setSummary(state.summary);
    renderAssigneeOptions();
    await applyClientFilters(preserveActive);
  };

  const loadProgramGroups = async () => {
    const query = buildProgramQuery();
    const data = await apiRequest(`/api/coach/crm/program-4-in-14/groups${query ? `?${query}` : ""}`);
    state.programGroups = Array.isArray(data?.groups) ? data.groups : [];
    state.programGroupSummary = data?.summary || {
      totalHosts: 0,
      openHosts: 0,
      fulfilledHosts: 0,
      totalReferrals: 0,
      totalCompletedDemos: 0,
      totalSales: 0
    };
    state.programPagination = data?.pagination || createDefaultPagination(isTelemarketingPortal ? 12 : 18);
    setSummary(state.summary);
    renderProgramGroups();
  };

  let workspaceLoading = null, workspaceLoadedAt = 0;
  const loadWorkspace = async (preserveActive = true) => {
    const loading = Promise.all([loadCrmWorkspace(preserveActive), loadProgramGroups()]);
    workspaceLoading = loading;
    try { await loading; workspaceLoadedAt = Date.now(); } finally { if (workspaceLoading === loading) workspaceLoading = null; }
  };

  if (!user) {
    setSummary(null);
    renderQuickFilters();
    renderList();
    renderDetail(null);
    renderProgramGroups();
    renderCrmPagination();
    renderProgramPagination();
    return;
  }

  [sourceFilter, statusFilter, assigneeFilter].forEach(select => {
    select?.addEventListener("change", () => {
      state.crmPagination.page = 1;
      clearWorkspaceFeedback();
      loadCrmWorkspace(false).catch(error => {
        setWorkspaceFeedback(error.message || "No pude actualizar el CRM.", "error");
      });
    });
  });

  viewTabButtons.forEach(button => {
    button.addEventListener("click", () => {
      const nextValue = String(button.dataset.crmViewTab || "").trim();
      sourceFilter.value = nextValue;
      state.crmPagination.page = 1;
      clearWorkspaceFeedback();
      loadCrmWorkspace(false).catch(error => {
        setWorkspaceFeedback(error.message || "No pude cambiar esa vista del CRM.", "error");
      });
    });
  });

  searchFilter?.addEventListener("input", () => {
    state.searchTerm = String(searchFilter.value || "").trim();
    state.crmPagination.page = 1;
    clearTimeout(crmSearchTimer);
    crmSearchTimer = window.setTimeout(() => {
      loadCrmWorkspace(false).catch(error => {
        setWorkspaceFeedback(error.message || "No pude aplicar la busqueda del CRM.", "error");
      });
    }, 220);
  });

  quickFilterButtons.forEach(button => {
    button.addEventListener("click", () => {
      state.quickFilter = String(button.dataset.crmQuickFilter || "all").trim() || "all";
      state.crmPagination.page = 1;
      loadCrmWorkspace(false).catch(error => {
        setWorkspaceFeedback(error.message || "No pude aplicar ese filtro rapido.", "error");
      });
    });
  });

  [programHostStatusFilter, programReferralStatusFilter, programRepresentativeFilter].forEach(select => {
    select?.addEventListener("change", () => {
      state.programPagination.page = 1;
      loadProgramGroups().catch(error => {
        setWorkspaceFeedback(error.message || "No pude actualizar el 4 en 14.", "error");
      });
    });
  });

  programSearchInput?.addEventListener("input", () => {
    state.programSearchTerm = String(programSearchInput.value || "").trim();
    state.programPagination.page = 1;
    clearTimeout(programSearchTimer);
    programSearchTimer = window.setTimeout(() => {
      loadProgramGroups().catch(error => {
        setWorkspaceFeedback(error.message || "No pude buscar dentro de 4 en 14.", "error");
      });
    }, 220);
  });

  refreshButton?.addEventListener("click", async () => {
    clearWorkspaceFeedback();
    setButtonLoading(refreshButton, true, "Actualizando...");

    try {
      await loadCrmWorkspace(true);
      setWorkspaceFeedback("CRM actualizado.", "success");
    } catch (error) {
      setWorkspaceFeedback(error.message || "No pude actualizar el CRM.", "error");
    } finally {
      setButtonLoading(refreshButton, false);
    }
  });

  programRefreshButton?.addEventListener("click", async () => {
    clearWorkspaceFeedback();
    setButtonLoading(programRefreshButton, true, "Actualizando...");

    try {
      await loadProgramGroups();
      setWorkspaceFeedback("Vista 4 en 14 actualizada.", "success");
    } catch (error) {
      setWorkspaceFeedback(error.message || "No pude actualizar el 4 en 14.", "error");
    } finally {
      setButtonLoading(programRefreshButton, false);
    }
  });

  document.querySelectorAll('[data-coach-workspace-tab="program414"]').forEach(button => {
    button.addEventListener("click", () => {
      loadProgramGroups().catch(error => {
        setWorkspaceFeedback(error.message || "No pude cargar el 4 en 14.", "error");
      });
    });
  });

  crmPaginationPrev?.addEventListener("click", () => {
    if (!state.crmPagination.hasPreviousPage) {
      return;
    }
    state.crmPagination.page = Math.max(1, Number(state.crmPagination.page || 1) - 1);
    loadCrmWorkspace(false).catch(error => {
      setWorkspaceFeedback(error.message || "No pude cambiar la pagina del CRM.", "error");
    });
  });

  crmPaginationNext?.addEventListener("click", () => {
    if (!state.crmPagination.hasNextPage) {
      return;
    }
    state.crmPagination.page = Number(state.crmPagination.page || 1) + 1;
    loadCrmWorkspace(false).catch(error => {
      setWorkspaceFeedback(error.message || "No pude cambiar la pagina del CRM.", "error");
    });
  });

  programPaginationPrev?.addEventListener("click", () => {
    if (!state.programPagination.hasPreviousPage) {
      return;
    }
    state.programPagination.page = Math.max(1, Number(state.programPagination.page || 1) - 1);
    loadProgramGroups().catch(error => {
      setWorkspaceFeedback(error.message || "No pude cambiar la pagina de 4 en 14.", "error");
    });
  });

  programPaginationNext?.addEventListener("click", () => {
    if (!state.programPagination.hasNextPage) {
      return;
    }
    state.programPagination.page = Number(state.programPagination.page || 1) + 1;
    loadProgramGroups().catch(error => {
      setWorkspaceFeedback(error.message || "No pude cambiar la pagina de 4 en 14.", "error");
    });
  });

  recordList.addEventListener("click", event => {
    const saveButton = event.target.closest("[data-crm-inline-save]");

    if (saveButton) {
      const row = saveButton.closest("[data-crm-inline-row]");
      saveInlineRow(row, saveButton, getInlineRowPayload(row), "Fila guardada en el CRM.");
      return;
    }

    const openPickerButton = event.target.closest("[data-crm-inline-open-picker]");

    if (openPickerButton) {
      const row = openPickerButton.closest("[data-crm-inline-row]");
      const dateInput = row?.querySelector("[data-crm-inline-next-action-at]");
      openCoachDateTimeInputPicker(dateInput);
      return;
    }

    const quickActionButton = event.target.closest(
      "[data-crm-inline-no-answer], [data-crm-inline-follow-up], [data-crm-inline-appointment]"
    );

    if (quickActionButton) {
      const row = quickActionButton.closest("[data-crm-inline-row]");
      const actionType = quickActionButton.hasAttribute("data-crm-inline-no-answer")
        ? "no_answer"
        : quickActionButton.hasAttribute("data-crm-inline-follow-up")
          ? "follow_up"
          : "appointment";
      const { payload, error } = buildInlineQuickActionPayload(row, actionType);

      if (error) {
        setWorkspaceFeedback(error, "error");
        return;
      }

      const successMessage =
        actionType === "no_answer"
          ? "Fila marcada como No atendio."
          : actionType === "follow_up"
            ? "Fila movida a Seguimiento."
            : "Cita marcada y enviada a Agenda.";
      saveInlineRow(row, quickActionButton, payload, successMessage);
      return;
    }

    const openButton = event.target.closest("[data-crm-inline-open]");

    if (openButton) {
      const row = openButton.closest("[data-crm-inline-row]");
      const recordId = String(row?.getAttribute("data-crm-record-id") || "").trim();

      if (!recordId) {
        return;
      }

      clearMessage(detailFeedback);
      loadDetail(recordId).catch(error => {
        setMessage(detailFeedback, error.message || "No pude abrir ese registro.", "error");
      });
      return;
    }

    if (event.target.closest("select, input, textarea, button, a")) {
      return;
    }

    const button = event.target.closest("[data-crm-record-id]");

    if (!button) {
      return;
    }

    clearMessage(detailFeedback);
    loadDetail(String(button.getAttribute("data-crm-record-id") || "").trim()).catch(error => {
      setMessage(detailFeedback, error.message || "No pude abrir ese registro.", "error");
    });
  });

  recordList.addEventListener("input", event => {
    const row = event.target.closest("[data-crm-inline-row]");

    if (
      !row ||
      !event.target.closest(
        "[data-crm-inline-note], [data-crm-inline-next-action-at], [data-crm-inline-address], [data-crm-inline-zip], [data-crm-inline-area-notes], [data-crm-inline-birthday], [data-crm-inline-children-count]"
      )
    ) {
      return;
    }

    markInlineRowDirty(row, true);
  });

  recordList.addEventListener("change", event => {
    const row = event.target.closest("[data-crm-inline-row]");

    if (
      !row ||
      !event.target.closest(
        "[data-crm-inline-status], [data-crm-inline-telemarketer], [data-crm-inline-representative], [data-crm-inline-next-action], [data-crm-inline-next-action-at], [data-crm-inline-birthday]"
      )
    ) {
      return;
    }

    markInlineRowDirty(row, true);
    scheduleTelemarketingAutoSave(row, 120, "Cambio guardado.");
  });

  recordList.addEventListener(
    "blur",
    event => {
      const row = event.target.closest("[data-crm-inline-row]");

      if (
        !row ||
        !event.target.closest(
          "[data-crm-inline-note], [data-crm-inline-next-action-at], [data-crm-inline-address], [data-crm-inline-zip], [data-crm-inline-area-notes], [data-crm-inline-birthday], [data-crm-inline-children-count]"
        )
      ) {
        return;
      }

      if (shouldDeferRowAutoSave(row, event.relatedTarget)) {
        return;
      }

      if (!row.classList.contains("is-dirty")) {
        return;
      }

      scheduleTelemarketingAutoSave(row, 180, "Cambio guardado.");
    },
    true
  );

  recordList.addEventListener("keydown", event => {
    const noteInput = event.target.closest("[data-crm-inline-note]");

    if (!noteInput || event.key !== "Enter") {
      return;
    }

    if (noteInput.tagName === "TEXTAREA" && !event.metaKey && !event.ctrlKey) {
      return;
    }

    if (event.shiftKey) {
      return;
    }

    event.preventDefault();
    const row = noteInput.closest("[data-crm-inline-row]");
    const saveButton = row?.querySelector("[data-crm-inline-save]");
    saveButton?.click();
  });

  programGroupList?.addEventListener("click", event => {
    const saveButton = event.target.closest("[data-crm-inline-save]");

    if (saveButton) {
      const row = saveButton.closest("[data-crm-inline-row]");
      saveInlineRow(row, saveButton, getInlineRowPayload(row), "Referencia guardada en 4 en 14.");
      return;
    }

    const openPickerButton = event.target.closest("[data-crm-inline-open-picker]");

    if (openPickerButton) {
      const row = openPickerButton.closest("[data-crm-inline-row]");
      const dateInput = row?.querySelector("[data-crm-inline-next-action-at]");
      openCoachDateTimeInputPicker(dateInput);
      return;
    }

    const quickActionButton = event.target.closest(
      "[data-crm-inline-no-answer], [data-crm-inline-follow-up], [data-crm-inline-appointment]"
    );

    if (quickActionButton) {
      const row = quickActionButton.closest("[data-crm-inline-row]");
      const actionType = quickActionButton.hasAttribute("data-crm-inline-no-answer")
        ? "no_answer"
        : quickActionButton.hasAttribute("data-crm-inline-follow-up")
          ? "follow_up"
          : "appointment";
      const { payload, error } = buildInlineQuickActionPayload(row, actionType);

      if (error) {
        setWorkspaceFeedback(error, "error");
        return;
      }

      const successMessage =
        actionType === "no_answer"
          ? "Referencia marcada como No atendio."
          : actionType === "follow_up"
            ? "Referencia movida a Seguimiento."
            : "Cita marcada dentro de 4 en 14.";
      saveInlineRow(row, quickActionButton, payload, successMessage);
      return;
    }

    const openButton = event.target.closest("[data-crm-inline-open]");

    if (openButton) {
      const row = openButton.closest("[data-crm-inline-row]");
      const recordId = String(row?.getAttribute("data-crm-record-id") || "").trim();

      if (!recordId) {
        return;
      }

      clearMessage(detailFeedback);
      loadDetail(recordId).catch(error => {
        setMessage(detailFeedback, error.message || "No pude abrir esa referencia.", "error");
      });
    }
  });

  programGroupList?.addEventListener("input", event => {
    const row = event.target.closest("[data-crm-inline-row]");

    if (
      !row ||
      !event.target.closest(
        "[data-crm-inline-note], [data-crm-inline-next-action-at], [data-crm-inline-address], [data-crm-inline-zip], [data-crm-inline-area-notes], [data-crm-inline-birthday], [data-crm-inline-children-count]"
      )
    ) {
      return;
    }

    markInlineRowDirty(row, true);
  });

  programGroupList?.addEventListener("change", event => {
    const row = event.target.closest("[data-crm-inline-row]");

    if (
      !row ||
      !event.target.closest(
        "[data-crm-inline-status], [data-crm-inline-telemarketer], [data-crm-inline-representative], [data-crm-inline-next-action], [data-crm-inline-next-action-at], [data-crm-inline-birthday]"
      )
    ) {
      return;
    }

    markInlineRowDirty(row, true);
    scheduleTelemarketingAutoSave(row, 120, "Cambio guardado.");
  });

  programGroupList?.addEventListener(
    "blur",
    event => {
      const row = event.target.closest("[data-crm-inline-row]");

      if (
        !row ||
        !event.target.closest(
          "[data-crm-inline-note], [data-crm-inline-next-action-at], [data-crm-inline-address], [data-crm-inline-zip], [data-crm-inline-area-notes], [data-crm-inline-birthday], [data-crm-inline-children-count]"
        )
      ) {
        return;
      }

      if (shouldDeferRowAutoSave(row, event.relatedTarget)) {
        return;
      }

      if (!row.classList.contains("is-dirty")) {
        return;
      }

      scheduleTelemarketingAutoSave(row, 180, "Cambio guardado.");
    },
    true
  );

  programGroupList?.addEventListener("keydown", event => {
    const noteInput = event.target.closest("[data-crm-inline-note]");

    if (!noteInput || event.key !== "Enter") {
      return;
    }

    if (noteInput.tagName === "TEXTAREA" && !event.metaKey && !event.ctrlKey) {
      return;
    }

    if (event.shiftKey) {
      return;
    }

    event.preventDefault();
    const row = noteInput.closest("[data-crm-inline-row]");
    const saveButton = row?.querySelector("[data-crm-inline-save]");
    saveButton?.click();
  });

  manualLeadToggle?.addEventListener("click", () => {
    const shouldOpen = manualLeadWrap?.hidden;
    toggleCrmManualWrap(manualLeadWrap, manualLeadToggle, shouldOpen);
    if (shouldOpen) {
      toggleCrmManualWrap(manualProgramWrap, manualProgramToggle, false);
    }
  });

  manualLeadClose?.addEventListener("click", () => {
    toggleCrmManualWrap(manualLeadWrap, manualLeadToggle, false);
  });

  manualProgramToggle?.addEventListener("click", () => {
    const shouldOpen = manualProgramWrap?.hidden;
    toggleCrmManualWrap(manualProgramWrap, manualProgramToggle, shouldOpen);
    if (shouldOpen) {
      toggleCrmManualWrap(manualLeadWrap, manualLeadToggle, false);
    }
  });

  manualProgramClose?.addEventListener("click", () => {
    toggleCrmManualWrap(manualProgramWrap, manualProgramToggle, false);
  });

  manualProgramAdd?.addEventListener("click", () => {
    if (!manualProgramReferrals) {
      return;
    }

    const currentCount = manualProgramReferrals.querySelectorAll("[data-fourteen-referral-row]").length;

    if (currentCount >= FOURTEEN_SHEET_MAX_REFERRALS) {
      return;
    }

    manualProgramReferrals.appendChild(createFourteenSheetReferralRow(currentCount + 1));
  });

  manualProgramForm?.querySelector('[data-fourteen-start-date]')?.addEventListener("change", () => {
    const startInput = manualProgramForm.querySelector('[data-fourteen-start-date]');
    const deadlineInput = manualProgramForm.querySelector('[data-fourteen-deadline-date]');
    const noteNode = manualProgramForm.querySelector('[data-fourteen-date-note]');
    if (deadlineInput) {
      deadlineInput.value = addDaysToDateInputValue(startInput?.value || "", 14);
    }
    if (noteNode) {
      noteNode.textContent = startInput?.value && deadlineInput?.value
        ? `Inicia ${formatDateOnlyLabel(startInput.value)} y vence ${formatDateOnlyLabel(deadlineInput.value)}.`
        : "Elige la fecha de inicio y el sistema calcula automaticamente el vencimiento a 14 dias.";
    }
  });

  manualLeadForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(manualLeadFeedback);

    const submitButton = manualLeadForm.querySelector('button[type="submit"]');
    const formData = new FormData(manualLeadForm);

    setButtonLoading(submitButton, true, "Guardando...");

    try {
      await apiRequest("/api/coach/leads", {
        method: "POST",
        body: {
          fullName: formData.get("fullName"),
          phone: formData.get("phone"),
          city: formData.get("city"),
          zipCode: formData.get("zipCode"),
          birthday: formData.get("birthday"),
          childrenCount: formData.get("childrenCount"),
          areaNotes: formData.get("areaNotes"),
          interest: formData.get("interest"),
          notes: formData.get("notes"),
          consentGiven: true,
          source: "captura_manual"
        }
      });

      manualLeadForm.reset();
      toggleCrmManualWrap(manualLeadWrap, manualLeadToggle, false);
      await loadWorkspace(true);
      setWorkspaceFeedback("Lead manual guardado en el CRM.", "success");
    } catch (error) {
      setMessage(manualLeadFeedback, error.message || "No pude guardar ese lead manual.", "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  manualProgramForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(manualProgramFeedback);

    const submitButton = manualProgramForm.querySelector('button[type="submit"]');
    const formData = new FormData(manualProgramForm);
    const referrals = Array.from(manualProgramReferrals?.querySelectorAll("[data-fourteen-referral-row]") || [])
      .map((row, index) => ({
        fullName: row.querySelector(`[name="referralName${index + 1}"]`)?.value || "",
        phone: row.querySelector(`[name="referralPhone${index + 1}"]`)?.value || "",
        city: row.querySelector(`[name="referralCity${index + 1}"]`)?.value || "",
        relationship: row.querySelector(`[name="referralRelationship${index + 1}"]`)?.value || "",
        address: row.querySelector(`[name="referralAddress${index + 1}"]`)?.value || "",
        notes: row.querySelector(`[name="referralNotes${index + 1}"]`)?.value || ""
      }))
      .filter(item => item.fullName || item.phone || item.address || item.notes);

    setButtonLoading(submitButton, true, "Guardando...");

    try {
      await apiRequest("/api/coach/program-4-in-14", {
        method: "POST",
        body: {
          hostName: formData.get("hostName"),
          hostPhone: formData.get("hostPhone"),
          giftSelected: formData.get("giftSelected"),
          representativeName: formData.get("representativeName"),
          startDate: formData.get("startDate"),
          deadlineDate: formData.get("deadlineDate"),
          notes: formData.get("notes"),
          referrals
        }
      });

      rebuildCrmManualProgramForm();
      toggleCrmManualWrap(manualProgramWrap, manualProgramToggle, false);
      setCoachWorkspaceTab("program414");
      await loadWorkspace(false);
      setWorkspaceFeedback("Programa 4 en 14 guardado y agrupado en su tablero.", "success");
    } catch (error) {
      setMessage(manualProgramFeedback, error.message || "No pude guardar ese 4 en 14.", "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  detailPanel.addEventListener("click", event => {
    const toolButton = event.target.closest("[data-crm-open-tool]");

    if (!toolButton || !state.activeDetail?.record) {
      return;
    }

    const tool = String(toolButton.getAttribute("data-crm-open-tool") || "").trim();
    openCoachCrmLinkedTool(tool, state.activeDetail.record);
  });

  detailForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(detailFeedback);

    if (!state.activeRecordId) {
      setMessage(detailFeedback, "Selecciona una fila antes de guardar.", "error");
      return;
    }

    setButtonLoading(detailSave, true, "Guardando...");

    try {
      const formData = new FormData(detailForm);
      const nextActionAtValue = String(formData.get("nextActionAt") || "").trim();
      const payload = {
        status: formData.get("status"),
        nextAction: formData.get("nextAction"),
        nextActionAt: nextActionAtValue ? new Date(nextActionAtValue).toISOString() : "",
        address: formData.get("address"),
        zipCode: formData.get("zipCode"),
        areaNotes: formData.get("areaNotes"),
        birthday: formData.get("birthday"),
        childrenCount: formData.get("childrenCount"),
        assignedTelemarketerUserId: formData.get("assignedTelemarketerUserId"),
        appointmentRepUserId: formData.get("appointmentRepUserId"),
        briefHistory: formData.get("briefHistory"),
        privateNotes: formData.get("privateNotes"),
        lastNote: formData.get("lastNote"),
        saleAmount: formData.get("saleAmount")
      };
      const data = await apiRequest(`/api/coach/crm/records/${encodeURIComponent(state.activeRecordId)}`, {
        method: "PATCH",
        body: payload
      });
      state.activeDetail = data || null;
      renderDetail(state.activeDetail);
      await loadWorkspace(true);
      window.dispatchEvent(new CustomEvent("coach-agenda-refresh-request"));
      setMessage(detailFeedback, "Seguimiento guardado en el CRM.", "success");
    } catch (error) {
      setMessage(detailFeedback, error.message || "No pude guardar este seguimiento.", "error");
    } finally {
      setButtonLoading(detailSave, false);
    }
  });

  window.addEventListener("coach-crm-refresh-request", event => {
    // Al abrir, la cola sin conexión avisa aunque no haya subido nada: si el CRM se está cargando o se acaba de
    // cargar, no se pide dos veces (sin envíos nuevos no cambió nada).
    if (event.detail?.synced === 0 && (workspaceLoading || Date.now() - workspaceLoadedAt < 5000)) return;
    loadWorkspace(true).catch(error => {
      setWorkspaceFeedback(error.message || "No pude actualizar el CRM.", "error");
    });
  });

  rebuildCrmManualProgramForm();
  toggleCrmManualWrap(manualLeadWrap, manualLeadToggle, false);
  toggleCrmManualWrap(manualProgramWrap, manualProgramToggle, false);

  loadWorkspace(true).catch(error => {
    setWorkspaceFeedback(error.message || "No pude cargar el CRM.", "error");
  });
}

function initCoachAgendaWorkspace(user = null) {
  const feedbackNode = document.querySelector("[data-agenda-feedback]");
  const refreshButton = document.querySelector("[data-agenda-refresh]");
  const todayList = document.querySelector("[data-agenda-today-list]");
  const weekList = document.querySelector("[data-agenda-week-list]");
  const topRepresentatives = document.querySelector("[data-agenda-top-representatives]");

  if (!feedbackNode || !todayList || !weekList) {
    return;
  }

  const state = {
    records: []
  };

  const setSummary = summary => {
    const safeSummary = summary || {};
    document.querySelectorAll("[data-agenda-today]").forEach(node => {
      node.textContent = String(safeSummary.today || 0);
    });
    document.querySelectorAll("[data-agenda-week]").forEach(node => {
      node.textContent = String(safeSummary.week || 0);
    });
    document.querySelectorAll("[data-agenda-pending-results]").forEach(node => {
      node.textContent = String(safeSummary.pendingResults || 0);
    });
    document.querySelectorAll("[data-agenda-outside]").forEach(node => {
      node.textContent = String(safeSummary.outside || 0);
    });
    document.querySelectorAll("[data-agenda-inside]").forEach(node => {
      node.textContent = String(safeSummary.inside || 0);
    });
    document.querySelectorAll("[data-agenda-completed-week]").forEach(node => {
      node.textContent = String(safeSummary.completedWeek || 0);
    });
    document.querySelectorAll("[data-agenda-sales-week]").forEach(node => {
      node.textContent = String(safeSummary.salesWeek || 0);
    });
    document.querySelectorAll("[data-agenda-sold-week-amount]").forEach(node => {
      node.textContent = formatCoachCrmMoney(safeSummary.soldWeekAmount || 0);
    });

    renderCoachMetricList(
      topRepresentatives,
      (safeSummary.topRepresentatives || []).map(item => ({
        label: item.label || "Representante",
        secondary: `${item.sales || 0} ventas · ${formatCoachCrmMoney(item.soldAmount || 0)}`,
        tertiary: `${item.appointments || 0} citas · ${item.completed || 0} completadas`
      })),
      "Todavia no hay representantes medibles esta semana."
    );
  };

  const renderList = (target, items = [], emptyCopy = "") => {
    target.innerHTML = items.length
      ? items.map(buildCoachAgendaCard).join("")
      : `<div class="team-seat-empty">${escapeHtml(emptyCopy || "Todavia no hay citas aqui.")}</div>`;
  };

  const findRecord = recordId =>
    state.records.find(item => String(item.id || "") === String(recordId || "").trim()) || null;

  const loadWorkspace = async () => {
    const data = await apiRequest("/api/coach/agenda");
    const today = Array.isArray(data?.today) ? data.today : [];
    const week = Array.isArray(data?.week) ? data.week : [];

    state.records = [...today, ...week].filter(
      (item, index, all) => item?.id && all.findIndex(candidate => candidate.id === item.id) === index
    );

    setSummary(data?.summary || null);
    renderList(todayList, today, "Todavia no hay citas para hoy.");
    renderList(weekList, week, "Todavia no hay citas para esta semana.");
  };

  const handleAction = async (button, action, recordId) => {
    const record = findRecord(recordId);

    if (!record) {
      setMessage(feedbackNode, "No encontre ese movimiento de agenda.", "error");
      return;
    }

    const payload = await buildCoachAgendaActionPayload(action, record);

    if (!payload) {
      return;
    }

    clearMessage(feedbackNode);
    setButtonLoading(button, true, "Guardando...");

    try {
      await apiRequest(`/api/coach/crm/records/${encodeURIComponent(record.id)}`, {
        method: "PATCH",
        body: payload
      });
      await loadWorkspace();
      window.dispatchEvent(new CustomEvent("coach-crm-refresh-request"));
      setMessage(feedbackNode, "Agenda actualizada.", "success");
    } catch (error) {
      setMessage(feedbackNode, error.message || "No pude guardar ese resultado.", "error");
    } finally {
      setButtonLoading(button, false);
    }
  };

  const buildAgendaInlinePayload = card => {
    if (!card) {
      return { payload: null, error: "No pude leer esa tarjeta de agenda." };
    }

    const nextActionInput = card.querySelector("[data-agenda-inline-next-action-at]");
    const parsed = parseCoachFlexibleDateTimeValue(nextActionInput?.value || "");

    if (!parsed.valid) {
      return {
        payload: null,
        error: "Selecciona una fecha y hora validas para la cita."
      };
    }

    return {
      payload: {
        address: card.querySelector("[data-agenda-inline-address]")?.value || "",
        nextActionAt: parsed.iso || ""
      },
      error: ""
    };
  };

  const handleInlineSave = async (button, recordId) => {
    const record = findRecord(recordId);

    if (!record) {
      setMessage(feedbackNode, "No encontre esa cita para guardarla.", "error");
      return;
    }

    const card = button.closest(".agenda-card");
    const { payload, error } = buildAgendaInlinePayload(card);

    if (error) {
      setMessage(feedbackNode, error, "error");
      return;
    }

    clearMessage(feedbackNode);
    setButtonLoading(button, true, "Guardando...");

    try {
      await apiRequest(`/api/coach/crm/records/${encodeURIComponent(record.id)}`, {
        method: "PATCH",
        body: payload
      });
      await loadWorkspace();
      window.dispatchEvent(new CustomEvent("coach-crm-refresh-request"));
      setMessage(feedbackNode, "Cita actualizada.", "success");
    } catch (requestError) {
      setMessage(feedbackNode, requestError.message || "No pude guardar esta cita.", "error");
    } finally {
      setButtonLoading(button, false);
    }
  };

  const handleListClick = async event => {
    const copyButton = event.target.closest("[data-agenda-copy-address]");

    if (copyButton) {
      const address = String(copyButton.getAttribute("data-agenda-copy-address") || "").trim();

      if (!address) {
        return;
      }

      try {
        if (navigator.clipboard?.writeText) {
          await navigator.clipboard.writeText(address);
          setMessage(feedbackNode, "Direccion copiada.", "success");
        } else {
          window.prompt("Copia esta direccion.", address);
        }
      } catch (error) {
        setMessage(feedbackNode, "No pude copiar la direccion en este momento.", "error");
      }

      return;
    }

    const openPickerButton = event.target.closest("[data-agenda-open-picker]");

    if (openPickerButton) {
      const card = openPickerButton.closest(".agenda-card");
      const input = card?.querySelector("[data-agenda-inline-next-action-at]");
      openCoachDateTimeInputPicker(input);
      return;
    }

    const inlineSaveButton = event.target.closest("[data-agenda-inline-save]");

    if (inlineSaveButton) {
      const recordId = String(inlineSaveButton.getAttribute("data-agenda-record-id") || "").trim();
      await handleInlineSave(inlineSaveButton, recordId);
      return;
    }

    const actionButton = event.target.closest("[data-agenda-action]");

    if (!actionButton) {
      return;
    }

    const action = String(actionButton.getAttribute("data-agenda-action") || "").trim();
    const recordId = String(actionButton.getAttribute("data-agenda-record-id") || "").trim();
    await handleAction(actionButton, action, recordId);
  };

  if (!user) {
    setSummary(null);
    renderList(todayList, [], "Todavia no hay citas para hoy.");
    renderList(weekList, [], "Todavia no hay citas para esta semana.");
    return;
  }

  refreshButton?.addEventListener("click", async () => {
    clearMessage(feedbackNode);
    setButtonLoading(refreshButton, true, "Actualizando...");

    try {
      await loadWorkspace();
      setMessage(feedbackNode, "Agenda actualizada.", "success");
    } catch (error) {
      setMessage(feedbackNode, error.message || "No pude cargar la agenda.", "error");
    } finally {
      setButtonLoading(refreshButton, false);
    }
  });

  todayList.addEventListener("click", handleListClick);
  weekList.addEventListener("click", handleListClick);
  window.addEventListener("coach-agenda-refresh-request", () => {
    loadWorkspace().catch(error => {
      setMessage(feedbackNode, error.message || "No pude actualizar la agenda.", "error");
    });
  });

  loadWorkspace().catch(error => {
    setMessage(feedbackNode, error.message || "No pude cargar la agenda.", "error");
  });
}

function initChefCampaignTool() {
  const root = document.querySelector("[data-chef-campaign-root]");
  const form = document.querySelector("[data-chef-campaign-form]");
  const feedbackNode = document.querySelector("[data-chef-campaign-feedback]");
  const configNote = document.querySelector("[data-chef-campaign-config-note]");
  const totalNode = document.querySelector("[data-chef-campaign-total]");
  const readyNode = document.querySelector("[data-chef-campaign-ready]");
  const sentNode = document.querySelector("[data-chef-campaign-sent]");
  const refreshButton = document.querySelector("[data-chef-campaign-refresh]");
  const sendButton = document.querySelector("[data-chef-campaign-send]");
  const limitInput = document.querySelector("[data-chef-campaign-limit]");

  if (!root || !form) {
    return;
  }

  const renderSummary = summary => {
    if (totalNode) {
      totalNode.textContent = String(summary?.totalImported || 0);
    }

    if (readyNode) {
      readyNode.textContent = String(summary?.eligibleCount || 0);
    }

    if (sentNode) {
      sentNode.textContent = String(summary?.alreadyMessaged || 0);
    }

    if (limitInput) {
      const maxSuggested = Math.max(1, Math.min(summary?.eligibleCount || 1, 200));
      limitInput.max = "200";
      if (!limitInput.value || Number(limitInput.value) > 200) {
        limitInput.value = String(maxSuggested);
      }
    }

    if (configNote) {
      if (!summary?.smsEnabled) {
        configNote.textContent = "Primero conecta Twilio SMS para poder mandar esta campana.";
      } else if (!summary?.aiReplyEnabled) {
        configNote.textContent =
          "La campana puede salir, pero activa TWILIO_SMS_AI_REPLY_ENABLED para que el Chef conteste respuestas por SMS.";
      } else if (!summary?.calendlyEnabled) {
        configNote.textContent =
          "El Chef ya puede contestar por SMS. Si tambien quieres que agende directo, conecta CALENDLY_CHEF_URL.";
      } else {
        configNote.textContent =
          "Listo: el Chef puede escribir, contestar respuestas y compartir cita directa cuando la pidan.";
      }
    }
  };

  const loadSummary = async () => {
    const data = await apiRequest("/api/coach/campaigns/chef-intro");
    renderSummary(data);
    return data;
  };

  refreshButton?.addEventListener("click", async () => {
    clearMessage(feedbackNode);
    setButtonLoading(refreshButton, true, "Actualizando...");

    try {
      await loadSummary();
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(refreshButton, false);
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(sendButton, true, "Mandando...");

    try {
      const formData = new FormData(form);
      const data = await apiRequest("/api/coach/campaigns/chef-intro/send", {
        method: "POST",
        body: {
          messageTemplate: formData.get("messageTemplate"),
          limit: formData.get("limit")
        }
      });

      setMessage(
        feedbackNode,
        `Campana enviada. Intentados: ${data.attempted || 0}. Enviados: ${data.sent || 0}. Fallidos: ${data.failed || 0}.`,
        data.failed ? "info" : "success"
      );

      if (Array.isArray(data.errors) && data.errors.length) {
        const errorCopy = data.errors.join(" | ");
        setMessage(
          feedbackNode,
          `Campana enviada. Intentados: ${data.attempted || 0}. Enviados: ${data.sent || 0}. Fallidos: ${data.failed || 0}. ${errorCopy}`,
          data.sent ? "success" : "error"
        );
      }

      await loadSummary();
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(sendButton, false);
    }
  });

  loadSummary().catch(error => {
    setMessage(feedbackNode, error.message || "No pude cargar la campana del Chef.", "error");
  });
}

function getCoachMessageTargets(container) {
  return Array.from(
    new Set(
      [container, ...document.querySelectorAll("[data-coach-chat-messages], [data-coach-chat-messages-floating]")]
        .filter(Boolean)
    )
  );
}

function renderCoachMessageActions(card, actions = []) {
  if (!card) {
    return;
  }

  card.querySelector(".coach-message-actions")?.remove();

  if (!Array.isArray(actions) || !actions.length) {
    return;
  }

  const actionsWrap = document.createElement("div");
  actionsWrap.className = "coach-message-actions";

  actions.forEach(action => {
    let element;
    if (action?.type === "workspace" && action.workspace && action.label) {
      element = document.createElement("button");
      element.type = "button";
      element.dataset.coachChatActionWorkspace = String(action.workspace).trim();
      element.textContent = String(action.label).trim();
    } else if (action?.type === "contactsAction" && /^[a-f0-9]{24}$/.test(action.revision) &&
        ["create","update","cancel"].includes(action.op) && Number.isInteger(action.index) && action.index >= 0 && action.index <= 10 &&
        typeof action.label === "string" && action.accountId && action.sessionId) {
      element = document.createElement("button");
      element.type = "button";
      element.textContent = action.label.slice(0,140);
      element.dataset.coachContactsAction = ["TECPERSON",action.revision,action.op,action.index].join(" ");
      element.dataset.coachActionAccount = action.accountId;
      element.dataset.coachActionSession = action.sessionId;
      element.dataset.coachOfferChannel = "contacts";
      element.dataset.coachOfferKind = "slot";
    } else if (["planCall","routeMap"].includes(action?.type) && action.accountId && action.sessionId) {
      const call = action.type === "planCall";
      if (call && !/^\+[1-9]\d{6,14}$/.test(action.phone)) return;
      if (!call) {
        let url;
        try { url = new URL(action.url); } catch { return; }
        if (url.origin !== "https://www.google.com" || url.username || url.password ||
            url.pathname !== "/maps/dir/" || url.searchParams.get("api") !== "1") return;
      }
      element = document.createElement("a");
      element.href = call ? "tel:" + action.phone : action.url;
      if (!call) { element.target = "_blank"; element.rel = "noopener noreferrer"; }
      element.dataset.coachActionAccount = action.accountId;
      element.dataset.coachActionSession = action.sessionId;
      element.dataset.coachOfferChannel = call ? "plan" : "route";
      element.dataset.coachOfferKind = "slot";
      element.textContent = String(action.label || (call ? "Llamar" : "Ver trayecto en Google Maps")).slice(0,140);
    } else if (action?.type === "planAction" && /^[a-f0-9]{24}$/.test(action.revision) &&
        ["apply","slot","contact","close","page"].includes(action.op) && /^[a-z0-9,]{1,40}$/.test(action.arg) &&
        typeof action.label === "string" && action.label.trim() && action.accountId && action.sessionId) {
      element = document.createElement("button");
      element.type = "button";
      element.textContent = String(action.label).slice(0,140);
      element.dataset.coachPlanAction = ["TECPLAN", action.revision, action.op, action.arg].join(" ");
      element.dataset.coachPlanAccount = action.accountId;
      element.dataset.coachPlanSession = action.sessionId;
      element.dataset.coachOfferChannel = "plan";
      element.dataset.coachOfferKind = "slot";
    } else if (action?.type === "calendarSlot" && [1, 2].includes(action.choice) &&
        typeof action.searchId === "string" && /^[a-f0-9]{32}$/.test(action.searchId)) {
      element = document.createElement("button");
      element.type = "button";
      element.textContent = "Elegir horario " + action.choice;
      element.dataset.coachCalendarChoice = element.textContent + " " + action.searchId;
      element.dataset.coachOfferChannel = action.fromOffer ? "offer" : "calendar";
      element.dataset.coachOfferKind = "slot";
      element.dataset.coachOfferId = action.searchId;
    } else if (["mailConfirm", "mailCancel", "mailRetryReceipt", "calendarConfirm", "calendarCancel", "waPersonalConfirm", "waCancel"].includes(action?.type) &&
        typeof action.id === "string" && /^[a-f0-9]{12}$/i.test(action.id)) {
      element = document.createElement("button");
      element.type = "button";
      const labels = { mailConfirm: "Confirmar envío", mailCancel: "Cancelar borrador", mailRetryReceipt: "Registrar horarios enviados",
        calendarConfirm: "Confirmar cita", calendarCancel: "Descartar cita",
        waPersonalConfirm: "Confirmar borrador WhatsApp", waCancel: "Descartar WhatsApp" };
      element.textContent = labels[action.type];
      element.dataset.coachMailCommand = (action.type === "mailRetryReceipt" ? "Confirmar envío" : element.textContent) + " " + action.id.toUpperCase();
      element.dataset.coachOfferChannel = action.fromOffer ? "offer" : action.type.startsWith("mail") ? "mail" : action.type.startsWith("wa") ? "whatsapp" : "calendar";
      element.dataset.coachOfferId = action.id.toUpperCase();
    } else if (action?.type === "waCloudSend") {
      // Muestra destinatario y texto de la revisión vista; el servidor envía solo lo que guardó.
      if (typeof action.id !== "string" || !/^[a-f0-9]{12}$/i.test(action.id) ||
          typeof action.to !== "string" || !/^\+[1-9]\d{6,14}$/.test(action.to) ||
          typeof action.text !== "string" || !action.text.trim() || action.text.length > 4096) return;
      element = document.createElement("button");
      element.type = "button";
      element.textContent = "Enviar por WhatsApp Business";
      element.dataset.coachWaCloudSend = "Enviar WhatsApp Business " + action.id.toUpperCase();
      element.dataset.coachWaCloudTo = action.to;
      element.dataset.coachWaCloudText = action.text;
      element.dataset.coachOfferChannel = "whatsapp";
      element.dataset.coachOfferId = action.id.toUpperCase();
    } else if (action?.type === "waCloudStatus") {
      const labels = { accepted: "Aceptado por Meta", sending: "Enviando…", unknown: "Resultado sin confirmar", failed: "No enviado" };
      if (!Object.hasOwn(labels, action.state)) return;
      element = document.createElement("span");
      element.dataset.coachWaCloudState = action.state;
      element.textContent = labels[action.state];
    } else if (action?.type === "waOpen") {
      if (typeof action.to !== "string" || !/^\+[1-9]\d{6,14}$/.test(action.to) ||
          typeof action.text !== "string" || !action.text.trim() || action.text.length > 4096 ||
          !action.accountId || !action.sessionId) return;
      element = document.createElement("a");
      element.href = "https://wa.me/" + action.to.slice(1) + "?text=" + encodeURIComponent(action.text);
      element.target = "_blank";
      element.rel = "noopener noreferrer";
      element.dataset.coachWhatsappAccount = action.accountId;
      element.dataset.coachWhatsappSession = action.sessionId;
      element.textContent = "Abrir en mi WhatsApp";
    } else if (action?.type === "callOpen") {
      // Marca el teléfono de una ficha que el asistente mencionó en su respuesta.
      if (typeof action.to !== "string" || !/^\+[1-9]\d{6,14}$/.test(action.to)) return;
      element = document.createElement("a");
      element.href = "tel:" + action.to;
      element.textContent = String(action.label || "Llamar").slice(0,140);
    } else if (action?.type === "smsOpen") {
      // Abre la aplicación de mensajes del teléfono con el número y el texto puestos; el vendedor lo envía.
      // «?&body=» es la forma que aceptan tanto iPhone como Android.
      if (typeof action.to !== "string" || !/^\+[1-9]\d{6,14}$/.test(action.to) ||
          typeof action.text !== "string" || !action.text.trim() || action.text.length > 1000) return;
      element = document.createElement("a");
      element.href = "sms:" + action.to + "?&body=" + encodeURIComponent(action.text);
      element.textContent = String(action.label || "Abrir Mensajes").slice(0,140);
    } else if (action?.type === "leadCard" && globalThis.window?.TecLeadCard && action.card && /^[a-f0-9]{24}$/.test(String(action.card.id || ""))) {
      // Tarjeta de un cliente: llamar, y el micrófono guarda lo que pasó en ESA ficha tras «Confirmar».
      actionsWrap.appendChild(globalThis.window.TecLeadCard.card(action.card));
      return;
    } else if (action?.type === "flyer" && globalThis.window?.TecCoachFlyer && /^[a-f0-9]{24}$/.test(String(action.id || ""))) {
      // Piloto de marketing: el flyer se arma aquí cuando la foto está lista.
      actionsWrap.appendChild(globalThis.window.TecCoachFlyer.card(action.id, apiRequest));
      return;
    } else if (action?.type === "deskOpen" && globalThis.window?.TecCoachDesk?.ready && ["avisos", "metas", "materiales", "material"].includes(action.view) &&
        (action.view !== "material" || /^[a-f0-9]{10}$/.test(String(action.id || "")))) {
      // Lo que el Coach guardó en tu escritorio de TEC (avisos, metas, materiales) se abre desde aquí.
      element = document.createElement("button");
      element.type = "button";
      element.dataset.coachDeskOpen = action.view;
      element.textContent = String(action.label || "Abrir").slice(0,140);
      element.addEventListener("click", () => globalThis.window.TecCoachDesk.open(action.view, action.id));
    } else if (action?.type === "connections" && globalThis.window?.TecCoachMuse?.enabled && (action.overview === true || (Array.isArray(action.services) && action.services.length))) {
      // Piloto: la conexión que falta se conecta desde aquí mismo y se regresa a este chat.
      const cards = globalThis.window.TecCoachMuse.connectionCards(action);
      if (cards) actionsWrap.appendChild(cards);
      return;
    } else if (["connections", "mailSource", "calendarEvent"].includes(action?.type)) {
      let href = "/mis-conexiones/";
      if (action.type === "mailSource") {
        if (typeof action.id !== "string" || !/^[a-f0-9]{1,64}$/i.test(action.id) ||
            typeof action.mailbox !== "string" || !/^[^\s@]+@[^\s@]+$/.test(action.mailbox)) return;
        href = "https://mail.google.com/mail/?authuser=" + encodeURIComponent(action.mailbox) + "#all/" + action.id;
      } else if (action.type === "calendarEvent") {
        if (typeof action.url !== "string" ||
            !/^https:\/\/(?:calendar\.google\.com|www\.google\.com)\/calendar\/[^\s\\]*$/.test(action.url)) return;
        href = action.url;
      }
      element = document.createElement("a");
      element.href = href;
      element.target = "_blank";
      element.rel = "noopener noreferrer";
      element.textContent = action.type === "calendarEvent" ? "Abrir en Google Calendar" :
        String(action.label || (action.type === "connections" ? "Mis conexiones" : "Ver correo"));
    } else {
      return;
    }
    element.className = "coach-message-action";
    actionsWrap.appendChild(element);
  });

  if (actionsWrap.childElementCount) {
    card.appendChild(actionsWrap);
  }
}

// Gmail, Calendar and WhatsApp each keep their own private continuation. A reply
// only replaces the context of the agent that answered, and every context is
// bound to the account and conversation that produced it.
function createCoachAgentContexts() {
  const fields = { mail: "coachMailPending", calendar: "coachCalendarPending", whatsapp: "coachWhatsAppPending", sheets: "coachSheetsPending", contacts: "coachContactsPending", route: "coachRoutePending", plan: "coachPlanPending" };
  const offerTypes = { contactsAction: "contacts", planCall: "plan", routeMap: "route", mailRetryReceipt: "mail", mailConfirm: "mail", mailCancel: "mail", calendarConfirm: "calendar", calendarCancel: "calendar",
    calendarSlot: "calendar", waPersonalConfirm: "whatsapp", waCancel: "whatsapp", waCloudSend: "whatsapp" };
  const previewTypes = ["mailConfirm", "waPersonalConfirm", "waCloudSend"];
  const ownerOf = body => String(body?.accountId || "") + "\n" + String(body?.sessionId || "");
  let owner = "";
  let tokens = {};
  let draftFocus = [];
  let questionFocus = "";
  // La ficha del cliente abierta y lo que el Coach propuso guardar en ella (7-dic-2026). Un «sí» confirma solo la
  // ÚLTIMA propuesta: cualquier otra respuesta del Coach la retira; la ficha abierta se queda.
  let lead = { active: null, pending: null };
  return {
    // Adds this conversation's tokens to the request. Returns true when the
    // account or conversation changed and the previous contexts were dropped.
    attach(body) {
      const current = ownerOf(body);
      const changed = Boolean(owner) && owner !== current;
      if (owner !== current) {
        tokens = {};
        draftFocus = [];
        questionFocus = "";
        lead = { active: null, pending: null };
        owner = current;
      }
      if (lead.active) body.coachLeadActive = lead.active;
      if (lead.pending) body.coachLeadPending = lead.pending;
      Object.entries(fields).forEach(([channel, field]) => {
        if (tokens[channel]) body[field] = tokens[channel];
      });
      const focus = draftFocus.filter(channel => tokens[channel]).pop();
      if (focus) body.coachDraftFocus = focus;
      if (tokens[questionFocus]) body.coachQuestionFocus = questionFocus;
      return changed;
    },
    record(body, data, actions = []) {
      if (owner === ownerOf(body) && data?.coachLeadAgent === true) {
        if (Object.hasOwn(data, "coachLeadActive")) lead.active = data.coachLeadActive && typeof data.coachLeadActive === "object" ? data.coachLeadActive : null;
        lead.pending = data.coachLeadPending && typeof data.coachLeadPending === "object" ? data.coachLeadPending : null;
        return { channel: "lead", renewed: false, contextChanged: false, retiredPlan: false, commandId: "" };
      }
      if (owner === ownerOf(body) && data) lead.pending = null;
      if (data?.coachMailAgent !== true) return null;
      const channel = data.coachContactsAgent === true ? "contacts" : data.coachRouteAgent === true ? "route" : data.coachPlanAgent === true ? "plan" : data.coachSheetsAgent === true ? "sheets" : data.coachWhatsAppAgent === true ? "whatsapp" : data.coachCalendarAgent === true ? "calendar" : "mail";
      if (owner !== ownerOf(body)) return null;
      const field = fields[channel];
      const sent = typeof body[field] === "string" ? body[field] : "";
      const updatesToken = Object.hasOwn(data, field) || data.coachOfferAgent !== true;
      const next = updatesToken ? (typeof data[field] === "string" ? data[field] : "") : sent;
      if (updatesToken) {
        if (next) tokens[channel] = next;
        else delete tokens[channel];
        questionFocus = next ? channel : "";
      }
      const retiredPlan = channel !== "plan" && data.coachPlanPending === undefined && Boolean(tokens.plan);
      if (retiredPlan) delete tokens.plan;
      const bookingOffer = data.coachOfferAgent === true &&
        !actions.some(action => offerTypes[action?.type] === "mail");
      const controlsChannel = bookingOffer ? "offer" : channel;
      const offers = actions.filter(action => bookingOffer
        ? offerTypes[action?.type] === "calendar" : offerTypes[action?.type] === channel);
      if (offers.some(action => previewTypes.includes(action.type))) draftFocus = [...draftFocus.filter(item => item !== channel), channel];
      else if (updatesToken && (!next || next !== sent)) draftFocus = draftFocus.filter(item => item !== channel);
      const command = /\b([a-f0-9]{12})[.!]?$/i.exec(String(body.pregunta || "").trim());
      return { channel: controlsChannel, renewed: offers.length > 0, contextChanged: next !== sent, retiredPlan, commandId: command ? command[1].toUpperCase() : "" };
    }
  };
}

// Disables offers that a newer reply of the same channel replaced. Offers of the
// other channels stay usable.
function retireCoachOffers(roots, keepCards, outcome) {
  if (!outcome) return;
  const keep = (Array.isArray(keepCards) ? keepCards : []).filter(Boolean);
  (Array.isArray(roots) ? roots : []).filter(Boolean).forEach(root => {
    Array.from(root.querySelectorAll?.("[data-coach-offer-channel]") || []).forEach(element => {
      if (element.dataset.coachOfferStale === "1" || keep.some(card => card.contains?.(element))) return;
      const sameChannel = element.dataset.coachOfferChannel === outcome.channel;
      const stale = outcome.all === true || (outcome.retiredPlan && element.dataset.coachOfferChannel === "plan") || sameChannel && (outcome.renewed ||
        (outcome.commandId && element.dataset.coachOfferId === outcome.commandId) ||
        (outcome.contextChanged && element.dataset.coachOfferKind === "slot"));
      if (!stale) return;
      element.disabled = true;
      element.dataset.coachOfferStale = "1";
      if (element.dataset.coachActionAccount) element.removeAttribute?.("href");
      element.setAttribute?.("aria-disabled", "true");
      element.title = "Esta opción ya no está vigente.";
    });
  });
}

// Teléfonos de Estados Unidos escritos con separadores, o un número internacional completo con «+».
const coachPhonePattern = /(?<![\d+])(?:\+?1[\s.-]?)?\(?\b\d{3}\)?[\s.-]\d{3}[\s.-]\d{4}(?!\d)|\+[1-9]\d{7,14}(?!\d)/g;

function coachDialNumber(value) {
  const raw = String(value || "").trim();
  const digits = raw.replace(/\D/g, "");
  if (raw.startsWith("+")) return /^[1-9]\d{7,14}$/.test(digits) ? "+" + digits : "";
  if (digits.length === 10) return "+1" + digits;
  return digits.length === 11 && digits.startsWith("1") ? "+" + digits : "";
}

// Escribe el texto de una respuesta con sus teléfonos y direcciones como enlaces: tocar un teléfono
// marca y tocar una dirección abre el mapa. `links` trae del servidor los textos exactos de las fichas
// ({kind:"tel",text,to} o {kind:"map",text}); además se reconocen los teléfonos escritos en el texto.
// Solo se crean nodos de texto y enlaces con destino fijo: nada del texto se interpreta como HTML.
// El Coach escribe en texto plano, pero a veces el modelo se cuela con **negritas** o # títulos: en el chat no se ven los símbolos.
function plainCoachText(content) {
  return String(content ?? "").replace(/\*\*([^*\n][^*]*?)\*\*/g, "$1").replace(/__([^_\n][^_]*?)__/g, "$1")
    .replace(/^[ \t]{0,3}#{1,6}[ \t]+/gm, "").replace(/^([ \t]*)\*[ \t]+/gm, "$1• ").replace(/\*\*/g, "");
}

function renderCoachMessageText(paragraph, content, links = []) {
  const text = plainCoachText(content);
  let parts = [{ text }];
  const known = (Array.isArray(links) ? links : []).slice(0, 40).map(link => {
    const label = typeof link?.text === "string" ? link.text : "";
    if (link?.kind === "tel" && label.length >= 7 && label.length <= 60 && /^\+[1-9]\d{6,14}$/.test(link.to)) return { text: label, href: "tel:" + link.to };
    if (link?.kind === "map" && label.trim().length >= 5 && label.length <= 240) {
      return { text: label, href: "https://www.google.com/maps/search/?api=1&query=" + encodeURIComponent(label), external: true };
    }
    return null;
  }).filter(Boolean).sort((a, b) => b.text.length - a.text.length);
  known.forEach(link => {
    parts = parts.flatMap(part => {
      if (part.href || !part.text.includes(link.text)) return [part];
      return part.text.split(link.text).flatMap((piece, index) => index ? [{ ...link }, { text: piece }] : [{ text: piece }]);
    });
  });
  parts = parts.flatMap(part => {
    if (part.href) return [part];
    const pieces = [];
    let last = 0;
    for (const match of part.text.matchAll(coachPhonePattern)) {
      const to = coachDialNumber(match[0]);
      if (!to) continue;
      pieces.push({ text: part.text.slice(last, match.index) }, { text: match[0], href: "tel:" + to });
      last = match.index + match[0].length;
    }
    pieces.push({ text: part.text.slice(last) });
    return pieces;
  });
  if (!parts.some(part => part.href)) {
    paragraph.textContent = text;
    return;
  }
  paragraph.textContent = "";
  parts.filter(part => part.text).forEach(part => {
    if (!part.href) {
      paragraph.appendChild(document.createTextNode(part.text));
      return;
    }
    const link = document.createElement("a");
    link.className = "coach-message-link";
    link.href = part.href;
    link.textContent = part.text;
    if (part.external) { link.target = "_blank"; link.rel = "noopener noreferrer"; }
    paragraph.appendChild(link);
  });
}

function addCoachMessage(container, role, content, options = {}) {
  const targets = getCoachMessageTargets(container);

  if (!targets.length) {
    return [];
  }

  return targets.map(target => {
    const card = document.createElement("article");
    card.className = `coach-message ${role}`;

    const paragraph = document.createElement("p");
    if (role === "assistant") renderCoachMessageText(paragraph, content, options?.links);
    else paragraph.textContent = content;
    card.appendChild(paragraph);
    renderCoachMessageActions(card, Array.isArray(options?.actions) ? options.actions : []);
    target.appendChild(card);
    target.scrollTop = target.scrollHeight;
    return { target, card, paragraph };
  });
}

// Mientras el Coach trabaja, su burbuja vacía muestra qué está haciendo («Revisando tu calendario…»).
// Se quita sola en cuanto llega el primer texto de la respuesta.
function showCoachWorking(messageHandles, text) {
  (Array.isArray(messageHandles) ? messageHandles : []).forEach(handle => {
    if (!handle?.card) return;
    let working = handle.card.querySelector(":scope > .coach-working");
    if (!working) {
      working = document.createElement("div");
      working.className = "coach-working";
      working.setAttribute("role", "status");
      const dots = document.createElement("span");
      dots.className = "coach-working-dots";
      dots.setAttribute("aria-hidden", "true");
      dots.append(document.createElement("i"), document.createElement("i"), document.createElement("i"));
      const label = document.createElement("span");
      label.className = "coach-working-text";
      working.append(dots, label);
      handle.card.insertBefore(working, handle.card.firstChild);
      handle.card.classList.add("is-working");
    }
    working.querySelector(".coach-working-text").textContent = String(text || "Pensando…");
    if (handle.target) handle.target.scrollTop = handle.target.scrollHeight;
  });
}

function clearCoachWorking(handle) {
  handle?.card?.querySelector?.(":scope > .coach-working")?.remove();
  handle?.card?.classList?.remove("is-working");
}

function updateCoachMessage(messageHandles, content, options = {}) {
  const handles = Array.isArray(messageHandles) ? messageHandles : [];

  handles.forEach(handle => {
    if (!handle?.paragraph || !handle?.card || !handle?.target) {
      return;
    }
    if (String(content ?? "").trim() || options?.final) clearCoachWorking(handle);

    // Mientras la respuesta se va escribiendo se muestra como texto; al terminar se añaden los enlaces.
    if (options?.final) renderCoachMessageText(handle.paragraph, content, options.links);
    else handle.paragraph.textContent = content;
    renderCoachMessageActions(handle.card, Array.isArray(options?.actions) ? options.actions : []);
    handle.target.scrollTop = handle.target.scrollHeight;
  });
}

async function fetchViewer() {
  if (globalThis.window?.TecSessionLock?.locked()) return {authenticated:false};
  try {
    const viewer = await apiRequest("/api/coach/me", { timeoutMs: 6000 });
    if (globalThis.window?.TecSessionLock?.locked()) return {authenticated:false};
    if (!viewer.authenticated) { await clearTecCachedViewer(); return viewer; }
    await cacheTecViewer(viewer);
    return viewer;
  } catch (error) {
    if ([401, 403].includes(error?.status)) {
      await clearTecCachedViewer();
      return { authenticated: false, error: error.message };
    }
    const cachedViewer = await getTecCachedViewer().catch(() => null);
    const transient = !error?.status || Number(error.status) >= 500;
    if (transient && window.TecPwaSafety?.offlineViewerAllowed(cachedViewer)) {
      return {
        ...cachedViewer,
        offline: true
      };
    }
    return { authenticated: false, error: error.message };
  }
}

function updateAuthTargets(user) {
  const billing = window.TecUi.billingState(user || {});

  document.querySelectorAll("[data-coach-user-name]").forEach(node => {
    node.textContent = user?.name || "Distribuidor";
  });

  document.querySelectorAll("[data-coach-user-email]").forEach(node => {
    node.textContent = user?.email || "Sin correo";
  });

  document.querySelectorAll("[data-coach-subscription-status]").forEach(node => {
    node.textContent = billing.label;
  });

  document.querySelectorAll("[data-coach-subscription-period]").forEach(node => {
    node.textContent = billing.period || (user?.subscriptionCurrentPeriodEnd
      ? formatDate(user.subscriptionCurrentPeriodEnd)
      : "Fecha no disponible");
  });
  document.querySelectorAll("[data-open-billing-portal]").forEach(node => {
    node.hidden = !billing.portal;
  });
}

function renderCoachSessionSwitch(sessionSwitch = null) {
  const returnUser = sessionSwitch?.returnUser || null;
  const canReturn = Boolean(sessionSwitch?.canReturn && returnUser);
  const labelBase = returnUser?.name || returnUser?.seatLabel || "mi cuenta";

  document.querySelectorAll("[data-coach-return-session]").forEach(button => {
    button.hidden = !canReturn;
    button.textContent = canReturn ? `Volver a ${labelBase}` : "Volver a mi cuenta";
  });
}

function formatCoachInsightLabel(value) {
  const limpio = String(value || "").trim();

  if (!limpio) {
    return "Sin datos";
  }

  return limpio
    .replace(/_/g, " ")
    .replace(/\s+/g, " ")
    .replace(/\b\w/g, letter => letter.toUpperCase());
}

function joinCoachInsightList(items, emptyText = "Sin datos todavia.") {
  return Array.isArray(items) && items.length
    ? items.map(formatCoachInsightLabel).join(" · ")
    : emptyText;
}

function renderCoachTagList(target, items, emptyText = "Sin datos") {
  if (!target) {
    return;
  }

  target.innerHTML = "";
  const values = Array.isArray(items) ? items.filter(Boolean) : [];

  if (!values.length) {
    const chip = document.createElement("span");
    chip.className = "tag-chip is-muted";
    chip.textContent = emptyText;
    target.appendChild(chip);
    return;
  }

  values.forEach(item => {
    const chip = document.createElement("span");
    chip.className = "tag-chip";
    chip.textContent = formatCoachInsightLabel(item);
    target.appendChild(chip);
  });
}

function renderCoachProfile(profile) {
  const safeProfile = profile || {};
  const salesTracking = safeProfile.highLevelSalesTracking || {};
  const salesSummary = salesTracking.summary || {};
  const webhookUrl = buildCoachAbsoluteUrl(salesTracking.webhookPath || "");
  const sourceSummary = Array.isArray(salesSummary.bySource) ? salesSummary.bySource : [];
  const funnelSummary = Array.isArray(salesSummary.byFunnel) ? salesSummary.byFunnel : [];
  const recentWins = Array.isArray(salesSummary.recentWins) ? salesSummary.recentWins : [];

  document.querySelectorAll("[data-coach-profile-level]").forEach(node => {
    node.textContent = formatCoachInsightLabel(safeProfile.level || "novato");
  });

  document.querySelectorAll("[data-coach-profile-questions]").forEach(node => {
    node.textContent = String(safeProfile.questionsCount || 0);
  });

  document.querySelectorAll("[data-coach-profile-sessions]").forEach(node => {
    node.textContent = String(safeProfile.totalSessions || 0);
  });

  document.querySelectorAll("[data-coach-profile-focus]").forEach(node => {
    node.textContent = joinCoachInsightList(safeProfile.focusAreas, "Todavia no hay foco claro.");
  });

  document.querySelectorAll("[data-coach-profile-pain]").forEach(node => {
    node.textContent = joinCoachInsightList(safeProfile.painAreas, "Todavia no hay dolor claro.");
  });

  document.querySelectorAll("[data-coach-profile-close]").forEach(node => {
    node.textContent = safeProfile.preferredCloseStyle
      ? formatCoachInsightLabel(safeProfile.preferredCloseStyle)
      : "Todavia no hay cierre dominante.";
  });

  document.querySelectorAll("[data-coach-profile-style]").forEach(node => {
    node.textContent = formatCoachInsightLabel(safeProfile.supportStyle || "directo");
  });

  document.querySelectorAll("[data-coach-hl-sales-enabled-input]").forEach(node => {
    node.value = salesTracking.enabled ? "on" : "off";
  });

  document.querySelectorAll("[data-coach-hl-sales-won-stage-input]").forEach(node => {
    node.value = salesTracking.wonStageName || "";
  });

  document.querySelectorAll("[data-coach-hl-sales-webhook-url]").forEach(node => {
    node.value = webhookUrl || "";
    node.placeholder = salesTracking.webhookPath ? "Webhook listo para compartir" : "Activa el tracking para generar tu URL";
  });

  document.querySelectorAll("[data-coach-hl-sales-current]").forEach(node => {
    if (!salesTracking.webhookPath) {
      node.textContent = "Activa el tracking para generar una URL unica de webhook para tu cliente.";
      return;
    }

    if (!salesTracking.enabled) {
      node.textContent = "La URL ya existe, pero el tracking esta apagado. Activalo cuando vayas a probar.";
      return;
    }

    const stageCopy = salesTracking.wonStageName ? ` Etapa ganada: ${salesTracking.wonStageName}.` : "";
    node.textContent = `Tracking activo.${stageCopy}`;
  });

  document.querySelectorAll("[data-coach-hl-sales-tracked]").forEach(node => {
    node.textContent = String(salesSummary.trackedLeads || 0);
  });

  document.querySelectorAll("[data-coach-hl-sales-won]").forEach(node => {
    node.textContent = String(salesSummary.wonSales || 0);
  });

  document.querySelectorAll("[data-coach-hl-sales-revenue]").forEach(node => {
    node.textContent = formatMoney(salesSummary.revenue || 0);
  });

  document.querySelectorAll("[data-coach-hl-sales-last]").forEach(node => {
    node.textContent = salesSummary.lastSaleAt ? formatDateTimeShort(salesSummary.lastSaleAt) : "Sin cierres";
  });

  document.querySelectorAll("[data-coach-hl-sales-source-summary]").forEach(node => {
    if (!sourceSummary.length) {
      node.textContent = "Aun no hay fuentes con ventas atribuidas.";
      return;
    }

    node.textContent = sourceSummary
      .map(item => `${formatLeadSourceLabel(item.source)}: ${item.wonSales} venta${Number(item.wonSales) === 1 ? "" : "s"} · ${formatMoney(item.revenue || 0)}`)
      .join(" | ");
  });

  document.querySelectorAll("[data-coach-hl-sales-funnel-summary]").forEach(node => {
    if (!funnelSummary.length) {
      node.textContent = "Aun no hay funnels con ventas atribuidas.";
      return;
    }

    node.textContent = funnelSummary
      .map(item => {
        const pipeline = String(item.pipelineName || "").trim();
        const stage = String(item.stageName || "").trim();
        const label = [pipeline, stage].filter(Boolean).join(" / ") || "Sin funnel definido";
        return `${label}: ${item.wonSales} venta${Number(item.wonSales) === 1 ? "" : "s"} · ${formatMoney(item.revenue || 0)}`;
      })
      .join(" | ");
  });

  document.querySelectorAll("[data-coach-hl-sales-recent-list]").forEach(node => {
    if (!recentWins.length) {
      node.innerHTML = '<div class="team-seat-empty">Todavia no hay ventas atribuidas desde HighLevel.</div>';
      return;
    }

    node.innerHTML = recentWins
      .map(item => {
        const name = escapeHtml(item.fullName || "Lead");
        const source = escapeHtml(formatLeadSourceLabel(item.source));
        const amount = formatMoney(item.amount || 0);
        const closedAt = item.closedAt ? formatDateTimeShort(item.closedAt) : "Sin fecha";
        const contact = item.phone ? escapeHtml(formatLeadPhone(item.phone)) : escapeHtml(item.email || "Sin contacto");
        const pipeline = escapeHtml(String(item.pipelineName || "").trim() || "Sin funnel");
        const stage = escapeHtml(String(item.stageName || "").trim() || "Sin etapa");
        const campaign = escapeHtml(String(item.campaignName || "").trim() || "Sin campana");
        const eventType = escapeHtml(String(item.lastEventType || "").trim() || "Sin evento");

        return `
          <article class="demo-outcome-item">
            <div class="demo-outcome-head">
              <div>
                <strong>${name}</strong>
                <span>${source} · ${contact}</span>
              </div>
              <div class="demo-outcome-meta">
                <span>${escapeHtml(amount)}</span>
                <span>${escapeHtml(closedAt)}</span>
              </div>
            </div>
            <div class="demo-outcome-meta">
              <span>Funnel: ${pipeline}</span>
              <span>Etapa: ${stage}</span>
              <span>Campana: ${campaign}</span>
              <span>Evento: ${eventType}</span>
            </div>
            <div class="demo-outcome-meta">
              <span>Fuente: ${source}</span>
              <span>${contact}</span>
            </div>
          </article>
        `;
      })
      .join("");
  });
}

function renderCoachNetworkSummary(summary) {
  const safeSummary = summary || {};

  document.querySelectorAll("[data-coach-network-total]").forEach(node => {
    node.textContent = String(safeSummary.totalDistributors || 0);
  });

  document.querySelectorAll("[data-coach-network-today]").forEach(node => {
    node.textContent = String(safeSummary.activeToday || 0);
  });

  document.querySelectorAll("[data-coach-network-week]").forEach(node => {
    node.textContent = String(safeSummary.activeLast7Days || 0);
  });

  renderCoachTagList(
    document.querySelector("[data-coach-network-topics]"),
    safeSummary.topTopics,
    "Aun no hay datos globales."
  );
  renderCoachTagList(
    document.querySelector("[data-coach-network-objections]"),
    safeSummary.topObjections,
    "Aun no hay objeciones globales."
  );
  renderCoachTagList(
    document.querySelector("[data-coach-network-stages]"),
    safeSummary.topStages,
    "Aun no hay etapas globales."
  );
}

function formatDateTimeShort(value) {
  if (!value) {
    return "Sin movimiento todavia";
  }

  const date = new Date(value);

  if (Number.isNaN(date.getTime())) {
    return "Sin movimiento todavia";
  }

  return new Intl.DateTimeFormat("es-US", {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
    hour12: true
  }).format(date);
}

function formatTeamSeatStatusLabel(status = "") {
  const labels = {
    active: "Activa",
    paused: "Pausada",
    closed: "Cerrada"
  };

  return labels[String(status || "").trim()] || "Sin estado";
}

function formatTeamSeatRoleLabel(role = "") {
  const labels = {
    novato: "Novato",
    telemarketing: "Telemarketing",
    distribuidor: "Distribuidor",
    junior: "Distribuidor junior",
    lider: "Lider"
  };

  return labels[String(role || "").trim()] || "Subcuenta";
}

function renderCoachTeamSummary(summary = null) {
  const safeSummary = summary || {};

  document.querySelectorAll("[data-team-summary-total]").forEach(node => {
    node.textContent = String(safeSummary.totalSeats || 0);
  });

  document.querySelectorAll("[data-team-summary-active]").forEach(node => {
    node.textContent = String(safeSummary.activeSeats || 0);
  });

  document.querySelectorAll("[data-team-summary-paused]").forEach(node => {
    node.textContent = String(safeSummary.pausedSeats || 0);
  });

  document.querySelectorAll("[data-team-summary-leads]").forEach(node => {
    node.textContent = String(safeSummary.totalGeneratedLeads || 0);
  });
}

function renderCoachTeamCreatedCredentials(credentials = null) {
  const wrap = document.querySelector("[data-team-created-card]");
  const emailNode = document.querySelector("[data-team-created-email]");
  const passwordNode = document.querySelector("[data-team-created-password]");

  if (!wrap || !emailNode || !passwordNode) {
    return;
  }

  if (!(credentials?.email || credentials?.username) || !credentials?.temporaryPassword) {
    wrap.hidden = true;
    return;
  }

  emailNode.textContent = credentials.email || credentials.username;
  passwordNode.textContent = credentials.temporaryPassword;
  wrap.hidden = false;
}

function renderCoachTeamSeats(seats = [], canManageSeats = false) {
  const list = document.querySelector("[data-team-seat-list]");

  if (!list) {
    return;
  }

  const safeSeats = Array.isArray(seats) ? seats : [];

  if (!safeSeats.length) {
    list.innerHTML = '<div class="team-seat-empty">Todavía no hay vendedores vinculados a tu red.</div>';
    return;
  }

  list.innerHTML = safeSeats
    .map(
      seat => {
        const teamRoleLabel = formatTeamSeatRoleLabel(seat.teamRole);
        const seatHomePath = String(seat.homePath || "/coach/app/").trim() || "/coach/app/";
        const canOpenChef = String(seat.teamRole || "").trim() !== "telemarketing";
        const canSwitchSession = String(seat.teamRole || "").trim() === "telemarketing" && seat.seatStatus === "active";

        return `
        <article class="team-seat-card" data-team-seat-id="${escapeHtml(seat.id || "")}">
          <div class="team-seat-head">
            <div>
              <strong>${escapeHtml(seat.seatLabel || seat.name || "Subcuenta")}</strong>
              <span>${escapeHtml(seat.name || "Sin nombre")} · ${escapeHtml(seat.email || seat.username || "Sin correo")}</span>
            </div>
            <span class="team-seat-status" data-state="${escapeHtml(seat.seatStatus || "active")}">
              ${escapeHtml(formatTeamSeatStatusLabel(seat.seatStatus))}
            </span>
          </div>

          <div class="team-seat-metrics">
            <span>Leads: <strong>${Number(seat.counts?.leads || 0)}</strong></span>
            <span>Encuestas: <strong>${Number(seat.counts?.surveys || 0)}</strong></span>
            <span>4 en 14: <strong>${Number(seat.counts?.programSheets || 0)}</strong></span>
            <span>Aplicaciones: <strong>${Number(seat.counts?.applications || 0)}</strong></span>
            <span>Analisis de audio: <strong>${Number(seat.counts?.demoAnalyses || 0)}</strong></span>
          </div>

          <p class="mini-note team-seat-note">
            Rol: ${escapeHtml(teamRoleLabel)} · Ultima entrada: ${escapeHtml(formatDateTimeShort(seat.lastLoginAt))}.
          </p>

          <div class="dashboard-actions compact-top">
            <button
              type="button"
              class="primary-button"
              data-team-seat-open-activity
            >
              Ver actividad
            </button>
            <button type="button" class="nav-button" data-team-seat-copy-email="${escapeHtml(seat.email || seat.username || "")}">
              ${seat.email ? "Copiar correo" : "Copiar usuario"}
            </button>
            <button
              type="button"
              class="nav-button"
              data-team-seat-reset-password
            >
              Restablecer contraseña
            </button>
            ${
              canOpenChef
                ? `
            <button
              type="button"
              class="nav-button"
              data-team-seat-open-chef-share="${escapeHtml(seat.chef?.sharePath || "")}"
              data-team-seat-label="${escapeHtml(seat.seatLabel || seat.name || "Subcuenta")}"
            >
              Chef y QR
            </button>
            <a
              class="nav-button"
              href="${escapeHtml(seat.chef?.sharePath || "/chef/")}"
              target="_blank"
              rel="noreferrer"
            >
              Abrir Chef
            </a>
            `
                : `
            ${
              canSwitchSession
                ? `
            <button
              type="button"
              class="primary-button"
              data-team-seat-switch-session
            >
              Entrar ahora
            </button>
            `
                : ""
            }
            <a
              class="nav-button"
              href="${escapeHtml(seatHomePath)}"
              target="_blank"
              rel="noreferrer"
            >
              Abrir portal
            </a>
            `
            }
            <button
              type="button"
              class="primary-button"
              data-team-seat-toggle="${escapeHtml(seat.seatStatus === "active" ? "paused" : "active")}"
            >
              ${seat.seatStatus === "active" ? "Pausar acceso" : "Reactivar acceso"}
            </button>
          </div>
        </article>
      `;
      }
    )
    .join("");
  if (!canManageSeats) {
    list.querySelectorAll("[data-team-seat-reset-password], [data-team-seat-toggle], [data-team-seat-switch-session], [data-team-seat-open-chef-share], a").forEach(node => node.remove());
  }
}

function formatCoachTeamActivityType(type = "") {
  const labels = {
    lead: "Lead",
    program: "4 en 14",
    analysis: "Analisis de audio",
    survey: "Encuesta",
    application: "Aplicacion"
  };

  return labels[String(type || "").trim()] || "Actividad";
}

function renderCoachTeamActivityEmpty(message = "Todavia no hay actividad guardada.") {
  return `<div class="team-seat-empty">${escapeHtml(message)}</div>`;
}

function renderCoachTeamActivity(payload = null, activeTab = "summary") {
  const panel = document.querySelector("[data-team-seat-activity-panel]");
  const shell = document.querySelector("[data-team-activity-shell]");

  if (!panel || !shell || !payload?.seat) {
    return;
  }

  const seat = payload.seat || {};
  const counts = payload.counts || seat.counts || {};
  const leads = Array.isArray(payload.leads) ? payload.leads : [];
  const programSheets = Array.isArray(payload.programSheets) ? payload.programSheets : [];
  const analyses = Array.isArray(payload.analyses) ? payload.analyses : [];
  const surveys = Array.isArray(payload.surveys) ? payload.surveys : [];
  const applications = Array.isArray(payload.applications) ? payload.applications : [];
  const personName = seat.seatLabel || seat.name || "Esta representante";
  const safeTab = ["summary", "leads", "programs", "analyses", "forms"].includes(activeTab)
    ? activeTab
    : "summary";

  shell.dataset.state = "open";
  panel.hidden = false;
  panel.dataset.teamSeatId = seat.id || "";
  const nameNode = panel.querySelector("[data-team-activity-name]");
  const copyNode = panel.querySelector("[data-team-activity-copy]");
  if (nameNode) {
    nameNode.textContent = seat.seatLabel || seat.name || "Actividad de representante";
  }
  if (copyNode) {
    copyNode.textContent = `${seat.name || "Representante"} · ${seat.email || seat.username || "Sin correo"} · ${formatTeamSeatRoleLabel(
      seat.teamRole
    )}`;
  }

  const countValues = {
    leads: Number(counts.leads || 0),
    programs: Number(counts.programSheets || 0),
    analyses: Number(counts.demoAnalyses || 0),
    forms: Number(counts.surveys || 0) + Number(counts.applications || 0)
  };
  Object.entries(countValues).forEach(([key, value]) => {
    panel.querySelectorAll(`[data-team-activity-count-${key}]`).forEach(node => {
      node.textContent = String(value);
    });
  });

  panel.querySelectorAll("[data-team-activity-tab]").forEach(button => {
    const isActive = button.dataset.teamActivityTab === safeTab;
    button.classList.toggle("active", isActive);
    button.setAttribute("aria-selected", isActive ? "true" : "false");
  });
  panel.querySelectorAll("[data-team-activity-pane]").forEach(pane => {
    pane.hidden = pane.dataset.teamActivityPane !== safeTab;
  });

  const leadList = panel.querySelector("[data-team-activity-lead-list]");
  if (leadList) {
    leadList.innerHTML = leads.length
      ? leads
          .map(
            lead => `
              <article class="team-activity-item">
                <div class="team-activity-item-head">
                  <div>
                    <strong>${escapeHtml(lead.fullName || "Lead sin nombre")}</strong>
                    <span>${escapeHtml(lead.phone ? formatLeadPhone(lead.phone) : lead.email || "Sin contacto")}</span>
                  </div>
                  <span class="team-seat-status" data-state="blue">${escapeHtml(formatLeadStatusLabel(lead.status))}</span>
                </div>
                <p class="team-activity-item-copy">${escapeHtml(
                  lead.summary || lead.interest || lead.notes || "Sin resumen guardado."
                )}</p>
                <details class="team-activity-details">
                  <summary>Ver datos del lead</summary>
                  <div class="team-activity-details-grid">
                    <div><span>Origen</span><strong>${escapeHtml(formatLeadSourceLabel(lead.source))}</strong></div>
                    <div><span>Creado</span><strong>${escapeHtml(formatDateTimeShort(lead.createdAt))}</strong></div>
                    <div><span>Direccion</span><strong>${escapeHtml(
                      [lead.address, lead.city, lead.zipCode].filter(Boolean).join(", ") || "Sin direccion"
                    )}</strong></div>
                    <div><span>Siguiente accion</span><strong>${escapeHtml(
                      formatLeadNextActionLabel(lead.nextAction || "")
                    )}</strong></div>
                  </div>
                </details>
              </article>`
          )
          .join("")
      : renderCoachTeamActivityEmpty(`${personName} todavia no tiene leads guardados.`);
  }

  const programList = panel.querySelector("[data-team-activity-program-list]");
  if (programList) {
    programList.innerHTML = programSheets.length
      ? programSheets
          .map(sheet => {
            const referrals = Array.isArray(sheet.referrals) ? sheet.referrals : [];
            return `
              <article class="team-activity-item">
                <div class="team-activity-item-head">
                  <div>
                    <strong>${escapeHtml(sheet.hostName || "Anfitrion sin nombre")}</strong>
                    <span>${escapeHtml(sheet.hostPhone ? formatLeadPhone(sheet.hostPhone) : "Sin telefono")}</span>
                  </div>
                  <span class="team-seat-status" data-state="violet">${Number(
                    sheet.referralCount || referrals.length || 0
                  )} referencias</span>
                </div>
                <p class="team-activity-item-copy">${escapeHtml(
                  sheet.summary || sheet.notes || `Regalo: ${sheet.giftSelected || "sin seleccionar"}`
                )}</p>
                <details class="team-activity-details">
                  <summary>Ver hoja y referencias</summary>
                  <div class="team-activity-details-grid">
                    <div><span>Inicio</span><strong>${escapeHtml(formatDateTimeShort(sheet.startDate || sheet.createdAt))}</strong></div>
                    <div><span>Regalo</span><strong>${escapeHtml(sheet.giftSelected || "Sin seleccionar")}</strong></div>
                  </div>
                  <ol class="team-activity-referrals">
                    ${
                      referrals.length
                        ? referrals
                            .map(
                              referral => `<li><strong>${escapeHtml(referral.fullName || "Referencia")}</strong> · ${escapeHtml(
                                referral.phone ? formatLeadPhone(referral.phone) : "Sin telefono"
                              )} · ${escapeHtml(formatProgram414StatusLabel(referral.instantCallStatus || ""))}</li>`
                            )
                            .join("")
                        : "<li>Todavia no hay referencias en esta hoja.</li>"
                    }
                  </ol>
                </details>
              </article>`;
          })
          .join("")
      : renderCoachTeamActivityEmpty(`${personName} todavia no tiene hojas 4 en 14 guardadas.`);
  }

  const analysisList = panel.querySelector("[data-team-activity-analysis-list]");
  if (analysisList) {
    analysisList.innerHTML = analyses.length
      ? analyses
          .map(analysis => {
            const completed = analysis.status === "completed" && analysis.report;
            const stateLabel = completed
              ? `${Number(analysis.report?.overallScore || 0)}/100`
              : analysis.status === "processing"
                ? "Procesando"
                : analysis.status === "error"
                  ? "Con error"
                  : "Grabacion";
            return `
              <article class="team-activity-item">
                <div class="team-activity-item-head">
                  <div>
                    <strong>${escapeHtml(analysis.report?.title || "Demostracion grabada")}</strong>
                    <span>${escapeHtml(formatCoachDemoAnalysisDate(analysis.startedAt || analysis.createdAt))} · ${escapeHtml(
                      formatCoachDemoRecordingTime(analysis.durationSeconds)
                    )}</span>
                  </div>
                  <span class="team-seat-status" data-state="${completed ? "green" : "amber"}">${escapeHtml(
                    stateLabel
                  )}</span>
                </div>
                <p class="team-activity-item-copy">${escapeHtml(
                  analysis.report?.summary || `${analysis.knownOutcomeLabel || "Resultado pendiente"}.`
                )}</p>
                ${
                  completed
                    ? `<div class="dashboard-actions compact-top"><button type="button" class="primary-button" data-team-activity-open-analysis="${escapeHtml(
                        analysis.id
                      )}">Abrir analisis completo</button></div>`
                    : ""
                }
              </article>`;
          })
          .join("")
      : renderCoachTeamActivityEmpty(`${personName} todavia no tiene analisis de audio guardados.`);
  }

  const formsTab = panel.querySelector('[data-team-activity-tab="forms"]');
  if (formsTab) formsTab.hidden = payload?.permissions?.canViewForms === false;
  const formList = panel.querySelector("[data-team-activity-form-list]");
  if (formList) {
    const forms = [
      ...surveys.map(item => ({ type: "survey", item, date: item.updatedAt || item.createdAt })),
      ...applications.map(item => ({ type: "application", item, date: item.updatedAt || item.createdAt }))
    ].sort((a, b) => new Date(b.date || 0).getTime() - new Date(a.date || 0).getTime());
    formList.innerHTML = forms.length
      ? forms
          .map(({ type, item, date }) => {
            const isSurvey = type === "survey";
            const detailCopy = isSurvey
              ? item.summary || item.salesAnalysis?.objectionAnchor || "Encuesta de salud guardada."
              : item.summary || item.about || "Aplicacion guardada.";
            return `
              <article class="team-activity-item">
                <div class="team-activity-item-head">
                  <div>
                    <strong>${escapeHtml(item.fullName || "Sin nombre")}</strong>
                    <span>${escapeHtml(item.phone ? formatLeadPhone(item.phone) : item.email || "Sin contacto")}</span>
                  </div>
                  <span class="team-seat-status" data-state="${isSurvey ? "sky" : "rose"}">${escapeHtml(
                    formatCoachTeamActivityType(type)
                  )}</span>
                </div>
                <p class="team-activity-item-copy">${escapeHtml(detailCopy)}</p>
                <small>${escapeHtml(formatDateTimeShort(date))}</small>
              </article>`;
          })
          .join("")
      : renderCoachTeamActivityEmpty(`${personName} todavia no tiene encuestas ni aplicaciones guardadas.`);
  }

  const summaryList = panel.querySelector("[data-team-activity-summary-list]");
  if (summaryList) {
    const timeline = [
      ...leads.map(item => ({ type: "lead", title: item.fullName, detail: formatLeadStatusLabel(item.status), date: item.updatedAt || item.createdAt, tab: "leads" })),
      ...programSheets.map(item => ({ type: "program", title: item.hostName, detail: `${Number(item.referralCount || 0)} referencias`, date: item.updatedAt || item.createdAt, tab: "programs" })),
      ...analyses.map(item => ({ type: "analysis", title: item.report?.title || "Demostracion grabada", detail: item.report ? `${Number(item.report.overallScore || 0)}/100` : item.status || "Pendiente", date: item.updatedAt || item.createdAt, tab: "analyses" })),
      ...surveys.map(item => ({ type: "survey", title: item.fullName, detail: "Encuesta de salud", date: item.updatedAt || item.createdAt, tab: "forms" })),
      ...applications.map(item => ({ type: "application", title: item.fullName, detail: "Aplicacion", date: item.updatedAt || item.createdAt, tab: "forms" }))
    ]
      .sort((a, b) => new Date(b.date || 0).getTime() - new Date(a.date || 0).getTime())
      .slice(0, 10);

    summaryList.innerHTML = timeline.length
      ? timeline
          .map(
            event => `
              <article class="team-activity-item">
                <div class="team-activity-item-head">
                  <div>
                    <strong>${escapeHtml(event.title || formatCoachTeamActivityType(event.type))}</strong>
                    <span>${escapeHtml(event.detail || "Actividad guardada")} · ${escapeHtml(formatDateTimeShort(event.date))}</span>
                  </div>
                  <button type="button" class="nav-button" data-team-activity-open-tab="${escapeHtml(event.tab)}">
                    Ver ${escapeHtml(formatCoachTeamActivityType(event.type))}
                  </button>
                </div>
              </article>`
          )
          .join("")
      : renderCoachTeamActivityEmpty("Esta representante todavia no tiene movimiento guardado.");
  }
}

function initCoachTeamWorkspace(user = null) {
  const form = document.querySelector("[data-team-seat-form]");
  const feedbackNode = document.querySelector("[data-team-seat-feedback]");
  const submitButton = document.querySelector("[data-team-seat-save]");
  const list = document.querySelector("[data-team-seat-list]");
  const copyEmailButton = document.querySelector("[data-team-copy-email]");
  const copyPasswordButton = document.querySelector("[data-team-copy-password]");
  const activityShell = document.querySelector("[data-team-activity-shell]");
  const activityPanel = document.querySelector("[data-team-seat-activity-panel]");
  const activityFeedback = document.querySelector("[data-team-activity-feedback]");
  const activityReport = document.querySelector("[data-team-activity-analysis-report]");
  const activityRefreshButton = document.querySelector("[data-team-activity-refresh]");
  const activityCloseButton = document.querySelector("[data-team-activity-close]");

  if (!form || !list) {
    return;
  }

  if (!user?.managesTeam && !user?.canViewTeam) {
    renderCoachTeamCreatedCredentials(null);
    renderCoachTeamSummary(null);
    renderCoachTeamSeats([]);
    if (activityShell) {
      activityShell.dataset.state = "closed";
    }
    return;
  }

  let latestCredentials = null;
  const activityState = {
    seatId: "",
    activeTab: "summary",
    payload: null
  };

  const loadTeam = async () => {
    const data = await apiRequest("/api/coach/team");
    renderCoachTeamSummary(data.summary || null);
    renderCoachTeamSeats(data.seats || [], Boolean(user.managesTeam && data.permissions?.canManageSeats));
  };

  const setActivityTab = nextTab => {
    activityState.activeTab = ["summary", "leads", "programs", "analyses", "forms"].includes(nextTab)
      ? nextTab
      : "summary";
    if (activityState.payload) {
      renderCoachTeamActivity(activityState.payload, activityState.activeTab);
    }
  };

  const loadSeatActivity = async (seatId, { shouldScroll = true } = {}) => {
    if (!seatId) {
      return;
    }

    activityState.seatId = seatId;
    clearMessage(activityFeedback);
    if (activityShell) {
      activityShell.dataset.state = "open";
    }
    if (activityPanel) {
      activityPanel.hidden = false;
    }
    setButtonLoading(activityRefreshButton, true, "Cargando...");

    try {
      const data = await apiRequest(`/api/coach/team/seats/${encodeURIComponent(seatId)}/activity`);
      activityState.payload = data;
      renderCoachTeamActivity(data, activityState.activeTab);
      if (shouldScroll) {
        activityShell?.scrollIntoView({ behavior: "smooth", block: "start" });
      }
    } catch (error) {
      setMessage(activityFeedback, error.message || "No pude cargar esa actividad.", "error");
    } finally {
      setButtonLoading(activityRefreshButton, false);
    }
  };

  activityPanel?.addEventListener("click", async event => {
    const tabButton = event.target.closest("[data-team-activity-tab], [data-team-activity-open-tab]");
    const analysisButton = event.target.closest("[data-team-activity-open-analysis]");

    if (tabButton) {
      setActivityTab(tabButton.dataset.teamActivityTab || tabButton.dataset.teamActivityOpenTab || "summary");
      return;
    }

    if (analysisButton) {
      const analysisId = analysisButton.dataset.teamActivityOpenAnalysis || "";
      if (!analysisId || !activityReport) {
        return;
      }

      setButtonLoading(analysisButton, true, "Abriendo...");
      try {
        const data = await apiRequest(`/api/coach/demo-analyses/${encodeURIComponent(analysisId)}`);
        renderCoachDemoReport(activityReport, data.analysis);
      } catch (error) {
        setMessage(activityFeedback, error.message || "No pude abrir ese analisis.", "error");
      } finally {
        setButtonLoading(analysisButton, false);
      }
    }
  });

  activityRefreshButton?.addEventListener("click", () => {
    loadSeatActivity(activityState.seatId, { shouldScroll: false });
  });

  activityCloseButton?.addEventListener("click", () => {
    activityState.seatId = "";
    activityState.payload = null;
    activityState.activeTab = "summary";
    if (activityReport) {
      renderCoachDemoReport(activityReport, null);
    }
    if (activityPanel) {
      activityPanel.hidden = true;
      activityPanel.dataset.teamSeatId = "";
    }
    if (activityShell) {
      activityShell.dataset.state = "closed";
    }
  });

  copyEmailButton?.addEventListener("click", async () => {
    if (!latestCredentials?.email) {
      return;
    }

    try {
      await copyTextToClipboard(latestCredentials.email);
      setMessage(feedbackNode, "El correo ya quedo copiado.", "success");
    } catch (error) {
      setMessage(feedbackNode, "No pude copiar el correo.", "error");
    }
  });

  copyPasswordButton?.addEventListener("click", async () => {
    if (!latestCredentials?.temporaryPassword) {
      return;
    }

    try {
      await copyTextToClipboard(latestCredentials.temporaryPassword);
      setMessage(feedbackNode, "La contrasena temporal ya quedo copiada.", "success");
    } catch (error) {
      setMessage(feedbackNode, "No pude copiar la contrasena.", "error");
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    if (!user.managesTeam && !user.canCreateDirectSeller) return;
    clearMessage(feedbackNode);
    setButtonLoading(submitButton, true, "Creando...");

    try {
      const formData = new FormData(form);
      const data = await apiRequest("/api/coach/team/seats", {
        method: "POST",
        body: {
          accountId: user.id,
          name: formData.get("name"),
          email: formData.get("email"),
          seatLabel: formData.get("seatLabel"),
          teamRole: formData.get("teamRole"),
          temporaryPassword: formData.get("temporaryPassword")
        }
      });

      latestCredentials = data.credentials || null;
      renderCoachTeamCreatedCredentials(latestCredentials);
      setMessage(feedbackNode, "Subcuenta creada correctamente.", "success");
      form.reset();
      await loadTeam();
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  list.addEventListener("click", async event => {
    const activityButton = event.target.closest("[data-team-seat-open-activity]");

    if (activityButton) {
      const card = activityButton.closest("[data-team-seat-id]");
      const seatId = card?.dataset.teamSeatId || "";

      if (seatId) {
        activityState.activeTab = "summary";
        await loadSeatActivity(seatId);
      }
      return;
    }

    const copyButton = event.target.closest("[data-team-seat-copy-email]");

    if (copyButton) {
      try {
        await copyTextToClipboard(copyButton.dataset.teamSeatCopyEmail || "");
        setMessage(feedbackNode, "El correo ya quedo copiado.", "success");
      } catch (error) {
        setMessage(feedbackNode, "No pude copiar el correo.", "error");
      }
      return;
    }

    if (!user.managesTeam) return;
    const shareButton = event.target.closest("[data-team-seat-open-chef-share]");

    if (shareButton) {
      window.dispatchEvent(
        new CustomEvent("coach:open-chef-share", {
          detail: {
            label: shareButton.dataset.teamSeatLabel || "Subcuenta",
            url: buildAbsoluteAppUrl(shareButton.dataset.teamSeatOpenChefShare || "")
          }
        })
      );
      return;
    }

    const toggleButton = event.target.closest("[data-team-seat-toggle]");

    const switchButton = event.target.closest("[data-team-seat-switch-session]");
    const resetPasswordButton = event.target.closest("[data-team-seat-reset-password]");

    if (resetPasswordButton) {
      const card = resetPasswordButton.closest("[data-team-seat-id]");
      const seatId = card?.dataset.teamSeatId || "";
      const seatName =
        card?.querySelector(".team-seat-head strong")?.textContent?.trim() || "esa subcuenta";

      if (!seatId) {
        return;
      }

      const confirmed = window.confirm(
        `Vas a generar una nueva contrasena temporal para ${seatName}. Esa persona tendra que usar la nueva contrasena para entrar.`
      );

      if (!confirmed) {
        return;
      }

      setButtonLoading(resetPasswordButton, true, "Reseteando...");

      try {
        const data = await apiRequest(`/api/coach/team/seats/${encodeURIComponent(seatId)}/reset-password`, {
          method: "POST"
        });

        latestCredentials = data.credentials || null;
        renderCoachTeamCreatedCredentials(latestCredentials);
        await loadTeam();
        setMessage(
          feedbackNode,
          `Nueva contrasena temporal lista para ${seatName}.`,
          "success"
        );
      } catch (error) {
        setMessage(feedbackNode, error.message, "error");
      } finally {
        setButtonLoading(resetPasswordButton, false);
      }
      return;
    }

    if (switchButton) {
      const card = switchButton.closest("[data-team-seat-id]");
      const seatId = card?.dataset.teamSeatId || "";

      if (!seatId) {
        return;
      }

      setButtonLoading(switchButton, true, "Abriendo...");

      try {
        const data = await apiRequest(`/api/coach/team/seats/${encodeURIComponent(seatId)}/switch`, {
          method: "POST"
        });

        window.location.href = data.url || "/coach/telemarketing/";
      } catch (error) {
        setMessage(feedbackNode, error.message, "error");
        setButtonLoading(switchButton, false);
      }
      return;
    }

    if (!toggleButton) {
      return;
    }

    const card = toggleButton.closest("[data-team-seat-id]");
    const seatId = card?.dataset.teamSeatId || "";
    const nextStatus = toggleButton.dataset.teamSeatToggle || "";

    if (!seatId || !nextStatus) {
      return;
    }

    setButtonLoading(toggleButton, true, nextStatus === "paused" ? "Pausando..." : "Activando...");

    try {
      await apiRequest(`/api/coach/team/seats/${encodeURIComponent(seatId)}`, {
        method: "PATCH",
        body: {
          seatStatus: nextStatus
        }
      });

      await loadTeam();
      setMessage(
        feedbackNode,
        nextStatus === "paused" ? "La subcuenta quedo pausada." : "La subcuenta volvio a estar activa.",
        "success"
      );
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(toggleButton, false);
    }
  });

  loadTeam().catch(error => {
    setMessage(feedbackNode, error.message || "No pude cargar tu equipo.", "error");
  });
}

function renderCoachTerritorySummary(workspace = null) {
  const territories = Array.isArray(workspace?.territories) ? workspace.territories : [];
  const totals = territories.reduce(
    (acc, territory) => {
      acc.territories += 1;
      acc.members += Number(territory.summary?.totalMembers || 0);
      acc.chefLeads += Number(territory.summary?.chefLeads || 0);
      acc.soldAmount += Number(territory.summary?.soldAmount || 0);
      return acc;
    },
    { territories: 0, members: 0, chefLeads: 0, soldAmount: 0 }
  );

  document.querySelectorAll("[data-territory-summary-total]").forEach(node => {
    node.textContent = String(totals.territories || 0);
  });

  document.querySelectorAll("[data-territory-summary-members]").forEach(node => {
    node.textContent = String(totals.members || 0);
  });

  document.querySelectorAll("[data-territory-summary-chef]").forEach(node => {
    node.textContent = String(totals.chefLeads || 0);
  });

  document.querySelectorAll("[data-territory-summary-sales]").forEach(node => {
    node.textContent = formatMoney(totals.soldAmount || 0);
  });
}

function renderCoachTerritoryInviteOptions(territories = []) {
  const select = document.querySelector("[data-territory-invite-select]");
  const submitButton = document.querySelector("[data-territory-invite-save]");

  if (!select) {
    return;
  }

  const manageableTerritories = (Array.isArray(territories) ? territories : []).filter(territory => territory?.canManage);

  if (!manageableTerritories.length) {
    select.innerHTML = '<option value="">Primero crea un territorio o entra a uno como manager</option>';
    select.disabled = true;
    if (submitButton) {
      submitButton.disabled = true;
    }
    return;
  }

  select.disabled = false;
  if (submitButton) {
    submitButton.disabled = false;
  }

  select.innerHTML = manageableTerritories
    .map(
      territory => `
        <option value="${escapeHtml(territory.id || "")}">
          ${escapeHtml(territory.name || "Territorio")} · ${escapeHtml(
            territory.officeId || territory.territoryId || "Sin oficina"
          )}
        </option>
      `
    )
    .join("");
}

function renderCoachPendingTerritoryInvites(invites = []) {
  const list = document.querySelector("[data-territory-pending-list]");

  if (!list) {
    return;
  }

  const safeInvites = Array.isArray(invites) ? invites : [];

  if (!safeInvites.length) {
    list.innerHTML = '<div class="team-seat-empty">Todavia no tienes invitaciones territoriales pendientes.</div>';
    return;
  }

  list.innerHTML = safeInvites
    .map(
      invite => `
        <article class="territory-invite-card" data-territory-invite-id="${escapeHtml(invite.id || "")}">
          <div class="team-seat-head">
            <div>
              <strong>${escapeHtml(invite.territoryName || "Territorio")}</strong>
              <span>${escapeHtml(invite.roleLabel || "Distribuidor")} · ${escapeHtml(
                invite.officeId || invite.territoryLabel || "Sin oficina"
              )}</span>
            </div>
            <span class="team-seat-status" data-state="pending">Pendiente</span>
          </div>
          <p class="mini-note">
            Invitado por ${escapeHtml(invite.invitedByName || "tu equipo")} · ${escapeHtml(
              formatDateTimeShort(invite.createdAt)
            )}
          </p>
          ${
            invite.note
              ? `<p class="territory-inline-note">${escapeHtml(invite.note)}</p>`
              : ""
          }
          <div class="dashboard-actions compact-top">
            <button type="button" class="primary-button" data-territory-invite-action="accept">Aceptar</button>
            <button type="button" class="nav-button" data-territory-invite-action="reject">Rechazar</button>
          </div>
        </article>
      `
    )
    .join("");
}

function renderCoachTerritories(territories = []) {
  const list = document.querySelector("[data-territory-list]");

  if (!list) {
    return;
  }

  const safeTerritories = Array.isArray(territories) ? territories : [];

  if (!safeTerritories.length) {
    list.innerHTML = '<div class="team-seat-empty">Todavia no has creado ni aceptado territorios.</div>';
    return;
  }

  list.innerHTML = safeTerritories
    .map(territory => {
      const membersHtml = Array.isArray(territory.members) && territory.members.length
        ? territory.members
            .map(
              member => `
                <article class="territory-member-card">
                  <div class="team-seat-head">
                    <div>
                      <strong>${escapeHtml(member.name || "Miembro")}</strong>
                      <span>${escapeHtml(member.email || "Sin correo")} · ${escapeHtml(
                        member.roleLabel || "Distribuidor"
                      )}</span>
                    </div>
                    <span class="team-seat-status" data-state="active">${escapeHtml(
                      member.teamRole || member.accountType || "Cuenta"
                    )}</span>
                  </div>
                  <div class="team-seat-metrics">
                    <span>Chef: <strong>${Number(member.counts?.chefLeads || 0)}</strong></span>
                    <span>Leads: <strong>${Number(member.counts?.leads || 0)}</strong></span>
                    <span>4 en 14: <strong>${Number(member.counts?.programSheets || 0)}</strong></span>
                    <span>Aplicaciones: <strong>${Number(member.counts?.applications || 0)}</strong></span>
                    <span>Ventas: <strong>${Number(member.counts?.sales || 0)}</strong></span>
                  </div>
                  <p class="mini-note team-seat-note">
                    Subcuentas activas: ${Number(member.seats?.active || 0)} de ${Number(member.seats?.total || 0)} ·
                    Ultimo acceso: ${escapeHtml(formatDateTimeShort(member.lastLoginAt))}
                  </p>
                </article>
              `
            )
            .join("")
        : '<div class="team-seat-empty">Todavia no hay miembros activos en este territorio.</div>';

      const invitesHtml = Array.isArray(territory.invites) && territory.invites.length
        ? territory.invites
            .map(
              invite => `
                <div class="territory-inline-chip">
                  <strong>${escapeHtml(invite.email || "Sin correo")}</strong>
                  <span>${escapeHtml(invite.roleLabel || "Distribuidor")} · pendiente</span>
                </div>
              `
            )
            .join("")
        : '<div class="team-seat-empty">No hay invitaciones pendientes en este territorio.</div>';

      const resultsHtml = Array.isArray(territory.recentResults) && territory.recentResults.length
        ? territory.recentResults
            .map(
              result => `
                <article class="territory-result-card">
                  <strong>${escapeHtml(result.generatedByName || result.ownerName || result.resultLabel || "Resultado")}</strong>
                  <span>${escapeHtml(result.resultLabel || "Resultado")} · ${escapeHtml(
                    formatDateTimeShort(result.createdAt)
                  )}</span>
                  <p>${escapeHtml(result.summary || "Sin resumen.")}</p>
                </article>
              `
            )
            .join("")
        : '<div class="team-seat-empty">Todavia no hay resultados recientes en este territorio.</div>';

      return `
        <article class="territory-card">
          <div class="territory-card-head">
            <div>
              <div class="eyebrow">Territorio activo</div>
              <h3>${escapeHtml(territory.name || "Territorio")}</h3>
              <p>${escapeHtml(
                [territory.officeId || "", territory.territoryId || "", territory.myRoleLabel || ""]
                  .filter(Boolean)
                  .join(" · ") || "Sin datos territoriales"
              )}</p>
            </div>
            ${
              territory.canManage
                ? '<span class="team-seat-status" data-state="active">Administra</span>'
                : '<span class="team-seat-status" data-state="paused">Miembro</span>'
            }
          </div>

          <div class="insight-grid territory-stat-grid">
            <div class="mini-stat"><strong>${Number(territory.summary?.totalMembers || 0)}</strong><span>Miembros</span></div>
            <div class="mini-stat"><strong>${Number(territory.summary?.activeSeats || 0)}</strong><span>Subcuentas activas</span></div>
            <div class="mini-stat"><strong>${Number(territory.summary?.chefLeads || 0)}</strong><span>Leads Chef</span></div>
            <div class="mini-stat"><strong>${Number(territory.summary?.programSheets || 0)}</strong><span>4 en 14</span></div>
            <div class="mini-stat"><strong>${Number(territory.summary?.applications || 0)}</strong><span>Aplicaciones</span></div>
            <div class="mini-stat"><strong>${formatMoney(territory.summary?.soldAmount || 0)}</strong><span>Ventas</span></div>
          </div>

          <div class="territory-section">
            <strong>Miembros del territorio</strong>
            <div class="territory-member-list">${membersHtml}</div>
          </div>

          <div class="territory-section">
            <strong>Invitaciones pendientes</strong>
            <div class="territory-inline-list">${invitesHtml}</div>
          </div>

          <div class="territory-section">
            <strong>Resultados recientes</strong>
            <div class="territory-result-list">${resultsHtml}</div>
          </div>
        </article>
      `;
    })
    .join("");
}

function initCoachTerritoryWorkspace(user = null) {
  const canUseTerritory = Boolean(user && user.accountType !== "seat");
  const createForm = document.querySelector("[data-territory-create-form]");
  const createFeedback = document.querySelector("[data-territory-create-feedback]");
  const createButton = document.querySelector("[data-territory-create-save]");
  const inviteForm = document.querySelector("[data-territory-invite-form]");
  const inviteFeedback = document.querySelector("[data-territory-invite-feedback]");
  const inviteButton = document.querySelector("[data-territory-invite-save]");
  const pendingList = document.querySelector("[data-territory-pending-list]");

  if (!createForm || !inviteForm || !pendingList) {
    return;
  }

  if (!canUseTerritory) {
    renderCoachTerritorySummary(null);
    renderCoachPendingTerritoryInvites([]);
    renderCoachTerritories([]);
    renderCoachTerritoryInviteOptions([]);
    return;
  }

  let latestWorkspace = {
    territories: [],
    pendingInvites: []
  };

  const loadWorkspace = async () => {
    const data = await apiRequest("/api/coach/territories");
    latestWorkspace = data || latestWorkspace;
    renderCoachTerritorySummary(data);
    renderCoachPendingTerritoryInvites(data.pendingInvites || []);
    renderCoachTerritories(data.territories || []);
    renderCoachTerritoryInviteOptions(data.territories || []);
    return data;
  };

  createForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(createFeedback);
    setButtonLoading(createButton, true, "Creando...");

    try {
      const formData = new FormData(createForm);
      const data = await apiRequest("/api/coach/territories", {
        method: "POST",
        body: {
          name: formData.get("name"),
          officeId: formData.get("officeId"),
          territoryId: formData.get("territoryId")
        }
      });

      setMessage(createFeedback, `Territorio creado: ${data.territory?.name || "Territorio"}.`, "success");
      createForm.reset();
      registerCoachDemoEvent({
        id: "territorio_creado",
        label: "Territorio creado",
        detail: `Abriste ${data.territory?.name || "un territorio nuevo"} dentro del Coach.`
      });
      await loadWorkspace();
    } catch (error) {
      setMessage(createFeedback, error.message, "error");
    } finally {
      setButtonLoading(createButton, false);
    }
  });

  inviteForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(inviteFeedback);
    setButtonLoading(inviteButton, true, "Mandando...");

    try {
      const formData = new FormData(inviteForm);
      const territoryId = String(formData.get("territoryId") || "").trim();
      const data = await apiRequest(`/api/coach/territories/${encodeURIComponent(territoryId)}/invites`, {
        method: "POST",
        body: {
          email: formData.get("email"),
          role: formData.get("role"),
          note: formData.get("note")
        }
      });

      setMessage(
        inviteFeedback,
        `Invitacion lista para ${data.invite?.email || "la cuenta"} en ${data.invite?.territoryName || "el territorio"}.`,
        "success"
      );
      inviteForm.reset();
      renderCoachTerritoryInviteOptions(latestWorkspace.territories || []);
      registerCoachDemoEvent({
        id: "territorio_invite",
        label: "Invitacion territorial enviada",
        detail: `Se invito a ${data.invite?.email || "una cuenta"} al territorio.`
      });
      await loadWorkspace();
    } catch (error) {
      setMessage(inviteFeedback, error.message, "error");
    } finally {
      setButtonLoading(inviteButton, false);
    }
  });

  pendingList.addEventListener("click", async event => {
    const button = event.target.closest("[data-territory-invite-action]");

    if (!button) {
      return;
    }

    const card = button.closest("[data-territory-invite-id]");
    const inviteId = card?.dataset.territoryInviteId || "";
    const action = button.dataset.territoryInviteAction || "";

    if (!inviteId || !action) {
      return;
    }

    setButtonLoading(button, true, action === "accept" ? "Aceptando..." : "Rechazando...");

    try {
      await apiRequest(`/api/coach/territory-invites/${encodeURIComponent(inviteId)}/respond`, {
        method: "POST",
        body: {
          action
        }
      });

      registerCoachDemoEvent({
        id: action === "accept" ? "territorio_accept" : "territorio_reject",
        label: action === "accept" ? "Invitacion territorial aceptada" : "Invitacion territorial rechazada",
        detail:
          action === "accept"
            ? "Te uniste a un territorio desde tu propia cuenta."
            : "Rechazaste una invitacion territorial."
      });
      await loadWorkspace();
    } catch (error) {
      setMessage(inviteFeedback, error.message, "error");
    } finally {
      setButtonLoading(button, false);
    }
  });

  loadWorkspace().catch(error => {
    setMessage(createFeedback, error.message || "No pude cargar tus territorios.", "error");
    setMessage(inviteFeedback, error.message || "No pude cargar tus territorios.", "error");
  });
}

function renderCoachMessagesSummary(data = null) {
  const announcements = Array.isArray(data?.announcements) ? data.announcements : [];
  const directThreads = Array.isArray(data?.direct?.threads) ? data.direct.threads : [];
  const unreadAnnouncements = Number(data?.unread?.announcements || 0);
  const unreadSupport = Number(data?.unread?.support || 0);
  const unreadDirect = Number(data?.unread?.direct || 0);
  const totalUnread = Number(data?.unread?.total || 0);

  document.querySelectorAll("[data-messages-total-announcements]").forEach(node => {
    node.textContent = String(announcements.length || 0);
  });

  document.querySelectorAll("[data-messages-unread-announcements]").forEach(node => {
    node.textContent = String(unreadAnnouncements || 0);
  });

  document.querySelectorAll("[data-messages-total-direct]").forEach(node => {
    node.textContent = String(directThreads.length || 0);
  });

  document.querySelectorAll("[data-messages-unread-direct]").forEach(node => {
    node.textContent = String(unreadDirect || 0);
  });

  document.querySelectorAll("[data-messages-unread-support]").forEach(node => {
    node.textContent = String(unreadSupport || 0);
  });

  coachMessageUnreadState.internal = Math.max(0, totalUnread || 0);
  renderCoachUnreadBadge();
}

function renderCoachAnnouncements(announcements = []) {
  const list = document.querySelector("[data-announcement-list]");

  if (!list) {
    return;
  }

  const safeAnnouncements = Array.isArray(announcements) ? announcements : [];

  if (!safeAnnouncements.length) {
    list.innerHTML = '<div class="team-seat-empty">Todavia no hay boletines para esta cuenta.</div>';
    return;
  }

  list.innerHTML = safeAnnouncements
    .map(
      item => `
        <article class="territory-card">
          <div class="territory-card-head">
            <div>
              <div class="eyebrow">${escapeHtml(
                item.scopeType === "territory"
                  ? "Territorio"
                  : item.scopeType === "team"
                    ? "Tu equipo"
                    : "Boletin maestro"
              )}</div>
              <h3>${escapeHtml(item.title || "Boletin")}</h3>
              <p>${escapeHtml(
                [
                  item.authorName || "Coach",
                  item.scopeType === "territory"
                    ? item.territoryName || ""
                    : item.scopeType === "team"
                      ? item.teamOwnerName || ""
                      : "",
                  formatDateTimeShort(item.createdAt)
                ]
                  .filter(Boolean)
                  .join(" · ")
              )}</p>
            </div>
            <span class="team-seat-status" data-state="${escapeHtml(item.read ? "active" : "paused")}">
              ${escapeHtml(item.read ? "Leido" : "Nuevo")}
            </span>
          </div>
          <p class="territory-inline-note">${escapeHtml(item.body || "")}</p>
        </article>
      `
    )
    .join("");
}

function renderCoachBulletinComposer(options = null) {
  const card = document.querySelector("[data-bulletin-card]");
  const form = document.querySelector("[data-bulletin-form]");
  const scopeSelect = document.querySelector("[data-bulletin-scope]");
  const territoryWrap = document.querySelector("[data-bulletin-territory-wrap]");
  const territorySelect = document.querySelector("[data-bulletin-territory-select]");
  const emptyState = document.querySelector("[data-bulletin-empty]");

  if (!card || !form || !scopeSelect || !territoryWrap || !territorySelect || !emptyState) {
    return;
  }

  const territories = Array.isArray(options?.territories) ? options.territories : [];
  const scopeOptions = [];

  if (options?.canSendTeam) {
    scopeOptions.push({ value: "team", label: "Mi equipo" });
  }

  if (options?.canSendTerritory && territories.length) {
    scopeOptions.push({ value: "territory", label: "Mi territorio" });
  }

  if (!scopeOptions.length) {
    form.hidden = true;
    emptyState.hidden = false;
    return;
  }

  form.hidden = false;
  emptyState.hidden = true;

  const previousScope = String(scopeSelect.value || "").trim();
  const nextScope = scopeOptions.some(item => item.value === previousScope) ? previousScope : scopeOptions[0].value;

  scopeSelect.innerHTML = scopeOptions
    .map(item => `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`)
    .join("");
  scopeSelect.value = nextScope;
  scopeSelect.disabled = scopeOptions.length === 1;

  const previousTerritory = String(territorySelect.value || "").trim();
  territorySelect.innerHTML = territories.length
    ? territories
        .map(item => `<option value="${escapeHtml(item.id || "")}">${escapeHtml(item.name || "Territorio")}</option>`)
        .join("")
    : "";

  if (territories.length) {
    territorySelect.value =
      territories.some(item => String(item.id || "") === previousTerritory) ? previousTerritory : String(territories[0].id || "");
  }

  territoryWrap.hidden = nextScope !== "territory";
}

function renderCoachSupportThread(thread = null) {
  const list = document.querySelector("[data-support-thread-list]");

  if (!list) {
    return;
  }

  const messages = Array.isArray(thread?.messages) ? thread.messages : [];

  if (!messages.length) {
    list.innerHTML = '<div class="team-seat-empty">Todavia no hay mensajes de soporte en esta cuenta.</div>';
    return;
  }

  list.innerHTML = messages
    .map(
      item => `
        <article class="territory-result-card">
          <strong>${escapeHtml(item.senderScope === "control_tower" ? "Soporte" : item.senderName || "Tu cuenta")}</strong>
          <span>${escapeHtml(formatDateTimeShort(item.createdAt))}</span>
          <p>${escapeHtml(item.body || "")}</p>
        </article>
      `
    )
    .join("");
}

function renderCoachDirectWorkspace(data = null, selectedThreadId = "", currentUserId = "") {
  const contactSelect = document.querySelector("[data-direct-contact-select]");
  const threadList = document.querySelector("[data-direct-thread-list]");
  const threadPanel = document.querySelector("[data-direct-thread-panel]");
  const threadName = document.querySelector("[data-direct-thread-name]");
  const threadMeta = document.querySelector("[data-direct-thread-meta]");
  const threadStatus = document.querySelector("[data-direct-thread-status]");
  const threadMessages = document.querySelector("[data-direct-thread-messages]");
  const messageForm = document.querySelector("[data-direct-message-form]");
  const openButton = document.querySelector("[data-direct-thread-open]");

  if (
    !contactSelect ||
    !threadList ||
    !threadPanel ||
    !threadName ||
    !threadMeta ||
    !threadStatus ||
    !threadMessages ||
    !messageForm
  ) {
    return "";
  }

  const contacts = Array.isArray(data?.contacts) ? data.contacts : [];
  const threads = Array.isArray(data?.threads) ? data.threads : [];

  contactSelect.innerHTML = contacts.length
    ? contacts
        .map(
          item => `
            <option value="${escapeHtml(item.id || "")}">
              ${escapeHtml([item.name || "Cuenta", item.relationLabel || ""].filter(Boolean).join(" · "))}
            </option>
          `
        )
        .join("")
    : '<option value="">Todavia no tienes contactos internos disponibles</option>';
  contactSelect.disabled = !contacts.length;
  if (openButton) {
    openButton.disabled = !contacts.length;
  }

  let activeThreadId = selectedThreadId;
  if (!threads.some(item => item.id === activeThreadId)) {
    activeThreadId = "";
  }
  if (!activeThreadId && threads.length) {
    activeThreadId = (threads.find(item => item.unread) || threads[0]).id;
  }

  if (!threads.length) {
    threadList.innerHTML = contacts.length
      ? '<div class="team-seat-empty">Abre un contacto para iniciar el primer chat interno de esta cuenta.</div>'
      : '<div class="team-seat-empty">Todavia no tienes contactos internos disponibles para chat.</div>';
  } else {
    threadList.innerHTML = threads
      .map(item => {
        const isActive = item.id === activeThreadId;
        return `
          <button
            type="button"
            class="territory-card coach-direct-thread-card${isActive ? " is-active" : ""}"
            data-direct-thread-select="${escapeHtml(item.id || "")}"
          >
            <div class="territory-card-head">
              <div>
                <div class="eyebrow">${escapeHtml(item.contact?.relationLabel || "Chat interno")}</div>
                <h3>${escapeHtml(item.contact?.name || "Cuenta")}</h3>
                <p>${escapeHtml(
                  [item.contact?.email || "", formatDateTimeShort(item.lastMessageAt)].filter(Boolean).join(" · ")
                )}</p>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(item.unread ? "paused" : "active")}">
                ${escapeHtml(item.unread ? "Nuevo" : "Activo")}
              </span>
            </div>
            <p class="territory-inline-note">${escapeHtml(item.lastMessagePreview || "Todavia no hay mensajes en este chat.")}</p>
          </button>
        `;
      })
      .join("");
  }

  const activeThread = threads.find(item => item.id === activeThreadId) || null;

  if (!activeThread) {
    threadPanel.hidden = true;
    threadName.textContent = "Selecciona un chat";
    threadMeta.textContent = "Abre un contacto para ver sus mensajes.";
    threadStatus.dataset.state = "active";
    threadStatus.textContent = "Activo";
    threadMessages.innerHTML = '<div class="team-seat-empty">Selecciona un chat para empezar a escribir.</div>';
    return "";
  }

  threadPanel.hidden = false;
  threadName.textContent = activeThread.contact?.name || "Cuenta";
  threadMeta.textContent = [activeThread.contact?.relationLabel || "", activeThread.contact?.email || ""]
    .filter(Boolean)
    .join(" · ");
  threadStatus.dataset.state = activeThread.unread ? "paused" : "active";
  threadStatus.textContent = activeThread.unread ? "Nuevo" : "Activo";
  threadMessages.innerHTML = Array.isArray(activeThread.messages) && activeThread.messages.length
    ? activeThread.messages
        .map(item => {
          const isOwn = String(item.senderUserId || "") === String(currentUserId || "");
          return `
            <article class="territory-result-card coach-direct-message-item${isOwn ? " is-own" : ""}">
              <strong>${escapeHtml(isOwn ? "Tu cuenta" : item.senderName || activeThread.contact?.name || "Cuenta")}</strong>
              <span>${escapeHtml(formatDateTimeShort(item.createdAt))}</span>
              <p>${escapeHtml(item.body || "")}</p>
            </article>
          `;
        })
        .join("")
    : '<div class="team-seat-empty">Todavia no hay mensajes en este chat.</div>';

  return activeThreadId;
}

function initCoachMessagesWorkspace(user = null) {
  const bulletinForm = document.querySelector("[data-bulletin-form]");
  const bulletinFeedback = document.querySelector("[data-bulletin-feedback]");
  const bulletinSave = document.querySelector("[data-bulletin-save]");
  const bulletinScopeSelect = document.querySelector("[data-bulletin-scope]");
  const form = document.querySelector("[data-support-message-form]");
  const feedbackNode = document.querySelector("[data-support-message-feedback]");
  const submitButton = document.querySelector("[data-support-message-save]");
  const summaryFeedback = document.querySelector("[data-messages-feedback]");
  const markReadButton = document.querySelector("[data-messages-mark-read]");
  const quickOpenButtons = document.querySelectorAll("[data-coach-open-messages]");
  const directThreadForm = document.querySelector("[data-direct-thread-form]");
  const directThreadFeedback = document.querySelector("[data-direct-thread-feedback]");
  const directThreadButton = document.querySelector("[data-direct-thread-open]");
  const directThreadList = document.querySelector("[data-direct-thread-list]");
  const directMessageForm = document.querySelector("[data-direct-message-form]");
  const directMessageFeedback = document.querySelector("[data-direct-message-feedback]");
  const directMessageButton = document.querySelector("[data-direct-message-save]");

  if (!form || !summaryFeedback) {
    return;
  }

  if (!user) {
    renderCoachMessagesSummary(null);
    renderCoachAnnouncements([]);
    renderCoachBulletinComposer(null);
    renderCoachDirectWorkspace(null, "", "");
    renderCoachSupportThread(null);
    return;
  }

  let latestOverview = {
    announcements: [],
    supportThread: null,
    direct: { contacts: [], threads: [], unreadCount: 0 },
    bulletinOptions: { canSendTeam: false, canSendTerritory: false, territories: [] },
    unread: { announcements: 0, support: 0, direct: 0, total: 0 }
  };
  let activeDirectThreadId = "";

  const refreshOverviewUi = () => {
    renderCoachMessagesSummary(latestOverview);
    renderCoachAnnouncements(latestOverview.announcements || []);
    renderCoachBulletinComposer(latestOverview.bulletinOptions || null);
    activeDirectThreadId = renderCoachDirectWorkspace(latestOverview.direct || null, activeDirectThreadId, user.id || "");
    renderCoachSupportThread(latestOverview.supportThread || null);
  };

  const loadOverview = async () => {
    const data = await apiRequest("/api/coach/messages/overview");
    latestOverview = data || latestOverview;
    refreshOverviewUi();
    const messagesAreOpen = !document.hidden && Array.from(quickOpenButtons).some(button => button.getAttribute("aria-pressed") === "true");
    const ids = (latestOverview.announcements || []).filter(item => !item.read).map(item => item.id).filter(Boolean);
    if (messagesAreOpen && ids.length) {
      const receipt = await apiRequest("/api/coach/announcements/read", {
        method: "POST", body: { accountId: String(user.id), ids }
      });
      const readIds = new Set(Array.isArray(receipt.readIds) ? receipt.readIds : []);
      latestOverview.announcements = latestOverview.announcements.map(item => readIds.has(item.id) ? { ...item, read: true } : item);
      const remaining = latestOverview.announcements.filter(item => !item.read).length;
      latestOverview.unread = { ...latestOverview.unread, announcements: remaining,
        total: remaining + Number(latestOverview.unread?.support || 0) + Number(latestOverview.unread?.direct || 0) };
      refreshOverviewUi();
    }
    return latestOverview;
  };

  quickOpenButtons.forEach(button => {
    button.addEventListener("click", () => {
      if (!setCoachWorkspaceTab("mensajes")) return;
      window.scrollTo({ top: 0, behavior: "instant" });
      clearMessage(summaryFeedback);
      loadOverview().catch(error => {
        setMessage(summaryFeedback, error.message || "No pude cargar tus mensajes internos.", "error");
      });
    });
  });

  markReadButton?.addEventListener("click", async () => {
    clearMessage(summaryFeedback);
    setButtonLoading(markReadButton, true, "Marcando...");

    try {
      await apiRequest("/api/coach/messages/read-all", {
        method: "POST"
      });
      const teamRead = coachTeamChatController ? await coachTeamChatController.markAllRead() : true;
      setMessage(summaryFeedback, teamRead
        ? "Tus boletines, chats y soporte quedaron marcados como leídos."
        : "Avisos y privados actualizados. No pude confirmar los leídos del equipo; vuelve a intentarlo.", teamRead ? "success" : "error");
      await loadOverview();
    } catch (error) {
      setMessage(summaryFeedback, error.message, "error");
    } finally {
      setButtonLoading(markReadButton, false);
    }
  });

  bulletinScopeSelect?.addEventListener("change", () => {
    renderCoachBulletinComposer(latestOverview.bulletinOptions || null);
  });

  bulletinForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(bulletinFeedback);
    setButtonLoading(bulletinSave, true, "Mandando...");

    try {
      const formData = new FormData(bulletinForm);
      await apiRequest("/api/coach/announcements", {
        method: "POST",
        body: {
          scopeType: formData.get("scopeType"),
          territoryId: formData.get("territoryId"),
          title: formData.get("title"),
          body: formData.get("body"),
          priority: formData.get("priority")
        }
      });
      setMessage(bulletinFeedback, "Tu boletin interno ya se mando.", "success");
      bulletinForm.reset();
      renderCoachBulletinComposer(latestOverview.bulletinOptions || null);
      await loadOverview();
    } catch (error) {
      setMessage(bulletinFeedback, error.message, "error");
    } finally {
      setButtonLoading(bulletinSave, false);
    }
  });

  directThreadForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(directThreadFeedback);
    setButtonLoading(directThreadButton, true, "Abriendo...");

    try {
      const formData = new FormData(directThreadForm);
      const data = await apiRequest("/api/coach/direct/threads", {
        method: "POST",
        body: {
          targetUserId: formData.get("targetUserId")
        }
      });
      activeDirectThreadId = data?.threadId || "";
      setMessage(directThreadFeedback, "Chat interno listo para usar.", "success");
      await loadOverview();
    } catch (error) {
      setMessage(directThreadFeedback, error.message, "error");
    } finally {
      setButtonLoading(directThreadButton, false);
    }
  });

  directThreadList?.addEventListener("click", async event => {
    const button = event.target.closest("[data-direct-thread-select]");

    if (!button) {
      return;
    }

    const threadId = String(button.getAttribute("data-direct-thread-select") || "").trim();

    if (!threadId) {
      return;
    }

    activeDirectThreadId = threadId;
    clearMessage(directThreadFeedback);
    const thread = Array.isArray(latestOverview.direct?.threads)
      ? latestOverview.direct.threads.find(item => item.id === threadId)
      : null;

    if (thread?.unread) {
      try {
        await apiRequest(`/api/coach/direct/threads/${threadId}/read`, {
          method: "POST"
        });
        await loadOverview();
      } catch (error) {
        setMessage(directThreadFeedback, error.message, "error");
      }
      return;
    }

    activeDirectThreadId = renderCoachDirectWorkspace(latestOverview.direct || null, activeDirectThreadId, user.id || "");
  });

  directMessageForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(directMessageFeedback);

    if (!activeDirectThreadId) {
      setMessage(directMessageFeedback, "Abre un chat antes de mandar un mensaje.", "error");
      return;
    }

    setButtonLoading(directMessageButton, true, "Mandando...");

    try {
      const formData = new FormData(directMessageForm);
      await apiRequest(`/api/coach/direct/threads/${activeDirectThreadId}/messages`, {
        method: "POST",
        body: {
          body: formData.get("body")
        }
      });
      directMessageForm.reset();
      await loadOverview();
    } catch (error) {
      setMessage(directMessageFeedback, error.message, "error");
    } finally {
      setButtonLoading(directMessageButton, false);
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(submitButton, true, "Mandando...");

    try {
      const formData = new FormData(form);
      await apiRequest("/api/coach/support/messages", {
        method: "POST",
        body: {
          body: formData.get("body")
        }
      });
      setMessage(feedbackNode, "Tu mensaje ya quedo enviado a soporte.", "success");
      form.reset();
      await loadOverview();
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(submitButton, false);
    }
  });

  loadOverview().catch(error => {
    setMessage(summaryFeedback, error.message || "No pude cargar tus mensajes internos.", "error");
  });
}

function renderCoachRepLeadSummary(summary) {
  const safeSummary = summary || {};
  const scoreboard = safeSummary.scoreboard || {};

  document.querySelectorAll("[data-coach-rifa-hot]").forEach(node => {
    node.textContent = String(scoreboard.hot || 0);
  });

  document.querySelectorAll("[data-coach-rifa-warm]").forEach(node => {
    node.textContent = String(scoreboard.warm || 0);
  });

  document.querySelectorAll("[data-coach-rifa-cold]").forEach(node => {
    node.textContent = String(scoreboard.cold || 0);
  });

  document.querySelectorAll("[data-coach-rifa-dead]").forEach(node => {
    node.textContent = String(scoreboard.dead || 0);
  });

  document.querySelectorAll("[data-coach-rifa-statuses]").forEach(node => {
    node.textContent = joinCoachInsightList(safeSummary.topStatuses, "Sin datos todavia.");
  });

  document.querySelectorAll("[data-coach-rifa-angles]").forEach(node => {
    node.textContent = joinCoachInsightList(safeSummary.topScriptAngles, "Sin datos todavia.");
  });
}

function renderActiveLeadContext(context) {
  const safeContext = context || {};
  const scoreCopy =
    safeContext.leadTemperature || safeContext.callStatus
      ? `${formatCoachInsightLabel(safeContext.leadTemperature || "sin score")} · ${formatCoachInsightLabel(
          safeContext.callStatus || "sin estado"
        )}`
      : "Sin score todavia.";

  document.querySelectorAll("[data-coach-active-lead-name]").forEach(node => {
    node.textContent = safeContext.leadName
      ? `${safeContext.leadName}${safeContext.leadId ? ` · Lead ${safeContext.leadId}` : ""}`
      : "Sin lead detectado todavia.";
  });

  document.querySelectorAll("[data-coach-active-lead-score]").forEach(node => {
    node.textContent = scoreCopy;
  });

  document.querySelectorAll("[data-coach-active-lead-next]").forEach(node => {
    node.textContent = safeContext.nextStep
      ? formatCoachInsightLabel(safeContext.nextStep)
      : "Sin siguiente paso todavia.";
  });

  document.querySelectorAll("[data-coach-active-lead-angle]").forEach(node => {
    node.textContent = safeContext.bestScriptAngle
      ? formatCoachInsightLabel(safeContext.bestScriptAngle)
      : "Sin angulo todavia.";
  });
}

function resolveCoachMarketingBadgeState(value = "") {
  const states = {
    active: "green",
    connected: "green",
    published: "green",
    approved: "green",
    processed: "green",
    ok: "green",
    ready: "blue",
    scheduled: "blue",
    internal_review: "blue",
    queued: "sky",
    pending: "amber",
    paused: "amber",
    needs_assets: "amber",
    attention: "amber",
    draft: "slate",
    archived: "slate",
    not_connected: "slate",
    ignored: "slate",
    blocked: "rose",
    failed: "rose",
    error: "rose"
  };

  return states[String(value || "").trim().toLowerCase()] || "slate";
}

function formatCoachMarketingViewerMode(value = "") {
  const labels = {
    manager: "Manager",
    leader: "Leader",
    seat: "Seat",
    owner: "Owner"
  };

  return labels[String(value || "").trim().toLowerCase()] || "Seat";
}

function formatCoachMarketingScopeLabel(value = "") {
  return String(value || "").trim().toLowerCase() === "mine" ? "Solo lo mio" : "Todo el equipo";
}

function initCoachMarketingWorkspace(user = null, marketingModule = null) {
  const bootstrapButton = document.querySelector("[data-marketing-bootstrap]");
  const refreshButton = document.querySelector("[data-marketing-refresh]");
  const summaryFeedback = document.querySelector("[data-marketing-feedback]");
  const visibilityForm = document.querySelector("[data-marketing-visibility-form]");
  const visibilityApplyButton = document.querySelector("[data-marketing-visibility-apply]");
  const visibilityFeedback = document.querySelector("[data-marketing-visibility-feedback]");
  const visibilityScopeSelect = document.querySelector("[data-marketing-visibility-scope-select]");
  const visibilityMemberSelect = document.querySelector("[data-marketing-visibility-member-select]");
  const visibilityCopy = document.querySelector("[data-marketing-visibility-copy]");
  const teamChipList = document.querySelector("[data-marketing-team-chip-list]");
  const providerList = document.querySelector("[data-marketing-provider-list]");
  const integrationForm = document.querySelector("[data-marketing-integration-form]");
  const integrationSaveButton = document.querySelector("[data-marketing-integration-save]");
  const integrationFeedback = document.querySelector("[data-marketing-integration-feedback]");
  const integrationList = document.querySelector("[data-marketing-integration-list]");
  const channelForm = document.querySelector("[data-marketing-channel-form]");
  const channelSaveButton = document.querySelector("[data-marketing-channel-save]");
  const channelFeedback = document.querySelector("[data-marketing-channel-feedback]");
  const channelList = document.querySelector("[data-marketing-channel-list]");
  const campaignForm = document.querySelector("[data-marketing-campaign-form]");
  const campaignSaveButton = document.querySelector("[data-marketing-campaign-save]");
  const campaignFeedback = document.querySelector("[data-marketing-campaign-feedback]");
  const campaignList = document.querySelector("[data-marketing-campaign-list]");
  const campaignOpsForm = document.querySelector("[data-marketing-campaign-ops-form]");
  const campaignOpsSelect = document.querySelector("[data-marketing-campaign-ops-select]");
  const campaignOpsSaveButton = document.querySelector("[data-marketing-campaign-ops-save]");
  const campaignValidateButton = document.querySelector("[data-marketing-campaign-validate]");
  const campaignQueueButton = document.querySelector("[data-marketing-campaign-queue]");
  const campaignLiveButton = document.querySelector("[data-marketing-campaign-live]");
  const campaignPauseButton = document.querySelector("[data-marketing-campaign-pause]");
  const campaignOpsFeedback = document.querySelector("[data-marketing-campaign-ops-feedback]");
  const campaignWorkflowCopy = document.querySelector("[data-marketing-campaign-workflow-copy]");
  const campaignCheckList = document.querySelector("[data-marketing-campaign-check-list]");
  const campaignPreviewList = document.querySelector("[data-marketing-campaign-preview-list]");
  const reportingForm = document.querySelector("[data-marketing-reporting-form]");
  const reportingSaveButton = document.querySelector("[data-marketing-reporting-save]");
  const reportingFeedback = document.querySelector("[data-marketing-reporting-feedback]");
  const reportingCampaignSelect = document.querySelector("[data-marketing-reporting-campaign-select]");
  const reportingCopy = document.querySelector("[data-marketing-reporting-copy]");
  const reportingPreviewList = document.querySelector("[data-marketing-reporting-preview-list]");
  const reportingTopList = document.querySelector("[data-marketing-reporting-top-list]");
  const creativeForm = document.querySelector("[data-marketing-creative-form]");
  const creativeSaveButton = document.querySelector("[data-marketing-creative-save]");
  const creativeFeedback = document.querySelector("[data-marketing-creative-feedback]");
  const creativeList = document.querySelector("[data-marketing-creative-list]");
  const publicationForm = document.querySelector("[data-marketing-publication-form]");
  const publicationSaveButton = document.querySelector("[data-marketing-publication-save]");
  const publicationFeedback = document.querySelector("[data-marketing-publication-feedback]");
  const publicationList = document.querySelector("[data-marketing-publication-list]");
  const publicationOpsForm = document.querySelector("[data-marketing-publication-ops-form]");
  const publicationOpsSelect = document.querySelector("[data-marketing-publication-ops-select]");
  const publicationValidateButton = document.querySelector("[data-marketing-publication-validate]");
  const publicationQueueButton = document.querySelector("[data-marketing-publication-queue]");
  const publicationPublishButton = document.querySelector("[data-marketing-publication-publish]");
  const publicationOpsFeedback = document.querySelector("[data-marketing-publication-ops-feedback]");
  const publicationWorkflowCopy = document.querySelector("[data-marketing-publication-workflow-copy]");
  const publicationCheckList = document.querySelector("[data-marketing-publication-check-list]");
  const publicationPreviewList = document.querySelector("[data-marketing-publication-preview-list]");
  const eventList = document.querySelector("[data-marketing-event-list]");
  const overviewCopy = document.querySelector("[data-marketing-overview-copy]");
  const attributionSourceList = document.querySelector("[data-marketing-attribution-source-list]");
  const attributionCampaignList = document.querySelector("[data-marketing-attribution-campaign-list]");
  const attributionCaptureList = document.querySelector("[data-marketing-attribution-capture-list]");
  const automationForm = document.querySelector("[data-marketing-automation-form]");
  const automationSaveButton = document.querySelector("[data-marketing-automation-save]");
  const automationPreviewButton = document.querySelector("[data-marketing-automation-preview]");
  const automationFeedback = document.querySelector("[data-marketing-automation-feedback]");
  const automationSelect = document.querySelector("[data-marketing-automation-select]");
  const automationPreviewCopy = document.querySelector("[data-marketing-automation-preview-copy]");
  const automationPreviewList = document.querySelector("[data-marketing-automation-preview-list]");
  const automationList = document.querySelector("[data-marketing-automation-list]");
  const automationRunFeedback = document.querySelector("[data-marketing-automation-run-feedback]");
  const automationRunCopy = document.querySelector("[data-marketing-automation-run-copy]");
  const automationRunList = document.querySelector("[data-marketing-automation-run-list]");
  const intakeCreateForm = document.querySelector("[data-marketing-intake-create-form]");
  const intakeCreateSaveButton = document.querySelector("[data-marketing-intake-create-save]");
  const intakeCreateFeedback = document.querySelector("[data-marketing-intake-create-feedback]");
  const intakeConfigForm = document.querySelector("[data-marketing-intake-config-form]");
  const intakeSaveButton = document.querySelector("[data-marketing-intake-save]");
  const intakePreviewButton = document.querySelector("[data-marketing-intake-preview]");
  const intakeFeedback = document.querySelector("[data-marketing-intake-feedback]");
  const intakeSelect = document.querySelector("[data-marketing-intake-select]");
  const intakeEndpointPath = document.querySelector("[data-marketing-intake-endpoint-path]");
  const intakeSummaryCopy = document.querySelector("[data-marketing-intake-summary-copy]");
  const intakePreviewList = document.querySelector("[data-marketing-intake-preview-list]");
  const intakeList = document.querySelector("[data-marketing-intake-list]");
  const connectorForm = document.querySelector("[data-marketing-connector-form]");
  const connectorSaveButton = document.querySelector("[data-marketing-connector-save]");
  const connectorFeedback = document.querySelector("[data-marketing-connector-feedback]");
  const connectorSelect = document.querySelector("[data-marketing-connector-select]");
  const connectorSummaryCopy = document.querySelector("[data-marketing-connector-summary-copy]");
  const connectorChipList = document.querySelector("[data-marketing-connector-chip-list]");
  const healthForm = document.querySelector("[data-marketing-health-form]");
  const healthSaveButton = document.querySelector("[data-marketing-health-save]");
  const healthFeedback = document.querySelector("[data-marketing-health-feedback]");
  const authForm = document.querySelector("[data-marketing-auth-form]");
  const authPrepareButton = document.querySelector("[data-marketing-auth-prepare]");
  const tokenSaveButton = document.querySelector("[data-marketing-token-save]");
  const syncQueueButton = document.querySelector("[data-marketing-sync-queue]");
  const authFeedback = document.querySelector("[data-marketing-auth-feedback]");
  const authSummaryCopy = document.querySelector("[data-marketing-auth-summary-copy]");
  const authSessionStatusNode = document.querySelector("[data-marketing-auth-session-status]");
  const tokenStatusNode = document.querySelector("[data-marketing-token-status]");
  const syncStatusNode = document.querySelector("[data-marketing-sync-status]");
  const syncJobNode = document.querySelector("[data-marketing-sync-job]");

  if (
    !bootstrapButton ||
    !refreshButton ||
    !visibilityForm ||
    !visibilityScopeSelect ||
    !visibilityMemberSelect ||
    !teamChipList ||
    !providerList ||
    !integrationForm ||
    !integrationList ||
    !channelForm ||
    !channelList ||
    !campaignForm ||
    !campaignList ||
    !campaignOpsForm ||
    !campaignOpsSelect ||
    !campaignCheckList ||
    !campaignPreviewList ||
    !reportingForm ||
    !reportingCampaignSelect ||
    !reportingPreviewList ||
    !reportingTopList ||
    !creativeForm ||
    !creativeList ||
    !publicationForm ||
    !publicationList ||
    !publicationOpsForm ||
    !publicationOpsSelect ||
    !publicationCheckList ||
    !publicationPreviewList ||
    !eventList ||
    !attributionSourceList ||
    !attributionCampaignList ||
    !attributionCaptureList ||
    !automationForm ||
    !automationSelect ||
    !automationPreviewList ||
    !automationList ||
    !automationRunList ||
    !intakeCreateForm ||
    !intakeConfigForm ||
    !intakeSelect ||
    !intakePreviewList ||
    !intakeList ||
    !connectorForm ||
    !connectorSelect ||
    !connectorChipList ||
    !healthForm ||
    !authForm
  ) {
    return;
  }

  if (getCoachPortalMode(user) === "telemarketing") {
    return;
  }

  const summaryNodes = {
    integrations: document.querySelector("[data-marketing-summary-integrations]"),
    channels: document.querySelector("[data-marketing-summary-channels]"),
    campaigns: document.querySelector("[data-marketing-summary-campaigns]"),
    creatives: document.querySelector("[data-marketing-summary-creatives]"),
    publications: document.querySelector("[data-marketing-summary-publications]"),
    intakeSources: document.querySelector("[data-marketing-summary-intakes]"),
    automations: document.querySelector("[data-marketing-summary-automations]"),
    events: document.querySelector("[data-marketing-summary-events]"),
    permissionMode: document.querySelector("[data-marketing-permission-mode]"),
    permissionScope: document.querySelector("[data-marketing-permission-scope]"),
    teamSeats: document.querySelector("[data-marketing-team-seats]"),
    teamMembers: document.querySelector("[data-marketing-team-members]"),
    connected: document.querySelector("[data-marketing-health-connected]"),
    activeIntakeSources: document.querySelector("[data-marketing-health-active-intakes]"),
    activeAutomations: document.querySelector("[data-marketing-health-active-automations]"),
    failedPublications: document.querySelector("[data-marketing-health-failed-publications]"),
    failedEvents: document.querySelector("[data-marketing-health-failed-events]"),
    captureTotal: document.querySelector("[data-marketing-capture-total]"),
    captureLeads: document.querySelector("[data-marketing-capture-leads]"),
    captureRecruitment: document.querySelector("[data-marketing-capture-recruitment]"),
    captureAttributed: document.querySelector("[data-marketing-capture-attributed]"),
    captureCampaigns: document.querySelector("[data-marketing-capture-campaigns]"),
    captureMediums: document.querySelector("[data-marketing-capture-mediums]"),
    campaignScore: document.querySelector("[data-marketing-campaign-score]"),
    campaignOk: document.querySelector("[data-marketing-campaign-ok]"),
    campaignAttention: document.querySelector("[data-marketing-campaign-attention]"),
    campaignErrors: document.querySelector("[data-marketing-campaign-errors]"),
    reportingActive: document.querySelector("[data-marketing-reporting-active]"),
    reportingSpend: document.querySelector("[data-marketing-reporting-spend]"),
    reportingLeads: document.querySelector("[data-marketing-reporting-leads]"),
    reportingCpl: document.querySelector("[data-marketing-reporting-cpl]"),
    reportingConversions: document.querySelector("[data-marketing-reporting-conversions]"),
    reportingSales: document.querySelector("[data-marketing-reporting-sales]"),
    reportingRevenue: document.querySelector("[data-marketing-reporting-revenue]"),
    reportingRoas: document.querySelector("[data-marketing-reporting-roas]"),
    publicationScore: document.querySelector("[data-marketing-publication-score]"),
    publicationOk: document.querySelector("[data-marketing-publication-ok]"),
    publicationAttention: document.querySelector("[data-marketing-publication-attention]"),
    publicationErrors: document.querySelector("[data-marketing-publication-errors]"),
    automationRunTotal: document.querySelector("[data-marketing-automation-run-total]"),
    automationRunQueued: document.querySelector("[data-marketing-automation-run-queued]"),
    automationRunCompleted: document.querySelector("[data-marketing-automation-run-completed]"),
    automationRunFailed: document.querySelector("[data-marketing-automation-run-failed]"),
    connectorScopeTotal: document.querySelector("[data-marketing-connector-scope-total]"),
    connectorScopeGranted: document.querySelector("[data-marketing-connector-scope-granted]"),
    connectorScopeMissing: document.querySelector("[data-marketing-connector-scope-missing]"),
    connectorConfigTotal: document.querySelector("[data-marketing-connector-config-total]")
  };

  const templateSelect = integrationForm.querySelector("[data-marketing-template-select]");
  const channelIntegrationSelect = channelForm.querySelector("[data-marketing-channel-integration-select]");
  const campaignIntegrationSelect = campaignForm.querySelector("[data-marketing-campaign-integration-select]");
  const campaignChannelSelect = campaignForm.querySelector("[data-marketing-campaign-channel-select]");
  const campaignReviewSelect = campaignOpsForm.querySelector("[data-marketing-campaign-review-select]");
  const creativeCampaignSelect = creativeForm.querySelector("[data-marketing-creative-campaign-select]");
  const publicationChannelSelect = publicationForm.querySelector("[data-marketing-publication-channel-select]");
  const publicationCampaignSelect = publicationForm.querySelector("[data-marketing-publication-campaign-select]");
  const publicationCreativeSelect = publicationForm.querySelector("[data-marketing-publication-creative-select]");
  const publicationReviewSelect = publicationOpsForm.querySelector("[data-marketing-publication-review-select]");
  const intakeCreateIntegrationSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-integration-select]");
  const intakeCreateChannelSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-channel-select]");
  const intakeCreateCampaignSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-campaign-select]");
  const intakeCreateCaptureSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-capture-select]");
  const intakeCreateTypeSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-type-select]");
  const intakeCreateStatusSelect = intakeCreateForm.querySelector("[data-marketing-intake-create-status-select]");
  const automationStatusSelect = automationForm.querySelector("[data-marketing-automation-status-select]");
  const automationTriggerSelect = automationForm.querySelector("[data-marketing-automation-trigger-select]");
  const automationActionSelect = automationForm.querySelector("[data-marketing-automation-action-select]");
  const automationIntegrationSelect = automationForm.querySelector("[data-marketing-automation-integration-select]");
  const automationCampaignSelect = automationForm.querySelector("[data-marketing-automation-campaign-select]");
  const automationPublicationSelect = automationForm.querySelector("[data-marketing-automation-publication-select]");
  const automationIntakeSelect = automationForm.querySelector("[data-marketing-automation-intake-select]");
  const intakeIntegrationSelect = intakeConfigForm.querySelector("[data-marketing-intake-integration-select]");
  const intakeChannelSelect = intakeConfigForm.querySelector("[data-marketing-intake-channel-select]");
  const intakeCampaignSelect = intakeConfigForm.querySelector("[data-marketing-intake-campaign-select]");
  const intakeStatusSelect = intakeConfigForm.querySelector("[data-marketing-intake-status-select]");
  const intakeCaptureSelect = intakeConfigForm.querySelector("[data-marketing-intake-capture-select]");
  const intakeTypeSelect = intakeConfigForm.querySelector("[data-marketing-intake-type-select]");
  const connectorStatusSelect = connectorForm.querySelector("[data-marketing-connector-status-select]");
  const connectorConnectionSelect = connectorForm.querySelector("[data-marketing-connector-connection-select]");
  const connectorAuthSelect = connectorForm.querySelector("[data-marketing-connector-auth-select]");
  const connectorAccountTypeSelect = connectorForm.querySelector("[data-marketing-connector-account-type-select]");
  const healthStatusSelect = healthForm.querySelector("[data-marketing-health-status-select]");
  const healthConnectionSelect = healthForm.querySelector("[data-marketing-health-connection-select]");
  const tokenStatusSelect = authForm.querySelector("[data-marketing-token-status-select]");
  const tokenExpiryInput = authForm.querySelector("[data-marketing-token-expiry-input]");
  const tokenRefreshCheckbox = authForm.querySelector("[data-marketing-token-refresh-checkbox]");
  const syncFullCheckbox = authForm.querySelector("[data-marketing-sync-full-checkbox]");

  const state = {
    module: marketingModule || {},
    catalog: null,
    overview: null,
    integrations: [],
    channels: [],
    campaigns: [],
    creatives: [],
    publications: [],
    automations: [],
    automationRuns: [],
    intakeSources: [],
    events: [],
    selectedIntegrationId: "",
    selectedCampaignId: "",
    selectedPublicationId: "",
    selectedAutomationId: "",
    selectedIntakeSourceId: "",
    campaignWorkflow: null,
    publicationWorkflow: null,
    automationPreview: null,
    intakePreview: null,
    filters: {
      scope: marketingModule?.permissions?.scope || "team",
      generatedByUserId: marketingModule?.permissions?.generatedByUserId || ""
    }
  };

  const renderEmptyState = (target, message) => {
    if (!target) {
      return;
    }

    target.innerHTML = `<div class="team-seat-empty">${escapeHtml(message)}</div>`;
  };

  const setSummaryValue = (node, value) => {
    if (node) {
      node.textContent = String(value || 0);
    }
  };

  const parseListInput = value =>
    String(value || "")
      .split(/\n|,/)
      .map(item => item.trim())
      .filter(Boolean);

  const stringifyListInput = value => (Array.isArray(value) ? value.join("\n") : "");

  const parseConfigInput = value => {
    const raw = String(value || "").trim();

    if (!raw) {
      return null;
    }

    try {
      const parsed = JSON.parse(raw);
      return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : null;
    } catch (error) {
      const lines = raw.split("\n").map(item => item.trim()).filter(Boolean);
      const config = {};

      lines.forEach(line => {
        const separatorIndex = line.indexOf(":");

        if (separatorIndex <= 0) {
          return;
        }

        const key = line.slice(0, separatorIndex).trim();
        const valueText = line.slice(separatorIndex + 1).trim();

        if (!key || !valueText) {
          return;
        }

        config[key] = valueText.includes(",")
          ? valueText
              .split(",")
              .map(item => item.trim())
              .filter(Boolean)
          : valueText;
      });

      return Object.keys(config).length ? config : null;
    }
  };

  const stringifyConfigInput = value => {
    if (!value || typeof value !== "object" || Array.isArray(value)) {
      return "";
    }

    return JSON.stringify(value, null, 2);
  };

  const getOverviewSnapshot = () => {
    const baseCounts = state.overview?.counts || {};
    const basePermissions = state.overview?.permissions || state.module?.permissions || {};
    const baseTeam = state.overview?.team || state.module?.team || {};

    return {
      foundationVersion: state.overview?.foundationVersion || state.module?.foundationVersion || 1,
      bootstrapped:
        state.overview?.bootstrapped === true ||
        state.module?.bootstrapped === true ||
        Number(state.module?.integrationsCount || 0) > 0,
      counts: {
        integrations: Number(baseCounts.integrations || state.module?.integrationsCount || 0),
        channels: Number(baseCounts.channels || 0),
        campaigns: Number(baseCounts.campaigns || 0),
        creatives: Number(baseCounts.creatives || 0),
        publications: Number(baseCounts.publications || 0),
        intakeSources: Number(baseCounts.intakeSources || state.module?.intakeSourcesCount || 0),
        automations: Number(baseCounts.automations || state.module?.automationsCount || 0),
        automationRuns: Number(baseCounts.automationRuns || state.module?.automationRunsCount || 0),
        events: Number(baseCounts.events || 0)
      },
      health: {
        connectedIntegrations: Number(state.overview?.health?.connectedIntegrations || 0),
        activeIntakeSources: Number(state.overview?.health?.activeIntakeSources || 0),
        activeAutomations: Number(state.overview?.health?.activeAutomations || 0),
        queuedAutomationRuns: Number(state.overview?.health?.queuedAutomationRuns || 0),
        failedAutomationRuns: Number(state.overview?.health?.failedAutomationRuns || 0),
        failedPublications: Number(state.overview?.health?.failedPublications || 0),
        failedEvents: Number(state.overview?.health?.failedEvents || 0)
      },
      capture: {
        totalCaptures: Number(state.overview?.capture?.totalCaptures || 0),
        leads: Number(state.overview?.capture?.leads || 0),
        recruitment: Number(state.overview?.capture?.recruitment || 0),
        attributedCaptures: Number(state.overview?.capture?.attributedCaptures || 0),
        campaignsDetected: Number(state.overview?.capture?.campaignsDetected || 0),
        mediumsDetected: Number(state.overview?.capture?.mediumsDetected || 0),
        topSources: Array.isArray(state.overview?.capture?.topSources) ? state.overview.capture.topSources : [],
        topCampaigns: Array.isArray(state.overview?.capture?.topCampaigns) ? state.overview.capture.topCampaigns : [],
        recentCaptures: Array.isArray(state.overview?.capture?.recentCaptures)
          ? state.overview.capture.recentCaptures
          : []
      },
      reporting: {
        activeCampaigns: Number(state.overview?.reporting?.activeCampaigns || 0),
        liveCampaigns: Number(state.overview?.reporting?.liveCampaigns || 0),
        campaignsWithSpend: Number(state.overview?.reporting?.campaignsWithSpend || 0),
        budgetAmount: Number(state.overview?.reporting?.budgetAmount || 0),
        reportedImpressions: Number(state.overview?.reporting?.reportedImpressions || 0),
        reportedClicks: Number(state.overview?.reporting?.reportedClicks || 0),
        reportedSpendAmount: Number(state.overview?.reporting?.reportedSpendAmount || 0),
        reportedConversions: Number(state.overview?.reporting?.reportedConversions || 0),
        reportedQualifiedLeads: Number(state.overview?.reporting?.reportedQualifiedLeads || 0),
        reportedAppointments: Number(state.overview?.reporting?.reportedAppointments || 0),
        effectiveWonSales: Number(state.overview?.reporting?.effectiveWonSales || 0),
        effectiveRevenueAmount: Number(state.overview?.reporting?.effectiveRevenueAmount || 0),
        capturedLeads: Number(state.overview?.reporting?.capturedLeads || 0),
        capturedRecruitment: Number(state.overview?.reporting?.capturedRecruitment || 0),
        ctrPercent: Number(state.overview?.reporting?.ctrPercent || 0),
        costPerClick: Number(state.overview?.reporting?.costPerClick || 0),
        costPerLead: Number(state.overview?.reporting?.costPerLead || 0),
        returnOnAdSpend: Number(state.overview?.reporting?.returnOnAdSpend || 0),
        topCampaigns: Array.isArray(state.overview?.reporting?.topCampaigns) ? state.overview.reporting.topCampaigns : [],
        recentCampaigns: Array.isArray(state.overview?.reporting?.recentCampaigns)
          ? state.overview.reporting.recentCampaigns
          : []
      },
      permissions: {
        viewerMode: String(basePermissions.viewerMode || "seat"),
        accountType: String(basePermissions.accountType || state.module?.permissions?.accountType || "owner"),
        teamRole: String(basePermissions.teamRole || "distribuidor"),
        scope: String(basePermissions.scope || state.filters.scope || "team"),
        generatedByUserId: String(basePermissions.generatedByUserId || state.filters.generatedByUserId || ""),
        canUseMarketing: basePermissions.canUseMarketing !== false,
        canFilterTeam: Boolean(basePermissions.canFilterTeam),
        canManageAllTeamData: Boolean(basePermissions.canManageAllTeamData),
        canEditOwnData: basePermissions.canEditOwnData !== false
      },
      team: {
        totalMembers: Number(baseTeam.totalMembers || 0),
        totalSeats: Number(baseTeam.totalSeats || 0),
        activeSeats: Number(baseTeam.activeSeats || 0),
        members: Array.isArray(baseTeam.members) ? baseTeam.members : [],
        scopeOptions: Array.isArray(baseTeam.scopeOptions) ? baseTeam.scopeOptions : []
      }
    };
  };

  const buildMarketingQueryString = extraParams => {
    const params = new URLSearchParams();
    const effectiveScope = String(state.filters.scope || "").trim() || "team";
    const effectiveMember = String(state.filters.generatedByUserId || "").trim();

    if (effectiveScope) {
      params.set("scope", effectiveScope);
    }

    if (effectiveMember) {
      params.set("generatedByUserId", effectiveMember);
    }

    Object.entries(extraParams || {}).forEach(([key, value]) => {
      if (value === null || value === undefined || value === "") {
        return;
      }

      params.set(key, String(value));
    });

    const queryString = params.toString();
    return queryString ? `?${queryString}` : "";
  };

  const buildSelectOptions = ({
    target = null,
    items = [],
    placeholder = "Selecciona una opcion",
    placeholderValue = "",
    valueKey = "id",
    labelBuilder = item => item?.label || item?.name || "Sin nombre"
  } = {}) => {
    if (!target) {
      return;
    }

    const previousValue = target.value;
    const safeItems = Array.isArray(items) ? items.filter(Boolean) : [];
    target.innerHTML = [
      `<option value="${escapeHtml(String(placeholderValue))}">${escapeHtml(placeholder)}</option>`,
      ...safeItems.map(item => {
        const rawValue = typeof valueKey === "function" ? valueKey(item) : item?.[valueKey];
        const label = labelBuilder(item);
        return `<option value="${escapeHtml(String(rawValue || ""))}">${escapeHtml(label)}</option>`;
      })
    ].join("");

    const hasPreviousValue = safeItems.some(item => {
      const rawValue = typeof valueKey === "function" ? valueKey(item) : item?.[valueKey];
      return String(rawValue || "") === String(previousValue || "");
    });

    target.value = hasPreviousValue ? previousValue : String(placeholderValue);
  };

  const buildChoiceSelectOptions = (target, items = [], placeholder = "Selecciona una opcion", allowEmpty = false) => {
    buildSelectOptions({
      target,
      items,
      placeholder,
      placeholderValue: allowEmpty ? "" : "",
      valueKey: "value",
      labelBuilder: item => item?.label || item?.value || "Sin opcion"
    });
  };

  const getSelectedIntegration = () =>
    state.integrations.find(entry => String(entry?.id || "") === String(state.selectedIntegrationId || "")) || null;

  const syncSelectedIntegration = preferredId => {
    const candidateId = String(preferredId || state.selectedIntegrationId || "").trim();
    const availableIds = state.integrations.map(item => String(item?.id || "")).filter(Boolean);

    if (!availableIds.length) {
      state.selectedIntegrationId = "";
      return null;
    }

    state.selectedIntegrationId = availableIds.includes(candidateId) ? candidateId : availableIds[0];
    return getSelectedIntegration();
  };

  const getSelectedCampaign = () =>
    state.campaigns.find(entry => String(entry?.id || "") === String(state.selectedCampaignId || "")) || null;

  const syncSelectedCampaign = preferredId => {
    const candidateId = String(preferredId || state.selectedCampaignId || "").trim();
    const availableIds = state.campaigns.map(item => String(item?.id || "")).filter(Boolean);

    if (!availableIds.length) {
      state.selectedCampaignId = "";
      state.campaignWorkflow = null;
      return null;
    }

    const nextId = availableIds.includes(candidateId) ? candidateId : availableIds[0];

    if (String(state.selectedCampaignId || "") !== String(nextId)) {
      state.campaignWorkflow = null;
    }

    state.selectedCampaignId = nextId;
    return getSelectedCampaign();
  };

  const getSelectedPublication = () =>
    state.publications.find(entry => String(entry?.id || "") === String(state.selectedPublicationId || "")) || null;

  const syncSelectedPublication = preferredId => {
    const candidateId = String(preferredId || state.selectedPublicationId || "").trim();
    const availableIds = state.publications.map(item => String(item?.id || "")).filter(Boolean);

    if (!availableIds.length) {
      state.selectedPublicationId = "";
      state.publicationWorkflow = null;
      return null;
    }

    const nextId = availableIds.includes(candidateId) ? candidateId : availableIds[0];

    if (String(state.selectedPublicationId || "") !== String(nextId)) {
      state.publicationWorkflow = null;
    }

    state.selectedPublicationId = nextId;
    return getSelectedPublication();
  };

  const getSelectedAutomation = () =>
    state.automations.find(entry => String(entry?.id || "") === String(state.selectedAutomationId || "")) || null;

  const syncSelectedAutomation = preferredId => {
    const candidateId = String(preferredId !== undefined ? preferredId : state.selectedAutomationId || "").trim();
    const availableIds = state.automations.map(item => String(item?.id || "")).filter(Boolean);

    if (!availableIds.length) {
      state.selectedAutomationId = "";
      state.automationPreview = null;
      return null;
    }

    if (!candidateId) {
      state.selectedAutomationId = "";
      state.automationPreview = null;
      return null;
    }

    const nextId = availableIds.includes(candidateId) ? candidateId : "";

    if (String(state.selectedAutomationId || "") !== String(nextId)) {
      state.automationPreview = null;
    }

    state.selectedAutomationId = nextId;
    return getSelectedAutomation();
  };

  const getSelectedIntakeSource = () =>
    state.intakeSources.find(entry => String(entry?.id || "") === String(state.selectedIntakeSourceId || "")) || null;

  const syncSelectedIntakeSource = preferredId => {
    const candidateId = String(preferredId || state.selectedIntakeSourceId || "").trim();
    const availableIds = state.intakeSources.map(item => String(item?.id || "")).filter(Boolean);

    if (!availableIds.length) {
      state.selectedIntakeSourceId = "";
      state.intakePreview = null;
      return null;
    }

    const nextId = availableIds.includes(candidateId) ? candidateId : availableIds[0];

    if (String(state.selectedIntakeSourceId || "") !== String(nextId)) {
      state.intakePreview = null;
    }

    state.selectedIntakeSourceId = nextId;
    return getSelectedIntakeSource();
  };

  const getIntegrationLabel = integrationId => {
    const item = state.integrations.find(entry => String(entry?.id || "") === String(integrationId || ""));
    return item?.label || item?.productLabel || "Sin integracion";
  };

  const getChannelLabel = channelId => {
    const item = state.channels.find(entry => String(entry?.id || "") === String(channelId || ""));
    return item?.label || item?.channelTypeLabel || "Sin canal";
  };

  const getCampaignLabel = campaignId => {
    const item = state.campaigns.find(entry => String(entry?.id || "") === String(campaignId || ""));
    return item?.name || "Sin campana";
  };

  const getCreativeLabel = creativeId => {
    const item = state.creatives.find(entry => String(entry?.id || "") === String(creativeId || ""));
    return item?.name || "Sin creativo";
  };

  const getAutomationLabel = automationId => {
    const item = state.automations.find(entry => String(entry?.id || "") === String(automationId || ""));
    return item?.label || "Sin automatizacion";
  };

  const getPublicationLabel = publicationId => {
    const item = state.publications.find(entry => String(entry?.id || "") === String(publicationId || ""));
    return item?.label || "Sin publicacion";
  };

  const getIntakeSourceLabel = intakeSourceId => {
    const item = state.intakeSources.find(entry => String(entry?.id || "") === String(intakeSourceId || ""));
    return item?.label || "Sin fuente";
  };

  const getMarketingActorLabel = item => {
    if (!item || typeof item !== "object") {
      return "Sin responsable";
    }

    const baseLabel = String(item.generatedByName || item.ownerName || "").trim();
    const roleLabel = item.generatedByAccountType ? formatCoachMarketingViewerMode(item.generatedByAccountType) : "";
    return [baseLabel || "Sin responsable", roleLabel].filter(Boolean).join(" · ");
  };

  const renderOverview = () => {
    const overview = getOverviewSnapshot();

    setSummaryValue(summaryNodes.integrations, overview.counts.integrations);
    setSummaryValue(summaryNodes.channels, overview.counts.channels);
    setSummaryValue(summaryNodes.campaigns, overview.counts.campaigns);
    setSummaryValue(summaryNodes.creatives, overview.counts.creatives);
    setSummaryValue(summaryNodes.publications, overview.counts.publications);
    setSummaryValue(summaryNodes.intakeSources, overview.counts.intakeSources);
    setSummaryValue(summaryNodes.automations, overview.counts.automations);
    setSummaryValue(summaryNodes.events, overview.counts.events);
    setSummaryValue(summaryNodes.connected, overview.health.connectedIntegrations);
    setSummaryValue(summaryNodes.activeIntakeSources, overview.health.activeIntakeSources);
    setSummaryValue(summaryNodes.activeAutomations, overview.health.activeAutomations);
    setSummaryValue(summaryNodes.failedPublications, overview.health.failedPublications);
    setSummaryValue(summaryNodes.failedEvents, overview.health.failedEvents);
    setSummaryValue(summaryNodes.captureTotal, overview.capture.totalCaptures);
    setSummaryValue(summaryNodes.captureLeads, overview.capture.leads);
    setSummaryValue(summaryNodes.captureRecruitment, overview.capture.recruitment);
    setSummaryValue(summaryNodes.captureAttributed, overview.capture.attributedCaptures);
    setSummaryValue(summaryNodes.captureCampaigns, overview.capture.campaignsDetected);
    setSummaryValue(summaryNodes.captureMediums, overview.capture.mediumsDetected);
    setSummaryValue(summaryNodes.reportingActive, overview.reporting.activeCampaigns);
    setSummaryValue(summaryNodes.reportingSpend, formatMoney(overview.reporting.reportedSpendAmount || 0));
    setSummaryValue(summaryNodes.reportingLeads, overview.reporting.capturedLeads);
    setSummaryValue(summaryNodes.reportingCpl, formatMoney(overview.reporting.costPerLead || 0));
    setSummaryValue(summaryNodes.reportingConversions, overview.reporting.reportedConversions);
    setSummaryValue(summaryNodes.reportingSales, overview.reporting.effectiveWonSales);
    setSummaryValue(summaryNodes.reportingRevenue, formatMoney(overview.reporting.effectiveRevenueAmount || 0));
    setSummaryValue(summaryNodes.reportingRoas, `${Number(overview.reporting.returnOnAdSpend || 0).toFixed(2)}x`);
    setSummaryValue(summaryNodes.permissionMode, formatCoachMarketingViewerMode(overview.permissions.viewerMode));
    setSummaryValue(summaryNodes.permissionScope, formatCoachMarketingScopeLabel(overview.permissions.scope));
    setSummaryValue(summaryNodes.teamSeats, overview.team.activeSeats);
    setSummaryValue(summaryNodes.teamMembers, overview.team.totalMembers);

    bootstrapButton.textContent = overview.bootstrapped ? "Verificar base" : "Preparar base";

    if (overviewCopy) {
      overviewCopy.textContent = overview.bootstrapped
        ? "Tu base ya tiene estructura interna. Desde aqui puedes seguir agregando integraciones, canales, campanas, creativos y publicaciones antes de enchufar APIs reales."
        : "Cuando prepares la base, Coach te crea los borradores iniciales para Meta, Google, TikTok, Instagram y Facebook sin pedirte credenciales todavia.";
    }
  };

  const renderVisibilityPanel = () => {
    const overview = getOverviewSnapshot();
    const teamMembers = Array.isArray(overview.team.members) ? overview.team.members : [];
    const scopeOptions = Array.isArray(overview.team.scopeOptions) ? overview.team.scopeOptions : [];
    const scopeFromServer = overview.permissions.scope || "team";
    const serverMemberId = String(overview.permissions.generatedByUserId || "").trim();

    buildSelectOptions({
      target: visibilityScopeSelect,
      items: scopeOptions,
      placeholder: "Vista",
      placeholderValue: "",
      valueKey: "value",
      labelBuilder: item => item?.label || item?.value || "Vista"
    });

    buildSelectOptions({
      target: visibilityMemberSelect,
      items: teamMembers,
      placeholder: overview.permissions.canFilterTeam ? "Todo el equipo" : "Mi espacio",
      labelBuilder: item => item?.label || item?.name || item?.email || "Miembro"
    });

    state.filters.scope = overview.permissions.canFilterTeam ? state.filters.scope || scopeFromServer : "mine";

    if (serverMemberId) {
      state.filters.generatedByUserId = serverMemberId;
    }

    if (
      state.filters.generatedByUserId &&
      !teamMembers.some(item => String(item?.userId || "") === String(state.filters.generatedByUserId || ""))
    ) {
      state.filters.generatedByUserId = "";
    }

    visibilityScopeSelect.value = state.filters.scope || scopeFromServer;

    if (!overview.permissions.canFilterTeam) {
      state.filters.scope = "mine";
      state.filters.generatedByUserId = "";
    } else if (state.filters.scope === "mine") {
      state.filters.generatedByUserId = "";
    }

    if (visibilityMemberSelect) {
      visibilityMemberSelect.disabled = !overview.permissions.canFilterTeam || state.filters.scope === "mine";
      visibilityMemberSelect.value = state.filters.generatedByUserId || "";
    }

    if (visibilityScopeSelect) {
      visibilityScopeSelect.disabled = !overview.permissions.canFilterTeam;
    }

    if (visibilityApplyButton) {
      visibilityApplyButton.disabled = !overview.permissions.canUseMarketing;
    }

    if (visibilityCopy) {
      const memberLabel =
        teamMembers.find(item => String(item?.userId || "") === String(state.filters.generatedByUserId || ""))?.label || "";
      visibilityCopy.textContent = [
        `${formatCoachMarketingViewerMode(overview.permissions.viewerMode)} · ${formatTeamSeatRoleLabel(
          overview.permissions.teamRole || ""
        )}`,
        formatCoachMarketingScopeLabel(state.filters.scope || overview.permissions.scope || "team"),
        memberLabel ? `Filtrado por ${memberLabel}` : "",
        overview.permissions.canManageAllTeamData ? "Puedes ver y operar el equipo completo." : "Solo operas tu propio espacio."
      ]
        .filter(Boolean)
        .join(" · ");
    }

    if (!teamMembers.length) {
      renderEmptyState(teamChipList, "Los miembros visibles apareceran aqui.");
      return;
    }

    teamChipList.innerHTML = teamMembers
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || item.name || "Miembro")}</strong>
            <span>${escapeHtml(
              [
                item.isOwner ? "Owner" : formatCoachMarketingViewerMode(item.accountType || "seat"),
                formatTeamSeatRoleLabel(item.teamRole || ""),
                item.isCurrentUser ? "Tu sesion" : ""
              ]
                .filter(Boolean)
                .join(" · ")
            )}</span>
          </div>
        `
      )
      .join("");
  };

  const renderProviderList = () => {
    const providers = Array.isArray(state.catalog?.providers)
      ? state.catalog.providers
      : Array.isArray(state.module?.supportedProviders)
        ? state.module.supportedProviders.map(item => ({
            label: item?.label || item?.provider || "Proveedor",
            products: []
          }))
        : [];

    if (!providers.length) {
      renderEmptyState(providerList, "El catalogo de proveedores aparecera aqui.");
      return;
    }

    providerList.innerHTML = providers
      .map(provider => {
        const totalProducts = Array.isArray(provider.products) ? provider.products.length : 0;
        return `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(provider.label || "Proveedor")}</strong>
            <span>${escapeHtml(totalProducts ? `${totalProducts} productos listos` : "Proveedor soportado")}</span>
          </div>
        `;
      })
      .join("");
  };

  const renderAttributionSources = () => {
    const items = getOverviewSnapshot().capture.topSources;

    if (!items.length) {
      renderEmptyState(attributionSourceList, "Las fuentes detectadas apareceran aqui.");
      return;
    }

    attributionSourceList.innerHTML = items
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Fuente")}</strong>
            <span>${escapeHtml(`${Number(item.total || 0)} capturas`)}</span>
          </div>
        `
      )
      .join("");
  };

  const renderAttributionCampaigns = () => {
    const items = getOverviewSnapshot().capture.topCampaigns;

    if (!items.length) {
      renderEmptyState(attributionCampaignList, "Las campanas detectadas apareceran aqui.");
      return;
    }

    attributionCampaignList.innerHTML = items
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Campana")}</strong>
            <span>${escapeHtml(`${Number(item.total || 0)} capturas`)}</span>
          </div>
        `
      )
      .join("");
  };

  const renderRecentCaptures = () => {
    const items = getOverviewSnapshot().capture.recentCaptures;

    if (!items.length) {
      renderEmptyState(attributionCaptureList, "Las capturas recientes apareceran aqui.");
      return;
    }

    attributionCaptureList.innerHTML = items
      .map(
        item => `
          <article class="territory-result-card">
            <strong>${escapeHtml(item.fullName || item.captureTypeLabel || "Captura")}</strong>
            <span>${escapeHtml(
              [item.captureTypeLabel || "", item.attribution?.providerLabel || "", formatDateTimeShort(item.updatedAt || item.createdAt)]
                .filter(Boolean)
                .join(" · ")
            )}</span>
            <p>${escapeHtml(
              item.summary ||
                item.attribution?.campaign ||
                item.attribution?.source ||
                item.attribution?.recordSourceLabel ||
                "Captura reciente del Coach."
            )}</p>
          </article>
        `
      )
      .join("");
  };

  const renderAutomationPrep = () => {
    const automation = syncSelectedAutomation();
    const preview =
      state.automationPreview && String(state.automationPreview?.automationId || "") === String(automation?.id || "")
        ? state.automationPreview
        : null;

    if (automationSelect) {
      automationSelect.value = state.selectedAutomationId || "";
    }

    if (!automation) {
      automationForm.reset();
      if (automationStatusSelect) {
        automationStatusSelect.value = state.catalog?.statuses?.automation?.[0]?.value || "draft";
      }
      if (automationTriggerSelect) {
        automationTriggerSelect.value = state.catalog?.automationTriggers?.[0]?.value || "lead_captured";
      }
      if (automationActionSelect) {
        automationActionSelect.value = state.catalog?.automationActions?.[0]?.value || "notify_owner";
      }
      if (automationIntegrationSelect) automationIntegrationSelect.value = "";
      if (automationCampaignSelect) automationCampaignSelect.value = "";
      if (automationPublicationSelect) automationPublicationSelect.value = "";
      if (automationIntakeSelect) automationIntakeSelect.value = "";
      if (automationPreviewCopy) {
        automationPreviewCopy.textContent =
          "Selecciona una automatizacion para ver sus filtros, su alcance y si ya encontro eventos recientes.";
      }
      renderEmptyState(automationPreviewList, "El diagnostico de la automatizacion aparecera aqui.");
      if (automationSaveButton) automationSaveButton.disabled = false;
      if (automationPreviewButton) automationPreviewButton.disabled = true;
      return;
    }

    if (automationSaveButton) automationSaveButton.disabled = false;
    if (automationPreviewButton) automationPreviewButton.disabled = false;

    automationForm.elements.automationId.value = automation.id || "";
    automationForm.elements.label.value = automation.label || "";
    automationForm.elements.filters.value = stringifyConfigInput(automation.filters || null);
    automationForm.elements.actionConfig.value = stringifyConfigInput(automation.actionConfig || null);
    automationForm.elements.notes.value = automation.notes || "";
    if (automationStatusSelect) automationStatusSelect.value = automation.status || "draft";
    if (automationTriggerSelect) automationTriggerSelect.value = automation.triggerEventType || "lead_captured";
    if (automationActionSelect) automationActionSelect.value = automation.actionType || "notify_owner";
    if (automationIntegrationSelect) automationIntegrationSelect.value = automation.integrationId || "";
    if (automationCampaignSelect) automationCampaignSelect.value = automation.campaignId || "";
    if (automationPublicationSelect) automationPublicationSelect.value = automation.publicationId || "";
    if (automationIntakeSelect) automationIntakeSelect.value = automation.intakeSourceId || "";

    if (automationPreviewCopy) {
      automationPreviewCopy.textContent = preview
        ? preview.summary || "La automatizacion ya se probo con eventos recientes."
        : [
            automation.label || "Automatizacion",
            automation.triggerEventTypeLabel || "Sin disparador",
            automation.actionTypeLabel || "Sin accion",
            automation.lastMatchedAt
              ? `Ultimo match ${formatDateTimeShort(automation.lastMatchedAt)}`
              : "Sin coincidencias todavia"
          ]
            .filter(Boolean)
            .join(" · ");
    }

    const diagnostics = [
      {
        label: "Estado",
        value: automation.statusLabel || "Borrador",
        detail: automation.providerLabel || "Sistema"
      },
      {
        label: "Disparador",
        value: automation.triggerEventTypeLabel || "Sin disparador",
        detail: automation.productLabel || "Producto"
      },
      {
        label: "Accion",
        value: automation.actionTypeLabel || "Sin accion",
        detail: automation.notes || "Sin notas"
      },
      {
        label: "Integracion",
        value: getIntegrationLabel(automation.integrationId),
        detail: getCampaignLabel(automation.campaignId)
      },
      {
        label: "Publicacion",
        value: getPublicationLabel(automation.publicationId),
        detail: getIntakeSourceLabel(automation.intakeSourceId)
      },
      {
        label: "Filtros",
        value: Array.isArray(automation.filterKeys) && automation.filterKeys.length
          ? automation.filterKeys.join(", ")
          : "Sin filtros"
      },
      {
        label: "Accion config",
        value: Array.isArray(automation.actionConfigKeys) && automation.actionConfigKeys.length
          ? automation.actionConfigKeys.join(", ")
          : "Sin configuracion"
      },
      {
        label: "Actividad",
        value: automation.lastMatchedAt
          ? `Ultimo match ${formatDateTimeShort(automation.lastMatchedAt)}`
          : "Sin coincidencias",
        detail: automation.lastRunSummary || "Todavia no se ha probado esta regla."
      },
      {
        label: "Corridas",
        value: String(Number(automation.runCount || 0)),
        detail: automation.lastTriggeredAt
          ? `Ultima ejecucion ${formatDateTimeShort(automation.lastTriggeredAt)}`
          : "Sin ejecuciones registradas"
      }
    ];

    if (preview) {
      diagnostics.push({
        label: "Preview",
        value: preview.ready ? "Lista para operar" : "Ajusta la regla antes de operarla",
        detail: `${Number(preview.matchedCount || 0)} coincidencia(s) reciente(s)`
      });
    }

    const recentMatches = Array.isArray(preview?.recentMatches) ? preview.recentMatches : [];

    automationPreviewList.innerHTML = [
      ...diagnostics.map(
        item => `
          <article class="territory-result-card">
            <strong>${escapeHtml(item.label || "Dato")}</strong>
            <span>${escapeHtml(item.value || "Pendiente")}</span>
            <p>${escapeHtml(item.detail || "Sin detalle")}</p>
          </article>
        `
      ),
      ...recentMatches.map(
        item => `
          <article class="territory-result-card">
            <strong>${escapeHtml(item.summary || item.eventTypeLabel || item.eventType || "Evento reciente")}</strong>
            <span>${escapeHtml(
              [
                item.statusLabel || "Sin estado",
                item.providerLabel || "Sistema",
                formatDateTimeShort(item.occurredAt)
              ]
                .filter(Boolean)
                .join(" · ")
            )}</span>
            <p>${escapeHtml(
              [item.entityType || "", item.entityId ? `ID ${item.entityId}` : "", item.lastError || ""]
                .filter(Boolean)
                .join(" · ") || "Evento reciente del modulo de marketing."
            )}</p>
          </article>
        `
      )
    ].join("");
  };

  const renderAutomations = () => {
    if (!state.automations.length) {
      renderEmptyState(automationList, "Todavia no hay automatizaciones preparadas en esta cuenta.");
      return;
    }

    automationList.innerHTML = state.automations
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.label || "Automatizacion")}</strong>
                <span>${escapeHtml(
                  [item.triggerEventTypeLabel || "Sin trigger", item.actionTypeLabel || "Sin accion", getCampaignLabel(item.campaignId)]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Integracion: <strong>${escapeHtml(getIntegrationLabel(item.integrationId))}</strong></span>
              <span>Publicacion: <strong>${escapeHtml(getPublicationLabel(item.publicationId))}</strong></span>
              <span>Fuente: <strong>${escapeHtml(getIntakeSourceLabel(item.intakeSourceId))}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Corridas: <strong>${Number(item.runCount || 0)}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(
                item.lastRunSummary ||
                  item.notes ||
                  "Automatizacion lista para reaccionar a eventos internos cuando conectemos la capa ejecutora."
              )}
            </p>

            <div class="dashboard-actions">
              <button
                type="button"
                class="nav-button"
                data-marketing-select-automation="${escapeHtml(item.id || "")}"
              >
                ${String(item.id || "") === String(state.selectedAutomationId || "") ? "Editando" : "Preparar"}
              </button>
            </div>
          </article>
        `
      )
      .join("");
  };

  const renderAutomationRuns = () => {
    const runs = Array.isArray(state.automationRuns) ? state.automationRuns : [];
    const queued = runs.filter(item => item.status === "queued" || item.status === "processing").length;
    const completed = runs.filter(item => item.status === "completed" || item.status === "ignored").length;
    const failed = runs.filter(item => item.status === "failed").length;

    setSummaryValue(summaryNodes.automationRunTotal, runs.length);
    setSummaryValue(summaryNodes.automationRunQueued, queued);
    setSummaryValue(summaryNodes.automationRunCompleted, completed);
    setSummaryValue(summaryNodes.automationRunFailed, failed);

    if (automationRunCopy) {
      automationRunCopy.textContent = runs.length
        ? [
            `${runs.length} corrida(s) recientes`,
            queued ? `${queued} en cola` : "",
            failed ? `${failed} fallida(s)` : "",
            completed ? `${completed} completada(s)` : ""
          ]
            .filter(Boolean)
            .join(" · ")
        : "Cuando una automatizacion se ejecute desde un evento interno, aqui vas a ver su corrida y su resultado.";
    }

    if (!runs.length) {
      renderEmptyState(automationRunList, "Todavia no hay corridas de automatizacion en esta cuenta.");
      return;
    }

    automationRunList.innerHTML = runs
      .map(
        item => `
          <article class="territory-result-card">
            <strong>${escapeHtml(item.summary || getAutomationLabel(item.automationId))}</strong>
            <span>${escapeHtml(
              [
                getAutomationLabel(item.automationId),
                item.statusLabel || "Estado",
                item.actionTypeLabel || "Accion",
                formatDateTimeShort(item.updatedAt || item.createdAt)
              ]
                .filter(Boolean)
                .join(" · ")
            )}</span>
            <p>${escapeHtml(
              [
                item.actionSummary || "",
                item.lastError || "",
                item.providerLabel || "",
                getMarketingActorLabel(item)
              ]
                .filter(Boolean)
                .join(" · ") || "Corrida interna del motor de automatizaciones."
            )}</p>
            <div class="dashboard-actions">
              ${
                item.status === "failed"
                  ? `
                    <button
                      type="button"
                      class="nav-button"
                      data-marketing-retry-automation-run="${escapeHtml(item.id || "")}"
                    >
                      Reintentar
                    </button>
                  `
                  : ""
              }
            </div>
          </article>
        `
      )
      .join("");
  };

  const renderIntakePrep = () => {
    const intakeSource = syncSelectedIntakeSource();
    const preview =
      state.intakePreview && String(state.intakePreview?.intakeSourceId || "") === String(intakeSource?.id || "")
        ? state.intakePreview
        : null;

    if (intakeSelect) {
      intakeSelect.value = state.selectedIntakeSourceId || "";
    }

    if (!intakeSource) {
      intakeConfigForm.reset();
      if (intakeEndpointPath) {
        intakeEndpointPath.value = "";
      }
      if (intakeSummaryCopy) {
        intakeSummaryCopy.textContent =
          "Selecciona una fuente para ver su endpoint, su ultimo estado y el resultado del mapeo.";
      }
      renderEmptyState(intakePreviewList, "El diagnostico del intake aparecera aqui.");
      if (intakeSaveButton) intakeSaveButton.disabled = true;
      if (intakePreviewButton) intakePreviewButton.disabled = true;
      return;
    }

    if (intakeSaveButton) intakeSaveButton.disabled = false;
    if (intakePreviewButton) intakePreviewButton.disabled = false;

    intakeConfigForm.elements.intakeSourceId.value = intakeSource.id || "";
    intakeConfigForm.elements.label.value = intakeSource.label || "";
    intakeConfigForm.elements.acceptedFields.value = stringifyListInput(intakeSource.acceptedFields || []);
    intakeConfigForm.elements.fieldMap.value = stringifyConfigInput(intakeSource.fieldMap || null);
    intakeConfigForm.elements.staticPayload.value = stringifyConfigInput(intakeSource.staticPayload || null);
    intakeConfigForm.elements.notes.value = intakeSource.notes || "";
    if (intakeIntegrationSelect) intakeIntegrationSelect.value = intakeSource.integrationId || "";
    if (intakeChannelSelect) intakeChannelSelect.value = intakeSource.channelId || "";
    if (intakeCampaignSelect) intakeCampaignSelect.value = intakeSource.campaignId || "";
    if (intakeStatusSelect) intakeStatusSelect.value = intakeSource.status || "draft";
    if (intakeCaptureSelect) intakeCaptureSelect.value = intakeSource.captureType || "lead";
    if (intakeTypeSelect) intakeTypeSelect.value = intakeSource.intakeType || "webhook";

    const endpointUrl = intakeSource.endpointPath
      ? new URL(intakeSource.endpointPath, window.location.origin).toString()
      : "";

    if (intakeEndpointPath) {
      intakeEndpointPath.value = endpointUrl || intakeSource.endpointPath || "";
    }

    if (intakeSummaryCopy) {
      intakeSummaryCopy.textContent = [
        intakeSource.label || "Fuente de captura",
        intakeSource.endpointPath || "Sin endpoint",
        intakeSource.lastCaptureAt
          ? `Ultima captura ${formatDateTimeShort(intakeSource.lastCaptureAt)}`
          : "Sin capturas todavia"
      ]
        .filter(Boolean)
        .join(" · ");
    }

    const diagnostics = [
      {
        label: "Estado",
        value: intakeSource.statusLabel || "Borrador"
      },
      {
        label: "Captura",
        value: intakeSource.captureTypeLabel || "Lead"
      },
      {
        label: "Tipo",
        value: intakeSource.intakeTypeLabel || "Webhook"
      },
      {
        label: "Integracion",
        value: getIntegrationLabel(intakeSource.integrationId)
      },
      {
        label: "Canal",
        value: getChannelLabel(intakeSource.channelId)
      },
      {
        label: "Campana",
        value: getCampaignLabel(intakeSource.campaignId)
      },
      {
        label: "Campos esperados",
        value: Array.isArray(intakeSource.acceptedFields) && intakeSource.acceptedFields.length
          ? intakeSource.acceptedFields.join(", ")
          : "Sin lista todavia"
      },
      {
        label: "Mapa activo",
        value: Array.isArray(intakeSource.fieldMapKeys) && intakeSource.fieldMapKeys.length
          ? intakeSource.fieldMapKeys.join(", ")
          : "Usa payload directo"
      },
      {
        label: "Ultimo estado",
        value: intakeSource.lastCaptureAt
          ? `${intakeSource.lastCaptureStatusLabel || "Procesado"} · ${intakeSource.lastCaptureSummary || "Sin resumen"}`
          : "Sin capturas publicas"
      }
    ];

    if (preview) {
      diagnostics.push({
        label: "Preview",
        value: preview.validation?.ready
          ? "Listo para guardar"
          : `${Number(preview.validation?.errors?.length || 0)} error(es)`
      });
      diagnostics.push({
        label: "Warnings",
        value: Array.isArray(preview.validation?.warnings) && preview.validation.warnings.length
          ? preview.validation.warnings.join(", ")
          : "Sin warnings"
      });
      diagnostics.push({
        label: "Campos mapeados",
        value: Array.isArray(preview.mappedFieldKeys) && preview.mappedFieldKeys.length
          ? preview.mappedFieldKeys.join(", ")
          : "Sin override de mapa"
      });
      diagnostics.push({
        label: "Payload preview",
        value: preview.payload && typeof preview.payload === "object"
          ? `${Object.keys(preview.payload).length} campo(s)`
          : "Sin payload"
      });
    }

    intakePreviewList.innerHTML = diagnostics
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Dato")}</strong>
            <span>${escapeHtml(item.value || "Pendiente")}</span>
          </div>
        `
      )
      .join("");
  };

  const renderIntakeSources = () => {
    if (!state.intakeSources.length) {
      renderEmptyState(intakeList, "Todavia no hay fuentes de captura preparadas en esta cuenta.");
      return;
    }

    intakeList.innerHTML = state.intakeSources
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.label || "Fuente de captura")}</strong>
                <span>${escapeHtml(
                  [item.captureTypeLabel || "Lead", item.intakeTypeLabel || "Webhook", getCampaignLabel(item.campaignId)]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Integracion: <strong>${escapeHtml(getIntegrationLabel(item.integrationId))}</strong></span>
              <span>Canal: <strong>${escapeHtml(getChannelLabel(item.channelId))}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Endpoint: <strong>${escapeHtml(item.endpointPath || "Pendiente")}</strong></span>
              <span>Ultimo estado: <strong>${escapeHtml(item.lastCaptureStatusLabel || "Sin captura")}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(
                item.lastCaptureSummary ||
                  item.notes ||
                  item.endpointPath ||
                  "Fuente lista para recibir payloads y guardar primero en el Coach."
              )}
            </p>

            <div class="dashboard-actions">
              <button
                type="button"
                class="nav-button"
                data-marketing-select-intake="${escapeHtml(item.id || "")}"
              >
                ${String(item.id || "") === String(state.selectedIntakeSourceId || "") ? "Editando" : "Preparar"}
              </button>
            </div>
          </article>
        `
      )
      .join("");
  };

  const syncMarketingSelects = () => {
    buildSelectOptions({
      target: templateSelect,
      items: state.catalog?.blueprints || [],
      placeholder: "Selecciona una plantilla",
      labelBuilder: item => `${item?.label || item?.productLabel || "Integracion"} · ${item?.providerLabel || ""}`.trim()
    });

    buildSelectOptions({
      target: channelIntegrationSelect,
      items: state.integrations,
      placeholder: "Sin integracion ligada",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildSelectOptions({
      target: campaignIntegrationSelect,
      items: state.integrations,
      placeholder: "Sin integracion ligada",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildSelectOptions({
      target: campaignChannelSelect,
      items: state.channels,
      placeholder: "Sin canal principal",
      labelBuilder: item => item?.label || item?.channelTypeLabel || "Canal"
    });

    buildSelectOptions({
      target: campaignOpsSelect,
      items: state.campaigns,
      placeholder: "Selecciona una campana",
      labelBuilder: item => item?.name || "Campana"
    });

    buildChoiceSelectOptions(campaignReviewSelect, state.catalog?.statuses?.review || [], "Revision");

    buildSelectOptions({
      target: reportingCampaignSelect,
      items: state.campaigns,
      placeholder: "Selecciona una campana",
      labelBuilder: item => item?.name || "Campana"
    });

    buildSelectOptions({
      target: creativeCampaignSelect,
      items: state.campaigns,
      placeholder: "Sin campana ligada",
      labelBuilder: item => item?.name || "Campana"
    });

    buildSelectOptions({
      target: publicationChannelSelect,
      items: state.channels,
      placeholder: "Sin canal ligado",
      labelBuilder: item => item?.label || item?.channelTypeLabel || "Canal"
    });

    buildSelectOptions({
      target: publicationCampaignSelect,
      items: state.campaigns,
      placeholder: "Sin campana ligada",
      labelBuilder: item => item?.name || "Campana"
    });

    buildSelectOptions({
      target: publicationCreativeSelect,
      items: state.creatives,
      placeholder: "Sin creativo ligado",
      labelBuilder: item => item?.name || "Creativo"
    });

    buildSelectOptions({
      target: publicationOpsSelect,
      items: state.publications,
      placeholder: "Selecciona una publicacion",
      labelBuilder: item => item?.label || "Publicacion"
    });

    buildChoiceSelectOptions(publicationReviewSelect, state.catalog?.statuses?.review || [], "Revision");

    buildSelectOptions({
      target: automationSelect,
      items: state.automations,
      placeholder: "Nueva automatizacion",
      labelBuilder: item => item?.label || "Automatizacion"
    });

    buildChoiceSelectOptions(automationStatusSelect, state.catalog?.statuses?.automation || [], "Estado");
    buildChoiceSelectOptions(automationTriggerSelect, state.catalog?.automationTriggers || [], "Disparador");
    buildChoiceSelectOptions(automationActionSelect, state.catalog?.automationActions || [], "Accion");

    buildSelectOptions({
      target: automationIntegrationSelect,
      items: state.integrations,
      placeholder: "Cualquier integracion",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildSelectOptions({
      target: automationCampaignSelect,
      items: state.campaigns,
      placeholder: "Cualquier campana",
      labelBuilder: item => item?.name || "Campana"
    });

    buildSelectOptions({
      target: automationPublicationSelect,
      items: state.publications,
      placeholder: "Cualquier publicacion",
      labelBuilder: item => item?.label || "Publicacion"
    });

    buildSelectOptions({
      target: automationIntakeSelect,
      items: state.intakeSources,
      placeholder: "Cualquier fuente",
      labelBuilder: item => item?.label || "Fuente de captura"
    });

    buildSelectOptions({
      target: intakeCreateIntegrationSelect,
      items: state.integrations,
      placeholder: "Sin integracion ligada",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildSelectOptions({
      target: intakeCreateChannelSelect,
      items: state.channels,
      placeholder: "Sin canal ligado",
      labelBuilder: item => item?.label || item?.channelTypeLabel || "Canal"
    });

    buildSelectOptions({
      target: intakeCreateCampaignSelect,
      items: state.campaigns,
      placeholder: "Sin campana ligada",
      labelBuilder: item => item?.name || "Campana"
    });

    buildChoiceSelectOptions(intakeCreateCaptureSelect, state.catalog?.captureTypes || [], "Tipo de captura");
    buildChoiceSelectOptions(intakeCreateTypeSelect, state.catalog?.intakeTypes || [], "Tipo de intake");
    buildChoiceSelectOptions(intakeCreateStatusSelect, state.catalog?.statuses?.intakeSources || [], "Estado");

    buildSelectOptions({
      target: intakeSelect,
      items: state.intakeSources,
      placeholder: "Selecciona una fuente",
      labelBuilder: item => item?.label || "Fuente de captura"
    });

    buildSelectOptions({
      target: intakeIntegrationSelect,
      items: state.integrations,
      placeholder: "Sin integracion ligada",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildSelectOptions({
      target: intakeChannelSelect,
      items: state.channels,
      placeholder: "Sin canal ligado",
      labelBuilder: item => item?.label || item?.channelTypeLabel || "Canal"
    });

    buildSelectOptions({
      target: intakeCampaignSelect,
      items: state.campaigns,
      placeholder: "Sin campana ligada",
      labelBuilder: item => item?.name || "Campana"
    });

    buildChoiceSelectOptions(intakeStatusSelect, state.catalog?.statuses?.intakeSources || [], "Estado");
    buildChoiceSelectOptions(intakeCaptureSelect, state.catalog?.captureTypes || [], "Tipo de captura");
    buildChoiceSelectOptions(intakeTypeSelect, state.catalog?.intakeTypes || [], "Tipo de intake");

    buildSelectOptions({
      target: connectorSelect,
      items: state.integrations,
      placeholder: "Selecciona una integracion preparada",
      labelBuilder: item => item?.label || item?.productLabel || "Integracion"
    });

    buildChoiceSelectOptions(connectorStatusSelect, state.catalog?.statuses?.integrations || [], "Estado");
    buildChoiceSelectOptions(connectorConnectionSelect, state.catalog?.statuses?.connection || [], "Conexion");
    buildChoiceSelectOptions(connectorAuthSelect, state.catalog?.authModes || [], "Auth");
    buildChoiceSelectOptions(connectorAccountTypeSelect, state.catalog?.accountTypes || [], "Tipo de cuenta");
    buildChoiceSelectOptions(healthStatusSelect, state.catalog?.statuses?.health || [], "Resultado del check");
    buildChoiceSelectOptions(healthConnectionSelect, state.catalog?.statuses?.connection || [], "Conexion despues del check");
    buildChoiceSelectOptions(tokenStatusSelect, state.catalog?.statuses?.token || [], "Estado del token");

    if (intakeSelect) {
      intakeSelect.value = state.selectedIntakeSourceId || "";
    }

    if (campaignOpsSelect) {
      campaignOpsSelect.value = state.selectedCampaignId || "";
    }

    if (reportingCampaignSelect) {
      reportingCampaignSelect.value = state.selectedCampaignId || "";
    }

    if (automationSelect) {
      automationSelect.value = state.selectedAutomationId || "";
    }
  };

  const renderConnectorPrep = () => {
    const integration = syncSelectedIntegration();

    if (connectorSelect) {
      connectorSelect.value = state.selectedIntegrationId || "";
    }

    if (!integration) {
      connectorForm.reset();
      healthForm.reset();
      authForm.reset();
      setSummaryValue(summaryNodes.connectorScopeTotal, 0);
      setSummaryValue(summaryNodes.connectorScopeGranted, 0);
      setSummaryValue(summaryNodes.connectorScopeMissing, 0);
      setSummaryValue(summaryNodes.connectorConfigTotal, 0);
      if (connectorSummaryCopy) {
        connectorSummaryCopy.textContent =
          "Selecciona una integracion para revisar su salud, permisos y placeholders.";
      }
      renderEmptyState(connectorChipList, "El resumen de la integracion aparecera aqui.");
      if (connectorSaveButton) {
        connectorSaveButton.disabled = true;
      }
      if (healthSaveButton) {
        healthSaveButton.disabled = true;
      }
      if (authPrepareButton) authPrepareButton.disabled = true;
      if (tokenSaveButton) tokenSaveButton.disabled = true;
      if (syncQueueButton) syncQueueButton.disabled = true;
      if (authSessionStatusNode) authSessionStatusNode.textContent = "Sin preparar";
      if (tokenStatusNode) tokenStatusNode.textContent = "Faltante";
      if (syncStatusNode) syncStatusNode.textContent = "Idle";
      if (syncJobNode) syncJobNode.textContent = "Sin job";
      if (authSummaryCopy) {
        authSummaryCopy.textContent =
          "Aqui preparas la sesion OAuth, registras el estado del token y encolas el sync interno base.";
      }
      return;
    }

    if (connectorSaveButton) {
      connectorSaveButton.disabled = false;
    }

    if (healthSaveButton) {
      healthSaveButton.disabled = false;
    }
    if (authPrepareButton) authPrepareButton.disabled = false;
    if (tokenSaveButton) tokenSaveButton.disabled = false;
    if (syncQueueButton) syncQueueButton.disabled = false;

    connectorForm.elements.integrationId.value = integration.id || "";
    connectorForm.elements.label.value = integration.label || "";
    connectorForm.elements.accountLabel.value = integration.accountLabel || "";
    connectorForm.elements.externalBusinessId.value = integration.externalBusinessId || "";
    connectorForm.elements.externalAccountId.value = integration.externalAccountId || "";
    connectorForm.elements.externalAccountName.value = integration.externalAccountName || "";
    connectorForm.elements.expectedScopes.value = stringifyListInput(integration.expectedScopes || []);
    connectorForm.elements.grantedScopes.value = stringifyListInput(integration.grantedScopes || []);
    connectorForm.elements.capabilities.value = stringifyListInput(integration.capabilities || []);
    connectorForm.elements.configText.value = stringifyConfigInput(integration.config || null);
    connectorForm.elements.notes.value = integration.notes || "";
    if (connectorStatusSelect) {
      connectorStatusSelect.value = integration.status || "";
    }
    if (connectorConnectionSelect) {
      connectorConnectionSelect.value = integration.connectionStatus || "";
    }
    if (connectorAuthSelect) {
      connectorAuthSelect.value = integration.authMode || "";
    }
    if (connectorAccountTypeSelect) {
      connectorAccountTypeSelect.value = integration.accountType || "";
    }

    if (healthStatusSelect) {
      healthStatusSelect.value = integration.lastHealthStatus || "pending";
    }
    if (healthConnectionSelect) {
      healthConnectionSelect.value = integration.connectionStatus || "not_connected";
    }
    healthForm.elements.missingScopes.value = stringifyListInput(integration.missingScopes || []);
    healthForm.elements.summary.value = "";
    if (tokenStatusSelect) {
      tokenStatusSelect.value = integration.tokenStatus || "missing";
    }
    if (tokenExpiryInput) {
      tokenExpiryInput.value = formatDateTimeLocalValue(integration.accessTokenExpiresAt || "");
    }
    if (tokenRefreshCheckbox) {
      tokenRefreshCheckbox.checked = integration.refreshTokenAvailable === true;
    }
    if (syncFullCheckbox) {
      syncFullCheckbox.checked = false;
    }
    authForm.elements.summary.value = "";

    setSummaryValue(summaryNodes.connectorScopeTotal, integration.expectedScopeTotal || 0);
    setSummaryValue(summaryNodes.connectorScopeGranted, integration.grantedScopeTotal || 0);
    setSummaryValue(summaryNodes.connectorScopeMissing, integration.missingScopeTotal || 0);
    setSummaryValue(summaryNodes.connectorConfigTotal, Array.isArray(integration.configKeys) ? integration.configKeys.length : 0);

    if (connectorSummaryCopy) {
      connectorSummaryCopy.textContent = [
        integration.productLabel || "Integracion",
        integration.providerLabel || "Proveedor",
        integration.accountLabel || integration.externalAccountName || "Sin cuenta externa ligada",
        integration.lastHealthCheckAt
          ? `Ultimo check ${formatDateTimeShort(integration.lastHealthCheckAt)}`
          : "Sin health check todavia"
      ]
        .filter(Boolean)
        .join(" · ");
    }

    connectorChipList.innerHTML = [
      {
        label: "Cobertura de scopes",
        value: `${Number(integration.scopeCoveragePercent || 0)}% lista`
      },
      {
        label: "Conexion",
        value: integration.connectionStatusLabel || "Sin conectar"
      },
      {
        label: "Salud",
        value: integration.lastHealthStatusLabel || "Pendiente"
      },
      {
        label: "Cuenta preparada",
        value: integration.externalAccountName || integration.externalAccountId || integration.accountLabel || "Pendiente"
      },
      {
        label: "Scopes faltantes",
        value: Array.isArray(integration.missingScopes) && integration.missingScopes.length
          ? integration.missingScopes.join(", ")
          : "Ninguno detectado"
      },
      {
        label: "Claves tecnicas",
        value: Array.isArray(integration.configKeys) && integration.configKeys.length
          ? integration.configKeys.join(", ")
          : "Sin placeholders"
      }
    ]
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Dato")}</strong>
            <span>${escapeHtml(item.value || "Pendiente")}</span>
          </div>
        `
      )
      .join("");

    if (authSessionStatusNode) {
      authSessionStatusNode.textContent = integration.authSessionStatusLabel || "Sin preparar";
    }
    if (tokenStatusNode) {
      tokenStatusNode.textContent = integration.tokenStatusLabel || "Faltante";
    }
    if (syncStatusNode) {
      syncStatusNode.textContent = integration.syncStatusLabel || "Idle";
    }
    if (syncJobNode) {
      syncJobNode.textContent = integration.lastSyncJobId || "Sin job";
    }
    if (authSummaryCopy) {
      authSummaryCopy.textContent = [
        integration.authStartPath ? `Inicio ${integration.authStartPath}` : "Sin sesion auth preparada",
        integration.authCallbackPath ? `Callback ${integration.authCallbackPath}` : "",
        integration.accessTokenExpiresAt
          ? `Token ${formatDateTimeShort(integration.accessTokenExpiresAt)}`
          : "Token aun no registrado",
        integration.lastSyncSummary || ""
      ]
        .filter(Boolean)
        .join(" · ");
    }
  };

  const renderIntegrations = () => {
    if (!state.integrations.length) {
      renderEmptyState(integrationList, "Todavia no hay integraciones preparadas en esta cuenta.");
      return;
    }

    integrationList.innerHTML = state.integrations
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.label || item.productLabel || "Integracion")}</strong>
                <span>${escapeHtml(`${item.productLabel || "Producto"} · ${item.providerLabel || "Proveedor"}`)}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(
                resolveCoachMarketingBadgeState(item.connectionStatus || item.status)
              )}">
                ${escapeHtml(item.connectionStatusLabel || item.statusLabel || "Sin estado")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Estado: <strong>${escapeHtml(item.statusLabel || "Borrador")}</strong></span>
              <span>Auth: <strong>${escapeHtml(item.authModeLabel || "Manual")}</strong></span>
              <span>Sesion: <strong>${escapeHtml(item.authSessionStatusLabel || "Sin preparar")}</strong></span>
              <span>Token: <strong>${escapeHtml(item.tokenStatusLabel || "Faltante")}</strong></span>
              <span>Sync: <strong>${escapeHtml(item.syncStatusLabel || "Idle")}</strong></span>
              <span>Cuenta: <strong>${escapeHtml(item.accountTypeLabel || "Custom")}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Capacidades: <strong>${Number(item.capabilities?.length || 0)}</strong></span>
              <span>Scopes: <strong>${escapeHtml(
                `${Number(item.grantedScopeTotal || 0)}/${Number(item.expectedScopeTotal || 0)}`
              )}</strong></span>
              <span>Health: <strong>${escapeHtml(item.lastHealthStatusLabel || "Pendiente")}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(
                item.accountLabel ||
                  item.externalAccountName ||
                  item.description ||
                  item.notes ||
                  "Integracion lista para recibir cuentas, permisos y futuros sync jobs."
              )}
            </p>

            <div class="dashboard-actions">
              <button
                type="button"
                class="nav-button"
                data-marketing-select-integration="${escapeHtml(item.id || "")}"
              >
                ${String(item.id || "") === String(state.selectedIntegrationId || "") ? "Editando" : "Preparar"}
              </button>
            </div>
          </article>
        `
      )
      .join("");
  };

  const renderChannels = () => {
    if (!state.channels.length) {
      renderEmptyState(channelList, "Todavia no hay canales creados en esta cuenta.");
      return;
    }

    channelList.innerHTML = state.channels
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.label || item.channelTypeLabel || "Canal")}</strong>
                <span>${escapeHtml(
                  [item.channelTypeLabel || "Canal", item.handle || item.externalChannelName || ""].filter(Boolean).join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Integracion: <strong>${escapeHtml(getIntegrationLabel(item.integrationId))}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Publicar: <strong>${item.defaultForPublishing ? "Si" : "No"}</strong></span>
              <span>Captura: <strong>${item.defaultForLeadCapture ? "Si" : "No"}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(item.landingPageUrl || item.notes || "Canal listo para usarse como origen de publicacion o captura.")}
            </p>
          </article>
        `
      )
      .join("");
  };

  const renderCampaigns = () => {
    if (!state.campaigns.length) {
      renderEmptyState(campaignList, "Todavia no hay campanas preparadas en esta cuenta.");
      return;
    }

    campaignList.innerHTML = state.campaigns
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.name || "Campana")}</strong>
                <span>${escapeHtml(
                  [item.objectiveLabel || "Objetivo", item.campaignTypeLabel || "Tipo"].filter(Boolean).join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Integracion: <strong>${escapeHtml(getIntegrationLabel(item.integrationId))}</strong></span>
              <span>Canal: <strong>${escapeHtml(getChannelLabel(item.primaryChannelId))}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Budget: <strong>${escapeHtml(formatMoney(item.budgetAmount || 0))}</strong></span>
              <span>Revision: <strong>${escapeHtml(item.reviewStatusLabel || "Borrador")}</strong></span>
              <span>Checklist: <strong>${escapeHtml(`${Number(item.lastWorkflowScore || 0)}%`)}</strong></span>
              <span>Estructura: <strong>${escapeHtml(
                `${Number(item.adGroupCount || 0)} grupo(s) · ${Number(item.adVariantCount || 0)} variante(s)`
              )}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(
                item.launchNotes ||
                  item.primaryGoal ||
                  item.audienceSummary ||
                  item.landingPageUrl ||
                  item.notes ||
                  "Campana lista para recibir audiencias, presupuesto y configuracion por plataforma."
              )}
            </p>

            <div class="dashboard-actions">
              <button
                type="button"
                class="nav-button"
                data-marketing-select-campaign="${escapeHtml(item.id || "")}"
              >
                ${String(item.id || "") === String(state.selectedCampaignId || "") ? "Operando" : "Operar"}
              </button>
            </div>
          </article>
        `
      )
      .join("");
  };

  const renderCampaignWorkflow = () => {
    const campaign = syncSelectedCampaign();
    const workflow =
      state.campaignWorkflow && String(state.campaignWorkflow.campaignId || "") === String(campaign?.id || "")
        ? state.campaignWorkflow
        : null;

    if (campaignOpsSelect) {
      campaignOpsSelect.value = state.selectedCampaignId || "";
    }

    if (!campaign) {
      campaignOpsForm.reset();
      setSummaryValue(summaryNodes.campaignScore, "0%");
      setSummaryValue(summaryNodes.campaignOk, 0);
      setSummaryValue(summaryNodes.campaignAttention, 0);
      setSummaryValue(summaryNodes.campaignErrors, 0);
      if (campaignWorkflowCopy) {
        campaignWorkflowCopy.textContent =
          "Selecciona una campana para revisar si ya esta lista para cola, live o pausa controlada.";
      }
      renderEmptyState(campaignCheckList, "El checklist de campana aparecera aqui.");
      renderEmptyState(campaignPreviewList, "La vista previa de estructura aparecera aqui.");
      if (campaignOpsSaveButton) campaignOpsSaveButton.disabled = true;
      if (campaignValidateButton) campaignValidateButton.disabled = true;
      if (campaignQueueButton) campaignQueueButton.disabled = true;
      if (campaignLiveButton) campaignLiveButton.disabled = true;
      if (campaignPauseButton) campaignPauseButton.disabled = true;
      return;
    }

    if (campaignOpsSaveButton) campaignOpsSaveButton.disabled = false;
    if (campaignValidateButton) campaignValidateButton.disabled = false;

    campaignOpsForm.elements.campaignId.value = campaign.id || "";
    if (campaignReviewSelect) {
      campaignReviewSelect.value = campaign.reviewStatus || "draft";
    }
    campaignOpsForm.elements.budgetType.value = campaign.budgetType || "daily";
    campaignOpsForm.elements.budgetAmount.value = campaign.budgetAmount || "";
    campaignOpsForm.elements.startAt.value = formatDateTimeLocalValue(campaign.startAt || "");
    campaignOpsForm.elements.endAt.value = formatDateTimeLocalValue(campaign.endAt || "");
    campaignOpsForm.elements.landingPageUrl.value = campaign.landingPageUrl || "";
    campaignOpsForm.elements.primaryGoal.value = campaign.primaryGoal || "";
    campaignOpsForm.elements.callToAction.value = campaign.callToAction || "";
    campaignOpsForm.elements.adGroupCount.value = campaign.adGroupCount || "";
    campaignOpsForm.elements.adVariantCount.value = campaign.adVariantCount || "";
    campaignOpsForm.elements.audienceSummary.value = campaign.audienceSummary || "";
    campaignOpsForm.elements.geoSummary.value = campaign.geoSummary || "";
    campaignOpsForm.elements.languageSummary.value = campaign.languageSummary || "";
    campaignOpsForm.elements.placementSummary.value = campaign.placementSummary || "";
    campaignOpsForm.elements.trackingTemplate.value = stringifyConfigInput(campaign.trackingTemplate || null);
    campaignOpsForm.elements.launchNotes.value = campaign.launchNotes || "";
    campaignOpsForm.elements.externalCampaignId.value = campaign.externalCampaignId || "";
    campaignOpsForm.elements.summary.value = "";

    if (!workflow) {
      setSummaryValue(summaryNodes.campaignScore, `${Number(campaign.lastWorkflowScore || 0)}%`);
      setSummaryValue(summaryNodes.campaignOk, 0);
      setSummaryValue(summaryNodes.campaignAttention, 0);
      setSummaryValue(summaryNodes.campaignErrors, 0);
      if (campaignWorkflowCopy) {
        campaignWorkflowCopy.textContent =
          "Valida esta campana para revisar bloqueos, readiness y que ya esta listo para operar despues.";
      }
      renderEmptyState(campaignCheckList, "Todavia no cargamos el checklist de esta campana.");
      renderEmptyState(campaignPreviewList, "La vista previa de estructura aparecera aqui.");
      if (campaignQueueButton) campaignQueueButton.disabled = false;
      if (campaignLiveButton) campaignLiveButton.disabled = false;
      if (campaignPauseButton) campaignPauseButton.disabled = false;
      return;
    }

    setSummaryValue(summaryNodes.campaignScore, `${Number(workflow.readinessScore || 0)}%`);
    setSummaryValue(summaryNodes.campaignOk, workflow.okCount || 0);
    setSummaryValue(summaryNodes.campaignAttention, workflow.attentionCount || 0);
    setSummaryValue(summaryNodes.campaignErrors, workflow.errorCount || 0);

    if (campaignWorkflowCopy) {
      campaignWorkflowCopy.textContent =
        workflow.summary || "La campana ya tiene workflow cargado dentro del modulo operativo.";
    }

    campaignCheckList.innerHTML = Array.isArray(workflow.checks) && workflow.checks.length
      ? workflow.checks
          .map(
            item => `
              <article class="territory-result-card">
                <strong>${escapeHtml(item.label || "Check")}</strong>
                <span>${escapeHtml(
                  [
                    item.state === "ok" ? "Ok" : item.state === "attention" ? "Atencion" : "Bloqueo",
                    campaign.statusLabel || "Borrador"
                  ]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
                <p>${escapeHtml(item.message || "Sin detalle")}</p>
              </article>
            `
          )
          .join("")
      : `<div class="team-seat-empty">No hay checks disponibles para esta campana.</div>`;

    campaignPreviewList.innerHTML = [
      {
        label: "Integracion",
        value: workflow.preview?.integrationLabel || "Sin integracion"
      },
      {
        label: "Canal",
        value: workflow.preview?.channelLabel || "Sin canal"
      },
      {
        label: "Objetivo",
        value: workflow.preview?.objectiveLabel || "Sin objetivo"
      },
      {
        label: "Budget",
        value: workflow.preview?.budgetLabel || "Sin presupuesto"
      },
      {
        label: "Landing",
        value: workflow.preview?.landingPageUrl || "Sin landing"
      },
      {
        label: "CTA",
        value: workflow.preview?.callToAction || workflow.preview?.primaryGoal || "Sin CTA"
      },
      {
        label: "Estructura",
        value: `${Number(workflow.support?.adGroupCount || 0)} grupo(s) · ${Number(workflow.support?.adVariantCount || 0)} variante(s)`
      },
      {
        label: "Creativos",
        value: `${Number(workflow.support?.creativesReady || 0)}/${Number(workflow.support?.creativesTotal || 0)}`
      },
      {
        label: "Publicaciones",
        value: `${Number(workflow.support?.publicationsReady || 0)}/${Number(workflow.support?.publicationsTotal || 0)}`
      },
      {
        label: "Tracking",
        value: Array.isArray(workflow.preview?.trackingKeys) && workflow.preview.trackingKeys.length
          ? workflow.preview.trackingKeys.join(", ")
          : "Sin tracking"
      }
    ]
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Dato")}</strong>
            <span>${escapeHtml(item.value || "Pendiente")}</span>
          </div>
        `
      )
      .join("");

    if (campaignQueueButton) {
      campaignQueueButton.disabled = workflow.errorCount > 0 || campaign.status === "active";
    }

    if (campaignLiveButton) {
      campaignLiveButton.disabled = !workflow.readyForLaunch;
    }

    if (campaignPauseButton) {
      campaignPauseButton.disabled = !workflow.canPause || campaign.status === "paused";
    }
  };

  const loadCampaignWorkflow = async (preferredId = "", { silent = false } = {}) => {
    const campaign = syncSelectedCampaign(preferredId);

    if (!campaign?.id) {
      state.campaignWorkflow = null;
      renderCampaignWorkflow();
      return null;
    }

    try {
      const data = await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}/workflow`);
      state.selectedCampaignId = data?.campaign?.id || campaign.id;
      state.campaignWorkflow = data?.workflow || null;
      renderCampaignWorkflow();
      return data;
    } catch (error) {
      state.campaignWorkflow = null;
      renderCampaignWorkflow();
      if (!silent) {
        setMessage(campaignOpsFeedback, error.message || "No pude cargar el workflow de la campana.", "error");
      }
      throw error;
    }
  };

  const renderReportingPanel = () => {
    const campaign = syncSelectedCampaign();
    const reporting = getOverviewSnapshot().reporting;
    const selectedReport =
      reporting.topCampaigns.find(item => String(item?.id || "") === String(campaign?.id || "")) ||
      reporting.recentCampaigns.find(item => String(item?.id || "") === String(campaign?.id || "")) ||
      null;

    if (reportingCampaignSelect) {
      reportingCampaignSelect.value = state.selectedCampaignId || "";
    }

    if (!campaign) {
      reportingForm.reset();
      if (reportingCopy) {
        reportingCopy.textContent =
          "Selecciona una campana para revisar sus resultados, capturas y retorno reportado.";
      }
      renderEmptyState(reportingPreviewList, "El resumen de resultados aparecera aqui.");
      renderEmptyState(reportingTopList, "Las campanas con resultados apareceran aqui.");
      if (reportingSaveButton) reportingSaveButton.disabled = true;
      return;
    }

    if (reportingSaveButton) reportingSaveButton.disabled = false;

    reportingForm.elements.campaignId.value = campaign.id || "";
    reportingForm.elements.reportedImpressions.value = campaign.reportedImpressions || "";
    reportingForm.elements.reportedClicks.value = campaign.reportedClicks || "";
    reportingForm.elements.reportedSpendAmount.value = campaign.reportedSpendAmount || "";
    reportingForm.elements.reportedConversionCount.value = campaign.reportedConversionCount || "";
    reportingForm.elements.reportedQualifiedLeadCount.value = campaign.reportedQualifiedLeadCount || "";
    reportingForm.elements.reportedAppointmentCount.value = campaign.reportedAppointmentCount || "";
    reportingForm.elements.reportedWonSalesCount.value = campaign.reportedWonSalesCount || "";
    reportingForm.elements.reportedRevenueAmount.value = campaign.reportedRevenueAmount || "";
    reportingForm.elements.reportingNotes.value = campaign.reportingNotes || "";

    if (reportingCopy) {
      reportingCopy.textContent = selectedReport
        ? [
            selectedReport.name || "Campana",
            `${selectedReport.capturedLeads || 0} lead(s)`,
            `${selectedReport.effectiveWonSales || 0} venta(s)`,
            selectedReport.resultsUpdatedAt
              ? `Actualizada ${formatDateTimeShort(selectedReport.resultsUpdatedAt)}`
              : "Sin reporte todavia"
          ]
            .filter(Boolean)
            .join(" · ")
        : "Selecciona una campana para revisar sus resultados, capturas y retorno reportado.";
    }

    const previewItems = selectedReport
      ? [
          {
            label: "Spend",
            value: formatMoney(selectedReport.reportedSpendAmount || 0)
          },
          {
            label: "Impresiones",
            value: String(Number(selectedReport.reportedImpressions || 0))
          },
          {
            label: "Clicks",
            value: String(Number(selectedReport.reportedClicks || 0))
          },
          {
            label: "CTR",
            value: `${Number(selectedReport.reportedCtrPercent || 0).toFixed(2)}%`
          },
          {
            label: "Leads capturados",
            value: String(Number(selectedReport.capturedLeads || 0))
          },
          {
            label: "Reclutamiento",
            value: String(Number(selectedReport.capturedRecruitment || 0))
          },
          {
            label: "CPL",
            value: formatMoney(selectedReport.costPerLead || 0)
          },
          {
            label: "ROAS",
            value: `${Number(selectedReport.returnOnAdSpend || 0).toFixed(2)}x`
          },
          {
            label: "Ventas efectivas",
            value: String(Number(selectedReport.effectiveWonSales || 0))
          },
          {
            label: "Revenue",
            value: formatMoney(selectedReport.effectiveRevenueAmount || 0)
          }
        ]
      : [];

    reportingPreviewList.innerHTML = previewItems.length
      ? previewItems
          .map(
            item => `
              <div class="territory-inline-chip">
                <strong>${escapeHtml(item.label || "Dato")}</strong>
                <span>${escapeHtml(item.value || "Pendiente")}</span>
              </div>
            `
          )
          .join("")
      : `<div class="team-seat-empty">El resumen de resultados aparecera aqui.</div>`;

    const listItems = Array.isArray(reporting.topCampaigns) ? reporting.topCampaigns : [];
    reportingTopList.innerHTML = listItems.length
      ? listItems
          .map(
            item => `
              <article class="territory-result-card">
                <strong>${escapeHtml(item.name || "Campana")}</strong>
                <span>${escapeHtml(
                  [
                    item.statusLabel || "Estado",
                    `${Number(item.capturedLeads || 0)} lead(s)`,
                    `${Number(item.effectiveWonSales || 0)} venta(s)`
                  ]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
                <p>${escapeHtml(
                  [
                    `Spend ${formatMoney(item.reportedSpendAmount || 0)}`,
                    `Revenue ${formatMoney(item.effectiveRevenueAmount || 0)}`,
                    `ROAS ${Number(item.returnOnAdSpend || 0).toFixed(2)}x`
                  ].join(" · ")
                )}</p>
              </article>
            `
          )
          .join("")
      : `<div class="team-seat-empty">Las campanas con resultados apareceran aqui.</div>`;
  };

  const renderCreatives = () => {
    if (!state.creatives.length) {
      renderEmptyState(creativeList, "Todavia no hay creativos preparados en esta cuenta.");
      return;
    }

    creativeList.innerHTML = state.creatives
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.name || "Creativo")}</strong>
                <span>${escapeHtml(
                  [item.creativeTypeLabel || "Tipo", getCampaignLabel(item.campaignId)].filter(Boolean).join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Headline: <strong>${escapeHtml(item.headline || "Sin headline")}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Media slots: <strong>${Number(item.mediaSlots?.length || 0)}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(item.primaryText || item.description || item.destinationUrl || "Creativo listo para versionarse y aprobarse.")}
            </p>
          </article>
        `
      )
      .join("");
  };

  const renderPublications = () => {
    if (!state.publications.length) {
      renderEmptyState(publicationList, "Todavia no hay publicaciones preparadas en esta cuenta.");
      return;
    }

    publicationList.innerHTML = state.publications
      .map(
        item => `
          <article class="team-seat-card">
            <div class="team-seat-head">
              <div>
                <strong>${escapeHtml(item.label || "Publicacion")}</strong>
                <span>${escapeHtml(
                  [item.modeLabel || "Modo", getChannelLabel(item.channelId), getCampaignLabel(item.campaignId)]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
              </div>
              <span class="team-seat-status" data-state="${escapeHtml(resolveCoachMarketingBadgeState(item.status))}">
                ${escapeHtml(item.statusLabel || "Borrador")}
              </span>
            </div>

            <div class="team-seat-metrics">
              <span>Creativo: <strong>${escapeHtml(getCreativeLabel(item.creativeId))}</strong></span>
              <span>Responsable: <strong>${escapeHtml(getMarketingActorLabel(item))}</strong></span>
              <span>Revision: <strong>${escapeHtml(item.reviewStatusLabel || "Borrador")}</strong></span>
              <span>Programada: <strong>${escapeHtml(formatDateTimeShort(item.scheduledAt))}</strong></span>
            </div>

            <p class="mini-note team-seat-note">
              ${escapeHtml(item.caption || item.destinationUrl || item.notes || "Publicacion lista para entrar a cola o calendarizarse.")}
            </p>

            <div class="dashboard-actions">
              <button
                type="button"
                class="nav-button"
                data-marketing-select-publication="${escapeHtml(item.id || "")}"
              >
                ${String(item.id || "") === String(state.selectedPublicationId || "") ? "Operando" : "Operar"}
              </button>
            </div>
          </article>
        `
      )
      .join("");
  };

  const renderPublicationWorkflow = () => {
    const publication = syncSelectedPublication();
    const workflow =
      state.publicationWorkflow && String(state.publicationWorkflow.publicationId || "") === String(publication?.id || "")
        ? state.publicationWorkflow
        : null;

    if (publicationOpsSelect) {
      publicationOpsSelect.value = state.selectedPublicationId || "";
    }

    if (!publication) {
      publicationOpsForm.reset();
      setSummaryValue(summaryNodes.publicationScore, "0%");
      setSummaryValue(summaryNodes.publicationOk, 0);
      setSummaryValue(summaryNodes.publicationAttention, 0);
      setSummaryValue(summaryNodes.publicationErrors, 0);
      if (publicationWorkflowCopy) {
        publicationWorkflowCopy.textContent =
          "Selecciona una publicacion para revisar si ya esta lista para programarse o publicarse.";
      }
      renderEmptyState(publicationCheckList, "El checklist de publicacion aparecera aqui.");
      renderEmptyState(publicationPreviewList, "La vista previa del canal y la pieza aparecera aqui.");
      if (publicationValidateButton) publicationValidateButton.disabled = true;
      if (publicationQueueButton) publicationQueueButton.disabled = true;
      if (publicationPublishButton) publicationPublishButton.disabled = true;
      return;
    }

    if (publicationValidateButton) publicationValidateButton.disabled = false;
    if (publicationPublishButton) publicationPublishButton.disabled = false;

    publicationOpsForm.elements.publicationId.value = publication.id || "";
    if (publicationReviewSelect) {
      publicationReviewSelect.value = publication.reviewStatus || "draft";
    }
    publicationOpsForm.elements.scheduledAt.value = formatDateTimeLocalValue(publication.scheduledAt || "");
    publicationOpsForm.elements.externalPostUrl.value = publication.externalPostUrl || "";
    publicationOpsForm.elements.externalPublicationId.value = publication.externalPublicationId || "";
    publicationOpsForm.elements.summary.value = "";

    if (!workflow) {
      setSummaryValue(summaryNodes.publicationScore, "0%");
      setSummaryValue(summaryNodes.publicationOk, 0);
      setSummaryValue(summaryNodes.publicationAttention, 0);
      setSummaryValue(summaryNodes.publicationErrors, 0);
      if (publicationWorkflowCopy) {
        publicationWorkflowCopy.textContent =
          "Valida esta publicacion para ver bloqueos, readiness y sugerencias del flujo organico.";
      }
      renderEmptyState(publicationCheckList, "Todavia no cargamos el checklist de esta pieza.");
      renderEmptyState(publicationPreviewList, "La vista previa del canal y la pieza aparecera aqui.");
      if (publicationQueueButton) {
        publicationQueueButton.disabled = false;
      }
      return;
    }

    setSummaryValue(summaryNodes.publicationScore, `${Number(workflow.readinessScore || 0)}%`);
    setSummaryValue(summaryNodes.publicationOk, workflow.okCount || 0);
    setSummaryValue(summaryNodes.publicationAttention, workflow.attentionCount || 0);
    setSummaryValue(summaryNodes.publicationErrors, workflow.errorCount || 0);

    if (publicationWorkflowCopy) {
      publicationWorkflowCopy.textContent =
        workflow.summary ||
        "La publicacion ya tiene workflow cargado dentro del modulo organico.";
    }

    publicationCheckList.innerHTML = Array.isArray(workflow.checks) && workflow.checks.length
      ? workflow.checks
          .map(
            item => `
              <article class="territory-result-card">
                <strong>${escapeHtml(item.label || "Check")}</strong>
                <span>${escapeHtml(
                  [
                    item.state === "ok" ? "Ok" : item.state === "attention" ? "Atencion" : "Bloqueo",
                    publication.statusLabel || "Borrador"
                  ]
                    .filter(Boolean)
                    .join(" · ")
                )}</span>
                <p>${escapeHtml(item.message || "Sin detalle")}</p>
              </article>
            `
          )
          .join("")
      : `<div class="team-seat-empty">No hay checks disponibles para esta publicacion.</div>`;

    publicationPreviewList.innerHTML = [
      {
        label: "Canal",
        value: workflow.preview?.channelLabel || "Sin canal"
      },
      {
        label: "Integracion",
        value: workflow.preview?.integrationLabel || "Sin integracion"
      },
      {
        label: "Campana",
        value: workflow.preview?.campaignName || "Sin campana"
      },
      {
        label: "Creativo",
        value: workflow.preview?.creativeName || "Sin creativo"
      },
      {
        label: "Formato",
        value: workflow.preview?.creativeTypeLabel || "Sin formato"
      },
      {
        label: "Programacion",
        value: workflow.schedule?.scheduledAt ? formatDateTimeShort(workflow.schedule.scheduledAt) : "Sin fecha"
      },
      {
        label: "Destino",
        value: workflow.preview?.destinationUrl || "Sin URL final"
      },
      {
        label: "Assets listos",
        value: `${Number(workflow.preview?.mediaReady || 0)}/${Number(workflow.preview?.mediaTotal || 0)}`
      }
    ]
      .map(
        item => `
          <div class="territory-inline-chip">
            <strong>${escapeHtml(item.label || "Dato")}</strong>
            <span>${escapeHtml(item.value || "Pendiente")}</span>
          </div>
        `
      )
      .join("");

    if (publicationQueueButton) {
      publicationQueueButton.disabled = workflow.errorCount > 0 || publication.status === "published";
    }
  };

  const loadPublicationWorkflow = async (preferredId = "", { silent = false } = {}) => {
    const publication = syncSelectedPublication(preferredId);

    if (!publication?.id) {
      state.publicationWorkflow = null;
      renderPublicationWorkflow();
      return null;
    }

    try {
      const data = await apiRequest(`/api/coach/marketing/publications/${publication.id}/workflow`);
      state.selectedPublicationId = data?.publication?.id || publication.id;
      state.publicationWorkflow = data?.workflow || null;
      renderPublicationWorkflow();
      return data;
    } catch (error) {
      state.publicationWorkflow = null;
      renderPublicationWorkflow();
      if (!silent) {
        setMessage(publicationOpsFeedback, error.message || "No pude cargar el workflow de la publicacion.", "error");
      }
      throw error;
    }
  };

  const renderEvents = () => {
    if (!state.events.length) {
      renderEmptyState(eventList, "Todavia no hay eventos registrados en el modulo de marketing.");
      return;
    }

    eventList.innerHTML = state.events
      .map(
        item => `
          <article class="territory-result-card">
            <strong>${escapeHtml(item.summary || item.eventType || "Evento de marketing")}</strong>
            <span>${escapeHtml(
              [
                item.providerLabel || "Sistema",
                item.statusLabel || "Sin estado",
                getMarketingActorLabel(item),
                formatDateTimeShort(item.occurredAt)
              ]
                .filter(Boolean)
                .join(" · ")
            )}</span>
            <p>${escapeHtml(
              [item.entityType || "", item.entityId ? `ID ${item.entityId}` : "", item.lastError || ""]
                .filter(Boolean)
                .join(" · ") || "Evento interno del modulo de marketing."
            )}</p>
          </article>
        `
      )
      .join("");
  };

  const renderAll = () => {
    renderOverview();
    renderVisibilityPanel();
    renderProviderList();
    renderAttributionSources();
    renderAttributionCampaigns();
    renderRecentCaptures();
    syncMarketingSelects();
    syncSelectedIntegration();
    syncSelectedCampaign();
    syncSelectedPublication();
    syncSelectedAutomation();
    syncSelectedIntakeSource();
    renderCampaignWorkflow();
    renderReportingPanel();
    renderPublicationWorkflow();
    renderAutomationPrep();
    renderIntakePrep();
    renderConnectorPrep();
    renderIntegrations();
    renderChannels();
    renderCampaigns();
    renderCreatives();
    renderPublications();
    renderAutomations();
    renderAutomationRuns();
    renderIntakeSources();
    renderEvents();
  };

  const loadWorkspace = async () => {
    const query = buildMarketingQueryString();
    const [
      catalog,
      overviewData,
      integrationsData,
      channelsData,
      campaignsData,
      creativesData,
      publicationsData,
      automationsData,
      automationRunsData,
      intakeSourcesData,
      eventsData
    ] =
      await Promise.all([
        apiRequest("/api/coach/marketing/catalog"),
        apiRequest(`/api/coach/marketing/overview${query}`),
        apiRequest(`/api/coach/marketing/integrations${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/channels${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/campaigns${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/creatives${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/publications${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/automations${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/automation-runs${buildMarketingQueryString({ limit: 20 })}`),
        apiRequest(`/api/coach/marketing/intake-sources${buildMarketingQueryString({ limit: 24 })}`),
        apiRequest(`/api/coach/marketing/events${buildMarketingQueryString({ limit: 16 })}`)
      ]);

    state.catalog = catalog || null;
    state.overview = overviewData || null;
    state.filters.scope = state.overview?.permissions?.scope || state.filters.scope || "team";
    state.filters.generatedByUserId = state.overview?.permissions?.generatedByUserId || "";
    state.integrations = Array.isArray(integrationsData?.items) ? integrationsData.items : [];
    state.channels = Array.isArray(channelsData?.items) ? channelsData.items : [];
    state.campaigns = Array.isArray(campaignsData?.items) ? campaignsData.items : [];
    state.creatives = Array.isArray(creativesData?.items) ? creativesData.items : [];
    state.publications = Array.isArray(publicationsData?.items) ? publicationsData.items : [];
    state.automations = Array.isArray(automationsData?.items) ? automationsData.items : [];
    state.automationRuns = Array.isArray(automationRunsData?.items) ? automationRunsData.items : [];
    state.intakeSources = Array.isArray(intakeSourcesData?.items) ? intakeSourcesData.items : [];
    state.events = Array.isArray(eventsData?.items) ? eventsData.items : [];
    syncSelectedIntegration();
    syncSelectedCampaign();
    syncSelectedPublication();
    syncSelectedAutomation();
    syncSelectedIntakeSource();
    renderAll();

    if (state.selectedCampaignId) {
      try {
        await loadCampaignWorkflow(state.selectedCampaignId, { silent: true });
      } catch (error) {
        // The campaign card already renders a graceful empty state when workflow fails.
      }
    }

    if (state.selectedPublicationId) {
      try {
        await loadPublicationWorkflow(state.selectedPublicationId, { silent: true });
      } catch (error) {
        // The publication card already renders a graceful empty state when workflow fails.
      }
    }
  };

  templateSelect?.addEventListener("change", () => {
    const selectedTemplateKey = String(templateSelect.value || "").trim();
    const blueprint = Array.isArray(state.catalog?.blueprints)
      ? state.catalog.blueprints.find(item => String(item?.templateKey || "") === selectedTemplateKey)
      : null;
    const labelInput = integrationForm.querySelector('input[name="label"]');

    if (blueprint && labelInput && !String(labelInput.value || "").trim()) {
      labelInput.value = blueprint.label || blueprint.productLabel || "";
    }
  });

  visibilityScopeSelect?.addEventListener("change", () => {
    clearMessage(visibilityFeedback);
    state.filters.scope = String(visibilityScopeSelect.value || "").trim() || "team";

    if (state.filters.scope === "mine") {
      state.filters.generatedByUserId = "";
    }

    renderVisibilityPanel();
  });

  visibilityForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(visibilityFeedback);
    setButtonLoading(visibilityApplyButton, true, "Aplicando...");

    try {
      const formData = new FormData(visibilityForm);
      const nextScope = String(formData.get("scope") || state.filters.scope || "team").trim() || "team";
      const nextMember =
        nextScope === "mine" ? "" : String(formData.get("generatedByUserId") || "").trim();

      state.filters.scope = nextScope;
      state.filters.generatedByUserId = nextMember;
      await loadWorkspace();
      setMessage(visibilityFeedback, "Vista multiusuario actualizada.", "success");
    } catch (error) {
      setMessage(visibilityFeedback, error.message || "No pude actualizar la visibilidad.", "error");
    } finally {
      setButtonLoading(visibilityApplyButton, false);
    }
  });

  connectorSelect?.addEventListener("change", () => {
    clearMessage(connectorFeedback);
    clearMessage(healthFeedback);
    clearMessage(authFeedback);
    syncSelectedIntegration(connectorSelect.value || "");
    renderConnectorPrep();
    renderIntegrations();
  });

  integrationList.addEventListener("click", event => {
    const button = event.target.closest("[data-marketing-select-integration]");

    if (!button) {
      return;
    }

    clearMessage(connectorFeedback);
    clearMessage(healthFeedback);
    clearMessage(authFeedback);
    syncSelectedIntegration(button.dataset.marketingSelectIntegration || "");
    renderConnectorPrep();
    renderIntegrations();
  });

  campaignOpsSelect?.addEventListener("change", () => {
    clearMessage(campaignOpsFeedback);
    syncSelectedCampaign(campaignOpsSelect.value || "");
    renderCampaigns();
    renderReportingPanel();
    loadCampaignWorkflow(state.selectedCampaignId).catch(() => {});
  });

  campaignList.addEventListener("click", event => {
    const button = event.target.closest("[data-marketing-select-campaign]");

    if (!button) {
      return;
    }

    clearMessage(campaignOpsFeedback);
    syncSelectedCampaign(button.dataset.marketingSelectCampaign || "");
    renderCampaigns();
    renderReportingPanel();
    loadCampaignWorkflow(state.selectedCampaignId).catch(() => {});
  });

  reportingCampaignSelect?.addEventListener("change", () => {
    clearMessage(reportingFeedback);
    syncSelectedCampaign(reportingCampaignSelect.value || "");
    renderCampaigns();
    renderReportingPanel();
    loadCampaignWorkflow(state.selectedCampaignId, { silent: true }).catch(() => {});
  });

  publicationOpsSelect?.addEventListener("change", () => {
    clearMessage(publicationOpsFeedback);
    syncSelectedPublication(publicationOpsSelect.value || "");
    renderPublications();
    loadPublicationWorkflow(state.selectedPublicationId).catch(() => {});
  });

  publicationList.addEventListener("click", event => {
    const button = event.target.closest("[data-marketing-select-publication]");

    if (!button) {
      return;
    }

    clearMessage(publicationOpsFeedback);
    syncSelectedPublication(button.dataset.marketingSelectPublication || "");
    renderPublications();
    loadPublicationWorkflow(state.selectedPublicationId).catch(() => {});
  });

  automationSelect?.addEventListener("change", () => {
    clearMessage(automationFeedback);
    syncSelectedAutomation(automationSelect.value || "");
    renderAutomationPrep();
    renderAutomations();
  });

  automationList.addEventListener("click", event => {
    const button = event.target.closest("[data-marketing-select-automation]");

    if (!button) {
      return;
    }

    clearMessage(automationFeedback);
    syncSelectedAutomation(button.dataset.marketingSelectAutomation || "");
    renderAutomationPrep();
    renderAutomations();
  });

  automationRunList.addEventListener("click", async event => {
    const button = event.target.closest("[data-marketing-retry-automation-run]");

    if (!button) {
      return;
    }

    clearMessage(automationRunFeedback);
    const runId = String(button.dataset.marketingRetryAutomationRun || "").trim();

    if (!runId) {
      setMessage(automationRunFeedback, "No encontre la corrida que quieres reintentar.", "error");
      return;
    }

    setButtonLoading(button, true, "Reintentando...");

    try {
      await apiRequest(`/api/coach/marketing/automation-runs/${runId}/retry`, {
        method: "POST"
      });
      await loadWorkspace();
      setMessage(automationRunFeedback, "La corrida ya quedo reencolada dentro del motor.", "success");
    } catch (error) {
      setMessage(automationRunFeedback, error.message || "No pude reintentar esa corrida.", "error");
    } finally {
      setButtonLoading(button, false);
    }
  });

  intakeSelect?.addEventListener("change", () => {
    clearMessage(intakeFeedback);
    syncSelectedIntakeSource(intakeSelect.value || "");
    renderIntakePrep();
    renderIntakeSources();
  });

  intakeList.addEventListener("click", event => {
    const button = event.target.closest("[data-marketing-select-intake]");

    if (!button) {
      return;
    }

    clearMessage(intakeFeedback);
    syncSelectedIntakeSource(button.dataset.marketingSelectIntake || "");
    renderIntakePrep();
    renderIntakeSources();
  });

  refreshButton.addEventListener("click", async () => {
    clearMessage(summaryFeedback);
    setButtonLoading(refreshButton, true, "Actualizando...");

    try {
      await loadWorkspace();
      setMessage(summaryFeedback, "Workspace de marketing actualizado.", "success");
    } catch (error) {
      setMessage(summaryFeedback, error.message || "No pude actualizar el workspace de marketing.", "error");
    } finally {
      setButtonLoading(refreshButton, false);
    }
  });

  bootstrapButton.addEventListener("click", async () => {
    clearMessage(summaryFeedback);
    setButtonLoading(bootstrapButton, true, "Preparando...");

    try {
      const data = await apiRequest("/api/coach/marketing/bootstrap", {
        method: "POST"
      });

      state.overview = data?.overview || state.overview;
      await loadWorkspace();
      setMessage(
        summaryFeedback,
        Array.isArray(data?.created) && data.created.length
          ? `Base preparada. Se crearon ${data.created.length} integraciones borrador.`
          : "La base ya estaba preparada. Revise que todo siga en su lugar.",
        "success"
      );
    } catch (error) {
      setMessage(summaryFeedback, error.message || "No pude preparar la base de marketing.", "error");
    } finally {
      setButtonLoading(bootstrapButton, false);
    }
  });

  integrationForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(integrationFeedback);
    setButtonLoading(integrationSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(integrationForm);
      const data = await apiRequest("/api/coach/marketing/integrations", {
        method: "POST",
        body: {
          templateKey: formData.get("templateKey"),
          label: formData.get("label"),
          status: formData.get("status"),
          notes: formData.get("notes")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || state.selectedIntegrationId;
      integrationForm.reset();
      await loadWorkspace();
      setMessage(
        integrationFeedback,
        data?.duplicate
          ? "Esa integracion ya existia en tu cuenta y la deje cargada otra vez."
          : "Integracion guardada dentro del workspace de marketing.",
        "success"
      );
    } catch (error) {
      setMessage(integrationFeedback, error.message || "No pude guardar la integracion.", "error");
    } finally {
      setButtonLoading(integrationSaveButton, false);
    }
  });

  automationForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(automationFeedback);
    setButtonLoading(automationSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(automationForm);
      const automation = getSelectedAutomation();
      const automationId = String(formData.get("automationId") || automation?.id || "").trim();
      const isUpdate = Boolean(automationId);
      const data = await apiRequest(
        isUpdate ? `/api/coach/marketing/automations/${automationId}` : "/api/coach/marketing/automations",
        {
          method: isUpdate ? "PUT" : "POST",
          body: {
            label: formData.get("label"),
            status: formData.get("status"),
            triggerEventType: formData.get("triggerEventType"),
            actionType: formData.get("actionType"),
            integrationId: formData.get("integrationId"),
            campaignId: formData.get("campaignId"),
            publicationId: formData.get("publicationId"),
            intakeSourceId: formData.get("intakeSourceId"),
            filters: parseConfigInput(formData.get("filters")),
            actionConfig: parseConfigInput(formData.get("actionConfig")),
            notes: formData.get("notes")
          }
        }
      );

      state.selectedAutomationId = data?.automation?.id || automationId || "";
      state.automationPreview = null;
      await loadWorkspace();
      setMessage(
        automationFeedback,
        isUpdate
          ? "La automatizacion quedo actualizada dentro del Coach."
          : "Automatizacion guardada dentro del workspace de marketing.",
        "success"
      );
    } catch (error) {
      setMessage(automationFeedback, error.message || "No pude guardar la automatizacion.", "error");
    } finally {
      setButtonLoading(automationSaveButton, false);
    }
  });

  automationPreviewButton?.addEventListener("click", async () => {
    clearMessage(automationFeedback);
    const automation = getSelectedAutomation();

    if (!automation?.id) {
      setMessage(automationFeedback, "Primero guarda o selecciona una automatizacion para probarla.", "error");
      return;
    }

    setButtonLoading(automationPreviewButton, true, "Probando...");

    try {
      const data = await apiRequest(`/api/coach/marketing/automations/${automation.id}/preview`, {
        method: "POST"
      });

      state.selectedAutomationId = data?.automation?.id || automation.id;
      state.automationPreview = {
        automationId: data?.automation?.id || automation.id,
        ...(data?.preview || {})
      };
      await loadWorkspace();
      renderAutomationPrep();
      setMessage(
        automationFeedback,
        data?.preview?.matchedCount
          ? "La regla encontro eventos recientes dentro del modulo."
          : "La regla se guardo bien, pero todavia no encontro eventos recientes.",
        data?.preview?.matchedCount ? "success" : "error"
      );
    } catch (error) {
      setMessage(automationFeedback, error.message || "No pude probar la automatizacion.", "error");
    } finally {
      setButtonLoading(automationPreviewButton, false);
    }
  });

  intakeCreateForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(intakeCreateFeedback);
    setButtonLoading(intakeCreateSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(intakeCreateForm);
      const data = await apiRequest("/api/coach/marketing/intake-sources", {
        method: "POST",
        body: {
          integrationId: formData.get("integrationId"),
          channelId: formData.get("channelId"),
          campaignId: formData.get("campaignId"),
          label: formData.get("label"),
          captureType: formData.get("captureType"),
          intakeType: formData.get("intakeType"),
          status: formData.get("status"),
          notes: formData.get("notes")
        }
      });

      state.selectedIntakeSourceId = data?.intakeSource?.id || state.selectedIntakeSourceId;
      state.intakePreview = null;
      intakeCreateForm.reset();
      await loadWorkspace();
      setMessage(intakeCreateFeedback, "Fuente de captura guardada dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(intakeCreateFeedback, error.message || "No pude guardar la fuente de captura.", "error");
    } finally {
      setButtonLoading(intakeCreateSaveButton, false);
    }
  });

  intakeConfigForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(intakeFeedback);

    const intakeSource = getSelectedIntakeSource();

    if (!intakeSource?.id) {
      setMessage(intakeFeedback, "Primero selecciona una fuente de captura para prepararla.", "error");
      return;
    }

    setButtonLoading(intakeSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(intakeConfigForm);
      const data = await apiRequest(`/api/coach/marketing/intake-sources/${intakeSource.id}`, {
        method: "PUT",
        body: {
          integrationId: formData.get("integrationId"),
          channelId: formData.get("channelId"),
          campaignId: formData.get("campaignId"),
          label: formData.get("label"),
          status: formData.get("status"),
          captureType: formData.get("captureType"),
          intakeType: formData.get("intakeType"),
          acceptedFields: parseListInput(formData.get("acceptedFields")),
          fieldMap: parseConfigInput(formData.get("fieldMap")),
          staticPayload: parseConfigInput(formData.get("staticPayload")),
          notes: formData.get("notes")
        }
      });

      state.selectedIntakeSourceId = data?.intakeSource?.id || intakeSource.id;
      state.intakePreview = null;
      await loadWorkspace();
      setMessage(intakeFeedback, "Fuente de captura preparada dentro del Coach.", "success");
    } catch (error) {
      setMessage(intakeFeedback, error.message || "No pude guardar la preparacion de la fuente.", "error");
    } finally {
      setButtonLoading(intakeSaveButton, false);
    }
  });

  intakePreviewButton?.addEventListener("click", async () => {
    clearMessage(intakeFeedback);
    const intakeSource = getSelectedIntakeSource();

    if (!intakeSource?.id) {
      setMessage(intakeFeedback, "Primero selecciona una fuente para probar su mapeo.", "error");
      return;
    }

    const samplePayload = parseConfigInput(intakeConfigForm.elements.samplePayload?.value || "");

    if (!samplePayload || typeof samplePayload !== "object") {
      setMessage(intakeFeedback, "Pegame un payload de prueba valido en JSON o formato clave: valor.", "error");
      return;
    }

    setButtonLoading(intakePreviewButton, true, "Probando...");

    try {
      const data = await apiRequest(`/api/coach/marketing/intake-sources/${intakeSource.id}/preview`, {
        method: "POST",
        body: {
          payload: samplePayload
        }
      });

      state.selectedIntakeSourceId = data?.intakeSource?.id || intakeSource.id;
      state.intakePreview = {
        intakeSourceId: data?.intakeSource?.id || intakeSource.id,
        ...(data?.preview || {})
      };
      await loadWorkspace();
      renderIntakePrep();
      setMessage(
        intakeFeedback,
        data?.preview?.validation?.ready
          ? "El mapeo ya quedo listo para guardar capturas reales."
          : "El preview encontro campos faltantes antes de guardar una captura real.",
        data?.preview?.validation?.ready ? "success" : "error"
      );
    } catch (error) {
      setMessage(intakeFeedback, error.message || "No pude probar el mapeo de esta fuente.", "error");
    } finally {
      setButtonLoading(intakePreviewButton, false);
    }
  });

  connectorForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(connectorFeedback);

    const integration = getSelectedIntegration();

    if (!integration?.id) {
      setMessage(connectorFeedback, "Primero selecciona una integracion para prepararla.", "error");
      return;
    }

    setButtonLoading(connectorSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(connectorForm);
      const data = await apiRequest(`/api/coach/marketing/integrations/${integration.id}`, {
        method: "PUT",
        body: {
          label: formData.get("label"),
          status: formData.get("status"),
          connectionStatus: formData.get("connectionStatus"),
          authMode: formData.get("authMode"),
          accountType: formData.get("accountType"),
          accountLabel: formData.get("accountLabel"),
          externalBusinessId: formData.get("externalBusinessId"),
          externalAccountId: formData.get("externalAccountId"),
          externalAccountName: formData.get("externalAccountName"),
          expectedScopes: parseListInput(formData.get("expectedScopes")),
          grantedScopes: parseListInput(formData.get("grantedScopes")),
          capabilities: parseListInput(formData.get("capabilities")),
          config: parseConfigInput(formData.get("configText")),
          notes: formData.get("notes")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || integration.id;
      await loadWorkspace();
      setMessage(connectorFeedback, "Conector preparado dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(connectorFeedback, error.message || "No pude guardar la preparacion del conector.", "error");
    } finally {
      setButtonLoading(connectorSaveButton, false);
    }
  });

  healthForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(healthFeedback);

    const integration = getSelectedIntegration();

    if (!integration?.id) {
      setMessage(healthFeedback, "Primero selecciona una integracion para registrar el check.", "error");
      return;
    }

    setButtonLoading(healthSaveButton, true, "Registrando...");

    try {
      const formData = new FormData(healthForm);
      const data = await apiRequest(`/api/coach/marketing/integrations/${integration.id}/health-check`, {
        method: "POST",
        body: {
          healthStatus: formData.get("healthStatus"),
          connectionStatus: formData.get("connectionStatus"),
          missingScopes: parseListInput(formData.get("missingScopes")),
          summary: formData.get("summary")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || integration.id;
      await loadWorkspace();
      setMessage(healthFeedback, "Health check registrado dentro del event log.", "success");
    } catch (error) {
      setMessage(healthFeedback, error.message || "No pude registrar el health check.", "error");
    } finally {
      setButtonLoading(healthSaveButton, false);
    }
  });

  authPrepareButton?.addEventListener("click", async () => {
    clearMessage(authFeedback);
    const integration = getSelectedIntegration();

    if (!integration?.id) {
      setMessage(authFeedback, "Primero selecciona una integracion.", "error");
      return;
    }

    setButtonLoading(authPrepareButton, true, "Preparando...");

    try {
      const formData = new FormData(authForm);
      const data = await apiRequest(`/api/coach/marketing/integrations/${integration.id}/connection-session`, {
        method: "POST",
        body: {
          summary: formData.get("summary")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || integration.id;
      await loadWorkspace();
      setMessage(authFeedback, "Sesion de conexion preparada dentro del Coach.", "success");
    } catch (error) {
      setMessage(authFeedback, error.message || "No pude preparar la sesion de conexion.", "error");
    } finally {
      setButtonLoading(authPrepareButton, false);
    }
  });

  tokenSaveButton?.addEventListener("click", async () => {
    clearMessage(authFeedback);
    const integration = getSelectedIntegration();

    if (!integration?.id) {
      setMessage(authFeedback, "Primero selecciona una integracion.", "error");
      return;
    }

    setButtonLoading(tokenSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(authForm);
      const expiresAtRaw = formData.get("accessTokenExpiresAt");
      const data = await apiRequest(`/api/coach/marketing/integrations/${integration.id}/token-state`, {
        method: "POST",
        body: {
          tokenStatus: formData.get("tokenStatus"),
          accessTokenExpiresAt: expiresAtRaw ? new Date(String(expiresAtRaw)).toISOString() : "",
          refreshTokenAvailable: authForm.querySelector('[name="refreshTokenAvailable"]')?.checked === true,
          summary: formData.get("summary")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || integration.id;
      await loadWorkspace();
      setMessage(authFeedback, "Estado del token guardado.", "success");
    } catch (error) {
      setMessage(authFeedback, error.message || "No pude guardar el estado del token.", "error");
    } finally {
      setButtonLoading(tokenSaveButton, false);
    }
  });

  syncQueueButton?.addEventListener("click", async () => {
    clearMessage(authFeedback);
    const integration = getSelectedIntegration();

    if (!integration?.id) {
      setMessage(authFeedback, "Primero selecciona una integracion.", "error");
      return;
    }

    setButtonLoading(syncQueueButton, true, "Encolando...");

    try {
      const formData = new FormData(authForm);
      const data = await apiRequest(`/api/coach/marketing/integrations/${integration.id}/queue-sync`, {
        method: "POST",
        body: {
          fullSync: authForm.querySelector('[name="fullSync"]')?.checked === true,
          summary: formData.get("summary")
        }
      });

      state.selectedIntegrationId = data?.integration?.id || integration.id;
      await loadWorkspace();
      setMessage(authFeedback, "Sync base encolado dentro del Coach.", "success");
    } catch (error) {
      setMessage(authFeedback, error.message || "No pude encolar el sync.", "error");
    } finally {
      setButtonLoading(syncQueueButton, false);
    }
  });

  channelForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(channelFeedback);
    setButtonLoading(channelSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(channelForm);
      await apiRequest("/api/coach/marketing/channels", {
        method: "POST",
        body: {
          integrationId: formData.get("integrationId"),
          channelType: formData.get("channelType"),
          label: formData.get("label"),
          handle: formData.get("handle"),
          landingPageUrl: formData.get("landingPageUrl"),
          defaultForPublishing: Boolean(channelForm.querySelector('input[name="defaultForPublishing"]')?.checked),
          defaultForLeadCapture: Boolean(channelForm.querySelector('input[name="defaultForLeadCapture"]')?.checked)
        }
      });

      channelForm.reset();
      await loadWorkspace();
      setMessage(channelFeedback, "Canal guardado dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(channelFeedback, error.message || "No pude guardar el canal.", "error");
    } finally {
      setButtonLoading(channelSaveButton, false);
    }
  });

  campaignForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(campaignFeedback);
    setButtonLoading(campaignSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(campaignForm);
      const data = await apiRequest("/api/coach/marketing/campaigns", {
        method: "POST",
        body: {
          name: formData.get("name"),
          objective: formData.get("objective"),
          campaignType: formData.get("campaignType"),
          integrationId: formData.get("integrationId"),
          primaryChannelId: formData.get("primaryChannelId"),
          budgetAmount: formData.get("budgetAmount"),
          landingPageUrl: formData.get("landingPageUrl"),
          primaryGoal: formData.get("primaryGoal"),
          audienceSummary: formData.get("audienceSummary"),
          notes: formData.get("notes")
        }
      });

      state.selectedCampaignId = data?.campaign?.id || state.selectedCampaignId;
      state.campaignWorkflow = data?.workflow || null;
      campaignForm.reset();
      await loadWorkspace();
      setMessage(campaignFeedback, "Campana guardada dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(campaignFeedback, error.message || "No pude guardar la campana.", "error");
    } finally {
      setButtonLoading(campaignSaveButton, false);
    }
  });

  campaignOpsForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(campaignOpsFeedback);

    const campaign = getSelectedCampaign();

    if (!campaign?.id) {
      setMessage(campaignOpsFeedback, "Primero selecciona una campana para operarla.", "error");
      return;
    }

    setButtonLoading(campaignOpsSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(campaignOpsForm);
      const data = await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}`, {
        method: "PUT",
        body: {
          reviewStatus: formData.get("reviewStatus"),
          budgetType: formData.get("budgetType"),
          budgetAmount: formData.get("budgetAmount"),
          startAt: formData.get("startAt") ? new Date(formData.get("startAt")).toISOString() : "",
          endAt: formData.get("endAt") ? new Date(formData.get("endAt")).toISOString() : "",
          landingPageUrl: formData.get("landingPageUrl"),
          primaryGoal: formData.get("primaryGoal"),
          callToAction: formData.get("callToAction"),
          adGroupCount: formData.get("adGroupCount"),
          adVariantCount: formData.get("adVariantCount"),
          audienceSummary: formData.get("audienceSummary"),
          geoSummary: formData.get("geoSummary"),
          languageSummary: formData.get("languageSummary"),
          placementSummary: formData.get("placementSummary"),
          trackingTemplate: parseConfigInput(formData.get("trackingTemplate")),
          launchNotes: formData.get("launchNotes"),
          externalCampaignId: formData.get("externalCampaignId")
        }
      });

      state.selectedCampaignId = data?.campaign?.id || campaign.id;
      state.campaignWorkflow = data?.workflow || null;
      await loadWorkspace();
      setMessage(campaignOpsFeedback, "La operacion de campana quedo guardada dentro del Coach.", "success");
    } catch (error) {
      setMessage(campaignOpsFeedback, error.message || "No pude guardar la operacion de la campana.", "error");
    } finally {
      setButtonLoading(campaignOpsSaveButton, false);
    }
  });

  campaignValidateButton?.addEventListener("click", async () => {
    clearMessage(campaignOpsFeedback);
    setButtonLoading(campaignValidateButton, true, "Validando...");

    try {
      await loadCampaignWorkflow(state.selectedCampaignId);
      setMessage(campaignOpsFeedback, "Checklist de campana actualizado.", "success");
    } catch (error) {
      setMessage(campaignOpsFeedback, error.message || "No pude validar la campana.", "error");
    } finally {
      setButtonLoading(campaignValidateButton, false);
    }
  });

  campaignQueueButton?.addEventListener("click", async () => {
    clearMessage(campaignOpsFeedback);
    const campaign = getSelectedCampaign();

    if (!campaign?.id) {
      setMessage(campaignOpsFeedback, "Primero selecciona una campana.", "error");
      return;
    }

    setButtonLoading(campaignQueueButton, true, "Mandando...");

    try {
      const formData = new FormData(campaignOpsForm);
      await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}/queue`, {
        method: "POST",
        body: {
          reviewStatus: formData.get("reviewStatus"),
          budgetType: formData.get("budgetType"),
          budgetAmount: formData.get("budgetAmount"),
          startAt: formData.get("startAt") ? new Date(formData.get("startAt")).toISOString() : "",
          endAt: formData.get("endAt") ? new Date(formData.get("endAt")).toISOString() : "",
          landingPageUrl: formData.get("landingPageUrl"),
          primaryGoal: formData.get("primaryGoal"),
          callToAction: formData.get("callToAction"),
          adGroupCount: formData.get("adGroupCount"),
          adVariantCount: formData.get("adVariantCount"),
          audienceSummary: formData.get("audienceSummary"),
          geoSummary: formData.get("geoSummary"),
          languageSummary: formData.get("languageSummary"),
          placementSummary: formData.get("placementSummary"),
          trackingTemplate: parseConfigInput(formData.get("trackingTemplate")),
          launchNotes: formData.get("launchNotes"),
          summary: formData.get("summary")
        }
      });

      await loadWorkspace();
      setMessage(campaignOpsFeedback, "La campana ya entro a cola interna del Coach.", "success");
    } catch (error) {
      setMessage(campaignOpsFeedback, error.message || "No pude mandar la campana a cola.", "error");
    } finally {
      setButtonLoading(campaignQueueButton, false);
    }
  });

  campaignLiveButton?.addEventListener("click", async () => {
    clearMessage(campaignOpsFeedback);
    const campaign = getSelectedCampaign();

    if (!campaign?.id) {
      setMessage(campaignOpsFeedback, "Primero selecciona una campana.", "error");
      return;
    }

    setButtonLoading(campaignLiveButton, true, "Guardando...");

    try {
      const formData = new FormData(campaignOpsForm);
      await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}/mark-live`, {
        method: "POST",
        body: {
          reviewStatus: formData.get("reviewStatus"),
          startAt: formData.get("startAt") ? new Date(formData.get("startAt")).toISOString() : "",
          externalCampaignId: formData.get("externalCampaignId")
        }
      });

      await loadWorkspace();
      setMessage(campaignOpsFeedback, "La campana quedo marcada como live.", "success");
    } catch (error) {
      setMessage(campaignOpsFeedback, error.message || "No pude marcar la campana como live.", "error");
    } finally {
      setButtonLoading(campaignLiveButton, false);
    }
  });

  campaignPauseButton?.addEventListener("click", async () => {
    clearMessage(campaignOpsFeedback);
    const campaign = getSelectedCampaign();

    if (!campaign?.id) {
      setMessage(campaignOpsFeedback, "Primero selecciona una campana.", "error");
      return;
    }

    setButtonLoading(campaignPauseButton, true, "Pausando...");

    try {
      const formData = new FormData(campaignOpsForm);
      await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}/pause`, {
        method: "POST",
        body: {
          summary: formData.get("summary")
        }
      });

      await loadWorkspace();
      setMessage(campaignOpsFeedback, "La campana quedo pausada dentro del Coach.", "success");
    } catch (error) {
      setMessage(campaignOpsFeedback, error.message || "No pude pausar la campana.", "error");
    } finally {
      setButtonLoading(campaignPauseButton, false);
    }
  });

  reportingForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(reportingFeedback);

    const campaign = getSelectedCampaign();

    if (!campaign?.id) {
      setMessage(reportingFeedback, "Primero selecciona una campana para actualizar resultados.", "error");
      return;
    }

    setButtonLoading(reportingSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(reportingForm);
      const data = await apiRequest(`/api/coach/marketing/campaigns/${campaign.id}/reporting`, {
        method: "POST",
        body: {
          reportedImpressions: formData.get("reportedImpressions"),
          reportedClicks: formData.get("reportedClicks"),
          reportedSpendAmount: formData.get("reportedSpendAmount"),
          reportedConversionCount: formData.get("reportedConversionCount"),
          reportedQualifiedLeadCount: formData.get("reportedQualifiedLeadCount"),
          reportedAppointmentCount: formData.get("reportedAppointmentCount"),
          reportedWonSalesCount: formData.get("reportedWonSalesCount"),
          reportedRevenueAmount: formData.get("reportedRevenueAmount"),
          reportingNotes: formData.get("reportingNotes")
        }
      });

      state.overview = data?.overview || state.overview;
      state.selectedCampaignId = data?.campaign?.id || campaign.id;
      await loadWorkspace();
      setMessage(reportingFeedback, "Resultados guardados dentro del tablero de marketing.", "success");
    } catch (error) {
      setMessage(reportingFeedback, error.message || "No pude guardar los resultados de la campana.", "error");
    } finally {
      setButtonLoading(reportingSaveButton, false);
    }
  });

  creativeForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(creativeFeedback);
    setButtonLoading(creativeSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(creativeForm);
      await apiRequest("/api/coach/marketing/creatives", {
        method: "POST",
        body: {
          campaignId: formData.get("campaignId"),
          name: formData.get("name"),
          creativeType: formData.get("creativeType"),
          headline: formData.get("headline"),
          destinationUrl: formData.get("destinationUrl"),
          primaryText: formData.get("primaryText")
        }
      });

      creativeForm.reset();
      await loadWorkspace();
      setMessage(creativeFeedback, "Creativo guardado dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(creativeFeedback, error.message || "No pude guardar el creativo.", "error");
    } finally {
      setButtonLoading(creativeSaveButton, false);
    }
  });

  publicationForm.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(publicationFeedback);
    setButtonLoading(publicationSaveButton, true, "Guardando...");

    try {
      const formData = new FormData(publicationForm);
      const data = await apiRequest("/api/coach/marketing/publications", {
        method: "POST",
        body: {
          channelId: formData.get("channelId"),
          campaignId: formData.get("campaignId"),
          creativeId: formData.get("creativeId"),
          mode: formData.get("mode"),
          label: formData.get("label"),
          destinationUrl: formData.get("destinationUrl"),
          caption: formData.get("caption")
        }
      });

      state.selectedPublicationId = data?.publication?.id || state.selectedPublicationId;
      publicationForm.reset();
      await loadWorkspace();
      setMessage(publicationFeedback, "Publicacion guardada dentro del workspace de marketing.", "success");
    } catch (error) {
      setMessage(publicationFeedback, error.message || "No pude guardar la publicacion.", "error");
    } finally {
      setButtonLoading(publicationSaveButton, false);
    }
  });

  publicationValidateButton?.addEventListener("click", async () => {
    clearMessage(publicationOpsFeedback);
    setButtonLoading(publicationValidateButton, true, "Validando...");

    try {
      await loadPublicationWorkflow(state.selectedPublicationId);
      setMessage(publicationOpsFeedback, "Checklist organico actualizado.", "success");
    } catch (error) {
      setMessage(publicationOpsFeedback, error.message || "No pude validar la publicacion.", "error");
    } finally {
      setButtonLoading(publicationValidateButton, false);
    }
  });

  publicationQueueButton?.addEventListener("click", async () => {
    clearMessage(publicationOpsFeedback);
    const publication = getSelectedPublication();

    if (!publication?.id) {
      setMessage(publicationOpsFeedback, "Primero selecciona una publicacion.", "error");
      return;
    }

    setButtonLoading(publicationQueueButton, true, "Mandando...");

    try {
      const formData = new FormData(publicationOpsForm);
      await apiRequest(`/api/coach/marketing/publications/${publication.id}/queue`, {
        method: "POST",
        body: {
          reviewStatus: formData.get("reviewStatus"),
          scheduledAt: formData.get("scheduledAt") ? new Date(formData.get("scheduledAt")).toISOString() : "",
          summary: formData.get("summary")
        }
      });

      await loadWorkspace();
      setMessage(publicationOpsFeedback, "La publicacion ya entro al flujo organico del Coach.", "success");
    } catch (error) {
      setMessage(publicationOpsFeedback, error.message || "No pude mandar la publicacion a cola.", "error");
    } finally {
      setButtonLoading(publicationQueueButton, false);
    }
  });

  publicationPublishButton?.addEventListener("click", async () => {
    clearMessage(publicationOpsFeedback);
    const publication = getSelectedPublication();

    if (!publication?.id) {
      setMessage(publicationOpsFeedback, "Primero selecciona una publicacion.", "error");
      return;
    }

    setButtonLoading(publicationPublishButton, true, "Guardando...");

    try {
      const formData = new FormData(publicationOpsForm);
      await apiRequest(`/api/coach/marketing/publications/${publication.id}/mark-published`, {
        method: "POST",
        body: {
          reviewStatus: formData.get("reviewStatus"),
          externalPostUrl: formData.get("externalPostUrl"),
          externalPublicationId: formData.get("externalPublicationId")
        }
      });

      await loadWorkspace();
      setMessage(publicationOpsFeedback, "La publicacion quedo registrada como publicada.", "success");
    } catch (error) {
      setMessage(publicationOpsFeedback, error.message || "No pude registrar la publicacion como publicada.", "error");
    } finally {
      setButtonLoading(publicationPublishButton, false);
    }
  });

  renderAll();
  // Marketing vive en una pestaña escondida: sus consultas se piden la primera vez que se abre, no al arrancar.
  let marketingRequested = false;
  const loadMarketingOnce = () => {
    if (marketingRequested) return;
    marketingRequested = true;
    loadWorkspace().catch(error => {
      marketingRequested = false;
      setMessage(summaryFeedback, error.message || "No pude cargar el workspace de marketing.", "error");
    });
  };
  window.addEventListener("coach:workspace-change", event => { if (event.detail?.workspace === "marketing") loadMarketingOnce(); });
  if (document.querySelector('[data-coach-workspace-tab="marketing"].is-active')) loadMarketingOnce();
}

function buildCoachHealthSurveyContext(survey = null) {
  if (!survey?.id) {
    return null;
  }

  return {
    id: survey.id,
    ownerUserId: survey.ownerUserId || "",
    fullName: survey.fullName || "",
    phone: survey.phone || "",
    summary: survey.summary || "",
    topProducts: Array.isArray(survey.topProducts) ? survey.topProducts : [],
    salesAnalysis: survey.salesAnalysis || {}
  };
}

function buildCoachOrderCalcContext(context = null) {
  if (!context || typeof context !== "object") {
    return null;
  }

  const cleanMoney = value => {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? Number(parsed.toFixed(2)) : 0;
  };

  const products = Array.isArray(context.products)
    ? context.products
        .map((product, index) => {
          const name = String(product?.name || "").trim();
          const code = String(product?.code || "").trim();
          const basePrice = cleanMoney(product?.basePrice);
          const grossTotal = cleanMoney(product?.grossTotal);
          const downPayment = cleanMoney(product?.downPayment);
          const discountAmount = cleanMoney(product?.discountAmount);
          const balance = cleanMoney(product?.balance);
          const monthly = cleanMoney(product?.monthly);
          const weekly = cleanMoney(product?.weekly);
          const daily = cleanMoney(product?.daily);
          const slot = Number.parseInt(product?.slot || index + 1, 10);

          if (
            !name &&
            !code &&
            basePrice <= 0 &&
            grossTotal <= 0 &&
            downPayment <= 0 &&
            discountAmount <= 0 &&
            balance <= 0
          ) {
            return null;
          }

          return {
            slot: Number.isInteger(slot) && slot > 0 ? slot : index + 1,
            name,
            code,
            basePrice,
            grossTotal,
            downPayment,
            discountAmount,
            balance,
            monthly,
            weekly,
            daily
          };
        })
        .filter(Boolean)
        .slice(0, ORDER_CALC_PRODUCT_COUNT)
    : [];

  const paymentCount = Number(context.summary?.paymentCount);
  const summary = {
    ...(Number.isInteger(paymentCount) && paymentCount >= 2 && paymentCount <= 29 && { paymentCount }),
    totalGross: cleanMoney(context.summary?.totalGross),
    totalDown: cleanMoney(context.summary?.totalDown),
    totalDiscount: cleanMoney(context.summary?.totalDiscount),
    balanceFinal: cleanMoney(context.summary?.balanceFinal),
    monthly: cleanMoney(context.summary?.monthly),
    weekly: cleanMoney(context.summary?.weekly),
    daily: cleanMoney(context.summary?.daily),
    extraDown: cleanMoney(context.summary?.extraDown),
    extraDescFixed: cleanMoney(context.summary?.extraDescFixed),
    extraDescPercent: cleanMoney(context.summary?.extraDescPercent)
  };

  if (!products.length && summary.totalGross <= 0 && summary.balanceFinal <= 0) {
    return null;
  }

  const signature = JSON.stringify({
    products: products.map(product => ({
      slot: product.slot,
      name: product.name,
      code: product.code,
      basePrice: product.basePrice,
      downPayment: product.downPayment,
      discountAmount: product.discountAmount,
      balance: product.balance
    })),
    summary: {
      totalGross: summary.totalGross,
      totalDown: summary.totalDown,
      totalDiscount: summary.totalDiscount,
      balanceFinal: summary.balanceFinal,
      paymentCount: summary.paymentCount,
      monthly: summary.monthly,
      weekly: summary.weekly,
      daily: summary.daily
    }
  });

  return {
    ownerUserId: String(context.ownerUserId || "").trim(),
    activatedAt: String(context.activatedAt || "").trim(),
    products,
    summary,
    signature
  };
}

function getActiveCoachOrderCalcContext() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_ORDER_CALC_KEY);
    return raw ? buildCoachOrderCalcContext(JSON.parse(raw)) : null;
  } catch (error) {
    return null;
  }
}

function buildCoachOrderCalcReply(context = null) {
  const safeContext = buildCoachOrderCalcContext(context);

  if (!safeContext) {
    return "";
  }

  const productCopy = safeContext.products.length
    ? safeContext.products.map(product => product.name || product.code || `Producto ${product.slot}`).join(", ")
    : "sin producto";

  return [
    `Escenario de pago listo para Coach.`,
    `Productos: ${productCopy}.`,
    `Balance final ${formatMoney(safeContext.summary.balanceFinal)}.`,
    safeContext.summary.paymentCount
      ? `${safeContext.summary.paymentCount} pagos mensuales de ${formatMoney(safeContext.summary.monthly)}.`
      : `Mensual ${formatMoney(safeContext.summary.monthly)}.`,
    "Si sale objecion por precio, el Coach ya puede responder con estos numeros."
  ].join(" ");
}

function renderActiveCoachOrderCalcContext(context = null) {
  const safeContext = context?.signature ? context : buildCoachOrderCalcContext(context);
  const isDirty = Boolean(safeContext?.isDirty);
  const hasContext = Boolean(safeContext?.signature);
  const defaultCopy = "Cuando el escenario quede listo, pasalo al Coach para responder con estos numeros.";
  const productCopy = safeContext?.products?.length
    ? safeContext.products.map(product => product.name || product.code || `Producto ${product.slot}`).join(", ")
    : "";
  const monthlyLabel = safeContext?.summary?.paymentCount
    ? `${safeContext.summary.paymentCount} pagos de`
    : "Mensual";
  const summaryCopy = hasContext
    ? `${productCopy || "Escenario listo"} · Saldo ${formatMoney(safeContext.summary.balanceFinal)} · ${monthlyLabel} ${formatMoney(safeContext.summary.monthly)}.`
    : defaultCopy;
  const noteCopy = isDirty
    ? "Cambiaste los numeros. Presiona actualizar para pasar este nuevo escenario al Coach."
    : summaryCopy;

  document.querySelectorAll("[data-order-calc-context-note]").forEach(node => {
    node.textContent = noteCopy;
    node.dataset.state = isDirty ? "warning" : hasContext ? "success" : "idle";
  });

  document.querySelectorAll("[data-order-calc-submit-context]").forEach(button => {
    button.textContent = hasContext ? "Actualizar cierre en Coach" : "Usar este cierre con Coach";
  });
}

function setActiveCoachOrderCalcContext(context) {
  const next = buildCoachOrderCalcContext(context);

  if (next) {
    window.sessionStorage.setItem(COACH_ACTIVE_ORDER_CALC_KEY, JSON.stringify(next));
  } else {
    window.sessionStorage.removeItem(COACH_ACTIVE_ORDER_CALC_KEY);
  }

  renderActiveCoachOrderCalcContext(next);
}

function buildCoachDecisionContext(context = null) {
  if (!context || typeof context !== "object") {
    return null;
  }

  const cleanRows = rows =>
    Array.isArray(rows)
      ? rows
          .map((row, index) => {
            const text = String(row?.text || "").trim();
            const weight = Number.parseInt(row?.weight || "0", 10) || 0;
            const slot = Number.parseInt(row?.slot || index + 1, 10);

            if (!text && weight <= 0) {
              return null;
            }

            return {
              slot: Number.isInteger(slot) && slot > 0 ? slot : index + 1,
              text,
              weight
            };
          })
          .filter(Boolean)
          .slice(0, DECISION_TOOL_ROW_COUNT)
      : [];

  const pros = cleanRows(context.pros);
  const cons = cleanRows(context.cons);
  const totalPros = Number.parseInt(context.summary?.totalPros || "0", 10) || 0;
  const totalCons = Number.parseInt(context.summary?.totalCons || "0", 10) || 0;
  const percent = Number.parseInt(context.summary?.percent || "0", 10) || 0;
  const message = String(context.summary?.message || "").trim();
  const topObjection = String(context.summary?.topObjection || "").trim();
  const nextStep = String(context.summary?.nextStep || "").trim();

  if (!pros.length && !cons.length && totalPros <= 0 && totalCons <= 0) {
    return null;
  }

  const signature = JSON.stringify({
    pros: pros.map(row => ({ slot: row.slot, text: row.text, weight: row.weight })),
    cons: cons.map(row => ({ slot: row.slot, text: row.text, weight: row.weight })),
    summary: {
      totalPros,
      totalCons,
      percent,
      message,
      topObjection,
      nextStep
    }
  });

  return {
    ownerUserId: String(context.ownerUserId || "").trim(),
    activatedAt: String(context.activatedAt || "").trim(),
    pros,
    cons,
    summary: {
      totalPros,
      totalCons,
      percent,
      message: message || "Sin lectura todavia.",
      topObjection: topObjection || "Sin objecion principal todavia.",
      nextStep: nextStep || "Sin siguiente paso todavia."
    },
    signature
  };
}

function getActiveCoachDecisionContext() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_DECISION_KEY);
    return raw ? buildCoachDecisionContext(JSON.parse(raw)) : null;
  } catch (error) {
    return null;
  }
}

function buildCoachDecisionReply(context = null) {
  const safeContext = buildCoachDecisionContext(context);

  if (!safeContext) {
    return "";
  }

  return [
    "Balance de decision listo para Coach.",
    `Compra a favor ${safeContext.summary.percent}%.`,
    `Objecion principal: ${safeContext.summary.topObjection}.`,
    `Siguiente paso: ${safeContext.summary.nextStep}`
  ].join(" ");
}

function renderActiveCoachDecisionContext(context = null) {
  const safeContext = context?.signature ? context : buildCoachDecisionContext(context);
  const isDirty = Boolean(safeContext?.isDirty);
  const hasContext = Boolean(safeContext?.signature);
  const defaultCopy =
    "Cuando veas clara la objecion real, pasale este balance al Coach para que te responda desde ahi.";
  const successCopy = hasContext
    ? `${safeContext.summary.message} Objecion: ${safeContext.summary.topObjection}.`
    : defaultCopy;
  const noteCopy = isDirty
    ? "Cambiaste el balance. Presiona actualizar para pasar esta nueva lectura al Coach."
    : successCopy;

  document.querySelectorAll("[data-decision-context-note]").forEach(node => {
    node.textContent = noteCopy;
    node.dataset.state = isDirty ? "warning" : hasContext ? "success" : "idle";
  });

  document.querySelectorAll("[data-decision-tool-submit-context]").forEach(button => {
    button.textContent = hasContext ? "Actualizar balance en Coach" : "Usar este balance con Coach";
  });
}

function setActiveCoachDecisionContext(context) {
  const next = buildCoachDecisionContext(context);

  if (next) {
    window.sessionStorage.setItem(COACH_ACTIVE_DECISION_KEY, JSON.stringify(next));
  } else {
    window.sessionStorage.removeItem(COACH_ACTIVE_DECISION_KEY);
  }

  renderActiveCoachDecisionContext(next);
}

function formatCoachDemoOutcomeLabel(value = "") {
  const labels = {
    venta: "Venta",
    follow_up: "Seguimiento",
    no_venta: "No venta",
    no_atendio: "No atendio"
  };

  return labels[String(value || "").trim()] || "Resultado";
}

function buildCoachDemoOutcomeContext(context = null) {
  if (!context || typeof context !== "object") {
    return null;
  }

  const resultType = String(context.resultType || "").trim();
  const saleAmount = Number(context.saleAmount);
  const products = Array.isArray(context.products)
    ? context.products.map(item => String(item || "").trim()).filter(Boolean).slice(0, 8)
    : [];
  const privateReason = String(context.privateReason || "").trim();
  const activeDemoStage = String(context.activeDemoStage || "").trim();
  const activeDemoStageLabel = String(context.activeDemoStageLabel || "").trim();
  const summary = String(context.summary || "").trim();

  if (!resultType && !saleAmount && !products.length && !privateReason && !summary) {
    return null;
  }

  return {
    id: String(context.id || "").trim(),
    ownerUserId: String(context.ownerUserId || "").trim(),
    resultType,
    saleAmount: Number.isFinite(saleAmount) ? Number(saleAmount.toFixed(2)) : 0,
    products,
    privateReason,
    activeDemoStage,
    activeDemoStageLabel,
    summary
  };
}

function getActiveCoachDemoOutcomeContext() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_DEMO_OUTCOME_KEY);
    return raw ? buildCoachDemoOutcomeContext(JSON.parse(raw)) : null;
  } catch (error) {
    return null;
  }
}

function renderActiveCoachDemoOutcomeContext(context = null) {
  const safeContext = context?.resultType ? context : buildCoachDemoOutcomeContext(context);
  const defaultCopy = "Cuando guardes el resultado, TEC tomará esta demostración desde ese estado real.";
  const noteCopy = safeContext
    ? `${formatCoachDemoOutcomeLabel(safeContext.resultType)} guardada${safeContext.saleAmount > 0 ? ` · ${formatMoney(
        safeContext.saleAmount
      )}` : ""}${safeContext.activeDemoStageLabel ? ` · ${safeContext.activeDemoStageLabel}` : ""}.`
    : defaultCopy;

  document.querySelectorAll("[data-demo-outcome-context-note]").forEach(node => {
    node.textContent = noteCopy;
    node.dataset.state = safeContext ? "success" : "idle";
  });
}

function setActiveCoachDemoOutcomeContext(context) {
  const next = buildCoachDemoOutcomeContext(context);

  if (next) {
    window.sessionStorage.setItem(COACH_ACTIVE_DEMO_OUTCOME_KEY, JSON.stringify(next));
  } else {
    window.sessionStorage.removeItem(COACH_ACTIVE_DEMO_OUTCOME_KEY);
  }

  renderActiveCoachDemoOutcomeContext(next);
}

function renderCoachDemoOutcomeWorkspace(payload = null) {
  const personalSummary = payload?.personalSummary || {};
  const teamSummary = payload?.teamSummary || {};
  const outcomes = Array.isArray(payload?.outcomes) ? payload.outcomes : [];
  const teamOutcomes = Array.isArray(payload?.teamOutcomes) ? payload.teamOutcomes : [];

  document.querySelectorAll("[data-demo-outcome-personal-total]").forEach(node => {
    node.textContent = String(personalSummary.totalResults || 0);
  });
  document.querySelectorAll("[data-demo-outcome-personal-sales]").forEach(node => {
    node.textContent = String(personalSummary.salesCount || 0);
  });
  document.querySelectorAll("[data-demo-outcome-personal-amount]").forEach(node => {
    node.textContent = formatMoney(personalSummary.soldAmount || 0);
  });
  document.querySelectorAll("[data-demo-outcome-team-total]").forEach(node => {
    node.textContent = String(teamSummary.totalResults || 0);
  });
  document.querySelectorAll("[data-demo-outcome-team-sales]").forEach(node => {
    node.textContent = String(teamSummary.salesCount || 0);
  });
  document.querySelectorAll("[data-demo-outcome-team-amount]").forEach(node => {
    node.textContent = formatMoney(teamSummary.soldAmount || 0);
  });

  const personalList = document.querySelector("[data-demo-outcome-list]");
  const personalNote = document.querySelector("[data-demo-outcome-list-note]");

  if (personalList) {
    if (!outcomes.length) {
      personalList.innerHTML = '<div class="team-seat-empty">Todavia no has reportado resultados en esta cuenta.</div>';
    } else {
      personalList.innerHTML = outcomes
        .map(
          outcome => `
            <article class="demo-outcome-item">
              <div class="demo-outcome-head">
                <div>
                  <strong>${escapeHtml(outcome.resultLabel || "Resultado")}</strong>
                  <span>${escapeHtml(
                    outcome.activeDemoStageLabel || outcome.activeDemoStage || "Sin paso reportado"
                  )}</span>
                </div>
                <span class="demo-outcome-pill" data-state="${escapeHtml(outcome.resultType || "follow_up")}">
                  ${escapeHtml(outcome.saleAmount > 0 ? formatMoney(outcome.saleAmount) : outcome.resultLabel || "Resultado")}
                </span>
              </div>
              <p>${escapeHtml(outcome.summary || "Sin resumen.")}</p>
              <div class="demo-outcome-meta">
                <span>${escapeHtml(formatDateTimeShort(outcome.createdAt))}</span>
                <span>${escapeHtml(
                  Array.isArray(outcome.products) && outcome.products.length
                    ? outcome.products.join(", ")
                    : "Sin producto reportado"
                )}</span>
              </div>
            </article>
          `
        )
        .join("");
    }
  }

  if (personalNote) {
    personalNote.textContent = outcomes.length
      ? "Estos son tus resultados mas recientes dentro de esta cuenta."
      : "Aqui apareceran tus resultados mas recientes.";
  }

  document.querySelectorAll("[data-team-outcome-total]").forEach(node => {
    node.textContent = String(teamSummary.totalResults || 0);
  });
  document.querySelectorAll("[data-team-outcome-sales]").forEach(node => {
    node.textContent = String(teamSummary.salesCount || 0);
  });
  document.querySelectorAll("[data-team-outcome-followups]").forEach(node => {
    node.textContent = String(teamSummary.followUpCount || 0);
  });
  document.querySelectorAll("[data-team-outcome-amount]").forEach(node => {
    node.textContent = formatMoney(teamSummary.soldAmount || 0);
  });

  const teamList = document.querySelector("[data-team-outcome-list]");
  const teamNote = document.querySelector("[data-team-outcome-note]");

  if (teamList) {
    if (!teamOutcomes.length) {
      teamList.innerHTML = '<div class="team-seat-empty">Todavia no hay resultados guardados en este equipo.</div>';
    } else {
      teamList.innerHTML = teamOutcomes
        .map(
          outcome => `
            <article class="demo-outcome-item">
              <div class="demo-outcome-head">
                <div>
                  <strong>${escapeHtml(outcome.generatedByName || "Equipo")}</strong>
                  <span>${escapeHtml(outcome.resultLabel || "Resultado")}</span>
                </div>
                <span class="demo-outcome-pill" data-state="${escapeHtml(outcome.resultType || "follow_up")}">
                  ${escapeHtml(outcome.saleAmount > 0 ? formatMoney(outcome.saleAmount) : outcome.resultLabel || "Resultado")}
                </span>
              </div>
              <p>${escapeHtml(outcome.summary || "Sin resumen.")}</p>
              <div class="demo-outcome-meta">
                <span>${escapeHtml(formatDateTimeShort(outcome.createdAt))}</span>
                <span>${escapeHtml(
                  Array.isArray(outcome.products) && outcome.products.length
                    ? outcome.products.join(", ")
                    : "Sin producto reportado"
                )}</span>
              </div>
            </article>
          `
        )
        .join("");
    }
  }

  if (teamNote) {
    teamNote.textContent = teamOutcomes.length
      ? "Estos son los resultados mas recientes del equipo."
      : "Los resultados recientes del equipo apareceran aqui.";
  }
}

function initCoachDemoOutcomeWorkspace(user = null) {
  const form = document.querySelector("[data-demo-outcome-form]");
  const feedbackNode = document.querySelector("[data-demo-outcome-feedback]");
  const saveButton = document.querySelector("[data-demo-outcome-save]");
  const typeSelect = document.querySelector("[data-demo-outcome-type]");
  const amountField = document.querySelector("[data-demo-outcome-amount-field]");
  const amountInput = document.querySelector("[data-demo-outcome-amount]");

  if (!form || !typeSelect) {
    return;
  }

  const syncTypeUi = () => {
    const isSale = typeSelect.value === "venta";
    if (amountField) {
      amountField.hidden = !isSale;
    }
    if (!isSale && amountInput) {
      amountInput.value = "";
    }
  };

  const loadOutcomes = async () => {
    const data = await apiRequest("/api/coach/demo-outcomes");
    renderCoachDemoOutcomeWorkspace(data);
  };

  typeSelect.addEventListener("change", () => {
    form.dataset.closeOutcomeChosen = "true";
    syncTypeUi();
  });
  form.addEventListener("reset", () => {
    delete form.dataset.closeOutcomeChosen;
    queueMicrotask(syncTypeUi);
  });
  syncTypeUi();

  const collectOutcome = () => {
    const data = new FormData(form);
    const stage = getCoachDemoStageMeta(getCoachDemoStageId());
    return { visitId: form.dataset.tecVisitId || getTecVisitId(), resultType: data.get("resultType"), saleAmount: data.get("saleAmount"),
      products: String(data.get("products") || "").split(/[\n,;]+/g).map(item => item.trim()).filter(Boolean),
      privateReason: data.get("privateReason"), activeWorkspace: window.sessionStorage.getItem(COACH_WORKSPACE_TAB_KEY) || "cierre",
      activeDemoStage: stage.id, activeDemoStageLabel: stage.label,
      activeHealthSurveyId: getActiveCoachHealthSurveyContext()?.id || "",
      activeProgram414SheetId: getActiveCoachProgram414Context()?.sheetId || "",
      activeProgram414ReferralIndex: Number.isInteger(getActiveCoachProgram414Context()?.referralIndex)
        ? getActiveCoachProgram414Context().referralIndex : "",
      activeCrmRecordId: getActiveCoachCrmContext()?.id || "", activeOrderCalcContext: getActiveCoachOrderCalcContext() || null,
      activeDecisionContext: getActiveCoachDecisionContext() || null, recentCoachEvents: getCoachDemoEvents() };
  };
  const offlineForm = attachTecOfflineForm(form, { user, kind: "demo-outcome", collect: collectOutcome,
    contextFields: ["visitId", "activeWorkspace", "activeDemoStage", "activeDemoStageLabel", "activeHealthSurveyId", "activeProgram414SheetId",
      "activeProgram414ReferralIndex", "activeCrmRecordId", "activeOrderCalcContext", "activeDecisionContext", "recentCoachEvents"],
    onRestore: syncTypeUi, onSynced: async (data, body) => {
      if (body.visitId === form.dataset.tecVisitId && !offlineForm.hasDraft() && !form.elements.namedItem("privateReason")?.value &&
          !form.elements.namedItem("products")?.value &&
          String(getActiveCoachCrmContext()?.id || "") === String(body.activeCrmRecordId || "")) {
        setActiveCoachDemoOutcomeContext(data.activeDemoOutcomeContext || null);
      }
      await loadOutcomes().catch(() => null);
    }
  });

  form.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(feedbackNode);
    setButtonLoading(saveButton, true, "Guardando...");

    try {
      const payload = collectOutcome();
      if (payload.resultType === "venta" && (!Number.isFinite(Number(payload.saleAmount)) || Number(payload.saleAmount) <= 0)) {
        throw new Error("Pon una cantidad de venta mayor que cero.");
      }
      if (payload.resultType !== "venta" && !String(payload.privateReason || "").trim() && !payload.products.length) {
        throw new Error("Agrega una nota corta para recordar cómo terminó la visita.");
      }
      const data = await offlineForm.submit();
      if (!data.preserveDraft) { form.reset(); syncTypeUi(); }
      setMessage(feedbackNode, "Resultado guardado en este dispositivo. Revisa abajo cuándo queda confirmado por el servidor.", "success");
      // «Mi día» pregunta qué sigue: otra cita, llamar, prospectar o terminar.
      window.dispatchEvent(new CustomEvent("coach:demo-outcome-saved", { detail: { resultType: payload.resultType } }));
    } catch (error) {
      setMessage(feedbackNode, error.message, "error");
    } finally {
      setButtonLoading(saveButton, false);
    }
  });

  loadOutcomes().catch(() => null);
}

function formatProgram414StatusLabel(status = "") {
  const safeStatus = String(status || "").trim();
  const labels = {
    seleccionado: "Lista para marcar",
    cita_lograda: "Cita lograda",
    no_contesto: "No contesto",
    llamar_despues: "Llamar despues",
    no_quiso: "No quiso"
  };

  return labels[safeStatus] || "Sin mover";
}

function formatProgram414HostStatusLabel(status = "") {
  const safeStatus = String(status || "").trim();
  const labels = {
    abierto: "Abierto",
    en_progreso: "En progreso",
    cumplido: "Cumplido",
    regalo_entregado: "Regalo entregado",
    vencido: "Vencido"
  };

  return labels[safeStatus] || "Abierto";
}

function buildCoachProgram414Context(sheet = null, referralIndex = -1) {
  if (!sheet?.id || !Array.isArray(sheet.referrals) || referralIndex < 0 || !sheet.referrals[referralIndex]) {
    return null;
  }

  return {
    sheetId: sheet.id,
    ownerUserId: sheet.ownerUserId || "",
    hostName: sheet.hostName || "",
    hostPhone: sheet.hostPhone || "",
    giftSelected: sheet.giftSelected || "",
    representativeName: sheet.representativeName || "",
    representativePhone: sheet.representativePhone || "",
    startWindow: sheet.startWindow || "",
    summary: sheet.summary || "",
    referralIndex,
    referral: sheet.referrals[referralIndex]
  };
}

function getActiveCoachProgram414Context() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_PROGRAM_414_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch (error) {
    return null;
  }
}

function setActiveCoachProgram414Context(context) {
  if (!context?.sheetId) {
    window.sessionStorage.removeItem(COACH_ACTIVE_PROGRAM_414_KEY);
    window.dispatchEvent(new CustomEvent("coach:visit-change"));
    return;
  }

  window.sessionStorage.setItem(COACH_ACTIVE_PROGRAM_414_KEY, JSON.stringify(context));
  window.dispatchEvent(new CustomEvent("coach:visit-change"));
}

function buildCoachProgram414Reply(context = null) {
  if (!context?.referral?.fullName) {
    return "";
  }

  const hostScript = context.referral?.scripts?.hostScript || "";
  const repScript = context.referral?.scripts?.repScript || "";
  const focus = context.referral?.scripts?.focus || "Cierra cita, no producto.";
  const statusCopy = formatProgram414StatusLabel(context.referral?.instantCallStatus || "seleccionado");
  return [
    `Cita instantanea lista con ${context.referral.fullName}.`,
    hostScript ? `Anfitrion dice: "${hostScript}"` : "",
    repScript ? `Tu dices: "${repScript}"` : "",
    `Estado actual: ${statusCopy}. ${focus}`
  ]
    .filter(Boolean)
    .join(" ");
}

function getActiveCoachHealthSurveyContext() {
  try {
    const raw = window.sessionStorage.getItem(COACH_ACTIVE_HEALTH_SURVEY_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch (error) {
    return null;
  }
}

function renderActiveHealthSurveyContext(context) {
  const safeContext = context || {};
  const closeCopy = safeContext.salesAnalysis?.recommendedClose
    ? `Cierre recomendado: ${safeContext.salesAnalysis.recommendedClose}. Producto: ${safeContext.salesAnalysis.recommendedProduct || "sin producto"}.`
    : "Abre una encuesta de salud para recibir una lectura mas precisa.";
  const anchorCopy = safeContext.salesAnalysis?.objectionAnchor || "La clave principal de cierre aparecera aqui.";

  document.querySelectorAll("[data-coach-health-survey-name]").forEach(node => {
    node.textContent = safeContext.fullName
      ? `${safeContext.fullName}${safeContext.phone ? ` · ${formatLeadPhone(safeContext.phone)}` : ""}`
      : "Selecciona una casa activa.";
  });

  document.querySelectorAll("[data-coach-health-survey-close]").forEach(node => {
    node.textContent = closeCopy;
  });

  document.querySelectorAll("[data-coach-health-survey-anchor]").forEach(node => {
    node.textContent = anchorCopy;
  });
}

function setActiveCoachHealthSurveyContext(context) {
  const next = context?.id ? context : null;

  if (next) {
    window.sessionStorage.setItem(COACH_ACTIVE_HEALTH_SURVEY_KEY, JSON.stringify(next));
  } else {
    window.sessionStorage.removeItem(COACH_ACTIVE_HEALTH_SURVEY_KEY);
  }

  renderActiveHealthSurveyContext(next);
  window.dispatchEvent(new CustomEvent("coach:visit-change"));

  const orderCalcRoot = document.querySelector("[data-order-calc]");
  if (orderCalcRoot?.dataset.orderCalcSyncReady === "true" && typeof orderCalcRoot.syncProductsFromSurvey === "function") {
    orderCalcRoot.syncProductsFromSurvey(next);
  }
}

function initFaq() {
  document.querySelectorAll(".faq-card").forEach(card => {
    const trigger = card.querySelector(".faq-trigger");

    if (!trigger) {
      return;
    }

    trigger.addEventListener("click", () => {
      card.classList.toggle("is-open");
    });
  });
}

async function initPlanPage() {
  const planPage = document.querySelector("[data-coach-plan-page]");

  if (!planPage) {
    return;
  }

  const compactPlans = window.matchMedia?.("(max-width: 800px)");
  function showPlanBenefits() {
    planPage.querySelectorAll(".plan-benefits").forEach(details => { details.open = !compactPlans?.matches; });
  }
  showPlanBenefits();
  compactPlans?.addEventListener?.("change", showPlanBenefits);
  const signupSection = document.querySelector("[data-signup-section]");
  const memberSection = document.querySelector("[data-member-section]");
  const activeSection = document.querySelector("[data-active-section]");
  const signupForm = document.querySelector("[data-signup-checkout-form]");
  const signupMessage = signupForm?.querySelector(".form-result");
  const signupUx = window.TecSignupUx?.init(signupForm);
  let signupSubmitting = false;
  const startCheckoutButton = document.querySelector("[data-start-checkout]");
  const portalButton = document.querySelector("[data-open-billing-portal]");
  const planInput = document.querySelector("[data-plan-input]");
  const signupSubmitLabel = document.querySelector("[data-plan-submit-label]");
  const selectedPlanName = document.querySelector("[data-selected-plan-name]");
  const selectedPlanCopy = document.querySelector("[data-selected-plan-copy]");
  const memberPlanCopy = document.querySelector("[data-member-plan-copy]");
  const memberPlanLabel = document.querySelector("[data-member-plan-label]");
  const planCards = document.querySelectorAll("[data-plan-card]");
  const planSelectButtons = document.querySelectorAll("[data-plan-select]");

  planSelectButtons.forEach(button => {
    if (!button.dataset.defaultLabel) {
      button.dataset.defaultLabel = button.textContent;
    }
  });

  const me = await fetchViewer();
  const user = me.user || null;
  updateAuthTargets(user);
  let selectedPlan = "monthly";
  // Básico y Distribuidor aparecen solo cuando ya tienen precio en Stripe.
  Promise.resolve(globalThis.fetch?.("/api/coach/planes-disponibles", { credentials: "same-origin" }))
    .then(response => response?.ok ? response.json() : null).then(data => {
    const available = Array.isArray(data?.plans) ? data.plans : [];
    document.querySelectorAll("[data-plan-optional]").forEach(card => { card.hidden = !available.includes(card.dataset.plan); });
  }).catch(() => {});

  function getPlanConfig(plan) {
    return COACH_PLAN_CONFIG[plan] || COACH_PLAN_CONFIG.monthly;
  }

  function syncPlanUi() {
    const selectedConfig = getPlanConfig(selectedPlan);

    if (planInput) {
      planInput.value = selectedPlan;
    }

    if (selectedPlanName) {
      selectedPlanName.textContent = selectedConfig.name;
    }

    if (selectedPlanCopy) {
      selectedPlanCopy.textContent = selectedConfig.copy;
    }

    if (signupSubmitLabel) {
      signupSubmitLabel.textContent = selectedConfig.signupLabel;
    }

    if (memberPlanCopy) {
      memberPlanCopy.textContent = selectedConfig.memberCopy;
    }

    if (memberPlanLabel) {
      memberPlanLabel.textContent = selectedConfig.memberLabel;
    }

    planCards.forEach(card => {
      card.classList.toggle("is-selected", card.dataset.plan === selectedPlan);
    });

    planSelectButtons.forEach(button => {
      button.disabled = false;
      button.textContent = button.dataset.defaultLabel || button.textContent;
    });
  }

  planSelectButtons.forEach(button => {
    button.addEventListener("click", () => {
      const plan = button.dataset.planSelect || "monthly";

      selectedPlan = plan;
      syncPlanUi();
      signupSection?.scrollIntoView({ behavior: "smooth", block: "start" });
    });
  });

  if (me.authenticated && hasCoachAccess(user)) {
    signupSection?.setAttribute("hidden", "hidden");
    memberSection?.setAttribute("hidden", "hidden");
    activeSection?.removeAttribute("hidden");
  } else if (me.authenticated) {
    signupSection?.setAttribute("hidden", "hidden");
    activeSection?.setAttribute("hidden", "hidden");
    memberSection?.removeAttribute("hidden");
  } else {
    memberSection?.setAttribute("hidden", "hidden");
    activeSection?.setAttribute("hidden", "hidden");
    signupSection?.removeAttribute("hidden");
  }

  syncPlanUi();

  signupForm?.addEventListener("submit", async event => {
    event.preventDefault();
    if (signupSubmitting || (signupUx && !signupUx.validate())) return;
    clearMessage(signupMessage);
    signupSubmitting = true;
    signupForm.setAttribute("aria-busy", "true");
    planSelectButtons.forEach(button => { button.disabled = true; });

    const submitButton = signupForm.querySelector('button[type="submit"]');
    const formData = new FormData(signupForm);

    setButtonLoading(submitButton, true, "Abriendo pago...");

    try {
      const data = await apiRequest("/api/coach/signup-checkout", {
        method: "POST",
        body: {
          name: formData.get("name"),
          email: formData.get("email"),
          password: formData.get("password"),
          plan: formData.get("plan")
        }
      });

      window.location.href = data.url;
    } catch (error) {
      setMessage(signupMessage, signupUx ? signupUx.serverError(error) : "No pudimos continuar. Revisa tus datos o intenta iniciar sesión si ya creaste tu cuenta.", "error");
      setButtonLoading(submitButton, false);
    } finally {
      signupSubmitting = false;
      signupForm.setAttribute("aria-busy", "false");
      planSelectButtons.forEach(button => { button.disabled = false; });
    }
  });
  signupUx?.setReady();

  startCheckoutButton?.addEventListener("click", async event => {
    event.preventDefault();
    const messageBox = memberSection?.querySelector(".form-result");
    clearMessage(messageBox);
    setButtonLoading(startCheckoutButton, true, "Abriendo pago...");

    try {
      const data = await apiRequest("/api/coach/create-checkout-session", {
        method: "POST",
        body: {
          plan: selectedPlan
        }
      });

      window.location.href = data.url;
    } catch (error) {
      setMessage(messageBox, error.message, "error");
      setButtonLoading(startCheckoutButton, false);
    }
  });

  portalButton?.addEventListener("click", async event => {
    event.preventDefault();
    const messageBox = activeSection?.querySelector(".form-result");
    clearMessage(messageBox);
    setButtonLoading(portalButton, true, "Abriendo portal...");

    try {
      const data = await apiRequest("/api/coach/create-portal-session", {
        method: "POST"
      });

      window.location.href = data.url;
    } catch (error) {
      setMessage(messageBox, error.message, "error");
      setButtonLoading(portalButton, false);
    }
  });
}

async function initLoginPage() {
  const loginPage = document.querySelector("[data-coach-login-page]");

  if (!loginPage) {
    return;
  }

  const loginForm = document.querySelector("[data-login-form]");
  const loginMessage = loginForm?.querySelector(".form-result");
  const infoBanner = document.querySelector("[data-login-banner]");
  loginForm?.addEventListener("submit", async event => {
    event.preventDefault();
    clearMessage(loginMessage);

    const submitButton = loginForm.querySelector('button[type="submit"]');
    const formData = new FormData(loginForm);

    setButtonLoading(submitButton, true, "Entrando...");

    try {
      const data = await apiRequest("/api/coach/login", {
        method: "POST",
        body: {
          email: formData.get("email"),
          password: formData.get("password")
        }
      });

      await cacheTecViewer({ authenticated: true, ...data });

      if (hasCoachAccess(data.user)) {
        window.location.href = getCoachHomePath(data.user);
        return;
      }

      window.location.href = "/coach/planes/";
    } catch (error) {
      setMessage(loginMessage, error.message, "error");
      setButtonLoading(submitButton, false);
    }
  });
  const submit = loginForm?.querySelector('button[type="submit"]');
  if (submit) submit.disabled = false;
  const me = await apiRequest("/api/coach/me", { timeoutMs: 6000 }).catch(() => ({}));

  if (me.authenticated && hasCoachAccess(me.user)) {
    setMessage(
      infoBanner,
      "Tu cuenta ya esta activa. Puedes entrar directo al Coach privado.",
      "success"
    );
  } else if (me.authenticated) {
    setMessage(
      infoBanner,
      "Tu cuenta ya existe. Solo falta activar o retomar tu suscripcion.",
      "info"
    );
  }


}

function formatCoachDemoRecordingTime(totalSeconds = 0) {
  const safeSeconds = Math.max(0, Math.floor(Number(totalSeconds || 0)));
  const hours = Math.floor(safeSeconds / 3600);
  const minutes = Math.floor((safeSeconds % 3600) / 60);
  const seconds = safeSeconds % 60;
  return hours > 0
    ? `${String(hours).padStart(2, "0")}:${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`
    : `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}

function formatCoachDemoAnalysisDate(value = "") {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "Fecha pendiente";
  }
  return new Intl.DateTimeFormat("es-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
    hour: "numeric",
    minute: "2-digit"
  }).format(date);
}

function getCoachDemoRecorderMimeType() {
  const candidates = ["audio/webm;codecs=opus", "audio/mp4", "audio/webm"];
  return candidates.find(type => window.MediaRecorder?.isTypeSupported?.(type)) || "";
}

function renderCoachDemoReport(root, analysis = null) {
  if (!root || !analysis?.report) {
    if (root) {
      root.hidden = true;
      root.innerHTML = "";
    }
    return;
  }

  const report = analysis.report || {};
  const brief = analysis.brief || { summary: report.summary, partial: Boolean(report.partial || report.recordingGaps?.length) };
  const automatic = renderDemoAutoCloseReceipt(analysis.autoCloseReceipt);
  const scores = report.scores || {};
  const scoreItems = [
    ["Conexion", scores.conexion],
    ["Descubre", scores.descubrimiento],
    ["Presenta", scores.presentacion],
    ["Objeciones", scores.objeciones],
    ["Cierre", scores.cierre]
  ].filter(([, score]) => Number.isFinite(score));
  const renderSimpleList = items =>
    Array.isArray(items) && items.length
      ? `<ul>${items.map(item => `<li>${escapeHtml(item)}</li>`).join("")}</ul>`
      : '<p class="mini-note">No se detectaron puntos suficientes en esta parte.</p>';
  const strengths = Array.isArray(report.strengths) ? report.strengths : [];
  const improvements = Array.isArray(report.improvements) ? report.improvements : [];
  const objections = Array.isArray(report.objections) ? report.objections : [];
  const moments = Array.isArray(report.keyMoments) ? report.keyMoments : [];

  root.hidden = false;
  root.innerHTML = `
    <div class="coach-demo-report-header">
      <div>
        <div class="eyebrow">Resumen de la visita</div>
        <h4>${escapeHtml(report.title || "Demostración")}</h4>
        <p>${escapeHtml(analysis.knownOutcome && analysis.knownOutcome !== "unknown" ? analysis.knownOutcomeLabel : "Resultado por confirmar")}</p>
      </div>
    </div>
    ${brief.partial ? '<p class="coach-demo-partial">Resumen parcial · Faltan tramos de audio.</p>' : ""}
    ${automatic}
    ${!brief.summary && !brief.strength && !brief.nextStep ? '<p class="mini-note">La grabación no aporta suficiente información para un resumen.</p>' : ""}
    <dl class="coach-demo-brief">
      ${[["Qué pasó", brief.summary], ["Qué funcionó", brief.strength], ["Próximo paso", brief.nextStep]]
        .filter(([, value]) => value)
        .map(([label, value]) => `<div><dt>${label}</dt><dd>${escapeHtml(value)}</dd></div>`).join("")}
    </dl>
    ${analysis.closeAvailable ? '<section data-demo-close-root></section>' : ""}
    <details class="coach-demo-transcript">
      <summary>Ver análisis completo</summary>
      <div class="coach-demo-report-header">
      <div>
        <div class="eyebrow">Evaluación de la visita</div>
        <p>${escapeHtml(report.summary || "")}</p>
      </div>
      ${Number.isFinite(report.overallScore) ? `<span class="coach-demo-score-pill">${Math.max(0, Math.min(100, report.overallScore))}/100</span>` : ""}
    </div>
    <div class="coach-demo-score-grid">
      ${scoreItems
        .map(
          ([label, score]) => `
            <div>
              <span>${escapeHtml(label)}</span>
              <strong>${Math.max(0, Math.min(100, Number(score || 0)))}</strong>
            </div>`
        )
        .join("")}
    </div>
    <div class="coach-demo-report-columns">
      <section class="coach-demo-report-section">
        <h5>Lo que hiciste bien</h5>
        ${
          strengths.length
            ? `<ul>${strengths
                .map(
                  item =>
                    `<li><strong>${escapeHtml(item.title || "Fortaleza")}</strong><br>${escapeHtml(
                      item.evidence || ""
                    )}<br><small>${escapeHtml(item.whyItMatters || "")}</small></li>`
                )
                .join("")}</ul>`
            : renderSimpleList([])
        }
      </section>
      <section class="coach-demo-report-section">
        <h5>Oportunidades de mejora</h5>
        ${
          improvements.length
            ? `<ul>${improvements
                .map(
                  item =>
                    `<li><strong>${escapeHtml(item.title || "Oportunidad")}</strong><br>${escapeHtml(
                      item.evidence || ""
                    )}<br><small>${escapeHtml(item.recommendation || "")}</small></li>`
                )
                .join("")}</ul>`
            : renderSimpleList([])
        }
      </section>
      <section class="coach-demo-report-section">
        <h5>Objeciones detectadas</h5>
        ${
          objections.length
            ? `<ul>${objections
                .map(
                  item =>
                    `<li><strong>${escapeHtml(item.objection || "Objecion")}</strong><br>${escapeHtml(
                      item.responseAssessment || ""
                    )}<br><small>Sugerencia: ${escapeHtml(item.suggestedResponse || "")}</small></li>`
                )
                .join("")}</ul>`
            : renderSimpleList([])
        }
      </section>
      <section class="coach-demo-report-section">
        <h5>Momentos importantes</h5>
        ${
          moments.length
            ? `<ol>${moments
                .map(
                  item =>
                    `<li><strong>Minuto ${Math.max(0, Number(item.approxMinute || 0))}: ${escapeHtml(
                      item.label || "Momento"
                    )}</strong><br>${escapeHtml(item.detail || "")}</li>`
                )
                .join("")}</ol>`
            : renderSimpleList([])
        }
      </section>
      <section class="coach-demo-report-section">
        <h5>Razones probables del resultado</h5>
        ${renderSimpleList(report.probableReasons)}
      </section>
      <section class="coach-demo-report-section">
        <h5>Proximos pasos</h5>
        ${renderSimpleList(report.nextSteps)}
      </section>
      <section class="coach-demo-report-section coach-demo-report-section-wide">
        <h5>Practica recomendada</h5>
        <p>${escapeHtml(report.practiceScript || "")}</p>
      </section>
    </div>
      <p class="mini-note">${escapeHtml(
        report.disclaimer || "El análisis se basa en la transcripción de la visita."
      )}</p>
    </details>
    ${analysis.transcript ? `<details class="coach-demo-transcript">
      <summary>Ver transcripción completa</summary>
      <pre>${escapeHtml(analysis.transcript)}</pre>
    </details>` : ""}
  `;
  const closeRoot=root.querySelector("[data-demo-close-root]");
  if (closeRoot) window.tecVisitClose?.mount(closeRoot,analysis.id);
  const openSurvey = root.querySelector("[data-demo-open-saved-survey]");
  openSurvey?.addEventListener("click", async () => {
    openSurvey.disabled = true;
    const status = root.querySelector("[data-demo-open-survey-status]");
    try {
      status.textContent = "";
      await document.querySelector("[data-health-survey-form]").openDemoSurvey(openSurvey.dataset.demoOpenSavedSurvey);
    } catch (error) { status.textContent = error.message || "No pude abrir la encuesta."; }
    finally { openSurvey.disabled = false; }
  });
  root.scrollIntoView({ behavior: "smooth", block: "start" });
}

function renderDemoAutoCloseReceipt(receipt) {
  if (!receipt) return "";
  const items = [];
  const links = [];
  // Whose house the demo was in, when TEC worked it out from the recording.
  const host = receipt.host;
  if (host?.name && host.source !== "ficha") {
    const how = ({ telefono: "su teléfono ya estaba en tu CRM", nombre: "su nombre ya estaba en tu CRM",
      cita: "tenía cita a esta hora en tu CRM", calendario: "tenía cita a esta hora en tu calendario",
      grabacion: host.created ? "cliente nuevo, lo agregué a tu CRM" : "lo escuché en la grabación" })[host.source] || "lo escuché en la grabación";
    items.push("Anfitrión: " + String(host.name).slice(0, 100) + " · " + how + ".");
  }
  const result = receipt.outcome;
  if (result?.type) items.push("Resultado de la visita: " + ({ venta: "venta" + (result.amount ? " por $" + result.amount : ""),
    follow_up: "quedó en seguimiento", no_venta: "no venta" })[result.type] + ".");
  const survey = receipt.survey;
  if (survey?.state === "saved") {
    items.push(survey.filled ? "Encuesta guardada · " + survey.filled + (survey.filled === 1 ? " campo completado." : " campos completados.") : "Encuesta disponible en TEC.");
    if (survey.conflicts) items.push("Se conservaron las respuestas que ya estaban en la encuesta.");
  } else if (survey) items.push(survey.state === "client" ? "Vincula al cliente con nombre y teléfono para guardar las respuestas de la encuesta." : "La encuesta requiere revisión.");
  const appointment = receipt.appointment;
  if (appointment?.state === "saved") {
    const date = new Intl.DateTimeFormat("es-US", { timeZone: appointment.timeZone, dateStyle: "medium", timeStyle: "short" }).format(new Date(appointment.start));
    items.push("Seguimiento guardado en Google Calendar · " + date);
    try {
      const url = new URL(appointment.htmlLink);
      if (url.protocol === "https:" && ["calendar.google.com", "www.google.com"].includes(url.host) && !url.username && !url.password && url.pathname.startsWith("/calendar/")) {
        links.push(["Abrir seguimiento", url.href]);
      }
    } catch {}
  } else if (appointment) {
    items.push(({ time: "Revisa la fecha y la hora del seguimiento.", busy: "El horario acordado está ocupado.",
      connection: "Revisa la conexión o el permiso de horarios libres en Google Calendar.", error: "Revisa Calendar para confirmar si se guardó el seguimiento." })[appointment.state] || "El seguimiento requiere una aclaración.");
  }
  // Instant appointments of the 4 en 14 (a referral accepted a demo during the visit).
  for (const item of Array.isArray(receipt.referralAppointments) ? receipt.referralAppointments : []) {
    const name = String(item?.name || "").slice(0, 120);
    if (item?.state === "saved") {
      let date = "";
      try { date = new Intl.DateTimeFormat("es-US", { timeZone: item.timeZone, dateStyle: "medium", timeStyle: "short" }).format(new Date(item.start)); } catch {}
      items.push("Cita instantánea con " + name + " guardada en Google Calendar" + (date ? " · " + date : "") + ".");
    } else if (item?.state !== "time") {
      items.push("Cita instantánea con " + name + ": " + ({ busy: "ese horario está ocupado en tu calendario.",
        connection: "revisa la conexión o el permiso de horarios libres en Google Calendar." })[item?.state] || "revisa Calendar para confirmar si se guardó.");
    }
  }
  const refs = receipt.referrals;
  if (refs?.saved) items.push(refs.saved + (refs.saved === 1 ? " referido guardado" : " referidos guardados") + " en " + refs.sheetTitle + ".");
  if (refs?.duplicates) items.push(refs.duplicates + (refs.duplicates === 1 ? " referido ya estaba en la hoja." : " referidos ya estaban en la hoja."));
  if (refs?.pending) items.push(({ host: "No supe en casa de quién fue la demo. Tu Coach te lo pregunta arriba del chat y guarda los referidos con tu respuesta.", connection: "Revisa la hoja del 4 en 14 en Mis conexiones.",
    error: "Revisa la hoja del 4 en 14 para confirmar qué se guardó." })[refs.state] || refs.pending + (refs.pending === 1 ? " referido por revisar." : " referidos por revisar."));
  if (/^[\w-]{20,120}$/.test(refs?.file || "")) links.push(["Abrir hoja del 4 en 14", "https://docs.google.com/spreadsheets/d/" + refs.file + "/edit"]);
  const products = String(receipt.productSummary || "").split("\n").filter(Boolean);
  const notes = Array.isArray(refs?.notesToReview) ? refs.notesToReview : [];
  // What the recording left in doubt: Jorge asks for it instead of saving a figure that may be wrong.
  const review = Array.isArray(receipt.review) ? receipt.review : [];
  const at = item => Number.isInteger(item.minute) ? " · minuto " + item.minute : "";
  const other = item => Array.isArray(item.heard) && item.heard.length && !item.heard.every(value => String(item.text || "").includes(value))
    ? " La otra lectura oyó " + item.heard.join(" o ") + "." : "";
  const describe = {
    price: item => "Precio de " + item.label + ": oí «" + item.text + "», pero pudo quedar cortado." + other(item),
    followUp: item => "Seguimiento «" + item.label + "»: no quedó clara la fecha o la hora.",
    referralAppointment: item => "Cita instantánea con " + item.label + (item.text ? " («" + item.text + "»)" : "") + ": " +
      String(item.reason || "no quedó clara la fecha o la hora.").replace(/^Fecha u hora: /, ""),
    referral: item => item.label ? "Referido " + item.label + ": el teléfono no quedó claro; no se guardó." : "Referido incompleto: «" + item.text + "».",
    survey: item => "Encuesta: oí «" + item.text + "», pero no estoy seguro." + other(item)
  };
  const asks = review.filter(item => item?.state === "preguntar" && describe[item.field]).map(item => describe[item.field](item) + at(item));
  const possible = review.filter(item => item?.state === "pendiente" && item.field === "note")
    .map(item => item.label + " · «" + item.text + "»");
  if (!items.length && !products.length && !notes.length && !asks.length && !possible.length) return "";
  return `<section class="coach-demo-report-section">
    ${items.length ? `<h5>Datos de la visita</h5><ul>${items.map(item => `<li>${escapeHtml(item)}</li>`).join("")}</ul>` : ""}
    ${survey?.state === "saved" && /^[a-f\d]{24}$/i.test(survey.id) ? `<button type="button" class="secondary-button" data-demo-open-saved-survey="${survey.id}">Editar encuesta</button><p class="mini-note" data-demo-open-survey-status aria-live="polite"></p>` : ""}
    ${links.map(([label, url]) => `<a class="secondary-button" target="_blank" rel="noopener noreferrer" href="${escapeHtml(url)}">${label}</a>`).join(" ")}
    ${products.length ? `<h5>Productos y precios comentados</h5><ul>${products.map(item => `<li>${escapeHtml(item)}</li>`).join("")}</ul>` : ""}
    ${notes.length ? `<h5>Notas de referidos por revisar</h5><ul>${notes.map(item => `<li><strong>${escapeHtml(item.name)}</strong> · ${escapeHtml(item.note)}</li>`).join("")}</ul>` : ""}
    ${asks.length ? `<h5>No lo guardé porque no quedó claro</h5><p class="mini-note">Tu Coach te lo pregunta arriba del chat. Contéstale con un audio y él lo guarda.</p><ul>${asks.map(item => `<li>${escapeHtml(item)}</li>`).join("")}</ul>` : ""}
    ${possible.length ? `<h5>Posibles notas que no se guardaron</h5><ul>${possible.map(item => `<li>${escapeHtml(item)}</li>`).join("")}</ul>` : ""}
  </section>`;
}

function initCoachDemoRecorder(closePilot = false, autoClosePilot = false) {
  const root = document.querySelector("[data-demo-recorder]");
  if (!root) {
    return;
  }

  const consent = root.querySelector("[data-demo-recorder-consent]");
  if (autoClosePilot) {
    // Two taps to record: open this panel and press the button, which carries the notice itself.
    const label = consent.parentElement.querySelector("span");
    if (label) label.textContent = "Todos aceptaron la grabación. El Coach guardará los datos claros de esta visita.";
    consent.parentElement.hidden = true;
  }
  const outcome = document.querySelector("[data-demo-recorder-outcome]");
  consent.checked = false;
  outcome.value = "unknown";
  const startButton = root.querySelector("[data-demo-recorder-start]");
  const stopButton = document.querySelector("[data-demo-recorder-stop]");
  const resumeButton = document.querySelector("[data-demo-recorder-resume]");
  const recorderState = document.querySelector("[data-demo-recorder-state]");
  const recordingDock = document.querySelector("[data-demo-recording-dock]");
  const timer = document.querySelector("[data-demo-recorder-timer]");
  const chunkStatus = document.querySelector("[data-demo-recorder-chunks]");
  const status = root.querySelector("[data-demo-recorder-status]");
  const analysisCenter = document.querySelector("[data-demo-analysis-center]");
  const currentReport = document.querySelector("[data-demo-analysis-current]");
  const list = document.querySelector("[data-demo-analysis-list]");
  const refreshButton = document.querySelector("[data-demo-analysis-refresh]");
  const analysisNotice = document.querySelector("[data-demo-analysis-notice]");
  const analysisNoticeTitle = document.querySelector("[data-demo-analysis-notice-title]");
  const analysisNoticeCopy = document.querySelector("[data-demo-analysis-notice-copy]");
  const analysisNoticeOpen = document.querySelector("[data-demo-analysis-notice-open]");
  const analysisNoticeClose = document.querySelector("[data-demo-analysis-notice-close]");
  const state = {
    recording: false,
    processing: false,
    rotating: false,
    rotationPromise: null,
    stream: null,
    recorder: null,
    segmentParts: [],
    segmentStartedAt: 0,
    segmentIndex: 0,
    sessionId: "",
    localSessionId: "",
    startedAt: 0,
    clockTimer: null,
    rotateTimer: null,
    stopResolver: null,
    uploadQueue: Promise.resolve(),
    uploadedChunks: 0,
    uploadErrors: [],
    wakeLock: null,
    releaseCaptureLock: null, segmentStopped: null, journal: null, storageFailure: false,
    captureMonitor: null, interruptionReason: "", capturePaused: false, pausePromise: null,
    resumeBusy: false, verifyingResume: false, pausedAt: 0, pausedMs: 0, recordingGaps: [],
    native: false
  };
  const SEGMENT_MS = 4 * 60 * 1000;
  // With the Mac transcribing, a demo may last three hours (45 pieces of four minutes).
  const MAX_MINUTES = autoClosePilot ? 180 : 90;
  const MAX_SEGMENTS = autoClosePilot ? 45 : 30;
  const MAX_RECORDING_MS = MAX_MINUTES * 60 * 1000;
  // Inside the TEC iPhone app the recording is native, so it continues with the
  // screen locked. Safari and older app versions keep the MediaRecorder path.
  const nativeRecorder = globalThis.window?.TecNativeDemoRecorder?.available === true ? window.TecNativeDemoRecorder : null;

  const setRecorderMessage = (message, type = "info") => setMessage(status, message, type);
  const audioFailure = error => window.TecPwaSafety.describeAudioFailure(error, navigator.onLine);
  const emergency = document.createElement("a");
  emergency.className = "secondary-button";
  emergency.hidden = true;
  emergency.textContent = "Descargar copia de emergencia antes de salir";
  root.append(emergency);
  const localRecovery = document.createElement("div");
  localRecovery.className = "tec-audio-recovery";
  localRecovery.dataset.tecAudioRecovery = "";
  analysisCenter?.append(localRecovery);

  const updateControls = () => {
    root.dataset.captureBusy = state.recording || state.processing ? "true" : "false";
    // While a demo is being recorded the microphone belongs to it: the Coach's voice message waits, text still works.
    const page = document.documentElement?.dataset, demoOn = state.recording ? "true" : "false";
    if (page && page.tecDemoRecording !== demoOn) {
      page.tecDemoRecording = demoOn;
      if (typeof CustomEvent === "function") window.dispatchEvent?.(new CustomEvent("tec:demo-recording", { detail: { recording: state.recording } }));
    }
    const launcher = document.querySelector("[data-demo-panel-toggle]");
    if (launcher) { launcher.hidden = state.recording || document.documentElement?.dataset?.coachPortalMode === "telemarketing"; launcher.disabled = state.processing; }
    if (state.recording && root.open) { root.close(); launcher?.setAttribute("aria-expanded", "false"); }
    startButton.disabled = state.recording || state.processing || (!consent.checked && !autoClosePilot) || !emergency.hidden;
    stopButton.disabled = !state.recording || state.processing;
    consent.disabled = state.recording || state.processing;
    outcome.disabled = state.processing;
    recordingDock.hidden = !state.recording;
    recordingDock.dataset.paused = state.capturePaused ? "true" : "false";
    if (resumeButton) { resumeButton.hidden = !state.capturePaused || !state.recording; resumeButton.disabled = state.resumeBusy || state.processing; }
    if (recorderState) recorderState.textContent = state.capturePaused ? "Grabación pausada" : state.verifyingResume ? "Verificando micrófono…" : "Grabando demostración";
  };

  const showAnalysisNotice = ({ title, copy, analysisId = "", reviewId = "", ready = false } = {}) => {
    analysisNotice.hidden = false;
    analysisNotice.dataset.analysisId = analysisId;
    analysisNotice.dataset.reviewId = reviewId;
    analysisNotice.dataset.state = ready || reviewId ? "ready" : "processing";
    analysisNoticeTitle.textContent = title || "Preparando tu analisis";
    analysisNoticeCopy.textContent = copy || "Puedes continuar con el cierre mientras terminamos.";
    analysisNoticeOpen.hidden = !reviewId && (!ready || !analysisId);
    analysisNoticeOpen.textContent = reviewId ? "Revisar audio" : "Ver resumen";
  };

  const showAudioReviewNotice = reviewId => showAnalysisNotice({
    title: "Hay poco diálogo para preparar el resumen",
    copy: "El audio está guardado en este dispositivo. Puedes escucharlo y volver a transcribirlo.",
    reviewId
  });

  const releaseWakeLock = async () => {
    if (state.wakeLock) {
      await state.wakeLock.release().catch(() => null);
      state.wakeLock = null;
    }
  };

  const stopMediaTracks = () => {
    state.captureMonitor?.dispose();
    state.captureMonitor = null;
    state.stream?.getTracks?.().forEach(track => track.stop());
    state.stream = null;
  };

  const attachCaptureMonitor = () => {
    state.captureMonitor?.dispose();
    state.captureMonitor = window.TecPwaSafety.watchAudioCapture({ stream: state.stream,
      onInterrupted: reason => pauseCapture(reason), onAvailable: () => resumeCapture(false) });
  };
  const pauseCapture = async reason => {
    if (!state.recording || state.processing || state.capturePaused) return;
    state.capturePaused = true;
    state.captureMonitor?.pause();
    state.pausedAt = Date.now();
    state.recordingGaps.push({ offsetSeconds: Math.round((state.pausedAt - state.startedAt) / 1000), durationSeconds: 0 });
    state.interruptionReason = "";
    state.verifyingResume = false;
    updateControls();
    setRecorderMessage(`${reason} La demo está PAUSADA. Al terminar el dictado intentaremos continuar; si no, toca Reanudar.`, "info");
    state.pausePromise = (async () => {
      await rotateSegment(true);
      state.interruptionReason = "";
      await saveTecOfflineRecording({ localId: state.localSessionId, status: "recording", recordingGaps: state.recordingGaps });
    })();
    try { await state.pausePromise; }
    catch (error) { state.storageFailure = true; setRecorderMessage("No pude proteger la pausa. Finaliza y descarga la copia de emergencia.", "error"); }
  };
  const resumeCapture = async (manual = true) => {
    if (!state.recording || !state.capturePaused || state.processing || state.resumeBusy || state.storageFailure) return;
    state.resumeBusy = true; updateControls();
    if (state.native) {
      try { applyNativeStatus(await nativeRecorder.resume()); }
      catch (error) { setRecorderMessage(`${error.message || "No pude recuperar el micrófono."} La demo sigue pausada; no se ha borrado.`, "error"); }
      finally { state.resumeBusy = false; updateControls(); }
      return;
    }
    try {
      await state.pausePromise;
      if (!state.recording || state.processing) return;
      if (state.segmentIndex >= MAX_SEGMENTS) throw new Error("Llegaste al límite de segmentos de esta demo. Finaliza para guardar el reporte.");
      if (manual) {
        const next = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 }, video: false });
        if (!state.recording || state.processing) { next.getTracks().forEach(track => track.stop()); return; }
        stopMediaTracks(); state.stream = next;
      }
      if (!state.stream?.getAudioTracks().some(track => track.readyState === "live" && !track.muted && track.enabled !== false)) throw new Error("El micrófono todavía está ocupado. Cierra el dictado y toca Reanudar.");
      const gapMs = Date.now() - state.pausedAt;
      state.recordingGaps[state.recordingGaps.length - 1].durationSeconds = Math.max(1, Math.round(gapMs / 1000));
      await saveTecOfflineRecording({ localId: state.localSessionId, recordingGaps: state.recordingGaps });
      if (!state.recording || state.processing) return;
      state.capturePaused = false; state.verifyingResume = true; state.interruptionReason = "";
      attachCaptureMonitor(); beginSegment();
      state.pausedMs += gapMs;
      setRecorderMessage("Comprobando que vuelva el audio de la misma demostración…", "info");
    } catch (error) {
      state.capturePaused = true;
      state.captureMonitor?.pause();
      setRecorderMessage(`${error.message || "No pude recuperar el micrófono."} La demo sigue pausada; no se ha borrado.`, "error");
    } finally { state.resumeBusy = false; updateControls(); }
  };

  const uploadSegment = async (blob, durationSeconds, index) => {
    // Already finalized locally by the stop handler, independently of network speed.
    const chunkKey = `${state.localSessionId}:${String(index).padStart(4, "0")}`;

    if (!state.sessionId || !navigator.onLine) {
      window.dispatchEvent(new CustomEvent("tec:offline-status"));
      return { offlineQueued: true, key: chunkKey };
    }

    let lastError = null;
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      try {
        await uploadTecStoredAudioChunk(state.sessionId, { blob, durationSeconds, index });
        chunkStatus.textContent = `${state.uploadedChunks} fragmento${state.uploadedChunks === 1 ? "" : "s"} protegido${
          state.uploadedChunks === 1 ? "" : "s"
        }`;
        return;
      } catch (error) {
        lastError = error;
        await saveTecOfflineRecording({ localId: state.localSessionId,
          lastError: String(error.message || "No pude subir un fragmento.").slice(0, 240),
          lastStatus: Number(error.status || 0), lastErrorName: error.name || "Error", failureStage: "transcription",
          lastAttemptAt: new Date().toISOString() }).catch(() => null);
        if (!navigator.onLine || error?.name === "TypeError" || [400, 401, 403, 404, 409, 413, 415, 422].includes(error?.status)) {
          break;
        }
        if (attempt < 3) {
          await new Promise(resolve => window.setTimeout(resolve, attempt * 1200));
        }
      }
    }
    throw lastError || new Error("No pude subir un fragmento.");
  };

  const startClock = () => {
    window.clearInterval(state.clockTimer);
    state.clockTimer = window.setInterval(() => {
      const elapsedMs = (state.capturePaused ? state.pausedAt : Date.now()) - state.startedAt - state.pausedMs;
      timer.textContent = formatCoachDemoRecordingTime(elapsedMs / 1000);
      if (elapsedMs >= MAX_RECORDING_MS) {
        finishRecording(true);
      }
    }, 1000);
  };

  const applyNativeStatus = status => {
    if (!state.native || !status || !state.recording) return;
    if (status.active && status.localId === state.localSessionId) {
      const wasPaused = state.capturePaused;
      state.capturePaused = status.phase === "paused";
      state.pausedAt = Number(status.pausedAt || 0) || state.pausedAt;
      state.pausedMs = Number(status.pausedMs || 0);
      if (Array.isArray(status.recordingGaps)) state.recordingGaps = status.recordingGaps;
      state.uploadedChunks = Number(status.protectedChunks || 0);
      state.verifyingResume = false;
      if (state.capturePaused && !wasPaused) {
        setRecorderMessage(`${status.reason || "El micrófono se interrumpió. La demo está en PAUSA."} TEC intentará continuar sola; si no, toca Reanudar.`, "info");
      } else if (!state.capturePaused && wasPaused) {
        setRecorderMessage("Grabación reanudada en la misma demostración. La pausa quedará señalada en el reporte.", "success");
      }
      const count = state.uploadedChunks;
      chunkStatus.textContent = count
        ? `${count} fragmento${count === 1 ? "" : "s"} protegido${count === 1 ? "" : "s"} en este iPhone${status.waitingForNetwork ? " · envío pendiente de conexión" : ""}`
        : "Grabando en este iPhone · puedes bloquear la pantalla";
      updateControls();
      return;
    }
    // The app ended it (90 minutes, segment limit or its own menu), or it is gone.
    if (!state.processing && (!status.active || status.localId !== state.localSessionId)) {
      finishRecording(Boolean(status.ended?.localId === state.localSessionId && status.ended.autoStopped));
    }
  };

  // The page can reload (or iOS can close it) while the app keeps recording.
  const reattachNativeRecording = async () => {
    if (!nativeRecorder || state.recording || state.processing) return;
    const status = await nativeRecorder.status().catch(() => null);
    const target = status?.active ? status : status?.ended;
    if (!target?.localId) return;
    const row = await tecOfflineGet("recordings", target.localId).catch(() => null);
    if (!row || row.consentConfirmed !== true || state.recording || state.processing) return;
    Object.assign(state, {
      native: true, recording: true, processing: false, localSessionId: target.localId,
      sessionId: target.serverSessionId || row.serverSessionId || "",
      startedAt: Number(target.startedAt) || Date.parse(row.startedAt) || Date.now(),
      segmentIndex: 0, uploadedChunks: Number(target.protectedChunks || 0), uploadErrors: [], storageFailure: false,
      interruptionReason: "", capturePaused: false, pausePromise: null, resumeBusy: false, verifyingResume: false,
      pausedAt: 0, pausedMs: Number(target.pausedMs || 0), recordingGaps: target.recordingGaps || [], uploadQueue: Promise.resolve()
    });
    tecActiveRecordingIds.add(target.localId);
    state.releaseCaptureLock = await holdTecRecordingLock(target.localId).catch(() => null);
    analysisNotice.hidden = true;
    startClock();
    updateControls();
    renderLocalRecovery().catch(() => null);
    if (status.active) {
      applyNativeStatus(status);
      setRecorderMessage("La grabación siguió activa en TEC mientras se recargaba la pantalla. Presiona Finalizar cuando termine la demostración.", "success");
    } else {
      finishRecording(Boolean(target.autoStopped));
    }
  };

  const beginSegment = () => {
    if (!state.recording || state.capturePaused || !state.stream) {
      return;
    }

    const mimeType = getCoachDemoRecorderMimeType();
    let recorder = null;
    try {
      recorder = new MediaRecorder(state.stream, {
        ...(mimeType ? { mimeType } : {}),
        audioBitsPerSecond: 32000
      });
    } catch (error) {
      recorder = new MediaRecorder(state.stream);
    }

    state.segmentParts = [];
    const segmentStartedAt = Date.now();
    const index = state.segmentIndex++;
    state.segmentStartedAt = segmentStartedAt;
    state.recorder = recorder;
    state.captureMonitor?.beginSegment();
    let segmentDone;
    state.segmentStopped = new Promise(resolve => { segmentDone = resolve; });
    const journal = window.TecPwaSafety.createAudioJournal({ localId: state.localSessionId, index,
      mimeType: recorder.mimeType || mimeType || "audio/webm", writePart: part => tecOfflinePut("audioChunks", part),
      finalize: finalizeTecAudioSegment, onProtected: duration => {
        chunkStatus.textContent = `Audio guardado hasta ${formatCoachDemoRecordingTime((segmentStartedAt - state.startedAt) / 1000 + duration)} en este dispositivo`;
      } });
    state.journal = journal;
    recorder.addEventListener("dataavailable", event => {
      state.captureMonitor?.data(event.data);
      if (state.verifyingResume && !state.capturePaused && event.data?.size >= 32) {
        state.verifyingResume = false; updateControls();
        setRecorderMessage(state.recordingGaps.length ? "Grabación reanudada en la misma demostración. La pausa quedará señalada en el reporte." : "Micrófono verificado. Grabando demostración.", "success");
      }
      if (event.data?.size) {
        state.segmentParts.push(event.data);
        journal.append(event.data, (Date.now() - segmentStartedAt) / 1000).catch(() => {
          setRecorderMessage("La memoria local está fallando. Voy a detener la grabación para proteger lo disponible.", "error");
          if (state.recording && !state.processing) finishRecording(false);
        });
      }
    });
    recorder.addEventListener("stop", async () => {
      const durationSeconds = Math.max(1, (Date.now() - segmentStartedAt) / 1000);
      try {
        const blob = await journal.finish(durationSeconds);
        if (blob?.size) {
          state.uploadedChunks++;
          await saveTecOfflineRecording({ localId: state.localSessionId, protectedChunks: state.uploadedChunks });
          if (blob.size < 32) {
            state.interruptionReason = "El micrófono no produjo audio utilizable. La grabación se detuvo; revisa los segmentos anteriores.";
            return;
          }
          state.uploadQueue = state.uploadQueue
            .then(() => uploadSegment(blob, durationSeconds, index))
            .catch(error => {
              state.uploadErrors.push(error);
              if (!state.interruptionReason) setRecorderMessage(
                "Un segmento sigue guardado en el dispositivo y pendiente de envío.", "info"
              );
            });
        }
      } catch (error) {
        state.storageFailure = true;
        const blob = journal.emergencyBlob();
        if (blob.size) {
          if (emergency.href) URL.revokeObjectURL(emergency.href);
          emergency.href = URL.createObjectURL(blob);
          emergency.download = `TEC-audio-emergencia-${index}.${blob.type.includes("mp4") ? "m4a" : "webm"}`;
          emergency.hidden = false;
        }
        setRecorderMessage("No se pudo guardar todo el audio. Descarga la copia de emergencia antes de cerrar esta página.", "error");
      } finally {
        segmentDone();
        if (state.recording && !state.rotating && !state.capturePaused) {
          pauseCapture("El navegador interrumpió el micrófono.");
        }
      }
    });
    recorder.addEventListener("error", () => state.captureMonitor?.error());
    recorder.start(1000);
    state.rotateTimer = window.setTimeout(() => rotateSegment(false), SEGMENT_MS);
  };

  const rotateSegment = async finalSegment => {
    if (state.rotating) {
      await state.rotationPromise;
      return;
    }
    if (!state.recorder || state.recorder.state === "inactive") {
      await state.segmentStopped;
      return;
    }

    state.rotating = true;
    state.rotationPromise = (async () => {
      window.clearTimeout(state.rotateTimer);
      state.recorder.stop();
      await state.segmentStopped;
      if (!finalSegment && state.recording && !state.capturePaused && !state.storageFailure && !state.interruptionReason && state.segmentIndex < MAX_SEGMENTS) {
        beginSegment();
      } else if (!finalSegment && (state.storageFailure || state.segmentIndex >= MAX_SEGMENTS)) {
        window.setTimeout(() => finishRecording(false), 0);
      } else if (!finalSegment && state.interruptionReason) {
        window.setTimeout(() => pauseCapture(state.interruptionReason), 0);
      }
    })();
    try {
      await state.rotationPromise;
    } finally {
      state.rotating = false;
      state.rotationPromise = null;
    }
  };

  const feedback = document.querySelector("[data-demo-analysis-feedback]");
  let requestedAnalysis = null;
  const loadAnalysis = async id => {
    const request = { id };
    requestedAnalysis = request;
    if (feedback) feedback.textContent = "Abriendo tu resumen…";
    try {
      const data = await apiRequest(`/api/coach/demo-analyses/${encodeURIComponent(id)}`);
      if (request !== requestedAnalysis) return;
      currentReport.dataset.analysisId = id;
      renderCoachDemoReport(currentReport, data.analysis);
      if (feedback) feedback.textContent = "";
    } catch (error) {
      if (request === requestedAnalysis && feedback) feedback.textContent = error.message;
    }
  };

  const renderHistory = analyses => {
    if (!list) {
      return;
    }
    if (!Array.isArray(analyses) || !analyses.length) {
      list.innerHTML = '<p class="mini-note">Aquí aparecerá tu resumen cuando termines de grabar una demostración.</p>';
      return;
    }
    list.innerHTML = analyses
      .map(analysis => {
        const completed = analysis.status === "completed" && analysis.report;
        const brief = completed ? analysis.brief : null;
        const stateLabel = completed
          ? (brief?.partial ? "Resumen parcial" : "")
          : ({ error: "Análisis pendiente", needs_audio: "Audio insuficiente", queued_local: "En cola", processing: "Procesando", recording: "Grabación iniciada" }[analysis.status] || "Pendiente");
        return `
          <article class="coach-demo-history-item">
            <div>
              <strong>${escapeHtml(analysis.report?.title || "Demostracion")}</strong>
              <span>${analysis.ownerName ? `${escapeHtml(analysis.ownerName)} · ` : ""}${escapeHtml(formatCoachDemoAnalysisDate(analysis.startedAt || analysis.createdAt))} · ${escapeHtml(
                formatCoachDemoRecordingTime(analysis.durationSeconds)
              )} · ${escapeHtml(analysis.knownOutcome && analysis.knownOutcome !== "unknown" ? analysis.knownOutcomeLabel : "Resultado por confirmar")}</span>
              ${brief?.summary ? `<p>${escapeHtml(brief.summary)}</p>` : ""}
              ${brief?.nextStep ? `<p><b>Próximo paso</b> · ${escapeHtml(brief.nextStep)}</p>` : ""}
            </div>
            <div class="coach-demo-history-actions">
              ${stateLabel ? `<span class="coach-demo-history-state">${escapeHtml(stateLabel)}</span>` : ""}
              ${completed ? `<button type="button" data-demo-analysis-open="${escapeHtml(analysis.id)}">Ver resumen</button>` : ""}
              ${analysis.canDelete ? `<button type="button" data-demo-analysis-delete="${escapeHtml(analysis.id)}">Eliminar</button>` : ""}
            </div>
          </article>`;
      })
      .join("");
  };

  let recoveryUrls = [];
  let recoveryRenderId = 0;
  const renderLocalRecovery = async () => {
    const renderId = ++recoveryRenderId;
    const viewer = await getTecCachedViewer();
    const email = String(viewer?.user?.storageIdentity || viewer?.user?.email || "").toLowerCase();
    const rows = (await tecOfflineGetAll("recordings")).filter(row => row.ownerEmail === email && !tecActiveRecordingIds.has(row.localId));
    const nextUrls = [];
    const fragment = document.createDocumentFragment();
    for (const row of rows) {
      const card = document.createElement("section");
      card.dataset.recordingId = row.localId;
      const title = document.createElement("h4");
      title.textContent = "Audio guardado en este dispositivo";
      const copy = document.createElement("p");
      copy.textContent = row.status === "recording" || row.status === "needs-review"
        ? (row.interruptionReason || "Grabación interrumpida o con segmentos sin audio. Cierra otras ventanas del Coach antes de revisarla.")
        : row.status === "queued-local" ? "En cola. El resumen aparecerá en Mis demostraciones cuando esté listo."
        : row.status === "local-error" ? (row.lastError || "Puedes volver a enviar el audio guardado.")
        : row.status === "local-removed" ? "Se eliminó el análisis en TEC. Puedes recuperar tu audio aquí."
        : row.status === "needs-audio" ? "No se obtuvo suficiente diálogo para preparar el reporte. Esta grabación necesita revisión; no está esperando conexión."
        : row.status === "partial-synced" ? "Reporte parcial guardado: solo se analizaron los segmentos válidos. Las copias locales se conservan aquí; no se reintentarán automáticamente."
        : row.status === "synced" ? "Análisis confirmado por el servidor. El audio original sigue guardado en esta app y puedes escucharlo o exportarlo sin internet."
        : "Pendiente de confirmar el análisis con el servidor. La copia local se conserva.";
      card.append(title, copy);
      const connectionResult = document.createElement("p");
      connectionResult.className = "mini-note";
      const checkConnection = document.createElement("button");
      checkConnection.type = "button";
      checkConnection.className = "secondary-button";
      checkConnection.textContent = "Comprobar conexión y sesión";
      checkConnection.hidden = ["needs-audio", "synced", "queued-local", "local-error", "local-removed"].includes(row.status);
      checkConnection.addEventListener("click", async () => {
        checkConnection.disabled = true;
        connectionResult.textContent = "Consultando TEC sin enviar audio ni solicitar un análisis…";
        try {
          const response = await apiRequest("/api/coach/me", { timeoutMs: 8000 });
          if (!response.authenticated || String(response.user?.storageIdentity || response.user?.email || "").toLowerCase() !== email) {
            throw Object.assign(new Error("Entra con la misma cuenta que guardó esta grabación."), { status: 401 });
          }
          connectionResult.textContent = "TEC respondió: tienes conexión con el servidor y la sesión es válida. Esto no confirma todavía el envío ni el análisis del audio.";
        } catch (error) { connectionResult.textContent = audioFailure(error).text; }
        finally { checkConnection.disabled = false; }
      });
      card.append(checkConnection, connectionResult);
      if (row.lastError && !["needs-audio", "local-error"].includes(row.status)) {
        const problem = document.createElement("p");
        problem.className = "mini-note";
        problem.textContent = `${audioFailure(row).text} Detalle: ${row.lastError}`;
        card.append(problem);
      }
      const tail = await getTecAudioTail(row.localId);
      const groups = new Map();
      tail.forEach(part => { if (!groups.has(part.index)) groups.set(part.index, []); groups.get(part.index).push(part); });
      groups.forEach((parts, index) => {
        if (globalThis.window?.TecNativeOffline) {
          appendTecNativeAudioControl(card, parts, "Recuperar parte interrumpida (puede requerir reparación)",
            `TEC-parte-interrumpida-${index}.${parts[0].mimeType?.includes("mp4") ? "m4a" : "webm"}`, nextUrls, false);
          return;
        }
        const blob = new Blob(parts.map(part => part.blob), { type: parts[0].mimeType });
        const link = document.createElement("a");
        link.href = URL.createObjectURL(blob);
        nextUrls.push(link.href);
        link.download = `TEC-parte-interrumpida-${index}.${blob.type.includes("mp4") ? "m4a" : "webm"}`;
        link.className = "secondary-button";
        link.textContent = "Descargar parte interrumpida (puede requerir reparación)";
        card.append(link);
      });
      {
        const finalized = await getTecOfflineAudioChunks(row.localId);
        const invalid = finalized.filter(chunk => (chunk.blob?.size || 0) < 32);
        if (["synced", "needs-audio", "needs-review", "partial-synced", "local-error", "local-removed"].includes(row.status) || invalid.length) {
          title.textContent = "Revisar audio de la demostración";
          for (const chunk of finalized) {
            if ((chunk.blob?.size || 0) < 32) {
              const warning = document.createElement("p");
              warning.textContent = `Segmento ${Number(chunk.index) + 1}: sin audio utilizable. No se enviará al análisis parcial.`;
              card.append(warning);
              continue;
            }
            if (globalThis.window?.TecNativeOffline) {
              appendTecNativeAudioControl(card, [chunk], `Escuchar segmento ${Number(chunk.index) + 1}`,
                `TEC-audio-${Number(chunk.index) + 1}.${chunk.mimeType?.includes("mp4") ? "m4a" : "webm"}`, nextUrls);
              continue;
            }
            const url = URL.createObjectURL(chunk.blob);
            nextUrls.push(url);
            const player = document.createElement("audio");
            player.controls = true;
            player.preload = "none";
            player.src = url;
            player.setAttribute("aria-label", `Escuchar segmento ${Number(chunk.index) + 1}`);
            const download = document.createElement("a");
            download.href = url;
            download.download = `TEC-audio-${Number(chunk.index) + 1}.${chunk.mimeType?.includes("mp4") ? "m4a" : "webm"}`;
            download.textContent = `Guardar segmento ${Number(chunk.index) + 1}`;
            download.className = "secondary-button";
            card.append(player, download);
          }
          if (!finalized.length && row.status === "needs-audio") copy.textContent = "La transcripción anterior no contiene suficiente diálogo y no hay una copia de audio disponible en este dispositivo. Inicia una nueva demostración; esta ya no se reintentará automáticamente.";
        }
        const partialRecovery = Boolean(row.analyzeCompletePartsOnly || invalid.length || tail.length || row.interruptionReason || ["needs-review", "recording"].includes(row.status));
        const hasComplete = finalized.some(chunk => (chunk.blob?.size || 0) >= 32) ||
          (!partialRecovery && (Number(row.protectedChunks || 0) > 0 || (row.protectedChunks === undefined && row.serverSessionId)));
        const button = document.createElement("button");
        button.type = "button";
        button.className = "secondary-button";
        button.textContent = partialRecovery ? "Analizar solo los segmentos válidos (reporte parcial)" : row.status === "needs-audio" ? "Volver a transcribir el audio" : "Recuperar y enviar segmentos completos";
        button.hidden = ["partial-synced", "synced", "queued-local", "local-removed"].includes(row.status);
        if (!hasComplete || (row.status === "needs-audio" && !finalized.length)) {
          button.disabled = true;
          if (row.status !== "needs-audio") copy.textContent += " No hay segmentos completos para analizar; descarga la parte interrumpida para revisión.";
        }
        button.addEventListener("click", async () => {
          if (!navigator.onLine) return setRecorderMessage("La copia sigue aquí. Conéctate para preparar el análisis.", "info");
          if (!window.confirm(partialRecovery
            ? "Cierra primero las otras ventanas del Coach. Se creará un REPORTE PARCIAL con los segmentos válidos. Los tramos vacíos o interrumpidos no se incluirán; las copias locales se conservarán. ¿Continuar?"
            : "Cierra primero las otras ventanas del Coach. Se reenviarán los segmentos guardados y se confirmará el reporte antes de liberar la copia local. ¿Continuar?")) return;
          button.disabled = true;
          try {
            const prepared = await withTecRecordingLock(row.localId, async () => {
              const current = await tecOfflineGet("recordings", row.localId);
              if (!current || current.ownerEmail !== email || tecActiveRecordingIds.has(row.localId)) return null;
              if (current.status !== row.status || ["synced", "partial-synced"].includes(current.status)) return null;
              const retry = current.status === "needs-audio";
              return saveTecOfflineRecording({
                ...current, status: "ready", analyzeCompletePartsOnly: partialRecovery,
                retryEmpty: retry || current.retryEmpty === true,
                retryId: retry ? createTecOfflineId("retranscripcion") : current.retryId || ""
              });
            });
            if (!prepared) throw new Error("La grabación está abierta en otra ventana. Ciérrala antes de continuar.");
            const analysis = await syncTecOfflineRecording(row.localId);
            if (!analysis) throw new Error("El envío sigue en otra ventana. Tu copia local se conserva.");
            if (feedback) feedback.textContent = analysis.status === "needs_audio"
              ? "La nueva transcripción sigue teniendo poco diálogo. Escucha el audio para comprobar qué quedó grabado."
              : analysis.status === "queued_local" ? "La demostración quedó en cola."
              : partialRecovery ? "El resumen parcial está listo." : "El resumen está listo.";

            await loadHistory();
          } catch (error) { if (feedback) feedback.textContent = error.message; }
          finally { button.disabled = false; }
        });
        card.append(button);
      }
      fragment.append(card);
    }
    if (renderId !== recoveryRenderId) { nextUrls.forEach(url => URL.revokeObjectURL(url)); return; }
    recoveryUrls.forEach(url => URL.revokeObjectURL(url));
    recoveryUrls = nextUrls;
    localRecovery.replaceChildren(fragment);
  };
  let historyRequest = 0;
  const loadHistory = async () => {
    const request = ++historyRequest;
    void renderLocalRecovery().catch(() => null);
    try {
      const data = await apiRequest("/api/coach/demo-analyses");
      if (request === historyRequest) renderHistory(data.analyses || []);
    } catch (error) {
      if (request === historyRequest && list) {
        list.innerHTML = `<p class="mini-note">${escapeHtml(error.message)}</p>`;
      }
    }
  };

  const finishRecording = async autoStopped => {
    if (!state.recording || state.processing) {
      return;
    }

    const knownOutcome = outcome.value || "unknown";
    outcome.value = "unknown";
    state.recording = false;
    state.processing = true;
    state.captureMonitor?.dispose();
    window.clearInterval(state.clockTimer);
    window.clearTimeout(state.rotateTimer);
    updateControls();
    showAnalysisNotice({
      title: state.interruptionReason ? "Grabación detenida: micrófono interrumpido" : "Preparando tu analisis",
      copy: state.interruptionReason || "Puedes continuar con el cierre. Te avisaremos cuando el reporte este listo."
    });
    setRecorderMessage(state.interruptionReason || "Terminando el ultimo fragmento...", state.interruptionReason ? "error" : "info");

    try {
      if (state.native) {
        // The app closes the last chunk, protects it and returns the pauses.
        const summary = await nativeRecorder.stop(state.localSessionId);
        if (Array.isArray(summary?.recordingGaps)) state.recordingGaps = summary.recordingGaps;
        state.uploadedChunks = Number(summary?.protectedChunks || 0);
        state.storageFailure = summary?.storageFailure === true;
        state.capturePaused = false;
      } else {
        await rotateSegment(true);
        await state.pausePromise;
        if (state.capturePaused && state.recordingGaps.length) state.recordingGaps[state.recordingGaps.length - 1].durationSeconds = Math.max(1, Math.round((Date.now() - state.pausedAt) / 1000));
      }
      stopMediaTracks();
      await releaseWakeLock();
      if (!state.interruptionReason) setRecorderMessage("Protegiendo el ultimo fragmento...", "info");
      await state.uploadQueue;
      if (state.storageFailure) throw new Error(state.native
        ? "Parte del audio no se pudo guardar. TEC la conserva en el iPhone; no borres la app y revisa Mis análisis."
        : "Hay audio sin guardar. Descarga la copia de emergencia antes de salir.");
      await saveTecOfflineRecording({
        localId: state.localSessionId,
        serverSessionId: state.sessionId,
        status: state.interruptionReason ? "needs-review" : "ready",
        interruptionReason: state.interruptionReason,
        recordingGaps: state.recordingGaps,
        analyzeCompletePartsOnly: Boolean(state.recordingGaps.length),
        knownOutcome,
        stoppedAt: new Date().toISOString()
      });
      tecActiveRecordingIds.delete(state.localSessionId);
      await state.releaseCaptureLock?.();
      state.releaseCaptureLock = null;

      if (state.interruptionReason) {
        showAnalysisNotice({ title: "Grabación detenida: micrófono interrumpido", copy: `${state.interruptionReason} Puedes revisar lo guardado en Mis análisis. Para continuar, cierra el dictado y presiona Iniciar grabación.` });
        setRecorderMessage(state.interruptionReason, "error");
        window.dispatchEvent(new CustomEvent("tec:offline-status"));
        return;
      }

      if (!navigator.onLine) {
        showAnalysisNotice({
          title: "Grabacion protegida en este telefono",
          copy: "Puedes cerrar esta seccion. TEC enviara el audio y preparara el reporte cuando vuelva la conexion."
        });
        setRecorderMessage("Audio guardado sin internet. Quedo pendiente de sincronizacion.", "success");
        window.dispatchEvent(new CustomEvent("tec:offline-status"));
        return;
      }

      setRecorderMessage("La inteligencia artificial esta preparando tu reporte...", "info");
      const analysis = await syncTecOfflineRecording(state.localSessionId);
      if (!analysis) throw new Error("El envío está pendiente o abierto en otra ventana. La copia local se conserva.");
      if (analysis.status === "queued_local") {
        showAnalysisNotice({ title: "Demostración en cola", copy: "Tu resumen aparecerá en Mi actividad. Puedes continuar con tu trabajo." });
        setRecorderMessage("Demostración en cola.", "success");
        await loadHistory();
        return;
      }
      if (analysis.status === "needs_audio") {
        showAudioReviewNotice(state.localSessionId);
        setRecorderMessage("No se obtuvo suficiente diálogo para el reporte. Tu audio sigue guardado: puedes escucharlo y volver a transcribirlo en Revisar audio.", "info");
        await loadHistory();
        return;
      }
      showAnalysisNotice({
        title: autoStopped ? "La grabación terminó a los " + MAX_MINUTES + " minutos" : "Tu resumen está listo",
        copy: analysis.closeAvailable ? "Tu Coach tiene el cierre listo. Puedes aclararlo con un audio." : "Guardado en Mi actividad, en Mis demostraciones.",
        analysisId: analysis?.id || state.sessionId,
        ready: true
      });
      setRecorderMessage(
        autoStopped
          ? "Llegaste a " + MAX_MINUTES + " minutos. El resumen quedó guardado en Mi actividad."
          : "Resumen guardado en Mi actividad.", "success"
      );
      await loadHistory();
    } catch (error) {
      const protectedRecording = state.localSessionId
        ? await tecOfflineGet("recordings", state.localSessionId).catch(() => null)
        : null;
      showAnalysisNotice({
        title: protectedRecording ? "Grabacion protegida y pendiente" : "No pudimos terminar el reporte",
        copy: state.storageFailure ? (state.native ? error.message : "Parte del audio no se pudo guardar. Descarga la copia de emergencia antes de cerrar esta página.") : audioFailure(error).text
      });
      setRecorderMessage(
        state.storageFailure ? error.message : audioFailure(error).text,
        state.storageFailure ? "error" : protectedRecording ? "info" : "error"
      );
    } finally {
      stopMediaTracks();
      await releaseWakeLock();
      state.processing = false;
      await state.releaseCaptureLock?.();
      state.releaseCaptureLock = null;
      state.sessionId = "";
      tecActiveRecordingIds.delete(state.localSessionId);
      state.localSessionId = "";
      state.recorder = null;
      state.native = false;
      updateControls();
      renderLocalRecovery().catch(() => null);
    }
  };

  const startRecording = async () => {
    if (!consent.checked || state.recording || state.processing || !emergency.hidden) {
      return;
    }
    if (!nativeRecorder && (!navigator.mediaDevices?.getUserMedia || !window.MediaRecorder || !window.TecPwaSafety?.createAudioJournal)) {
      setRecorderMessage("La grabación no está disponible en este dispositivo.", "error");
      return;
    }

    // Each confirmation applies to one attempt to record this visit.
    consent.checked = false;
    outcome.value = "unknown";
    state.processing = true;
    updateControls();
    setRecorderMessage("Preparando micrófono…", "info");

    try {
      state.native = Boolean(nativeRecorder);
      // The app asks for the microphone itself when the native recorder starts.
      if (!state.native) state.stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
          channelCount: 1
        },
        video: false
      });
      const startedAt = new Date().toISOString();
      const visitLink = closePilot ? {closeVisitId:getTecVisitId(), closeCrmId:getActiveCoachCrmContext()?.id || ""} : {};
      const autoSave = autoClosePilot ? { autoSaveVersion: 1, coachTimeZone: Intl.DateTimeFormat().resolvedOptions().timeZone } : {};
      state.localSessionId = createTecOfflineId("recording");
      state.releaseCaptureLock = await holdTecRecordingLock(state.localSessionId);
      tecActiveRecordingIds.add(state.localSessionId);
      await saveTecOfflineRecording({
        localId: state.localSessionId,
        status: "recording",
        consentConfirmed: true,
        ...visitLink,
        autoSave,
        knownOutcome: "unknown",
        protectedChunks: 0,
        startedAt,
        serverSessionId: ""
      });

      let data = null;
      let sessionError = null;
      if (navigator.onLine) {
        try {
          data = await apiRequest("/api/coach/demo-analyses", {
            method: "POST", timeoutMs: 8000,
            body: {
              consentConfirmed: true,
              knownOutcome: "unknown",
              ...visitLink,
              ...autoSave,
              startedAt,
              clientRecordingId: state.localSessionId, localQueueVersion: 1
            }
          });
          if (!data.analysis?.id) throw Object.assign(new Error("El servidor no confirmó la sesión de audio."), { status: 502 });
        } catch (error) {
          sessionError = error;
          data = null;
        }
      }
      state.sessionId = data?.analysis?.id || "";
      await saveTecOfflineRecording({
        localId: state.localSessionId,
        serverSessionId: state.sessionId,
        status: "recording",
        lastError: sessionError ? String(sessionError.message || "No pude abrir la sesión de audio.").slice(0, 240) : "",
        lastStatus: Number(sessionError?.status || 0), lastErrorName: sessionError?.name || "",
        failureStage: sessionError ? "session" : "", lastAttemptAt: new Date().toISOString()
      });

      state.recording = true;
      state.processing = false;
      state.startedAt = Date.now();
      state.segmentIndex = 0;
      state.uploadedChunks = 0;
      state.uploadErrors = [];
      state.storageFailure = false;
      state.interruptionReason = "";
      state.capturePaused = false; state.pausePromise = null; state.resumeBusy = false;
      state.verifyingResume = true; state.pausedMs = 0; state.pausedAt = 0; state.recordingGaps = [];
      state.uploadQueue = Promise.resolve();
      analysisNotice.hidden = true;
      analysisNotice.dataset.analysisId = "";
      timer.textContent = "00:00";
      chunkStatus.textContent = state.sessionId
        ? "Preparando primer fragmento"
        : navigator.onLine ? "Grabando en este dispositivo · envío aún no confirmado" : "Dispositivo sin conexión · guardando audio local";
      currentReport.hidden = true;
      currentReport.innerHTML = "";
      if (state.native) {
        // Consent was confirmed above and saved on the local row; the app checks it again.
        await nativeRecorder.start({
          localId: state.localSessionId, serverSessionId: state.sessionId, consentConfirmed: true,
          startedAt: state.startedAt, segmentSeconds: SEGMENT_MS / 1000, maxSeconds: MAX_RECORDING_MS / 1000, maxChunks: MAX_SEGMENTS
        });
        state.verifyingResume = false;
      } else {
        if (navigator.wakeLock?.request) {
          state.wakeLock = await navigator.wakeLock.request("screen").catch(() => null);
        }
        attachCaptureMonitor();
        beginSegment();
        state.captureMonitor?.check();
      }
      if (!state.recording) return;
      startClock();
      setRecorderMessage(
        state.native
          ? `Grabación iniciada. Puedes bloquear la pantalla: TEC sigue grabando. Si entra una llamada, la demo se pausa y TEC intenta continuar al terminar.${state.sessionId ? "" : ` ${audioFailure(sessionError || {}).text}`}`
          : state.sessionId
          ? "Grabación iniciada. Mantén esta página abierta. Si usas dictado, comprueba que TEC indique Grabando al terminar; puedes tocar Reanudar si queda pausada."
          : `Grabación activa en este dispositivo. ${audioFailure(sessionError || {}).text}`,
        state.sessionId ? "success" : "info"
      );
      updateControls();
    } catch (error) {
      state.recording = false;
      state.processing = false;
      state.native = false;
      await state.releaseCaptureLock?.();
      state.releaseCaptureLock = null;
      stopMediaTracks();
      await releaseWakeLock();
      if (state.localSessionId) {
        tecActiveRecordingIds.delete(state.localSessionId);
        const captured = (await tecOfflineGetAll("audioChunks").catch(() => [])).some(chunk => chunk.localId === state.localSessionId);
        if (!captured) await tecOfflineDelete("recordings", state.localSessionId).catch(() => null);
        state.localSessionId = "";
      }
      setRecorderMessage(
        error?.name === "NotAllowedError"
          ? "El micrófono está bloqueado. " + (window.TecCoachVoice?.microphoneSettings?.() || "Activa el micrófono para TEC y vuelve a intentarlo.")
          : error.message,
        "error"
      );
      updateControls();
    }
  };

  root.addEventListener("close", () => {
    if (!consent.checked || autoClosePilot) return;
    consent.checked = false;
    updateControls();
    setRecorderMessage("Confirma el consentimiento antes de iniciar la demostración.", "info");
  });
  consent.addEventListener("change", () => {
    updateControls();
    if (!state.recording && !state.processing) {
      setRecorderMessage(
        consent.checked
          ? "Listo. Presiona Iniciar grabacion cuando comience la demostracion."
          : "Activa el consentimiento para comenzar. Máximo " + MAX_MINUTES + " minutos.",
        "info"
      );
    }
  });
  if (autoClosePilot) {
    startButton.textContent = "Ya avisé que voy a grabar · Empezar";
    const note = document.createElement("p");
    note.className = "mini-note";
    note.textContent = "Al empezar confirmas que todos en la casa saben que la visita se graba. Hasta 3 horas.";
    startButton.insertAdjacentElement("afterend", note);
  }
  startButton.addEventListener("click", () => {
    if (autoClosePilot) consent.checked = true;
    startRecording();
  });
  stopButton.addEventListener("click", () => finishRecording(false));

  // Coach Jorge during the demo: what the recording left unclear, a few minutes after it was said.
  // The TEC apps also show it as a notice when the screen is off; here it stays in the recording bar.
  const liveList = recordingDock?.querySelector("[data-demo-live-notices]");
  const live = { id: "", after: 0, busy: false };
  const pollLiveNotices = async () => {
    if (!liveList || !state.recording || !state.sessionId || live.busy || document.hidden) return;
    if (live.id !== state.sessionId) {
      live.id = state.sessionId;
      live.after = 0;
      liveList.replaceChildren();
      liveList.hidden = true;
    }
    live.busy = true;
    try {
      const data = await apiRequest(`/api/coach/demo-analyses/${encodeURIComponent(live.id)}/live?after=${live.after}`, { timeoutMs: 8000 });
      for (const notice of Array.isArray(data?.notices) ? data.notices : []) {
        if (!Number.isInteger(notice?.n) || notice.n <= live.after) continue;
        live.after = notice.n;
        const item = document.createElement("li");
        item.textContent = String(notice.text || notice.short || "").slice(0, 300);
        liveList.append(item);
        navigator.vibrate?.(120);
      }
      liveList.hidden = !liveList.children.length;
    } catch {
      // A missed check is retried on the next round; the recording is not affected.
    } finally {
      live.busy = false;
    }
  };
  setInterval(() => pollLiveNotices().catch(() => null), 45_000);
  document.addEventListener("visibilitychange", () => pollLiveNotices().catch(() => null));

  // Siri in the TEC iPhone app: «Oye Siri, graba la demo en TEC». Siri has already asked out loud
  // whether everyone accepted the recording, and only a «sí» reaches this page. The app retries
  // while the answer is "waiting".
  let voiceChecked = false; // Until the page has looked for a recording the app kept going.
  if (nativeRecorder) window.TecVoiceDemo = Object.freeze({
    start() {
      if (!voiceChecked) return "waiting";
      if (state.recording) return "ready";
      if (state.processing || !emergency.hidden) return "busy";
      consent.checked = true;
      consent.dispatchEvent(new Event("change"));
      startRecording().then(() => {
        if (state.recording && !getActiveCoachCrmContext()?.id) {
          chunkStatus.textContent = "Grabando. Di el nombre del anfitrión durante la visita para que todo quede a su nombre.";
        }
      }).catch(() => null);
      return "ready";
    },
    stop() {
      if (!voiceChecked) return "waiting";
      if (!state.recording) return "ready";
      if (state.processing) return "busy";
      finishRecording(false).catch(() => null);
      return "ready";
    }
  });
  if (nativeRecorder) {
    window.addEventListener("tec:native-demo-recorder", event => {
      if (state.native) applyNativeStatus(event.detail);
      else reattachNativeRecording().catch(() => null);
    });
    document.addEventListener("visibilitychange", () => {
      if (document.hidden) return;
      if (state.native && state.recording && !state.processing) nativeRecorder.status().then(applyNativeStatus).catch(() => null);
      else reattachNativeRecording().catch(() => null);
    });
    reattachNativeRecording().catch(() => null).finally(() => { voiceChecked = true; });
  }
  resumeButton?.addEventListener("click", () => resumeCapture(true));
  refreshButton?.addEventListener("click", loadHistory);
  analysisNoticeOpen?.addEventListener("click", async () => {
    const id = analysisNotice.dataset.analysisId || "";
    const reviewId = analysisNotice.dataset.reviewId;
    if (!id && !reviewId) {
      return;
    }
    analysisNotice.hidden = true;
    setCoachWorkspaceTab("actividad");
    if (reviewId) {
      await renderLocalRecovery().catch(() => null);
      const card = Array.from(localRecovery.children).find(item => item.dataset.recordingId === reviewId);
      (card || analysisCenter)?.scrollIntoView({ behavior: "smooth", block: "start" });
      return;
    }
    analysisCenter?.scrollIntoView({ behavior: "smooth", block: "start" });
    await loadAnalysis(id);
  });
  analysisNoticeClose?.addEventListener("click", () => {
    analysisNotice.hidden = true;
  });
  list?.addEventListener("click", async event => {
    const openButton = event.target.closest("[data-demo-analysis-open]");
    const deleteButton = event.target.closest("[data-demo-analysis-delete]");
    if (openButton) {
      await loadAnalysis(openButton.dataset.demoAnalysisOpen || "");
      return;
    }
    if (deleteButton) {
      const id = deleteButton.dataset.demoAnalysisDelete || "";
      if (!id || !window.confirm("Quieres eliminar permanentemente esta transcripcion y su reporte?")) {
        return;
      }
      try {
        await apiRequest(`/api/coach/demo-analyses/${encodeURIComponent(id)}`, { method: "DELETE" });
        if (requestedAnalysis?.id === id) requestedAnalysis = null;
        if (currentReport.dataset.analysisId === id) {
          renderCoachDemoReport(currentReport, null);
        }
        await loadHistory();
        if (feedback) feedback.textContent = "Demostración eliminada.";
      } catch (error) {
        if (feedback) feedback.textContent = error.message;
      }
    }
  });
  window.addEventListener("beforeunload", event => {
    if (state.recording || state.processing || !emergency.hidden) {
      event.preventDefault();
      event.returnValue = "";
    }
  });

  const checkQueuedDemos = () => {
    if (!document.hidden && navigator.onLine) syncTecRecordingsByStatus(["queued-local"]).catch(() => null);
  };
  window.setInterval(checkQueuedDemos, 30000);
  document.addEventListener("visibilitychange", checkQueuedDemos);
  checkQueuedDemos();
  updateControls();
  loadHistory();
  window.addEventListener("tec:offline-status", event => {
    if (state.recording) return;
    const recovered = event.detail?.analysis;
    if (recovered?.status === "error") {
      showAnalysisNotice({ title: "La demostración sigue pendiente", copy: recovered.error, reviewId: event.detail.recordingId });
      loadHistory();
    } else if (recovered?.status === "needs_audio") {
      showAudioReviewNotice(event.detail.recordingId);
      loadHistory();
    } else if (recovered?.id && recovered.status === "completed" && recovered.report) {
      showAnalysisNotice({ title: "Tu resumen está listo", copy: "Recuperamos la grabación. El resumen está en Mi actividad.", analysisId: recovered.id, ready: true });
      loadHistory();
    } else renderLocalRecovery().catch(() => null);
  });
}

// Keep the chat in the browser's top layer; contain gestures without fixing body.
function createFloatingCoachSurface(panel) {
  let open = false, savedPosition = null, lastTouchY = null;
  const syncViewport = () => {
    if (!open || !panel) return;
    const viewport = window.visualViewport;
    panel.style.setProperty("--tec-chat-viewport-height", `${viewport?.height || window.innerHeight}px`);
    panel.style.setProperty("--tec-chat-viewport-top", `${Math.max(0, viewport?.offsetTop || 0)}px`);
  };
  const canScroll = (target, delta) => {
    // Windows opened from the chat (such as «Cierre de la visita») live outside the panel but must scroll too.
    const scroller = target?.closest?.(".coach-float-messages, textarea, .demo-close-dialog, .visit-questions-card");
    if (!scroller || !(panel?.contains(scroller) || scroller.matches(".demo-close-dialog"))) return false;
    return delta > 0 ? scroller.scrollTop + scroller.clientHeight < scroller.scrollHeight - 1 : delta < 0 && scroller.scrollTop > 1;
  };
  document.addEventListener("touchstart", event => {
    if (open) lastTouchY = event.touches.length === 1 ? event.touches[0].clientY : null;
  }, { passive: true });
  document.addEventListener("touchmove", event => {
    if (!open || event.touches.length !== 1 || lastTouchY === null) return;
    const y = event.touches[0].clientY, delta = lastTouchY - y;
    lastTouchY = y;
    if (delta && !canScroll(event.target, delta) && event.cancelable) event.preventDefault();
  }, { passive: false });
  document.addEventListener("wheel", event => {
    if (open && event.deltaY && !canScroll(event.target, event.deltaY) && event.cancelable) event.preventDefault();
  }, { passive: false });
  window.visualViewport?.addEventListener("resize", syncViewport);
  window.visualViewport?.addEventListener("scroll", syncViewport);
  window.addEventListener("resize", syncViewport);
  return {
    syncViewport,
    setOpen(value) {
      if (!panel || open === value) return;
      open = value;
      if (open) {
        savedPosition = { left: window.scrollX, top: window.scrollY };
        panel.hidden = false;
        syncViewport();
        if (typeof panel.showModal === "function" && !panel.open) panel.showModal();
      } else {
        const restore = savedPosition;
        savedPosition = null;
        panel.querySelector("textarea")?.blur();
        if (panel.open && typeof panel.close === "function") panel.close();
        panel.hidden = true;
        lastTouchY = null;
        // iOS can pan the page while revealing its keyboard. Restore this visit.
        if (restore) window.scrollTo({ ...restore, behavior: "instant" });
      }
    }
  };
}

// «Mi día» (Mi actividad) y «Tu día» leen lo mismo al abrir: la segunda lectura usa la que ya va en camino o
// la que acaba de llegar (cada quien recibe su propia copia). Cualquier cambio (POST) olvida la lectura guardada,
// y cada parte nunca reusa dos veces la misma, así que sus recargas siguen pidiendo datos nuevos.
// Piloto de marketing: la ubicación del teléfono va solo en mensajes de trayectos o de lugares y clientes cercanos,
// redondeada a unos 100 m, y no se guarda. La primera vez el teléfono pide permiso; si se niega, el Coach pregunta.
const COACH_LOCATION_WORDS = /\b(?:cerca|cercan\w*|salgo|salir|llegar|llego|trayecto|ruta|manej\w*|distancia|aqui|aca|donde estoy|mi ubicacion|alrededor)\b/;
function coachPhoneLocation(text) {
  const folded = String(text || "").normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
  if (!COACH_LOCATION_WORDS.test(folded) || !globalThis.navigator?.geolocation) return Promise.resolve(null);
  return new Promise(resolve => {
    // El límite de 6 s cuenta desde que hay permiso; el de 30 s deja tiempo para contestar el aviso del teléfono.
    const timer = setTimeout(() => resolve(null), 30000);
    const done = value => { clearTimeout(timer); resolve(value); };
    navigator.geolocation.getCurrentPosition(
      position => done({ lat: Math.round(position.coords.latitude * 1000) / 1000, lon: Math.round(position.coords.longitude * 1000) / 1000,
        accuracy: Math.round(position.coords.accuracy || 0) }),
      () => done(null), { enableHighAccuracy: false, maximumAge: 120000, timeout: 6000 });
  });
}

function shareCoachGet(request, freshMs = 10000) {
  let last = null;
  const copy = data => (data && typeof data === "object" ? JSON.parse(JSON.stringify(data)) : data);
  return user => (url, options = {}) => {
    if ((options.method || "GET") !== "GET" || options.body) { last = null; return request(url, options); }
    const key = url + "|" + String(options.headers?.["X-TEC-Account-ID"] || "");
    if (last && last.key === key && !last.users.has(user) && (last.pending || Date.now() - last.at < freshMs)) {
      last.users.add(user);
      return last.promise.then(copy);
    }
    const entry = { key, users: new Set([user]), pending: true, at: 0 };
    entry.promise = request(url, options).then(
      data => { entry.pending = false; entry.at = Date.now(); return data; },
      error => { if (last === entry) last = null; throw error; });
    last = entry;
    return entry.promise.then(copy);
  };
}

async function initCoachAppPage() {
  const appPage = document.querySelector("[data-coach-app-page]");
  if (!appPage) return;
  const loading = document.querySelector("[data-coach-loading]");
  const message = document.querySelector("[data-coach-loading-message]");
  const retry = document.querySelector("[data-coach-load-retry]");
  retry?.addEventListener("click", () => window.location.reload());
  try {
    if (!window.TecUi) throw new Error("Falta un archivo esencial");
    const ready = await loadCoachAppPage();
    if (ready === false) return;
    window.TecUi.alignFlow(appPage.querySelector(".coach-sidebar"));
    appPage.hidden = false;
    if (loading) loading.hidden = true;
    window.TecVisitHeader?.ready();
    if (ready && getCoachPortalMode(ready) !== "telemarketing") {
      try { window.TecCoachOnboarding?.init({ user: ready }); } catch { /* Optional welcome must not block account access. */ }
    }
  } catch (error) {
    appPage.hidden = true;
    if (loading) loading.hidden = false;
    if (message) message.textContent = "No se pudo preparar el Coach. Tus pendientes guardados no se borraron. Reintenta o vuelve al acceso.";
    if (retry) retry.hidden = false;
    console.error("No se pudo preparar la interfaz del Coach.");
  }
}

async function loadCoachAppPage() {
  const appPage = document.querySelector("[data-coach-app-page]");

  if (!appPage) {
    return;
  }

  const me = await fetchViewer();
  let platformConfig = null;

  try {
    platformConfig = await apiRequest("/api/platform/config", { timeoutMs: 6000 });
  } catch (error) {
    platformConfig = null;
  }

  if (!me.authenticated) {
    window.location.href = "/coach/login/";
    return false;
  }

  if (me.offline) {
    resetCoachChatForAccount(me.user.id || me.user._id);
    const notice = document.createElement("p");
    notice.className = "tec-form-status";
    notice.dataset.tecOfflineAccess = "";
    notice.setAttribute("role", "status");
    notice.textContent = "Conexión inestable: estás usando el acceso local, válido hasta 24 horas desde la última verificación con el servidor. Los envíos y análisis pueden quedar pendientes.";
    appPage.prepend(notice);
  }

  if (!hasCoachAccess(me.user)) {
    window.location.href = "/coach/planes/";
    return false;
  }

  if (navigator.onLine) {
    loadCoachOfflineCatalog({ refresh: true }).catch(() => null);
    flushTecOfflineOutbox().catch(() => null);
    navigator.storage?.persist?.().catch(() => false);
  }

  syncCoachManagerUi(me.user);
  updateAuthTargets(me.user);
  renderCoachSessionSwitch(me.sessionSwitch || null);
  renderCoachProfile(me.profile);
  renderCoachNetworkSummary(me.networkSummary);
  renderCoachRepLeadSummary(me.repLeadSummary);
  renderActiveLeadContext(me.activeLeadContext);
  const effectiveOwnerId = getCoachEffectiveOwnerId(me.user);
  const storedHealthSurveyContext = getActiveCoachHealthSurveyContext();
  const storedProgram414Context = getActiveCoachProgram414Context();
  const storedOrderCalcContext = getActiveCoachOrderCalcContext();
  const storedDecisionContext = getActiveCoachDecisionContext();
  const storedDemoOutcomeContext = getActiveCoachDemoOutcomeContext();
  const storedCrmContext = getActiveCoachCrmContext();

  if (storedHealthSurveyContext?.ownerUserId && storedHealthSurveyContext.ownerUserId !== effectiveOwnerId) {
    setActiveCoachHealthSurveyContext(null);
  } else {
    renderActiveHealthSurveyContext(storedHealthSurveyContext);
  }

  if (storedProgram414Context?.ownerUserId && storedProgram414Context.ownerUserId !== effectiveOwnerId) {
    setActiveCoachProgram414Context(null);
  }

  if (storedOrderCalcContext?.ownerUserId && storedOrderCalcContext.ownerUserId !== effectiveOwnerId) {
    setActiveCoachOrderCalcContext(null);
  } else {
    renderActiveCoachOrderCalcContext(storedOrderCalcContext);
  }

  if (storedDecisionContext?.ownerUserId && storedDecisionContext.ownerUserId !== effectiveOwnerId) {
    setActiveCoachDecisionContext(null);
  } else {
    renderActiveCoachDecisionContext(storedDecisionContext);
  }

  if (storedDemoOutcomeContext?.ownerUserId && storedDemoOutcomeContext.ownerUserId !== effectiveOwnerId) {
    setActiveCoachDemoOutcomeContext(null);
  } else {
    renderActiveCoachDemoOutcomeContext(storedDemoOutcomeContext);
  }

  if (storedCrmContext?.ownerUserId && storedCrmContext.ownerUserId !== effectiveOwnerId) {
    setActiveCoachCrmContext(null);
  } else {
    renderActiveCoachCrmContext(storedCrmContext);
  }

  const portalMode = getCoachPortalMode(me.user);
  const isTelemarketingPortal = portalMode === "telemarketing";
  if (!isTelemarketingPortal) {
    window.TecCardOrder?.init({
      userId: me.user.id, order: me.cardOrder || [], request: apiRequest, offline: Boolean(me.offline)
    });
    window.TecClosingSupervisor?.init({ userId: me.user.id, request: apiRequest });
  }
  const myDayRequest = shareCoachGet(apiRequest);
  // Piloto «Tu día»: la pantalla nueva aparece antes de preparar las pestañas para que sea la primera.
  if (me.museStylePilot && !isTelemarketingPortal) window.TecCoachMuse?.prepare();
  initCoachWorkspaceTabs();
  if (!isTelemarketingPortal) {
    const openPanel = (tab, toggleSelector, wrapSelector, stage) => {
      setCoachWorkspaceTab(tab);
      if (stage) setCoachDemoStageId(stage);
      const wrap = document.querySelector(wrapSelector);
      if (wrap?.hidden) document.querySelector(toggleSelector)?.click();
      (wrap || document.querySelector(toggleSelector))?.scrollIntoView({ behavior: "smooth", block: "start" });
    };
    window.TecMyDay?.init({
      userId: me.user.id, request: myDayRequest("mi-actividad"),
      openWorkspace: tab => setCoachWorkspaceTab(tab),
      askCoach: (text, options) => window.tecAskCoach?.(text, options),
      remember: (label, detail) => registerCoachDemoEvent({ id: "mi_dia_" + Date.now(), label, detail }),
      openTicketPhoto: () => document.querySelector("[data-jump-ticket-photo]")?.click(),
      openLeadForm: () => openPanel("prospeccion", "[data-native-lead-toggle]", "[data-native-lead-wrap]"),
      openFourteen: () => openPanel("cierre", "[data-fourteen-sheet-toggle]", "[data-fourteen-sheet-wrap]", "programa_4_14")
    });
  }

  if (!isTelemarketingPortal && me.user?.managesTeam) {
    initLeadDestinationSettings(me.profile?.leadDestination || null);
    initProgram414DestinationSettings(me.profile?.program414Destination || null);
    initRecruitmentDestinationSettings(me.profile?.recruitmentDestination || null);
    initCoachHighLevelSalesTrackingSettings(me.profile?.highLevelSalesTracking || null);
  }

  initCoachCrmWorkspace(me.user);
  if (!isTelemarketingPortal) {
    window.initTecPropertyMap?.({
      request: apiRequest, user: me.user, getCurrentAppointment: getActiveCoachCrmContext,
      offline: {
        read: async key => (await tecOfflineGet("cache", key))?.value || [],
        write: (key, value) => tecOfflinePut("cache", { key, value, savedAt: new Date().toISOString() }),
        pending: () => tecOfflineGetAll("outbox"),
        flush: flushTecOfflineOutbox
      }
    });
    initCoachMarketingWorkspace(me.user, me.marketing || null);
    initCoachPrivateResources();
    initCoachLeadWorkspace(me.user, me.sessionSwitch);
    initCoachAgendaWorkspace(me.user);
    initChefCampaignTool();
    initCoachTeamChatWorkspace(me.user);
    initCoachMessagesWorkspace(me.user);
    initCoachTeamWorkspace(me.user);
    initCoachTerritoryWorkspace(me.user);
    initRecruitmentTool(me.user);
    initHealthSurveyTool(me.user);
    initOrderCalculator();
    document.querySelectorAll('[data-jump-calculator]').forEach(shortcut => shortcut.addEventListener('click', () => {
      const toggle = document.querySelector('[data-order-calc-toggle]');
      if (!toggle) return;
      if (toggle.getAttribute('aria-expanded') !== 'true') toggle.click();
      toggle.scrollIntoView({block:'center', behavior:'instant'});
      toggle.focus({preventScroll:true});
    }));
    initSurveyProductPicker();
    const orderCalcRoot = document.querySelector("[data-order-calc]");
    if (orderCalcRoot) {
      orderCalcRoot.dataset.orderCalcOwnerUserId = effectiveOwnerId;
    }
    initDecisionTool();
    const decisionRoot = document.querySelector("[data-decision-tool]");
    if (decisionRoot) {
      decisionRoot.dataset.decisionOwnerUserId = effectiveOwnerId;
    }
    initBuyerProfileTool();
    initDailyPrizeTool(me.user);
    initCoachDemoOutcomeWorkspace(me.user);
    initCoachDemoRecorder(me.demoClosePilot === true, me.demoAutoClosePilot === true);
    initTecNewClient(me.user);
  }

  const chatMessages = document.querySelector("[data-coach-chat-messages]");
  const chatForm = document.querySelector("[data-coach-chat-form]");
  const chatInput = document.querySelector("[data-coach-chat-input]");
  const chatSendButton = document.querySelector("[data-coach-chat-send]");
  const chatStatus = document.querySelector("[data-coach-chat-status]");
  const floatingChatMessages = document.querySelector("[data-coach-chat-messages-floating]");
  const floatingChatForm = document.querySelector("[data-coach-chat-form-floating]");
  const floatingChatInput = document.querySelector("[data-coach-chat-input-floating]");
  const floatingChatSendButton = document.querySelector("[data-coach-chat-send-floating]");
  const floatingChatStatus = document.querySelector("[data-coach-float-status]");
  const floatingCoachToggle = document.querySelector("[data-coach-float-toggle]");
  const floatingCoachPanel = document.querySelector("[data-coach-float-panel]");
  const floatingCoachClose = document.querySelector("[data-coach-float-close]");
  const demoStageButtons = Array.from(document.querySelectorAll("[data-coach-stage-activate]"));
  const demoStageBadge = document.querySelector("[data-coach-demo-stage-badge]");
  const demoStageName = document.querySelector("[data-coach-demo-stage-name]");
  const demoStageCopy = document.querySelector("[data-coach-demo-stage-copy]");
  const demoEventsRoot = document.querySelector("[data-coach-demo-events]");
  const portalButtons = document.querySelectorAll("[data-open-billing-portal]");
  const logoutButtons = document.querySelectorAll("[data-coach-logout]");
  const returnSessionButtons = document.querySelectorAll("[data-coach-return-session]");
  const chefSelfOpenLinks = document.querySelectorAll("[data-chef-self-open-link]");
  const chefShareButtons = document.querySelectorAll("[data-open-chef-share]");
  const contactShareButtons = document.querySelectorAll("[data-open-contact-share]");
  const chefShareModal = document.querySelector("[data-chef-share-modal]");
  const chefShareCloseButtons = document.querySelectorAll("[data-close-chef-share]");
  const chefShareUrlNodes = document.querySelectorAll("[data-chef-share-url]");
  const chefShareOpenLinks = document.querySelectorAll("[data-chef-share-open-link]");
  const chefShareQrNode = document.querySelector("[data-chef-share-qr]");
  const shareModalEyebrow = document.querySelector("[data-share-modal-eyebrow]");
  const shareModalDescription = document.querySelector("[data-share-modal-description]");
  const shareOpenLinkLabels = document.querySelectorAll("[data-share-open-link-label]");
  const copyChefLinkButton = document.querySelector("[data-copy-chef-link]");
  const nativeShareChefButton = document.querySelector("[data-native-share-chef]");
  const chefShareFeedback = document.querySelector("[data-chef-share-feedback]");
  const chefWhatsAppShareButtons = document.querySelectorAll("[data-open-chef-whatsapp-share]");
  const chefWhatsAppOpenLinks = document.querySelectorAll("[data-chef-whatsapp-open-link]");
  const chefWhatsAppUrlNodes = document.querySelectorAll("[data-chef-whatsapp-url]");
  const copyChefWhatsAppLinkButton = document.querySelector("[data-copy-chef-whatsapp-link]");
  const chefWhatsAppShareFeedback = document.querySelector("[data-chef-whatsapp-share-feedback]");
  const chefWhatsAppShareCard = document.querySelector(".coach-whatsapp-share-card");
  const contactShareOpenLinks = document.querySelectorAll("[data-contact-share-open-link]");
  const orderCalcToggle = document.querySelector("[data-order-calc-toggle]");
  const orderCalcWrap = document.querySelector("[data-order-calc-wrap]");
  const appMessage = document.querySelector("[data-coach-app-message]");
  const royalOneToggle = document.querySelector("[data-royalone-toggle]");
  const royalOnePanel = document.querySelector("[data-royalone-panel]");
  const royalOneCancelButton = document.querySelector("[data-royalone-cancel]");
  const royalOneOpenLink = document.querySelector("[data-royalone-open-link]");
  const royalOneFeedback = document.querySelector("[data-royalone-feedback]");
  const ownChefSharePath = me.profile?.chef?.sharePath || "/chef/";
  const ownChefShareUrl = buildAbsoluteAppUrl(ownChefSharePath);
  const ownChefWhatsAppShareUrl = buildAbsoluteAppUrl(me.profile?.chef?.whatsappSharePath || "/chef/whatsapp/");
  const directChefWhatsAppUrl = String(platformConfig?.whatsapp?.chefUrl || "").trim();
  const ownContactSharePath = me.profile?.contactShare?.sharePath || "";
  const ownContactShareUrl = buildAbsoluteAppUrl(ownContactSharePath);
  const ownCoachHomePath = getCoachHomePath(me.user);
  let activeChefShare = {
    label: "Agustin 2.0 Chef",
    url: ownChefShareUrl,
    qrUrl: ownChefShareUrl,
    openUrl: ownChefShareUrl,
    eyebrow: "Comparte el Chef",
    description:
      "Este QR abre directo Agustin 2.0 Chef. Despues el cliente puede guardarlo en su telefono desde la misma pagina.",
    openLabel: "Abrir Chef",
    shareText: "Te comparto Agustin 2.0 Chef para recetas y cocina saludable."
  };
  let floatingCoachMode = "idle";
  let floatingCoachArmTimeout = null;

  chefSelfOpenLinks.forEach(node => {
    node.href = ownChefShareUrl;
  });

  contactShareOpenLinks.forEach(node => {
    node.href = ownContactShareUrl || ownCoachHomePath;
  });

  const syncWhatsAppChefShare = () => {
    const enabled = Boolean(platformConfig?.whatsapp?.chefEnabled && directChefWhatsAppUrl);
    const targetUrl = enabled ? directChefWhatsAppUrl : "#";

    chefWhatsAppOpenLinks.forEach(node => {
      node.href = targetUrl;
      if (!enabled) {
        node.setAttribute("aria-disabled", "true");
        node.setAttribute("tabindex", "-1");
      } else {
        node.removeAttribute("aria-disabled");
        node.removeAttribute("tabindex");
      }
    });

    chefWhatsAppUrlNodes.forEach(node => {
      node.textContent = enabled ? ownChefWhatsAppShareUrl : "Activa WhatsApp del Chef para mostrar este QR.";
    });

    if (chefWhatsAppShareCard) {
      chefWhatsAppShareCard.classList.toggle("is-disabled", !enabled);
    }

    if (copyChefWhatsAppLinkButton) {
      copyChefWhatsAppLinkButton.disabled = !enabled;
    }

    chefWhatsAppShareButtons.forEach(button => {
      button.disabled = !enabled;
    });
  };

  if (!ownContactShareUrl) {
    contactShareButtons.forEach(button => {
      button.disabled = true;
    });
    contactShareOpenLinks.forEach(node => {
      node.setAttribute("aria-disabled", "true");
      node.href = ownCoachHomePath;
    });
  }

  if (nativeShareChefButton && typeof navigator.share !== "function") {
    nativeShareChefButton.hidden = true;
  }

  syncWhatsAppChefShare();

  const renderActiveChefShare = shareTarget => {
    activeChefShare = {
      label: String(shareTarget?.label || "Agustin 2.0 Chef").trim() || "Agustin 2.0 Chef",
      url: buildAbsoluteAppUrl(shareTarget?.url || ownChefShareUrl),
      qrUrl: buildAbsoluteAppUrl(shareTarget?.qrUrl || shareTarget?.url || ownChefShareUrl),
      openUrl: buildAbsoluteAppUrl(shareTarget?.openUrl || shareTarget?.url || ownChefShareUrl),
      eyebrow: String(shareTarget?.eyebrow || "Comparte el Chef").trim() || "Comparte el Chef",
      description:
        String(
          shareTarget?.description ||
            "Este QR abre directo Agustin 2.0 Chef. Despues el cliente puede guardarlo en su telefono desde la misma pagina."
        ).trim(),
      openLabel: String(shareTarget?.openLabel || "Abrir Chef").trim() || "Abrir Chef",
      shareText:
        String(shareTarget?.shareText || "Te comparto Agustin 2.0 Chef para recetas y cocina saludable.").trim() ||
        "Te comparto Agustin 2.0 Chef para recetas y cocina saludable."
    };

    if (shareModalEyebrow) {
      shareModalEyebrow.textContent = activeChefShare.eyebrow;
    }

    if (shareModalDescription) {
      shareModalDescription.textContent = activeChefShare.description;
    }

    chefShareUrlNodes.forEach(node => {
      node.textContent = activeChefShare.url;
    });

    chefShareOpenLinks.forEach(node => {
      node.href = activeChefShare.openUrl || activeChefShare.url;
    });

    shareOpenLinkLabels.forEach(node => {
      node.textContent = activeChefShare.openLabel;
    });

    if (chefShareQrNode) {
      chefShareQrNode.src = buildShareQrImageUrl(activeChefShare.qrUrl || activeChefShare.url);
      chefShareQrNode.alt = `Codigo QR para abrir ${activeChefShare.label}`;
    }
  };

  renderActiveChefShare(activeChefShare);

  const syncOrderCalcToggle = open => {
    if (orderCalcWrap) {
      orderCalcWrap.hidden = !open;
    }

    if (orderCalcToggle) {
      orderCalcToggle.setAttribute("aria-expanded", open ? "true" : "false");
      orderCalcToggle.textContent = open ? "Cerrar calculadora" : "Abrir calculadora";
    }

    if (open) {
      const orderCalcRoot = document.querySelector("[data-order-calc]");
      if (
        orderCalcRoot?.dataset.orderCalcSyncReady === "true" &&
        typeof orderCalcRoot.syncProductsFromSurvey === "function"
      ) {
        orderCalcRoot.syncProductsFromSurvey(getActiveCoachHealthSurveyContext());
      }
    }
  };

  syncOrderCalcToggle(false);

  if (chatMessages && floatingChatMessages) {
    floatingChatMessages.innerHTML = chatMessages.innerHTML;
    floatingChatMessages.scrollTop = floatingChatMessages.scrollHeight;
  }

  const clearFloatingCoachArmTimeout = () => {
    if (floatingCoachArmTimeout) {
      window.clearTimeout(floatingCoachArmTimeout);
      floatingCoachArmTimeout = null;
    }
  };

  const floatingCoachSurface = createFloatingCoachSurface(floatingCoachPanel);

  const syncFloatingCoachDock = nextMode => {
    if (!floatingCoachToggle || !floatingCoachPanel) {
      return;
    }

    clearFloatingCoachArmTimeout();
    floatingCoachMode = nextMode;

    floatingCoachToggle.classList.toggle("is-armed", nextMode === "armed");
    floatingCoachToggle.classList.toggle("is-open", nextMode === "open");
    floatingCoachSurface.setOpen(nextMode === "open");
    floatingCoachPanel.closest("[data-coach-float-dock]")?.classList.toggle("is-chat-open", nextMode === "open");
    floatingCoachToggle.setAttribute("aria-expanded", nextMode === "open" ? "true" : "false");

    if (nextMode === "open") {
      floatingCoachSurface.syncViewport();
      floatingCoachToggle.textContent = "Coach activo";
      window.requestAnimationFrame(() => {
        if (floatingChatMessages) {
          floatingChatMessages.scrollTop = floatingChatMessages.scrollHeight;
        }
        floatingCoachClose?.focus({ preventScroll: true });
      });
      return;
    }

    if (nextMode === "armed") {
      floatingCoachToggle.textContent = "Abrir Coach";
      floatingCoachArmTimeout = window.setTimeout(() => {
        syncFloatingCoachDock("idle");
      }, 2000);
      return;
    }

    floatingCoachToggle.textContent = "Coach";
  };

  const syncRoyalOneDock = open => {
    if (royalOnePanel) {
      royalOnePanel.hidden = !open;
    }

    if (royalOneToggle) {
      royalOneToggle.setAttribute("aria-expanded", open ? "true" : "false");
      royalOneToggle.textContent = open ? "Cerrar RoyalOne" : "RoyalOne";
    }
  };

  syncRoyalOneDock(false);
  const openCoachChat = new URLSearchParams(window.location?.search || "").get("abrirCoach") === "1";
  syncFloatingCoachDock(openCoachChat ? "open" : "idle");

  const openChefShareModal = () => {
    if (!chefShareModal) {
      return;
    }

    if (chefShareFeedback) {
      chefShareFeedback.textContent = "";
    }
    chefShareModal.hidden = false;
    document.body.classList.add("modal-open");
  };

  window.addEventListener("coach:open-chef-share", event => {
    renderActiveChefShare(event.detail || null);
    openChefShareModal();
  });

  const closeChefShareModal = () => {
    if (!chefShareModal) {
      return;
    }

    chefShareModal.hidden = true;
    document.body.classList.remove("modal-open");
  };

  const chatInputs = [chatInput, floatingChatInput].filter(Boolean);
  const chatSendButtons = [chatSendButton, floatingChatSendButton].filter(Boolean);
  const chatStatusNodes = [chatStatus, floatingChatStatus].filter(Boolean);

  const renderDemoStage = (stageId = getCoachDemoStageId()) => {
    const meta = getCoachDemoStageMeta(stageId);

    if (demoStageBadge) {
      demoStageBadge.textContent = meta.label;
    }

    if (demoStageName) {
      demoStageName.textContent = meta.label;
    }

    if (demoStageCopy) {
      demoStageCopy.textContent = meta.copy;
    }

    demoStageButtons.forEach(button => {
      button.classList.toggle("is-active", button.dataset.coachStageActivate === meta.id);
      button.setAttribute("aria-pressed", button.dataset.coachStageActivate === meta.id ? "true" : "false");
    });
  };

  const renderDemoEvents = (events = getCoachDemoEvents()) => {
    if (!demoEventsRoot) {
      return;
    }

    if (!events.length) {
      demoEventsRoot.innerHTML =
        '<div class="coach-demo-event-empty">Aun no hay actividad marcada en esta presentacion.</div>';
      return;
    }

    demoEventsRoot.innerHTML = events
      .map(
        event => `
          <div class="coach-demo-event">
            <strong>${escapeHtml(event.label || "Senal reciente")}</strong>
            <span>${escapeHtml(event.detail || "Sin detalle extra.")}</span>
          </div>
        `
      )
      .join("");
  };

  const syncDemoContextBar = detail => {
    renderDemoStage(detail?.stageId || getCoachDemoStageId());
    renderDemoEvents(Array.isArray(detail?.events) ? detail.events : getCoachDemoEvents());
  };

  window.addEventListener("coach:demo-sync", event => {
    syncDemoContextBar(event.detail || null);
  });

  demoStageButtons.forEach(button => {
    button.addEventListener("click", () => {
      const nextStage = button.dataset.coachStageActivate || COACH_DEMO_STAGE_CONFIG[0].id;
      const currentStage = getCoachDemoStageId();
      const stageMeta = getCoachDemoStageMeta(nextStage);
      setCoachDemoStageId(nextStage);
      const stageNotice = document.querySelector("[data-coach-stage-notice]");
      if (stageNotice) stageNotice.textContent = `Paso actual: ${stageMeta.label}.`;

      registerCoachDemoEvent({
        id: `stage_${stageMeta.id}`,
        label: "Paso reportado",
        detail: stageMeta.label
      });

      if (currentStage !== stageMeta.id && stageMeta.coachReply) {
        addCoachMessage(null, "assistant", stageMeta.coachReply);
      }
    });
  });

  syncDemoContextBar();

  const setCoachChatStatusText = text => {
    const safeText = String(text || "").trim() || "Listo";
    chatStatusNodes.forEach(node => {
      node.textContent = safeText;
    });
  };

  let coachVoice = null;
  let coachChatBusy = false;
  // Piloto: mientras el Coach trabaja hay un botón «Parar», y se le puede escribir otra pregunta, que espera su turno.
  // «Parar» y la cola de preguntas: vista previa (me.previewPilot), dentro del estilo nuevo.
  const coachStopButtons = me.previewPilot ? chatSendButtons.map(sendButton => {
    const stop = document.createElement("button");
    stop.type = "button";
    stop.className = "coach-stop-button";
    stop.hidden = true;
    stop.setAttribute("aria-label", "Parar la respuesta del Coach");
    stop.textContent = "Parar";
    stop.addEventListener("click", () => { sendCoachMessage.stop?.(); });
    sendButton.before(stop);
    return stop;
  }) : [];
  const toggleCoachChatBusy = loading => {
    coachChatBusy = loading;
    coachVoice?.setChatBusy(loading);
    if (chatForm) chatForm.dataset.loading = loading ? "true" : "false";
    // En el piloto el campo sigue abierto: lo que se escriba mientras tanto queda en la cola.
    if (!me.previewPilot) {
      chatInputs.forEach(input => {
        input.disabled = loading;
      });

      chatSendButtons.forEach(button => {
        button.disabled = loading;
      });
    }
    coachStopButtons.forEach(button => { button.hidden = !loading; });

    setCoachChatStatusText(loading ? "Pensando..." : "Listo");
  };

  const clearCoachChatInputs = () => {
    chatInputs.forEach(input => {
      input.value = "";
      autoResizeTextarea(input);
    });
  };

  const streamCoachChatReply = async (payload, handlers = {}) => {
    const response = await fetch(COACH_CHAT_API_URL, {
      method: "POST",
      credentials: "same-origin",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({
        ...payload,
        stream: true
      }),
      ...(handlers.signal ? { signal: handlers.signal } : {})
    });

    if (!response.ok) {
      const errorData = await response.json().catch(() => ({}));
      throw new Error(errorData.error || "No pude completar esa accion.");
    }

    if (!response.body || response.headers.get("content-type")?.includes("application/json")) {
      return await response.json().catch(() => ({}));
    }

    const decoder = new TextDecoder();
    const reader = response.body.getReader();
    let buffer = "";
    let finalPayload = null;

    const processLine = line => {
      const safeLine = String(line || "").trim();

      if (!safeLine) {
        return;
      }

      let parsed = null;

      try {
        parsed = JSON.parse(safeLine);
      } catch (error) {
        return;
      }

      if (parsed.type === "status") {
        handlers.onStatus?.(parsed.message || "");
        return;
      }

      if (parsed.type === "delta") {
        handlers.onDelta?.(parsed.content || "");
        return;
      }

      if (parsed.type === "error") {
        const detail = String(parsed.detalle?.error?.message || parsed.detalle?.message || "").trim(); throw new Error(detail ? ((parsed.error || "No pude responder en este momento.") + ": " + detail) : (parsed.error || "No pude responder en este momento."));
      }

      if (parsed.type === "done") {
        finalPayload = parsed.payload || null;
      }
    };

    while (true) {
      const { done, value } = await reader.read();

      if (done) {
        break;
      }

      buffer += decoder.decode(value, { stream: true });
      let lineBreakIndex = buffer.indexOf("\n");

      while (lineBreakIndex >= 0) {
        const nextLine = buffer.slice(0, lineBreakIndex);
        buffer = buffer.slice(lineBreakIndex + 1);
        processLine(nextLine);
        lineBreakIndex = buffer.indexOf("\n");
      }
    }

    buffer += decoder.decode();
    if (buffer.trim()) {
      processLine(buffer);
    }

    return finalPayload || {};
  };

  const sendCoachMessage = async (rawText, options = {}) => {
    const text = String(rawText || "").trim();

    if (!text) return { ok: false, reply: "" };
    if (coachChatBusy) {
      // Otra pregunta mientras el Coach trabaja: no se pierde el encargo en curso; esta espera su turno.
      // Solo lo que el vendedor escribe espera en la cola; un botón de confirmar o una nota de voz, nunca.
      const typed = !options.replyMode && !options.audioUrl && !options.displayText && !/^TEC[A-Z]+ /.test(text);
      const waiting = sendCoachMessage.queue ||= [];
      // Una pregunta que ya esperaba y encontró al Coach ocupado otra vez vuelve al frente de la cola.
      if (options.queued) return new Promise(resolve => waiting.unshift({ text, options, session: getCoachChatSessionId(), resolve }));
      if (!me.previewPilot || !typed || waiting.length >= 3) {
        return { ok: false, reply: me.previewPilot && typed ? "Ya hay tres preguntas esperando. Deja que tu Coach termine o toca «Parar»." : "El Coach todavía está contestando otra pregunta." };
      }
      const queuedHandles = addCoachMessage(chatMessages, "user", options.displayText || text);
      queuedHandles.forEach(handle => {
        const note = document.createElement("small");
        note.className = "coach-queued-note";
        note.textContent = "En cola: te contesto en cuanto termine lo anterior.";
        handle.card.appendChild(note);
      });
      clearCoachChatInputs();
      return new Promise(resolve => waiting.push({ text, options: { ...options, queued: queuedHandles }, session: getCoachChatSessionId(), resolve }));
    }
    window.TecCoachMuse?.rememberQuestion(text);
    coachVoice?.pausePlayback(null, options.replyMode === "audio");
    const userHandles = options.queued || addCoachMessage(chatMessages, "user", options.displayText || text);
    if (options.queued) options.queued.forEach(handle => handle.card.querySelector(".coach-queued-note")?.remove());
    if (options.audioUrl) coachVoice?.attachInput(userHandles, options.audioUrl, options.audioDuration);
    if (!options.queued) clearCoachChatInputs();
    toggleCoachChatBusy(true);
    setCoachChatStatusText("Conectando...");
    let assistantMessageHandles = [];
    let streamedReply = "";
    const stopper = typeof AbortController === "function" ? new AbortController() : null;
    let stoppedByUser = false;
    sendCoachMessage.stop = stopper ? () => { stoppedByUser = true; stopper.abort(); } : null;

    try {
      const answeringSession = getCoachChatSessionId();
      // Jorge's questions about a recorded visit come first: the answer is saved in its place. Anything that
      // is not an answer goes on to the normal chat.
      const visitReply = window.tecVisitQuestions?.hasPending() ? await window.tecVisitQuestions.answer(text) : null;
      if (visitReply) {
        if (answeringSession !== getCoachChatSessionId()) return {ok:false};
        assistantMessageHandles=addCoachMessage(chatMessages,"assistant",visitReply);
        if (options.replyMode==="audio") await coachVoice?.speak(visitReply,assistantMessageHandles,undefined,{verbatim:true,isCurrent:()=>answeringSession === getCoachChatSessionId()});
        return {ok:true, reply:visitReply};
      }
      const answer = window.tecVisitClose?.hasPending() ? await window.tecVisitClose.answer(text) : null;
      if (answer) {
        if (answeringSession !== getCoachChatSessionId()) return {ok:false};
        assistantMessageHandles=addCoachMessage(chatMessages,"assistant",answer.text);
        window.tecVisitClose.controls(assistantMessageHandles,answer.id,false);
        if (options.replyMode==="audio") await coachVoice?.speak(answer.text,assistantMessageHandles,undefined,{verbatim:true,isCurrent:()=>answeringSession === getCoachChatSessionId()});
        return {ok:true, reply:answer.text, hasActions:true};
      }
      const activeDemoStageMeta = getCoachDemoStageMeta(getCoachDemoStageId());
      const requestBody = {
        accountId: String(me.user.id),
        ...(me.demoClosePilot ? {closeVisitId:getTecVisitId()} : {}),
        coachPlanVersion: 1,
        coachMailVersion: 1,
        coachCalendarVersion: 1,
        coachWhatsAppVersion: 2,
        coachTimeZone: Intl.DateTimeFormat().resolvedOptions().timeZone,
        responseMode: options.replyMode === "audio" ? "audio" : "text",
        pregunta: text,
        sessionId: getCoachChatSessionId(),
        visitorId: getCoachVisitorId(),
        activeWorkspace: window.sessionStorage.getItem(COACH_WORKSPACE_TAB_KEY) || "cierre",
        activeDemoStage: activeDemoStageMeta.id,
        activeDemoStageLabel: activeDemoStageMeta.label,
        activeDemoStageCopy: activeDemoStageMeta.copy,
        recentCoachEvents: getCoachDemoEvents(),
        activeHealthSurveyId: getActiveCoachHealthSurveyContext()?.id || "",
        activeHealthSurveyContext: getActiveCoachHealthSurveyContext() || null,
        activeProgram414SheetId: getActiveCoachProgram414Context()?.sheetId || "",
        activeProgram414Context: getActiveCoachProgram414Context() || null,
        activeProgram414ReferralIndex: Number.isInteger(getActiveCoachProgram414Context()?.referralIndex)
          ? getActiveCoachProgram414Context().referralIndex
          : "",
        activeOrderCalcContext: getActiveCoachOrderCalcContext() || null,
        activeDecisionContext: getActiveCoachDecisionContext() || null,
        activeDemoOutcomeContext: getActiveCoachDemoOutcomeContext() || null,
        activeCrmRecordId: getActiveCoachCrmContext()?.id || "",
        mode: "coach",
        teamChatOwnerId: window.TecTeamChat?.getTeamOwnerId?.() || ""
      };
      const offerRoots = [chatMessages, floatingChatMessages];
      const stillMyChat = () => requestBody.accountId === String(me.user.id) && requestBody.sessionId === getCoachChatSessionId();
      if (coachAgentContexts.attach(requestBody)) retireCoachOffers(offerRoots, [], { all: true });
      assistantMessageHandles = addCoachMessage(chatMessages, "assistant", "");
      // Piloto: el androide piensa mientras el Coach trabaja y habla mientras escribe la respuesta (en llamada lo mueve la llamada).
      const coachAvatar = state => { if (me.museStylePilot && options.replyMode !== "live") window.dispatchEvent(new CustomEvent("tec:coach-avatar", { detail: { state } })); };
      if (me.museStylePilot) { showCoachWorking(assistantMessageHandles, "Pensando…"); coachAvatar("pensando"); }
      if (me.locationPilot) {
        const here = await coachPhoneLocation(text);
        if (here) requestBody.coachLocation = here;
      }
      const data = await streamCoachChatReply(requestBody, {
        signal: stopper?.signal,
        onStatus: message => {
          if (message) {
            setCoachChatStatusText(message);
            if (me.museStylePilot && !streamedReply && stillMyChat()) showCoachWorking(assistantMessageHandles, message);
            try { options.onStatus?.(message); } catch {}
          }
        },
        onDelta: chunk => {
          if (!chunk || !stillMyChat()) {
            return;
          }

          if (!streamedReply) coachAvatar("hablando");
          streamedReply += chunk;
          updateCoachMessage(assistantMessageHandles, streamedReply || "...");
        }
      });
      if (!stillMyChat()) {
        updateCoachMessage(assistantMessageHandles, "Cambiaste de cuenta o conversación.");
        return { ok: false, reply: "Cambiaste de cuenta o conversación." };
      }
      const finalReply = data.respuesta || streamedReply || "No pude responder en este momento.";

      const mailAgent = data.coachMailAgent === true;
      const actions = Array.isArray(data.coachHelpActions) ? data.coachHelpActions : [];
      // Only the agent that answered replaces its own context; general replies keep them all.
      const outcome = coachAgentContexts.record(requestBody, data, actions);
      updateCoachMessage(assistantMessageHandles, finalReply, {
        final: true,
        links: mailAgent && Array.isArray(data.coachLinks) ? data.coachLinks : [],
        actions: mailAgent ? actions.map(action => ["waOpen", "planAction", "planCall", "routeMap", "contactsAction"].includes(action?.type)
          ? { ...action, accountId: requestBody.accountId, sessionId: requestBody.sessionId }
          : data.coachOfferAgent && ["calendarSlot","calendarConfirm","calendarCancel"].includes(action?.type) ? { ...action, fromOffer: true } : action)
          : actions.filter(action => action?.type === "workspace")
      });
      retireCoachOffers(offerRoots, assistantMessageHandles.map(handle => handle?.card), outcome);
      if (mailAgent) {
        if (options.replyMode === "audio" && data.coachPrivateVoice === true) {
          const slots = actions.filter(action => action?.type === "calendarSlot" ||
            (action?.type === "planAction" && action.op === "slot"));
          const slotLabels = slots.map(action => String(action.label || "").trim()).filter(label => label && !finalReply.includes(label));
          const narration = [finalReply, ...slotLabels].join("\n");
          setCoachChatStatusText("Listo");
          await coachVoice?.speak(narration, assistantMessageHandles, undefined, { verbatim: true, isCurrent: stillMyChat });
        }
        return { ok: true, reply: finalReply, hasActions: actions.length > 0 };
      }

      if (data.profile) {
        renderCoachProfile(data.profile);
      }

      renderCoachRepLeadSummary(data.repLeadSummary || null);
      renderActiveLeadContext(data.activeLeadContext || null);
      if (data.activeHealthSurveyContext?.id) {
        setActiveCoachHealthSurveyContext(buildCoachHealthSurveyContext(data.activeHealthSurveyContext));
      }

      if (data.activeProgram414Context?.sheetId) {
        setActiveCoachProgram414Context(data.activeProgram414Context);
      }

      if (data.activeOrderCalcContext?.summary) {
        setActiveCoachOrderCalcContext(data.activeOrderCalcContext);
      }

      if (data.activeDecisionContext?.summary) {
        setActiveCoachDecisionContext(data.activeDecisionContext);
      }

      if (data.activeDemoOutcomeContext?.resultType) {
        setActiveCoachDemoOutcomeContext(data.activeDemoOutcomeContext);
      }
      if (options.replyMode === "audio") {
        setCoachChatStatusText("Listo");
        await coachVoice?.speak(finalReply, assistantMessageHandles, undefined, { isCurrent: stillMyChat });
      }
      return { ok: true, reply: finalReply, hasActions: actions.some(action => action?.type === "workspace") };
    } catch (error) {
      if (stoppedByUser) {
        // «Parar»: se queda lo que alcanzó a escribir. Nada se guarda ni se envía sin el botón de confirmar.
        const stoppedReply = streamedReply ? streamedReply + "\n\n(Lo detuviste aquí.)" : "Lo detuve. No se guardó ni se envió nada.";
        if (assistantMessageHandles.length) updateCoachMessage(assistantMessageHandles, stoppedReply, { final: true });
        else addCoachMessage(chatMessages, "assistant", stoppedReply);
        return { ok: false, reply: stoppedReply, stopped: true };
      }
      if (assistantMessageHandles.length) {
        updateCoachMessage(assistantMessageHandles, error.message || "No pude responder en este momento.");
      } else {
        addCoachMessage(chatMessages, "assistant", error.message || "No pude responder en este momento.");
      }
      return { ok: false, reply: error.message || "No pude responder en este momento." };
    } finally {
      sendCoachMessage.stop = null;
      toggleCoachChatBusy(false);
      // La siguiente pregunta en cola, si sigue siendo de esta conversación.
      const next = sendCoachMessage.queue?.shift();
      if (next) {
        if (next.session === getCoachChatSessionId()) Promise.resolve().then(() => sendCoachMessage(next.text, next.options)).then(next.resolve, () => next.resolve({ ok: false }));
        else { sendCoachMessage.queue.splice(0).forEach(item => item.resolve({ ok: false })); next.resolve({ ok: false }); }
      }
      if (me.museStylePilot && options.replyMode !== "live") window.setTimeout(() => window.dispatchEvent(new CustomEvent("tec:coach-avatar", { detail: { state: "esperando" } })), 1800);

      // En una llamada en vivo no se enfoca el campo de texto: abriría el teclado encima de la conversación.
      if (options.replyMode !== "audio" && options.replyMode !== "live") {
        if (floatingCoachMode === "open" && floatingChatInput) floatingChatInput.focus();
        else if (chatInput) chatInput.focus();
      }
    }
  };

  const coachAgentContexts = createCoachAgentContexts();
  // «Mi día»: abre el Coach con un mensaje listo para que el vendedor lo complete y lo envíe.
  window.tecAskCoach = (text, { send = false } = {}) => {
    syncFloatingCoachDock("open");
    if (send) return sendCoachMessage(String(text || ""));
    if (floatingChatInput) {
      floatingChatInput.value = String(text || "");
      autoResizeTextarea(floatingChatInput);
      floatingChatInput.focus();
    }
  };
  window.tecVisitClose =me.demoClosePilot && window.TecDemoCloseChat ? window.TecDemoCloseChat.init({
    accountId:String(me.user.id), request:apiRequest, addMessage:t=>addCoachMessage(chatMessages,"assistant",t),
    openChat:()=>syncFloatingCoachDock("open"), visitId:getTecVisitId, crmId:()=>getActiveCoachCrmContext()?.id || "",
    prepareReminder:t=>sendCoachMessage(t)
  }) : null;
  window.tecVisitQuestions = me.demoClosePilot && window.TecVisitQuestions ? window.TecVisitQuestions.init({
    accountId:String(me.user.id), request:apiRequest, addMessage:t=>addCoachMessage(chatMessages,"assistant",t),
    openChat:()=>syncFloatingCoachDock("open"), forms:[chatForm, floatingChatForm]
  }) : null;
  // Tarjetas de clientes en el chat: necesitan la cuenta para transcribir el audio y la forma de pedir datos al servidor.
  window.TecLeadCard?.init({ accountId: me.user.id, request: apiRequest });
  coachVoice = window.TecCoachVoice?.init({
    userId: me.user.id, forms: [chatForm, floatingChatForm].filter(Boolean),
    sendMessage: (text, audio) => sendCoachMessage(text, { ...audio, replyMode: "audio" })
  }) || null;
  // Llamada en vivo con la voz directa de OpenAI (piloto): la voz contesta sola y pregunta al chat del Coach
  // cuando necesita datos o una acción.
  const coachDirectVoice = me.directVoicePilot ? window.TecCoachDirectVoice?.init({
    accountId: String(me.user.id), forms: [chatForm, floatingChatForm].filter(Boolean),
    ask: (question, onStatus) => sendCoachMessage(question, { replyMode: "live", onStatus }),
    onCallChange: active => { if (active) coachVoice?.pausePlayback(); },
    // En la app de iPhone la llamada sigue sin la página: la app usa esta misma conversación del chat
    // y, al volver, aquí se muestra lo que se habló mientras tanto.
    chatSession: () => ({ sessionId: getCoachChatSessionId(), visitorId: getCoachVisitorId() }),
    showExchange: item => {
      if (!item?.question || !item?.reply) return;
      addCoachMessage(chatMessages, "user", String(item.question));
      const actions = (Array.isArray(item.actions) ? item.actions : []).map(action =>
        ["waOpen", "planAction", "planCall", "routeMap", "contactsAction"].includes(action?.type)
          ? { ...action, accountId: String(me.user.id), sessionId: getCoachChatSessionId() } : action);
      addCoachMessage(chatMessages, "assistant", String(item.reply), { actions });
    }
  }) || null : null;
  window.TecCoachMuse?.init({
    me, request: myDayRequest("tu-dia"), setWorkspace: setCoachWorkspaceTab,
    ask: text => sendCoachMessage(text), openChat: () => syncFloatingCoachDock("open"),
    addMessage: text => addCoachMessage(chatMessages, "assistant", text),
    hasVisitPending: () => Boolean(window.tecVisitQuestions?.hasPending()),
    call: coachDirectVoice ? () => { syncFloatingCoachDock("open"); coachDirectVoice.start(); } : null,
    resumeCall: coachDirectVoice ? options => { syncFloatingCoachDock("open"); coachDirectVoice.start(options); } : null,
    callActive: () => Boolean(coachDirectVoice?.active),
    callLive: () => coachDirectVoice ? coachDirectVoice.isLive() : Promise.resolve(false)
  });

  chatForm?.addEventListener("submit", event => {
    event.preventDefault();
    sendCoachMessage(chatInput?.value || "");
  });

  window.addEventListener("tec:coach-session-change", () => retireCoachOffers([chatMessages,floatingChatMessages], [], {all:true}));
  [chatMessages, floatingChatMessages].filter(Boolean).forEach(root => {
    root.addEventListener("auxclick", event => {
      const link = event.target.closest("a[data-coach-action-account]");
      if (link && (link.dataset.coachOfferStale || link.dataset.coachActionAccount !== String(me.user.id) ||
          link.dataset.coachActionSession !== getCoachChatSessionId())) event.preventDefault();
    });
    root.addEventListener("click", event => {
      const personalLink = event.target.closest("[data-coach-whatsapp-account]");
      if (personalLink) {
        if (personalLink.dataset.coachWhatsappAccount !== String(me.user.id) ||
            personalLink.dataset.coachWhatsappSession !== getCoachChatSessionId()) {
          event.preventDefault();
          setCoachChatStatusText("Vuelve a preparar el WhatsApp desde tu conversación actual.");
        }
        return;
      }
      const staleOffer = event.target.closest("[data-coach-offer-stale]");
      if (staleOffer) {
        event.preventDefault?.();
        setCoachChatStatusText("Esa opción ya no está vigente. Usa la más reciente de la conversación.");
        return;
      }
      const scopedAction = event.target.closest("[data-coach-action-account]");
      if (scopedAction) {
        if (scopedAction.dataset.coachActionAccount !== String(me.user.id) ||
            scopedAction.dataset.coachActionSession !== getCoachChatSessionId()) {
          event.preventDefault();
          setCoachChatStatusText("Abre esta opción desde la conversación donde la preparaste.");
        } else if (scopedAction.dataset.coachContactsAction) {
          event.preventDefault();
          sendCoachMessage(scopedAction.dataset.coachContactsAction, {displayText:scopedAction.textContent});
        }
        return;
      }
      const cloudButton = event.target.closest("[data-coach-wa-cloud-send]");
      if (cloudButton) {
        if (cloudButton.dataset.coachWaCloudUsed === "1") return;
        const ok = window.confirm("¿Enviar este WhatsApp desde tu línea Business?\n\nPara: " +
          cloudButton.dataset.coachWaCloudTo + "\n\n" + cloudButton.dataset.coachWaCloudText);
        if (!ok) return;
        // Un solo envío por botón; el servidor además reclama la revisión una sola vez.
        cloudButton.dataset.coachWaCloudUsed = "1";
        cloudButton.disabled = true;
        sendCoachMessage(cloudButton.dataset.coachWaCloudSend);
        return;
      }
      const planButton = event.target.closest("[data-coach-plan-action]");
      if (planButton) {
        if (planButton.dataset.coachPlanAccount !== String(me.user.id) ||
            planButton.dataset.coachPlanSession !== getCoachChatSessionId()) {
          setCoachChatStatusText("Abre una propuesta desde tu cuenta y conversación actual.");
          return;
        }
        sendCoachMessage(planButton.dataset.coachPlanAction, {displayText:planButton.textContent});
        return;
      }
      const slotButton = event.target.closest("[data-coach-calendar-choice]");
      if (slotButton) {
        sendCoachMessage(slotButton.dataset.coachCalendarChoice, { displayText: slotButton.textContent });
        return;
      }
      const mailButton = event.target.closest("[data-coach-mail-command]");
      if (mailButton) {
        sendCoachMessage(mailButton.dataset.coachMailCommand);
        return;
      }

      const actionButton = event.target.closest("[data-coach-chat-action-workspace]");

      if (!actionButton) {
        return;
      }

      const nextWorkspace = String(actionButton.dataset.coachChatActionWorkspace || "").trim();

      if (!nextWorkspace) {
        return;
      }

      setCoachWorkspaceTab(nextWorkspace);
    });
  });

  chatInput?.addEventListener("input", () => {
    autoResizeTextarea(chatInput);
  });

  chatInput?.addEventListener("keydown", event => {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      sendCoachMessage(chatInput?.value || "");
    }
  });

  floatingChatForm?.addEventListener("submit", event => {
    event.preventDefault();
    sendCoachMessage(floatingChatInput?.value || "");
  });

  floatingChatInput?.addEventListener("input", () => {
    autoResizeTextarea(floatingChatInput);
  });

  floatingChatInput?.addEventListener("keydown", event => {
    if (event.key === "Enter" && !event.shiftKey) {
      event.preventDefault();
      sendCoachMessage(floatingChatInput?.value || "");
    }
  });

  autoResizeTextarea(chatInput);
  autoResizeTextarea(floatingChatInput);

  floatingCoachToggle?.addEventListener("click", () => {
    if (floatingCoachMode === "open") {
      floatingChatInput?.focus();
      return;
    }

    if (floatingCoachMode === "armed") {
      syncFloatingCoachDock("open");
      return;
    }

    syncFloatingCoachDock("armed");
  });

  floatingCoachPanel?.addEventListener("cancel", event => {
    event.preventDefault();
    syncFloatingCoachDock("idle");
    floatingCoachToggle?.focus({ preventScroll: true });
  });
  floatingCoachPanel?.addEventListener("close", () => {
    if (floatingCoachMode === "open") syncFloatingCoachDock("idle");
  });

  floatingCoachClose?.addEventListener("click", () => {
    floatingChatInput?.blur();
    syncFloatingCoachDock("idle");
    floatingCoachToggle?.focus({ preventScroll: true });
  });

  chefShareButtons.forEach(button => {
    button.addEventListener("click", event => {
      event.preventDefault();
      renderActiveChefShare({
        label: "Agustin 2.0 Chef",
        url: ownChefShareUrl,
        eyebrow: "Comparte el Chef",
        description:
          "Este QR abre directo Agustin 2.0 Chef. Despues el cliente puede guardarlo en su telefono desde la misma pagina.",
        openLabel: "Abrir Chef",
        shareText: "Te comparto Agustin 2.0 Chef para recetas y cocina saludable."
      });
      openChefShareModal();
    });
  });

  chefWhatsAppShareButtons.forEach(button => {
    button.addEventListener("click", event => {
      event.preventDefault();

      if (!directChefWhatsAppUrl) {
        if (chefWhatsAppShareFeedback) {
          chefWhatsAppShareFeedback.textContent = "Primero activa el WhatsApp del Chef.";
        }
        return;
      }

      renderActiveChefShare({
        label: "Agustin 2.0 Chef por WhatsApp",
        url: ownChefWhatsAppShareUrl,
        qrUrl: directChefWhatsAppUrl,
        openUrl: directChefWhatsAppUrl,
        eyebrow: "Chef por WhatsApp",
        description:
          "Este QR abre directo WhatsApp, pero el link que copias o compartes sigue teniendo vista previa premium.",
        openLabel: "Abrir WhatsApp",
        shareText: "Te comparto el acceso de Agustin 2.0 Chef por WhatsApp para que empieces el chat directo."
      });
      openChefShareModal();
    });
  });

  contactShareButtons.forEach(button => {
    button.addEventListener("click", event => {
      event.preventDefault();
      renderActiveChefShare({
        label: "Subir contactos",
        url: ownContactShareUrl,
        eyebrow: "Subir contactos",
        description:
          "Este QR abre una pagina privada para subir CSV, VCF o pegar contactos. La persona decide que compartir antes de guardarlo.",
        openLabel: "Abrir pagina",
        shareText: "Te comparto una pagina privada para subir contactos de forma simple."
      });
      openChefShareModal();
    });
  });

  chefShareCloseButtons.forEach(button => {
    button.addEventListener("click", () => {
      closeChefShareModal();
    });
  });

  chefShareModal?.addEventListener("click", event => {
    if (event.target === chefShareModal) {
      closeChefShareModal();
    }
  });

  document.addEventListener("keydown", event => {
    if (event.key === "Escape" && chefShareModal && !chefShareModal.hidden) {
      closeChefShareModal();
      return;
    }

    if (event.key === "Escape" && floatingCoachPanel && !floatingCoachPanel.hidden) {
      syncFloatingCoachDock("idle");
      return;
    }

    if (event.key === "Escape" && royalOnePanel && !royalOnePanel.hidden) {
      syncRoyalOneDock(false);
    }
  });

  royalOneToggle?.addEventListener("click", () => {
    if (royalOneFeedback) {
      royalOneFeedback.textContent = "Pensado para tenerlo a la mano sin robar espacio dentro del Coach.";
    }
    const willOpen = royalOnePanel?.hidden ?? true;
    syncRoyalOneDock(willOpen);

    if (willOpen) {
      registerCoachDemoEvent({
        id: "royalone_ready",
        label: "Se preparo salida a RoyalOne",
        detail: "Ya estaban listos para intentar el pedido final."
      });
    }
  });

  document.addEventListener("click", event => {
    if (!royalOnePanel || !royalOneToggle || royalOnePanel.hidden) {
      return;
    }

    const dock = document.querySelector("[data-royalone-dock]");

    if (dock && !dock.contains(event.target)) {
      syncRoyalOneDock(false);
    }
  });

  royalOneCancelButton?.addEventListener("click", () => {
    syncRoyalOneDock(false);
  });

  copyChefLinkButton?.addEventListener("click", async () => {
    try {
      await copyTextToClipboard(activeChefShare.url);
      if (chefShareFeedback) {
        chefShareFeedback.textContent = "El link ya quedo copiado.";
      }
    } catch (error) {
      if (chefShareFeedback) {
        chefShareFeedback.textContent = "No pude copiar el link.";
      } else {
        setMessage(appMessage, "No pude copiar el link.", "error");
      }
    }
  });

  copyChefWhatsAppLinkButton?.addEventListener("click", async () => {
    if (!directChefWhatsAppUrl) {
      if (chefWhatsAppShareFeedback) {
        chefWhatsAppShareFeedback.textContent = "Primero activa el WhatsApp del Chef.";
      }
      return;
    }

    try {
      await copyTextToClipboard(ownChefWhatsAppShareUrl);
      if (chefWhatsAppShareFeedback) {
        chefWhatsAppShareFeedback.textContent = "El link de WhatsApp ya quedo copiado.";
      }
    } catch (error) {
      if (chefWhatsAppShareFeedback) {
        chefWhatsAppShareFeedback.textContent = "No pude copiar el link de WhatsApp.";
      }
    }
  });

  nativeShareChefButton?.addEventListener("click", async () => {
    try {
      await navigator.share({
        title: activeChefShare.label || "Agustin 2.0",
        text: activeChefShare.shareText || "Te comparto este acceso.",
        url: activeChefShare.url
      });
    } catch (error) {
      // noop
    }
  });

  orderCalcToggle?.addEventListener("click", () => {
    const isOpen = orderCalcWrap ? !orderCalcWrap.hidden : false;
    const willOpen = !isOpen;
    syncOrderCalcToggle(willOpen);

    if (willOpen) {
      registerCoachDemoEvent({
        id: "order_calc_open",
        label: "Se abrio calculadora de pedido",
        detail: "Ya entraron a hablar de precio, anticipo o pagos."
      });
    }
  });

  royalOneOpenLink?.addEventListener("click", () => {
    registerCoachDemoEvent({
      id: "royalone_open",
      label: "Se abrio RoyalOne",
      detail: "La demo llego al intento de pedido final."
    });
  });

  portalButtons.forEach(button => {
    button.addEventListener("click", async event => {
      event.preventDefault();
      clearMessage(appMessage);
      setButtonLoading(button, true, "Abriendo portal...");

      try {
        const data = await apiRequest("/api/coach/create-portal-session", {
          method: "POST"
        });

        window.location.href = data.url;
      } catch (error) {
        setMessage(appMessage, error.message, "error");
        setButtonLoading(button, false);
      }
    });
  });

  logoutButtons.forEach(button => {
    button.addEventListener("click", async event => {
      event.preventDefault();
      clearMessage(appMessage);
      setButtonLoading(button, true, "Cerrando...");

      try {
        window.TecSessionLock.lock();
        appPage.hidden = true;
        await clearTecCachedViewer();
        window.location.replace("/coach/login/");
      } catch (error) {
        setMessage(appMessage, error.message, "error");
        setButtonLoading(button, false);
      }
    });
  });

  returnSessionButtons.forEach(button => {
    button.addEventListener("click", async event => {
      event.preventDefault();
      clearMessage(appMessage);
      setButtonLoading(button, true, "Volviendo...");

      try {
        const data = await apiRequest("/api/coach/session/return", {
          method: "POST"
        });

        window.location.href = data.url || "/coach/app/";
      } catch (error) {
        setMessage(appMessage, error.message, "error");
        setButtonLoading(button, false);
      }
    });
  });
  return me.user;
}

async function initSuccessPage() {
  const successPage = document.querySelector("[data-coach-success-page]");

  if (!successPage) {
    return;
  }

  const statusBox = document.querySelector("[data-success-status]");
  const params = new URLSearchParams(window.location.search);
  const sessionId = params.get("session_id");

  if (!sessionId) {
    setMessage(statusBox, "No recibi el numero de sesion de Stripe. Entra por login para revisar tu cuenta.", "error");
    return;
  }

  setMessage(statusBox, "Estoy confirmando tu pago y activando tu Coach...", "info");

  try {
    const data = await apiRequest(`/api/coach/checkout-session?session_id=${encodeURIComponent(sessionId)}`);
    updateAuthTargets(data.user);

    if (hasCoachAccess(data.user)) {
      if (data.user?.subscriptionStatus === "trialing") {
        setMessage(
          statusBox,
          "Tu prueba gratis ya quedo activa. Ya puedes entrar al Coach.",
          "success"
        );
        return;
      }

      setMessage(
        statusBox,
        "Tu pago ya quedo confirmado y tu Coach esta activo. Ya puedes entrar.",
        "success"
      );
      return;
    }

    setMessage(
      statusBox,
      "Tu pago ya entro, pero la activacion todavia se esta terminando de acomodar. Intenta entrar en un momento.",
      "info"
    );
  } catch (error) {
    setMessage(statusBox, error.message, "error");
  }
}

document.addEventListener("DOMContentLoaded", () => {
  initTecOfflineStatus();
  initFaq();
  initPlanPage();
  initLoginPage();
  initCoachAppPage();
  initSuccessPage();
});
