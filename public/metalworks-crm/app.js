const TRANSIENT_STATUS_CODES = new Set([502, 503, 504]);
const GET_RETRY_DELAYS_MS = [450, 1100, 2200];
const CRM_THEME_STORAGE_KEY = "cmwf_crm_theme_v2";
const CRM_DEFAULT_SKIN = "executive-steel";
const CRM_AUTO_REFRESH_MS = 60 * 1000;
const CRM_DASHBOARD_CACHE_KEY = "cmwf_crm_dashboard_v1";
const CRM_LEAD_DETAIL_CACHE_KEY = "cmwf_crm_lead_detail_v1";
const CRM_SELECTED_LEAD_STORAGE_KEY = "cmwf_crm_selected_lead_v1";
const CRM_SELECTED_APPLICANT_STORAGE_KEY = "cmwf_crm_selected_applicant_v1";
const CRM_SELECTED_VIEW_STORAGE_KEY = "cmwf_crm_selected_view_v1";
const CRM_MOBILE_PANE_STORAGE_KEY = "cmwf_crm_mobile_pane_v1";
const CRM_CACHE_MAX_AGE_MS = 30 * 60 * 1000;
const CRM_MOBILE_BREAKPOINT_PX = 1080;
const PROSPECTOR_PASSWORD_MIN_LENGTH = 8;
const CRM_SERVICE_WORKER_PATH = "/metalworks-crm/operator-sw.js";
const CRM_SERVICE_WORKER_SCOPE = "/metalworks-crm/";
const CRM_AGENDA_BUCKET_ORDER = ["overdue", "today", "tomorrow", "this_week", "upcoming"];
const CRM_AGENDA_BUCKET_LABELS = {
  overdue: "Vencidas",
  today: "Hoy",
  tomorrow: "Mañana",
  this_week: "Esta semana",
  upcoming: "Más adelante",
};
const CRM_APPOINTMENT_TYPE_LABELS_ES = {
  job: "Trabajo",
  estimate_visit: "Visita para estimado",
  callback: "Llamada",
  followup: "Seguimiento",
};
const CRM_APPOINTMENT_STATUS_LABELS_ES = {
  scheduled: "Agendada",
  confirmed: "Confirmada",
  en_route: "En camino",
  completed: "Hecha",
  rescheduled: "Cambiada de fecha",
  canceled: "Cancelada",
};

function getAppointmentTypeLabelEs(lead = {}) {
  return CRM_APPOINTMENT_TYPE_LABELS_ES[lead?.appointmentType] || lead?.appointmentTypeLabel || "";
}

function getAppointmentStatusLabelEs(lead = {}) {
  return CRM_APPOINTMENT_STATUS_LABELS_ES[lead?.appointmentStatus] || lead?.appointmentStatusLabel || "";
}
const CRM_LEAD_SOURCE_GROUP_FALLBACK_OPTIONS = [
  { value: "thumbtack", label: "Thumbtack" },
  { value: "search_kings_google_ads", label: "Search Kings Google Ads" },
  { value: "google_ads", label: "Google Ads" },
  { value: "atlas_commercial_outreach", label: "Atlas Commercial Outreach" },
  { value: "assistant_organic", label: "Agustin 2.0 / SEO organico" },
  { value: "prospector", label: "Prospector" },
  { value: "website", label: "Website form/chat" },
  { value: "manual", label: "Manual CRM" },
  { value: "other", label: "Other / uncategorized" },
];
const CRM_BUSINESS_TIME_ZONE = "America/Chicago";
const MAX_CRM_PHOTO_FILES = 4;
const MAX_CRM_PHOTO_BYTES = 2 * 1024 * 1024;
const MAX_CRM_PHOTO_TOTAL_BYTES = 6 * 1024 * 1024;
const MIN_CRM_PHOTO_TARGET_BYTES = 320 * 1024;
const MAX_CRM_PHOTO_DIMENSION = 1600;
const crmMobileMediaQuery =
  typeof window.matchMedia === "function"
    ? window.matchMedia(`(max-width: ${CRM_MOBILE_BREAKPOINT_PX}px)`)
    : null;

function wait(ms) {
  return new Promise((resolve) => {
    window.setTimeout(resolve, ms);
  });
}

function createApiError(message = "", status = 0, retryable = false) {
  const error = new Error(message || "No pude completar esa accion.");
  error.status = status;
  error.retryable = retryable;
  return error;
}

function readStoredJson(key, fallback = null) {
  try {
    const raw = window.localStorage.getItem(key);

    if (!raw) {
      return fallback;
    }

    const parsed = JSON.parse(raw);
    return parsed ?? fallback;
  } catch {
    return fallback;
  }
}

function writeStoredJson(key, value) {
  try {
    if (value == null) {
      window.localStorage.removeItem(key);
      return;
    }

    window.localStorage.setItem(key, JSON.stringify(value));
  } catch {}
}

function getCacheEntry(key, maxAgeMs = CRM_CACHE_MAX_AGE_MS) {
  const entry = readStoredJson(key, null);

  if (!entry || typeof entry !== "object" || !entry.savedAt || !entry.data) {
    return null;
  }

  if (Date.now() - Number(entry.savedAt || 0) > maxAgeMs) {
    return null;
  }

  return entry;
}

function setCacheEntry(key, data) {
  if (!data) {
    writeStoredJson(key, null);
    return;
  }

  writeStoredJson(key, {
    savedAt: Date.now(),
    data,
  });
}

function readSelectedLeadFromQuery() {
  try {
    const params = new URLSearchParams(window.location.search || "");
    return String(params.get("lead") || "").trim();
  } catch {
    return "";
  }
}

const CRM_LOGIN_PATH = "/metalworks-crm/login/";
const CRM_CACHED_LEAD_DATA_KEYS = [
  CRM_DASHBOARD_CACHE_KEY,
  CRM_LEAD_DETAIL_CACHE_KEY,
  CRM_SELECTED_LEAD_STORAGE_KEY,
  CRM_SELECTED_APPLICANT_STORAGE_KEY,
];
const CRM_SERVICE_WORKER_READY_TIMEOUT_MS = 4000;

function clearCachedCrmLeadData() {
  void mobileTools.clean();
  CRM_CACHED_LEAD_DATA_KEYS.forEach((key) => writeStoredJson(key, null));
}

function redirectToCrmLogin() {
  clearCachedCrmLeadData();
  const returnTarget = `${window.location.pathname || ""}${window.location.search || ""}`;
  window.location.href = `${CRM_LOGIN_PATH}?next=${encodeURIComponent(returnTarget)}`;
}

function isUnauthorizedError(error) {
  return Number(error?.status || 0) === 401;
}

function syncSelectedLeadUrl(leadId = "") {
  try {
    const url = new URL(window.location.href);
    const safeLeadId = String(leadId || "").trim();

    if (safeLeadId) {
      url.searchParams.set("lead", safeLeadId);
    } else {
      url.searchParams.delete("lead");
    }

    url.searchParams.delete("open");
    const nextUrl = `${url.pathname}${url.search}${url.hash}`;
    window.history.replaceState({}, "", nextUrl);
  } catch {}
}

function formatCacheAge(savedAt = 0) {
  const ageMs = Math.max(0, Date.now() - Number(savedAt || 0));
  const minutes = Math.max(1, Math.round(ageMs / 60000));

  if (minutes < 60) {
    return `hace ${minutes} min`;
  }

  const hours = Math.max(1, Math.round(minutes / 60));
  return `hace ${hours} h`;
}

function formatAppointmentDuration(minutesValue = 0) {
  const totalMinutes = Math.max(0, Math.round(Number(minutesValue || 0)));

  if (!Number.isFinite(totalMinutes) || totalMinutes <= 0) {
    return "";
  }

  if (totalMinutes < 60) {
    return `${totalMinutes} min`;
  }

  const hours = Math.floor(totalMinutes / 60);
  const minutes = totalMinutes % 60;

  if (!minutes) {
    return `${hours} hr`;
  }

  return `${hours} hr ${minutes} min`;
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

function buildResourceQrImageUrl(pathOrUrl = "") {
  const absoluteUrl = buildAbsoluteAppUrl(pathOrUrl);

  if (!absoluteUrl) {
    return "";
  }

  return `https://api.qrserver.com/v1/create-qr-code/?size=320x320&data=${encodeURIComponent(
    absoluteUrl,
  )}`;
}

async function apiRequest(url, options = {}) {
  const method = String(options.method || "GET").toUpperCase();
  const retryDelays =
    navigator.onLine === false ? [] : Array.isArray(options.retryDelays) && options.retryDelays.length
      ? options.retryDelays
      : method === "GET"
        ? GET_RETRY_DELAYS_MS
        : [];

  if (method !== "GET" && (navigator.onLine === false || mobileTools.offline())) {
    throw createApiError("Sin conexión. No se envió nada. Vuelve a intentarlo cuando tengas señal.", 0, false);
  }
  const config = {
    method,
    credentials: "same-origin",
    headers: {
      ...(options.body ? { "Content-Type": "application/json" } : {}),
      ...(options.headers || {}),
    },
  };

  // A stalled read must not block the mobile workspace or all later polling.
  if (method === "GET" && /\/(?:leads|dashboard)(?:[/?]|$)/.test(url) && typeof AbortSignal !== "undefined" && AbortSignal.timeout) {
    config.signal = AbortSignal.timeout(15000);
  }
  if (url.endsWith("/me") && window.AbortSignal?.timeout) config.signal = AbortSignal.timeout(6500);
  if (options.body) {
    config.body = JSON.stringify(options.body);
  }

  for (let attempt = 0; attempt <= retryDelays.length; attempt += 1) {
    try {
      const response = await fetch(url, config);
      const contentType = String(response.headers.get("content-type") || "").toLowerCase();
      const data = contentType.includes("application/json")
        ? await response.json().catch(() => ({}))
        : {};

      if (!response.ok) {
        throw createApiError(
          data.error ||
            (response.status === 401
              ? "Necesitas iniciar sesion."
              : "No pude completar esa accion."),
          response.status,
          TRANSIENT_STATUS_CODES.has(response.status),
        );
      }

      return data;
    } catch (error) {
      if (config.signal?.aborted) {
        throw createApiError("La conexión está tardando. Intenta de nuevo.", 0, false);
      }
      const status = Number(error?.status || 0);
      const retryable =
        Boolean(error?.retryable) ||
        TRANSIENT_STATUS_CODES.has(status) ||
        error instanceof TypeError;

      if (attempt < retryDelays.length && retryable) {
        await wait(retryDelays[attempt]);
        continue;
      }

      if (error instanceof Error) {
        throw error;
      }

      throw createApiError("No pude completar esa accion.", status, retryable);
    }
  }

  throw createApiError("No pude completar esa accion.");
}

const METALWORKS_CONTACT = {
  companyName: "Chicago Metal Works & Fencing",
  phoneDisplay: "708 340 6162",
  phoneDigits: "7083406162",
  email: "info@cmwnf.com",
  website: "https://www.chicagometalworksandfencing.com/",
};
const DEFAULT_CLIENT_DOCUMENT_WARRANTY =
  "Chicago Metal Works & Fencing stands behind the approved scope of work. Warranty coverage and any exclusions follow the written agreement for this job.";

const ESTIMATE_COST_FIELDS = [
  "estimateMaterialsCost",
  "estimateLaborCost",
  "estimateCoatingCost",
  "estimateMiscCost",
  "estimateDiscount",
];
const CRM_LEAD_REMINDER_OPTIONS = [
  { value: 60, label: "1 hour before" },
  { value: 120, label: "2 hours before" },
  { value: 1440, label: "1 day before" },
  { value: 2880, label: "2 days before" },
];
const CRM_LEAD_REMINDER_OPTION_MAP = new Map(
  CRM_LEAD_REMINDER_OPTIONS.map((option) => [option.value, option.label]),
);
const APPLICANT_STATUS_OPTIONS = [
  { value: "new", label: "Nuevo candidato" },
  { value: "interview_requested", label: "Entrevista pedida" },
  { value: "interview_scheduled", label: "Entrevista agendada" },
  { value: "archived", label: "Archivado" },
];
const APPLICANT_NOTES_MARKER = "[Agustin Applicant Notes]";

function normalizeCrmView(value = "") {
  return String(value || "").trim().toLowerCase() === "applicants" ? "applicants" : "leads";
}

function normalizeCrmMobilePane(value = "") {
  const safeValue = String(value || "").trim().toLowerCase();

  if (safeValue === "workspace" || safeValue === "agenda" || safeValue === "more") {
    return safeValue;
  }

  return "inbox";
}

// Lead requested via ?lead= on page load (e.g. from a push notification). It stays selected
// even when the current filters hide it from the visible list.
const CRM_DEEP_LINKED_LEAD_ID = readSelectedLeadFromQuery();

const notificationView = CRM_DEEP_LINKED_LEAD_ID && new URLSearchParams(location.search).get("open");
const state = {
  me: null,
  dashboard: null,
  applicants: [],
  prospectorAdmin: {
    summary: null,
    prospectors: [],
    loginUrl: "",
    portalUrl: "",
    latestCredentials: null,
  },
  leadDetail: null,
  applicantDetail: null,
  view: notificationView ? "leads" : normalizeCrmView(readStoredJson(CRM_SELECTED_VIEW_STORAGE_KEY, "leads") || "leads"),
  mobilePane: notificationView ? "workspace" : normalizeCrmMobilePane(
    readStoredJson(CRM_MOBILE_PANE_STORAGE_KEY, "inbox") || "inbox",
  ),
  selectedLeadId:
    readSelectedLeadFromQuery() || String(readStoredJson(CRM_SELECTED_LEAD_STORAGE_KEY, "") || ""),
  selectedApplicantId: String(readStoredJson(CRM_SELECTED_APPLICANT_STORAGE_KEY, "") || ""),
  detailTab: notificationView === "sms" ? "conversation" : "contact",
  applicantDetailTab: "contact",
  filters: {
    search: "",
    status: "",
    projectType: "",
    sourceGroup: "",
  },
  applicantFilters: {
    search: "",
    status: "",
    role: "",
  },
  leadFormDirty: false,
  pushConfig: null,
  pushRegistration: null,
  pushSubscription: null,
  pushBusy: false,
  liveChatReplyBusy: false,
  manualLeadBusy: false,
  searchTimer: null,
  bindingsReady: false,
};

const summaryWrap = document.querySelector("[data-crm-summary]");
const agendaPanel = document.querySelector("[data-crm-agenda-panel]");
const agendaList = document.querySelector("[data-crm-agenda-list]");
const agendaCount = document.querySelector("[data-crm-agenda-count]");
const resourceHub = document.querySelector("[data-crm-resource-hub]");
const resourcesWrap = document.querySelector("[data-crm-resource-sections]");
const resourcesFeedback = document.querySelector("[data-crm-resource-feedback]");
const newLeadToggleButton = document.querySelector("[data-crm-new-lead-toggle]");
const manualLeadPanel = document.querySelector("[data-crm-manual-lead-panel]");
const manualLeadForm = document.querySelector("[data-crm-manual-lead-form]");
const manualLeadSaveButton = document.querySelector("[data-crm-manual-lead-save]");
const manualLeadCancelButton = document.querySelector("[data-crm-manual-lead-cancel]");
const manualLeadFeedback = document.querySelector("[data-crm-manual-lead-feedback]");
const manualLeadSourceInput = document.querySelector("[data-crm-manual-source-input]");
const mobileShell = document.querySelector("[data-crm-mobile-shell]");
const mobileShellTitle = document.querySelector("[data-crm-mobile-title]");
const mobileShellCopy = document.querySelector("[data-crm-mobile-copy]");
const mobilePaneButtons = Array.from(document.querySelectorAll("[data-crm-mobile-pane-button]"));
const mobileSecondaryMoreButton = document.querySelector(
  "[data-crm-mobile-secondary-button=\"more\"]",
);
const mobilePaneTargets = Array.from(document.querySelectorAll("[data-crm-mobile-pane-target]"));
const mobileBackButton = document.querySelector("[data-crm-mobile-back]");
const mobileCollapsibles = Array.from(document.querySelectorAll("[data-crm-mobile-collapsible]"));
const prospectorAdminWrap = document.querySelector("[data-crm-prospector-admin]");
const prospectorSummary = document.querySelector("[data-crm-prospector-summary]");
const prospectorForm = document.querySelector("[data-crm-prospector-form]");
const prospectorSaveButton = document.querySelector("[data-crm-prospector-save]");
const prospectorList = document.querySelector("[data-crm-prospector-list]");
const prospectorFeedback = document.querySelector("[data-crm-prospector-feedback]");
const prospectorCredentialsCard = document.querySelector("[data-crm-prospector-credentials]");
const prospectorCredentialsTitle = document.querySelector(
  "[data-crm-prospector-credentials-title]",
);
const prospectorCredentialsList = document.querySelector(
  "[data-crm-prospector-credentials-list]",
);
const prospectorCopyEmailButton = document.querySelector("[data-crm-prospector-copy-email]");
const prospectorCopyPasswordButton = document.querySelector(
  "[data-crm-prospector-copy-password]",
);
const prospectorCopyLoginButton = document.querySelector("[data-crm-prospector-copy-login]");
const leadList = document.querySelector("[data-crm-lead-list]");
const completedPanel = document.querySelector("[data-crm-completed-panel]");
const completedList = document.querySelector("[data-crm-completed-list]");
const completedCount = document.querySelector("[data-crm-completed-count]");
const completedEmptyState = document.querySelector("[data-crm-completed-empty]");
const emptyState = document.querySelector("[data-crm-empty-state]");
const collectionTitle = document.querySelector("[data-crm-collection-title]");
const collectionCount = document.querySelector("[data-crm-collection-count]");
const searchLabel = document.querySelector("[data-crm-search-label]");
const statusLabel = document.querySelector("[data-crm-status-label]");
const serviceLabel = document.querySelector("[data-crm-service-label]");
const sourceLabel = document.querySelector("[data-crm-source-label]");
const sourceFilterWrap = document.querySelector("[data-crm-source-filter-wrap]");
const viewButtons = Array.from(document.querySelectorAll("[data-crm-view-button]"));
const detailWrap = document.querySelector("[data-crm-detail-wrap]");
const applicantDetailWrap = document.querySelector("[data-crm-applicant-detail-wrap]");
const detailEmpty = document.querySelector("[data-crm-detail-empty]");
const detailTitle = document.querySelector("[data-crm-detail-title]");
const detailMeta = document.querySelector("[data-crm-detail-meta]");
const detailStatus = document.querySelector("[data-crm-detail-status]");
const detailForm = document.querySelector("[data-crm-detail-form]");
const detailSourceInput = document.querySelector("[data-crm-detail-source-input]");
const detailPanel = document.querySelector(".crm-detail-panel");
const openingLead = document.querySelector("[data-crm-opening-lead]");

function setOpeningLead(active) {
  if (!openingLead || !detailPanel) return;
  openingLead.hidden = !active;
  if (active) detailPanel.setAttribute("aria-busy", "true");
  else detailPanel.removeAttribute("aria-busy");
}
const mainGrid = document.querySelector(".crm-main-grid");
const detailFeedback = document.querySelector("[data-crm-detail-feedback]");
const actionFeedback = document.querySelector("[data-crm-action-feedback]");
const activityList = document.querySelector("[data-crm-activity-list]");
const globalActivityList = document.querySelector("[data-crm-global-activity]");
const globalActivitySummary = document.querySelector("[data-crm-global-activity-summary]");
const statusFilter = document.querySelector("[data-crm-status-filter]");
const serviceFilter = document.querySelector("[data-crm-service-filter]");
const sourceFilter = document.querySelector("[data-crm-source-filter]");
const atlasOutreachFilterButton = document.querySelector("[data-crm-atlas-outreach-filter]");
const searchInput = document.querySelector("[data-crm-search]");
const userChip = document.querySelector("[data-crm-user-chip]");
const refreshButton = document.querySelector("[data-crm-refresh]");
const logoutButton = document.querySelector("[data-crm-logout]");
const enablePushButton = document.querySelector("[data-crm-enable-push]");
const testPushButton = document.querySelector("[data-crm-test-push]");
const pushFeedback = document.querySelector("[data-crm-push-feedback]");
const statusInput = document.querySelector("[data-crm-detail-status-input]");
const themeBadge = document.querySelector("[data-crm-theme-badge]");
const systemStatus = document.querySelector("[data-crm-system-status]");
const callLink = document.querySelector("[data-crm-call-link]");
const textLink = document.querySelector("[data-crm-text-link]");
const customerSmsPanel = document.querySelector("[data-crm-customer-sms]");
const customerSmsStatus = customerSmsPanel?.querySelector("[data-crm-sms-status]");
const customerSmsHistory = customerSmsPanel?.querySelector("[data-crm-sms-history]");
const customerSmsForm = customerSmsPanel?.querySelector("[data-crm-sms-form]");
const customerSmsFeedback = customerSmsPanel?.querySelector("[data-crm-sms-feedback]");
const customerSmsInput = customerSmsForm?.elements.namedItem("message");
const customerSmsButton = customerSmsForm?.querySelector('button[type="submit"]');
let customerSmsThread = null;
const mapLink = document.querySelector("[data-crm-map-link]");
const emailLink = document.querySelector("[data-crm-email-link]");
const updatedAtLabel = document.querySelector("[data-crm-updated-at]");
const googleCalendarStatusLabel = document.querySelector("[data-crm-gcal-status]");
const toolsDrawer = document.querySelector("[data-crm-tools-drawer]");
const headerMenu = document.querySelector("[data-crm-header-menu]");
const markQuotedButton = document.querySelector("[data-crm-mark-quoted]");
const sendEstimateButton = document.querySelector("[data-crm-send-estimate]");
const estimateOptionsLink = document.querySelector("[data-crm-estimate-options]");
const internalCostsLink = document.querySelector("[data-crm-internal-costs]");
const documentDictation = document.querySelector("[data-crm-document-dictation]");
const dictateDocumentButton = document.querySelector("[data-crm-dictate-document]");
const prepareDocumentButton = document.querySelector("[data-crm-prepare-document]");
const documentFeedback = document.querySelector("[data-crm-document-feedback]");
const openEmailDraftButton = document.querySelector("[data-crm-open-email-draft]");
const copyEstimateButton = document.querySelector("[data-crm-copy-estimate]");
const deleteLeadButton = document.querySelector("[data-crm-delete-lead]");
const detailTabButtons = Array.from(document.querySelectorAll("[data-crm-detail-tab]"));
const detailViews = Array.from(document.querySelectorAll("[data-crm-detail-view]"));
const conversationThread = document.querySelector("[data-crm-conversation-thread]");
const conversationSummary = document.querySelector("[data-crm-conversation-summary]");
const liveChatPanel = document.querySelector("[data-crm-live-chat-panel]");
const liveChatForm = document.querySelector("[data-crm-live-chat-form]");
const liveChatSendButton = document.querySelector("[data-crm-live-chat-send]");
const liveChatFeedback = document.querySelector("[data-crm-live-chat-feedback]");
const applicantDetailTabButtons = Array.from(
  document.querySelectorAll("[data-crm-applicant-detail-tab]"),
);
const applicantDetailViews = Array.from(
  document.querySelectorAll("[data-crm-applicant-detail-view]"),
);
const applicantContact = document.querySelector('[data-crm-applicant-detail-view="contact"]');
const applicantPicker = applicantContact.querySelector("[data-crm-applicant-fields-picker]");
const applicantPickerButton = applicantContact.querySelector("[data-crm-applicant-fields-toggle]");
const applicantProfileCard = document.querySelector("[data-crm-applicant-profile-card]");
const applicantConversationThread = document.querySelector(
  "[data-crm-applicant-conversation-thread]",
);
const applicantConversationSummary = document.querySelector(
  "[data-crm-applicant-conversation-summary]",
);
const applicantActivityList = document.querySelector("[data-crm-applicant-activity-list]");
const applicantSmsForm = document.querySelector("[data-crm-applicant-sms-form]");
const applicantSmsInput = applicantSmsForm.elements.message;
const applicantSmsButton = applicantSmsForm.querySelector("button[type=submit]");
const applicantSmsNotice = document.querySelector("[data-crm-applicant-sms-notice]");
const applicantSmsFeedback = document.querySelector("[data-crm-applicant-sms-feedback]");
const applicantSmsDrafts = new Map();
let applicantSmsDraft = null;
const photoSection = document.querySelector("[data-crm-photo-section]");
const photoGrid = document.querySelector("[data-crm-photo-grid]");
const photoSummary = document.querySelector("[data-crm-photo-summary]");
const photoUploadTrigger = document.querySelector("[data-crm-photo-upload-trigger]");
const photoUploadInput = document.querySelector("[data-crm-photo-upload-input]");
const photoUploadFeedback = document.querySelector("[data-crm-photo-upload-feedback]");
const visitMore = document.querySelector("[data-visit-more]");
const visitTranscriptDialog = document.querySelector("[data-visit-transcript-dialog]");
const visitMomentDialog = document.querySelector("[data-visit-moment-dialog]");
let visitRecorder;
let visitGallery = { leadId: "", older: [], nextBefore: undefined };

function escapeHtml(value = "") {
  return String(value || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function escapeAttribute(value = "") {
  return escapeHtml(value).replace(/'/g, "&#39;");
}

function formatDate(value = "") {
  if (!value) {
    return "";
  }

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "";
  }

  return date.toLocaleString("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
    hour: "numeric",
    minute: "2-digit",
    timeZone: CRM_BUSINESS_TIME_ZONE,
  });
}

function formatDateOnly(value = "") {
  if (!value) {
    return "";
  }

  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "";
  }

  return date.toLocaleDateString("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric",
    timeZone: CRM_BUSINESS_TIME_ZONE,
  });
}

function getBusinessDateTimeParts(value = new Date()) {
  const date = value instanceof Date ? value : new Date(value);

  if (Number.isNaN(date.getTime())) {
    return null;
  }

  const formatter = new Intl.DateTimeFormat("en-US", {
    timeZone: CRM_BUSINESS_TIME_ZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  });
  const parts = formatter.formatToParts(date);
  const map = Object.fromEntries(parts.map((part) => [part.type, part.value]));

  return {
    year: Number(map.year || 0),
    month: Number(map.month || 0),
    day: Number(map.day || 0),
    hour: Number(map.hour || 0),
    minute: Number(map.minute || 0),
  };
}

function formatBusinessDayKey(parts = null) {
  if (!parts?.year || !parts?.month || !parts?.day) {
    return "";
  }

  return `${String(parts.year).padStart(4, "0")}-${String(parts.month).padStart(2, "0")}-${String(parts.day).padStart(2, "0")}`;
}

function addBusinessCalendarDays(parts = null, dayOffset = 0) {
  if (!parts?.year || !parts?.month || !parts?.day) {
    return null;
  }

  const reference = new Date(Date.UTC(parts.year, parts.month - 1, parts.day));
  reference.setUTCDate(reference.getUTCDate() + Number(dayOffset || 0));

  return {
    year: reference.getUTCFullYear(),
    month: reference.getUTCMonth() + 1,
    day: reference.getUTCDate(),
  };
}

function getAgendaBucketMeta(value = "", now = new Date()) {
  const date = value instanceof Date ? value : new Date(value);

  if (Number.isNaN(date.getTime())) {
    return {
      key: "upcoming",
      label: CRM_AGENDA_BUCKET_LABELS.upcoming,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("upcoming"),
    };
  }

  if (date.getTime() < now.getTime()) {
    return {
      key: "overdue",
      label: CRM_AGENDA_BUCKET_LABELS.overdue,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("overdue"),
    };
  }

  const todayParts = getBusinessDateTimeParts(now);
  const scheduledParts = getBusinessDateTimeParts(date);

  if (!todayParts || !scheduledParts) {
    return {
      key: "upcoming",
      label: CRM_AGENDA_BUCKET_LABELS.upcoming,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("upcoming"),
    };
  }

  const todayKey = formatBusinessDayKey(todayParts);
  const scheduledKey = formatBusinessDayKey(scheduledParts);
  const tomorrowKey = formatBusinessDayKey(addBusinessCalendarDays(todayParts, 1));
  const todayIndex = new Date(
    Date.UTC(todayParts.year, todayParts.month - 1, todayParts.day),
  ).getUTCDay();
  const weekEndKey = formatBusinessDayKey(addBusinessCalendarDays(todayParts, 6 - todayIndex));

  if (scheduledKey === todayKey) {
    return {
      key: "today",
      label: CRM_AGENDA_BUCKET_LABELS.today,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("today"),
    };
  }

  if (scheduledKey === tomorrowKey) {
    return {
      key: "tomorrow",
      label: CRM_AGENDA_BUCKET_LABELS.tomorrow,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("tomorrow"),
    };
  }

  if (scheduledKey <= weekEndKey) {
    return {
      key: "this_week",
      label: CRM_AGENDA_BUCKET_LABELS.this_week,
      order: CRM_AGENDA_BUCKET_ORDER.indexOf("this_week"),
    };
  }

  return {
    key: "upcoming",
    label: CRM_AGENDA_BUCKET_LABELS.upcoming,
    order: CRM_AGENDA_BUCKET_ORDER.indexOf("upcoming"),
  };
}

function serializeDatetimeLocalValue(value = "") {
  const safeValue = String(value || "").trim();

  if (!safeValue) {
    return "";
  }

  return safeValue;
}

function formatCurrency(value = 0) {
  const amount = Number(value || 0) || 0;
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 0,
    maximumFractionDigits: 2,
  }).format(amount);
}

function formatLeadSource(value = "") {
  const source = String(value || "").trim();
  const labels = {
    website_form: "Website form",
    website_live_chat: "Website live chat",
    assistant_chat: "Assistant chat",
    assistant_whatsapp: "WhatsApp assistant",
    assistant_chat_photo: "Assistant photo upload",
    assistant_booking: "Assistant callback",
    field_prospector: "Field prospector",
    lead_distribution_prospector: "Prospector intake",
    manual_crm_entry: "Manual CRM lead",
    search_kings_google_ads: "Search Kings Google Ads",
    google_ads_manual: "Google Ads",
    atlas_commercial_outreach: "Atlas Commercial Outreach",
    thumbtack_manual: "Thumbtack",
    other_manual: "Other / uncategorized",
  };

  return labels[source] || source.replace(/_/g, " ").trim();
}

function getLeadSourceLabel(lead = {}) {
  if (lead.sourceType === "customer_sms") return "SMS del negocio";
  if (lead.sourceType === "customer_call") return "Llamada del negocio";
  return String(lead?.sourceGroupLabel || "").trim() || formatLeadSource(lead?.sourceType || "");
}

function getLeadSourceGroupOptions(options = null) {
  const dashboardOptions = Array.isArray(options)
    ? options
    : Array.isArray(state.dashboard?.sourceOptions)
      ? state.dashboard.sourceOptions
      : [];
  const safeOptions = dashboardOptions
    .map((item) => ({
      value: String(item?.value || "").trim(),
      label: String(item?.label || "").trim(),
    }))
    .filter((item) => item.value && item.label);

  return safeOptions.length ? safeOptions : CRM_LEAD_SOURCE_GROUP_FALLBACK_OPTIONS;
}

function syncSourceGroupSelect(select, selectedValue = "", { defaultValue = "" } = {}) {
  if (!select) {
    return;
  }

  const sourceOptions = getLeadSourceGroupOptions();
  const optionValues = new Set(sourceOptions.map((item) => item.value));
  const nextValue = optionValues.has(selectedValue)
    ? selectedValue
    : optionValues.has(defaultValue)
      ? defaultValue
      : sourceOptions[0]?.value || "";

  select.innerHTML = sourceOptions
    .map(
      (item) =>
        `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`,
    )
    .join("");
  select.value = nextValue;
}

function formatApplicantSource(applicant = null) {
  const sourceLabel = String(applicant?.sourceLabel || "").trim();

  if (sourceLabel) {
    return sourceLabel;
  }

  const source = String(applicant?.sourceType || "").trim();
  const labels = {
    assistant_chat_job: "Website hiring assistant",
    assistant_whatsapp_job: "WhatsApp hiring assistant",
    whatsapp_job: "WhatsApp hiring",
  };

  return labels[source] || source.replace(/_/g, " ").trim() || "Hiring assistant";
}

function formatApplicantAnswer(value = "") {
  const normalized = String(value || "").trim().toLowerCase();

  if (!normalized) {
    return "Pendiente";
  }

  if (normalized === "yes") {
    return "Sí";
  }

  if (normalized === "no") {
    return "No";
  }

  return String(value || "").trim();
}

function normalizeLeadReminderOffsets(values = []) {
  const safeValues = Array.isArray(values) ? values : [values];
  const unique = [];
  const seen = new Set();

  safeValues.forEach((value) => {
    const minutes = Math.round(Number(value || 0));

    if (!CRM_LEAD_REMINDER_OPTION_MAP.has(minutes) || seen.has(minutes)) {
      return;
    }

    seen.add(minutes);
    unique.push(minutes);
  });

  return unique.sort((left, right) => left - right);
}

function formatLeadReminderLabel(value = 0) {
  return CRM_LEAD_REMINDER_OPTION_MAP.get(Math.round(Number(value || 0))) || "";
}

function buildLeadReminderSummary(lead = null) {
  const labels = normalizeLeadReminderOffsets(lead?.nextActionReminderOffsets || [])
    .map((value) => formatLeadReminderLabel(value))
    .filter(Boolean);

  return labels.join(" · ");
}

function syncLeadReminderInputs(offsets = []) {
  if (!detailForm) {
    return;
  }

  const selectedValues = new Set(normalizeLeadReminderOffsets(offsets));

  detailForm.querySelectorAll('input[name="nextActionReminderOffsets"]').forEach((input) => {
    input.checked = selectedValues.has(Math.round(Number(input.value || 0)));
  });
}

function stripGeneratedApplicantNotes(value = "") {
  const source = String(value || "");
  const markerIndex = source.indexOf(APPLICANT_NOTES_MARKER);

  if (markerIndex === -1) {
    return source.trim();
  }

  return source.slice(0, markerIndex).trim();
}

function truncateText(value = "", maxLength = 180) {
  const safeValue = String(value || "").trim();

  if (!safeValue || safeValue.length <= maxLength) {
    return safeValue;
  }

  return `${safeValue.slice(0, Math.max(0, maxLength - 1)).trim()}…`;
}

function buildLeadSummaryText(lead = null) {
  if (!lead) {
    return "";
  }

  if (lead.lastUserMessage) {
    return `Último mensaje: ${truncateText(lead.lastUserMessage, 140)}`;
  }

  if (lead.details) {
    return truncateText(lead.details, 140);
  }

  return "";
}

function toDatetimeLocalValue(value = "") {
  if (!value) {
    return "";
  }

  const parts = getBusinessDateTimeParts(value);
  if (!parts) {
    return "";
  }

  const year = String(parts.year).padStart(4, "0");
  const month = String(parts.month).padStart(2, "0");
  const day = String(parts.day).padStart(2, "0");
  const hours = String(parts.hour).padStart(2, "0");
  const minutes = String(parts.minute).padStart(2, "0");
  return `${year}-${month}-${day}T${hours}:${minutes}`;
}

function toDateInputValue(value = "") {
  if (!value) {
    return "";
  }

  const parts = getBusinessDateTimeParts(value);
  if (!parts) {
    return "";
  }

  const year = String(parts.year).padStart(4, "0");
  const month = String(parts.month).padStart(2, "0");
  const day = String(parts.day).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function setDetailFeedback(message = "", tone = "") {
  [detailFeedback, actionFeedback].forEach((element) => {
    if (!element) {
      return;
    }

    element.textContent = message;
    element.dataset.tone = tone;
  });
}

function setLiveChatFeedback(message = "", tone = "") {
  if (!liveChatFeedback) {
    return;
  }

  liveChatFeedback.textContent = message;
  liveChatFeedback.dataset.tone = tone;
}

function setSystemStatus(message = "", tone = "") {
  if (!systemStatus) {
    return;
  }

  systemStatus.hidden = !message;
  systemStatus.textContent = message;
  systemStatus.dataset.tone = tone;
}

function setPushFeedback(message = "", tone = "") {
  if (!pushFeedback) {
    return;
  }

  pushFeedback.textContent = message;
  pushFeedback.dataset.tone = tone;
}

function setPhotoUploadFeedback(message = "", tone = "") {
  if (!photoUploadFeedback) {
    return;
  }

  photoUploadFeedback.textContent = message;
  photoUploadFeedback.dataset.tone = tone;
}

function setManualLeadFeedback(message = "", tone = "") {
  if (!manualLeadFeedback) {
    return;
  }

  manualLeadFeedback.textContent = message;
  manualLeadFeedback.dataset.tone = tone;
}

function supportsWebPush() {
  return Boolean(
    window.isSecureContext &&
      "Notification" in window &&
      "serviceWorker" in navigator &&
      "PushManager" in window,
  );
}

function isAppleMobileDevice() {
  return /iphone|ipad|ipod/i.test(String(navigator.userAgent || ""));
}

function isStandaloneApp() {
  try {
    return (
      window.matchMedia("(display-mode: standalone)").matches ||
      window.navigator.standalone === true
    );
  } catch {
    return window.navigator.standalone === true;
  }
}

function needsHomeScreenInstallForPush() {
  return isAppleMobileDevice() && !isStandaloneApp();
}

function supportsAppBadge() {
  return Boolean("setAppBadge" in navigator || "clearAppBadge" in navigator);
}

async function clearCrmBadge() {
  if (!supportsAppBadge() || !("clearAppBadge" in navigator)) {
    return;
  }

  try {
    await navigator.clearAppBadge();
  } catch {}
}

function urlBase64ToUint8Array(value = "") {
  const padding = "=".repeat((4 - (value.length % 4)) % 4);
  const base64 = `${value}${padding}`.replace(/-/g, "+").replace(/_/g, "/");
  const rawData = window.atob(base64);
  return Uint8Array.from(rawData, (char) => char.charCodeAt(0));
}

function detectBrowserName() {
  const userAgent = String(navigator.userAgent || "");

  if (/edg\//i.test(userAgent)) return "Edge";
  if (/opr\//i.test(userAgent)) return "Opera";
  if (/chrome\//i.test(userAgent) && !/edg\//i.test(userAgent)) return "Chrome";
  if (/firefox\//i.test(userAgent)) return "Firefox";
  if (/safari\//i.test(userAgent) && !/chrome\//i.test(userAgent)) return "Safari";
  return "Browser";
}

function buildPushDeviceName() {
  const platform = String(navigator.platform || "device").trim();
  return `${detectBrowserName()} on ${platform}`.slice(0, 120);
}

function syncPushControls() {
  const hasSupport = supportsWebPush();
  const installRequired = needsHomeScreenInstallForPush();
  const permission = hasSupport ? Notification.permission : "unsupported";
  const pushConfigured = Boolean(state.pushConfig?.webPushConfigured);
  const isEnabled = Boolean(state.pushSubscription && permission === "granted");

  if (enablePushButton) {
    enablePushButton.disabled =
      state.pushBusy || !hasSupport || !pushConfigured || installRequired;
    enablePushButton.textContent = isEnabled
      ? "Alertas activas"
      : installRequired
        ? "Instala la app primero"
        : permission === "denied"
          ? "Alertas bloqueadas"
          : "Activar alertas";
  }

  if (testPushButton) {
    testPushButton.disabled = state.pushBusy || !isEnabled;
  }
}

async function registerCrmServiceWorker() {
  if (!supportsWebPush()) {
    return null;
  }

  if (state.pushRegistration) {
    return state.pushRegistration;
  }

  const registration = await navigator.serviceWorker.register(CRM_SERVICE_WORKER_PATH, {
    scope: CRM_SERVICE_WORKER_SCOPE,
  });
  // serviceWorker.ready never resolves when this page is outside the worker scope.
  state.pushRegistration = await Promise.race([
    navigator.serviceWorker.ready,
    wait(CRM_SERVICE_WORKER_READY_TIMEOUT_MS).then(() => registration),
  ]);
  registration.update().catch(() => null);
  return state.pushRegistration;
}

async function refreshExistingPushSubscription({ syncServer = false } = {}) {
  if (!supportsWebPush()) {
    state.pushSubscription = null;
    syncPushControls();
    return null;
  }

  const registration = await registerCrmServiceWorker();
  const subscription = await registration.pushManager.getSubscription();
  state.pushSubscription = subscription;

  if (
    syncServer &&
    subscription &&
    Notification.permission === "granted" &&
    state.pushConfig?.webPushConfigured
  ) {
    await apiRequest("/api/metalworks-crm/push/web/register", {
      method: "POST",
      body: {
        subscription: subscription.toJSON(),
        deviceName: buildPushDeviceName(),
        browserName: detectBrowserName(),
        notificationPath: "/metalworks-crm/",
        authorizationStatus: Notification.permission,
        notificationsEnabled: true,
      },
    });
  }

  syncPushControls();
  return subscription;
}

async function loadPushConfig({ silent = false } = {}) {
  if (needsHomeScreenInstallForPush()) {
    setPushFeedback(
      "En iPhone, añade el CRM a la pantalla de inicio y activa las alertas desde Más.",
      "muted",
    );
    syncPushControls();
    return null;
  }

  if (!supportsWebPush()) {
    setPushFeedback("This browser does not support secure push notifications.", "muted");
    syncPushControls();
    return null;
  }

  try {
    state.pushConfig = await apiRequest("/api/metalworks-crm/push/config");
    await refreshExistingPushSubscription({ syncServer: true });

    if (!state.pushConfig?.webPushConfigured && !silent) {
      setPushFeedback("", "");
    } else if (!state.pushSubscription && Notification.permission === "default" && !silent) {
      setPushFeedback("Activa alertas en Más para recibir nuevos leads.", "muted");
    } else if (Notification.permission === "denied" && !silent) {
      setPushFeedback("Las alertas están bloqueadas en este navegador.", "warning");
    } else if (state.pushSubscription && !silent) {
      setPushFeedback("Lead alerts are active on this device.", "success");
    }

    syncPushControls();
    return state.pushConfig;
  } catch (error) {
    // A browser that cannot install the alert worker should not fill the screen with its English error.
    if (!silent && error?.status) {
      setPushFeedback(error.message || "No pude cargar las alertas.", "error");
    } else {
      console.warn("[metalworks-crm] Alerts unavailable on this device", error?.message || error);
    }
    syncPushControls();
    return null;
  }
}

async function handleEnablePush() {
  if (!supportsWebPush()) {
    setPushFeedback("This browser does not support secure push notifications.", "error");
    return;
  }

  if (!state.pushConfig?.webPushConfigured || !state.pushConfig?.vapidPublicKey) {
    setPushFeedback("Web alerts still need server keys before this can work.", "warning");
    syncPushControls();
    return;
  }

  state.pushBusy = true;
  syncPushControls();
  setPushFeedback("Enabling alerts...", "muted");

  try {
    const permission = await Notification.requestPermission();

    if (permission !== "granted") {
      setPushFeedback(
        permission === "denied"
          ? "Alerts were blocked for this browser."
          : "Notification permission was not granted.",
        "warning",
      );
      return;
    }

    const registration = await registerCrmServiceWorker();
    let subscription = await registration.pushManager.getSubscription();

    if (!subscription) {
      subscription = await registration.pushManager.subscribe({
        userVisibleOnly: true,
        applicationServerKey: urlBase64ToUint8Array(state.pushConfig.vapidPublicKey),
      });
    }

    await apiRequest("/api/metalworks-crm/push/web/register", {
      method: "POST",
      body: {
        subscription: subscription.toJSON(),
        deviceName: buildPushDeviceName(),
        browserName: detectBrowserName(),
        notificationPath: "/metalworks-crm/",
        authorizationStatus: permission,
        notificationsEnabled: true,
      },
    });

    state.pushSubscription = subscription;
    setPushFeedback("Lead alerts are active on this device.", "success");
  } catch (error) {
    setPushFeedback(error.message || "I could not enable alerts on this browser.", "error");
  } finally {
    state.pushBusy = false;
    syncPushControls();
  }
}

async function handleTestPush() {
  if (!state.pushSubscription) {
    setPushFeedback("Enable alerts first on this device.", "warning");
    return;
  }

  state.pushBusy = true;
  syncPushControls();
  setPushFeedback("Sending test alert...", "muted");

  try {
    const result = await apiRequest("/api/metalworks-crm/push/test", {
      method: "POST",
    });
    setPushFeedback(result.message || "Test alert sent.", result.ok ? "success" : "warning");
  } catch (error) {
    setPushFeedback(error.message || "I could not send the test alert.", "error");
  } finally {
    state.pushBusy = false;
    syncPushControls();
  }
}

function persistThemeProfile(profile = {}, email = "") {
  setCacheEntry(CRM_THEME_STORAGE_KEY, {
    email: String(email || "").trim(),
    profile:
      profile && typeof profile === "object"
        ? {
            ...profile,
            skin: normalizeCrmSkin(profile.skin || CRM_DEFAULT_SKIN),
            themeLabel: "",
          }
        : {},
  });
}

function applyCachedTheme() {
  const entry = getCacheEntry(CRM_THEME_STORAGE_KEY, 365 * 24 * 60 * 60 * 1000);
  const cached = entry?.data;

  if (!cached?.profile) {
    return false;
  }

  applyProfileTheme(cached.profile, cached.email || "", { usePersonalTheme: false });
  return true;
}

function rememberSelectedView(view = "leads") {
  setOpeningLead(false);
  state.view = normalizeCrmView(view);
  writeStoredJson(CRM_SELECTED_VIEW_STORAGE_KEY, state.view);
  syncSelectedLeadUrl(state.view === "leads" ? state.selectedLeadId : "");
}

function rememberSelectedLead(leadId = "") {
  const nextLeadId = String(leadId || "").trim();

  if (nextLeadId !== state.selectedLeadId) {
    state.leadFormDirty = false;
  }

  state.selectedLeadId = nextLeadId;
  writeStoredJson(CRM_SELECTED_LEAD_STORAGE_KEY, state.selectedLeadId || "");
  if (state.view === "leads") {
    syncSelectedLeadUrl(state.selectedLeadId);
  }
}

function rememberSelectedApplicant(applicantId = "") {
  state.selectedApplicantId = String(applicantId || "").trim();
  writeStoredJson(CRM_SELECTED_APPLICANT_STORAGE_KEY, state.selectedApplicantId || "");
}

function normalizeCrmSkin(value = "") {
  const safeValue = String(value || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, "");

  return safeValue === CRM_DEFAULT_SKIN ? safeValue : CRM_DEFAULT_SKIN;
}

function isMobileCrmLayout() {
  if (crmMobileMediaQuery) {
    return crmMobileMediaQuery.matches;
  }

  return window.innerWidth <= CRM_MOBILE_BREAKPOINT_PX;
}

function getWorkspaceEntity() {
  return state.view === "applicants"
    ? state.applicantDetail?.applicant || null
    : state.leadDetail?.lead || null;
}

function hasWorkspaceSelection() {
  if (getWorkspaceEntity()?.id) {
    return true;
  }

  return state.view === "applicants"
    ? Boolean(state.selectedApplicantId)
    : Boolean(state.selectedLeadId);
}

function resolveMobilePane() {
  const requestedPane = normalizeCrmMobilePane(state.mobilePane);

  if (requestedPane === "workspace" && !hasWorkspaceSelection()) {
    return "inbox";
  }

  return requestedPane;
}

function rememberMobilePane(pane = "inbox") {
  state.mobilePane = normalizeCrmMobilePane(pane);
  writeStoredJson(CRM_MOBILE_PANE_STORAGE_KEY, state.mobilePane);
}

function syncMobilePaneButtons(activePane = resolveMobilePane()) {
  mobilePaneButtons.forEach((button) => {
    const paneName = normalizeCrmMobilePane(button.dataset.crmMobilePaneButton || "inbox");
    const isActive = paneName === activePane;
    button.classList.toggle("is-active", isActive);
    button.setAttribute("aria-pressed", isActive ? "true" : "false");
  });
}

function syncMobileShellCopy(activePane = resolveMobilePane()) {
  if (!mobileShellTitle) {
    return;
  }

  const workspaceEntity = getWorkspaceEntity();
  const workspaceLabel = state.view === "applicants" ? "Candidato" : "Cliente";
  document.querySelector("[data-workspace-label]").textContent = workspaceLabel;
  const titles = {
    workspace: workspaceEntity?.fullName ? truncateText(workspaceEntity.fullName, 36) : workspaceLabel,
    agenda: "Agenda",
    more: "Más",
    inbox: state.view === "applicants" ? "Candidatos" : "Leads",
  };
  mobileShellTitle.textContent = titles[activePane] || titles.inbox;

  mobilePaneButtons.forEach((button) => {
    if ((button.dataset.crmMobilePaneButton || "") === "workspace") {
      button.disabled = !hasWorkspaceSelection();
    }
  });
}

function syncMobileSecondaryActions(activePane = resolveMobilePane()) {
  if (!mobileSecondaryMoreButton) {
    return;
  }

  mobileSecondaryMoreButton.setAttribute("aria-pressed", activePane === "more" ? "true" : "false");
}

function setMobileCollapsibleDefaults({ reset = false } = {}) {
  const mobileLayout = isMobileCrmLayout();

  mobileCollapsibles.forEach((element) => {
    if (!(element instanceof HTMLDetailsElement)) {
      return;
    }

    if (!mobileLayout) {
      element.open = true;
      delete element.dataset.crmMobileInitialized;
      return;
    }

    if (reset || !element.dataset.crmMobileInitialized) {
      element.open = false;
      element.dataset.crmMobileInitialized = "true";
    }
  });
}

const paneOffsets = new Map();
let lastMobilePane = "";
let viewportFrame = 0;

function fitConversation() {
  const viewport = window.visualViewport;
  const body = document.body;
  const chatting = isMobileCrmLayout() && resolveMobilePane() === "workspace" &&
    ((state.view === "leads" && state.detailTab === "conversation" && Boolean(state.leadDetail?.lead?.id)) ||
      applicantSmsThreadVisible());
  body.toggleAttribute("data-crm-chat", chatting);
  const keyboard = chatting && viewport && viewport.scale === 1 &&
    window.innerHeight - viewport.height > 100;
  body.toggleAttribute("data-crm-keyboard", Boolean(keyboard));
  if (keyboard) {
    body.style.setProperty("--cmw-height", viewport.height + "px");
    body.style.setProperty("--cmw-top", viewport.offsetTop + "px");
  } else {
    body.style.removeProperty("--cmw-height");
    body.style.removeProperty("--cmw-top");
  }
}

function queueViewportFit() {
  if (viewportFrame || !document.body.hasAttribute("data-crm-chat")) return;
  viewportFrame = requestAnimationFrame(() => {
    viewportFrame = 0;
    const thread = customerSmsHistory;
    const atEnd = thread && thread.scrollHeight - thread.clientHeight - thread.scrollTop < 60;
    fitConversation();
    if (atEnd) thread.scrollTop = thread.scrollHeight;
  });
}

function applyMobilePaneLayout() {
  const mobileLayout = isMobileCrmLayout();

  if (!mobileLayout) {
    // On a computer the list and the customer share one screen, so "workspace" is part of Leads.
    const desktopPane = desktopPaneFor(resolveMobilePane());
    lastMobilePane = "";
    fitConversation();
    syncPhoneThreadPolling();
    delete document.body.dataset.crmMobilePane;
    delete document.body.dataset.crmMobileLayout;
    document.body.dataset.crmDesktopPane = desktopPane;
    document.body.dataset.deskView = state.view;
    mobilePaneTargets.forEach((element) => {
      element.classList.remove("crm-mobile-pane-hidden");
      element.classList.toggle(
        "crm-desktop-pane-hidden",
        desktopPaneFor(element.dataset.crmMobilePaneTarget) !== desktopPane,
      );
    });
    mainGrid?.classList.remove("crm-mobile-main-hidden");
    mainGrid?.classList.toggle("crm-desktop-pane-hidden", desktopPane !== "inbox");
    if (mobileBackButton) {
      mobileBackButton.hidden = true;
    }
    if (toolsDrawer && desktopPane === "more") {
      toolsDrawer.open = true;
    }
    setMobileCollapsibleDefaults({ reset: true });
    syncMobilePaneButtons(desktopPane);
    syncMobileShellCopy(desktopPane);
    syncMobileSecondaryActions(desktopPane);
    return;
  }

  delete document.body.dataset.deskView;
  delete document.body.dataset.crmDesktopPane;
  mobilePaneTargets.forEach((element) => element.classList.remove("crm-desktop-pane-hidden"));
  mainGrid?.classList.remove("crm-desktop-pane-hidden");

  const activePane = resolveMobilePane();

  if (activePane !== state.mobilePane) {
    rememberMobilePane(activePane);
  }

  const moving = lastMobilePane && lastMobilePane !== activePane;
  if (moving) paneOffsets.set(lastMobilePane, Math.max(0, window.scrollY));
  lastMobilePane = activePane;
  document.body.dataset.crmMobilePane = activePane;
  document.body.dataset.crmMobileLayout = "true";

  mobilePaneTargets.forEach((element) => {
    const targetPane = normalizeCrmMobilePane(element.dataset.crmMobilePaneTarget || "inbox");
    element.classList.toggle("crm-mobile-pane-hidden", targetPane !== activePane);
  });

  mainGrid?.classList.toggle(
    "crm-mobile-main-hidden",
    activePane === "more" || activePane === "agenda",
  );

  if (mobileBackButton) {
    mobileBackButton.hidden = activePane !== "workspace";
  }

  if (toolsDrawer && activePane === "more") {
    toolsDrawer.open = true;
  }

  setMobileCollapsibleDefaults();
  syncMobilePaneButtons(activePane);
  syncMobileShellCopy(activePane);
  syncMobileSecondaryActions(activePane);
  fitConversation();
  syncPhoneThreadPolling();
  if (moving) {
    window.scrollTo({ top: activePane === "workspace" ? 0 : paneOffsets.get(activePane) || 0, behavior: "instant" });
    if (phoneThreadVisible()) {
      customerSmsHistory.scrollTop = customerSmsHistory.scrollHeight;
      markPhoneThreadSeen(state.leadDetail.lead.id);
      void refreshPhoneThread();
    }
  }
}

function desktopPaneFor(pane = "") {
  const safePane = normalizeCrmMobilePane(pane);
  return safePane === "workspace" ? "inbox" : safePane;
}

function openMobileWorkspacePane() {
  // On a computer, opening a customer from Agenda or Más brings back the Leads screen.
  if (!isMobileCrmLayout() && desktopPaneFor(resolveMobilePane()) === "inbox") {
    return;
  }

  rememberMobilePane("workspace");
  applyMobilePaneLayout();
}

function getLeadDetailCache() {
  const cache = readStoredJson(CRM_LEAD_DETAIL_CACHE_KEY, {});
  return cache && typeof cache === "object" ? cache : {};
}

function persistLeadDetail(detail = null) {
  const leadId = String(detail?.lead?.id || "").trim();

  if (!leadId) {
    return;
  }

  const cache = getLeadDetailCache();
  // Keep localStorage serialization bounded even after opening many customers.
  const now = Date.now();
  const recent = Object.keys(cache).filter(id => id !== leadId).sort((a, b) => cache[b]?.savedAt - cache[a]?.savedAt);
  recent.forEach((id, index) => {
    if (index >= 24 || !cache[id]?.savedAt || now - cache[id].savedAt > CRM_CACHE_MAX_AGE_MS) delete cache[id];
  });
  cache[leadId] = {
    savedAt: Date.now(),
    data: detail,
  };
  writeStoredJson(CRM_LEAD_DETAIL_CACHE_KEY, cache);
}

function readCachedLeadDetail(leadId = "") {
  const safeLeadId = String(leadId || "").trim();

  if (!safeLeadId) {
    return null;
  }

  const entry = getLeadDetailCache()[safeLeadId];

  if (!entry?.savedAt || !entry?.data) {
    return null;
  }

  if (Date.now() - Number(entry.savedAt || 0) > CRM_CACHE_MAX_AGE_MS) {
    return null;
  }

  return entry;
}

function applyProfileTheme(profile = {}, fallbackEmail = "", { usePersonalTheme = true } = {}) {
  const skin = normalizeCrmSkin(profile.skin || CRM_DEFAULT_SKIN);
  const displayName = String(profile.displayName || fallbackEmail || "Admin").trim();
  const label = "";
  document.body.dataset.crmSkin = skin;
  if (usePersonalTheme) window.applyMetalworksPersonalTheme(profile);

  if (userChip) {
    userChip.textContent = displayName;
  }

  if (themeBadge) {
    themeBadge.hidden = !label;
    themeBadge.textContent = label || "";
  }
}

function handleCrmError(error, { fallbackMessage = "", allowRedirect = true } = {}) {
  console.error(error);

  if (Number(error?.status || 0) === 401 && allowRedirect) {
    redirectToCrmLogin();
    return;
  }

  const tone =
    TRANSIENT_STATUS_CODES.has(Number(error?.status || 0)) || error instanceof TypeError
      ? "warning"
      : "error";
  const message =
    fallbackMessage ||
    (tone === "warning"
      ? "La conexion del CRM esta inestable. Conservando el ultimo snapshot mientras vuelve."
      : error?.message || "No pude completar esa accion.");

  setSystemStatus(message, tone);
}

function buildQueryString(filters = {}) {
  const params = new URLSearchParams();

  Object.entries(filters).forEach(([key, value]) => {
    const safeValue = String(value || "").trim();
    if (safeValue) {
      params.set(key, safeValue);
    }
  });

  return params.toString();
}

function normalizeClientDocumentType(value = "") {
  return String(value || "").trim().toLowerCase() === "invoice"
    ? "invoice"
    : "estimate";
}

function getClientDocumentLabel(value = "") {
  return normalizeClientDocumentType(value) === "invoice" ? "Invoice" : "Estimate";
}

function getClientDocumentLabelEs(value = "") {
  return normalizeClientDocumentType(value) === "invoice" ? "factura" : "estimado";
}

function normalizePhoneDigits(value = "") {
  const digits = String(value || "").replace(/\D/g, "");

  if (digits.length === 11 && digits.startsWith("1")) {
    return digits.slice(1);
  }

  if (digits.length >= 10) {
    return digits.slice(0, 10);
  }

  return digits;
}

function getLeadPhoneDigits(lead = null) {
  return normalizePhoneDigits(lead?.phone || lead?.phoneDisplay || "");
}

function buildTelHref(phoneDigits = "") {
  if (!phoneDigits) {
    return "#";
  }

  return `tel:+1${phoneDigits}`;
}

function buildSmsHref(phoneDigits = "") {
  if (!phoneDigits) {
    return "#";
  }

  return `sms:+1${phoneDigits}`;
}

function renameFileExtension(fileName = "", extension = ".jpg") {
  const safeExtension = String(extension || ".jpg").startsWith(".")
    ? String(extension || ".jpg")
    : `.${String(extension || "jpg")}`;
  const baseName = String(fileName || "project-photo")
    .trim()
    .replace(/\.[A-Za-z0-9]+$/, "");

  return `${baseName || "project-photo"}${safeExtension}`;
}

function canvasToBlob(canvas, mimeType = "image/jpeg", quality = 0.82) {
  return new Promise((resolve, reject) => {
    canvas.toBlob(
      (blob) => {
        if (blob) {
          resolve(blob);
          return;
        }

        reject(new Error("Could not prepare this image for upload."));
      },
      mimeType,
      quality,
    );
  });
}

function loadImageFromFile(file) {
  return new Promise((resolve, reject) => {
    const objectUrl = URL.createObjectURL(file);
    const image = new Image();

    image.onload = () => {
      URL.revokeObjectURL(objectUrl);
      resolve(image);
    };

    image.onerror = () => {
      URL.revokeObjectURL(objectUrl);
      reject(new Error(`Could not process ${file?.name || "this image"}.`));
    };

    image.src = objectUrl;
  });
}

async function optimizeCrmPhotoFile(file, { targetBytes = MAX_CRM_PHOTO_BYTES } = {}) {
  const safeTargetBytes = Math.max(
    MIN_CRM_PHOTO_TARGET_BYTES,
    Math.min(
      MAX_CRM_PHOTO_BYTES,
      Number(targetBytes || MAX_CRM_PHOTO_BYTES) || MAX_CRM_PHOTO_BYTES,
    ),
  );

  if (!(file instanceof File)) {
    throw new Error("Could not read this image file.");
  }

  if (!String(file.type || "").startsWith("image/")) {
    throw new Error("Only image uploads are allowed.");
  }

  if (/^image\/gif$/i.test(String(file.type || ""))) {
    if (file.size <= safeTargetBytes) {
      return file;
    }

    throw new Error(`${file.name || "This image"} is too large. Please choose a smaller file.`);
  }

  if (
    file.size <= safeTargetBytes &&
    file.size <= MAX_CRM_PHOTO_BYTES &&
    !/^image\/(?:heic|heif)$/i.test(String(file.type || ""))
  ) {
    return file;
  }

  const image = await loadImageFromFile(file);
  const originalWidth = Number(image.naturalWidth || image.width || 0) || 1;
  const originalHeight = Number(image.naturalHeight || image.height || 0) || 1;
  const baseScale = Math.min(
    1,
    MAX_CRM_PHOTO_DIMENSION / Math.max(originalWidth, originalHeight),
  );
  const canvas = document.createElement("canvas");
  const context = canvas.getContext("2d", { alpha: false });

  if (!context) {
    throw new Error("This device could not prepare the image for upload.");
  }

  const dimensionScales = [1, 0.88, 0.76, 0.64, 0.52];
  const qualitySteps = [0.9, 0.82, 0.74, 0.66, 0.58, 0.5, 0.42];
  let bestBlob = null;

  for (const dimensionScale of dimensionScales) {
    const width = Math.max(1, Math.round(originalWidth * baseScale * dimensionScale));
    const height = Math.max(1, Math.round(originalHeight * baseScale * dimensionScale));

    canvas.width = width;
    canvas.height = height;
    context.fillStyle = "#ffffff";
    context.fillRect(0, 0, width, height);
    context.drawImage(image, 0, 0, width, height);

    for (const quality of qualitySteps) {
      const blob = await canvasToBlob(canvas, "image/jpeg", quality);

      if (!bestBlob || blob.size < bestBlob.size) {
        bestBlob = blob;
      }

      if (blob.size <= safeTargetBytes && blob.size <= MAX_CRM_PHOTO_BYTES) {
        return new File([blob], renameFileExtension(file.name, ".jpg"), {
          type: "image/jpeg",
          lastModified: Date.now(),
        });
      }
    }
  }

  if (bestBlob && bestBlob.size <= MAX_CRM_PHOTO_BYTES) {
    return new File([bestBlob], renameFileExtension(file.name, ".jpg"), {
      type: "image/jpeg",
      lastModified: Date.now(),
    });
  }

  throw new Error(
    `${file.name || "This image"} is still too large after compression. Try cropping it before uploading.`,
  );
}

async function prepareCrmPhotoFilesForUpload(selectedFiles = []) {
  const perFileTarget = Math.max(
    MIN_CRM_PHOTO_TARGET_BYTES,
    Math.min(
      MAX_CRM_PHOTO_BYTES,
      Math.floor(MAX_CRM_PHOTO_TOTAL_BYTES / Math.max(selectedFiles.length, 1)),
    ),
  );

  let optimizedFiles = await Promise.all(
    selectedFiles.map((file) => optimizeCrmPhotoFile(file, { targetBytes: perFileTarget })),
  );

  let totalBytes = optimizedFiles.reduce((sum, file) => sum + (Number(file?.size || 0) || 0), 0);

  if (totalBytes <= MAX_CRM_PHOTO_TOTAL_BYTES) {
    return optimizedFiles;
  }

  const tighterTarget = Math.max(MIN_CRM_PHOTO_TARGET_BYTES, Math.floor(perFileTarget * 0.82));
  optimizedFiles = await Promise.all(
    optimizedFiles.map((file) => optimizeCrmPhotoFile(file, { targetBytes: tighterTarget })),
  );
  totalBytes = optimizedFiles.reduce((sum, file) => sum + (Number(file?.size || 0) || 0), 0);

  if (totalBytes <= MAX_CRM_PHOTO_TOTAL_BYTES) {
    return optimizedFiles;
  }

  throw new Error("These photos are still too large. Try fewer photos or crop them before uploading.");
}

function buildLeadLocationQuery(lead = null) {
  const values = [lead?.addressLine, lead?.city, lead?.zipCode, lead?.location]
    .map((value) => String(value || "").trim())
    .filter(Boolean);
  const uniqueValues = [];
  const seen = new Set();

  values.forEach((value) => {
    const key = value.toLowerCase();

    if (seen.has(key)) {
      return;
    }

    seen.add(key);
    uniqueValues.push(value);
  });

  return uniqueValues.join(", ");
}

function buildMapsHref(lead = null) {
  const query = buildLeadLocationQuery(lead);

  if (!query) {
    return "#";
  }

  const userAgent = String(navigator.userAgent || "");

  if (/iphone|ipad|ipod/i.test(userAgent)) {
    return `https://maps.apple.com/?q=${encodeURIComponent(query)}`;
  }

  if (/android/i.test(userAgent)) {
    return `geo:0,0?q=${encodeURIComponent(query)}`;
  }

  return `https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(query)}`;
}

function getNumberInputValue(input) {
  const raw = String(input?.value || "").trim();
  if (!raw) {
    return 0;
  }

  const amount = Number(raw);
  return Number.isFinite(amount) ? amount : 0;
}

function hasBreakdownValues() {
  const form = detailForm?.elements;

  if (!form) {
    return false;
  }

  return ESTIMATE_COST_FIELDS.some((fieldName) =>
    String(form[fieldName]?.value || "").trim(),
  );
}

function calculateEstimateTotal(lead = null) {
  const form = detailForm?.elements;

  if (!form) {
    return Number(lead?.estimateAmount || 0) || 0;
  }

  const materials = getNumberInputValue(form.estimateMaterialsCost);
  const labor = getNumberInputValue(form.estimateLaborCost);
  const coating = getNumberInputValue(form.estimateCoatingCost);
  const misc = getNumberInputValue(form.estimateMiscCost);
  const discount = getNumberInputValue(form.estimateDiscount);
  const total = materials + labor + coating + misc - discount;
  return Math.max(0, Math.round(total * 100) / 100);
}

function syncEstimateTotalFromForm() {
  if (!detailForm?.elements?.estimateAmount) {
    return;
  }

  const amountInput = detailForm.elements.estimateAmount;
  const breakdownMode = hasBreakdownValues();

  amountInput.readOnly = breakdownMode;
  amountInput.dataset.mode = breakdownMode ? "auto" : "manual";

  if (breakdownMode) {
    amountInput.value = calculateEstimateTotal(state.leadDetail?.lead).toFixed(2);
  }
}

function getInvoiceValidationMessage(snapshot = null) {
  const safeSnapshot = snapshot || buildEstimateSnapshot();

  if (safeSnapshot.deposit > 0 && safeSnapshot.total <= 0) {
    return "Add the total before recording the amount collected.";
  }

  if (safeSnapshot.deposit > safeSnapshot.total) {
    return "Amount collected can't be higher than the total.";
  }

  return "";
}

function buildEstimateSnapshot() {
  const lead = state.leadDetail?.lead || {};
  const form = detailForm?.elements;
  const breakdownMode = hasBreakdownValues();
  const documentType = normalizeClientDocumentType(
    form?.clientDocumentType?.value || lead.clientDocumentType || "estimate",
  );
  const total = breakdownMode
    ? calculateEstimateTotal(lead)
    : Number(form?.estimateAmount?.value || lead.estimateAmount || 0) || 0;
  const deposit = Math.max(
    0,
    Math.round(
      (Number(form?.invoiceDepositAmount?.value || lead.invoiceDepositAmount || 0) || 0) * 100,
    ) / 100,
  );
  const balanceDue = Math.max(0, Math.round((total - deposit) * 100) / 100);

  return {
    documentType,
    documentLabel: getClientDocumentLabel(documentType),
    fullName: String(form?.fullName?.value || lead.fullName || "").trim(),
    firstName:
      String(form?.fullName?.value || lead.fullName || "")
        .trim()
        .split(/\s+/)
        .filter(Boolean)[0] || "there",
    phoneDisplay: String(form?.phoneDisplay?.value || lead.phoneDisplay || lead.phone || "").trim(),
    email: String(form?.email?.value || lead.email || "").trim(),
    projectType: String(form?.projectType?.value || lead.projectType || "").trim(),
    projectLabel: String(form?.projectType?.value || lead.projectType || "").trim() || "metal work project",
    location: String(form?.location?.value || lead.location || lead.addressLine || "").trim(),
    internalTitle: String(form?.estimateTitle?.value || lead.estimateTitle || "").trim(),
    internalScope: String(form?.estimateScope?.value || lead.estimateScope || "").trim(),
    internalNotes: String(form?.estimateNotes?.value || lead.estimateNotes || "").trim(),
    description:
      String(
        form?.clientDocumentDescription?.value ||
          lead.clientDocumentDescription ||
          "",
      ).trim(),
    warranty:
      String(
        form?.clientDocumentWarranty?.value ||
          lead.clientDocumentWarranty ||
          DEFAULT_CLIENT_DOCUMENT_WARRANTY,
      ).trim(),
    workDate:
      String(form?.clientDocumentWorkDate?.value || "").trim() ||
      toDateInputValue(lead.clientDocumentWorkDate || lead.nextActionAt || ""),
    validUntil:
      String(form?.estimateValidUntil?.value || "").trim() ||
      toDateInputValue(lead.estimateValidUntil || ""),
    total,
    deposit,
    balanceDue,
  };
}

function setDetailTab(tab = "contact") {
  const nextTab = String(tab || "contact").trim() || "contact";
  const changed = nextTab !== state.detailTab;
  state.detailTab = nextTab;

  detailTabButtons.forEach((button) => {
    const isActive = String(button.dataset.crmDetailTab || "") === nextTab;
    button.classList.toggle("is-active", isActive);
    button.setAttribute("aria-pressed", isActive ? "true" : "false");
  });

  detailViews.forEach((view) => {
    const viewName = String(view.dataset.crmDetailView || "").trim();
    view.hidden = viewName !== nextTab;
  });

  fitConversation();
  if (changed && isMobileCrmLayout() && resolveMobilePane() === "workspace") {
    window.scrollTo({ top: 0, behavior: "instant" });
  }
  // A dashboard refresh must not drag someone away from an older message.
  if (phoneThreadVisible() && (changed || !phoneThreadTimer)) {
    if (customerSmsHistory) customerSmsHistory.scrollTop = customerSmsHistory.scrollHeight;
    void refreshPhoneThread();
    markPhoneThreadSeen(state.leadDetail?.lead?.id || "");
  }
  syncPhoneThreadPolling();
}

const CRM_PHONE_THREAD_POLL_MS = 10000;
const CRM_TIME_ZONE = "America/Chicago";
const customerSmsNotice = customerSmsPanel?.querySelector("[data-crm-sms-notice]");
const messagesBadge = document.querySelector("[data-crm-messages-badge]");
let customerCallsCache = { leadId: "", calls: [] };
let phoneThreadTimer = 0;
let phoneThreadHtml = "";
let callsLoadingFor = null;

const chicagoDay = new Intl.DateTimeFormat("en-CA", { timeZone: CRM_TIME_ZONE });
const chicagoTime = new Intl.DateTimeFormat("es-MX", { timeZone: CRM_TIME_ZONE, hour: "numeric", minute: "2-digit" });
function chicagoDayKey(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "";
  return chicagoDay.format(date);
}

function formatPhoneDay(value) {
  const key = chicagoDayKey(value);
  if (!key) return "";
  const today = chicagoDayKey(Date.now());
  const yesterday = chicagoDayKey(Date.now() - 86400000);
  if (key === today) return "Hoy";
  if (key === yesterday) return "Ayer";
  return new Date(value).toLocaleDateString("es-MX", {
    timeZone: CRM_TIME_ZONE, weekday: "short", day: "numeric", month: "short",
  });
}

function formatPhoneTime(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "";
  return chicagoTime.format(date);
}

function formatUsPhone(value = "") {
  const digits = String(value || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
  return digits.length === 10 ? `(${digits.slice(0, 3)}) ${digits.slice(3, 6)}-${digits.slice(6)}` : String(value || "");
}

function formatCallDuration(seconds = 0) {
  const total = Math.max(0, Math.round(Number(seconds) || 0));
  if (!total) return "";
  if (total < 60) return `${total} s`;
  return `${Math.round(total / 60)} min`;
}

function phoneThreadSeenKey(leadId) {
  return `crm-thread-seen:${leadId}`;
}

function markPhoneThreadSeen(leadId) {
  if (!leadId) return;
  document.querySelectorAll(`.crm-thread-row[data-lead-id="${CSS.escape(leadId)}"]`)
    .forEach((element) => element.classList.remove("is-unread"));
  try {
    localStorage.setItem(phoneThreadSeenKey(leadId), new Date().toISOString());
  } catch {
    // Private browsing can block storage; the badge simply stays.
  }
  syncMessagesBadge();
}

function syncMessagesBadge() {
  if (!messagesBadge) return;
  const leadId = state.leadDetail?.lead?.id || "";
  const messages = customerSmsThread?.leadId === leadId ? customerSmsThread.messages || [] : [];
  let seenAt = 0;
  try {
    seenAt = Date.parse(localStorage.getItem(phoneThreadSeenKey(leadId)) || "") || 0;
  } catch {
    seenAt = 0;
  }
  const unread = state.detailTab === "conversation" ? 0
    : messages.filter((message) => message.direction === "incoming" && Date.parse(message.createdAt) > seenAt).length;
  messagesBadge.hidden = !unread;
  messagesBadge.textContent = unread > 9 ? "9+" : String(unread || "");
}

function renderPhoneBubbleMedia(media = []) {
  return media.length
    ? `<span class="crm-bubble-media">${media.map((item) => `
        <a href="${escapeAttribute(item.url)}" target="_blank" rel="noreferrer">
          <img src="${escapeAttribute(item.url)}" alt="${escapeAttribute(item.fileName || "Foto adjunta al mensaje")}" loading="lazy" />
        </a>`).join("")}</span>`
    : "";
}

function renderPhoneThreadItem(kind, item, leadId = state.leadDetail?.lead?.id || "") {
  const time = formatPhoneTime(item.createdAt);
  if (kind === "call") {
    const outbound = item.direction === "outbound";
    // The phone did pick up, but the recording caught no talk: a short cut-off call or a voicemail.
    // It still counts as answered, so it never reads as a call nobody took.
    const silent = !outbound && item.status === "completed" && !item.transcript &&
      item.summary === "No se detectó conversación en el audio.";
    const answered = item.status === "completed";
    const duration = formatCallDuration(item.duration);
    const ringing = ["calling", "connecting"].includes(item.status);
    const receptionist = { answered: " · la atendió Sofía", transferred: " · pasó a la recepcionista",
      unanswered: " · la recepcionista no contestó" }[item.receptionist] || "";
    const label = outbound
      ? answered ? `Llamada a cliente${item.staffName ? ` · ${item.staffName}` : ""}`
        : ringing ? "Llamando…" : "Llamada a cliente sin contestar"
      : silent ? "Llamada contestada, pero corta"
        : answered ? "Llamada contestada" : ringing ? "Llamada entrando…" : `Llamada perdida${receptionist}`;
    const title = `${label}${duration ? ` · ${duration}` : ""}`;
    const summary = silent ? "La grabación no alcanzó a captar conversación." : item.summary || (item.processingFailed ? "La transcripción quedó pendiente de revisión."
      : item.recording ? "Preparando el resumen de la llamada…" : "");
    const audioUrl = `/api/metalworks-crm/leads/${encodeURIComponent(leadId)}/customer-calls/${encodeURIComponent(item.id)}/audio`;
    return `<article data-call-key="${escapeAttribute(item.id)}" class="crm-phone-call${answered ? "" : " is-missed"}">
      <p class="crm-phone-call-title"><span aria-hidden="true">${answered ? "📞" : "☎️"}</span> ${escapeHtml(title)} <small>${escapeHtml(time)}</small></p>
      ${summary ? `<p>${escapeHtml(summary)}</p>` : ""}
      ${item.recording ? `<audio controls preload="none" aria-label="Grabación de la llamada" src="${escapeAttribute(audioUrl)}"></audio>` : ""}
      ${item.transcript ? `<details><summary>Ver transcripción</summary><p>${escapeHtml(item.transcript).replace(/\n/g, "<br>")}</p></details>` : ""}
    </article>`;
  }
  if (kind === "agent") {
    const label = item.meta?.apiKeyLabel || "Asistente";
    const body = String(item.body || "").trim();
    return `<p class="crm-phone-system"><span aria-hidden="true">🤖</span> ${escapeHtml(label)}: ${escapeHtml(item.title || "Actividad")}${
      body ? ` — ${escapeHtml(body.length > 140 ? `${body.slice(0, 140)}…` : body)}` : ""} <small>${escapeHtml(time)}</small></p>`;
  }
  const incoming = item.direction === "incoming";
  const media = Array.isArray(item.media) ? item.media : [];
  const onlyMediaNote = media.length && /^El cliente envió un archivo por MMS\.?$/.test(String(item.text || "").trim());
  const text = onlyMediaNote ? "" : escapeHtml(item.text || "").replace(/\n/g, "<br>");
  const failed = ["failed", "undelivered", "canceled"].includes(item.status);
  const meta = incoming
    ? time
    : [item.sender, customerSmsStatusLabels[item.status] || "Procesando", time].filter(Boolean).join(" · ");
  return `<div class="crm-bubble-row ${incoming ? "is-in" : "is-out"}${failed ? " is-failed" : ""}">
    <div class="crm-bubble">${renderPhoneBubbleMedia(media)}${text ? `<span>${text}</span>` : ""}</div>
    <span class="crm-bubble-meta">${escapeHtml(meta)}</span>
  </div>`;
}

function renderPhoneThread() {
  const lead = state.leadDetail?.lead;
  if (!customerSmsHistory || !lead?.id) return;
  const items = [];
  if (customerSmsThread?.leadId === lead.id) {
    (customerSmsThread.messages || []).forEach((item) => items.push({ kind: "sms", item }));
  }
  if (customerCallsCache.leadId === lead.id) {
    // A call the staff member never picked up never reached the customer.
    customerCallsCache.calls.filter((item) => !String(item.status || "").startsWith("staff-"))
      .forEach((item) => items.push({ kind: "call", item }));
  }
  (state.leadDetail?.activity || []).forEach((item) => {
    if (item?.meta?.via === "api") items.push({ kind: "agent", item });
  });
  items.sort((a, b) => (Date.parse(a.item.createdAt) || 0) - (Date.parse(b.item.createdAt) || 0));

  let lastDay = "";
  const html = items.length
    ? items.map(({ kind, item }) => {
        const day = formatPhoneDay(item.createdAt);
        const separator = day && day !== lastDay ? `<p class="crm-phone-day">${escapeHtml(day)}</p>` : "";
        lastDay = day || lastDay;
        return separator + renderPhoneThreadItem(kind, item);
      }).join("")
    : '<p class="crm-phone-empty">Todavía no hay textos ni llamadas con este cliente por la línea del negocio.</p>';
  const signature = `${lead.id}|${html}`;
  syncMessagesBadge();
  // Re-rendering the same thread would stop a recording that is playing.
  if (signature === phoneThreadHtml) return;
  const sameLead = phoneThreadHtml.startsWith(`${lead.id}|`);
  const nearBottom = customerSmsHistory.scrollHeight - customerSmsHistory.scrollTop - customerSmsHistory.clientHeight < 120;
  phoneThreadHtml = signature;
  // Preserve the open transcript and keep existing audio nodes attached on new messages.
  const next = document.createElement("template");
  next.innerHTML = html;
  if (!sameLead) {
    customerSmsHistory.replaceChildren(next.content);
  } else {
    const cards = new Map([...customerSmsHistory.querySelectorAll("[data-call-key]")].map(card => [card.dataset.callKey, card]));
    let cursor = customerSmsHistory.firstElementChild;
    for (const node of [...next.content.children]) {
      const old = cards.get(node.dataset.callKey);
      if (old?.querySelector("details[open]")) node.querySelector("details")?.setAttribute("open", "");
      if (cursor?.isEqualNode(node)) {
        cursor = cursor.nextElementSibling;
      } else if (old && old.parentNode === customerSmsHistory && old.isEqualNode(node)) {
        // Only reach forward. Remove superseded rows before an unchanged call.
        if (cursor && (cursor.compareDocumentPosition(old) & Node.DOCUMENT_POSITION_FOLLOWING)) {
          while (cursor !== old) {
            const obsolete = cursor;
            cursor = cursor.nextElementSibling;
            obsolete.remove();
          }
          cursor = old.nextElementSibling;
        } else {
          customerSmsHistory.insertBefore(node, cursor);
        }
      } else {
        customerSmsHistory.insertBefore(node, cursor);
      }
    }
    while (cursor) {
      const obsolete = cursor;
      cursor = cursor.nextElementSibling;
      obsolete.remove();
    }
  }
  if (!sameLead || nearBottom) customerSmsHistory.scrollTop = customerSmsHistory.scrollHeight;
}

// Llamar rings the staff member's own cell from the business line, then connects the customer,
// so customers always see (708) 340-6162 and the call lands in the thread with its summary.
const CALL_STAFF_OPTIONS = [
  { key: "agustin", name: "Agustín", phone: "(773) 798-4107" },
  { key: "rigoberto", name: "Rigoberto", phone: "(708) 731-6762" },
  { key: "daniel", name: "Daniel", phone: "(312) 848-7671" },
];
const CALL_STAFF_STORAGE_KEY = "cmwf-call-staff";
let callToastTimer = 0;

function getSavedCallStaff() {
  try {
    const key = localStorage.getItem(CALL_STAFF_STORAGE_KEY) || "";
    return CALL_STAFF_OPTIONS.some((option) => option.key === key) ? key : "";
  } catch {
    return "";
  }
}

function pickCallStaff() {
  return new Promise((resolve) => {
    const dialog = document.createElement("dialog");
    dialog.className = "crm-call-sheet";
    const saved = getSavedCallStaff();
    dialog.innerHTML = `<form method="dialog">
      <h3>¿A qué celular te llamamos?</h3>
      <p>Al tocar Llamar, la línea del negocio te llama primero. Contestas, oprimes cualquier número y marca al cliente desde el (708) 340-6162. Se guarda en este aparato.</p>
      ${CALL_STAFF_OPTIONS.map((option) => `<button type="submit" value="${option.key}" class="crm-call-sheet-option${option.key === saved ? " is-active" : ""}">
        <strong>${escapeHtml(option.name)}</strong><span>${escapeHtml(option.phone)}</span></button>`).join("")}
      <button type="submit" value="" class="crm-call-sheet-cancel">Cancelar</button>
    </form>`;
    dialog.addEventListener("close", () => {
      const key = dialog.returnValue;
      dialog.remove();
      if (key) {
        try { localStorage.setItem(CALL_STAFF_STORAGE_KEY, key); } catch { /* Ask again next time. */ }
      }
      resolve(CALL_STAFF_OPTIONS.some((option) => option.key === key) ? key : "");
    });
    document.body.appendChild(dialog);
    dialog.showModal();
  });
}

function showCallToast(message, tone = "") {
  let toast = document.querySelector("[data-crm-call-toast]");
  if (!toast) {
    toast = document.createElement("p");
    toast.className = "crm-call-toast";
    toast.dataset.crmCallToast = "";
    toast.setAttribute("role", "status");
    document.body.appendChild(toast);
  }
  toast.textContent = message;
  toast.dataset.tone = tone;
  toast.hidden = false;
  clearTimeout(callToastTimer);
  callToastTimer = setTimeout(() => { toast.hidden = true; }, tone === "error" ? 9000 : 12000);
}

async function startBusinessCall(leadId) {
  const staff = getSavedCallStaff() || await pickCallStaff();
  if (!staff) return;
  showCallToast("Pidiendo la llamada…");
  try {
    const result = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(leadId)}/customer-calls/outbound`, {
      method: "POST",
      body: { staff },
    });
    showCallToast(`Te estamos llamando, ${result.staffName}. Contesta y oprime cualquier número para conectar al cliente.`, "success");
    if (state.leadDetail?.lead?.id === leadId) setTimeout(() => refreshCustomerCalls(), 5000);
  } catch (error) {
    showCallToast(error.message || "No se pudo hacer la llamada.", "error");
  }
}

document.addEventListener("click", (event) => {
  const trigger = event.target.closest?.("[data-crm-business-call]");
  if (!trigger?.dataset.crmBusinessCall) return;
  event.preventDefault();
  event.stopPropagation();
  if (trigger.classList.contains("is-disabled")) return;
  startBusinessCall(trigger.dataset.crmBusinessCall);
}, true);

document.querySelector("[data-crm-call-staff-change]")?.addEventListener("click", async () => {
  const key = await pickCallStaff();
  const option = CALL_STAFF_OPTIONS.find((item) => item.key === key);
  if (option) showCallToast(`Listo: Llamar te marcará a ti, ${option.name}, al ${option.phone}.`, "success");
});

async function refreshCustomerCalls() {
  const lead = state.leadDetail?.lead;
  const owner = customerSmsThread;
  if (!lead?.id || !owner || callsLoadingFor === owner) return;
  callsLoadingFor = owner;
  try {
    const { calls } = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(lead.id)}/customer-calls`);
    if (state.leadDetail?.lead?.id !== lead.id || owner !== customerSmsThread) return;
    customerCallsCache = { leadId: lead.id, calls: Array.isArray(calls) ? calls : [] };
    renderPhoneThread();
  } catch {
    // The thread keeps the calls it already had; the next refresh tries again.
  } finally {
    if (callsLoadingFor === owner) callsLoadingFor = null;
  }
}

const customerSmsStatusLabels = {
  sending: "Enviando", accepted: "Enviado", queued: "Enviado", sent: "Enviado",
  delivered: "Entregado", failed: "No se entregó", undelivered: "No se entregó", canceled: "Cancelado",
  unknown: "Por confirmar",
};

function resetCustomerSms(leadId) {
  customerSmsThread = { leadId, loading: false, sending: false, recipient: "", requestId: "", messages: [] };
  customerCallsCache = { leadId: "", calls: [] };
  phoneThreadHtml = "";
  customerSmsForm?.reset();
  if (!customerSmsPanel) return;
  customerSmsInput.readOnly = false;
  customerSmsInput.style.height = "";
  customerSmsForm.hidden = true;
  customerSmsHistory.replaceChildren();
  customerSmsFeedback.textContent = "";
  customerSmsStatus.textContent = "";
  if (customerSmsNotice) customerSmsNotice.hidden = true;
  syncMessagesBadge();
}

function setCustomerSmsNotice(message = "") {
  if (!customerSmsNotice) return;
  customerSmsNotice.hidden = !message;
  customerSmsNotice.textContent = message;
}

async function refreshCustomerSms() {
  const lead = state.leadDetail?.lead;
  if (!customerSmsPanel || !lead?.id) return;
  if (customerSmsThread?.leadId !== lead.id) resetCustomerSms(lead.id);
  const thread = customerSmsThread;
  if (thread.loading || mobileTools.offline()) return;
  thread.loading = true;
  try {
    const data = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(lead.id)}/customer-sms`);
    if (thread !== customerSmsThread) return;
    if (thread.recipient && thread.recipient !== data.recipient) {
      resetCustomerSms(lead.id);
      thread.loading = false;
      return refreshCustomerSms();
    }
    thread.recipient = data.recipient || "";
    mobileTools.restoreSms(thread);
    thread.messages = Array.isArray(data.messages) ? data.messages : [];
    const canWrite = Boolean(data.enabled && data.canSend && data.hasConsent && !data.optedOut);
    customerSmsForm.hidden = !canWrite;
    customerSmsButton.disabled = thread.sending;
    customerSmsStatus.textContent = data.enabled
      ? `Línea del negocio ${formatUsPhone(data.sender)} · cliente ${formatUsPhone(data.recipient)}`
      : "";
    setCustomerSmsNotice(
      !data.enabled ? "La línea de textos del negocio todavía no está configurada."
        : data.optedOut ? "Este cliente pidió no recibir textos (mandó STOP). Solo él puede volver a activarlos mandando START."
          : !data.canSend ? "El envío de textos espera la activación en Twilio. Los mensajes del cliente sí llegan aquí."
            : !data.hasConsent && data.formConsentAt && !data.replyToInbound
              ? `Aceptó textos en el formulario de la página el ${formatDate(data.formConsentAt)}. Ese permiso contará cuando la campaña de Twilio lo incluya; por ahora necesita mandar START.`
            : !data.hasConsent ? (data.replyToInbound
              ? "Este cliente todavía no ha escrito a la línea del negocio ni ha dado permiso en el formulario. Cuando te escriba, ya le puedes contestar."
              : "Sus textos y fotos llegan aquí. Para contestarle por texto, primero tiene que mandar START a la línea del negocio.")
              : "",
    );
    renderPhoneThread();
  } catch (error) {
    if (thread !== customerSmsThread) return;
    if (isUnauthorizedError(error)) return redirectToCrmLogin();
    setCustomerSmsNotice(error.message);
    customerSmsForm.hidden = true;
  } finally {
    thread.loading = false;
    if (thread.pending && thread === customerSmsThread) {
      thread.pending = false;
      void refreshCustomerSms();
    }
  }
}

async function refreshPhoneThread() {
  await Promise.all([refreshCustomerSms(), refreshCustomerCalls()]);
}

function phoneThreadVisible() {
  return state.view === "leads" && state.detailTab === "conversation" && Boolean(state.leadDetail?.lead?.id) &&
    (!isMobileCrmLayout() || resolveMobilePane() === "workspace");
}

function syncPhoneThreadPolling() {
  const active = phoneThreadVisible();
  if (active && !phoneThreadTimer) {
    phoneThreadTimer = window.setInterval(() => {
      if (document.visibilityState === "visible") void refreshPhoneThread();
    }, CRM_PHONE_THREAD_POLL_MS);
  } else if (!active && phoneThreadTimer) {
    window.clearInterval(phoneThreadTimer);
    phoneThreadTimer = 0;
  }
}

function resizeCustomerSmsInput() {
  if (!customerSmsInput) return;
  customerSmsInput.style.height = "auto";
  customerSmsInput.style.height = `${Math.min(customerSmsInput.scrollHeight, 140)}px`;
}

async function sendCustomerSms(event) {
  event?.preventDefault();
  const thread = customerSmsThread;
  const message = customerSmsInput.value.trim();
  if (!thread?.recipient || thread.sending || customerSmsForm.hidden || !message) return;
  thread.requestId ||= crypto.randomUUID();
  mobileTools.rememberSms(thread);
  thread.sending = true;
  customerSmsButton.disabled = true;
  customerSmsInput.readOnly = true;
  customerSmsFeedback.textContent = "Enviando…";
  try {
    const result = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(thread.leadId)}/customer-sms`, {
      method: "POST", body: { message, recipient: thread.recipient, requestId: thread.requestId },
    });
    if (mobileTools.read(thread.leadId, "sms").requestId === thread.requestId) mobileTools.remove(thread.leadId, "sms");
    if (state.view === "leads" && ["accepted", "queued", "sent", "delivered"].includes(result.status)) {
      void refreshDashboardSafely();
    }
    if (thread !== customerSmsThread) return;
    customerSmsForm.reset();
    resizeCustomerSmsInput();
    thread.requestId = "";
    customerSmsFeedback.textContent = result.status === "unknown"
      ? "Twilio todavía no confirma el envío. Revisa la conversación antes de mandarlo otra vez."
      : "";
  } catch (error) {
    if (thread === customerSmsThread) customerSmsFeedback.textContent = error.message;
  } finally {
    if (thread === customerSmsThread) {
      thread.sending = false;
      customerSmsInput.readOnly = false;
      customerSmsButton.disabled = false;
      void refreshCustomerSms();
    }
  }
}

function handleCustomerSmsKeydown(event) {
  const touch = window.matchMedia?.("(pointer: coarse)")?.matches;
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing && !touch) {
    event.preventDefault();
    void sendCustomerSms();
  }
}

function openCustomerSmsPanel() {
  setDetailTab("conversation");
  if (!customerSmsForm?.hidden) customerSmsInput?.focus({ preventScroll: true });
}

function bindCustomerSmsButtons(container, openLead) {
  container.querySelectorAll("[data-crm-customer-sms-lead]").forEach((button) => {
    button.addEventListener("click", async (event) => {
      event.stopPropagation();
      const leadId = button.dataset.crmCustomerSmsLead;
      try {
        await openLead(leadId);
        if (state.leadDetail?.lead?.id === leadId) openCustomerSmsPanel();
      } catch (error) {
        setSystemStatus(error.message, "warning");
      }
    });
  });
}

function buildEstimateSubject(snapshot) {
  return `${snapshot.documentLabel} from Chicago Metal Works & Fencing - ${snapshot.projectLabel}`;
}

function buildEstimateMailto(snapshot) {
  return `mailto:${encodeURIComponent(snapshot.email)}?subject=${encodeURIComponent(
    buildEstimateSubject(snapshot),
  )}&body=${encodeURIComponent(buildEstimateBody(snapshot))}`;
}

function buildEstimateBody(snapshot) {
  const lines = [
    `Hi ${snapshot.firstName},`,
    "",
    `Thank you for working with ${METALWORKS_CONTACT.companyName}.`,
    "",
    `${snapshot.documentLabel}: ${snapshot.projectLabel}`,
    `Client: ${snapshot.fullName || "Not provided"}`,
    snapshot.location ? `Job location: ${snapshot.location}` : "",
    snapshot.phoneDisplay ? `Phone: ${snapshot.phoneDisplay}` : "",
    snapshot.email ? `Email: ${snapshot.email}` : "",
    snapshot.workDate ? `Work date: ${formatDateOnly(snapshot.workDate)}` : "",
    snapshot.documentType === "estimate" && snapshot.validUntil
      ? `Valid until: ${formatDateOnly(snapshot.validUntil)}`
      : "",
    snapshot.documentType === "invoice" && snapshot.total > 0
      ? `Total project amount: ${formatCurrency(snapshot.total)}`
      : snapshot.total > 0
        ? `Total: ${formatCurrency(snapshot.total)}`
        : "",
    snapshot.documentType === "invoice" && snapshot.deposit > 0
      ? `Amount collected: ${formatCurrency(snapshot.deposit)}`
      : "",
    snapshot.documentType === "invoice" && snapshot.total > 0
      ? `Balance remaining: ${formatCurrency(snapshot.balanceDue)}`
      : "",
    "",
    snapshot.description ? `Work to be performed:\n${snapshot.description}` : "",
    snapshot.warranty ? `Warranty / terms:\n${snapshot.warranty}` : "",
    "",
    `To move forward, reply to this email or call/text ${METALWORKS_CONTACT.phoneDisplay}.`,
    "",
    METALWORKS_CONTACT.companyName,
    METALWORKS_CONTACT.phoneDisplay,
    METALWORKS_CONTACT.email,
    METALWORKS_CONTACT.website,
  ].filter(Boolean);

  return lines.join("\n");
}

function buildEstimateTextMessage(snapshot) {
  const lines = [
    `${snapshot.documentLabel} - ${METALWORKS_CONTACT.companyName}`,
    snapshot.projectLabel ? `Project: ${snapshot.projectLabel}` : "",
    snapshot.fullName ? `Client: ${snapshot.fullName}` : "",
    snapshot.location ? `Location: ${snapshot.location}` : "",
    snapshot.workDate ? `Work date: ${formatDateOnly(snapshot.workDate)}` : "",
    snapshot.documentType === "invoice" && snapshot.total > 0
      ? `Total project amount: ${formatCurrency(snapshot.total)}`
      : snapshot.total > 0
        ? `Total: ${formatCurrency(snapshot.total)}`
        : "",
    snapshot.documentType === "invoice" && snapshot.deposit > 0
      ? `Amount collected: ${formatCurrency(snapshot.deposit)}`
      : "",
    snapshot.documentType === "invoice" && snapshot.total > 0
      ? `Balance remaining: ${formatCurrency(snapshot.balanceDue)}`
      : "",
    "",
    snapshot.description ? `Work: ${snapshot.description}` : "",
    snapshot.warranty ? `Warranty: ${snapshot.warranty}` : "",
    "",
    `Call/Text: ${METALWORKS_CONTACT.phoneDisplay}`,
  ].filter(Boolean);

  return lines.join("\n");
}

function openEmailDraft({ silent = false } = {}) {
  const snapshot = buildEstimateSnapshot();
  const validationMessage = getInvoiceValidationMessage(snapshot);

  if (validationMessage) {
    if (!silent) {
      setDetailFeedback(validationMessage, "error");
    }
    return false;
  }

  if (!snapshot.email) {
    setDetailFeedback("Este lead no tiene correo todavia.", "error");
    return false;
  }

  const mailto = buildEstimateMailto(snapshot);
  const link = document.createElement("a");
  link.href = mailto;
  link.style.display = "none";
  document.body.appendChild(link);
  link.click();
  link.remove();

  if (!silent) {
    setDetailFeedback("Draft abierto en tu correo.", "muted");
  }

  return true;
}

async function copyTextWithFallback(text = "") {
  const safeText = String(text || "");

  if (!safeText) {
    return false;
  }

  if (navigator.clipboard?.writeText && window.isSecureContext) {
    try {
      await navigator.clipboard.writeText(safeText);
      return true;
    } catch {}
  }

  const helper = document.createElement("textarea");
  helper.value = safeText;
  helper.setAttribute("readonly", "true");
  helper.style.position = "fixed";
  helper.style.opacity = "0";
  helper.style.pointerEvents = "none";
  document.body.appendChild(helper);
  helper.focus();
  helper.select();

  let copied = false;

  try {
    copied = document.execCommand("copy");
  } catch {
    copied = false;
  }

  helper.remove();

  if (copied) {
    return true;
  }

  window.prompt("Copy this estimate text:", safeText);
  return false;
}

async function copyEstimateText() {
  const snapshot = buildEstimateSnapshot();
  const validationMessage = getInvoiceValidationMessage(snapshot);

  if (validationMessage) {
    setDetailFeedback(validationMessage, "error");
    return;
  }

  if (!snapshot.description && !snapshot.total) {
    setDetailFeedback(
      `Primero arma la descripcion o el total del ${snapshot.documentType === "invoice" ? "invoice" : "estimate"} para poder copiarlo.`,
      "error",
    );
    return;
  }

  try {
    const copied = await copyTextWithFallback(buildEstimateTextMessage(snapshot));
    setDetailFeedback(
      copied
        ? `${snapshot.documentLabel} text copiado.`
        : `No pude copiarlo automatico. Te deje el ${snapshot.documentType === "invoice" ? "invoice" : "estimate"} listo para copiar manualmente.`,
      copied ? "success" : "muted",
    );
  } catch (error) {
    setDetailFeedback("No pude copiarlo automaticamente.", "error");
  }
}

function focusEstimateComposer() {
  setDetailTab("profile");

  const estimateTitleInput =
    detailForm?.elements?.clientDocumentDescription ||
    detailForm?.elements?.estimateAmount ||
    detailForm?.elements?.estimateTitle;

  if (!estimateTitleInput) {
    return;
  }

  estimateTitleInput.scrollIntoView({
    behavior: "smooth",
    block: "center",
  });

  window.setTimeout(() => {
    estimateTitleInput.focus();
    if (typeof estimateTitleInput.select === "function") {
      estimateTitleInput.select();
    }
  }, 140);
}

async function openQuoteComposer(leadId = "") {
  const safeLeadId = String(leadId || "").trim();

  if (!safeLeadId) {
    return;
  }

  if (state.selectedLeadId !== safeLeadId) {
    rememberSelectedLead(safeLeadId);
    if (state.dashboard) {
      renderLeadCollections(state.dashboard);
    }
    await loadLeadDetail(safeLeadId);
  }

  if (state.leadDetail?.lead?.id !== safeLeadId) return;
  openMobileWorkspacePane();
  scrollDetailIntoView();
  focusEstimateComposer();
  const snapshot = buildEstimateSnapshot();
  setDetailFeedback(`${snapshot.documentLabel} listo para editar o enviar.`, "muted");
}

function buildDetailActionPreview() {
  const lead = state.leadDetail?.lead || {};
  const form = detailForm?.elements;

  return {
    ...lead,
    id: state.selectedLeadId || lead.id || "",
    phoneDisplay: String(form?.phoneDisplay?.value || lead.phoneDisplay || lead.phone || "").trim(),
    phone: String(form?.phoneDisplay?.value || lead.phoneDisplay || lead.phone || "").trim(),
    email: String(form?.email?.value || lead.email || "").trim(),
    location: String(form?.location?.value || lead.location || "").trim(),
    addressLine: String(lead.addressLine || "").trim(),
    city: String(lead.city || "").trim(),
    zipCode: String(lead.zipCode || "").trim(),
    clientDocumentType: normalizeClientDocumentType(
      form?.clientDocumentType?.value || lead.clientDocumentType || "estimate",
    ),
  };
}

function scrollDetailIntoView() {
  if (!detailPanel || window.innerWidth > 960 || isMobileCrmLayout()) {
    return;
  }

  window.setTimeout(() => {
    detailPanel.scrollIntoView({
      behavior: "smooth",
      block: "start",
    });
  }, 80);
}

function renderSummary(summary = {}, serviceBreakdown = [], agendaSummary = {}) {
  if (!summaryWrap) {
    return;
  }

  const operational = summary.operational || {};
  const openParts = [
    `${operational.newLeads || 0} nuevos`,
    `${operational.contactedLeads || 0} contactados`,
    `${operational.quotedLeads || 0} cotizados`,
  ];
  const cards = [
    {
      key: "open",
      label: "Leads abiertos",
      value: operational.activeLeads || 0,
      note: openParts.join(" · "),
      hint: "Leads que todavía se están trabajando. No cuenta ganados, perdidos ni archivados.",
    },
    {
      key: "agenda",
      label: "En agenda",
      value: agendaSummary.totalScheduled || 0,
      note: agendaSummary.overdue
        ? `${agendaSummary.overdue} vencidas · ${agendaSummary.today || 0} hoy`
        : `${agendaSummary.today || 0} hoy · ${agendaSummary.this_week || 0} esta semana`,
      tone: agendaSummary.overdue ? "warning" : "",
      hint: "Leads abiertos con fecha de llamada, visita o trabajo.",
    },
    {
      key: "month",
      label: "Vendido este mes",
      value: formatCurrency(summary.soldMonthAmount || 0),
      note: `${summary.soldMonthJobs || 0} trabajos`,
      hint: "Suma de los trabajos marcados como Ganado este mes.",
    },
    {
      key: "year",
      label: "Vendido este año",
      value: formatCurrency(summary.soldYearAmount || 0),
      note: `${summary.soldYearJobs || 0} trabajos`,
      hint: "Suma de los trabajos marcados como Ganado este año.",
    },
    {
      key: "closed",
      label: "Ganados (histórico)",
      value: summary.wonLeads || 0,
      note: `${summary.lostLeads || 0} perdidos · ${summary.archivedLeads || 0} archivados`,
      hint: "Histórico completo del CRM.",
    },
  ];

  const breakdown = serviceBreakdown
    .slice(0, 8)
    .map(
      (item) =>
        `<span class="crm-chip">${escapeHtml(item.label)} <b>${escapeHtml(String(item.count))}</b></span>`,
    )
    .join("");

  summaryWrap.innerHTML =
    cards
      .map(
        (card) => `
        <article class="crm-summary-card" data-summary-card="${card.key}"${card.tone ? ` data-tone="${card.tone}"` : ""} title="${escapeAttribute(card.hint)}">
          <span>${escapeHtml(card.label)}</span>
          <strong>${card.value}</strong>
          <span>${escapeHtml(card.note)}</span>
        </article>
      `,
      )
      .join("") +
    (breakdown
      ? `
        <article class="crm-summary-card crm-summary-card-wide" data-summary-card="services">
          <span>Leads por servicio (todo el tiempo)</span>
          <div class="crm-micro-list">${breakdown}</div>
        </article>
      `
      : "");
}

async function openAgendaLead(leadId = "") {
  const safeLeadId = String(leadId || "").trim();

  if (!safeLeadId) {
    return;
  }

  if (state.view !== "leads") {
    await setCrmView("leads");
  }

  rememberSelectedLead(safeLeadId);

  if (state.dashboard) {
    renderLeadCollections(state.dashboard);
  }

  await loadLeadDetail(safeLeadId);
  if (state.leadDetail?.lead?.id !== safeLeadId) return;
  openMobileWorkspacePane();
  scrollDetailIntoView();
}

function buildAgendaCardMarkup(lead = null) {
  if (!lead?.id) {
    return "";
  }

  if (lead.isAgendaEvent || lead.type === "agenda_event") {
    const scheduleLabel = formatDate(lead.nextActionAt || lead.startsAt || "") || "Date";
    const eventTypeLabel = lead.eventTypeLabel || lead.projectType || "Agenda event";

    return `
      <article
        class="crm-agenda-card crm-agenda-internal-event-card"
        data-agenda-bucket="${escapeHtml(lead.agendaBucket || "upcoming")}"
        data-agenda-event-type="${escapeHtml(lead.eventType || "internal")}"
      >
        <div class="crm-agenda-card-head">
          <div>
            <h3>${escapeHtml(lead.title || lead.fullName || "Agenda event")}</h3>
            <p>${escapeHtml(eventTypeLabel)} · Not a lead</p>
          </div>
          <span class="crm-status-badge" data-status="agenda_event">${escapeHtml(eventTypeLabel)}</span>
        </div>
        <div class="crm-micro-list">
          <span class="crm-chip crm-chip-schedule">${escapeHtml(scheduleLabel)}</span>
          ${lead.owner ? `<span class="crm-chip crm-chip-muted">Owner: ${escapeHtml(lead.owner)}</span>` : ""}
          <span class="crm-chip crm-chip-muted">Created for agenda</span>
        </div>
        <div class="crm-lead-card-summary">
          <span>${escapeHtml(lead.details || lead.notes || "Internal agenda item.")}</span>
        </div>
      </article>
    `;
  }

  if (lead.isImportantDate || lead.type === "important_date") {
    const scheduleLabel = formatDate(lead.nextActionAt || lead.importantDate?.nextOccurrenceAt || "") || "Date";
    const importantDate = lead.importantDate || {};

    return `
      <article
        class="crm-agenda-card crm-agenda-important-date-card"
        data-agenda-bucket="${escapeHtml(lead.agendaBucket || "upcoming")}"
        data-agenda-event-type="important_date"
      >
        <div class="crm-agenda-card-head">
          <div>
            <h3>${escapeHtml(lead.title || importantDate.title || "Important date")}</h3>
            <p>${escapeHtml(lead.owner || importantDate.owner || "Team")} availability note · Not a lead</p>
          </div>
          <span class="crm-status-badge" data-status="important_date">Important</span>
        </div>
        <div class="crm-micro-list">
          <span class="crm-chip crm-chip-schedule">${escapeHtml(scheduleLabel)}</span>
          <span class="crm-chip crm-chip-important-date">Awareness only</span>
          <span class="crm-chip crm-chip-muted">Jobs can still be scheduled</span>
        </div>
        <div class="crm-lead-card-summary">
          <span>${escapeHtml(lead.details || importantDate.notes || importantDate.impact || "Confirm coverage or send an employee if needed.")}</span>
        </div>
      </article>
    `;
  }

  const phoneDigits = getLeadPhoneDigits(lead);
  const scheduleLabel = formatDate(lead.nextActionAt || "") || "No time set";
  const reminderSummary = buildLeadReminderSummary(lead);
  const agendaBucket = String(lead.agendaBucket || "").trim() || (lead.agendaIsOverdue ? "overdue" : "upcoming");
  const appointmentStatus = String(lead.appointmentStatus || "").trim();
  const appointmentDurationLabel = formatAppointmentDuration(lead.appointmentDurationMinutes || 0);
  const importantDates = Array.isArray(lead.importantDates) ? lead.importantDates : [];

  return `
    <article
      class="crm-agenda-card ${lead.agendaIsOverdue ? "is-overdue" : ""}"
      data-crm-agenda-lead-id="${escapeHtml(lead.id)}"
      data-agenda-bucket="${escapeHtml(agendaBucket)}"
      data-appointment-status="${escapeHtml(appointmentStatus)}"
    >
      <div class="crm-agenda-card-head">
        <div>
          <h3>${escapeHtml(lead.fullName || "Unknown lead")}</h3>
          <p>${escapeHtml(lead.projectType || "Service not set")} · ${escapeHtml(lead.location || lead.phoneDisplay || lead.email || "")}</p>
        </div>
        <span class="crm-status-badge" data-status="${escapeHtml(lead.status || "new")}">
          ${escapeHtml(lead.statusLabel || "Open")}
        </span>
      </div>
      <div class="crm-micro-list">
        <span class="crm-chip crm-chip-schedule">${escapeHtml(scheduleLabel)}</span>
        ${lead.agendaIsOverdue ? '<span class="crm-chip crm-chip-alert">Vencida</span>' : ""}
        ${lead.appointmentTypeLabel ? `<span class="crm-chip crm-chip-appointment-type">${escapeHtml(getAppointmentTypeLabelEs(lead))}</span>` : ""}
        ${
          lead.appointmentStatusLabel
            ? `<span class="crm-chip crm-chip-appointment-status" data-appointment-status="${escapeHtml(appointmentStatus)}">${escapeHtml(getAppointmentStatusLabelEs(lead))}</span>`
            : ""
        }
        ${lead.appointmentAssignedTo ? `<span class="crm-chip crm-chip-muted">Asignado: ${escapeHtml(lead.appointmentAssignedTo)}</span>` : ""}
        ${appointmentDurationLabel ? `<span class="crm-chip crm-chip-muted">${escapeHtml(appointmentDurationLabel)}</span>` : ""}
        ${lead.nextAction ? `<span class="crm-chip crm-chip-muted">${escapeHtml(lead.nextAction)}</span>` : ""}
        ${reminderSummary ? `<span class="crm-chip crm-chip-muted">Avisos: ${escapeHtml(reminderSummary)}</span>` : ""}
        ${lead.callbackIntent === "yes" ? '<span class="crm-chip crm-chip-muted">Pidió llamada</span>' : ""}
        ${
          importantDates.length
            ? importantDates
                .map(
                  (item) =>
                    `<span class="crm-chip crm-chip-important-date">${escapeHtml(item.title || "Important date")}: ${escapeHtml(item.owner || "Team")} may be busy</span>`,
                )
                .join("")
            : ""
        }
      </div>
      <div class="crm-lead-card-summary">
        <span>${escapeHtml(lead.details || lead.lastUserMessage || "Abre el lead para seguir con el seguimiento.")}</span>
      </div>
      <div class="crm-card-actions">
        <button type="button" class="crm-card-action" data-crm-agenda-open="${escapeHtml(lead.id)}">
          Abrir
        </button>
        ${
          phoneDigits
            ? `<a href="${escapeHtml(buildTelHref(phoneDigits))}" class="crm-card-action" data-crm-agenda-prevent data-crm-business-call="${escapeHtml(lead.id)}">Llamar</a>`
            : ""
        }
        ${
          phoneDigits
            ? `<button type="button" class="crm-card-action" data-crm-customer-sms-lead="${escapeHtml(lead.id)}">Texto</button>`
            : ""
        }
      </div>
    </article>
  `;
}

function buildImportantDateAgendaMarkup(importantDates = []) {
  const safeDates = Array.isArray(importantDates) ? importantDates : [];

  if (!safeDates.length) {
    return "";
  }

  return `
    <section class="crm-important-dates-strip" aria-label="Important availability dates">
      <div>
        <p class="crm-kicker">Important dates</p>
        <h3>Personal availability notes, not job blocks.</h3>
        <p>Jobs can still be scheduled. Use these as reminders to confirm coverage or send an employee.</p>
      </div>
      <div class="crm-important-date-list">
        ${safeDates
          .map(
            (item) => `
              <article class="crm-important-date-pill">
                <strong>${escapeHtml(formatDate(item.nextOccurrenceAt || item.date || "") || item.date || item.monthDay || "Date")}</strong>
                <span>${escapeHtml(item.title || "Important date")}</span>
                <small>${escapeHtml(item.owner || "Team")} may be busy · ${escapeHtml(item.impact || "Awareness only")}</small>
              </article>
            `,
          )
          .join("")}
      </div>
    </section>
  `;
}

function buildAgendaSummary(leads = []) {
  const summary = {
    totalScheduled: Array.isArray(leads) ? leads.length : 0,
    overdue: 0,
    today: 0,
    tomorrow: 0,
    this_week: 0,
    upcoming: 0,
  };

  (Array.isArray(leads) ? leads : []).forEach((lead) => {
    const bucketKey = String(lead?.agendaBucket || "").trim();

    if (!bucketKey || !Object.prototype.hasOwnProperty.call(summary, bucketKey)) {
      return;
    }

    summary[bucketKey] += 1;
  });

  return summary;
}

function buildImportantDateAgendaEvents(importantDates = [], now = new Date()) {
  return (Array.isArray(importantDates) ? importantDates : [])
    .map((item) => {
      const nextActionAt = item?.nextOccurrenceAt || item?.date || "";
      const bucketMeta = getAgendaBucketMeta(nextActionAt, now);

      if (!nextActionAt || !bucketMeta) {
        return null;
      }

      return {
        id: `important-date-${item.id || item.date || item.monthDay || nextActionAt}`,
        type: "important_date",
        isImportantDate: true,
        title: item.title || "Important date",
        owner: item.owner || "Team",
        details: item.notes || item.impact || "Awareness only. Jobs can still be scheduled.",
        nextActionAt,
        agendaBucket: bucketMeta.key,
        agendaBucketLabel: bucketMeta.label,
        agendaBucketOrder: bucketMeta.order,
        agendaIsOverdue: bucketMeta.key === "overdue",
        importantDate: item,
      };
    })
    .filter(Boolean);
}

function renderAgenda(leads = [], agendaSummary = null, importantDates = [], agendaEvents = []) {
  if (!agendaPanel || !agendaList || !agendaCount) {
    return;
  }

  const now = new Date();
  const safeEvents = (Array.isArray(agendaEvents) && agendaEvents.length
    ? agendaEvents
    : buildImportantDateAgendaEvents(importantDates, now)
  ).filter((item) => item?.id);
  const safeLeads = (Array.isArray(leads) ? leads : [])
    .filter((lead) => lead?.id)
    .concat(safeEvents)
    .map((lead) => {
      const bucketMeta = lead?.agendaBucket
        ? {
            key: String(lead.agendaBucket || "").trim() || "upcoming",
            label:
              String(lead.agendaBucketLabel || "").trim() ||
              CRM_AGENDA_BUCKET_LABELS[String(lead.agendaBucket || "").trim()] ||
              CRM_AGENDA_BUCKET_LABELS.upcoming,
            order: Number.isFinite(Number(lead.agendaBucketOrder))
              ? Number(lead.agendaBucketOrder)
              : CRM_AGENDA_BUCKET_ORDER.indexOf(String(lead.agendaBucket || "").trim()),
          }
        : getAgendaBucketMeta(lead?.nextActionAt || "", now);

      return {
        ...lead,
        agendaBucket: bucketMeta.key,
        agendaBucketLabel: bucketMeta.label,
        agendaBucketOrder: bucketMeta.order,
        agendaIsOverdue:
          typeof lead?.agendaIsOverdue === "boolean"
            ? lead.agendaIsOverdue
            : bucketMeta.key === "overdue",
      };
    })
    .sort((left, right) => {
      if ((left.agendaBucketOrder || 0) !== (right.agendaBucketOrder || 0)) {
        return (left.agendaBucketOrder || 0) - (right.agendaBucketOrder || 0);
      }

      return String(left.nextActionAt || "").localeCompare(String(right.nextActionAt || ""));
    });
  const resolvedSummary =
    agendaSummary && typeof agendaSummary === "object"
      ? {
          ...buildAgendaSummary(safeLeads),
          ...agendaSummary,
        }
      : buildAgendaSummary(safeLeads);
  const sectionMap = new Map(
    CRM_AGENDA_BUCKET_ORDER.map((bucketKey, index) => [
      bucketKey,
      {
        key: bucketKey,
        label: CRM_AGENDA_BUCKET_LABELS[bucketKey] || "Upcoming",
        order: index,
        leads: [],
      },
    ]),
  );

  safeLeads.forEach((lead) => {
    const bucketKey = sectionMap.has(lead.agendaBucket) ? lead.agendaBucket : "upcoming";
    sectionMap.get(bucketKey).leads.push(lead);
  });
  const agendaSections = Array.from(sectionMap.values()).filter((section) => section.leads.length);
  const importantDateMarkup = buildImportantDateAgendaMarkup(importantDates);

  agendaPanel.hidden = false;
  const agendaTotal = resolvedSummary.totalScheduled || safeLeads.length;
  agendaCount.textContent = resolvedSummary.overdue
    ? `${agendaTotal} en agenda · ${resolvedSummary.overdue} ${resolvedSummary.overdue === 1 ? "vencida" : "vencidas"}`
    : `${agendaTotal} ${agendaTotal === 1 ? "agendada" : "agendadas"}`;

  if (!safeLeads.length) {
    agendaList.innerHTML =
      `${importantDateMarkup}<p class="crm-empty-state">No hay citas con fecha. Cuando un lead tenga llamada, visita o trabajo con hora, aparece aquí.</p>`;
    return;
  }

  agendaList.innerHTML = importantDateMarkup + agendaSections
    .map(
      (section) => `
        <div class="crm-agenda-section-heading" data-agenda-bucket="${escapeHtml(section.key)}">
          <h3>${escapeHtml(section.label)}</h3>
          <span class="crm-chip crm-chip-agenda-count" data-agenda-bucket="${escapeHtml(section.key)}">${section.leads.length}</span>
        </div>
        ${section.leads.map((lead) => buildAgendaCardMarkup(lead)).join("")}
      `,
    )
    .join("");

  agendaList.querySelectorAll("[data-crm-agenda-prevent]").forEach((element) => {
    element.addEventListener("click", (event) => {
      event.stopPropagation();
    });
  });
  bindCustomerSmsButtons(agendaList, openAgendaLead);

  agendaList.querySelectorAll("[data-crm-agenda-open]").forEach((button) => {
    button.addEventListener("click", async (event) => {
      event.stopPropagation();
      await openAgendaLead(button.getAttribute("data-crm-agenda-open") || "");
    });
  });

  agendaList.querySelectorAll("[data-crm-agenda-lead-id]").forEach((card) => {
    card.addEventListener("click", async () => {
      await openAgendaLead(card.getAttribute("data-crm-agenda-lead-id") || "");
    });
  });
}

function setResourceFeedback(message = "", tone = "muted") {
  if (!resourcesFeedback) {
    return;
  }

  resourcesFeedback.textContent = message;
  resourcesFeedback.dataset.tone = tone;
  resourcesFeedback.hidden = !message;
}

function renderResourceHub(resourceSections = []) {
  if (!resourceHub || !resourcesWrap) {
    return;
  }

  const sections = (Array.isArray(resourceSections) ? resourceSections : [])
    .map((section) => ({
      ...section,
      items: (Array.isArray(section?.items) ? section.items : []).filter(
        (item) => String(item?.label || "").trim() && String(item?.url || "").trim(),
      ),
    }))
    .filter((section) => section.items.length);

  if (!sections.length) {
    resourceHub.hidden = true;
    resourcesWrap.innerHTML = "";
    setResourceFeedback("", "muted");
    return;
  }

  resourceHub.hidden = false;
  setResourceFeedback("", "muted");

  resourcesWrap.innerHTML = sections
    .map(
      (section, sectionIndex) => `
        <article class="crm-resource-section">
          <div class="crm-panel-head tight crm-resource-section-head">
            <div>
              <h3>${escapeHtml(section.title || "Links")}</h3>
              <p>${escapeHtml(section.description || "")}</p>
            </div>
          </div>
          <div class="crm-resource-list">
            ${section.items
              .map(
                (item, itemIndex) => {
                  const resourceId =
                    String(item.id || "").trim() || `resource-${sectionIndex}-${itemIndex}`;
                  const qrImageUrl = buildResourceQrImageUrl(item.url || "");

                  return `
                  <article class="crm-resource-item">
                    <div class="crm-resource-copy">
                      <strong>${escapeHtml(item.label || "Link")}</strong>
                      <p>${escapeHtml(item.description || "")}</p>
                      <span class="crm-resource-url">${escapeHtml(item.url || "")}</span>
                    </div>
                    <div class="crm-resource-actions">
                      <a
                        class="crm-card-action"
                        href="${escapeHtml(item.url || "#")}"
                        target="_blank"
                        rel="noopener"
                      >
                        Open
                      </a>
                      <button
                        type="button"
                        class="crm-card-action"
                        data-resource-copy="${escapeHtml(item.url || "")}"
                        data-resource-label="${escapeHtml(item.label || "Link")}"
                      >
                        Copy
                      </button>
                      <button
                        type="button"
                        class="crm-card-action"
                        data-resource-qr-toggle="${escapeHtml(resourceId)}"
                        aria-expanded="false"
                      >
                        QR
                      </button>
                    </div>
                    <div
                      class="crm-resource-qr"
                      data-resource-qr-panel="${escapeHtml(resourceId)}"
                      hidden
                    >
                      <div class="crm-resource-qr-card">
                        <img
                          class="crm-resource-qr-image"
                          src="${escapeHtml(qrImageUrl)}"
                          alt="${escapeHtml(`QR code for ${item.label || "Link"}`)}"
                          loading="lazy"
                        />
                        <div class="crm-resource-qr-copy">
                          <strong>${escapeHtml(item.label || "Link")}</strong>
                          <p>Escanea este QR para abrir la pagina directo en otro telefono.</p>
                          <span class="crm-resource-url">${escapeHtml(
                            buildAbsoluteAppUrl(item.url || ""),
                          )}</span>
                        </div>
                      </div>
                    </div>
                  </article>
                `;
                },
              )
              .join("")}
          </div>
        </article>
      `,
    )
    .join("");

  resourcesWrap.querySelectorAll("[data-resource-copy]").forEach((button) => {
    button.addEventListener("click", async () => {
      const url = String(button.dataset.resourceCopy || "").trim();
      const label = String(button.dataset.resourceLabel || "Link").trim();

      if (!url) {
        setResourceFeedback("Ese link no esta disponible ahorita.", "error");
        return;
      }

      const copied = await copyTextWithFallback(url);
      setResourceFeedback(
        copied
          ? `${label} copiado al portapapeles.`
          : `No pude copiar ${label} automatico, pero ya te deje el link listo para copiar.`,
        copied ? "success" : "muted",
      );
    });
  });

  resourcesWrap.querySelectorAll("[data-resource-qr-toggle]").forEach((button) => {
    button.addEventListener("click", () => {
      const resourceId = String(button.dataset.resourceQrToggle || "").trim();

      if (!resourceId) {
        return;
      }

      const panel = Array.from(resourcesWrap.querySelectorAll("[data-resource-qr-panel]")).find(
        (node) => String(node.dataset.resourceQrPanel || "").trim() === resourceId,
      );

      if (!panel) {
        return;
      }

      const shouldOpen = panel.hidden;

      resourcesWrap.querySelectorAll("[data-resource-qr-panel]").forEach((node) => {
        node.hidden = true;
      });
      resourcesWrap.querySelectorAll("[data-resource-qr-toggle]").forEach((node) => {
        node.setAttribute("aria-expanded", "false");
        node.textContent = "QR";
      });

      if (shouldOpen) {
        panel.hidden = false;
        button.setAttribute("aria-expanded", "true");
        button.textContent = "Ocultar QR";
      }
    });
  });
}

function setProspectorFeedback(message = "", tone = "muted") {
  if (!prospectorFeedback) {
    return;
  }

  prospectorFeedback.textContent = message;
  prospectorFeedback.dataset.tone = tone;
}

function renderProspectorCredentials() {
  if (!prospectorCredentialsCard || !prospectorCredentialsList) {
    return;
  }

  const latest = state.prospectorAdmin?.latestCredentials;

  if (!latest?.email || !latest?.temporaryPassword) {
    prospectorCredentialsCard.hidden = true;
    prospectorCredentialsList.innerHTML = "";
    if (prospectorCredentialsTitle) {
      prospectorCredentialsTitle.textContent = "New account ready";
    }
    return;
  }

  prospectorCredentialsCard.hidden = false;

  if (prospectorCredentialsTitle) {
    prospectorCredentialsTitle.textContent = latest.title || "New account ready";
  }

  prospectorCredentialsList.innerHTML = `
    <p><strong>Email:</strong> ${escapeHtml(latest.email)}</p>
    <p><strong>${escapeHtml(latest.passwordLabel || "Password")}:</strong> ${escapeHtml(latest.temporaryPassword)}</p>
    ${
      latest.loginUrl
        ? `<p><strong>Login page:</strong> ${escapeHtml(latest.loginUrl)}</p>`
        : ""
    }
  `;
}

function renderProspectorAdmin(snapshot = {}) {
  if (!prospectorAdminWrap || !prospectorList || !prospectorSummary) {
    return;
  }

  const summary = snapshot?.summary || {};
  const prospectors = Array.isArray(snapshot?.prospectors) ? snapshot.prospectors : [];
  state.prospectorAdmin = {
    ...state.prospectorAdmin,
    ...snapshot,
    summary,
    prospectors,
  };

  prospectorSummary.innerHTML = [
    `<span class="crm-chip">Total: ${Number(summary.totalProspectors || 0)}</span>`,
    `<span class="crm-chip">Active: ${Number(summary.activeProspectors || 0)}</span>`,
    `<span class="crm-chip">Paused: ${Number(summary.pausedProspectors || 0)}</span>`,
    `<span class="crm-chip">Leads: ${Number(summary.totalLeads || 0)}</span>`,
  ].join("");

  if (!prospectors.length) {
    prospectorList.innerHTML =
      '<div class="crm-prospector-empty">No prospector accounts yet. Create the first one here and send them the login credentials.</div>';
    renderProspectorCredentials();
    return;
  }

  prospectorList.innerHTML = prospectors
    .map(
      (prospector) => `
        <article class="crm-prospector-user-card" data-prospector-id="${escapeHtml(prospector.id || "")}">
          <div class="crm-lead-card-head">
            <div>
              <h3>${escapeHtml(prospector.name || "Prospector")}</h3>
              <div class="crm-lead-card-meta">
                <span>${escapeHtml(prospector.email || "No email")}</span>
                <span>${escapeHtml(prospector.createdAt ? formatDate(prospector.createdAt) : "No date")}</span>
              </div>
            </div>
            <span class="crm-status-badge" data-status="${escapeHtml(prospector.status || "active")}">
              ${escapeHtml(prospector.statusLabel || "Active")}
            </span>
          </div>
          <div class="crm-micro-list">
            <span class="crm-chip">Leads: ${Number(prospector.counts?.totalLeads || 0)}</span>
            <span class="crm-chip">New: ${Number(prospector.counts?.newLeads || 0)}</span>
            <span class="crm-chip">Quoted: ${Number(prospector.counts?.quotedLeads || 0)}</span>
            <span class="crm-chip">Won: ${Number(prospector.counts?.wonLeads || 0)}</span>
          </div>
          <div class="crm-lead-card-summary">
            <span><strong>Last login:</strong> ${escapeHtml(prospector.lastLoginAt ? formatDate(prospector.lastLoginAt) : "Never")}</span>
            <span><strong>Last lead sent:</strong> ${escapeHtml(prospector.lastLeadSubmittedAt ? formatDate(prospector.lastLeadSubmittedAt) : "No leads yet")}</span>
          </div>
          <div class="crm-card-actions">
            <button type="button" class="crm-card-action" data-prospector-copy-email="${escapeHtml(prospector.email || "")}">
              Copy Email
            </button>
            <button type="button" class="crm-card-action" data-prospector-reset-password>
              Reset Password
            </button>
            <button
              type="button"
              class="crm-card-action"
              data-prospector-toggle-status="${escapeHtml(prospector.status === "active" ? "paused" : "active")}"
            >
              ${prospector.status === "active" ? "Pause Access" : "Reactivate"}
            </button>
          </div>
        </article>
      `,
    )
    .join("");

  renderProspectorCredentials();
}

function syncViewButtons() {
  viewButtons.forEach((button) => {
    const viewName = normalizeCrmView(button.dataset.crmViewButton || "leads");
    const isActive = viewName === state.view;
    button.classList.toggle("is-active", isActive);
    button.setAttribute("aria-pressed", isActive ? "true" : "false");
  });
}

function syncManualLeadUi() {
  const leadsView = state.view === "leads";

  if (newLeadToggleButton) {
    newLeadToggleButton.hidden = !leadsView;
    newLeadToggleButton.disabled = state.manualLeadBusy;
    newLeadToggleButton.textContent =
      manualLeadPanel?.hidden === false ? "Ocultar formulario" : "+ Nuevo lead";
  }

  if (manualLeadPanel && !leadsView) {
    manualLeadPanel.hidden = true;
  }

  if (manualLeadSaveButton) {
    manualLeadSaveButton.disabled = state.manualLeadBusy;
    manualLeadSaveButton.textContent = state.manualLeadBusy ? "Creando..." : "Crear lead";
  }

  if (manualLeadCancelButton) {
    manualLeadCancelButton.disabled = state.manualLeadBusy;
  }
}

function openManualLeadPanel() {
  if (!manualLeadPanel || !manualLeadForm) {
    return;
  }

  manualLeadPanel.hidden = false;
  mobileTools.restore(manualLeadForm, "new", "manual");
  syncSourceGroupSelect(manualLeadSourceInput, manualLeadSourceInput?.value || "manual", {
    defaultValue: "manual",
  });
  setManualLeadFeedback("", "");
  syncManualLeadUi();

  window.setTimeout(() => {
    manualLeadForm.elements.fullName?.focus();
  }, 60);
}

function closeManualLeadPanel({ resetForm = true } = {}) {
  if (!manualLeadPanel) {
    return;
  }

  manualLeadPanel.hidden = true;

  if (resetForm) {
    mobileTools.remove("new", "manual");
    manualLeadForm?.reset();
    syncSourceGroupSelect(manualLeadSourceInput, "manual", { defaultValue: "manual" });
  }

  setManualLeadFeedback("", "");
  syncManualLeadUi();
}

function syncCollectionChrome() {
  const applicantsView = state.view === "applicants";

  if (collectionTitle) {
    collectionTitle.textContent = applicantsView ? "Candidatos" : "Leads";
  }

  if (detailTitle) {
    detailTitle.textContent = applicantsView ? "Detalle del candidato" : "Detalle del lead";
  }

  if (detailEmpty) {
    detailEmpty.textContent = applicantsView
      ? "Selecciona un candidato para ver su perfil, mensajes e historial."
      : "Selecciona un lead para ver su informacion y trabajar seguimiento.";
  }

  if (searchLabel) {
    searchLabel.textContent = "Buscar";
  }

  if (statusLabel) {
    statusLabel.textContent = "Estado";
  }

  if (serviceLabel) {
    serviceLabel.textContent = applicantsView ? "Puesto" : "Servicio";
  }

  if (sourceLabel) {
    sourceLabel.textContent = "Fuente";
  }

  if (sourceFilterWrap) {
    sourceFilterWrap.hidden = applicantsView;
  }

  if (sourceFilter) {
    sourceFilter.disabled = applicantsView;
  }

  if (searchInput) {
    searchInput.placeholder = applicantsView
      ? "Nombre, puesto, teléfono, email o idioma"
      : "Nombre, teléfono, servicio o dirección";
  }

  syncViewButtons();
  syncManualLeadUi();
  syncMobileShellCopy();
}

function renderLeadFilters(dashboard) {
  if (!dashboard) {
    return;
  }

  const statusOptions = Array.isArray(dashboard.statusOptions)
    ? dashboard.statusOptions
    : [];
  const services = Array.isArray(dashboard.serviceBreakdown)
    ? dashboard.serviceBreakdown.map((item) => item.label).filter(Boolean)
    : [];
  const sourceOptions = Array.isArray(dashboard.sourceOptions)
    ? dashboard.sourceOptions
    : [];

  if (statusFilter) {
    statusFilter.innerHTML = ['<option value="">Todos</option>']
      .concat(
        statusOptions.map(
          (item) =>
            `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`,
        ),
      )
      .join("");
    statusFilter.value = state.filters.status;
  }

  if (statusInput) {
    const currentStatusValue = statusInput.value || state.leadDetail?.lead?.status || "";
    statusInput.innerHTML = statusOptions
      .map(
        (item) =>
          `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`,
      )
      .join("");

    if (statusOptions.some((item) => item.value === currentStatusValue)) {
      statusInput.value = currentStatusValue;
    }
  }

  if (serviceFilter) {
    serviceFilter.innerHTML = ['<option value="">Todos</option>']
      .concat(
        services.map(
          (item) => `<option value="${escapeHtml(item)}">${escapeHtml(item)}</option>`,
        ),
      )
      .join("");
    serviceFilter.value = state.filters.projectType;
  }

  if (sourceFilter) {
    sourceFilter.innerHTML = ['<option value="">Todas</option>']
      .concat(
        sourceOptions.map(
          (item) =>
            `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`,
        ),
      )
      .join("");
    sourceFilter.value = state.filters.sourceGroup;
  }

  if (atlasOutreachFilterButton) {
    const isAtlasOutreachActive = state.filters.sourceGroup === "atlas_commercial_outreach";
    atlasOutreachFilterButton.classList.toggle("is-active", isAtlasOutreachActive);
    atlasOutreachFilterButton.setAttribute("aria-pressed", isAtlasOutreachActive ? "true" : "false");
  }

  syncSourceGroupSelect(manualLeadSourceInput, manualLeadSourceInput?.value || "manual", {
    defaultValue: "manual",
  });
  syncSourceGroupSelect(detailSourceInput, state.leadDetail?.lead?.sourceGroup || detailSourceInput?.value || "", {
    defaultValue: "manual",
  });

  if (searchInput) {
    if (document.activeElement !== searchInput) searchInput.value = state.filters.search;
  }
}

function renderApplicantFilters(applicants = []) {
  const roles = [...new Set(
    (Array.isArray(applicants) ? applicants : [])
      .map((item) => String(item?.positionApplied || item?.roleTrack || "").trim())
      .filter(Boolean),
  )].sort((left, right) => left.localeCompare(right));

  if (statusFilter) {
    statusFilter.innerHTML = ['<option value="">Todos</option>']
      .concat(
        APPLICANT_STATUS_OPTIONS.map(
          (item) =>
            `<option value="${escapeHtml(item.value)}">${escapeHtml(item.label)}</option>`,
        ),
      )
      .join("");
    statusFilter.value = state.applicantFilters.status;
  }

  if (serviceFilter) {
    serviceFilter.innerHTML = ['<option value="">Todos</option>']
      .concat(
        roles.map((item) => `<option value="${escapeHtml(item)}">${escapeHtml(item)}</option>`),
      )
      .join("");
    serviceFilter.value = state.applicantFilters.role;
  }

  if (sourceFilter) {
    sourceFilter.innerHTML = '<option value="">Todas</option>';
    sourceFilter.value = "";
  }

  if (searchInput) {
    searchInput.value = state.applicantFilters.search;
  }
}

function renderFilters(dashboard) {
  syncCollectionChrome();

  if (state.view === "applicants") {
    renderApplicantFilters(state.applicants);
    return;
  }

  renderLeadFilters(dashboard);
}

function getFilteredApplicants(applicants = []) {
  const filters = state.applicantFilters;
  const safeApplicants = Array.isArray(applicants) ? applicants : [];
  const searchNeedle = String(filters.search || "").trim().toLowerCase();

  return safeApplicants.filter((applicant) => {
    if (filters.status && applicant.status !== filters.status) {
      return false;
    }

    const roleValue = String(applicant.positionApplied || applicant.roleTrack || "").trim();
    if (filters.role && roleValue !== filters.role) {
      return false;
    }

    if (!searchNeedle) {
      return true;
    }

    const haystack = [
      applicant.fullName,
      applicant.phoneDisplay,
      applicant.email,
      applicant.positionApplied,
      applicant.roleTrack,
      applicant.languages,
      applicant.yearsExperience,
      applicant.experienceSummary,
      applicant.location,
      applicant.detailsSummary,
    ]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();

    return haystack.includes(searchNeedle);
  });
}

function getLeadCollectionTitle(dashboard = {}) {
  if (state.view === "applicants") {
    return "Candidatos";
  }

  const selectedStatus = String(state.filters.status || "").trim();
  const selectedSourceGroup = String(state.filters.sourceGroup || "").trim();

  if (selectedSourceGroup) {
    const matchedSource = getLeadSourceGroupOptions(dashboard.sourceOptions).find(
      (item) => item.value === selectedSourceGroup,
    );

    if (selectedSourceGroup === "atlas_commercial_outreach") {
      return matchedSource?.label || "Atlas Commercial Outreach";
    }

    if (!selectedStatus) {
      return matchedSource?.label || "Leads filtrados";
    }
  }

  if (!selectedStatus) {
    return "Leads abiertos";
  }

  const matchedOption = Array.isArray(dashboard.statusOptions)
    ? dashboard.statusOptions.find((item) => item?.value === selectedStatus)
    : null;

  if (selectedStatus === "won") {
    return matchedOption?.label || "Trabajos ganados";
  }

  return matchedOption?.label || "Leads";
}

function syncLeadCollectionCopy(dashboard = {}, activeLeads = [], completedLeads = []) {
  if (collectionTitle) {
    collectionTitle.textContent = getLeadCollectionTitle(dashboard);
  }

  if (emptyState) {
    if (state.filters.status === "won") {
      emptyState.textContent = "No hay trabajos ganados con este filtro.";
    } else if (state.filters.sourceGroup === "atlas_commercial_outreach") {
      emptyState.textContent = "No hay leads de prospección Atlas con este filtro.";
    } else if (!state.filters.status && completedLeads.length) {
      emptyState.textContent = "No hay leads abiertos con este filtro. Los trabajos ganados siguen abajo.";
    } else if (!state.filters.status) {
      emptyState.textContent = "No hay leads abiertos con este filtro.";
    } else {
      emptyState.textContent = "Ningún lead coincide con este filtro.";
    }
  }
}

function hasUnreadCustomerText(lead = {}) {
  const textedAt = Date.parse(lead.lastCustomerSmsAt || "") || 0;
  if (!textedAt || !lead.id) return false;
  try {
    return textedAt > (Date.parse(localStorage.getItem(phoneThreadSeenKey(lead.id)) || "") || 0);
  } catch {
    return false;
  }
}

// When something last happened with the customer: a text, a call, a document, or the lead itself.
function getLeadActivityTime(lead = {}) {
  return Math.max(
    Date.parse(lead.lastSmsAt || "") || 0,
    Date.parse(lead.lastContactAt || "") || 0,
    Date.parse(lead.createdAt || "") || 0,
  );
}

// Like a phone's message list: time today, "Ayer", the weekday this week, else the date.
function formatThreadListTime(time) {
  if (!time) return "";
  const key = chicagoDayKey(time);
  if (key === chicagoDayKey(Date.now())) return formatPhoneTime(time);
  if (key === chicagoDayKey(Date.now() - 86400000)) return "Ayer";
  if (Date.now() - time < 6 * 86400000) {
    return new Date(time).toLocaleDateString("es-MX", { timeZone: CRM_TIME_ZONE, weekday: "long" });
  }
  return new Date(time).toLocaleDateString("es-MX", { timeZone: CRM_TIME_ZONE, day: "numeric", month: "short", year: "2-digit" });
}

function getLeadPreviewText(lead = {}) {
  if (lead.lastSmsText) return (lead.lastSmsDirection === "out" ? "Tú: " : "") + lead.lastSmsText;
  if (lead.lastUserMessage) return lead.lastUserMessage;
  return lead.details || lead.projectType || "Sin mensajes todavía";
}

function contactTone(person) {
  return [...String(person.id || "")].reduce((sum, char) => sum + char.charCodeAt(0), 0) % 4;
}

function jobPhotoMarkup(lead) {
  if (!lead.jobPhoto?.thumbnailUrl) return "";
  return `<img class="crm-job-photo" src="${escapeAttribute(lead.jobPhoto.thumbnailUrl)}" alt="" loading="lazy" decoding="async" />`;
}

function phoneListRow(person, { candidate = false, isActive, unreadText = false, meta, preview, time }) {
  const tone = contactTone(person);
  return `
    <article class="crm-thread-row ${isActive ? "is-active" : ""} ${unreadText ? "is-unread" : ""}" ${candidate ? "data-applicant-id" : "data-lead-id"}="${escapeAttribute(person.id)}" role="button" tabindex="0">
      <span class="crm-thread-dot" aria-hidden="true"></span>
      <span class="crm-thread-avatar" data-tone="${tone}" aria-hidden="true">${escapeHtml(getContactInitials(person))}${candidate ? "" : jobPhotoMarkup(person)}</span>
      <span class="crm-thread-body">
        <span class="crm-thread-top">
          <strong class="crm-thread-name">${escapeHtml(getContactDisplayName(person))}</strong>
          <span class="crm-thread-time">${escapeHtml(formatThreadListTime(time))}</span>
        </span>
        <span class="crm-thread-preview">${unreadText ? '<span class="crm-sr-only">Texto nuevo. </span>' : ""}${escapeHtml(preview)}</span>
        ${meta ? `<span class="crm-thread-meta" data-status="${escapeAttribute(person.status || "")}">${escapeHtml(meta)}</span>` : ""}
      </span>
    </article>
  `;
}

function buildLeadCardMarkup(lead = {}) {
  const isActive = lead.id === state.selectedLeadId;
  const unreadText = hasUnreadCustomerText(lead);
  const meta = [
    lead.statusLabel,
    lead.projectType,
    lead.estimateAmount ? formatCurrency(lead.estimateAmount) : "",
  ].filter(Boolean).join(" · ");

  return phoneListRow(lead, {
    isActive, unreadText, meta, preview: getLeadPreviewText(lead), time: getLeadActivityTime(lead),
  });
}

async function openLeadWorkspace(leadId = "") {
  const safeLeadId = String(leadId || "").trim();

  if (!safeLeadId) {
    return;
  }

  const mobile = isMobileCrmLayout();
  const current = state.leadDetail?.lead?.id === safeLeadId;
  if (!current) visitRecorder?.selectLead("");
  rememberSelectedLead(safeLeadId);
  document.querySelectorAll(".crm-thread-row[data-lead-id]").forEach(row => {
    row.classList.toggle("is-active", row.dataset.leadId === safeLeadId);
  });
  const cached = !current && readCachedLeadDetail(safeLeadId);
  if (cached?.data) {
    if (mobile) state.detailTab = "contact";
    renderLeadDetail(cached.data, true);
  }
  if (mobile) {
    if (!current && !cached?.data) {
      // Never expose actions for the previous customer while the new data is in flight.
      renderLeadDetail(null);
      setOpeningLead(true);
    }
    openMobileWorkspacePane();
  }
  try {
    if (cached?.data) scrollDetailIntoView();
    await loadLeadDetail(safeLeadId);
    if (!cached?.data && state.selectedLeadId === safeLeadId) scrollDetailIntoView();
  } catch (error) {
    if (state.selectedLeadId !== safeLeadId) return;
    if (mobile && !current && resolveMobilePane() === "workspace") {
      rememberMobilePane("inbox");
      applyMobilePaneLayout();
    }
    handleCrmError(error, { fallbackMessage: "No se pudo abrir el cliente. Intenta de nuevo." });
  } finally {
    if (state.selectedLeadId === safeLeadId) setOpeningLead(false);
  }
}

function bindLeadCollectionInteractions(target, leads = [], { action = "quote" } = {}) {
  bindCustomerSmsButtons(target, openLeadWorkspace);
  target.querySelectorAll("[data-prevent-select]").forEach((element) => {
    element.addEventListener("click", (event) => {
      event.stopPropagation();
    });
  });

  if (action === "quote") {
    target.querySelectorAll("[data-card-open-quote]").forEach((button) => {
      button.addEventListener("click", async (event) => {
        event.stopPropagation();
        const leadId = String(button.getAttribute("data-card-open-quote") || "").trim();

        if (!leadId) {
          return;
        }

        await openQuoteComposer(leadId);
      });
    });
  } else {
    target.querySelectorAll("[data-card-open-lead]").forEach((button) => {
      button.addEventListener("click", async (event) => {
        event.stopPropagation();
        const leadId = String(button.getAttribute("data-card-open-lead") || "").trim();

        if (!leadId) {
          return;
        }

        await openLeadWorkspace(leadId);
      });
    });
  }

  target.querySelectorAll("[data-lead-id]").forEach((card) => {
    card.addEventListener("click", async () => {
      const leadId = String(card.getAttribute("data-lead-id") || "").trim();

      if (!leadId) {
        return;
      }

      await openLeadWorkspace(leadId);
    });
    card.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        card.click();
      }
    });
  });
}

function renderLeadList(leads = []) {
  if (!leadList) {
    return;
  }

  if (collectionCount) {
    collectionCount.textContent = `${leads.length} lead${leads.length === 1 ? "" : "s"}`;
  }

  if (!leads.length) {
    leadList.innerHTML = "";
    emptyState.hidden = false;
    return;
  }

  emptyState.hidden = true;
  // Newest conversation first, like a phone's message list.
  const ordered = [...leads].sort((a, b) => getLeadActivityTime(b) - getLeadActivityTime(a));
  leadList.innerHTML = ordered.map((lead) => buildLeadCardMarkup(lead, { action: "quote" })).join("");
  bindLeadCollectionInteractions(leadList, ordered, { action: "quote" });
}

function renderCompletedLeadList(leads = []) {
  if (!completedPanel || !completedList || !completedCount || !completedEmptyState) {
    return;
  }

  const safeLeads = Array.isArray(leads) ? leads.filter((lead) => lead?.id) : [];
  const shouldShow = state.view === "leads" && !state.filters.status && safeLeads.length > 0;

  completedPanel.hidden = !shouldShow;

  if (!shouldShow) {
    completedList.innerHTML = "";
    completedEmptyState.hidden = true;
    return;
  }

  completedCount.textContent = `${safeLeads.length} ganados`;

  if (!safeLeads.length) {
    completedList.innerHTML = "";
    completedEmptyState.hidden = false;
    return;
  }

  completedEmptyState.hidden = true;
  completedList.innerHTML = safeLeads
    .map((lead) => buildLeadCardMarkup(lead, { action: "open" }))
    .join("");
  bindLeadCollectionInteractions(completedList, safeLeads, { action: "open" });
}

function renderLeadCollections(dashboard = {}) {
  const activeLeads = Array.isArray(dashboard?.leads) ? dashboard.leads : [];
  const completedLeads = Array.isArray(dashboard?.completedLeads) ? dashboard.completedLeads : [];

  syncLeadCollectionCopy(dashboard, activeLeads, completedLeads);
  renderLeadList(activeLeads);
  renderCompletedLeadList(completedLeads);
}

function renderApplicantList(applicants = []) {
  if (!leadList) {
    return;
  }

  if (completedPanel) {
    completedPanel.hidden = true;
  }

  if (collectionCount) {
    collectionCount.textContent = `${applicants.length} candidato${applicants.length === 1 ? "" : "s"}`;
  }

  if (!applicants.length) {
    leadList.innerHTML = "";
    emptyState.hidden = false;
    return;
  }

  emptyState.hidden = true;
  leadList.innerHTML = applicants.map(person => phoneListRow(person, {
    candidate: true,
    isActive: person.id === state.selectedApplicantId,
    time: Date.parse(person.updatedAt || person.lastContactAt || person.createdAt) || 0,
    preview: person.lastUserMessage || person.detailsSummary || person.experienceSummary ||
      person.location || person.phoneDisplay || person.email || "Sin mensajes todavía",
    meta: [person.statusLabel, person.positionApplied || person.roleTrack,
      person.nextActionAt ? formatPhoneDay(person.nextActionAt) + " " + formatPhoneTime(person.nextActionAt) : person.location].filter(Boolean).join(" · "),
  })).join("");
  leadList.querySelectorAll("[data-applicant-id]").forEach(row => {
    const open = () => openApplicantWorkspace(row.dataset.applicantId);
    row.addEventListener("click", open);
    row.addEventListener("keydown", event => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        open();
      }
    });
  });
}

async function openApplicantWorkspace(id) {
  const applicant = state.applicants.find(item => item.id === id);
  if (!applicant || state.view !== "applicants") return;
  rememberSelectedApplicant(id);
  leadList.querySelectorAll("[data-applicant-id]").forEach(row => {
    row.classList.toggle("is-active", row.dataset.applicantId === id);
  });
  state.applicantDetailTab = "contact";
  const current = state.applicantDetail?.applicant?.id === id;
  renderApplicantDetail(current ? state.applicantDetail : { applicant, loading: true });
  openMobileWorkspacePane();
  try {
    await loadApplicantDetail(id);
  } catch (error) {
    handleCrmError(error, { fallbackMessage: "No pude actualizar la ficha. Vuelve a intentarlo." });
  }
}

function renderActivityCards(target, activities = [], options = {}) {
  if (!target) {
    return;
  }

  const hideBody = Boolean(options.hideBody);

  if (!activities.length) {
    target.innerHTML = '<p class="crm-empty-state">Aun no hay actividad guardada.</p>';
    return;
  }

  target.innerHTML = activities
    .map(
      (item) => `
        <article class="crm-activity-card">
          <div class="crm-lead-card-head">
            <h3>${escapeHtml(item.title || "Actividad")}</h3>
            <span class="crm-chip">${escapeHtml(formatDate(item.createdAt) || "")}</span>
          </div>
          ${item.body && !hideBody ? `<p>${escapeHtml(item.body)}</p>` : ""}
          ${
            item.pagePath
              ? `<div class="crm-activity-meta"><span>${escapeHtml(item.pagePath)}</span></div>`
              : ""
          }
        </article>
      `,
    )
    .join("");
}

function renderConversationThread(
  target,
  summaryTarget,
  messages = [],
  {
    assistantLabel = "Agustin 2.0",
    userLabel = "Cliente",
    emptySummary = "Sin transcript guardado.",
    emptyBody = "Todavia no hay conversacion guardada para este registro.",
    conversationSummary = "",
  } = {},
) {
  if (!target || !summaryTarget) {
    return;
  }

  const safeMessages = Array.isArray(messages) ? messages.filter((item) => item?.content) : [];
  const safeConversationSummary = String(conversationSummary || "").trim();

  if (!safeMessages.length) {
    summaryTarget.textContent = safeConversationSummary || emptySummary;
    target.innerHTML = `<p class="crm-empty-state">${escapeHtml(emptyBody)}</p>`;
    return;
  }

  summaryTarget.textContent = safeConversationSummary
    ? `${safeConversationSummary} · ${safeMessages.length} mensaje${safeMessages.length === 1 ? "" : "s"} guardados`
    : `${safeMessages.length} mensaje${safeMessages.length === 1 ? "" : "s"} guardados`;
  target.innerHTML = safeMessages
    .map((item) => {
      const role = item.role === "assistant" ? "assistant" : "user";
      const roleLabel = role === "assistant" ? assistantLabel : userLabel;

      return `
        <article class="crm-conversation-card" data-role="${escapeHtml(role)}">
          <div class="crm-lead-card-head">
            <h3>${escapeHtml(roleLabel)}</h3>
            <span class="crm-chip">${escapeHtml(formatDate(item.createdAt) || "")}</span>
          </div>
          <p>${escapeHtml(item.content || "")}</p>
        </article>
      `;
    })
    .join("");
}

function normalizeSearchKingsSmsMediaUrl(value = "") {
  try {
    const url = new URL(String(value || "").trim());

    // SMS attachments are delivered through SearchKings' Plivo media host.
    return url.protocol === "https:" && url.hostname === "media.plivo.com" ? url.href : "";
  } catch {
    return "";
  }
}

function getSearchKingsSmsMediaUrls(detail = null) {
  const urls = [];
  const addUrl = (value) => {
    const safeUrl = normalizeSearchKingsSmsMediaUrl(value);
    if (safeUrl && !urls.includes(safeUrl)) {
      urls.push(safeUrl);
    }
  };

  (Array.isArray(detail?.activity) ? detail.activity : []).forEach((activity) => {
    if (activity?.activityType !== "searchkings_sms") {
      return;
    }

    (Array.isArray(activity?.meta?.mediaUrls) ? activity.meta.mediaUrls : []).forEach(addUrl);
  });

  // Keeps the first imported SMS leads useful too, before media metadata existed in the UI.
  const details = String(detail?.lead?.details || "");
  Array.from(details.matchAll(/^Media:\s*(https:\/\/[^\s]+)/gim)).forEach((match) => addUrl(match[1]));

  return urls;
}

function mountSearchKingsSmsMediaPreviews() {
  if (!photoGrid) {
    return;
  }

  photoGrid.querySelectorAll("[data-crm-sms-media-preview]").forEach((preview) => {
    const mediaUrl = preview.dataset.crmSmsMediaPreview || "";
    const openLink = preview.closest(".crm-sms-media-card")?.querySelector("[data-crm-sms-media-link]");
    const choose = preview.closest(".crm-sms-media-card").querySelector("[data-job-sms-photo]");
    const showFallback = () => {
      preview.replaceChildren();
      const message = document.createElement("span");
      message.className = "crm-sms-media-fallback";
      message.textContent = "Vista previa no disponible. Abre el archivo original.";
      preview.append(message);
    };
    const showVideo = () => {
      const video = document.createElement("video");
      video.controls = true;
      video.preload = "metadata";
      video.playsInline = true;
      video.src = mediaUrl;
      video.addEventListener("error", showFallback, { once: true });
      preview.replaceChildren(video);
      openLink.textContent = "Abrir video";
    };
    const image = document.createElement("img");

    image.addEventListener("load", () => { choose.hidden = false; }, { once: true });
    image.src = mediaUrl;
    image.alt = "Foto recibida por SMS";
    image.loading = "lazy";
    image.referrerPolicy = "no-referrer";
    image.addEventListener("error", showVideo, { once: true });
    preview.replaceChildren(image);
  });
}

function visitAssetKind(asset) {
  if (asset.kind === "video" || asset.mimeType?.startsWith("video/")) return "video";
  if (asset.kind === "audio" || asset.mimeType?.startsWith("audio/")) return "audio";
  return "image";
}

function renderVisitAudio(asset) {
  const status = asset.transcriptStatus || "unavailable";
  const statusText = {
    awaiting_approval: "Audio guardado", pending: "Preparando transcripción", ready: "Transcripción lista",
    empty: "No se detectó voz", failed: "No se pudo transcribir", unavailable: "Audio disponible",
  }[status] || "";
  return `
    <article class="crm-photo-card crm-visit-audio">
      <span>${escapeHtml(asset.fileName || "Audio de visita")}</span>
      <audio controls preload="none" data-visit-audio="${escapeAttribute(asset.id)}" src="${escapeAttribute(asset.downloadUrl)}"></audio>
      <small>${escapeHtml([asset.uploadedAt && formatDate(asset.uploadedAt), statusText].filter(Boolean).join(" · "))}</small>
      <div class="crm-card-actions">
        ${["awaiting_approval", "failed", "unavailable"].includes(status)
          ? `<button class="crm-card-action" type="button" data-visit-request-transcript="${escapeAttribute(asset.id)}">${status === "failed" ? "Reintentar transcripción" : "Transcribir audio"}</button>`
          : `<button class="crm-card-action" type="button" data-visit-transcript="${escapeAttribute(asset.id)}">Ver transcripción</button>`}
        ${status === "ready" ? `<button type="button" class="crm-card-action" data-visit-estimate="${escapeAttribute(asset.id)}">Preparar borrador con este audio</button>` : ""}
      </div>
    </article>`;
}

function formatVisitMoment(moment) {
  const offset = moment.offsetMs / 1000;
  const seconds = moment.approximate ? Math.round(offset) : Math.floor(offset);
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}

function renderVisitPhoto(asset, selectedPhotoId) {
  const name = escapeHtml(asset.fileName || "Foto de la visita");
  const url = escapeAttribute(asset.downloadUrl || "#");
  const image = `<img src="${url}" alt="${name}" loading="lazy" />`;
  const selected = selectedPhotoId === asset.id;
  const choose = `<button type="button" class="crm-card-action" data-job-photo="${escapeAttribute(asset.id)}"
    ${selected ? "disabled" : ""}>${selected ? "✓ Foto de la ficha" : "Usar en la ficha"}</button>`;
  const moment = asset.audioMoment;
  if (moment?.status === "ready") {
    return `
      <article class="crm-photo-card">
        <button type="button" class="crm-photo-moment" data-visit-moment="${escapeAttribute(asset.id)}"
          data-audio-url="${escapeAttribute(moment.audioUrl)}" data-offset-ms="${moment.offsetMs}"
          data-moment-label="${escapeAttribute(formatVisitMoment(moment))}" data-approximate="${Boolean(moment.approximate)}">
          ${image}
          <span>▶ Audio · ${moment.approximate ? "≈ " : ""}${formatVisitMoment(moment)}</span>
        </button>
        <a class="crm-card-action" href="${url}" target="_blank" rel="noreferrer">Abrir foto</a>
        ${choose}
      </article>`;
  }
  return `
    <article class="crm-photo-card">
      <a class="crm-visit-photo-link" href="${url}" target="_blank" rel="noreferrer">
        ${image}
        <span>${name}</span>
      </a>
      ${moment?.status === "pending" ? `<small>${formatVisitMoment(moment)} · Audio pendiente</small>` : ""}
      ${choose}
    </article>`;
}

function renderLeadAssets(assets = [], smsMediaUrls = []) {
  if (!photoSection || !photoGrid || !photoSummary) return;

  const leadId = state.leadDetail?.lead?.id || "";
  if (visitGallery.leadId !== leadId) {
    visitGallery = { leadId, older: [], nextBefore: undefined };
  }
  const current = Array.isArray(assets) ? assets.filter(item => item?.downloadUrl) : [];
  const savedIds = new Set(current.map(item => item.id));
  const currentAudio = new Map(current.filter(item => item.visitSessionId && visitAssetKind(item) === "audio")
    .map(item => [item.visitSessionId, item]));
  const older = visitGallery.older.filter(item => !savedIds.has(item.id)).map(item => {
    const audio = currentAudio.get(item.visitSessionId);
    if (!audio || item.audioMoment?.status !== "pending") return item;
    return { ...item, audioMoment: { ...item.audioMoment, status: "ready", audioUrl: audio.downloadUrl } };
  });
  const safeAssets = current.concat(older);
  const safeSmsMediaUrls = Array.isArray(smsMediaUrls)
    ? smsMediaUrls.map(normalizeSearchKingsSmsMediaUrl).filter(Boolean) : [];
  if (visitMore) {
    const next = visitGallery.nextBefore === undefined && current.length >= 24
      ? current.at(-1)?.id : visitGallery.nextBefore;
    visitMore.hidden = !next || !leadId;
    visitMore.dataset.before = next || "";
  }
  photoSection.hidden = !leadId;
  const selectedPhotoId = state.leadDetail?.lead?.jobPhoto?.assetId;
  const signature = JSON.stringify([leadId, selectedPhotoId, safeAssets.map(x => [x.id, x.downloadUrl, x.transcriptStatus, x.audioMoment]), safeSmsMediaUrls]);
  if (photoGrid.dataset.visitSignature === signature) return;
  photoGrid.dataset.visitSignature = signature;

  const keepPlaying = new Map();
  photoGrid.querySelectorAll("audio[data-visit-audio]").forEach(element => {
    if (safeAssets.some(asset => asset.id === element.dataset.visitAudio)) keepPlaying.set(element.dataset.visitAudio, element);
    else element.pause();
  });

  if (!safeAssets.length && !safeSmsMediaUrls.length) {
    photoSummary.textContent = "Todavía no hay archivos de la visita.";
    photoGrid.replaceChildren();
    return;
  }
  const counts = { image: 0, video: 0, audio: 0 };
  safeAssets.forEach(asset => { counts[visitAssetKind(asset)] += 1; });
  const label = (count, word) => count ? `${count} ${word}${count === 1 ? "" : "s"}` : "";
  photoSummary.textContent = [
    label(counts.image, "foto"), label(counts.video, "video"), label(counts.audio, "audio"),
    safeSmsMediaUrls.length ? `${label(safeSmsMediaUrls.length, "archivo")} de SMS` : "",
  ].filter(Boolean).join(" · ");
  photoGrid.innerHTML = [
    ...safeAssets.map((asset) =>
      visitAssetKind(asset) === "audio" ? renderVisitAudio(asset)
        : visitAssetKind(asset) === "video"
        ? `
        <article class="crm-photo-card crm-video-card">
          <video
            src="${escapeHtml(asset.downloadUrl || "")}"
            controls
            playsinline
            preload="metadata"
          ></video>
          <span>${escapeHtml(asset.fileName || "Project video")}</span>
          <a href="${escapeHtml(asset.downloadUrl || "#")}" target="_blank" rel="noreferrer">Abrir video</a>
        </article>
      `
        : renderVisitPhoto(asset, selectedPhotoId),
    ),
    ...safeSmsMediaUrls.map(
      (mediaUrl, index) => `
        <article class="crm-photo-card crm-sms-media-card">
          <div class="crm-sms-media-preview" data-crm-sms-media-preview="${escapeAttribute(mediaUrl)}"></div>
          <span>Archivo de SMS ${index + 1}</span>
          <a data-crm-sms-media-link href="${escapeAttribute(mediaUrl)}" target="_blank" rel="noreferrer">Abrir archivo</a>
          <button type="button" class="crm-card-action" data-job-sms-photo="${escapeAttribute(mediaUrl)}" hidden>Usar en la ficha</button>
        </article>
      `,
    ),
  ].join("");
  photoGrid.querySelectorAll("audio[data-visit-audio]").forEach(element => {
    const previous = keepPlaying.get(element.dataset.visitAudio);
    if (previous) element.replaceWith(previous);
  });
  mountSearchKingsSmsMediaPreviews();
}

async function loadOlderVisitMedia() {
  const gallery = visitGallery;
  const before = visitMore?.dataset.before;
  if (!before || !gallery.leadId || visitMore.disabled) return;
  visitMore.disabled = true;
  try {
    const data = await apiRequest("/api/metalworks-crm/v1/leads/" + encodeURIComponent(gallery.leadId)
      + "/media?before=" + encodeURIComponent(before));
    if (gallery !== visitGallery) return;
    gallery.older.push(...(data.assets || []));
    gallery.nextBefore = data.nextBefore || null;
    renderLeadAssets(state.leadDetail?.assets || [], getSearchKingsSmsMediaUrls(state.leadDetail));
  } catch (error) {
    if (gallery === visitGallery) mobileTools.notify(error.message, 6000);
  } finally {
    visitMore.disabled = false;
  }
}

async function showVisitTranscript(assetId) {
  if (!visitTranscriptDialog || visitTranscriptDialog.open) return;
  const leadId = state.leadDetail?.lead?.id;
  const status = visitTranscriptDialog.querySelector("[data-visit-transcript-status]");
  const content = visitTranscriptDialog.querySelector("[data-visit-transcript-text]");
  status.textContent = "Consultando la transcripción…";
  content.textContent = "";
  visitTranscriptDialog.showModal();
  try {
    const result = await apiRequest("/api/metalworks-crm/v1/assets/" + encodeURIComponent(assetId) + "/transcript");
    if (!visitTranscriptDialog.open || state.leadDetail?.lead?.id !== leadId) return;
    content.textContent = result.transcript || "";
    status.textContent = {
      ready: result.truncated ? "La transcripción disponible se acortó. El audio completo sigue en la ficha." : "",
      awaiting_approval: "El audio está guardado. Puedes solicitar su transcripción desde la ficha.",
      pending: "El audio está guardado. La transcripción todavía se está preparando.",
      empty: "No se detectó conversación. Puedes escuchar el audio en la ficha.",
      failed: "El audio está guardado, pero no se pudo transcribir.",
      unavailable: "La transcripción no está disponible para este audio.",
    }[result.status] || "";
    if (result.status !== "pending") void loadLeadDetail(leadId).catch(() => {});
  } catch (error) {
    if (visitTranscriptDialog.open && state.leadDetail?.lead?.id === leadId) status.textContent = error.message;
  }
}

async function requestVisitTranscript(button) {
  const leadId = state.leadDetail?.lead?.id;
  const assetId = button.dataset.visitRequestTranscript;
  if (!leadId || leadId !== state.selectedLeadId || !assetId || button.disabled) return;
  if (!window.confirm("Se enviará el audio completo de esta grabación a OpenAI para transcribirlo. Confirma que tienes permiso del cliente para compartir la grabación con ese fin.")) return;
  button.disabled = true;
  try {
    await apiRequest("/api/metalworks-crm/assets/" + encodeURIComponent(assetId) + "/request-transcript", {
      method: "POST", body: { leadId, confirm: "send_full_audio_to_openai" },
    });
    if (state.selectedLeadId === leadId) {
      mobileTools.notify("Transcripción solicitada.");
      await loadLeadDetail(leadId);
    }
  } catch (error) {
    mobileTools.notify(error.message, 6000);
  } finally {
    button.disabled = false;
  }
}

function playVisitMoment(button) {
  if (!visitMomentDialog || state.selectedLeadId !== state.leadDetail?.lead?.id) return;
  const player = visitMomentDialog.querySelector("audio");
  const title = visitMomentDialog.querySelector("h2");
  const status = visitMomentDialog.querySelector("[data-visit-moment-status]");
  const { audioUrl, offsetMs, momentLabel, approximate } = button.dataset;
  const offset = Number(offsetMs) / 1000;
  if (!audioUrl || !Number.isFinite(offset) || offset < 0) return;

  photoGrid.querySelectorAll("audio").forEach(audio => audio.pause());
  title.textContent = `Audio de la foto · ${approximate === "true" ? "≈ " : ""}${momentLabel}`;
  status.textContent = "";
  player.onloadedmetadata = () => {
    if (Math.abs(player.currentTime - offset) > 0.05) player.currentTime = offset;
  };
  // A temporal fragment lets playback begin at the offset before any audio is played.
  player.src = `${audioUrl}#t=${offset}`;
  visitMomentDialog.showModal();
  void player.play().catch(error => {
    if (error.name === "NotAllowedError" && visitMomentDialog.open) {
      status.textContent = "Toca reproducir para escuchar este momento.";
    }
  });
}

async function changeJobPhoto(button) {
  const lead = state.leadDetail?.lead;
  if (!lead?.id || lead.id !== state.selectedLeadId || button.disabled) return;
  const body = { previousId: lead.jobPhoto?.id || null };
  if (button.hasAttribute("data-job-photo-clear")) body.clear = true;
  else if (button.dataset.jobSmsPhoto) body.smsUrl = button.dataset.jobSmsPhoto;
  else body.assetId = button.dataset.jobPhoto;
  button.disabled = true;
  try {
    await apiRequest(`/api/metalworks-crm/v1/leads/${encodeURIComponent(lead.id)}/job-photo`, { method: "POST", body });
    if (lead.id === state.selectedLeadId) {
      mobileTools.notify(body.clear ? "Iniciales restauradas." : "Foto del trabajo actualizada.");
    }
    await refreshDashboardSafely();
  } catch (error) {
    mobileTools.notify(error.message, 6000);
    if (error.status === 409) await refreshDashboardSafely();
  } finally {
    button.disabled = false;
  }
}

function bindVisitMedia() {
  document.addEventListener("error", event => {
    if (event.target.matches?.("img.crm-job-photo")) event.target.remove();
  }, true);
  const clearPhoto = document.querySelector("[data-job-photo-clear]");
  clearPhoto.addEventListener("click", () => void changeJobPhoto(clearPhoto));
  visitRecorder = bindVisitAudioRecorder({
    enqueue: mobileTools.enqueue,
    notify: mobileTools.notify,
  });
  document.querySelectorAll("[data-visit-picker]").forEach(button => {
    const input = photoSection?.querySelector(`[data-visit-file="${button.dataset.visitPicker}"]`);
    if (!input) return;
    button.addEventListener("click", () => {
      const leadId = state.leadDetail?.lead?.id;
      if (!leadId || state.selectedLeadId !== leadId || visitRecorder?.busy()) return;
      input.dataset.lead = leadId;
      input.click();
    });
    input.addEventListener("change", handleManualPhotoUpload);
  });
  visitMore?.addEventListener("click", loadOlderVisitMedia);
  const momentPlayer = visitMomentDialog?.querySelector("audio");
  momentPlayer?.addEventListener("error", () => {
    if (visitMomentDialog.open) {
      visitMomentDialog.querySelector("[data-visit-moment-status]").textContent = "No pude reproducir el audio. Vuelve a tocar la foto para reintentar.";
    }
  });
  visitMomentDialog?.addEventListener("close", () => {
    momentPlayer.pause();
    momentPlayer.onloadedmetadata = null;
    momentPlayer.removeAttribute("src");
    momentPlayer.load();
  });
  photoGrid?.addEventListener("click", (event) => {
    const choose = event.target.closest("[data-job-photo], [data-job-sms-photo]");
    if (choose) return void changeJobPhoto(choose);
    const moment = event.target.closest("[data-visit-moment]");
    if (moment) playVisitMoment(moment);
    const show = event.target.closest("[data-visit-transcript]");
    const request = event.target.closest("[data-visit-request-transcript]");
    const estimate = event.target.closest("[data-visit-estimate]");
    if (request) void requestVisitTranscript(request);
    if (show) void showVisitTranscript(show.dataset.visitTranscript);
    if (estimate && state.selectedLeadId === state.leadDetail?.lead?.id) {
      setDetailTab("profile");
      const section = documentDictation?.closest("details");
      if (section) {
        section.open = true;
        section.scrollIntoView({ block: "start" });
      }
      void prepareClientDocument(estimate.dataset.visitEstimate);
    }
  });
}

function syncManualPhotoUploadUi(lead = null) {
  const enabled = Boolean(lead?.id);

  if (photoUploadTrigger) {
    photoUploadTrigger.disabled = !enabled;
    photoUploadTrigger.textContent = "Adjuntar archivos";
  }

  if (photoUploadInput) {
    photoUploadInput.disabled = !enabled;
  }
}

const contactView = document.querySelector('[data-crm-detail-view="contact"]');
const contactAvatar = contactView?.querySelector("[data-crm-contact-avatar]");
const contactName = contactView?.querySelector("[data-crm-contact-name]");
const contactSubtitle = contactView?.querySelector("[data-crm-contact-subtitle]");
const contactNotice = contactView?.querySelector("[data-crm-contact-notice]");
const contactGroups = contactView?.querySelector("[data-crm-contact-groups]");
const contactFieldsToggle = contactView?.querySelector("[data-crm-contact-fields-toggle]");
const contactFieldsPicker = contactView?.querySelector("[data-crm-contact-fields-picker]");
const contactFieldsOptions = contactView?.querySelector("[data-crm-contact-fields-options]");

const CRM_CONTACT_GROUPS = [
  { key: "contact", label: "" },
  { key: "work", label: "" },
  { key: "money", label: "" },
  { key: "other", label: "" },
];

const CRM_CONTACT_FIELDS = [
  { key: "phone", label: "celular", group: "contact", value: (lead) => formatUsPhone(lead.phoneDisplay || lead.phone || ""),
    href: (lead) => (getLeadPhoneDigits(lead) ? buildTelHref(getLeadPhoneDigits(lead)) : "") },
  { key: "email", label: "email", group: "contact", value: (lead) => lead.email || "",
    href: (lead) => (lead.email ? `mailto:${lead.email}` : "") },
  { key: "address", label: "dirección", group: "contact",
    value: (lead) => (lead.addressLine
      ? [lead.addressLine, lead.city, lead.zipCode].filter(Boolean).join(", ")
      : lead.location || [lead.city, lead.zipCode].filter(Boolean).join(", ")),
    href: (lead) => { const href = buildMapsHref(lead); return href !== "#" ? href : ""; }, external: true },
  { key: "bestTime", label: "mejor hora para llamar", group: "contact",
    value: (lead) => [lead.bestContactDay, lead.bestContactTime].filter(Boolean).join(" · ") },
  { key: "nextAction", label: "próxima cita o seguimiento", group: "work",
    value: (lead) => (lead.nextActionAt ? `${formatDate(lead.nextActionAt)}${lead.nextAction ? ` · ${lead.nextAction}` : ""}` : "") },
  { key: "assigned", label: "lo atiende", group: "work", value: (lead) => lead.appointmentAssignedTo || "" },
  { key: "service", label: "servicio", group: "work", value: (lead) => lead.projectType || "" },
  { key: "project", label: "proyecto", group: "work", value: (lead) => lead.details || "" },
  { key: "estimate", label: "estimado", group: "money", value: (lead) => (lead.estimateAmount ? formatCurrency(lead.estimateAmount) : "") },
  { key: "collected", label: "cobrado", group: "money", value: (lead) => (lead.invoiceDepositAmount ? formatCurrency(lead.invoiceDepositAmount) : "") },
  { key: "balance", label: "saldo pendiente", group: "money",
    value: (lead) => (lead.invoiceBalanceDue && lead.clientDocumentType === "invoice" ? formatCurrency(lead.invoiceBalanceDue) : "") },
  { key: "source", label: "de dónde llegó", group: "other", value: (lead) => getLeadSourceLabel(lead) || "" },
  { key: "created", label: "llegó el", group: "other", value: (lead) => formatDate(lead.createdAt) || "" },
  { key: "lastContact", label: "último contacto", group: "other", value: (lead) => formatDate(lead.lastContactAt) || "" },
  { key: "notes", label: "notas privadas", group: "other", value: (lead) => lead.privateNotes || "" },
];

const CRM_CONTACT_DEFAULT_FIELDS = ["phone", "email", "address", "nextAction", "assigned", "service", "project", "estimate"];

function contactFieldsStorageKey() {
  return `crm-contact-fields:${String(userChip?.textContent || "equipo").trim().toLowerCase()}`;
}

function getVisibleContactFields() {
  try {
    const saved = JSON.parse(localStorage.getItem(contactFieldsStorageKey()) || "null");
    if (Array.isArray(saved)) return saved.filter((key) => CRM_CONTACT_FIELDS.some((field) => field.key === key));
  } catch {
    // Unreadable preferences fall back to the default card.
  }
  return CRM_CONTACT_DEFAULT_FIELDS.slice();
}

function saveVisibleContactFields(keys = []) {
  try {
    localStorage.setItem(contactFieldsStorageKey(), JSON.stringify(keys));
  } catch {
    // Without storage the choice lasts until the page reloads.
  }
}

function getContactDisplayName(lead = {}) {
  const name = String(lead.fullName || "").trim();
  if (!name || /^SMS \+?\d+$/i.test(name)) return formatUsPhone(lead.phoneDisplay || lead.phone || "") || "Sin nombre";
  return name;
}

function getContactInitials(lead = {}) {
  const name = String(lead.fullName || "").trim();
  if (!name || /^SMS \+?\d+$/i.test(name)) return "#";
  const words = name.split(/\s+/).filter((word) => /[a-záéíóúñ]/i.test(word));
  return (words.length > 1 ? words[0][0] + words[words.length - 1][0] : (words[0] || "?").slice(0, 2)).toUpperCase();
}

function renderContactFieldsPicker() {
  if (!contactFieldsOptions) return;
  const visible = new Set(getVisibleContactFields());
  contactFieldsOptions.innerHTML = CRM_CONTACT_FIELDS.map((field) => `
    <label class="crm-phone-field-option">
      <input type="checkbox" value="${escapeAttribute(field.key)}" ${visible.has(field.key) ? "checked" : ""} />
      <span>${escapeHtml(field.label)}</span>
    </label>`).join("");
}

function renderContactCard(lead = null) {
  if (!contactView) return;
  if (!lead) {
    contactGroups.innerHTML = "";
    return;
  }
  const initials = getContactInitials(lead);
  contactAvatar.innerHTML = escapeHtml(initials) + jobPhotoMarkup(lead);
  document.querySelector("[data-job-photo-clear]").hidden = !lead.jobPhoto;
  contactAvatar.dataset.tone = String(contactTone(lead));
  contactName.textContent = getContactDisplayName(lead);
  contactSubtitle.textContent = [lead.statusLabel, lead.projectType, lead.appointmentAssignedTo].filter(Boolean).join(" · ");

  const unnamed = initials === "#";
  contactNotice.hidden = !unnamed;
  contactNotice.textContent = unnamed
    ? "Este cliente escribió por texto y todavía no tiene nombre. Pónselo en Detalles. Si ya existía con otro número, pídele a tu asistente que los una."
    : "";

  const phoneDigits = getLeadPhoneDigits(lead);
  const mapsHref = buildMapsHref(lead);
  const quick = {
    text: { enabled: Boolean(phoneDigits) },
    call: { enabled: Boolean(phoneDigits), href: phoneDigits ? buildTelHref(phoneDigits) : "#" },
    map: { enabled: mapsHref !== "#", href: mapsHref },
    email: { enabled: Boolean(lead.email), href: lead.email ? `mailto:${lead.email}` : "#" },
  };
  contactView.querySelectorAll("[data-crm-contact-quick]").forEach((element) => {
    const action = quick[element.dataset.crmContactQuick] || { enabled: false };
    element.classList.toggle("is-disabled", !action.enabled);
    element.setAttribute("aria-disabled", action.enabled ? "false" : "true");
    if (element.tagName === "A") element.setAttribute("href", action.enabled ? action.href : "#");
    if (element.dataset.crmContactQuick === "call") element.dataset.crmBusinessCall = action.enabled ? lead.id : "";
  });

  const visible = new Set(getVisibleContactFields());
  contactGroups.innerHTML = CRM_CONTACT_GROUPS.map((group) => {
    const rows = CRM_CONTACT_FIELDS.filter((field) => field.group === group.key && visible.has(field.key))
      .map((field) => ({ field, value: String(field.value(lead) || "").trim() }))
      .filter(({ value }) => value)
      .map(({ field, value }) => {
        const href = field.href?.(lead) || "";
        const shown = escapeHtml(value).replace(/\n/g, "<br>");
        return `<div class="crm-phone-row" data-contact-field="${field.key}">
          <span class="crm-phone-row-label">${escapeHtml(field.label)}</span>
          ${href
            ? `<a class="crm-phone-row-value is-link" href="${escapeAttribute(href)}"${field.external ? ' target="_blank" rel="noreferrer"' : ""}>${shown}</a>`
            : `<span class="crm-phone-row-value">${shown}</span>`}
        </div>`;
      });
    return rows.length ? `<div class="crm-phone-group">${rows.join("")}</div>` : "";
  }).join("") || '<p class="crm-phone-empty">No hay datos para mostrar. Usa «Elegir datos» o llénalos en Detalles.</p>';

}

function bindContactCard() {
  if (!contactView) return;
  contactFieldsToggle?.addEventListener("click", () => {
    const open = contactFieldsPicker.hidden;
    if (open) renderContactFieldsPicker();
    contactFieldsPicker.hidden = !open;
    contactFieldsToggle.setAttribute("aria-expanded", open ? "true" : "false");
    contactFieldsToggle.textContent = open ? "Listo" : "Elegir datos";
  });
  contactFieldsOptions?.addEventListener("change", () => {
    const keys = Array.from(contactFieldsOptions.querySelectorAll("input:checked")).map((input) => input.value);
    saveVisibleContactFields(keys);
    renderContactCard(state.leadDetail?.lead || null);
  });
  contactView.querySelectorAll("[data-crm-contact-quick]").forEach((element) => {
    element.addEventListener("click", (event) => {
      if (element.classList.contains("is-disabled")) {
        event.preventDefault();
        return;
      }
      if (element.dataset.crmContactQuick === "text") {
        event.preventDefault();
        openCustomerSmsPanel();
      }
    });
  });
  contactView.querySelectorAll("[data-crm-contact-open]").forEach((button) => {
    button.addEventListener("click", () => {
      const target = button.dataset.crmContactOpen;
      setDetailTab(target);
    });
  });
}

function syncDetailQuickActions(lead = null) {
  const phoneDigits = getLeadPhoneDigits(lead);
  const hasPhone = Boolean(phoneDigits);
  const hasEmail = Boolean(lead?.email);
  const mapsHref = buildMapsHref(lead);
  const hasMap = mapsHref !== "#";
  const documentType = normalizeClientDocumentType(lead?.clientDocumentType || "");
  const documentLabel = getClientDocumentLabelEs(documentType);

  if (callLink) {
    callLink.hidden = !hasPhone;
    callLink.href = hasPhone ? buildTelHref(phoneDigits) : "#";
    callLink.dataset.crmBusinessCall = hasPhone ? lead.id : "";
  }

  if (textLink) {
    textLink.hidden = !hasPhone;
  }

  if (mapLink) {
    mapLink.hidden = !hasMap;
    mapLink.href = hasMap ? mapsHref : "#";
  }

  if (emailLink) {
    emailLink.hidden = !hasEmail;
    emailLink.href = hasEmail ? `mailto:${lead.email}` : "#";
  }

  if (markQuotedButton) {
    markQuotedButton.disabled = !lead?.id;
  }

  if (sendEstimateButton) {
    sendEstimateButton.disabled = !lead?.id || (!hasEmail && !hasPhone);
    sendEstimateButton.textContent = `Enviar ${documentLabel}`;
    sendEstimateButton.title = hasEmail || hasPhone ? "" : "Este lead no tiene correo ni teléfono";
  }
  if (estimateOptionsLink) {
    estimateOptionsLink.hidden = !lead?.id;
    estimateOptionsLink.href = lead?.id ? "/metalworks-crm/estimate-options/?lead=" + encodeURIComponent(lead.id) : "#";
  }

  if (internalCostsLink) {
    internalCostsLink.hidden = !lead?.id;
    internalCostsLink.href = lead?.id ? "/metalworks-crm/costs/?lead=" + encodeURIComponent(lead.id) : "#";
  }

  if (openEmailDraftButton) {
    openEmailDraftButton.disabled = !lead?.id || !hasEmail;
    openEmailDraftButton.textContent = "Borrador de email";
  }

  if (copyEstimateButton) {
    copyEstimateButton.disabled = !lead?.id;
    copyEstimateButton.textContent = `Copiar texto del ${documentLabel}`;
  }

  if (deleteLeadButton) {
    deleteLeadButton.disabled = !lead?.id;
  }

  syncManualPhotoUploadUi(lead);
}

function syncLiveChatComposer(lead = null) {
  const enabled = Boolean(lead?.id && lead?.supportsLiveChatReply);

  if (liveChatPanel) {
    liveChatPanel.hidden = !enabled;
  }

  if (liveChatForm && !enabled) {
    liveChatForm.reset();
  }

  if (liveChatSendButton) {
    liveChatSendButton.disabled = !enabled || state.liveChatReplyBusy;
  }

  if (!enabled) {
    setLiveChatFeedback("", "");
  }
}

function applicantFieldsKey() {
  return "cmwf-applicant-fields:" + (state.me?.email || "equipo");
}

function applicantGroups(groups) {
  return groups.map(fields => {
    const rows = fields.filter(([, value]) => value != null && String(value).trim()).map(([label, value, href]) => {
      const text = escapeHtml(String(value)).replace(/\n/g, "<br>");
      return `<div class="crm-phone-row"><span class="crm-phone-row-label">${escapeHtml(label)}</span>
        ${href && href !== "#" ? `<a class="crm-phone-row-value is-link" href="${escapeAttribute(href)}">${text}</a>`
          : `<span class="crm-phone-row-value">${text}</span>`}</div>`;
    });
    return rows.length ? `<div class="crm-phone-group">${rows.join("")}</div>` : "";
  }).join("");
}

function renderApplicantContact(person) {
  const avatar = applicantContact.querySelector("[data-crm-applicant-avatar]");
  avatar.textContent = getContactInitials(person);
  avatar.dataset.tone = String(contactTone(person));
  applicantContact.querySelector("[data-crm-applicant-name]").textContent = getContactDisplayName(person);
  applicantContact.querySelector("[data-crm-applicant-subtitle]").textContent =
    [person.statusLabel, person.positionApplied || person.roleTrack].filter(Boolean).join(" · ");
  const phone = getLeadPhoneDigits(person);
  const actions = {
    call: phone.length === 10 ? buildTelHref(phone) : "",
    text: phone.length === 10 ? "#crm-applicant-sms-message" : "",
    email: person.email ? "mailto:" + person.email : "",
    map: person.location ? buildMapsHref(person) : "",
  };
  applicantContact.querySelectorAll("[data-crm-applicant-quick]").forEach(link => {
    const url = actions[link.dataset.crmApplicantQuick];
    link.classList.toggle("is-disabled", !url);
    link.setAttribute("aria-disabled", String(!url));
    if (url) link.href = url;
    else link.removeAttribute("href");
  });
  const fields = [
    ["Teléfono", formatUsPhone(person.phoneDisplay || person.phone || ""), actions.call],
    ["Correo", person.email, actions.email], ["Ubicación", person.location, actions.map],
    ["Idiomas", person.languages], ["Años de experiencia", person.yearsExperience],
    ["Disponibilidad", [person.bestInterviewDay, person.bestInterviewTime].filter(Boolean).join(" · ")],
    ["Siguiente paso", person.nextAction], ["Fecha de seguimiento", person.nextActionAt && formatDate(person.nextActionAt)],
    ["Experiencia", person.experienceSummary], ["Fuente", formatApplicantSource(person)],
  ];
  const selected = readStoredJson(applicantFieldsKey());
  const visible = ([label], index) => Array.isArray(selected) ? selected.includes(label) : index < 8;
  const picker = applicantPicker.querySelector("[data-crm-applicant-fields-options]");
  if (!picker.childElementCount) {
    picker.innerHTML = fields.map(([label], i) =>
      `<label class="crm-phone-field-option"><input type="checkbox" value="${escapeAttribute(label)}" ${visible(fields[i], i) ? "checked" : ""}>
        <span>${escapeHtml(label)}</span></label>`).join("");
  }
  const rows = fields.map((field, index) => visible(field, index) ? field : ["", ""]);
  applicantContact.querySelector("[data-crm-applicant-groups]").innerHTML =
    applicantGroups([rows.slice(0, 3), rows.slice(3)]) ||
    '<p class="crm-phone-empty">Sin datos visibles. Usa «Elegir datos» o abre Detalles.</p>';
}

function setApplicantDetailTab(tab = "contact") {
  const changed = tab !== state.applicantDetailTab;
  state.applicantDetailTab = tab;
  applicantDetailTabButtons.forEach(button => {
    const active = button.dataset.crmApplicantDetailTab === tab;
    button.classList.toggle("is-active", active);
    button.setAttribute("aria-pressed", String(active));
  });
  applicantDetailViews.forEach(view => { view.hidden = view.dataset.crmApplicantDetailView !== tab; });
  if (changed && isMobileCrmLayout() && resolveMobilePane() === "workspace") {
    window.scrollTo({ top: 0, behavior: "instant" });
  }
  if (changed && tab === "conversation") applicantConversationThread.scrollTop = applicantConversationThread.scrollHeight;
  if (changed) fitConversation();
}

function applicantSmsThreadVisible() {
  return state.view === "applicants" && state.applicantDetailTab === "conversation" &&
    Boolean(state.selectedApplicantId) && (!isMobileCrmLayout() || resolveMobilePane() === "workspace");
}

// Calls a candidate made before being moved from Leads stay under that lead, with their
// recordings and transcripts; the candidate's conversation shows them too.
let applicantCallsCache = { applicantId: "", leadId: "", calls: [] };

async function refreshApplicantCalls(detail) {
  const applicantId = detail?.applicant?.id || "";
  const leadId = String(detail?.leadId || "");
  if (!applicantId || !/^[0-9a-f]{24}$/i.test(leadId)) return;
  try {
    const { calls } = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(leadId)}/customer-calls`);
    if (state.applicantDetail?.applicant?.id !== applicantId) return;
    applicantCallsCache = { applicantId, leadId, calls: Array.isArray(calls) ? calls : [] };
    renderApplicantMessages(state.applicantDetail);
  } catch {
    // The conversation keeps what it already shows; opening the candidate again retries.
  }
}

function renderApplicantMessages(detail) {
  const person = detail.applicant;
  const messages = [...(detail.sourceConversation || []), ...(person.conversationHistory || [])]
    .filter(item => item?.content);
  const sms = detail.smsMessages || [];
  const smsAssetIds = new Set(sms.flatMap(message => (message.media || []).map(asset => asset.id)));
  const assets = (detail.sourceAssets || []).filter(asset => asset.downloadUrl && !smsAssetIds.has(asset.id));
  const calls = applicantCallsCache.applicantId === person.id ? applicantCallsCache.calls : [];
  const summary = detail.loading ? "Cargando conversación…" : detail.failed ? "No se pudo actualizar la conversación."
    : messages.length || sms.length || assets.length || calls.length ? "Historial de conversación" : "Sin conversación guardada";
  applicantConversationSummary.textContent = getContactDisplayName(person) + " · " + summary;
  const thread = applicantConversationThread;
  const nearEnd = thread.scrollHeight - thread.scrollTop - thread.clientHeight < 80;
  let day = "";
  const entries = [
    ...messages.map(message => ({ at: message.createdAt, message })),
    ...calls.map(call => ({ at: call.createdAt, call })),
    ...sms.map(text => ({ at: text.createdAt, text })),
    ...assets.map(asset => ({ at: asset.uploadedAt, asset })),
  ].sort((a, b) => (Date.parse(a.at) || 0) - (Date.parse(b.at) || 0));
  const html = entries.map(({ message, call, text, asset, at }) => {
    const next = at ? formatPhoneDay(at) : "";
    const divider = next && next !== day ? `<p class="crm-phone-day">${escapeHtml(next)}</p>` : "";
    day = next;
    if (call) return divider + renderPhoneThreadItem("call", call, applicantCallsCache.leadId);
    if (text) return divider + renderPhoneThreadItem("sms", text);
    if (asset) {
      const url = escapeAttribute(asset.downloadUrl);
      const attachment = asset.kind === "video"
        ? `<a href="${url}" target="_blank" rel="noreferrer">${escapeHtml(asset.fileName || "Ver video")}</a>`
        : renderPhoneBubbleMedia([{ url: asset.downloadUrl, fileName: asset.fileName }]);
      return divider + `<div class="crm-bubble-row is-in"><div class="crm-bubble">${attachment}</div></div>`;
    }
    const outgoing = message.role === "assistant";
    const time = message.createdAt ? formatPhoneTime(message.createdAt) : "";
    const meta = [outgoing ? "Asistente" : "Candidato", time].filter(Boolean).join(" · ");
    return `${divider}<div class="crm-bubble-row ${outgoing ? "is-out" : "is-in"}">
      <div class="crm-bubble"><span>${escapeHtml(message.content).replace(/\n/g, "<br>")}</span></div>
      <span class="crm-bubble-meta">${escapeHtml(meta)}</span></div>`;
  }).join("");
  if (thread.innerHTML !== html) thread.innerHTML = html;
  if (nearEnd) thread.scrollTop = thread.scrollHeight;
}

function renderApplicantSmsComposer(detail) {
  const recipient = detail?.sms?.recipient;
  const key = recipient && detail.applicant?.id ? `${detail.applicant.id}:${recipient}` : "";
  if (key && !applicantSmsDrafts.has(key)) {
    applicantSmsDrafts.set(key, { message: "", requestId: "", sending: false, feedback: "" });
  }
  const draft = applicantSmsDrafts.get(key) || null;
  if (draft !== applicantSmsDraft) applicantSmsInput.value = draft?.message || "";
  applicantSmsDraft = draft;
  const canSend = Boolean(key && detail.sms.reason === "");
  applicantSmsForm.hidden = !canSend;
  applicantSmsButton.disabled = Boolean(draft?.sending) || !canSend;
  applicantSmsInput.readOnly = Boolean(draft?.sending);
  applicantSmsFeedback.textContent = draft?.feedback || "";

  const notices = {
    sending_disabled: "El envío de textos espera la activación de la línea del negocio.",
    archived: "Este candidato está archivado.",
    no_phone: "Agrega un número válido a la ficha del candidato para responder por SMS.",
    opted_out: "Este candidato pidió no recibir textos. Puede reactivarlos enviando START.",
    no_consent: detail?.sms?.replyToInbound
      ? "Podrás responder por SMS cuando el candidato escriba a la línea del negocio sobre su solicitud."
      : "El candidato necesita enviar START a la línea del negocio.",
  };
  const notice = canSend
    ? `Responder desde ${formatUsPhone(detail.sms.sender)} a ${formatUsPhone(recipient)}`
    : notices[detail?.sms?.reason] || "";
  applicantSmsNotice.textContent = notice;
  applicantSmsNotice.hidden = !notice;
}

async function sendApplicantSms(event) {
  event.preventDefault();
  const detail = state.applicantDetail;
  const draft = applicantSmsDraft;
  const message = applicantSmsInput.value.trim();
  if (!draft || draft.sending || applicantSmsForm.hidden || !message ||
      state.view !== "applicants" || state.selectedApplicantId !== detail?.applicant?.id) return;

  const id = detail.applicant.id;
  const recipient = detail.sms.recipient;
  draft.requestId ||= crypto.randomUUID();
  draft.sending = true;
  draft.feedback = "Enviando…";
  renderApplicantSmsComposer(detail);
  try {
    const result = await apiRequest(`/api/metalworks-crm/applicants/${encodeURIComponent(id)}/customer-sms`, {
      method: "POST", body: { message, recipient, requestId: draft.requestId },
    });
    if (["unknown", "sending"].includes(result.status)) {
      draft.feedback = "El envío está pendiente de confirmación. Revisa el historial antes de volver a enviar.";
    } else if (["failed", "undelivered", "canceled"].includes(result.status)) {
      draft.requestId = "";
      draft.feedback = "El texto quedó sin entregar. Revisa el historial antes de reintentar.";
    } else {
      draft.message = "";
      draft.requestId = "";
      draft.feedback = "Texto registrado en la conversación.";
      if (draft === applicantSmsDraft) applicantSmsInput.value = "";
    }
  } catch (error) {
    if (isUnauthorizedError(error)) return redirectToCrmLogin();
    draft.feedback = error.message;
  } finally {
    draft.sending = false;
    if (state.view === "applicants" && state.selectedApplicantId === id) {
      renderApplicantSmsComposer(state.applicantDetail);
      void loadApplicantDetail(id).catch(() => {});
    }
  }
}

function renderApplicantDetail(detail = null) {
  const changed = state.applicantDetail?.applicant?.id !== detail?.applicant?.id;
  state.applicantDetail = detail;
  const person = detail?.applicant;
  if (changed) {
    applicantPicker.hidden = true;
    applicantPickerButton.setAttribute("aria-expanded", "false");
    state.applicantDetailTab = "contact";
  }
  applicantDetailWrap.hidden = !person;
  renderApplicantSmsComposer(detail);
  detailWrap.hidden = true;
  detailEmpty.hidden = Boolean(person);
  if (!person) {
    detailStatus.textContent = "Selecciona un candidato";
    applicantProfileCard.replaceChildren();
    applicantConversationThread.replaceChildren();
    applicantActivityList.replaceChildren();
    applyMobilePaneLayout();
    return;
  }

  const role = person.positionApplied || person.roleTrack || "Puesto pendiente";
  detailStatus.textContent = [person.statusLabel, role].filter(Boolean).join(" · ");
  renderApplicantContact(person);
  const date = value => value && formatDate(value);
  applicantProfileCard.innerHTML = applicantGroups([
    [["Nombre", getContactDisplayName(person)], ["Puesto", role], ["Estado", person.statusLabel],
      ["Teléfono", person.phoneDisplay || person.phone], ["Correo", person.email], ["Ubicación", person.location]],
    [["Idiomas", person.languages], ["Años de experiencia", person.yearsExperience],
      ["Herramientas propias", formatApplicantAnswer(person.hasTools)],
      ["Transporte", formatApplicantAnswer(person.hasTransportation)], ["Listo para trabajar en campo", formatApplicantAnswer(person.fieldReady)],
      ["Experiencia", person.experienceSummary], ["Resumen", person.detailsSummary]],
    [["Día de entrevista preferido", person.bestInterviewDay], ["Hora preferida", person.bestInterviewTime],
      ["Entrevista solicitada", date(person.interviewRequestedAt)], ["Siguiente paso", person.nextAction],
      ["Fecha de seguimiento", date(person.nextActionAt)], ["Notas internas", stripGeneratedApplicantNotes(person.privateNotes || "")]],
    [["Último mensaje", person.lastUserMessage], ["Último contacto", date(person.lastContactAt)],
      ["Fuente", formatApplicantSource(person)], ["Página", person.pagePath || person.pageUrl],
      ["Registro", date(person.createdAt)], ["Última actualización", date(person.updatedAt)]],
  ]);
  renderApplicantMessages(detail);
  renderActivityCards(applicantActivityList, detail.activity || []);
  if (detail.loading || detail.failed) {
    applicantActivityList.textContent = detail.loading ? "Cargando historial…" : "No se pudo actualizar el historial.";
  }
  setApplicantDetailTab(state.applicantDetailTab);
  applyMobilePaneLayout();
}

function renderLeadDetail(detail = null, fromCache = false) {
  setOpeningLead(false);
  const previousLeadId = state.leadDetail?.lead?.id || "";
  if ((detail?.lead?.id || "") !== previousLeadId) {
    if (phoneThreadTimer) {
      window.clearInterval(phoneThreadTimer);
      phoneThreadTimer = 0;
    }
    resetCustomerSms(detail?.lead?.id || "");
    if (documentDictation) documentDictation.value = mobileTools.read(detail?.lead?.id, "dictation").text || "";
    liveChatForm?.reset();
    mobileTools.restore(liveChatForm, detail?.lead?.id, "web");
    setDocumentFeedback("");
  }
  // Keep unsaved edits when a background refresh re-renders the same lead.
  const preserveFormFields =
    state.leadFormDirty && Boolean(detail?.lead?.id) && detail.lead.id === previousLeadId;

  if (!preserveFormFields) {
    state.leadFormDirty = false;
  }

  state.leadDetail = detail;
  visitRecorder?.selectLead(state.view === "leads" ? detail?.lead?.id : "");
  if (previousLeadId !== detail?.lead?.id) {
    if (visitTranscriptDialog?.open) visitTranscriptDialog.close();
    if (visitMomentDialog?.open) visitMomentDialog.close();
  }

  if (!detail?.lead) {
    detailWrap.hidden = true;
    if (state.view === "leads") {
      applicantDetailWrap.hidden = true;
      detailEmpty.hidden = false;
      detailStatus.textContent = "Selecciona un lead";
    }
    detailMeta.innerHTML = "";
    activityList.innerHTML = "";
    renderConversationThread(conversationThread, conversationSummary, []);
    renderLeadAssets([]);
    setPhotoUploadFeedback("", "");
    syncDetailQuickActions(null);
    syncLiveChatComposer(null);
    renderContactCard(null);
    const awaitingMessage = !previousLeadId && notificationView === "sms" && state.selectedLeadId === CRM_DEEP_LINKED_LEAD_ID;
    setDetailTab(awaitingMessage ? "conversation" : "contact");
    applyMobilePaneLayout();
    return;
  }

  const lead = detail.lead;
  const isLiveChatThread = Boolean(lead.supportsLiveChatReply);
  const sourceText = getLeadSourceLabel(lead);
  const appointmentDurationLabel = formatAppointmentDuration(lead.appointmentDurationMinutes || 0);
  if (!fromCache) persistLeadDetail(detail);
  detailWrap.hidden = false;
  applicantDetailWrap.hidden = true;
  detailEmpty.hidden = true;
  detailStatus.textContent = `${lead.statusLabel} · ${lead.projectType || "Sin servicio"}`;
  detailMeta.innerHTML = `
    <div class="crm-micro-list">
      <span class="crm-chip">${escapeHtml(lead.phoneDisplay || lead.phone || "")}</span>
      ${lead.email ? `<span class="crm-chip">${escapeHtml(lead.email)}</span>` : ""}
      ${lead.location ? `<span class="crm-chip">${escapeHtml(lead.location)}</span>` : ""}
      ${lead.estimateAmount ? `<span class="crm-chip">${escapeHtml(formatCurrency(lead.estimateAmount))}</span>` : ""}
      ${
        lead.invoiceDepositAmount
          ? `<span class="crm-chip">Cobrado ${escapeHtml(formatCurrency(lead.invoiceDepositAmount))}</span>`
          : ""
      }
      ${
        lead.invoiceBalanceDue && lead.clientDocumentType === "invoice"
          ? `<span class="crm-chip">Pendiente ${escapeHtml(formatCurrency(lead.invoiceBalanceDue))}</span>`
          : ""
      }
      ${sourceText ? `<span class="crm-chip">${escapeHtml(sourceText)}</span>` : ""}
      ${lead.appointmentTypeLabel ? `<span class="crm-chip">${escapeHtml(getAppointmentTypeLabelEs(lead))}</span>` : ""}
      ${lead.appointmentStatusLabel ? `<span class="crm-chip">${escapeHtml(getAppointmentStatusLabelEs(lead))}</span>` : ""}
      ${
        lead.appointmentAssignedTo
          ? `<span class="crm-chip">Asignado: ${escapeHtml(lead.appointmentAssignedTo)}</span>`
          : ""
      }
      ${
        appointmentDurationLabel
          ? `<span class="crm-chip">${escapeHtml(appointmentDurationLabel)}</span>`
          : ""
      }
      ${
        lead.googleCalendarSyncStatus && lead.googleCalendarSyncStatus !== "skipped"
          ? `<span class="crm-chip" data-tone="${lead.googleCalendarSyncStatus === "error" ? "error" : "success"}">${
              lead.googleCalendarSyncStatus === "error" ? "Google Calendar: no se pudo copiar" : "En Google Calendar"
            }</span>`
          : ""
      }
      ${
        lead.callbackIntent === "yes" && lead.nextActionAt
          ? `<span class="crm-chip">Callback ${escapeHtml(formatDate(lead.nextActionAt))}</span>`
          : ""
      }
    </div>
    <div class="crm-detail-meta">
      <span><strong>Creado:</strong> ${escapeHtml(formatDate(lead.createdAt) || "Sin fecha")}</span>
      <span><strong>Ultimo contacto:</strong> ${escapeHtml(formatDate(lead.lastContactAt) || "Sin registrar")}</span>
      ${
        lead.callbackRequestedAt
          ? `<span><strong>Pidió llamada:</strong> ${escapeHtml(formatDate(lead.callbackRequestedAt))}</span>`
          : ""
      }
      ${
        lead.callbackAlertedAt
          ? `<span><strong>Aviso de llamada:</strong> ${escapeHtml(formatDate(lead.callbackAlertedAt))}</span>`
          : ""
      }
      ${
        lead.nextActionAt
          ? `<span><strong>Agenda:</strong> ${escapeHtml(formatDate(lead.nextActionAt))}</span>`
          : ""
      }
      ${
        lead.appointmentEndAt
          ? `<span><strong>Termina:</strong> ${escapeHtml(formatDate(lead.appointmentEndAt))}</span>`
          : ""
      }
      ${
        lead.appointmentStatusLabel
          ? `<span><strong>Estado de cita:</strong> ${escapeHtml(getAppointmentStatusLabelEs(lead))}</span>`
          : ""
      }
      ${
        lead.appointmentAssignedTo
          ? `<span><strong>Asignado a:</strong> ${escapeHtml(lead.appointmentAssignedTo)}</span>`
          : ""
      }
      ${
        lead.googleCalendarEventHtmlLink
          ? `<span><strong>Google Calendar:</strong> <a href="${escapeAttribute(lead.googleCalendarEventHtmlLink)}" target="_blank" rel="noreferrer">Abrir evento</a></span>`
          : lead.googleCalendarSyncStatus
            ? `<span><strong>Google Calendar:</strong> ${escapeHtml(
                ({ error: "error", skipped: "no aplica", created: "creado", updated: "actualizado", deleted: "borrado" })[
                  lead.googleCalendarSyncStatus
                ] || lead.googleCalendarSyncStatus,
              )}${lead.googleCalendarSyncError ? ` - ${escapeHtml(lead.googleCalendarSyncError)}` : ""}</span>`
            : ""
      }
      ${
        lead.estimateSentAt
          ? `<span><strong>Documento enviado:</strong> ${escapeHtml(formatDate(lead.estimateSentAt))}</span>`
          : ""
      }
      ${
        lead.estimateSentTo
          ? `<span><strong>Enviado a:</strong> ${escapeHtml(lead.estimateSentTo)}</span>`
          : ""
      }
      <span><strong>Pagina:</strong> ${escapeHtml(lead.pagePath || lead.pageUrl || "Sin dato")}</span>
      ${
        lead.tracking?.utmCampaign
          ? `<span><strong>UTM campaign:</strong> ${escapeHtml(lead.tracking.utmCampaign)}</span>`
          : ""
      }
      ${
        lead.tracking?.gclid
          ? `<span><strong>GCLID:</strong> ${escapeHtml(lead.tracking.gclid)}</span>`
          : ""
      }
      ${
        isLiveChatThread
          ? "<span><strong>Canal:</strong> Chat web conectado al CRM</span>"
          : ""
      }
      <span><strong>Proyecto:</strong> ${escapeHtml(lead.details || "")}</span>
      ${
        Array.isArray(lead.photoFileNames) && lead.photoFileNames.length
          ? `<span><strong>Fotos:</strong> ${escapeHtml(lead.photoFileNames.join(", "))}</span>`
          : ""
      }
    </div>
    ${
      lead.sourceType === "field_prospector" || lead.sourceProspectorName || lead.qualificationTier
        ? `
          <section class="crm-intake-card">
            <div class="crm-panel-head tight">
              <h3>Datos de campo</h3>
              <p>Info capturada por prospectador en campo</p>
            </div>
            <div class="crm-intake-grid">
              ${
                lead.sourceProspectorName
                  ? `<span><strong>Prospectador:</strong> ${escapeHtml(lead.sourceProspectorName)}${lead.sourceProspectorEmail ? ` · ${escapeHtml(lead.sourceProspectorEmail)}` : ""}</span>`
                  : ""
              }
              ${lead.addressLine ? `<span><strong>Direccion:</strong> ${escapeHtml(lead.addressLine)}</span>` : ""}
              ${lead.zipCode ? `<span><strong>ZIP:</strong> ${escapeHtml(lead.zipCode)}</span>` : ""}
              ${lead.city ? `<span><strong>Ciudad:</strong> ${escapeHtml(lead.city)}</span>` : ""}
              ${lead.propertyType ? `<span><strong>Propiedad:</strong> ${escapeHtml(lead.propertyType)}</span>` : ""}
              ${lead.projectSize ? `<span><strong>Tamano:</strong> ${escapeHtml(lead.projectSize)}</span>` : ""}
              ${lead.timeline ? `<span><strong>Timeline:</strong> ${escapeHtml(lead.timeline)}</span>` : ""}
              ${lead.ownershipStatus ? `<span><strong>Decision maker:</strong> ${escapeHtml(lead.ownershipStatus)}</span>` : ""}
              ${lead.budgetRange ? `<span><strong>Budget:</strong> ${escapeHtml(lead.budgetRange)}</span>` : ""}
              ${lead.urgency ? `<span><strong>Urgencia:</strong> ${escapeHtml(lead.urgency)}</span>` : ""}
              ${lead.bestContactWindow ? `<span><strong>Best time:</strong> ${escapeHtml(lead.bestContactWindow)}</span>` : ""}
              ${lead.preferredLanguage ? `<span><strong>Idioma:</strong> ${escapeHtml(lead.preferredLanguage)}</span>` : ""}
              ${lead.qualificationTier ? `<span><strong>Tier:</strong> ${escapeHtml(lead.qualificationTier)}</span>` : ""}
            </div>
            ${
              lead.qualificationNotes
                ? `<p class="crm-intake-note"><strong>Nota de calificacion:</strong> ${escapeHtml(lead.qualificationNotes)}</p>`
                : ""
            }
          </section>
        `
        : ""
    }
  `;

  if (detailForm && !preserveFormFields) {
    detailForm.elements.fullName.value = lead.fullName || "";
    detailForm.elements.phoneDisplay.value = lead.phoneDisplay || lead.phone || "";
    detailForm.elements.email.value = lead.email || "";
    detailForm.elements.projectType.value = lead.projectType || "";
    detailForm.elements.location.value = lead.location || "";
    detailForm.elements.status.value = lead.status || "new";
    syncSourceGroupSelect(detailSourceInput, lead.sourceGroup || "manual", { defaultValue: "manual" });
    detailForm.elements.bestContactDay.value = lead.bestContactDay || "";
    detailForm.elements.bestContactTime.value = lead.bestContactTime || "";
    detailForm.elements.nextAction.value = lead.nextAction || "";
    detailForm.elements.nextActionAt.value = toDatetimeLocalValue(lead.nextActionAt);
    detailForm.elements.appointmentType.value = lead.appointmentType || "";
    detailForm.elements.appointmentStatus.value = lead.appointmentStatus || "";
    detailForm.elements.appointmentAssignedTo.value = lead.appointmentAssignedTo || "";
    detailForm.elements.appointmentDurationMinutes.value = lead.appointmentDurationMinutes || "";
    syncLeadReminderInputs(lead.nextActionReminderOffsets || []);
    detailForm.elements.details.value = lead.details || "";
    detailForm.elements.clientDocumentType.value = normalizeClientDocumentType(
      lead.clientDocumentType || "estimate",
    );
    detailForm.elements.clientDocumentWorkDate.value = toDateInputValue(
      lead.clientDocumentWorkDate || lead.nextActionAt,
    );
    detailForm.elements.estimateAmount.value = lead.estimateAmount || "";
    detailForm.elements.invoiceDepositAmount.value = lead.invoiceDepositAmount || "";
    detailForm.elements.estimateTitle.value = lead.estimateTitle || "";
    detailForm.elements.clientDocumentDescription.value = lead.clientDocumentDescription || "";
    detailForm.elements.clientDocumentWarranty.value =
      lead.clientDocumentWarranty || DEFAULT_CLIENT_DOCUMENT_WARRANTY;
    detailForm.elements.estimateScope.value = lead.estimateScope || "";
    detailForm.elements.estimateMaterialsCost.value = lead.estimateMaterialsCost || "";
    detailForm.elements.estimateLaborCost.value = lead.estimateLaborCost || "";
    detailForm.elements.estimateCoatingCost.value = lead.estimateCoatingCost || "";
    detailForm.elements.estimateMiscCost.value = lead.estimateMiscCost || "";
    detailForm.elements.estimateDiscount.value = lead.estimateDiscount || "";
    detailForm.elements.estimateValidUntil.value = toDateInputValue(lead.estimateValidUntil);
    detailForm.elements.estimateNotes.value = lead.estimateNotes || "";
    detailForm.elements.privateNotes.value = lead.privateNotes || "";
    if (detailForm.elements.textThreadImportSource) {
      detailForm.elements.textThreadImportSource.value = "";
    }
    if (detailForm.elements.textThreadImport) {
      detailForm.elements.textThreadImport.value = "";
    }
    detailForm.elements.note.value = "";
    if (mobileTools.restore(detailForm, lead.id, "fields") && previousLeadId !== lead.id) {
      mobileTools.notify("Borrador recuperado. Revisa los cambios antes de guardar.");
    }
  }

  syncEstimateTotalFromForm();
  mobileTools.showQueue();
  syncDetailQuickActions(lead);
  syncLiveChatComposer(lead);
  renderLeadAssets(detail.assets || [], getSearchKingsSmsMediaUrls(detail));
  renderConversationThread(conversationThread, conversationSummary, lead.conversationHistory || [], {
    assistantLabel: isLiveChatThread ? "Chicago Metal Works" : "Agustin 2.0",
    userLabel: isLiveChatThread ? "Cliente web" : "Cliente",
    conversationSummary: lead.conversationSummary || "",
  });
  renderActivityCards(activityList, detail.activity || []);
  renderContactCard(lead);
  if (lead.id !== previousLeadId && state.detailTab !== "conversation") void refreshCustomerSms();
  renderPhoneThread();
  setDetailTab(state.detailTab || "contact");
  applyMobilePaneLayout();
}

function buildLeadPayloadFromForm() {
  const formData = new FormData(detailForm);
  const lead = state.leadDetail?.lead || {};
  const breakdownMode = hasBreakdownValues();
  const body = {
    fullName: String(formData.get("fullName") || "").trim(),
    phoneDisplay: String(formData.get("phoneDisplay") || "").trim(),
    email: String(formData.get("email") || "").trim(),
    projectType: String(formData.get("projectType") || "").trim(),
    location: String(formData.get("location") || "").trim(),
    status: String(formData.get("status") || "").trim(),
    sourceGroup: String(formData.get("sourceGroup") || "").trim(),
    bestContactDay: String(formData.get("bestContactDay") || "").trim(),
    bestContactTime: String(formData.get("bestContactTime") || "").trim(),
    nextAction: String(formData.get("nextAction") || "").trim(),
    nextActionAt: serializeDatetimeLocalValue(String(formData.get("nextActionAt") || "").trim()),
    appointmentType: String(formData.get("appointmentType") || "").trim(),
    appointmentStatus: String(formData.get("appointmentStatus") || "").trim(),
    appointmentAssignedTo: String(formData.get("appointmentAssignedTo") || "").trim(),
    appointmentDurationMinutes: String(formData.get("appointmentDurationMinutes") || "").trim(),
    nextActionReminderOffsets: normalizeLeadReminderOffsets(
      formData.getAll("nextActionReminderOffsets"),
    ),
    details: String(formData.get("details") || "").trim(),
    clientDocumentType: String(formData.get("clientDocumentType") || "estimate").trim(),
    clientDocumentWorkDate: String(formData.get("clientDocumentWorkDate") || "").trim(),
    estimateAmount: breakdownMode
      ? String(calculateEstimateTotal(lead))
      : String(formData.get("estimateAmount") || "").trim(),
    invoiceDepositAmount: String(formData.get("invoiceDepositAmount") || "").trim(),
    estimateTitle: String(formData.get("estimateTitle") || "").trim(),
    clientDocumentDescription: String(formData.get("clientDocumentDescription") || "").trim(),
    clientDocumentWarranty: String(formData.get("clientDocumentWarranty") || "").trim(),
    estimateScope: String(formData.get("estimateScope") || "").trim(),
    estimateValidUntil: String(formData.get("estimateValidUntil") || "").trim(),
    estimateNotes: String(formData.get("estimateNotes") || "").trim(),
    privateNotes: String(formData.get("privateNotes") || "").trim(),
    textThreadImportSource: String(formData.get("textThreadImportSource") || "").trim(),
    textThreadImport: String(formData.get("textThreadImport") || "").trim(),
    note: String(formData.get("note") || "").trim(),
  };

  if (breakdownMode) {
    ESTIMATE_COST_FIELDS.forEach((fieldName) => {
      body[fieldName] = String(formData.get(fieldName) || "").trim();
    });
  }

  return body;
}

async function saveLeadChanges(
  overrides = {},
  { successMessage = "", refreshDashboard = true, showFeedback = true } = {},
) {
  if (!state.selectedLeadId || !detailForm) {
    return null;
  }

  const validationMessage = getInvoiceValidationMessage();

  if (validationMessage) {
    if (showFeedback) {
      setDetailFeedback(validationMessage, "error");
    }

    throw createApiError(validationMessage, 400, false);
  }

  if (showFeedback) {
    setDetailFeedback("Guardando...", "muted");
  }

  const savingId = state.selectedLeadId;
  if (savingId !== state.leadDetail?.lead?.id) throw Error("Espera a que se abra la ficha.");
  const savedDraft = mobileTools.read(savingId, "fields");
  const body = {
    ...buildLeadPayloadFromForm(),
    ...overrides,
  };

  const detail = await apiRequest(
    `/api/metalworks-crm/leads/${encodeURIComponent(state.selectedLeadId)}`,
    {
      method: "PATCH",
      body,
    },
  );

  const remaining = Object.entries(mobileTools.read(savingId, "fields")).filter(([name, value]) =>
    JSON.stringify(value) !== JSON.stringify(savedDraft[name]));
  if (!remaining.length) mobileTools.remove(savingId, "fields");
  else mobileTools.keep(savingId, "fields", Object.fromEntries(remaining));
  if (state.selectedLeadId !== savingId || state.view !== "leads") return detail;
  state.leadFormDirty = false;
  renderLeadDetail(detail);

  if (successMessage) {
    setDetailFeedback(successMessage, "success");
  }

  if (refreshDashboard) {
    await loadDashboard();
  }

  return detail;
}

async function renderLeadSnapshot(dashboard, { fromCache = false } = {}) {
  renderFilters(dashboard);
  renderLeadCollections(dashboard);

  const visibleLeads = []
    .concat(Array.isArray(dashboard.leads) ? dashboard.leads : [])
    .concat(Array.isArray(dashboard.completedLeads) ? dashboard.completedLeads : []);

  const keepDeepLinkedLead =
    Boolean(CRM_DEEP_LINKED_LEAD_ID) && state.selectedLeadId === CRM_DEEP_LINKED_LEAD_ID;

  if (visibleLeads.length || keepDeepLinkedLead) {
    const selectedStillVisible = visibleLeads.some((lead) => lead.id === state.selectedLeadId);

    if (!selectedStillVisible && !keepDeepLinkedLead) {
      rememberSelectedLead(visibleLeads[0].id);
    }

    if (fromCache) {
      const cachedDetail = readCachedLeadDetail(state.selectedLeadId);

      if (cachedDetail?.data) {
        renderLeadDetail(cachedDetail.data, true);
      } else {
        renderLeadDetail(null);
      }
    } else {
      try {
        await loadLeadDetail(state.selectedLeadId);
      } catch (error) {
        if (!keepDeepLinkedLead || selectedStillVisible || Number(error?.status || 0) !== 404) {
          throw error;
        }

        // The deep-linked lead no longer exists: fall back to the first visible lead.
        rememberSelectedLead(visibleLeads[0]?.id || "");
        await loadLeadDetail(state.selectedLeadId);
      }
    }
  } else {
    rememberSelectedLead("");
    renderLeadDetail(null);
  }
}

async function renderApplicantCollection() {
  renderFilters(state.dashboard);
  const filteredApplicants = getFilteredApplicants(state.applicants);
  if (!filteredApplicants.some(person => person.id === state.selectedApplicantId)) {
    rememberSelectedApplicant(filteredApplicants[0]?.id || "");
  }
  renderApplicantList(filteredApplicants);
  const applicant = filteredApplicants.find(person => person.id === state.selectedApplicantId);
  if (!applicant) {
    renderApplicantDetail(null);
    return;
  }
  if (state.applicantDetail?.applicant?.id !== applicant.id) {
    renderApplicantDetail({ applicant, loading: true });
  } else {
    renderApplicantDetail(state.applicantDetail);
  }
  try {
    await loadApplicantDetail(applicant.id);
  } catch (error) {
    handleCrmError(error, { fallbackMessage: "No pude actualizar la ficha del candidato." });
  }
}

let applicantListRequest = 0;
let applicantDetailRequest = 0;

async function loadApplicants() {
  const request = ++applicantListRequest;
  const result = await apiRequest("/api/metalworks-crm/applicants");
  if (request !== applicantListRequest || state.view !== "applicants") return;
  state.applicants = Array.isArray(result.applicants) ? result.applicants : [];
  await renderApplicantCollection();
  return state.applicants;
}

async function loadProspectorAdmin() {
  const snapshot = await apiRequest("/api/metalworks-crm/prospectors");
  renderProspectorAdmin(snapshot);
  return snapshot;
}

function formatStampTime(value) {
  const date = value ? new Date(value) : new Date();
  if (Number.isNaN(date.getTime())) {
    return "";
  }
  return date.toLocaleString("es-US", {
    weekday: "short",
    day: "numeric",
    month: "short",
    hour: "numeric",
    minute: "2-digit",
  });
}

function renderUpdatedAt({ fromCache = false, savedAt = 0 } = {}) {
  if (!updatedAtLabel) {
    return;
  }
  const stamp = formatStampTime(fromCache && savedAt ? savedAt : Date.now());
  updatedAtLabel.textContent = fromCache ? `Copia guardada · ${stamp}` : `Datos al ${stamp}`;
  updatedAtLabel.dataset.tone = fromCache ? "warning" : "";
}

function renderGoogleCalendarStatus(status = null) {
  if (!googleCalendarStatusLabel) {
    return;
  }

  if (!status || typeof status !== "object") {
    googleCalendarStatusLabel.hidden = true;
    return;
  }

  let tone = "success";
  let text = "Google Calendar conectado";
  let title = status.lastSyncAt ? `Última sincronización: ${formatStampTime(status.lastSyncAt)}` : "";

  if (!status.configured) {
    tone = "muted";
    text = "Google Calendar sin configurar";
    title = "Las citas no se copian a Google Calendar. Toca para conectar una cuenta.";
  } else if (status.healthy === false) {
    tone = "error";
    text = status.lastOkAt
      ? `Google Calendar sin sincronizar desde ${formatStampTime(status.lastOkAt)}`
      : "Google Calendar con error";
    title = status.lastError
      ? `Último error: ${status.lastError.replace(/\.+$/, "")}. Toca para volver a conectar la cuenta de Google.`
      : "Toca para volver a conectar la cuenta de Google.";
  }

  const needsConnection = tone !== "success";
  if (needsConnection) {
    text += " · Conectar";
    googleCalendarStatusLabel.href = "/api/metalworks-crm/google-calendar/connect";
  } else {
    googleCalendarStatusLabel.removeAttribute("href");
    if (status.connectedEmail) {
      title = `Cuenta: ${status.connectedEmail}. ${title}`.trim();
    }
  }

  googleCalendarStatusLabel.hidden = false;
  googleCalendarStatusLabel.dataset.tone = tone;
  googleCalendarStatusLabel.textContent = text;
  googleCalendarStatusLabel.title = title;
}

async function renderDashboardSnapshot(dashboard, { fromCache = false, savedAt = 0 } = {}) {
  state.dashboard = dashboard;
  renderUpdatedAt({ fromCache, savedAt });
  renderGoogleCalendarStatus(dashboard.googleCalendar || null);
  const query = buildQueryString(state.filters);
  renderSummary(dashboard.summary, dashboard.serviceBreakdown, dashboard.agendaSummary);
  renderAgenda(
    dashboard.agendaLeads || [],
    dashboard.agendaSummary || null,
    dashboard.importantDates || [],
    dashboard.agendaEvents || [],
  );
  renderActivityCards(globalActivityList, dashboard.recentActivity || [], { hideBody: true });

  if (globalActivitySummary) {
    const totalEvents = Array.isArray(dashboard.recentActivity) ? dashboard.recentActivity.length : 0;
    globalActivitySummary.textContent = `${totalEvents} evento${totalEvents === 1 ? "" : "s"}`;
  }

  if (state.view === "applicants") {
    renderFilters(dashboard);

    if (fromCache) {
      if (state.applicants.length) {
        await renderApplicantCollection();
      } else {
        renderApplicantList([]);
        renderApplicantDetail(null);
      }
    } else {
      await loadApplicants();
    }
  } else {
    await renderLeadSnapshot(dashboard, { fromCache });
  }

  if (state.dashboard !== dashboard) return;
  if (fromCache) {
    setSystemStatus(
      state.me && mobileTools.offline() ? `Mostrando datos guardados ${formatCacheAge(savedAt)}. No se pudo actualizar.` : "",
      "warning",
    );
  } else if (query || state.dashboard) {
    setSystemStatus("", "");
  }
}

function renderCachedDashboard() {
  const entry = getCacheEntry(CRM_DASHBOARD_CACHE_KEY);

  if (!entry?.data) {
    return false;
  }

  renderDashboardSnapshot(entry.data, {
    fromCache: true,
    savedAt: entry.savedAt,
  }).catch((error) => {
    console.error(error);
  });
  return true;
}

let dashboardRequest = 0;
let detailRequest = 0;
async function loadDashboard() {
  const request = ++dashboardRequest;
  const query = buildQueryString(state.filters);
  const url = query
    ? `/api/metalworks-crm/dashboard?${query}`
    : "/api/metalworks-crm/dashboard";

  try {
    const dashboard = await apiRequest(url);
    if (request !== dashboardRequest || query !== buildQueryString(state.filters)) return state.dashboard;
    if (state.me?.authenticated) mobileTools.renew(state.me);
    setCacheEntry(CRM_DASHBOARD_CACHE_KEY, dashboard);
    await renderDashboardSnapshot(dashboard);
    return dashboard;
  } catch (error) {
    if (request !== dashboardRequest) return state.dashboard;
    if (isUnauthorizedError(error) || error?.status === 403) {
      redirectToCrmLogin();
      throw error;
    }

    if (renderCachedDashboard()) {
      mobileTools.notify("Sin conexión al CRM. Mostrando la copia reciente.");
      return state.dashboard;
    }

    throw error;
  }
}

async function loadLeadDetail(leadId) {
  const request = ++detailRequest;
  const stale = () => request !== detailRequest || leadId !== state.selectedLeadId || state.view !== "leads";
  if (!leadId) {
    renderLeadDetail(null);
    return;
  }

  try {
    if (typeof navigator !== "undefined" && (navigator.onLine === false || mobileTools.offline())) throw Error("Sin conexión. Esta ficha no se ha guardado todavía.");
    const detail = await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(leadId)}`);
    if (stale()) return;
    renderLeadDetail(detail);
    return detail;
  } catch (error) {
    if (stale()) return;
    if (isUnauthorizedError(error)) {
      redirectToCrmLogin();
      throw error;
    }

    if ([403, 404].includes(error.status)) {
      const cache = getLeadDetailCache();
      delete cache[leadId];
      writeStoredJson(CRM_LEAD_DETAIL_CACHE_KEY, cache);
      renderLeadDetail(null);
      throw error;
    }
    const cachedDetail = readCachedLeadDetail(leadId);

    if (cachedDetail?.data) {
      if (state.leadDetail?.lead?.id !== leadId) renderLeadDetail(cachedDetail.data, true);
      setSystemStatus(
        `Sin conexión. Mostrando datos del cliente guardados ${formatCacheAge(cachedDetail.savedAt)}.`,
        "warning",
      );
      return cachedDetail.data;
    }

    throw error;
  }
}

async function loadApplicantDetail(applicantId) {
  const request = ++applicantDetailRequest;
  const stale = () => request !== applicantDetailRequest || state.view !== "applicants" ||
    state.selectedApplicantId !== applicantId;
  try {
    const detail = await apiRequest(`/api/metalworks-crm/applicants/${encodeURIComponent(applicantId)}`);
    if (stale() || detail.applicant?.id !== applicantId) return;
    renderApplicantDetail(detail);
    void refreshApplicantCalls(detail);
    return detail;
  } catch (error) {
    if (stale()) return;
    if ([401, 403, 404].includes(error.status)) renderApplicantDetail(null);
    else if (state.applicantDetail?.loading) renderApplicantDetail({ ...state.applicantDetail, loading: false, failed: true });
    throw error;
  }
}

async function handleSaveLead(event) {
  event.preventDefault();

  try {
    await saveLeadChanges({}, { successMessage: "Seguimiento guardado." });
  } catch (error) {
    setDetailFeedback(error.message, "error");
  }
}

async function handleMarkQuoted() {
  if (!state.selectedLeadId) {
    return;
  }

  if (statusInput) {
    statusInput.value = "quoted";
  }

  try {
    await saveLeadChanges({ status: "quoted" }, { successMessage: "Lead marcado como Cotizado." });
  } catch (error) {
    setDetailFeedback(error.message, "error");
  }
}

function handleManualLeadToggle() {
  if (!manualLeadPanel) {
    return;
  }

  if (manualLeadPanel.hidden) {
    openManualLeadPanel();
    return;
  }

  closeManualLeadPanel({ resetForm: false });
}

function handleManualLeadCancel() {
  closeManualLeadPanel();
}

async function handleManualLeadCreate(event) {
  event.preventDefault();

  if (!manualLeadForm) {
    return;
  }

  const formData = new FormData(manualLeadForm);
  const body = {
    fullName: String(formData.get("fullName") || "").trim(),
    phoneDisplay: String(formData.get("phoneDisplay") || "").trim(),
    email: String(formData.get("email") || "").trim(),
    projectType: String(formData.get("projectType") || "").trim(),
    location: String(formData.get("location") || "").trim(),
    status: String(formData.get("status") || "new").trim(),
    sourceGroup: String(formData.get("sourceGroup") || "manual").trim(),
    details: String(formData.get("details") || "").trim(),
  };

  if (!body.fullName) {
    setManualLeadFeedback("Primero escribe el nombre del cliente.", "error");
    manualLeadForm.elements.fullName?.focus();
    return;
  }

  if (!body.phoneDisplay && !body.email) {
    setManualLeadFeedback("Pon un teléfono o un email para poder contactarlo.", "error");
    manualLeadForm.elements.phoneDisplay?.focus();
    return;
  }

  state.manualLeadBusy = true;
  syncManualLeadUi();
  setManualLeadFeedback("Creando lead...", "muted");

  try {
    const detail = await apiRequest("/api/metalworks-crm/leads", {
      method: "POST",
      body,
    });

    if (detail?.lead?.id) {
      rememberSelectedLead(detail.lead.id);
    }

    closeManualLeadPanel();
    await loadDashboard();

    if (detail?.lead?.id) {
      rememberSelectedLead(detail.lead.id);
      renderLeadDetail(detail);
      openMobileWorkspacePane();
      scrollDetailIntoView();
    }

    setSystemStatus("Manual lead created.", "success");
  } catch (error) {
    setManualLeadFeedback(error.message || "I could not create that lead.", "error");
  } finally {
    state.manualLeadBusy = false;
    syncManualLeadUi();
  }
}

async function handleDeleteLead() {
  const lead = state.leadDetail?.lead || null;

  if (!lead?.id) {
    return;
  }

  const confirmed = window.confirm(
    `Delete ${lead.fullName || "this lead"} and remove its photos and activity history? This cannot be undone.`,
  );

  if (!confirmed) {
    return;
  }

  try {
    setDetailFeedback("Deleting lead...", "muted");

    await apiRequest(`/api/metalworks-crm/leads/${encodeURIComponent(lead.id)}`, {
      method: "DELETE",
    });

    const cache = getLeadDetailCache();
    delete cache[lead.id];
    writeStoredJson(CRM_LEAD_DETAIL_CACHE_KEY, cache);
    for (const type of ["sms", "web", "fields", "dictation"]) mobileTools.remove(lead.id, type);
    rememberSelectedLead("");
    renderLeadDetail(null);
    await loadDashboard();
    setSystemStatus("Lead deleted.", "success");
  } catch (error) {
    setDetailFeedback(error.message || "I could not delete that lead.", "error");
  }
}

const documentDraftFields = [
  "clientDocumentType", "fullName", "phoneDisplay", "email", "projectType", "location", "clientDocumentDescription",
  "estimateAmount", "invoiceDepositAmount", "clientDocumentWorkDate", "estimateValidUntil", "clientDocumentWarranty",
];
let sendingDocument = false;

function setDocumentFeedback(message) {
  if (documentFeedback) documentFeedback.textContent = message;
}

function dictateClientDocument() {
  if (!documentDictation || !state.selectedLeadId) return;
  const Recognition = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!Recognition) {
    documentDictation.focus();
    setDocumentFeedback("Puedes dictar con el micrófono del teclado o escribir los datos.");
    return;
  }
  const recognition = new Recognition();
  const leadId = state.selectedLeadId;
  recognition.lang = "es-MX";
  dictateDocumentButton.disabled = true;
  recognition.onresult = (event) => {
    if (state.selectedLeadId !== leadId) return;
    const spoken = Array.from(event.results, (result) => result[0]?.transcript || "").join(" ");
    documentDictation.value = (documentDictation.value + " " + spoken).trim().slice(0, 4000);
    setDocumentFeedback("Revisa el texto y selecciona Revisar con IA.");
  };
  recognition.onerror = () => {
    if (state.selectedLeadId === leadId) {
      setDocumentFeedback("Puedes dictar con el micrófono del teclado o escribir los datos.");
    }
  };
  recognition.onend = () => { dictateDocumentButton.disabled = false; };
  try {
    recognition.start();
    setDocumentFeedback("Escuchando…");
  } catch {
    dictateDocumentButton.disabled = false;
    setDocumentFeedback("Puedes dictar con el micrófono del teclado o escribir los datos.");
  }
}

async function prepareClientDocument(visitAudioId = "") {
  const leadId = state.selectedLeadId;
  const transcript = documentDictation?.value.trim();
  if (prepareDocumentButton?.disabled) return;
  if (!leadId || !detailForm || (!transcript && !visitAudioId)) {
    setDocumentFeedback("Dicta o escribe los datos del documento.");
    return;
  }

  const current = Object.fromEntries(documentDraftFields.map((field) => [field, detailForm.elements[field]?.value || ""]));
  if (!current.location) current.location = state.leadDetail?.lead?.addressLine || "";
  prepareDocumentButton.disabled = true;
  setDocumentFeedback("Revisando los datos…");
  try {
    const result = await apiRequest("/api/metalworks-crm/leads/" + encodeURIComponent(leadId) + "/prepare-document", {
      method: "POST", body: { transcript, current, ...(visitAudioId && { visitAudioId }) },
    });
    if (state.selectedLeadId !== leadId) return;
    const warnings = [];
    for (const field of documentDraftFields) {
      const value = result.updates?.[field];
      const input = detailForm.elements[field];
      if (value == null || !input) continue;
      if (input.readOnly && field === "estimateAmount") {
        if (Number(input.value) !== Number(value)) warnings.push("El total dictado no coincide con el desglose interno. Revisa el importe antes de enviar.");
        continue;
      }
      if (input.value !== current[field] && !(field === "location" && !input.value)) {
        warnings.push("Conservé los cambios que hiciste mientras se revisaba el dictado.");
        continue;
      }
      input.value = String(value);
      input.dispatchEvent(new Event("change", { bubbles: true }));
    }
    if (documentDictation.value.trim() === transcript) {
      documentDictation.value = "";
      mobileTools.remove(leadId, "dictation");
    }
    if (result.missing?.length) warnings.push("Falta: " + result.missing.join(", ") + ".");
    warnings.push(...(result.issues || []));
    setDocumentFeedback([...new Set(warnings)].join(" ") || "Borrador completo. Revisa los datos del cliente y confirma el envío.");
  } catch (error) {
    if (state.selectedLeadId === leadId) setDocumentFeedback(error.message);
  } finally {
    prepareDocumentButton.disabled = false;
  }
}

async function handleSendEstimate() {
  const leadId = state.selectedLeadId;
  if (!leadId || sendingDocument) return;
  const snapshot = buildEstimateSnapshot();
  const documentWord = snapshot.documentType === "invoice" ? "factura" : "estimado";
  const validationMessage = getInvoiceValidationMessage(snapshot);

  if (validationMessage) {
    setDetailFeedback(validationMessage, "error");
    return;
  }

  const hasDocumentEmail = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(snapshot.email || "");
  const hasDocumentPhone = String(snapshot.phoneDisplay || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "").length === 10;
  const missing = [
    !hasDocumentEmail && !hasDocumentPhone && (snapshot.email ? "un correo válido" : "correo o celular del cliente"),
    !snapshot.projectType && "tipo de trabajo",
    !snapshot.description && "descripción para el cliente",
    !snapshot.total && "total",
  ].filter(Boolean);
  if (missing.length) {
    setDetailFeedback("Falta: " + missing.join(", ") + ".", "error");
    return;
  }

  sendingDocument = true;
  if (sendEstimateButton) sendEstimateButton.disabled = true;
  try {
    setDetailFeedback(`Guardando ${documentWord}...`, "muted");
    const saved = await saveLeadChanges({}, { refreshDashboard: false, showFeedback: false });
    if (!saved?.lead || state.selectedLeadId !== leadId) return;
    const { email, estimateAmount, clientDocumentType, updatedAt } = saved.lead;
    const phone = saved.lead.phoneDisplay || saved.lead.phone || "";
    const emailOk = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email || "");
    // The document goes by email and by text at once; the text only if the customer allowed texts.
    let textLine = "";
    let textOk = false;
    if (phone) {
      try {
        const sms = await apiRequest("/api/metalworks-crm/leads/" + encodeURIComponent(leadId) + "/customer-sms");
        textOk = Boolean(sms.enabled && sms.canSend && sms.hasConsent && !sms.optedOut);
        textLine = textOk
          ? "Texto: " + formatUsPhone(sms.recipient || phone) + " (desde la línea del negocio)"
          : "Texto: no saldrá — " + (sms.optedOut ? "el cliente mandó STOP"
            : !sms.enabled || !sms.canSend ? "el envío de textos no está activo"
              : "el cliente todavía no ha dado permiso para textos (debe mandar START o escribir primero)");
      } catch {
        textLine = "Texto: no saldrá — el teléfono no es un celular de Estados Unidos";
      }
    }
    if (state.selectedLeadId !== leadId) return;
    if (!emailOk && !textOk) {
      setDetailFeedback("No hay por dónde mandarlo: el lead no tiene correo y el cliente todavía no puede recibir textos. Pídele que mande un texto o START al (708) 340-6162.", "error");
      return;
    }
    if (!window.confirm([
      "¿Enviar " + documentWord + "?",
      emailOk ? "Correo: " + email + " (desde info@cmwnf.com)" : "Correo: no tiene",
      textLine || "Texto: no tiene teléfono",
      "Total: " + formatCurrency(estimateAmount),
    ].join("\n"))) {
      setDetailFeedback("Borrador guardado.", "muted");
      return;
    }
    setDetailFeedback(`Enviando ${documentWord}...`, "muted");

    const result = await apiRequest(
      "/api/metalworks-crm/leads/" + encodeURIComponent(leadId) + "/send-estimate",
      {
        method: "POST",
        body: { expected: { email, documentType: normalizeClientDocumentType(clientDocumentType), totalAmount: estimateAmount, updatedAt } },
      },
    );

    if (state.selectedLeadId !== leadId) return;
    renderLeadDetail({
      lead: result.lead,
      assets: result.assets || [],
      activity: result.activity || [],
    });

    if (result.delivered) {
      const partial = /no salió/i.test(result.message || "");
      setDetailFeedback(result.message || `${snapshot.documentLabel} enviado al cliente.`, partial ? "muted" : "success");
      if (result.channels?.text?.delivered) refreshCustomerSms();
      await loadDashboard();
      return;
    }

    setDetailFeedback(result.message || "No se pudo confirmar el envío desde el correo oficial.", "error");
  } catch (error) {
    if (state.selectedLeadId === leadId) setDetailFeedback(error.message, "error");
  } finally {
    sendingDocument = false;
    syncDetailQuickActions(buildDetailActionPreview());
  }
}

async function handleManualPhotoUpload(event) {
  const input = event.target;
  const selectedFiles = Array.from(input?.files || []);
  const leadId = input?.dataset.lead;
  if (input) {
    input.value = "";
    delete input.dataset.lead;
  }

  if (!leadId || !selectedFiles.length) {
    return;
  }

  if (selectedFiles.length > MAX_CRM_PHOTO_FILES) {
    setPhotoUploadFeedback(`Selecciona hasta ${MAX_CRM_PHOTO_FILES} archivos a la vez.`, "error");
    return;
  }

  try {
    await mobileTools.enqueue(leadId, selectedFiles);
  } catch (error) {
    mobileTools.notify(error.name === "QuotaExceededError" ? "Sin espacio en el dispositivo. Selecciona menos archivos." : error.message, 6000);
  }
}

async function handleSendLiveChatReply(event) {
  event.preventDefault();

  if (!state.selectedLeadId || !liveChatForm) {
    return;
  }

  const lead = state.leadDetail?.lead || null;

  if (!lead?.supportsLiveChatReply) {
    setLiveChatFeedback("Este lead no tiene un chat web conectado.", "error");
    return;
  }

  const formData = new FormData(liveChatForm);
  const message = String(formData.get("message") || "").trim();

  if (!message) {
    setLiveChatFeedback("Escribe la respuesta primero.", "error");
    return;
  }

  state.liveChatReplyBusy = true;
  syncLiveChatComposer(lead);
  setLiveChatFeedback("Mandando respuesta al chat...", "muted");

  try {
    const result = await apiRequest(
      `/api/metalworks-crm/leads/${encodeURIComponent(state.selectedLeadId)}/live-chat-reply`,
      {
        method: "POST",
        body: {
          message,
        },
      },
    );

    if (mobileTools.read(lead.id, "web").message?.trim() === message) mobileTools.remove(lead.id, "web");
    if (lead.id !== state.selectedLeadId) return;
    renderLeadDetail(result);
    liveChatForm.reset();
    mobileTools.restore(liveChatForm, lead.id, "web");
    setDetailTab("conversation");
    setLiveChatFeedback("Respuesta enviada al hilo del cliente.", "success");
    await refreshDashboardSafely();
  } catch (error) {
    setLiveChatFeedback(error.message || "No pude mandar la respuesta.", "error");
  } finally {
    state.liveChatReplyBusy = false;
    syncLiveChatComposer(state.leadDetail?.lead || lead);
  }
}

async function setCrmView(view = "leads") {
  const nextView = normalizeCrmView(view);
  ++applicantListRequest;
  ++applicantDetailRequest;
  rememberSelectedView(nextView);
  visitRecorder?.selectLead(nextView === "leads" ? state.leadDetail?.lead?.id : "");
  applyMobilePaneLayout();
  if (nextView === "applicants") {
    renderApplicantList(getFilteredApplicants(state.applicants));
    renderApplicantDetail(state.applicantDetail);
  }
  renderFilters(state.dashboard);

  if (!state.dashboard) {
    await refreshDashboardSafely();
    return;
  }

  if (nextView === "applicants") {
    await refreshApplicantsSafely();
    return;
  }

  try {
    await renderLeadSnapshot(state.dashboard);
    setSystemStatus("", "");
  } catch (error) {
    handleCrmError(error, {
      fallbackMessage:
        "No pude cargar el detalle del lead en este momento. La lista sigue disponible mientras vuelve la conexion.",
    });
  }
}

async function handleLogout() {
  if (visitRecorder?.busy()) {
    mobileTools.notify("Detén y guarda el audio de la visita antes de salir.");
    return;
  }
  if (!mobileTools.allowExit()) return;
  try {
    await apiRequest("/api/metalworks-crm/logout", { method: "POST" });
  } catch (error) {
    mobileTools.notify(error.message, 6000);
    return;
  }
  clearCachedCrmLeadData();
  window.location.href = CRM_LOGIN_PATH;
}

function bindFilters() {
  statusFilter?.addEventListener("change", async () => {
    if (state.view === "applicants") {
      state.applicantFilters.status = String(statusFilter.value || "").trim();
      await renderApplicantCollection();
      return;
    }

    state.filters.status = String(statusFilter.value || "").trim();
    await refreshDashboardSafely();
  });

  serviceFilter?.addEventListener("change", async () => {
    if (state.view === "applicants") {
      state.applicantFilters.role = String(serviceFilter.value || "").trim();
      await renderApplicantCollection();
      return;
    }

    state.filters.projectType = String(serviceFilter.value || "").trim();
    await refreshDashboardSafely();
  });

  sourceFilter?.addEventListener("change", async () => {
    if (state.view === "applicants") {
      return;
    }

    state.filters.sourceGroup = String(sourceFilter.value || "").trim();
    await refreshDashboardSafely();
  });

  atlasOutreachFilterButton?.addEventListener("click", async () => {
    if (state.view === "applicants") {
      rememberSelectedView("leads");
      syncViewButtons();
    }

    state.filters.sourceGroup =
      state.filters.sourceGroup === "atlas_commercial_outreach"
        ? ""
        : "atlas_commercial_outreach";

    if (sourceFilter) {
      sourceFilter.value = state.filters.sourceGroup;
    }

    await refreshDashboardSafely();
  });

  searchInput?.addEventListener("input", () => {
    window.clearTimeout(state.searchTimer);
    state.searchTimer = window.setTimeout(async () => {
      if (state.view === "applicants") {
        state.applicantFilters.search = String(searchInput.value || "").trim();
        await renderApplicantCollection();
        return;
      }

      state.filters.search = String(searchInput.value || "").trim();
      await refreshDashboardSafely();
    }, 220);
  });
}

function bindDetailActions() {
  detailForm?.addEventListener("submit", handleSaveLead);
  textLink?.addEventListener("click", (event) => {
    event.preventDefault();
    openCustomerSmsPanel();
  });
  customerSmsForm?.addEventListener("submit", sendCustomerSms);
  customerSmsInput?.addEventListener("keydown", handleCustomerSmsKeydown);
  customerSmsInput?.addEventListener("input", () => {
    if (customerSmsThread) customerSmsThread.requestId = "";
    mobileTools.rememberSms(customerSmsThread);
    resizeCustomerSmsInput();
  });
  bindContactCard();
  manualLeadForm?.addEventListener("submit", handleManualLeadCreate);
  liveChatForm?.addEventListener("submit", handleSendLiveChatReply);
  newLeadToggleButton?.addEventListener("click", handleManualLeadToggle);
  manualLeadCancelButton?.addEventListener("click", handleManualLeadCancel);
  markQuotedButton?.addEventListener("click", handleMarkQuoted);
  sendEstimateButton?.addEventListener("click", handleSendEstimate);
  dictateDocumentButton?.addEventListener("click", dictateClientDocument);
  prepareDocumentButton?.addEventListener("click", () => void prepareClientDocument());
  openEmailDraftButton?.addEventListener("click", () => {
    openEmailDraft();
  });
  copyEstimateButton?.addEventListener("click", copyEstimateText);
  deleteLeadButton?.addEventListener("click", handleDeleteLead);
  bindVisitMedia();

  const syncDetailFormActions = (event) => {
    const fieldName = event.target?.name || "";

    if (ESTIMATE_COST_FIELDS.includes(fieldName)) {
      syncEstimateTotalFromForm();
    }

    if (
      [
        "phoneDisplay",
        "email",
        "location",
        "clientDocumentType",
        ...ESTIMATE_COST_FIELDS,
      ].includes(fieldName)
    ) {
      syncDetailQuickActions(buildDetailActionPreview());
    }
  };

  detailForm?.addEventListener("input", markLeadFormDirty);
  detailForm?.addEventListener("change", markLeadFormDirty);
  detailForm?.addEventListener("input", syncDetailFormActions);
  detailForm?.addEventListener("change", syncDetailFormActions);

  detailTabButtons.forEach((button) => {
    button.addEventListener("click", () => {
      setDetailTab(button.dataset.crmDetailTab || "contact");
    });
  });

  applicantPickerButton.addEventListener("click", () => {
    applicantPicker.hidden = !applicantPicker.hidden;
    applicantPickerButton.setAttribute("aria-expanded", String(!applicantPicker.hidden));
  });
  applicantPicker.addEventListener("change", () => {
    const checked = [...applicantPicker.querySelectorAll("input:checked")].map(input => input.value);
    writeStoredJson(applicantFieldsKey(), checked);
    renderApplicantContact(state.applicantDetail.applicant);
  });
  applicantDetailWrap.querySelectorAll("[data-applicant-open]").forEach(button => {
    button.addEventListener("click", () => setApplicantDetailTab(button.dataset.applicantOpen));
  });
  applicantDetailTabButtons.forEach((button) => {
    button.addEventListener("click", () => {
      setApplicantDetailTab(button.dataset.crmApplicantDetailTab || "contact");
    });
  });
  applicantContact.querySelector('[data-crm-applicant-quick="text"]').addEventListener("click", event => {
    event.preventDefault();
    setApplicantDetailTab("conversation");
    if (!applicantSmsForm.hidden) applicantSmsInput.focus();
  });
  applicantSmsForm.addEventListener("submit", sendApplicantSms);
  applicantSmsInput.addEventListener("input", () => {
    if (!applicantSmsDraft) return;
    applicantSmsDraft.message = applicantSmsInput.value;
    applicantSmsDraft.requestId = "";
    applicantSmsDraft.feedback = "";
    applicantSmsFeedback.textContent = "";
  });
}

function markLeadFormDirty(event) {
  // Any user edit in the lead form pauses re-rendering its fields until save or lead switch.
  if (event?.target && state.leadDetail?.lead?.id) {
    state.leadFormDirty = true;
    mobileTools.remember(state.leadDetail.lead.id, "fields", event.target);
  }
}

async function refreshDashboardSafely() {
  try {
    await loadDashboard();
  } catch (error) {
    handleCrmError(error, {
      fallbackMessage: state.dashboard
        ? "La conexion del CRM esta inestable. Conservando el ultimo snapshot mientras vuelve."
        : "El CRM se esta despertando o la conexion esta inestable. Intenta otra vez en unos segundos.",
    });
  }
}

async function refreshApplicantsSafely() {
  try {
    await loadApplicants();
    setSystemStatus("", "");
  } catch (error) {
    handleCrmError(error, {
      fallbackMessage: state.applicants.length
        ? "No pude refrescar candidatos en este momento. Conservando la ultima vista cargada."
      : "No pude cargar los candidatos del hiring assistant. Intenta otra vez en unos segundos.",
    });
  }
}

async function refreshProspectorsSafely() {
  try {
    await loadProspectorAdmin();
    if (!state.prospectorAdmin?.latestCredentials?.email) {
      setProspectorFeedback("", "muted");
    }
  } catch (error) {
    setProspectorFeedback(
      TRANSIENT_STATUS_CODES.has(Number(error?.status || 0))
        ? "The prospector accounts panel is waking up. Try again in a few seconds."
        : error.message || "No pude cargar las cuentas de prospectadores.",
      TRANSIENT_STATUS_CODES.has(Number(error?.status || 0)) ? "muted" : "error",
    );
  }
}

async function refreshWorkspaceSafely() {
  await Promise.all([refreshDashboardSafely(), refreshProspectorsSafely()]);
}

function bindProspectorAdmin() {
  if (!prospectorForm || !prospectorList) {
    return;
  }

  prospectorForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setProspectorFeedback("Creating account...", "muted");

    if (prospectorSaveButton) {
      prospectorSaveButton.disabled = true;
    }

    const formData = new FormData(prospectorForm);
    const customPassword = String(formData.get("password") || "").trim();
    const payload = {
      name: String(formData.get("name") || "").trim(),
      email: String(formData.get("email") || "").trim(),
      password: customPassword,
    };

    if (customPassword && customPassword.length < PROSPECTOR_PASSWORD_MIN_LENGTH) {
      setProspectorFeedback(
        `Password must be at least ${PROSPECTOR_PASSWORD_MIN_LENGTH} characters.`,
        "error",
      );
      if (prospectorSaveButton) {
        prospectorSaveButton.disabled = false;
      }
      return;
    }

    try {
      const result = await apiRequest("/api/metalworks-crm/prospectors", {
        method: "POST",
        body: payload,
      });

      state.prospectorAdmin.latestCredentials = {
        ...(result.credentials || {}),
        loginUrl:
          state.prospectorAdmin?.loginUrl ||
          "https://www.chicagometalworksandfencing.com/metalworks-crm/prospector/login/",
        title: payload.name
          ? `${payload.name} account ready`
          : "New account ready",
      };
      renderProspectorCredentials();
      setProspectorFeedback(
        result.credentials?.passwordMode === "custom"
          ? "Prospector account created with your custom password."
          : "Prospector account created.",
        "success",
      );
      prospectorForm.reset();
      await loadProspectorAdmin();
    } catch (error) {
      setProspectorFeedback(error.message, "error");
    } finally {
      if (prospectorSaveButton) {
        prospectorSaveButton.disabled = false;
      }
    }
  });

  prospectorList.addEventListener("click", async (event) => {
    const copyEmailButton = event.target.closest("[data-prospector-copy-email]");
    const resetPasswordButton = event.target.closest("[data-prospector-reset-password]");
    const toggleStatusButton = event.target.closest("[data-prospector-toggle-status]");
    const card = event.target.closest("[data-prospector-id]");
    const prospectorId = String(card?.dataset.prospectorId || "").trim();

    if (copyEmailButton) {
      const email = String(copyEmailButton.dataset.prospectorCopyEmail || "").trim();
      const copied = await copyTextWithFallback(email);
      setProspectorFeedback(
        copied ? "Email copied." : "No pude copiar el email automaticamente.",
        copied ? "success" : "muted",
      );
      return;
    }

    if (resetPasswordButton) {
      if (!prospectorId) {
        return;
      }

      const promptedPassword = window.prompt(
        "Enter a new password for this prospector. Leave it blank to auto-generate one and sign them out of active sessions.",
        "",
      );

      if (promptedPassword === null) {
        return;
      }

      const customPassword = String(promptedPassword || "").trim();

      if (customPassword && customPassword.length < PROSPECTOR_PASSWORD_MIN_LENGTH) {
        setProspectorFeedback(
          `Password must be at least ${PROSPECTOR_PASSWORD_MIN_LENGTH} characters.`,
          "error",
        );
        return;
      }

      try {
        setProspectorFeedback(
          customPassword ? "Updating password..." : "Resetting password...",
          "muted",
        );
        const result = await apiRequest(
          `/api/metalworks-crm/prospectors/${encodeURIComponent(prospectorId)}/reset-password`,
          {
            method: "POST",
            body: customPassword ? { password: customPassword } : {},
          },
        );

        state.prospectorAdmin.latestCredentials = {
          ...(result.credentials || {}),
          loginUrl:
            state.prospectorAdmin?.loginUrl ||
            "https://www.chicagometalworksandfencing.com/metalworks-crm/prospector/login/",
          title: result.prospector?.name
            ? `${result.prospector.name} password reset`
            : "Temporary password ready",
        };
        renderProspectorCredentials();
        setProspectorFeedback(
          result.credentials?.passwordMode === "custom"
            ? "Password updated."
            : "Temporary password created.",
          "success",
        );
        await loadProspectorAdmin();
      } catch (error) {
        setProspectorFeedback(error.message, "error");
      }

      return;
    }

    if (toggleStatusButton) {
      if (!prospectorId) {
        return;
      }

      const nextStatus = String(toggleStatusButton.dataset.prospectorToggleStatus || "").trim();

      if (!nextStatus) {
        return;
      }

      try {
        setProspectorFeedback(
          nextStatus === "paused" ? "Pausing access..." : "Reactivating access...",
          "muted",
        );
        const result = await apiRequest(
          `/api/metalworks-crm/prospectors/${encodeURIComponent(prospectorId)}`,
          {
            method: "PATCH",
            body: {
              status: nextStatus,
            },
          },
        );
        setProspectorFeedback(
          result.forcedSignOut
            ? "Access updated and active sessions were signed out."
            : "Prospector access updated.",
          "success",
        );
        await loadProspectorAdmin();
      } catch (error) {
        setProspectorFeedback(error.message, "error");
      }
    }
  });

  prospectorCopyEmailButton?.addEventListener("click", async () => {
    const copied = await copyTextWithFallback(
      state.prospectorAdmin?.latestCredentials?.email || "",
    );
    setProspectorFeedback(
      copied ? "Email copied." : "No pude copiar el email automaticamente.",
      copied ? "success" : "muted",
    );
  });

  prospectorCopyPasswordButton?.addEventListener("click", async () => {
    const copied = await copyTextWithFallback(
      state.prospectorAdmin?.latestCredentials?.temporaryPassword || "",
    );
    setProspectorFeedback(
      copied ? "Password copied." : "No pude copiar el password automaticamente.",
      copied ? "success" : "muted",
    );
  });

  prospectorCopyLoginButton?.addEventListener("click", async () => {
    const copied = await copyTextWithFallback(
      state.prospectorAdmin?.latestCredentials?.loginUrl ||
        state.prospectorAdmin?.loginUrl ||
        "",
    );
    setProspectorFeedback(
      copied ? "Login link copied." : "No pude copiar el link automaticamente.",
      copied ? "success" : "muted",
    );
  });
}

function bindAppShell() {
  if (state.bindingsReady) {
    return;
  }

  syncPushControls();
  bindFilters();
  bindDetailActions();
  bindProspectorAdmin();
  refreshButton?.addEventListener("click", refreshWorkspaceSafely);
  logoutButton?.addEventListener("click", handleLogout);
  enablePushButton?.addEventListener("click", handleEnablePush);
  testPushButton?.addEventListener("click", handleTestPush);
  document.addEventListener("click", (event) => {
    if (headerMenu?.open && !headerMenu.contains(event.target)) {
      headerMenu.open = false;
    }
  });
  headerMenu?.querySelectorAll("button, a").forEach((item) => {
    item.addEventListener("click", () => {
      headerMenu.open = false;
    });
  });
  mobilePaneButtons.forEach((button) => {
    button.addEventListener("click", () => {
      rememberMobilePane(button.dataset.crmMobilePaneButton || "inbox");
      applyMobilePaneLayout();
    });
  });
  mobileSecondaryMoreButton?.addEventListener("click", () => {
    rememberMobilePane(state.mobilePane === "more" ? "agenda" : "more");
    applyMobilePaneLayout();
  });
  mobileBackButton?.addEventListener("click", () => {
    rememberMobilePane("inbox");
    applyMobilePaneLayout();
  });
  if (crmMobileMediaQuery) {
    const handleMobileLayoutChange = () => {
      applyMobilePaneLayout();
    };

    if (typeof crmMobileMediaQuery.addEventListener === "function") {
      crmMobileMediaQuery.addEventListener("change", handleMobileLayoutChange);
    } else if (typeof crmMobileMediaQuery.addListener === "function") {
      crmMobileMediaQuery.addListener(handleMobileLayoutChange);
    }
  }
  viewButtons.forEach((button) => {
    button.addEventListener("click", async () => {
      const nextView = button.dataset.crmViewButton || "leads";
      await setCrmView(nextView);
    });
  });
  bindDeskLayout();
  state.bindingsReady = true;
}

function bindDeskLayout() {
  const toolbar=document.querySelector(".crm-toolbar");
  const search=toolbar?.querySelector(".crm-search");
  const slot=document.querySelector(".desk-search");
  const filterButton=document.querySelector("[data-desk-filters]");
  const detail=document.querySelector(".crm-detail-panel");
  const list=document.querySelector(".crm-leads-panel");
  const wide=matchMedia("(min-width: 1081px)");
  const moveSearch=()=>{
    if (wide.matches) slot.prepend(search);
    else toolbar.prepend(search);
  };
  moveSearch();
  wide.addEventListener("change",moveSearch);
  filterButton.onclick=()=>{
    const open=toolbar.classList.toggle("desk-filters-open");
    filterButton.setAttribute("aria-expanded",String(open));
  };
  toolbar.addEventListener("change",()=>{
    filterButton.textContent=toolbar.querySelector("select option:checked:not([value=''])") ? "Filtros •" : "Filtros";
  });
  document.querySelectorAll(".desk-nav button").forEach(button=>{
    button.onclick=async()=>{
      rememberMobilePane(button.dataset.deskPane || "inbox");
      applyMobilePaneLayout();
      if(button.dataset.deskView && state.view!==button.dataset.deskView) {
        await setCrmView(button.dataset.deskView);
        list.scrollTop=0;
      }
      detail.scrollTop=0;
      window.scrollTo(0,0);
    };
  });
  list.addEventListener("click",e=>{
    if(wide.matches && e.target.closest(".crm-thread-row")) detail.scrollTop=0;
  });
}

async function init() {
  bindAppShell();
  window.visualViewport?.addEventListener("resize", queueViewportFit);
  window.visualViewport?.addEventListener("scroll", queueViewportFit);
  await clearCrmBadge();
  applyCachedTheme();
  applyMobilePaneLayout();
  let me;

  try {
    me = await apiRequest("/api/metalworks-crm/me");
  } catch (error) {
    const last = mobileTools.localUser();
    if (last && (!error.status || TRANSIENT_STATUS_CODES.has(error.status))) {
      state.me = last;
      mobileTools.start(last, true);
      if (!renderCachedDashboard()) mobileTools.notify("Sin conexión. No hay fichas recientes en este dispositivo.", 0);
      if (navigator.onLine) {
        const retry = setInterval(async () => {
          try {
            await apiRequest("/api/metalworks-crm/me");
            clearInterval(retry);
            location.reload();
          } catch {}
        }, 15000);
      }
      return;
    }
    window.addEventListener("online", () => location.reload(), { once: true });
    handleCrmError(error, {
      fallbackMessage: state.dashboard
        ? "La conexion del CRM esta inestable. Mostrando el ultimo snapshot mientras vuelve."
        : "El CRM se esta despertando o la conexion esta inestable. Intenta otra vez en unos segundos.",
      allowRedirect: false,
    });
    return;
  }

  if (!me.authenticated) {
    redirectToCrmLogin();
    return;
  }

  state.me = me;
  mobileTools.start(me, false);
  renderCachedDashboard();
  applyProfileTheme(me.profile || {}, me.email || "");
  persistThemeProfile(me.profile || {}, me.email || "");
  renderResourceHub(me.resourceSections || []);
  renderProspectorCredentials();
  applyMobilePaneLayout();
  setSystemStatus("", "");
  // Push setup must never block the dashboard (serviceWorker.ready can hang outside the SW scope).
  loadPushConfig().catch((error) => console.error(error));
  await Promise.all([refreshDashboardSafely(), refreshProspectorsSafely()]);

  let refreshing = false;
  let lastRefresh = 0;
  const refreshWhenSafe = async () => {
    const editingLead = Boolean(detailForm?.contains(document.activeElement));
    const editingManualLead = Boolean(manualLeadForm?.contains(document.activeElement));

    if (document.hidden || editingLead || editingManualLead || detailPanel?.hasAttribute("aria-busy") ||
        searchInput === document.activeElement || refreshing || Date.now() - lastRefresh < 1200) return;
    refreshing = true;
    try {
      await refreshDashboardSafely();
    } finally {
      refreshing = false;
      lastRefresh = Date.now();
    }
  };

  window.setInterval(refreshWhenSafe, CRM_AUTO_REFRESH_MS);
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) refreshWhenSafe();
  });
  window.addEventListener("focus", refreshWhenSafe);
  window.addEventListener("online", refreshWhenSafe);
}

init().catch((error) => {
  handleCrmError(error, {
    fallbackMessage: state.dashboard
      ? "La conexion del CRM esta inestable. Mostrando el ultimo snapshot mientras vuelve."
      : "El CRM se esta despertando o la conexion esta inestable. Intenta otra vez en unos segundos.",
  });
});
