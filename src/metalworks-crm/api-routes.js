import { inboxFilters, inboxTypes, inboxTimings, readInbox } from "./inbox.js";
import { registerJobPhotoRoutes } from "./job-photo.js";
import {
  cleanMetalworksApiKey,
  createMetalworksApiKeyToken,
  displayMetalworksApiKeyPrefix,
  hashMetalworksApiKey,
  METALWORKS_API_MAX_ACTIVE_KEYS_PER_USER,
  METALWORKS_API_V1_PATH,
} from "./api-keys.js";
import crypto from "node:crypto";
import { readFileSync } from "node:fs";

import { validateChicagoDocument } from "./client-document.js";
import { CALL_STAFF } from "./customer-calls.js";
import {
  METALWORKS_MEDIA_ACCEPTED_TYPES,
  buildMediaKey,
  classifyMediaType,
  cleanMediaFileName,
  decodeFileNameHeader,
  getMediaKind,
  parseMediaDataUrl,
  readRequestBody,
} from "./media.js";
import { parseVisitCaptureHeaders, resolveVisitAudioMoments, visitAssetCapture } from "./visit-audio-moments.js";

const API_GUIDE = readFileSync(new URL("./api-guide.md", import.meta.url), "utf8");

// API v1 of the Chicago Metal Works CRM, for each person's digital assistant.
// Every route here works with a personal API key (Authorization: Bearer cmw_...) or with a
// CRM session. Viewing, editing and sending reuse the same handlers as the CRM screens.
// Deleting is not offered here on purpose.

const V1 = METALWORKS_API_V1_PATH.replace(/\/$/, "");
const DAY_MS = 24 * 60 * 60 * 1000;

// Fields an assistant may change with PATCH /v1/leads/:id (same names as the CRM).
export const METALWORKS_API_PATCHABLE_FIELDS = [
  "fullName",
  "phoneDisplay",
  "email",
  "projectType",
  "location",
  "details",
  "status",
  "nextAction",
  "nextActionAt",
  "nextActionReminderOffsets",
  "appointmentType",
  "appointmentStatus",
  "appointmentDurationMinutes",
  "appointmentAssignedTo",
  "bestContactDay",
  "bestContactTime",
  "note",
  "clientDocumentType",
  "clientDocumentDescription",
  "clientDocumentWorkDate",
  "clientDocumentWarranty",
  "estimateTitle",
  "estimateScope",
  "estimateMaterialsCost",
  "estimateLaborCost",
  "estimateCoatingCost",
  "estimateMiscCost",
  "estimateDiscount",
  "estimateAmount",
  "invoiceDepositAmount",
  "estimateValidUntil",
  "estimateNotes",
];

const FIELD_ALIASES = {
  phone: "phoneDisplay",
  assignedTo: "appointmentAssignedTo",
  amountCollected: "invoiceDepositAmount",
  total: "estimateAmount",
  documentType: "clientDocumentType",
};

const LINE_ITEM_FIELDS = ["estimateMaterialsCost", "estimateLaborCost", "estimateCoatingCost", "estimateMiscCost"];

export function apiError(res, status, code, error, extra = {}) {
  return res.status(status).json({ error, code, ...extra });
}

function money(value) {
  const amount = Number(value);
  return Number.isFinite(amount) ? Math.round(amount * 100) / 100 : 0;
}

function iso(value) {
  if (!value) {
    return "";
  }

  const date = value instanceof Date ? value : new Date(value);
  return Number.isNaN(date.getTime()) ? "" : date.toISOString();
}

function foldName(value = "") {
  return String(value || "")
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "")
    .trim()
    .toLowerCase();
}

// "Rigoberto" matches the team member shown as "Rigo"; returns the CRM's own spelling.
export function matchTeamMember(input = "", team = []) {
  const wanted = foldName(input);

  if (!wanted) {
    return "";
  }

  const exact = team.find((name) => foldName(name) === wanted);

  if (exact) {
    return exact;
  }

  // Only a single, unambiguous match counts ("Mar" could be Mario or Maria).
  const partial = team.filter((name) => {
    const known = foldName(name);
    return Math.min(known.length, wanted.length) >= 3 && (known.startsWith(wanted) || wanted.startsWith(known));
  });

  return partial.length === 1 ? partial[0] : null;
}

// Translates aliases and rejects anything an assistant is not allowed to change.
export function buildApiLeadPatch(body = {}) {
  const patch = {};
  const unknown = [];
  const conflicts = [];

  for (const [rawKey, value] of Object.entries(body || {})) {
    const key = FIELD_ALIASES[rawKey] || rawKey;

    if (!METALWORKS_API_PATCHABLE_FIELDS.includes(key)) {
      unknown.push(rawKey);
      continue;
    }

    if (Object.prototype.hasOwnProperty.call(patch, key)) {
      conflicts.push(key);
    }

    patch[key] = value;
  }

  return { patch, unknown, conflicts };
}

// The total must equal the line items minus the discount when both are sent.
export function checkEstimateTotal(patch = {}, current = {}) {
  const touchesLineItems = [...LINE_ITEM_FIELDS, "estimateDiscount"].some((field) =>
    Object.prototype.hasOwnProperty.call(patch, field),
  );

  if (!touchesLineItems || !Object.prototype.hasOwnProperty.call(patch, "estimateAmount")) {
    return { ok: true };
  }

  const valueOf = (field) =>
    money(Object.prototype.hasOwnProperty.call(patch, field) ? patch[field] : current?.[field]);
  const lineTotal = LINE_ITEM_FIELDS.reduce((sum, field) => sum + valueOf(field), 0);
  const expected = Math.round((lineTotal - valueOf("estimateDiscount")) * 100) / 100;
  const total = money(patch.estimateAmount);

  return Math.abs(expected - total) < 0.01 ? { ok: true } : { ok: false, expected, total };
}

// Start of a calendar day in a time zone, as a UTC Date ("2026-12-10" in Chicago).
export function zonedDayStart(dayKey = "", timeZone = "America/Chicago") {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(dayKey || ""));

  if (!match) {
    return null;
  }

  const guess = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
  const offsetAt = (time) => {
    const parts = Object.fromEntries(
      new Intl.DateTimeFormat("en-US", {
        timeZone,
        hourCycle: "h23",
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
        .formatToParts(new Date(time))
        .map((part) => [part.type, part.value]),
    );
    const asUtc = Date.UTC(
      Number(parts.year),
      Number(parts.month) - 1,
      Number(parts.day),
      Number(parts.hour),
      Number(parts.minute),
      Number(parts.second),
    );
    return asUtc - time;
  };
  const first = guess - offsetAt(guess);
  return new Date(guess - offsetAt(first));
}

export function zonedDayKey(date = new Date(), timeZone = "America/Chicago") {
  return new Intl.DateTimeFormat("en-CA", { timeZone, year: "numeric", month: "2-digit", day: "2-digit" }).format(date);
}

function addDaysToKey(dayKey, days) {
  const [year, month, day] = dayKey.split("-").map(Number);
  return new Date(Date.UTC(year, month - 1, day + days)).toISOString().slice(0, 10);
}

// Follow-up times: "2026-12-11T15:00" (Chicago time) or a full ISO time with its zone.
// A bare date would be read as UTC midnight, the evening before in Chicago.
export function isAcceptedApiDatetime(value = "") {
  const text = String(value || "").trim();
  const chicagoLocal = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?$/;
  const withZone = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?([zZ]|[+-]\d{2}:\d{2})$/;
  return chicagoLocal.test(text) || withZone.test(text);
}

function readLimit(value, fallback, max) {
  const number = Math.floor(Number(value));
  return Number.isFinite(number) && number > 0 ? Math.min(number, max) : fallback;
}

function readOffset(value) {
  const number = Math.floor(Number(value));
  return Number.isFinite(number) && number > 0 ? number : 0;
}

function isTrue(value) {
  return ["1", "true", "yes", "si"].includes(String(value || "").trim().toLowerCase());
}

// Wraps res.json so a reused CRM handler answers in the API's shape.
function withApiResponse(res, transform) {
  const originalJson = res.json.bind(res);
  const codeFor = (status) => ({ 400: "invalid_request", 404: "lead_not_found", 409: "conflict" })[status] || "request_failed";
  res.json = (body) => originalJson(res.statusCode >= 400 ? { ...body, code: body?.code || codeFor(res.statusCode) } : transform(body));
  return res;
}

const PREVIEW_TOKEN_TTL_MS = 15 * 60 * 1000;
const NOTE_MAX_LENGTH = 1200;
const PATCH_NOTE_MAX_LENGTH = 600;
const METRICS_MAX_DAYS = 366;

// One-use codes handed out by the document preview. Sending needs one, so an assistant
// can't send a document it never previewed.
export function createPreviewTokenStore({ ttlMs = PREVIEW_TOKEN_TTL_MS } = {}) {
  const tokens = new Map();

  return {
    issue({ leadId, actor, confirm }, now = Date.now()) {
      for (const [token, entry] of tokens.entries()) {
        if (entry.expiresAt <= now) tokens.delete(token);
      }

      const token = crypto.randomBytes(18).toString("base64url");
      tokens.set(token, { leadId: String(leadId), actor, confirm: JSON.stringify(confirm), expiresAt: now + ttlMs });
      return token;
    },
    redeem({ token, leadId, actor, confirm }, now = Date.now()) {
      const entry = tokens.get(String(token || ""));

      if (!entry || entry.expiresAt <= now || entry.leadId !== String(leadId) || entry.actor !== actor) {
        return false;
      }

      if (entry.confirm !== JSON.stringify(confirm)) {
        return false;
      }

      tokens.delete(String(token));
      return true;
    },
  };
}

export function registerMetalworksCrmApiRoutes(app, dependencies) {
  const {
    requireAuth,
    mongoose,
    MetalworksLead,
    MetalworksLeadActivity,
    MetalworksAgendaEvent,
    MetalworksCrmApiKey,
    cleanLead,
    cleanActivity,
    cleanAgendaEvent,
    appendActivity,
    cleanText,
    normalizePhone,
    normalizeEmail,
    normalizeStatus,
    labelStatus,
    normalizeLeadSourceGroup,
    getSourceGroupOverrideFields,
    labelLeadSourceGroup,
    getLeadSourceGroup,
    parseCrmDatetimeInput,
    getAllowedEmails,
    getMetalworksCrmProfile,
    getMetalworksAgendaBucket,
    buildMetalworksClientDocumentSnapshot,
    verifyPasswordForApiKey = async () => null,
    statusOptions,
    closedStatuses,
    timeZone = "America/Chicago",
    handlers,
    MetalworksLeadAsset = null,
    mediaStore = null,
    mergeAssistantUniqueValues = (...lists) => [...new Set(lists.flat().filter(Boolean))],
    textTeamMember = null,
    teamTextStatus = null,
  } = dependencies;

  const now = () => new Date();
  const previewTokens = createPreviewTokenStore();
  const isValidId = (value) => mongoose.Types.ObjectId.isValid(String(value || ""));

  function getTeam() {
    const names = getAllowedEmails()
      .map((email) => cleanText(getMetalworksCrmProfile(email)?.displayName || "", 80))
      .filter(Boolean);
    return [...new Set(names)];
  }

  function rewriteAssetUrl(asset) {
    return asset && asset.id
      ? { ...asset, downloadUrl: `${V1}/assets/${asset.id}/content`,
          ...(asset.kind === "audio" && { transcriptUrl: `${V1}/assets/${asset.id}/transcript` }) }
      : asset;
  }

  function apiAsset(doc) {
    const id = String(doc?._id || doc?.id || "");
    return {
      id,
      kind: getMediaKind(doc?.mimeType || ""),
      fileName: doc?.fileName || "",
      mimeType: doc?.mimeType || "",
      sizeBytes: Number(doc?.sizeBytes || 0) || 0,
      uploadedAt: doc?.uploadedAt ? new Date(doc.uploadedAt).toISOString() : "",
      downloadUrl: `${V1}/assets/${id}/content`,
      ...visitAssetCapture(doc),
      ...(getMediaKind(doc?.mimeType) === "audio" && {
        transcriptStatus: doc?.transcriptStatus || "unavailable",
        transcriptUrl: `${V1}/assets/${id}/transcript`,
      }),
    };
  }

  function summarizeLead(doc) {
    const lead = cleanLead(doc);

    if (!lead) {
      return null;
    }

    const total = money(lead.estimateAmount);
    const collected = money(lead.invoiceDepositAmount);

    return {
      id: lead.id,
      shortId: String(lead.id).slice(-6),
      jobPhoto: lead.jobPhoto || null,
      fullName: lead.fullName,
      phone: lead.phoneDisplay || lead.phone || "",
      email: lead.email || "",
      projectType: lead.projectType || "",
      location: lead.location || lead.addressLine || "",
      status: lead.status,
      statusLabel: lead.statusLabel,
      source: lead.sourceGroup || "",
      sourceLabel: lead.sourceGroupLabel || "",
      assignedTo: lead.appointmentAssignedTo || "",
      nextAction: lead.nextAction || "",
      nextActionAt: lead.nextActionAt || "",
      appointmentType: lead.appointmentType || "",
      estimateAmount: total,
      amountCollected: collected,
      balance: Math.max(0, Math.round((total - collected) * 100) / 100),
      estimateSentAt: lead.estimateSentAt || "",
      createdAt: lead.createdAt || "",
      updatedAt: lead.updatedAt || "",
      lastContactAt: lead.lastContactAt || "",
    };
  }

  function detailPayload(body) {
    return {
      ok: true,
      as_of: now().toISOString(),
      ...body,
      lead: body?.lead ? { ...body.lead, shortId: String(body.lead.id || "").slice(-6) } : body?.lead,
      assets: Array.isArray(body?.assets) ? body.assets.map(rewriteAssetUrl) : [],
      ...(body?.lead?.id ? { callsUrl: `${V1}/leads/${body.lead.id}/calls` } : {}),
    };
  }

  async function loadLeadOr404(req, res, { lean = true } = {}) {
    const leadId = String(req.params?.leadId || "").trim();

    if (!isValidId(leadId)) {
      apiError(res, 400, "invalid_lead_id", "ID de lead invalido.");
      return null;
    }

    const query = MetalworksLead.findById(leadId);
    const leadDoc = lean ? await query.lean() : await query;

    if (!leadDoc) {
      apiError(res, 404, "lead_not_found", "No existe un lead con ese ID.");
      return null;
    }

    return leadDoc;
  }

  // ---------------------------------------------------------------- personal keys
  // Managed from the CRM screen with a normal session. A key can't create other keys:
  // these paths are outside /v1/, where keys are refused.

  app.get("/api/metalworks-crm/api-keys", async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    try {
      const docs = await MetalworksCrmApiKey.find({ ownerEmail: auth.email }).sort({ createdAt: -1 }).limit(50).lean();
      res.json({ ok: true, keys: docs.map(cleanMetalworksApiKey), maxActiveKeys: METALWORKS_API_MAX_ACTIVE_KEYS_PER_USER });
    } catch (error) {
      console.error("Error listing Metal Works API keys:", error.message);
      apiError(res, 500, "server_error", "No pude cargar tus claves.");
    }
  });

  app.post("/api/metalworks-crm/api-keys", async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    if (auth.via === "api_key") {
      return apiError(res, 403, "api_key_wrong_path", "Las claves se crean desde el CRM, no con otra clave.");
    }

    const label = cleanText(req.body?.label || "", 60);

    if (!label) {
      return apiError(res, 422, "label_required", "Ponle nombre a la clave (por ejemplo: Asistente de Rigo).", { field: "label" });
    }

    try {
      const credentials = await verifyPasswordForApiKey(req, auth.email, String(req.body?.password || ""));

      if (credentials?.blocked) {
        res.set?.("Retry-After", String(credentials.retryAfterSeconds || 900));
        return apiError(res, 429, "too_many_attempts", "Demasiados intentos. Espera unos minutos.");
      }

      if (!credentials) {
        return apiError(res, 401, "password_required", "Escribe tu contrasena del CRM para crear una clave.", { field: "password" });
      }

      const activeCount = await MetalworksCrmApiKey.countDocuments({ ownerEmail: auth.email, revokedAt: null });

      if (activeCount >= METALWORKS_API_MAX_ACTIVE_KEYS_PER_USER) {
        return apiError(res, 409, "too_many_keys", `Ya tienes ${METALWORKS_API_MAX_ACTIVE_KEYS_PER_USER} claves activas. Revoca una antes de crear otra.`);
      }

      const token = createMetalworksApiKeyToken();
      const doc = await MetalworksCrmApiKey.create({
        ownerEmail: auth.email,
        label,
        displayPrefix: displayMetalworksApiKeyPrefix(token),
        keyHash: hashMetalworksApiKey(token),
        credentialVersion: credentials.credentialVersion || "",
        createdAt: now(),
      });

      // The full key is shown only this once; only its hash is stored.
      res.status(201).json({ ok: true, key: cleanMetalworksApiKey(doc), token });
    } catch (error) {
      console.error("Error creating Metal Works API key:", error.message);
      apiError(res, 500, "server_error", "No pude crear la clave.");
    }
  });

  app.post("/api/metalworks-crm/api-keys/:keyId/revoke", async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const keyId = String(req.params?.keyId || "").trim();

    if (!isValidId(keyId)) {
      return apiError(res, 400, "invalid_key_id", "Clave invalida.");
    }

    try {
      const doc = await MetalworksCrmApiKey.findOne({ _id: keyId, ownerEmail: auth.email });

      if (!doc) {
        return apiError(res, 404, "key_not_found", "No encontre esa clave entre las tuyas.");
      }

      if (!doc.revokedAt) {
        doc.revokedAt = now();
        doc.revokedByEmail = auth.email;
        await doc.save();
      }

      res.json({ ok: true, key: cleanMetalworksApiKey(doc) });
    } catch (error) {
      console.error("Error revoking Metal Works API key:", error.message);
      apiError(res, 500, "server_error", "No pude revocar la clave.");
    }
  });

  // ---------------------------------------------------------------- v1: guide
  // Public: it explains how to use the API and holds no customer data.
  app.get(`${V1}/guide`, (req, res) => {
    res.type("text/markdown; charset=utf-8").send(API_GUIDE);
  });

  // ---------------------------------------------------------------- v1: who am I

  app.get([V1, `${V1}/`, `${V1}/me`], async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    res.json({
      ok: true,
      as_of: now().toISOString(),
      actor: {
        email: auth.email,
        displayName: getMetalworksCrmProfile(auth.email)?.displayName || "",
        via: auth.via === "api_key" ? "api_key" : "session",
        apiKeyLabel: auth.apiKeyLabel || "",
      },
      team: getTeam(),
      statuses: statusOptions.map((status) => ({ value: status, label: labelStatus(status) })),
      timeZone,
      guide: `${V1}/guide`,
      endpoints: {
        campaigns: `${V1}/campaigns`,
        teamSms: `${V1}/team/sms`,
        leadSms: `${V1}/leads/{leadId}/sms`,
        materialCatalog: `${V1}/internal-costs/catalog`,
        jobCosts: `${V1}/internal-costs/jobs/{leadId}`,
        assistantOperations: dependencies.actions?.routes,
        inbox: `${V1}/inbox`,
        cardPayments: `${V1}/leads/{leadId}/card-payments`,
        sendCardPayment: `${V1}/leads/{leadId}/card-payments/{requestId}/send`,
        leadMedia: `${V1}/leads/{leadId}/media`,
      },
    });
  });

  // ---------------------------------------------------------------- v1: leads

  app.get(`${V1}/leads`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const query = { campaignDetachedAt: null };
    const filtersApplied = {};
    const current = now();

    const statuses = String(req.query?.status || "")
      .split(",")
      .map((value) => value.trim().toLowerCase())
      .filter(Boolean);
    const invalidStatus = statuses.find((status) => !statusOptions.includes(status));

    if (invalidStatus) {
      return apiError(res, 422, "invalid_status", `Estado desconocido: ${invalidStatus}.`, { field: "status", allowed: statusOptions });
    }

    if (statuses.length) {
      query.status = { $in: statuses };
      filtersApplied.status = statuses;
    } else if (!isTrue(req.query?.include_closed)) {
      query.status = { $nin: closedStatuses };
      filtersApplied.status = "abiertos (sin ganados, perdidos ni archivados)";
    }

    const createdFrom = String(req.query?.created_from || "").trim();
    const createdTo = String(req.query?.created_to || "").trim();

    if (isTrue(req.query?.created_today)) {
      const today = zonedDayKey(current, timeZone);
      query.createdAt = { $gte: zonedDayStart(today, timeZone), $lt: zonedDayStart(addDaysToKey(today, 1), timeZone) };
      filtersApplied.created_today = today;
    } else if (createdFrom || createdTo) {
      const range = {};

      if (createdFrom) {
        const start = zonedDayStart(createdFrom, timeZone);
        if (!start) return apiError(res, 422, "invalid_date", "created_from debe ser AAAA-MM-DD.", { field: "created_from" });
        range.$gte = start;
      }

      if (createdTo) {
        const end = /^\d{4}-\d{2}-\d{2}$/.test(createdTo) ? zonedDayStart(addDaysToKey(createdTo, 1), timeZone) : null;
        if (!end) {
          return apiError(res, 422, "invalid_date", "created_to debe ser AAAA-MM-DD.", { field: "created_to" });
        }
        range.$lt = end;
      }

      query.createdAt = range;
      filtersApplied.created = { from: createdFrom || null, to: createdTo || null };
    }

    if (isTrue(req.query?.overdue)) {
      query.nextActionAt = { $lt: current };
      if (!statuses.length) query.status = { $nin: closedStatuses };
      filtersApplied.overdue = true;
    }

    const service = cleanText(req.query?.service || "", 80);
    if (service) {
      query.projectType = { $regex: service.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), $options: "i" };
      filtersApplied.service = service;
    }

    const assignedTo = cleanText(req.query?.assigned_to || "", 80);
    if (assignedTo) {
      const member = matchTeamMember(assignedTo, getTeam());
      if (member === null) {
        return apiError(res, 422, "unknown_team_member", `No hay nadie del equipo llamado ${assignedTo}.`, { field: "assigned_to", allowed: getTeam() });
      }
      query.appointmentAssignedTo = { $regex: `^${member.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`, $options: "i" };
      filtersApplied.assigned_to = member;
    }

    const search = cleanText(req.query?.q || "", 120);
    if (search) {
      const escaped = search.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const digits = normalizePhone(search);
      const or = ["fullName", "email", "location", "addressLine", "city", "zipCode", "projectType"].map((field) => ({
        [field]: { $regex: escaped, $options: "i" },
      }));
      if (digits && digits.length >= 4) or.push({ phone: { $regex: digits } });
      query.$or = or;
      filtersApplied.q = search;
    }

    const source = cleanText(req.query?.source || "", 40);
    const sourceGroup = source ? normalizeLeadSourceGroup(source) : "";
    if (source && !sourceGroup) {
      return apiError(res, 422, "invalid_source", `Fuente desconocida: ${source}.`, { field: "source" });
    }

    const sortKey = ["createdAt", "updatedAt", "nextActionAt"].includes(String(req.query?.sort || ""))
      ? String(req.query.sort)
      : "createdAt";
    const limit = readLimit(req.query?.limit, 25, 100);
    const offset = readOffset(req.query?.offset);

    if (sortKey === "nextActionAt" && !query.nextActionAt) {
      query.nextActionAt = { $ne: null };
      filtersApplied.with_followup = true;
    }

    const sort = { [sortKey]: sortKey === "nextActionAt" ? 1 : -1, _id: -1 };

    try {
      let total = 0;
      let page = [];

      if (sourceGroup) {
        // The source group is computed per lead, so that filter runs after the query.
        const docs = await MetalworksLead.find(query).select("-conversationHistory").sort(sort).lean();
        const matching = docs.filter((doc) => getLeadSourceGroup(doc) === sourceGroup);
        filtersApplied.source = sourceGroup;
        total = matching.length;
        page = matching.slice(offset, offset + limit);
      } else {
        [total, page] = await Promise.all([
          MetalworksLead.countDocuments(query),
          MetalworksLead.find(query).select("-conversationHistory").sort(sort).skip(offset).limit(limit).lean(),
        ]);
      }

      res.json({
        ok: true,
        as_of: current.toISOString(),
        filters: filtersApplied,
        sort: sortKey,
        total,
        limit,
        offset,
        leads: page.map(summarizeLead).filter(Boolean),
      });
    } catch (error) {
      console.error("Error listing Metal Works leads over the API:", error.message);
      apiError(res, 500, "server_error", "No pude cargar los leads.");
    }
  });

  app.get(`${V1}/leads/:leadId`, (req, res) => handlers.handleLeadDetail(req, withApiResponse(res, detailPayload)));

  app.post(`${V1}/leads`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const body = req.body || {};
    const phoneDisplay = cleanText(body.phone || body.phoneDisplay || "", 40);
    const phone = normalizePhone(phoneDisplay);
    const email = normalizeEmail(body.email || "");
    const fullName = cleanText(body.fullName || "", 120);
    const status = String(body.status || "new").trim().toLowerCase();
    const sourceInput = cleanText(body.source || body.sourceGroup || "", 40);
    const sourceGroup = sourceInput ? normalizeLeadSourceGroup(sourceInput) : "manual";
    const idempotencyKey = cleanText(req.headers["idempotency-key"] || "", 120);
    const assignedToInput = cleanText(body.assignedTo || "", 80);

    if (!sourceGroup) {
      return apiError(res, 422, "invalid_source", `Fuente desconocida: ${sourceInput}.`, { field: "source" });
    }

    if (phoneDisplay && phone.length !== 10) {
      return apiError(res, 422, "invalid_phone", "El telefono debe tener 10 digitos.", { field: "phone" });
    }

    if (body.email && !email) {
      return apiError(res, 422, "invalid_email", "El correo no es valido.", { field: "email" });
    }

    if (!phone && !email) {
      return apiError(res, 422, "contact_required", "Hace falta telefono o correo.", { field: "phone" });
    }

    if (!statusOptions.includes(status) || closedStatuses.includes(status)) {
      return apiError(res, 422, "invalid_status", "Un lead nuevo debe entrar con un estado abierto.", {
        field: "status",
        allowed: statusOptions.filter((value) => !closedStatuses.includes(value)),
      });
    }

    const assignedTo = assignedToInput ? matchTeamMember(assignedToInput, getTeam()) : "";
    if (assignedTo === null) {
      return apiError(res, 422, "unknown_team_member", `No hay nadie del equipo llamado ${assignedToInput}.`, { field: "assignedTo", allowed: getTeam() });
    }

    const actorKey = auth.apiKeyId || auth.email;
    const eventKey = idempotencyKey ? `api:create-lead:${actorKey}:${idempotencyKey}` : "";

    try {
      if (eventKey) {
        const previous = await MetalworksLeadActivity.findOne({ externalEventKey: eventKey }).lean();
        const previousLead = previous?.leadId ? await MetalworksLead.findById(previous.leadId).lean() : null;

        if (previousLead) {
          return res.json({ ok: true, as_of: now().toISOString(), idempotentReplay: true, lead: cleanLead(previousLead, { includeConversation: true }) });
        }
      }

      if (body.allowDuplicate !== true) {
        const or = [];
        if (phone) or.push({ phone });
        if (email) or.push({ email });
        const existing = await MetalworksLead.findOne({ $or: or, status: { $nin: closedStatuses } })
          .sort({ updatedAt: -1 })
          .lean();

        if (existing) {
          return apiError(res, 409, "possible_duplicate", "Ya hay un lead abierto con ese telefono o correo. Revisalo antes de crear otro.", {
            duplicate: summarizeLead(existing),
            hint: "Para crearlo de todos modos, manda allowDuplicate: true.",
          });
        }
      }

      const sourceFields = getSourceGroupOverrideFields(sourceGroup) || getSourceGroupOverrideFields("manual");
      const createdAt = now();
      const leadDoc = await MetalworksLead.create({
        fullName: fullName || phoneDisplay || email,
        phone,
        phoneDisplay,
        email,
        projectType: cleanText(body.projectType || "", 120),
        location: cleanText(body.location || "", 160),
        details: cleanText(body.details || "", 3000),
        status,
        nextAction: cleanText(body.nextAction || "", 160),
        appointmentAssignedTo: assignedTo || "",
        sourceType: sourceFields.sourceType,
        sourceExternalSystem: sourceFields.sourceExternalSystem,
        tracking: sourceFields.tracking,
        createdAt,
        updatedAt: createdAt,
      });

      await appendActivity({
        leadId: leadDoc._id,
        activityType: "lead_created",
        externalEventKey: eventKey,
        title: "Lead creado por asistente",
        body: `${leadDoc.fullName} se agrego al CRM desde la API.`,
        meta: { adminEmail: auth.email, sourceGroup, sourceLabel: labelLeadSourceGroup(sourceGroup) },
        req,
      });

      res.status(201).json({ ok: true, as_of: now().toISOString(), lead: cleanLead(leadDoc.toObject(), { includeConversation: true }) });
    } catch (error) {
      console.error("Error creating Metal Works lead over the API:", error.message);
      apiError(res, 500, "server_error", "No pude crear el lead.");
    }
  });

  app.patch(`${V1}/leads/:leadId`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const { patch, unknown, conflicts } = buildApiLeadPatch(req.body);

    if (conflicts.length) {
      return apiError(res, 422, "conflicting_fields", `Mandaste el mismo campo dos veces con nombres distintos: ${conflicts.join(", ")}.`, { fields: conflicts });
    }

    if (unknown.length) {
      return apiError(res, 422, "unknown_fields", `Estos campos no se pueden cambiar por la API: ${unknown.join(", ")}.`, {
        fields: unknown,
        allowed: METALWORKS_API_PATCHABLE_FIELDS,
      });
    }

    if (!Object.keys(patch).length) {
      return apiError(res, 422, "empty_patch", "No mandaste ningun cambio.");
    }

    if (Object.prototype.hasOwnProperty.call(patch, "status") && !statusOptions.includes(String(patch.status || "").toLowerCase())) {
      return apiError(res, 422, "invalid_status", `Estado desconocido: ${patch.status}.`, { field: "status", allowed: statusOptions });
    }

    if (patch.status) {
      patch.status = String(patch.status).toLowerCase();
    }

    if (patch.phoneDisplay && normalizePhone(String(patch.phoneDisplay)).length !== 10) {
      return apiError(res, 422, "invalid_phone", "El telefono debe tener 10 digitos.", { field: "phone" });
    }

    if (patch.note && String(patch.note).length > PATCH_NOTE_MAX_LENGTH) {
      return apiError(res, 422, "note_too_long", `La nota junto a un cambio puede tener hasta ${PATCH_NOTE_MAX_LENGTH} caracteres. Para una nota larga usa /notes.`, { field: "note" });
    }

    if (patch.nextActionAt && !(isAcceptedApiDatetime(patch.nextActionAt) && parseCrmDatetimeInput(String(patch.nextActionAt)) instanceof Date)) {
      return apiError(res, 422, "invalid_date", "nextActionAt no es una fecha valida. Usa 2026-12-11T15:00 (hora de Chicago) o ISO con zona.", { field: "nextActionAt" });
    }

    if (Object.prototype.hasOwnProperty.call(patch, "appointmentAssignedTo") && patch.appointmentAssignedTo) {
      const member = matchTeamMember(patch.appointmentAssignedTo, getTeam());
      if (member === null) {
        return apiError(res, 422, "unknown_team_member", `No hay nadie del equipo llamado ${patch.appointmentAssignedTo}.`, { field: "assignedTo", allowed: getTeam() });
      }
      patch.appointmentAssignedTo = member;
    }

    const leadDoc = await loadLeadOr404(req, res);
    if (!leadDoc) return;

    // Clearing the follow-up of a lead on Google Calendar would delete the calendar event.
    if (Object.prototype.hasOwnProperty.call(patch, "nextActionAt") && !patch.nextActionAt && leadDoc.googleCalendarEventId) {
      return apiError(res, 409, "calendar_event", "Este seguimiento esta en Google Calendar. Cambia el estado del lead o programalo de nuevo en vez de borrarlo.", { field: "nextActionAt" });
    }

    const totalCheck = checkEstimateTotal(patch, leadDoc);
    if (!totalCheck.ok) {
      return apiError(res, 422, "estimate_total_mismatch", `Las partidas menos el descuento suman ${totalCheck.expected}, pero el total dice ${totalCheck.total}.`, {
        field: "estimateAmount",
        expected: totalCheck.expected,
      });
    }

    req.body = patch;
    return handlers.handleLeadPatch(req, withApiResponse(res, detailPayload));
  });

  app.post(`${V1}/leads/:leadId/notes`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const rawText = String(req.body?.text || req.body?.note || "").trim();
    const text = cleanText(rawText, NOTE_MAX_LENGTH);

    if (!text) {
      return apiError(res, 422, "text_required", "La nota esta vacia.", { field: "text" });
    }

    if (rawText.length > NOTE_MAX_LENGTH) {
      return apiError(res, 422, "note_too_long", `La nota puede tener hasta ${NOTE_MAX_LENGTH} caracteres. Dividela en dos.`, { field: "text" });
    }

    const leadDoc = await loadLeadOr404(req, res, { lean: false });
    if (!leadDoc) return;

    const idempotencyKey = cleanText(req.headers["idempotency-key"] || "", 120);
    const eventKey = idempotencyKey ? `api:note:${auth.apiKeyId || auth.email}:${leadDoc._id}:${idempotencyKey}` : "";

    try {
      const existing = eventKey ? await MetalworksLeadActivity.findOne({ externalEventKey: eventKey }).lean() : null;
      const activity = existing || (await appendActivity({
        leadId: leadDoc._id,
        activityType: "note_added",
        externalEventKey: eventKey,
        title: "Nota privada",
        body: text,
        meta: { adminEmail: auth.email },
        req,
      }));

      if (!existing) {
        leadDoc.lastContactAt = now();
        leadDoc.updatedAt = now();
        await leadDoc.save();
      }

      res.status(existing ? 200 : 201).json({
        ok: true,
        as_of: now().toISOString(),
        idempotentReplay: Boolean(existing),
        note: cleanActivity(activity?.toObject ? activity.toObject() : activity),
      });
    } catch (error) {
      console.error("Error adding Metal Works note over the API:", error.message);
      apiError(res, 500, "server_error", "No pude guardar la nota.");
    }
  });

  app.get(`${V1}/leads/:leadId/timeline`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const leadDoc = await loadLeadOr404(req, res);
    if (!leadDoc) return;

    const limit = readLimit(req.query?.limit, 50, 200);
    const before = req.query?.before ? new Date(String(req.query.before)) : null;
    const query = { leadId: leadDoc._id };

    if (before && !Number.isNaN(before.getTime())) {
      query.createdAt = { $lt: before };
    }

    try {
      const docs = await MetalworksLeadActivity.find(query).sort({ createdAt: -1 }).limit(limit + 1).lean();
      const page = docs.slice(0, limit).map(cleanActivity).filter(Boolean);

      res.json({
        ok: true,
        as_of: now().toISOString(),
        leadId: String(leadDoc._id),
        activity: page.map((item) => ({
          ...item,
          actor: item.meta?.adminEmail || "",
          via: item.meta?.via || (item.meta?.adminEmail ? "crm" : "sistema"),
          apiKeyLabel: item.meta?.apiKeyLabel || "",
        })),
        nextBefore: docs.length > limit ? page[page.length - 1]?.createdAt || null : null,
      });
    } catch (error) {
      console.error("Error loading Metal Works timeline over the API:", error.message);
      apiError(res, 500, "server_error", "No pude cargar el historial.");
    }
  });

  // Schedules (or moves) the next follow-up. done: true clears it.
  app.post(`${V1}/leads/:leadId/followup`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const body = req.body || {};
    const leadDoc = await loadLeadOr404(req, res);
    if (!leadDoc) return;

    const patch = {};

    if (body.done === true) {
      // Clearing a follow-up that is on Google Calendar would delete the calendar event.
      if (leadDoc.googleCalendarEventId) {
        return apiError(res, 409, "calendar_event", "Este seguimiento esta en Google Calendar. Cambia el estado del lead o programalo de nuevo en vez de borrarlo.");
      }
      patch.nextAction = "";
      patch.nextActionAt = "";
    } else {
      const at = String(body.nextActionAt || body.at || "").trim();
      if (!at || !isAcceptedApiDatetime(at) || !(parseCrmDatetimeInput(at) instanceof Date)) {
        return apiError(res, 422, "invalid_date", "Falta la fecha del seguimiento. Usa 2026-12-11T15:00 (hora de Chicago).", { field: "nextActionAt" });
      }
      patch.nextActionAt = at;
      if (body.nextAction !== undefined || body.action !== undefined) {
        patch.nextAction = cleanText(body.nextAction ?? body.action ?? "", 160);
      }
    }

    if (body.assignedTo) {
      const member = matchTeamMember(body.assignedTo, getTeam());
      if (member === null) {
        return apiError(res, 422, "unknown_team_member", `No hay nadie del equipo llamado ${body.assignedTo}.`, { field: "assignedTo", allowed: getTeam() });
      }
      patch.appointmentAssignedTo = member;
    }

    if (body.note) {
      if (String(body.note).length > PATCH_NOTE_MAX_LENGTH) {
        return apiError(res, 422, "note_too_long", `La nota del seguimiento puede tener hasta ${PATCH_NOTE_MAX_LENGTH} caracteres.`, { field: "note" });
      }
      patch.note = cleanText(body.note, PATCH_NOTE_MAX_LENGTH);
    }

    req.body = patch;
    return handlers.handleLeadPatch(req, withApiResponse(res, detailPayload));
  });

  const smsTeam = Object.values(CALL_STAFF);
  const smsStaffNames = smsTeam.map(({ name }) => name);
  function readSmsTeamRecipient(value) {
    const input = typeof value === "string" ? value.trim() : "";
    const digits = /^[+()\d. -]+$/.test(input) ? input.replace(/\D/g, "") : "";
    const phone = digits.length === 10 ? "+1" + digits : "+" + digits;
    const name = matchTeamMember(input, smsStaffNames);
    return smsTeam.find(member => member.phone === phone || member.name === name);
  }

  function unknownSmsRecipient(res) {
    return apiError(res, 422, "unknown_team_member", "Selecciona a un integrante del equipo.", {
      field: "to", allowed: smsStaffNames,
    });
  }

  const smsReasonText = (name, reason) => ({
    no_consent: `${name} todavía no le ha escrito a la línea del negocio. Que mande START al (708) 340-6162.`,
    opted_out: `${name} mandó STOP. Para volver a recibir recordatorios, que mande START al (708) 340-6162.`,
    sending_disabled: "El envío de textos de la línea del negocio está apagado.",
    not_configured: "La línea de textos del negocio no está configurada.",
  })[reason] || "";

  app.get(`${V1}/team/sms`, async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    const auth = await requireAuth(req, res);
    if (!auth) return;
    const member = readSmsTeamRecipient(req.query?.to || getMetalworksCrmProfile(auth.email)?.displayName);
    if (!member) return unknownSmsRecipient(res);
    if (!teamTextStatus) return apiError(res, 503, "team_sms_unavailable", "La línea de textos del negocio no está lista.");
    try {
      const status = await teamTextStatus(member.phone);
      return res.json({ ok: true, as_of: now().toISOString(), to: member.name,
        canSend: status.canText, reason: status.reason || "", detail: smsReasonText(member.name, status.reason) });
    } catch {
      return apiError(res, 503, "team_sms_unavailable", "No pude comprobar si la línea de textos está lista.");
    }
  });

  // Reminders go only to the confirmed team numbers and use the same opt-in as the CRM.
  app.post(`${V1}/team/sms`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const body = req.body || {};
    const staff = readSmsTeamRecipient(body.to || body.recipient || body.assignedTo);
    if (!staff) return unknownSmsRecipient(res);
    const { name } = staff;
    const text = String(body.message || body.text || "").trim().slice(0, 1450);
    if (!text) {
      return apiError(res, 422, "missing_message", "Falta el texto.", { field: "message" });
    }

    let leadDoc = null;
    if (body.leadId) {
      req.params = { ...req.params, leadId: body.leadId };
      leadDoc = await loadLeadOr404(req, res);
      if (!leadDoc) return;
    }

    if (typeof textTeamMember !== "function") {
      return apiError(res, 503, "team_sms_unavailable", "La línea de textos del negocio no está lista.");
    }

    let result;
    try {
      result = await textTeamMember(staff.phone, text, { actor: auth.email, agent: req.metalworksApiKey?.label || auth.apiKeyLabel || "" });
    } catch {
      return apiError(res, 502, "twilio_rejected", "Twilio rechazó el texto. Revisa el estado de la línea o del destinatario.");
    }
    if (!result?.ok) {
      const reason = result?.reason || "team_sms_refused";
      if (reason === "send_status_unknown") {
        return apiError(res, 502, reason, "Twilio no confirmó el resultado. Consulta la conversación del destinatario antes de volver a enviar.");
      }
      return apiError(res, 409, reason, smsReasonText(name, reason) || `No se pudo mandar el texto a ${name}.`);
    }

    const sentAt = now();
    let activityRecorded = null;
    if (leadDoc) {
      try {
        await appendActivity({
          leadId: leadDoc._id, activityType: "team_sms", title: `Texto a ${name}`, body: text,
          meta: { adminEmail: auth.email }, req,
        });
        activityRecorded = true;
      } catch {
        console.warn("[Metal Works] El proveedor aceptó un texto al equipo, pero falló el historial del lead.");
        activityRecorded = false;
      }
    }
    return res.json({ ok: true, as_of: sentAt.toISOString(), to: name, sentAt: sentAt.toISOString(),
      status: "accepted", activityRecorded });
  });

  // Merge a duplicate into the lead that stays. Without confirm:true it only previews.
  app.post(`${V1}/leads/:leadId/merge`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    if (!isValidId(req.params?.leadId) || !isValidId(req.body?.into)) {
      return apiError(res, 422, "into_required", "Manda el id del lead que se queda en `into`.", { field: "into" });
    }

    if (Object.prototype.hasOwnProperty.call(req.body || {}, "confirm") && typeof req.body.confirm !== "boolean") {
      return apiError(res, 422, "invalid_confirm", "`confirm` tiene que ser true o false.", { field: "confirm" });
    }

    req.body = { into: String(req.body.into), confirm: req.body.confirm === true, note: req.body?.note || "" };
    const transform = (body) => (body?.executed ? detailPayload(body) : { ok: true, as_of: now().toISOString(), ...body });
    return handlers.handleLeadMerge(req, withApiResponse(res, transform));
  });

  registerJobPhotoRoutes(app, {
    requireAuth, loadLeadOr404, isValidId, apiError, appendActivity,
    onJobPhotoChanged: dependencies.onJobPhotoChanged,
    MetalworksLead, MetalworksLeadAsset, MetalworksLeadActivity,
  });

  app.get(`${V1}/leads/:leadId/media`, async (req, res) => {
    if (!await requireAuth(req, res)) return;
    res.set("Cache-Control", "private, no-store");
    const leadDoc = await loadLeadOr404(req, res);
    if (!leadDoc) return;
    const filter = { leadId: leadDoc._id };
    if (req.query?.before) {
      if (!isValidId(req.query.before)) return apiError(res, 400, "invalid_cursor", "Revisa el identificador del último archivo.");
      const anchor = await MetalworksLeadAsset.findOne({ ...filter, _id: req.query.before }).select("uploadedAt").lean();
      if (!anchor) return apiError(res, 404, "media_not_found", "No encontré el archivo de referencia en esta ficha.");
      filter.$or = [{ uploadedAt: { $lt: anchor.uploadedAt } }, { uploadedAt: anchor.uploadedAt, _id: { $lt: anchor._id } }];
    }
    const rows = await MetalworksLeadAsset.find(filter).select("-fileData -visitTranscript")
      .sort({ uploadedAt: -1, _id: -1 }).limit(25).lean();
    const page = await resolveVisitAudioMoments(MetalworksLeadAsset, leadDoc._id, rows.slice(0, 24));
    const assets = page.map(apiAsset);
    return res.json({ assets, nextBefore: rows.length > 24 ? assets.at(-1).id : null });
  });

  app.get(`${V1}/assets/:assetId/transcript`, async (req, res) => {
    if (!await requireAuth(req, res)) return;
    res.set("Cache-Control", "private, no-store");
    if (!isValidId(req.params.assetId)) return apiError(res, 400, "invalid_asset", "Identificador de audio inválido.");
    const asset = await MetalworksLeadAsset.findById(req.params.assetId)
      .select("leadId mimeType transcriptStatus visitTranscriptTruncated +visitTranscript").lean();
    if (!asset?.leadId || getMediaKind(asset.mimeType) !== "audio") {
      return apiError(res, 404, "audio_not_found", "No encontré ese audio de visita.");
    }
    return res.json({
      assetId: String(asset._id), leadId: String(asset.leadId), status: asset.transcriptStatus || "unavailable",
      transcript: asset.visitTranscript || "", truncated: Boolean(asset.visitTranscriptTruncated),
    });
  });

  // Upload a photo, video or recording to a lead. Raw bytes with the file's Content-Type (and the
  // name in X-File-Name), or JSON { fileName, dataUrl } for small files.
  app.post(`${V1}/leads/:leadId/media`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    if (req.headers?.["x-crm-staff"] && req.headers["x-crm-staff"] !== encodeURIComponent(auth.email)) {
      return apiError(res, 403, "staff_changed", "La sesión ha cambiado.");
    }
    const contentType = String(req.headers?.["content-type"] || "").split(";")[0].trim().toLowerCase();
    const isJson = contentType === "application/json";
    let type = null;
    let fileName = "";
    let buffer = null;
    let declaredBytes = 0;

    if (isJson) {
      const parsed = parseMediaDataUrl(req.body?.dataUrl || "");
      if (!parsed) {
        return apiError(res, 422, "invalid_file", "Manda el archivo en `dataUrl` (data:<tipo>;base64,...) o como bytes con su Content-Type.", { field: "dataUrl" });
      }
      if (parsed.unsupportedType) {
        return apiError(res, 415, "unsupported_type", `Ese tipo de archivo no se acepta: ${parsed.unsupportedType}.`, { allowed: METALWORKS_MEDIA_ACCEPTED_TYPES });
      }
      type = parsed;
      buffer = parsed.buffer;
      declaredBytes = buffer.length;
      fileName = req.body?.fileName || "";
    } else {
      type = classifyMediaType(contentType);
      if (!type) {
        return apiError(res, 415, "unsupported_type", `Ese tipo de archivo no se acepta: ${contentType || "(sin Content-Type)"}.`, { allowed: METALWORKS_MEDIA_ACCEPTED_TYPES });
      }
      declaredBytes = Number(req.headers?.["content-length"] || 0);
      if (!Number.isFinite(declaredBytes) || declaredBytes <= 0) {
        return apiError(res, 411, "length_required", "Manda el archivo con Content-Length.");
      }
      fileName = decodeFileNameHeader(req.headers?.["x-file-name"] || "");
    }

    const limitLabel = type.kind === "video" ? "100 MB" : type.kind === "audio" ? "12 MB" : "8 MB";
    const fileLabel = type.kind === "video" ? "video" : type.kind === "audio" ? "audio" : "foto";
    if (declaredBytes > type.maxBytes) {
      return apiError(res, 413, "file_too_large", `Cada ${fileLabel} puede pesar hasta ${limitLabel}.`, { maxBytes: type.maxBytes });
    }
    if (isJson && !declaredBytes) {
      return apiError(res, 422, "empty_file", "El archivo esta vacio.");
    }
    if (type.kind === "video" && !mediaStore) {
      return apiError(res, 503, "video_storage_not_configured", "Todavia no se pueden guardar videos: falta conectar el almacen de videos. Las fotos si funcionan.");
    }

    const leadDoc = await loadLeadOr404(req, res, { lean: false });
    if (!leadDoc) return;

    fileName = cleanMediaFileName(fileName, fileLabel);
    const capture = parseVisitCaptureHeaders(req.headers, type.kind);
    if (!capture) {
      return apiError(res, 422, "invalid_visit_capture", "Revisa X-Visit-Session-Id y X-Visit-Offset-Ms.");
    }
    const uploadId = type.kind === "audio" || capture.visitSessionId ? req.headers?.["x-upload-id"] : "";
    if (uploadId && !/^[0-9a-f-]{36}$/i.test(uploadId)) {
      return apiError(res, 422, "invalid_upload_id", "Usa un UUID en X-Upload-Id.");
    }
    const identity = uploadId
      ? { leadId: leadDoc._id, uploadId }
      : { leadId: leadDoc._id, fileName, sizeBytes: declaredBytes };

    try {
      const existing = await MetalworksLeadAsset.findOne(identity)
        .select("-fileData")
        .lean();
      if (existing) {
        return res.status(200).json({ ok: true, as_of: now().toISOString(), duplicate: true, asset: apiAsset(existing) });
      }

      const uploadedAt = now();
      const assetFields = {
        leadId: leadDoc._id,
        sourceType: type.kind === "audio" ? "field_visit_audio" : "api_upload",
        ...(uploadId && { uploadId }),
        ...capture,
        ...(type.kind === "audio" && { transcriptStatus: "awaiting_approval" }),
        fileName,
        mimeType: type.mimeType,
        sizeBytes: declaredBytes,
        uploadedAt,
        updatedAt: uploadedAt,
        createdAt: uploadedAt,
      };

      if (type.kind === "video") {
        const key = buildMediaKey(leadDoc._id, fileName, uploadedAt);
        await mediaStore.put({ key, body: buffer || req, contentLength: declaredBytes, contentType: type.mimeType });
        Object.assign(assetFields, { storage: "r2", r2Key: key });
      } else {
        const bytes = buffer || (await readRequestBody(req, type.maxBytes));
        if (!bytes.length) {
          return apiError(res, 422, "empty_file", "El archivo esta vacio.");
        }
        Object.assign(assetFields, { storage: "mongo", fileData: bytes, sizeBytes: bytes.length });
      }

      const assetDoc = await MetalworksLeadAsset.create(assetFields);

      if (type.kind === "image") {
        leadDoc.photoFileNames = mergeAssistantUniqueValues(leadDoc.photoFileNames || [], [fileName]);
      }
      leadDoc.updatedAt = uploadedAt;
      await leadDoc.save();

      await appendActivity({
        leadId: leadDoc._id,
        activityType: type.kind === "image" ? "crm_photo_uploaded" : `crm_${type.kind}_uploaded`,
        title: type.kind === "audio" ? "Audio de visita agregado" : type.kind === "video" ? "Video agregado" : "Foto agregada",
        body: `Se agrego ${fileName}.`,
        meta: { adminEmail: auth.email, fileNames: [fileName], assetId: String(assetDoc._id) },
        req,
      });

      return res.status(201).json({ ok: true, as_of: now().toISOString(), duplicate: false, asset: apiAsset(assetDoc) });
    } catch (error) {
      if (error?.code === "too_large") {
        return apiError(res, 413, "file_too_large", `Cada ${fileLabel} puede pesar hasta ${limitLabel}.`, { maxBytes: type.maxBytes });
      }
      if (uploadId && error?.code === 11000) {
        const existing = await MetalworksLeadAsset.findOne(identity).select("-fileData").lean();
        if (existing) return res.json({ ok: true, as_of: now().toISOString(), duplicate: true, asset: apiAsset(existing) });
      }
      console.error("Error saving Metal Works API media:", error.message);
      return apiError(res, 500, "upload_failed", "No pude guardar ese archivo. Intenta otra vez.");
    }
  });

  // ---------------------------------------------------------------- v1: documents

  async function documentPreview(leadDoc) {
    const snapshot = buildMetalworksClientDocumentSnapshot(leadDoc);
    const validation = validateChicagoDocument(leadDoc);
    const total = money(snapshot.totalAmount);
    const collected = money(leadDoc.invoiceDepositAmount);
    const hasEmail = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(snapshot.email || "");
    const textStatus = snapshot.phone && handlers.documentTextStatus
      ? await handlers.documentTextStatus(snapshot.phone)
      : { canText: false, reason: "no_phone" };
    const ready = validation.ready && (hasEmail || textStatus.canText);

    return {
      documentType: snapshot.documentType,
      documentLabel: snapshot.documentLabel,
      to: snapshot.email,
      // It goes out by email and by text at once, by whichever the customer has.
      channels: {
        email: hasEmail ? snapshot.email : null,
        text: textStatus.canText ? snapshot.phone : null,
        textBlockedReason: textStatus.canText ? null : textStatus.reason,
      },
      totalAmount: total,
      amountCollected: collected,
      balance: Math.max(0, Math.round((total - collected) * 100) / 100),
      alreadySentAt: iso(leadDoc.estimateSentAt),
      ready,
      missing: validation.missing,
      issues: validation.ready && !ready
        ? [...validation.issues, "No hay por dónde mandarlo: el lead no tiene correo y el cliente todavía no puede recibir textos de la línea del negocio."]
        : validation.issues,
      // Send exactly this back to /send. If anything changes in between, the send is refused.
      confirm: {
        email: snapshot.email,
        phone: snapshot.phone,
        documentType: snapshot.documentType,
        totalAmount: snapshot.totalAmount,
        updatedAt: iso(leadDoc.updatedAt),
      },
    };
  }

  app.get(`${V1}/leads/:leadId/document`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const leadDoc = await loadLeadOr404(req, res, { lean: false });
    if (!leadDoc) return;

    try {
      const preview = await documentPreview(leadDoc);
      preview.confirm.previewToken = preview.ready
        ? previewTokens.issue({ leadId: leadDoc._id, actor: auth.apiKeyId || auth.email, confirm: { ...preview.confirm } })
        : "";
      res.json({ ok: true, as_of: now().toISOString(), leadId: String(leadDoc._id), preview });
    } catch (error) {
      console.error("Error previewing Metal Works document over the API:", error.message);
      apiError(res, 500, "server_error", "No pude preparar la vista previa.");
    }
  });

  // Sending always needs the confirm block from the preview, so nothing goes out unseen.
  app.post(`${V1}/leads/:leadId/document/send`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const confirm = req.body?.confirm;
    const complete =
      confirm &&
      typeof confirm.email === "string" &&
      ["estimate", "invoice"].includes(confirm.documentType) &&
      Number.isFinite(Number(confirm.totalAmount)) &&
      typeof confirm.updatedAt === "string" &&
      confirm.updatedAt;

    if (!complete) {
      return apiError(res, 428, "confirmation_required", "Primero pide la vista previa (GET .../document) y manda su bloque confirm sin cambios.");
    }

    const { previewToken, ...expected } = confirm;
    const previewed = previewTokens.redeem({
      token: previewToken,
      leadId: req.params?.leadId,
      actor: auth.apiKeyId || auth.email,
      confirm: expected,
    });

    if (!previewed) {
      return apiError(res, 428, "confirmation_required", "Ese bloque confirm no viene de una vista previa reciente de este lead (duran 15 minutos y sirven una vez). Pide la vista previa otra vez.");
    }

    req.body = { expected };
    return handlers.handleSendDocument(
      req,
      withApiResponse(res, (body) => {
        // The CRM screen answers 200 even when the mail could not go out; the API must not.
        if (body && body.delivered === false) {
          res.status(502);
          return { ok: false, code: "not_delivered", error: body.message || "No se pudo enviar el documento.", delivered: false };
        }
        return detailPayload(body);
      }),
    );
  });

  app.get(`${V1}/assets/:assetId/content`, (req, res) => handlers.handleAssetContent(req, res));

  // ---------------------------------------------------------------- v1: agenda

  app.get(`${V1}/agenda`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const current = now();
    const query = { status: { $nin: closedStatuses }, nextActionAt: { $ne: null } };
    const assignedTo = cleanText(req.query?.assigned_to || "", 80);

    if (assignedTo) {
      const member = matchTeamMember(assignedTo, getTeam());
      if (member === null) {
        return apiError(res, 422, "unknown_team_member", `No hay nadie del equipo llamado ${assignedTo}.`, { field: "assigned_to", allowed: getTeam() });
      }
      query.appointmentAssignedTo = { $regex: `^${member.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`, $options: "i" };
    }

    try {
      const [docs, eventDocs] = await Promise.all([
        MetalworksLead.find(query).select("-conversationHistory").sort({ nextActionAt: 1 }).limit(1000).lean(),
        MetalworksAgendaEvent
          ? MetalworksAgendaEvent.find({
              status: { $ne: "canceled" },
              startsAt: { $gte: new Date(current.getTime() - DAY_MS), $lt: new Date(current.getTime() + 30 * DAY_MS) },
            })
              .sort({ startsAt: 1 })
              .limit(200)
              .lean()
          : [],
      ]);
      const groups = { overdue: [], today: [], tomorrow: [], this_week: [], upcoming: [] };

      for (const doc of docs) {
        const bucket = getMetalworksAgendaBucket(doc.nextActionAt, current, timeZone);
        if (bucket?.key && groups[bucket.key]) {
          groups[bucket.key].push(summarizeLead(doc));
        }
      }

      res.json({
        ok: true,
        as_of: current.toISOString(),
        timeZone,
        assignedTo: assignedTo || null,
        counts: Object.fromEntries(Object.entries(groups).map(([key, items]) => [key, items.length])),
        groups: Object.fromEntries(Object.entries(groups).map(([key, items]) => [key, items.slice(0, 100)])),
        events: eventDocs.map(cleanAgendaEvent).filter(Boolean),
      });
    } catch (error) {
      console.error("Error loading Metal Works agenda over the API:", error.message);
      apiError(res, 500, "server_error", "No pude cargar la agenda.");
    }
  });

  app.get(`${V1}/inbox`, async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    const auth = await requireAuth(req, res);
    if (!auth) return;
    try {
      const team = getTeam();
      const filters = inboxFilters(req.query || {}, team, matchTeamMember);
      if (!filters) return apiError(res, 422, "invalid_filter", "Revisa los filtros de la bandeja, limit (1–100) y offset.", {
        type: inboxTypes, timing: inboxTimings, assigned_to: [...team, "unassigned"],
      });
      const current = now();
      const today = zonedDayKey(current, timeZone);
      const result = await readInbox(mongoose.models, filters, {
        ...dependencies.inboxRules, base: V1, now: current, today, timeZone,
        start: zonedDayStart(today, timeZone), tomorrow: zonedDayStart(addDaysToKey(today, 1), timeZone),
      });
      return res.json(result);
    } catch (err) {
      console.error("[crm-inbox] Read failed", err.name);
      return apiError(res, 503, "inbox_unavailable", "No pude consultar todos los pendientes. Intenta de nuevo.");
    }
  });

  // ---------------------------------------------------------------- v1: metrics

  app.get(`${V1}/metrics`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const current = now();
    const today = zonedDayKey(current, timeZone);
    const from = String(req.query?.from || addDaysToKey(today, -29)).trim();
    const to = String(req.query?.to || today).trim();
    const start = zonedDayStart(from, timeZone);
    const end = /^\d{4}-\d{2}-\d{2}$/.test(to) ? zonedDayStart(addDaysToKey(to, 1), timeZone) : null;

    if (!start || !end || end <= start) {
      return apiError(res, 422, "invalid_range", "Usa from y to como AAAA-MM-DD, con from antes de to.", { field: "from" });
    }

    if (end.getTime() - start.getTime() > (METRICS_MAX_DAYS + 1) * DAY_MS) {
      return apiError(res, 422, "range_too_long", `El rango puede ser de hasta ${METRICS_MAX_DAYS} dias.`, { field: "from" });
    }

    try {
      const [createdDocs, wonDocs, openDocs] = await Promise.all([
        MetalworksLead.find({ campaignDetachedAt: null, createdAt: { $gte: start, $lt: end } }).select("-conversationHistory").lean(),
        MetalworksLead.find({ campaignDetachedAt: null, status: "won", soldAt: { $gte: start, $lt: end } }).select("estimateAmount invoiceDepositAmount").lean(),
        MetalworksLead.find({ campaignDetachedAt: null, status: { $nin: closedStatuses } }).select("status nextActionAt appointmentAssignedTo").lean(),
      ]);
      const countBy = (items, pick) =>
        items.reduce((counts, item) => {
          const key = pick(item) || "(sin dato)";
          counts[key] = (counts[key] || 0) + 1;
          return counts;
        }, {});
      const byService = Object.entries(countBy(createdDocs, (doc) => String(doc.projectType || "").trim()))
        .sort((left, right) => right[1] - left[1])
        .slice(0, 15);
      const overdue = openDocs.filter((doc) => doc.nextActionAt && new Date(doc.nextActionAt) < current);
      const wonAmount = wonDocs.reduce((sum, doc) => sum + money(doc.estimateAmount), 0);
      const wonCollected = wonDocs.reduce((sum, doc) => sum + money(doc.invoiceDepositAmount), 0);

      res.json({
        ok: true,
        as_of: current.toISOString(),
        range: { from, to, timeZone },
        definitions: {
          newLeads: "Leads creados entre from y to (dias de Chicago), en cualquier estado actual.",
          byStatusNow: "Estado que tienen HOY los leads creados en el rango.",
          won: "Leads en estado Ganado cuya fecha de venta (soldAt) cae en el rango. amount = suma de totales; collected = suma de lo cobrado anotado.",
          openNow: "Todos los leads abiertos hoy (sin ganados, perdidos ni archivados), sin importar el rango. Los contactos trasladados a Campañas / Expansión se consultan en GET /campaigns.",
          overdueNow: "Leads abiertos hoy con seguimiento cuya fecha ya paso, por persona asignada.",
        },
        period: {
          newLeads: createdDocs.length,
          byStatusNow: countBy(createdDocs, (doc) => labelStatus(normalizeStatus(doc.status))),
          bySource: countBy(createdDocs, (doc) => labelLeadSourceGroup(getLeadSourceGroup(doc))),
          byService: Object.fromEntries(byService),
          won: { jobs: wonDocs.length, amount: Math.round(wonAmount * 100) / 100, collected: Math.round(wonCollected * 100) / 100 },
          lostNow: createdDocs.filter((doc) => doc.status === "lost").length,
        },
        now: {
          openNow: countBy(openDocs, (doc) => labelStatus(normalizeStatus(doc.status))),
          openTotal: openDocs.length,
          overdueNow: { total: overdue.length, byAssignedTo: countBy(overdue, (doc) => doc.appointmentAssignedTo || "Sin asignar") },
        },
      });
    } catch (error) {
      console.error("Error computing Metal Works metrics over the API:", error.message);
      apiError(res, 500, "server_error", "No pude calcular las metricas.");
    }
  });

  // Anything else under /v1 answers in JSON instead of the site's HTML page.
  app.all(`${V1}/*`, (req, res) => apiError(res, 404, "not_found", "Esa ruta no existe en la API. Pide GET /api/metalworks-crm/v1/me para empezar."));
}
