import path from "node:path";
import { METALWORKS_API_V1_PATH } from "./api-keys.js";
import { expansionModels } from "./expansion-model.js";
import { createExpansionMail } from "./expansion-mail.js";
import { createExpansionService } from "./expansion-service.js";

const page = "/metalworks-crm/campanas/";
const api = "/api/metalworks-crm/campanas";
const assistantApi = METALWORKS_API_V1_PATH + "campaigns";

function describeContact(row) {
  return {
    id: String(row._id), city: row.city, company: row.company, email: row.email || "", phone: row.phone || "",
    website: row.website || "", type: row.type || "", temperature: row.temperature, deliveryStatus: row.deliveryStatus,
    lastSentAt: row.lastSentAt || null, acceptedAt: row.acceptedAt || null, bouncedAt: row.bouncedAt || null,
    repliedAt: row.repliedAt || null, campaign: row.campaign || "", batchId: row.batchId ? String(row.batchId) : null,
    archived: Boolean(row.archivedAt), needsReview: Boolean(row.needsReview),
    hotLeadId: row.hotLeadId ? String(row.hotLeadId) : null,
  };
}

function describeBatch(row) {
  const recipientCounts = {};
  for (const { state } of row.recipients) recipientCounts[state] = (recipientCounts[state] || 0) + 1;
  return { id: String(row._id), name: row.campaign, status: row.status, subject: row.subject,
    nextAt: row.nextAt || null, intervalMinutes: row.intervalMinutes, recipientCounts };
}

export function registerMetalworksExpansion(app, {
  privateDir, getAuth, requireAuth, mongoose, leads, activity, normalizePhone, getAllowedEmails,
  parseLocal, env = process.env, fetchImpl = fetch, now, service: injectedService,
}) {
  const service = injectedService || createExpansionService({
    ...expansionModels(mongoose), mongo: mongoose.connection, leads, activity, normalizePhone, getAllowedEmails,
    parseLocal, mail: createExpansionMail({ mongoose, env, fetchImpl }), now,
  });

  app.get([page, page.slice(0, -1)], async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    try {
      const auth = await getAuth(req, { touch: false });
      if (!auth?.email) return res.redirect(302, "/metalworks-crm/login/?next=" + encodeURIComponent(page));
      if (req.path !== page) return res.redirect(302, page);
      return res.sendFile(path.join(privateDir, "metalworks-campanas.html"), { cacheControl: false });
    } catch {
      return res.status(503).send("No se pudo abrir Campañas / Expansión.");
    }
  });

  function guard(handler, assistant = false) {
    return async (req, res) => {
      res.set("Cache-Control", "private, no-store");
      const auth = await requireAuth(req, res);
      if (!auth) return;
      if (!assistant && req.method !== "GET" && !req.is("application/json")) {
        return res.status(415).json({ error: "Usa application/json." });
      }
      try {
        return res.json(await handler(req, auth));
      } catch (error) {
        const expected = [400, 404, 409, 503].includes(error.statusCode);
        if (!expected) console.warn("[Metal Works] Operación de Campañas fallida.", error.code || error.name);
        const status = expected ? error.statusCode : 503;
        const code = { 400: "invalid_request", 404: "campaign_contact_not_found", 409: "conflict", 503: "campaigns_unavailable" };
        return res.status(status).json({
          error: expected ? error.message : "No se pudo completar la operación de Campañas.",
          ...(assistant && { ok: false, code: code[status] }),
        });
      }
    };
  }

  app.get(api, guard(req => service.dashboard(req.query)));
  app.post(api + "/importar", guard(() => service.importArchived()));
  app.get(api + "/contactos/:id", guard(req => service.detail(req.params.id)));
  app.post(api + "/contactos", guard(req => service.saveContact(null, req.body)));
  app.patch(api + "/contactos/:id", guard(req => service.saveContact(req.params.id, req.body)));
  app.post(api + "/contactos/:id/estado", guard(req => service.manualOutcome(req.params.id, req.body)));
  app.post(api + "/contactos/:id/convertir", guard(req => service.convert(req.params.id, req.body)));
  app.post(api + "/lotes", guard((req, auth) => service.schedule(req.body, auth.email.trim().toLowerCase())));
  app.post(api + "/lotes/:id", guard(req => service.batchAction(req.params.id, req.body)));

  app.get(assistantApi, guard(async req => {
    const data = await service.dashboard(req.query || {});
    return {
      ok: true, as_of: new Date().toISOString(), city: data.city,
      cities: data.cities.map(({ _id, ...summary }) => summary),
      contacts: data.items.map(describeContact), batches: data.batches.map(describeBatch),
      sendingEnabled: data.mailEnabled, page: data.page, pageSize: data.pageSize, total: data.total,
      nextPage: data.page * data.pageSize < data.total ? data.page + 1 : null,
    };
  }, true));
  app.get(assistantApi + "/contacts/:id", guard(async req => {
    const { contact, campaignEvents, priorActivity } = await service.detail(req.params.id);
    return {
      ok: true, as_of: new Date().toISOString(), contact: { ...describeContact(contact), notes: contact.notes || "" },
      history: campaignEvents.map(({ kind, note, at }) => ({ kind, note, at })),
      priorActivity: priorActivity.map(({ activityType, title, body, createdAt }) => ({ activityType, title, body, createdAt })),
    };
  }, true));

  if (env.NODE_ENV !== "test" && !injectedService) setInterval(service.tick, 30_000).unref();
  return service;
}
