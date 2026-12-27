import path from "node:path";
import { createHash } from "node:crypto";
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
    repliedAt: row.repliedAt || null, campaign: row.campaign || "", campaignId: row.campaignId ? String(row.campaignId) : null,
    batchId: row.batchId ? String(row.batchId) : null,
    archived: Boolean(row.archivedAt), needsReview: Boolean(row.needsReview),
    hotLeadId: row.hotLeadId ? String(row.hotLeadId) : null,
  };
}

const actorName = auth => auth.apiKeyLabel ? `${auth.apiKeyLabel} (${auth.email})` : auth.email;
const batchIdentity = auth => ({ owner: auth.email.trim().toLowerCase(), preparedBy: actorName(auth) });

function draftScope(req, auth) {
  const header = req.headers?.["idempotency-key"];
  if (!header) return undefined;
  if (typeof header !== "string" || !/^[A-Za-z0-9_.:-]{1,100}$/.test(header)) {
    throw Object.assign(Error("Usa un Idempotency-Key válido de hasta 100 caracteres."), { statusCode: 400 });
  }
  return createHash("sha256").update(JSON.stringify([auth.apiKeyId || auth.email, req.path, header])).digest("hex");
}

function describeBatch(row, detail = false) {
  const recipientCounts = {};
  for (const { state } of row.recipients) recipientCounts[state] = (recipientCounts[state] || 0) + 1;
  const id = String(row._id);
  return { id, city: row.city, name: row.campaign, status: row.status, subject: row.subject,
    nextAt: row.nextAt || null, requestedAt: row.requestedAt || null, intervalMinutes: row.intervalMinutes,
    revision: row.revision || null, recipientCounts, type: row.replySource ? "reply" : "outreach",
    approvalUrl: row.revision ? page + "?ciudad=" + encodeURIComponent(row.city) + "&lote=" + id : null,
    ...(detail && { message: row.message, preparedBy: row.preparedBy || row.owner, approvedAt: row.approvedAt || null,
      recipients: row.recipients.map(item => ({
        contactId: String(item.contactId), email: item.email, state: item.state, reason: item.reason || "",
      })) }),
  };
}

export function registerMetalworksExpansion(app, {
  actions, privateDir, getAuth, requireAuth, mongoose, leads, activity, normalizePhone, getAllowedEmails,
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
      if (["POST", "PATCH"].includes(req.method) && (!req.is("application/json") ||
          !req.body || typeof req.body !== "object" || Array.isArray(req.body))) {
        return res.status(415).json({ error: "Envía un objeto JSON.", ...(assistant && { code: "invalid_json" }) });
      }
      try {
        return res.json(await handler(req, auth));
      } catch (error) {
        const expected = [400, 404, 409, 503].includes(error.statusCode);
        if (!expected) console.warn("[Metal Works] Operación de Campañas fallida.", error.code || error.name);
        const status = expected ? error.statusCode : 503;
        const code = { 400: "invalid_request", 404: "campaign_record_not_found", 409: "conflict", 503: "campaigns_unavailable" };
        return res.status(status).json({
          error: expected ? error.message : "No se pudo completar la operación de Campañas.",
          ...(assistant && { ok: false, code: code[status] }),
        });
      }
    };
  }

  app.get(api, guard(req => service.dashboard(req.query)));
  app.post(api + "/campanas", guard((req, auth) => service.createCampaign(req.body, actorName(auth))));
  app.post(api + "/importar", guard((_req, auth) => service.importArchived(actorName(auth))));
  app.get(api + "/contactos/:id", guard(req => service.detail(req.params.id)));
  app.post(api + "/contactos", guard((req, auth) => service.saveContact(null, req.body, actorName(auth))));
  app.patch(api + "/contactos/:id", guard((req, auth) => service.saveContact(req.params.id, req.body, actorName(auth))));
  app.post(api + "/contactos/:id/estado", guard((req, auth) => service.manualOutcome(req.params.id, req.body, actorName(auth))));
  app.post(api + "/contactos/:id/convertir", guard((req, auth) => service.convert(req.params.id, req.body, actorName(auth))));
  app.post(api + "/lotes", guard((req, auth) => service.schedule(req.body, auth.email.trim().toLowerCase())));
  app.get(api + "/lotes/:id", guard(async req => describeBatch(await service.readBatch(req.params.id), true)));
  app.post(api + "/lotes/:id", guard((req, auth) => service.batchAction(req.params.id, req.body, auth.email)));
  app.post(api + "/lotes/:id/aprobar", guard(async (req, auth) =>
    describeBatch(await service.approveBatch(req.params.id, req.body.revision, auth.email), true)));

  actions?.post("/campaigns/batches/:id/approve", async ({ id }, { revision }) => {
    const row = await service.readBatch(id);
    if (!revision || row.revision !== revision || !row.requestedAt || !["draft","paused"].includes(row.status))
      actions.reject(409, "Revisa el borrador, la fecha y los destinatarios.");
    return { action: "Autorizar y programar el lote de correos", batch: describeBatch(row, true) };
  }, async (req, res, auth) => {
    const batch = await service.approveBatch(req.params.id, req.body.revision, auth.email);
    return res.json({ ok: true, batch: describeBatch(batch, true) });
  });

  app.get(assistantApi, guard(async req => {
    const data = await service.dashboard(req.query || {});
    return {
      ok: true, as_of: new Date().toISOString(), city: data.city,
      cities: data.cities.map(({ _id, ...summary }) => summary),
      campaigns: data.campaigns?.map(({ _id, city, name }) => ({ id: String(_id), city, name })) || [],
      contacts: data.items.map(describeContact), batches: data.batches.map(describeBatch),
      sendingEnabled: data.mailEnabled, page: data.page, pageSize: data.pageSize, total: data.total,
      nextPage: data.page * data.pageSize < data.total ? data.page + 1 : null,
    };
  }, true));
  app.get(assistantApi + "/contacts/:id", guard(async req => {
    const { contact, campaignEvents, priorActivity } = await service.detail(req.params.id);
    return {
      ok: true, as_of: new Date().toISOString(), contact: { ...describeContact(contact), notes: contact.notes || "" },
      history: campaignEvents.map(({ _id, kind, note, message, at, actor, replySource }) => ({
        id: _id, kind, note, message: message || "", at, actor: actor || "", canReply: Boolean(replySource?.uid),
      })),
      priorActivity: priorActivity.map(({ activityType, title, body, createdAt }) => ({ activityType, title, body, createdAt })),
    };
  }, true));

  const mutate = handler => guard(async (req, auth) => ({ ok: true, ...await handler(req, auth) }), true);
  app.post(assistantApi + "/import", mutate((_req, auth) => service.importArchived(actorName(auth))));
  app.post(assistantApi + "/contacts", mutate(async (req, auth) => ({
    contact: describeContact(await service.saveContact(null, req.body, actorName(auth))),
  })));
  app.patch(assistantApi + "/contacts/:id", mutate(async (req, auth) => ({
    contact: describeContact(await service.saveContact(req.params.id, req.body, actorName(auth))),
  })));
  app.post(assistantApi + "/contacts/:id/notes", mutate((req, auth) => service.addNote(req.params.id, req.body, actorName(auth))));
  app.post(assistantApi + "/contacts/:id/status", mutate(async (req, auth) => ({
    contact: describeContact(await service.manualOutcome(req.params.id, req.body, actorName(auth))),
  })));
  app.post(assistantApi + "/contacts/:id/convert", mutate((req, auth) => service.convert(req.params.id, req.body, actorName(auth))));
  app.post(assistantApi + "/contacts/:id/replies", mutate(async (req, auth) => ({
    batch: describeBatch(await service.draftReply(req.params.id, req.body, batchIdentity(auth), draftScope(req, auth)), true),
  })));
  app.get(assistantApi + "/batches/:id", mutate(async req => ({
    batch: describeBatch(await service.readBatch(req.params.id), true),
  })));
  app.post(assistantApi + "/batches", mutate(async (req, auth) => ({
    batch: describeBatch(await service.draftBatch(req.body, batchIdentity(auth), draftScope(req, auth)), true),
  })));
  app.patch(assistantApi + "/batches/:id", mutate(async (req, auth) => ({
    batch: describeBatch(await service.editDraft(req.params.id, req.body, actorName(auth)), true),
  })));
  for (const [route, action] of [["pause", "pause"], ["resume", "request_resume"], ["cancel", "cancel"]]) {
    app.post(assistantApi + "/batches/:id/" + route, mutate(async (req, auth) => ({
      batch: describeBatch(await service.batchAction(req.params.id, { ...req.body, action }, actorName(auth)), true),
    })));
  }

  if (env.NODE_ENV !== "test" && !injectedService) setInterval(service.tick, 30_000).unref();
  return service;
}
