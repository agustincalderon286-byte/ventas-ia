import { createHash, randomBytes } from "node:crypto";
import sharp from "sharp";
import { METALWORKS_API_V1_PATH } from "./api-keys.js";
import { CHICAGO_DOCUMENT_EMAIL } from "./client-document.js";
import { METALWORKS_CRM_ORIGIN } from "./origin.js";

const api = METALWORKS_API_V1_PATH.replace(/\/$/, "") + "/email-followups";
const optOutPath = "/metalworks-crm/email-preferences/";
const zone = "America/Chicago";
const day = 86_400_000;
const chicago = new Intl.DateTimeFormat("en-US", {
  timeZone: zone, year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const escaped = value => String(value).replace(/[&<>"']/g, c => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
})[c]);
const digest = value => createHash("sha256").update(value).digest("hex");
const emailOf = value => String(value || "").trim().toLowerCase();
const validEmail = value => /^[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+$/.test(value) && value.length <= 254;
const objectId = value => typeof value === "string" && /^[0-9a-f]{24}$/i.test(value);
const preferenceId = value => /^[0-9a-f]{64}$/.test(value);
const localFields = date => Object.fromEntries(chicago.formatToParts(date).map(({ type, value }) => [type, value]));

export function nextEmailFollowup(anchor, after, interval, parseLocal) {
  if (!interval) return null;
  const start = localFields(anchor);
  const current = localFields(after);
  const elapsedMonths = (Number(current.year) - Number(start.year)) * 12 + Number(current.month) - Number(start.month);
  const from = Date.UTC(Number(start.year), Number(start.month) - 1, Number(start.day));
  const to = Date.UTC(Number(current.year), Number(current.month) - 1, Number(current.day));
  const monthly = interval === "monthly";
  const step = monthly ? Math.max(0, elapsedMonths) : Math.max(0, Math.floor((to - from) / (day * interval)));
  for (const index of [step, step + 1]) {
    const date = monthly ? new Date(Date.UTC(Number(start.year), Number(start.month) - 1 + index, 1)) :
      new Date(from + index * interval * day);
    const last = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + 1, 0)).getUTCDate();
    if (monthly) date.setUTCDate(Math.min(Number(start.day), last));
    const scheduled = parseLocal(date.toISOString().slice(0, 10) + "T" + start.hour + ":" + start.minute, zone);
    if (scheduled && scheduled > after) return scheduled;
  }
  return null;
}

export function emailAudienceEntry(lead, purpose, isCold, normalizeStatus) {
  if (!lead) return null;
  const status = normalizeStatus(lead.status);
  const email = emailOf(lead.email);
  const contact = lead.lastContactAt || lead.lastCustomerSmsAt || lead.lastSmsAt || lead.estimateSentAt || lead.estimateApprovedAt;
  if (!validEmail(email)) return null;
  // Marketing recipients are explicitly chosen in the approved CRM draft.
  if (purpose !== "promotion" &&
      (isCold(lead) || ["lost", "archived"].includes(status) || (!contact && status !== "won"))) return null;
  if (purpose === "estimate_followup" && (status === "won" || lead.estimateApprovedAt || !lead.estimateSentAt)) return null;
  return { leadId: String(lead._id), name: String(lead.fullName || ""), email,
    lastInboundAt: lead.lastCustomerSmsAt ? new Date(lead.lastCustomerSmsAt).toISOString() : null };
}

async function normalizeFlyer(data) {
  if (data == null) return null;
  if (typeof data !== "string" || data.length > 2_800_000 || !/^data:image\/(?:jpeg|png|webp);base64,[A-Za-z0-9+/]+={0,2}$/.test(data)) {
    throw Error("Usa una imagen JPG, PNG o WebP de hasta 2 MB.");
  }
  const input = sharp(Buffer.from(data.split(",")[1], "base64"), { limitInputPixels: 16_000_000 });
  const { format } = await input.metadata();
  if (!["jpeg", "png", "webp"].includes(format)) throw Error("Formato de imagen no admitido.");
  return (await input.rotate().resize({ width: 1200, height: 1600, fit: "inside", withoutEnlargement: true })
    .flatten({ background: "#ffffff" }).jpeg({ quality: 85 }).toBuffer()).toString("base64");
}

export function registerMetalworksEmailFollowups(app, {
  mongoose, requireAuth, leads, appendActivity, normalizeStatus, isCold,
  parseLocal, getAllowedEmails, env = process.env, fetchImpl = fetch, now = () => new Date(),
}) {
  const schema = new mongoose.Schema({
    _id: String, owner: { type: String, index: true }, status: String, draftHash: String, requestHash: String,
    purpose: String, subject: String, message: String, flyer: String, recipients: [mongoose.Schema.Types.Mixed],
    anchor: Date, nextAt: Date, interval: mongoose.Schema.Types.Mixed, createdAt: Date,
    completedAt: Date, reviewReason: String,
  }, { versionKey: false });
  schema.index({ status: 1, nextAt: 1 });
  const campaign = mongoose.models.MetalworksEmailFollowup || mongoose.model("MetalworksEmailFollowup", schema);
  const receiptSchema = new mongoose.Schema({
    _id: String, campaignId: String, occurrence: Date, leadId: String, state: String,
    startedAt: Date, logged: Boolean, subject: String,
  }, { versionKey: false });
  receiptSchema.index({ state: 1, logged: 1, startedAt: 1 });
  const receipt = mongoose.models.MetalworksEmailFollowupReceipt || mongoose.model("MetalworksEmailFollowupReceipt", receiptSchema);
  const prefSchema = new mongoose.Schema({ _id: String, token: String, optedOutAt: Date }, { versionKey: false });
  prefSchema.index({ token: 1 }, { unique: true });
  const preferences = mongoose.models.MetalworksEmailPreference || mongoose.model("MetalworksEmailPreference", prefSchema);
  const token = String(env.CMWF_DOCUMENT_MAIL_TOKEN || "").trim();
  const address = String(env.CMWF_FOLLOWUP_POSTAL_ADDRESS || "").trim();
  const enabled = () => Boolean(token && address);
  const testOnly = env.CMWF_FOLLOWUP_TEST_ONLY === "true";
  const internal = { leadId: "", name: "Buzón oficial (prueba interna)", email: CHICAGO_DOCUMENT_EMAIL };

  const preview = row => ({
    id: row._id, status: row.status, purpose: row.purpose, subject: row.subject, message: row.message,
    recipients: row.recipients, nextAt: row.nextAt, interval: row.interval ?? null,
    timeZone: zone, from: CHICAGO_DOCUMENT_EMAIL, postalAddress: address,
    flyerUrl: row.flyer ? METALWORKS_CRM_ORIGIN + api + "/" + row._id + "/flyer" : null,
    confirm: ["draft", "paused"].includes(row.status) ? { draftHash: digest(row.draftHash + ":" + address) } : null,
    reviewReason: row.reviewReason || null,
  });

  const error = (res, status, message) => res.status(status).json({ error: message });
  function authenticated(handler) {
    return async (req, res) => {
      res.set("Cache-Control", "private, no-store");
      if (req.method !== "GET" && !req.is("application/json")) return error(res, 415, "Usa application/json.");
      const auth = await requireAuth(req, res);
      if (!auth) return;
      try {
        await handler(req, res, emailOf(auth.email));
      } catch {
        return error(res, 503, "No se pudo acceder a los seguimientos de correo.");
      }
    };
  }

  app.get(api + "/audience", authenticated(async (req, res) => {
    const purpose = req.query.purpose;
    if (!["estimate_followup", "past_client", "promotion"].includes(purpose)) return error(res, 400, "Tipo de seguimiento inválido.");
    if (req.query.after && !objectId(req.query.after)) return error(res, 400, "Cursor inválido.");
    const query = { email: { $exists: true, $nin: ["", null] } };
    if (purpose !== "promotion") {
      query.$or = ["lastContactAt", "lastCustomerSmsAt", "lastSmsAt", "estimateSentAt", "estimateApprovedAt"]
        .map(field => ({ [field]: { $ne: null } })).concat({ status: "won" });
    }
    if (purpose === "past_client") query.status = "won";
    if (req.query.after) query._id = { $gt: req.query.after };
    const docs = await leads.find(query).sort({ _id: 1 }).limit(101).lean();
    const entries = docs.slice(0, 100).map(doc => emailAudienceEntry(doc, purpose, isCold, normalizeStatus)).filter(Boolean);
    const excluded = new Set((await preferences.find({
      _id: { $in: entries.map(entry => digest(entry.email)) }, optedOutAt: { $ne: null },
    }).select("_id").lean()).map(row => row._id));
    res.json({ recipients: entries.filter(entry => !excluded.has(digest(entry.email))), next: docs.length > 100 ? String(docs[99]._id) : null });
  }));

  app.post(api, authenticated(async (req, res, owner) => {
    const { leadIds, purpose, subject, message, sendAt, interval = null, flyer } = req.body || {};
    const requestKey = req.get("Idempotency-Key");
    const isTest = purpose === "internal_test";
    const validAudience = isTest ? leadIds == null && interval === null && typeof flyer === "string" :
      Array.isArray(leadIds) && leadIds.length > 0 && leadIds.length <= 100 && leadIds.every(objectId);
    if (!/^[a-zA-Z0-9_.:-]{8,120}$/.test(requestKey || "")) return error(res, 400, "Hace falta Idempotency-Key.");
    if (!["estimate_followup", "past_client", "promotion", "internal_test"].includes(purpose) ||
        !validAudience ||
        typeof subject !== "string" || !subject.trim() || subject.length > 160 || /[\r\n]/.test(subject) ||
        typeof message !== "string" || !message.trim() || message.length > 12000 ||
        !(interval === null || interval === "monthly" || Number.isInteger(interval) && interval >= 1 && interval <= 365) ||
        typeof sendAt !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:\d{2})?$/.test(sendAt)) {
      return error(res, 400, "Revisa destinatarios, asunto, texto, frecuencia y fecha.");
    }
    const id = digest(owner + ":" + requestKey);
    const requestHash = digest(JSON.stringify([leadIds, purpose, subject, message, sendAt, interval, flyer ?? null]));
    const old = await campaign.findById(id).lean();
    if (old) return old.requestHash === requestHash ? res.json(preview(old)) : error(res, 409, "Esa clave ya corresponde a otro borrador.");
    const anchor = parseLocal(sendAt, zone);
    const normalizedDate = anchor && localFields(anchor);
    const chicagoMinute = normalizedDate && normalizedDate.year + "-" + normalizedDate.month + "-" +
      normalizedDate.day + "T" + normalizedDate.hour + ":" + normalizedDate.minute;
    const isLocalDate = !/(?:Z|[+-]\d{2}:\d{2})$/.test(sendAt);
    if (!anchor || anchor <= now() || (isLocalDate && chicagoMinute !== sendAt.slice(0, 16))) return error(res, 400, "La fecha de salida debe ser futura.");
    let image;
    try { image = await normalizeFlyer(flyer); }
    catch { return error(res, 400, "El flyer debe ser una imagen JPG, PNG o WebP válida de hasta 2 MB."); }
    const docs = isTest ? [] : await leads.find({ _id: { $in: leadIds } }).lean();
    const byId = new Map(docs.map(doc => [String(doc._id), doc]));
    const recipients = new Map(isTest ? [[internal.email, internal]] : []);
    const excluded = [];
    for (const leadId of new Set((leadIds || []).map(value => value.toLowerCase()))) {
      const doc = byId.get(leadId);
      const entry = emailAudienceEntry(doc, purpose, isCold, normalizeStatus);
      if (!entry || (purpose === "past_client" && normalizeStatus(doc.status) !== "won") ||
          (await preferences.exists({ _id: digest(entry.email), optedOutAt: { $ne: null } }))) {
        excluded.push(leadId);
        continue;
      }
      if (!recipients.has(entry.email)) recipients.set(entry.email, entry);
    }
    if (!recipients.size) return res.status(422).json({ error: "Ninguna ficha es elegible.", excluded });
    const draft = {
      _id: id, owner, requestHash, status: "draft", purpose, subject: subject.trim(), message: message.trim(), flyer: image,
      recipients: [...recipients.values()], anchor, nextAt: anchor, interval, createdAt: now(),
    };
    draft.draftHash = digest(JSON.stringify(draft));
    try { await campaign.create(draft); }
    catch (err) {
      if (err?.code !== 11000) throw err;
      const existing = await campaign.findById(id).lean();
      return existing?.requestHash === requestHash ? res.json(preview(existing)) : error(res, 409, "Esa clave ya tiene otro borrador.");
    }
    res.status(201).json({ ...preview(draft), excluded });
  }));

  async function owned(req, res, owner) {
    const id = req.params.id;
    const row = preferenceId(id) ? await campaign.findOne({ _id: id, owner }).lean() : null;
    if (!row) error(res, 404, "Seguimiento no encontrado.");
    return row;
  }

  app.get(api, authenticated(async (req, res, owner) => {
    const rows = await campaign.find({ owner }).select("status subject nextAt interval purpose reviewReason").sort({ createdAt: -1 }).limit(100).lean();
    res.json({ followups: rows.map(({ _id, ...row }) => ({ id: _id, ...row })) });
  }));
  app.get(api + "/:id", authenticated(async (req, res, owner) => {
    const row = await owned(req, res, owner);
    if (!row) return;
    const attempts = await receipt.find({ campaignId: row._id }).select("occurrence leadId state").sort({ occurrence: -1 }).limit(100).lean();
    res.json({ ...preview(row), attempts });
  }));
  app.get(api + "/:id/flyer", authenticated(async (req, res, owner) => {
    const row = await owned(req, res, owner);
    if (!row) return;
    if (!row.flyer) return res.sendStatus(404);
    res.type("jpeg").send(Buffer.from(row.flyer, "base64"));
  }));

  app.post(api + "/:id/approve", authenticated(async (req, res, owner) => {
    const row = await owned(req, res, owner);
    if (!row) return;
    if (!enabled()) return error(res, 503, "Falta conectar correo oficial o configurar el domicilio postal de la empresa.");
    if (testOnly && row.purpose !== "internal_test") return error(res, 409, "Solo están habilitadas las pruebas internas.");
    if (preview({ ...row, status: "draft" }).confirm.draftHash !== req.body?.draftHash) return error(res, 409, "Vuelve a mostrar el borrador antes de aprobarlo.");
    if (row.status === "scheduled") return res.json(preview(row));
    if (!["draft", "paused"].includes(row.status)) return error(res, 409, "Ese seguimiento no puede volver a programarse.");
    if (row.nextAt <= now()) return error(res, 409, "La fecha pasó. Prepara un borrador para una fecha nueva.");
    const updated = await campaign.findOneAndUpdate({ _id: row._id, owner, status: row.status },
      { $set: { status: "scheduled" } }, { new: true }).lean();
    if (!updated) return error(res, 409, "El estado cambió. Vuelve a consultar.");
    res.json(preview(updated));
  }));

  for (const [action, states, status] of [
    ["pause", ["scheduled"], "paused"], ["cancel", ["draft", "scheduled", "paused", "review"], "cancelled"],
  ]) {
    app.post(api + "/:id/" + action, authenticated(async (req, res, owner) => {
      const row = await owned(req, res, owner);
      if (!row) return;
      if (row.status === status) return res.json(preview(row));
      const updated = await campaign.findOneAndUpdate({ _id: row._id, owner, status: { $in: states } },
        { $set: { status } }, { new: true }).lean();
      if (!updated) return error(res, 409, "El estado cambió. Vuelve a consultar.");
      res.json(preview(updated));
    }));
  }

  app.get(optOutPath + ":token", (req, res) => {
    res.set({ "Cache-Control": "no-store", "Referrer-Policy": "no-referrer" });
    if (!preferenceId(req.params.token)) return res.sendStatus(404);
    res.type("html").send('<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Email preferences</title><main><h1>Chicago Metal Works &amp; Fencing</h1><form method="post"><button>Unsubscribe from follow-up emails</button></form></main></html>');
  });
  app.post(optOutPath + ":token", async (req, res) => {
    res.set({ "Cache-Control": "no-store", "Referrer-Policy": "no-referrer" });
    if (!preferenceId(req.params.token)) return res.sendStatus(404);
    try {
      const result = await preferences.updateOne({ token: req.params.token }, { $set: { optedOutAt: now() } });
      if (!result.matchedCount) return res.sendStatus(404);
      res.type("html").send('<!doctype html><html lang="en"><meta charset="utf-8"><title>Unsubscribed</title><p>You are unsubscribed from Chicago Metal Works &amp; Fencing follow-up emails.</p></html>');
    } catch { res.status(503).send("Please try again."); }
  });

  const callMail = (path, body) => fetchImpl("https://api.mail.hostinger.com/api/v1" + path, {
    method: body ? "POST" : "GET", redirect: "error", signal: AbortSignal.timeout(12000),
    headers: { Authorization: "Bearer " + token, ...(body && { "Content-Type": "application/json" }) },
    body: body ? JSON.stringify(body) : undefined,
  });
  let mailbox;
  async function resolveMailbox() {
    const response = await callMail("/me");
    if (!response.ok) return null;
    const result = await response.json();
    return result?.data?.mailboxes?.find(item => emailOf(item.address) === CHICAGO_DOCUMENT_EMAIL &&
      /^[A-Za-z0-9_-]{8,100}$/.test(item.resourceId))?.resourceId || null;
  }

  async function deliver(row, recipient) {
    const id = digest(row._id + ":" + row.nextAt.toISOString() + ":" + recipient.email);
    const previous = await receipt.findById(id).lean();
    if (previous) {
      if (previous.state === "sending" && now() - previous.startedAt > 120000) {
        await receipt.updateOne({ _id: id, state: "sending" }, { $set: { state: "uncertain" } });
        return "uncertain";
      }
      return previous.state;
    }
    const isTest = row.purpose === "internal_test";
    const lead = isTest ? null : await leads.findById(recipient.leadId).lean();
    const entry = isTest ? internal : emailAudienceEntry(lead, row.purpose, isCold, normalizeStatus);
    const pref = await preferences.findOneAndUpdate({ _id: digest(isTest ? "internal:" + recipient.email : recipient.email) },
      { $setOnInsert: { token: randomBytes(32).toString("hex") } }, { upsert: true, new: true }).lean();
    const skip = !entry || entry.email !== recipient.email || (!isTest && pref.optedOutAt) ||
      (row.purpose === "past_client" && normalizeStatus(lead.status) !== "won") ||
      (row.purpose === "estimate_followup" && entry.lastInboundAt > (recipient.lastInboundAt || ""));
    if (!await campaign.exists({ _id: row._id, status: "scheduled", nextAt: row.nextAt })) return "stopped";
    try {
      await receipt.create({ _id: id, campaignId: row._id, occurrence: row.nextAt, leadId: recipient.leadId,
        state: skip ? "skipped" : "sending", startedAt: now(), subject: row.subject, logged: isTest || !!skip });
    } catch (err) {
      if (err?.code === 11000) return "sending";
      throw err;
    }
    if (skip) return "skipped";
    let state = "uncertain";
    try {
      const url = METALWORKS_CRM_ORIGIN + optOutPath + pref.token;
      const text = row.message + "\n\nChicago Metal Works & Fencing\n" + address + "\nUnsubscribe: " + url;
      const response = await callMail("/mailboxes/" + encodeURIComponent(mailbox) + "/send", {
        to: [isTest ? CHICAGO_DOCUMENT_EMAIL : recipient.email], displayName: "Chicago Metal Works & Fencing", subject: row.subject, text,
        html: '<p>' + escaped(row.message).replace(/\n/g, "<br>") + '</p><p>Chicago Metal Works &amp; Fencing<br>' +
          escaped(address) + '<br><a href="' + url + '">Unsubscribe from follow-up emails</a></p>',
        ...(row.flyer && { attachments: [{ filename: "Chicago-Metal-Works.jpg",
          contentType: "image/jpeg", encoding: "base64", content: row.flyer }] }),
      });
      if (response.status === 204) state = "accepted";
      else if (response.status >= 400 && response.status < 500) state = "rejected";
      await response.body?.cancel().catch(() => {});
    } catch { /* A timeout can occur after acceptance. Never repeat that attempt automatically. */ }
    await receipt.updateOne({ _id: id, state: "sending" }, { $set: { state } });
    return state;
  }

  let busy = false;
  async function tick() {
    if (busy || !enabled() || mongoose.connection?.readyState !== 1) return;
    busy = true;
    try {
      const pendingLog = await receipt.find({ state: "accepted", logged: false }).sort({ startedAt: 1 }).limit(100).lean();
      for (const item of pendingLog) {
        await appendActivity({
          leadId: item.leadId, externalEventKey: "scheduled-email:" + item._id, activityType: "scheduled_email",
          title: "Correo de seguimiento enviado", body: item.subject,
        });
        await receipt.updateOne({ _id: item._id }, { $set: { logged: true } });
      }

      const due = await campaign.find({ status: "scheduled", nextAt: { $lte: now() }, ...(testOnly && { purpose: "internal_test" }) }).sort({ nextAt: 1 }).limit(3).lean();
      if (!due.length) return;
      mailbox ||= await resolveMailbox();
      if (!mailbox) return;
      for (const row of due) {
        const match = { _id: row._id, status: "scheduled", nextAt: row.nextAt };
        if (!getAllowedEmails().map(emailOf).includes(row.owner)) {
          await campaign.updateOne(match, { $set: { status: "cancelled" } });
          continue;
        }
        let incomplete = false;
        for (const recipient of row.recipients) {
          const state = await deliver(row, recipient);
          if (["sending", "stopped"].includes(state)) { incomplete = true; break; }
          if (["uncertain", "rejected"].includes(state)) {
            await campaign.updateOne(match, { $set: { status: "review", reviewReason: state } });
            incomplete = true;
            break;
          }
        }
        if (!incomplete) {
          const nextAt = nextEmailFollowup(row.anchor, now(), row.interval, parseLocal);
          await campaign.updateOne(match, { $set: nextAt ? { nextAt } : { status: "completed", completedAt: now() } });
        }
      }
    } catch { console.warn("[Metal Works] Error al procesar seguimientos de correo."); }
    finally { busy = false; }
  }

  if (enabled() && env.NODE_ENV !== "test") setInterval(tick, 30_000).unref();
  return { tick };
}
