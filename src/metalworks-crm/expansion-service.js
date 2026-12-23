import { createHash, randomUUID } from "node:crypto";
import {
  archivedExpansionLeadFilter, closeExpansionBatch, expansionCompany,
  EXPANSION_CITIES, EXPANSION_DEFAULT_INTERVAL, EXPANSION_MAX_BATCH_SIZE, EXPANSION_MIN_INTERVAL,
  EXPANSION_STATUSES, EXPANSION_TEMPERATURES, pauseExpansionBatch,
} from "./expansion-model.js";
import { campaignEmail, readCampaignMailEvent, validCampaignEmail } from "./expansion-mail.js";

const clockId = "outreach";
const expiry = 2 * 60_000;
const zone = "America/Chicago";
const titles = {
  imported: "Importado desde Leads archivados", scheduled: "Correo programado", sent: "Correo enviado",
  accepted: "Correo aceptado por el proveedor", bounced: "Correo rebotado", replied: "Respondió a la campaña",
  pending: "Envío pendiente", converted: "Convertido a lead caliente", skipped: "Envío omitido",
  review: "Envío por verificar", note: "Nota de campaña", created: "Contacto creado en campaña",
  updated: "Contacto editado en campaña",
};
const objectId = value => typeof value === "string" && /^[a-f0-9]{24}$/i.test(value);
const text = (value, max) => typeof value === "string" ? value.trim().slice(0, max) : "";
const sameId = (a, b) => a != null && b != null && String(a) === String(b);
const cityOf = value => check(EXPANSION_CITIES.includes(value), 400, "Elige una ciudad válida.") && value;
const check = (condition, statusCode, message) => {
  if (!condition) throw Object.assign(Error(message), { statusCode });
  return condition;
};

function contactFields(input, current = {}) {
  const data = {
    city: cityOf(input.city ?? current.city),
    company: text(input.company ?? current.company, 180),
    email: campaignEmail(input.email ?? current.email),
    phone: text(input.phone ?? current.phone, 40),
    website: text(input.website ?? current.website, 400),
    type: text(input.type ?? current.type, 100),
    temperature: input.temperature ?? current.temperature ?? "cold",
    notes: text(input.notes ?? current.notes, 8000),
    campaign: text(input.campaign ?? current.campaign, 120),
  };
  check(data.company && EXPANSION_TEMPERATURES.includes(data.temperature) &&
    (!data.email || validCampaignEmail(data.email)), 400, "Revisa la compañía, el correo y la temperatura.");
  if (data.website) {
    try {
      const url = new URL(/^[a-z][\w+.-]*:/i.test(data.website) ? data.website : "https://" + data.website);
      if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) throw Error();
      data.website = url.href;
    } catch { check(false, 400, "Escribe un sitio web con una dirección HTTP o HTTPS."); }
  }
  return data;
}

export function createExpansionService({
  mongo, campaigns, contacts, batches, events, state, leads, activity, mail, normalizePhone,
  getAllowedEmails, parseLocal, now = () => new Date(),
}) {
  const transaction = callback => mongo.transaction(callback);
  const readContact = async (id, session) => {
    check(objectId(id), 400, "Contacto inválido.");
    const contact = await contacts.findById(id, null, { session });
    check(contact, 404, "No encontré el contacto.");
    return contact;
  };
  const readBatch = async (id, session) => {
    check(objectId(id), 400, "Lote inválido.");
    const batch = await batches.findById(id, null, { session });
    check(batch, 404, "No encontré el lote.");
    return batch;
  };

  async function createCampaign(input, actor) {
    const city = cityOf(input.city);
    const name = text(input.name, 121).replace(/\s+/g, " ");
    const subject = text(input.subject, 141);
    const message = text(input.message, 12001);
    check(name && name.length <= 120 && subject.length <= 140 && !/[\r\n]/.test(subject) &&
      message.length <= 12000, 400, "Revisa el nombre, el asunto y el mensaje de la campaña.");
    const key = JSON.stringify([city, name.normalize("NFKC").toLowerCase()]);
    const _id = createHash("sha256").update(key).digest("hex").slice(0, 24);
    try {
      return await campaigns.create({ _id, city, name, subject, message, createdBy: actor });
    } catch (error) {
      if (error.code === 11000) check(false, 409, "Ya existe una campaña con ese nombre en esta ciudad.");
      throw error;
    }
  }

  async function assignCampaign(data, input, contact, session) {
    const id = input.campaignId === undefined ? contact?.campaignId : input.campaignId;
    if (!id) {
      if (input.campaignId === "" || input.campaignId === null) data.campaignId = null;
      return;
    }
    check(objectId(String(id)), 400, "Campaña inválida.");
    const campaign = await campaigns.findOne({ _id: id, city: data.city }, null, { session }).select("name").lean();
    check(campaign, 400, "Elige una campaña de la ciudad del contacto.");
    data.campaignId = campaign._id;
  }

  function leadActivity(leadId, record) {
    return {
      leadId, externalEventKey: "expansion:" + record._id, activityType: "campaign_" + record.kind,
      title: titles[record.kind], body: [record.note, record.message].filter(Boolean).join("\n\n"),
      meta: { campaignContactId: String(record.contactId), ...(record.actor && { campaignActor: record.actor }) },
      createdAt: record.at,
    };
  }

  async function log(contact, kind, note, session, key = randomUUID(), batchId = contact.batchId, extra = {}) {
    const record = { _id: key, contactId: contact._id, batchId, kind, note, at: now(), ...extra };
    const created = await events.updateOne({ _id: key }, { $setOnInsert: record }, { upsert: true, session });
    if (created.upsertedCount && contact.hotLeadId) await activity.create([leadActivity(contact.hotLeadId, record)], { session });
  }

  async function pause(batch, reason, session) {
    const queued = pauseExpansionBatch(batch, reason);
    if (queued.length && !batch.replySource) await contacts.updateMany({ _id: { $in: queued }, queuedBatchId: batch._id },
      { $set: { deliveryStatus: "pending" } }, { session });
  }

  async function releaseRecipient(contact, reason, session) {
    if (!contact.queuedBatchId) return;
    const batch = await batches.findById(contact.queuedBatchId, null, { session });
    const recipient = batch?.recipients.find(item => sameId(item.contactId, contact._id));
    check(recipient?.state !== "sending", 409, "El correo ya se está enviando. Vuelve a revisar en un momento.");
    if (recipient && ["pending", "scheduled"].includes(recipient.state)) {
      recipient.state = "skipped";
      recipient.reason = reason;
      if (!batch.recipients.some(item => ["pending", "scheduled", "sending"].includes(item.state))) {
        batch.status = "completed";
        batch.nextAt = null;
        batch.revision = null;
        batch.requestedAt = null;
      } else if (batch.revision) {
        batch.revision = randomUUID();
      }
      await batch.save({ session });
    }
    contact.queuedBatchId = null;
  }

  async function importArchived(actor) {
    const pending = await leads.find(archivedExpansionLeadFilter).select("_id").sort({ _id: 1 }).limit(25).lean();
    let imported = 0;
    for (const { _id } of pending) {
      imported += await transaction(async session => {
        const lead = await leads.findOne({ ...archivedExpansionLeadFilter, _id }, null, { session }).lean();
        if (!lead) return 0;
        const ident = expansionCompany(lead.fullName);
        if (!ident) return 0;
        const last = await activity.findOne({ leadId: _id, activityType: "scheduled_email" }, null, { session })
          .sort({ createdAt: -1 }).lean();
        const email = campaignEmail(lead.email);
        const [contact] = await contacts.create([{
          ...ident, originalLeadId: _id, email: validCampaignEmail(email) ? email : "",
          phone: lead.phoneDisplay || lead.phone, type: lead.projectType,
          website: lead.website || lead.websiteUrl || "", archivedAt: now(),
          notes: [lead.privateNotes, lead.qualificationNotes, lead.details].filter(Boolean).join("\n\n"),
          ...(last && { deliveryStatus: "accepted", lastSentAt: last.createdAt, acceptedAt: last.createdAt }),
        }], { session });
        await leads.updateOne({ _id }, { $set: { campaignDetachedAt: now() } }, { session });
        await log(contact, "imported", lead.fullName, session, "import:" + _id, null, { actor });
        return 1;
      });
    }
    return { imported, remaining: await leads.countDocuments(archivedExpansionLeadFilter) };
  }

  async function dashboard(query) {
    const city = cityOf(query.city || EXPANSION_CITIES[0]);
    const pageSize = 60;
    const page = Number(query.page || 1);
    check(Number.isSafeInteger(page) && page > 0 && page <= 10000, 400, "Página inválida.");
    const filter = { city, convertedAt: null };
    if (query.campaignId) {
      check(objectId(query.campaignId), 400, "Campaña inválida.");
      filter.campaignId = query.campaignId;
    }
    if (query.temperature) {
      check(EXPANSION_TEMPERATURES.includes(query.temperature), 400, "Temperatura inválida.");
      filter.temperature = query.temperature;
    }
    if (query.status) {
      check(EXPANSION_STATUSES.includes(query.status), 400, "Estado inválido.");
      filter.deliveryStatus = query.status;
    }
    const counter = field => ({ $sum: { $cond: [{ $ne: [{ $ifNull: ["$" + field, null] }, null] }, 1, 0] } });
    const [items, total, stats, lots, mailState, importable, approvals, campaignList, activeCampaign] = await Promise.all([
      contacts.find(filter).select("-notes").sort({ updatedAt: -1, _id: -1 }).skip((page - 1) * pageSize).limit(pageSize).lean(),
      contacts.countDocuments(filter),
      contacts.aggregate([{ $group: {
        _id: "$city", total: { $sum: 1 }, sent: counter("lastSentAt"), accepted: counter("acceptedAt"),
        bounced: counter("bouncedAt"), replies: counter("repliedAt"), converted: counter("convertedAt"),
      } }]),
      batches.find({ city }).sort({ updatedAt: -1 }).limit(30)
        .select("-message -replySource.messageId -replySource.email -idempotencyScope").lean(),
      state.findById(clockId).select("inboxCheckedAt inboxError").lean(),
      leads.countDocuments(archivedExpansionLeadFilter),
      batches.aggregate([{ $match: { status: { $in: ["draft", "paused"] }, revision: { $type: "string" } } },
        { $group: { _id: "$city", count: { $sum: 1 } } }]),
      campaigns.find().select("name city").sort({ name: 1, _id: 1 }).lean(),
      filter.campaignId ? campaigns.findOne({ _id: filter.campaignId, city }).select("name subject message").lean() : null,
    ]);
    check(!filter.campaignId || activeCampaign, 404, "No encontré esa campaña en esta ciudad.");
    return {
      city, items, total, page, pageSize, batches: lots, campaigns: campaignList, importable, mailEnabled: mail.enabled, mailState,
      campaign: activeCampaign,
      cities: EXPANSION_CITIES.map(name => ({
        city: name, total: 0, sent: 0, accepted: 0, bounced: 0, replies: 0, converted: 0,
        approvalCount: approvals.find(item => item._id === name)?.count || 0,
        ...stats.find(item => item._id === name),
      })),
    };
  }

  async function detail(id) {
    const contact = await readContact(id);
    const [campaignEvents, priorActivity, original] = await Promise.all([
      events.find({ contactId: contact._id }).sort({ at: -1, _id: -1 }).limit(100).lean(),
      contact.originalLeadId ? activity.find({ leadId: contact.originalLeadId }).select("activityType title body createdAt")
        .sort({ createdAt: -1 }).limit(80).lean() : [],
      contact.originalLeadId ? leads.findById(contact.originalLeadId).select("conversationHistory").lean() : null,
    ]);
    return { contact, campaignEvents, priorActivity, conversation: original?.conversationHistory?.slice(-80) || [] };
  }

  async function saveContact(id, input, actor) {
    return transaction(async session => {
      if (!id) {
        const data = contactFields(input);
        await assignCampaign(data, input, null, session);
        const [contact] = await contacts.create([
          { ...data, ...(input.archived === true && { archivedAt: now() }) },
        ], { session });
        await log(contact, "created", contact.company, session, undefined, null, { actor });
        return contact;
      }
      const contact = await readContact(id, session);
      check(!contact.convertedAt, 409, "Este contacto ya está en Leads.");
      const data = contactFields(input, contact);
      await assignCampaign(data, input, contact, session);
      check(!contact.queuedBatchId || data.email === contact.email && data.city === contact.city,
        409, "Retira el contacto del lote antes de cambiar su ciudad o correo.");
      if (data.email !== contact.email && contact.deliveryStatus === "bounced") contact.deliveryStatus = "pending";
      contact.set(data);
      if (typeof input.archived === "boolean") contact.archivedAt = input.archived ? contact.archivedAt || now() : null;
      if (contact.isModified()) await log(contact, "updated", contact.company, session, undefined, undefined, { actor });
      return contact.save({ session });
    });
  }

  async function addNote(id, input, actor) {
    const note = text(input.note, 8000);
    check(note, 400, "Escribe una nota.");
    return transaction(async session => {
      const contact = await readContact(id, session);
      // Serialize with conversion so the note also reaches the Lead if one was created.
      await contacts.updateOne({ _id: contact._id }, { $inc: { __v: 1 } }, { session });
      await log(contact, "note", note, session, undefined, undefined, { actor });
      return { contactId: String(contact._id) };
    });
  }

  function future(value) {
    check(typeof value === "string" &&
      /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:\d{2})$/.test(value),
    400, "Selecciona una fecha y hora válidas.");
    const date = parseLocal(value, zone);
    check(date && date > now(), 400, "La fecha debe ser futura.");
    return date;
  }

  function batchPlan(input) {
    const city = cityOf(input.city);
    const ids = Array.isArray(input.contactIds) && input.contactIds.length <= EXPANSION_MAX_BATCH_SIZE ?
      [...new Set(input.contactIds.map(String))] : [];
    const campaign = text(input.campaign, 120);
    const subject = text(input.subject, 140);
    const message = text(input.message, 12_000);
    const intervalMinutes = input.intervalMinutes ?? EXPANSION_DEFAULT_INTERVAL;
    check(ids.length && ids.every(objectId), 400, "Selecciona de uno a cinco contactos.");
    check(campaign && subject && !/[\r\n]/.test(subject) && message &&
      Number.isInteger(intervalMinutes) && intervalMinutes >= EXPANSION_MIN_INTERVAL && intervalMinutes <= 1440,
    400, "Revisa el asunto, el mensaje y el intervalo mínimo de 5 minutos.");
    return { ids, city, campaign, subject, message, intervalMinutes, requestedAt: future(input.sendAt) };
  }

  function canQueue(row, replySource) {
    return validCampaignEmail(row.email || "") && !row.queuedBatchId && row.blockedEmail !== row.email &&
      !row.needsReview && (replySource ? row.email === replySource.email && Boolean(row.repliedAt) :
        !row.convertedAt && !["bounced", "replied"].includes(row.deliveryStatus));
  }

  async function batchContacts(ids, city, replySource, session) {
    const rows = await contacts.find({ _id: { $in: ids }, city }, null, { session });
    check(rows.length === ids.length && rows.every(row => canQueue(row, replySource)) &&
      new Set(rows.map(row => row.email)).size === rows.length,
    409, "La selección tiene correos inválidos, duplicados, bloqueados, respuestas o contactos de otro lote.");
    return ids.map(id => rows.find(row => sameId(row._id, id)));
  }

  function recipientsFor(rows, state) {
    return rows.map(row => ({ contactId: row._id, email: row.email, state }));
  }

  async function startBatch(batch, rows, when, approver, session) {
    check(mail.enabled, 503, "El buzón oficial de campañas aún no está habilitado.");
    check(when > now(), 409, "La hora propuesta pasó. Pide una fecha nueva antes de aprobar.");
    batch.set({ status: "scheduled", nextAt: when, approvedBy: approver, approvedAt: now(), revision: null,
      recipients: recipientsFor(rows, "scheduled") });
    await batch.save({ session });
    const patch = { campaign: batch.campaign, batchId: batch._id, queuedBatchId: batch._id };
    if (!batch.replySource) patch.deliveryStatus = "scheduled";
    await contacts.updateMany({ _id: { $in: rows.map(row => row._id) } }, { $set: patch }, { session });
    for (const row of rows) await log(row, "scheduled", batch.subject, session, undefined, batch._id,
      { actor: batch.preparedBy || approver });
    return batch;
  }

  async function schedule(input, owner) {
    const { ids, ...plan } = batchPlan(input);
    return transaction(async session => {
      const rows = await batchContacts(ids, plan.city, null, session);
      return startBatch(new batches({ ...plan, owner }), rows, plan.requestedAt, owner, session);
    });
  }

  async function storeDraft(fields, identity, idempotencyScope) {
    const { ids, ...plan } = fields;
    const existing = () => batches.findOne({ idempotencyScope });
    // The caller scopes the key to the authenticated agent and operation.
    if (idempotencyScope) {
      const prior = await existing();
      if (prior) return prior;
    }
    try {
      return await transaction(async session => {
        const rows = await batchContacts(ids, plan.city, plan.replySource, session);
        const [batch] = await batches.create([{
          ...plan, ...identity, status: "draft", revision: randomUUID(), recipients: recipientsFor(rows, "draft"),
          ...(idempotencyScope && { idempotencyScope }),
        }], { session });
        return batch;
      });
    } catch (error) {
      if (idempotencyScope && error.code === 11000) {
        const prior = await existing();
        if (prior) return prior;
      }
      throw error;
    }
  }

  const draftBatch = (input, identity, scope) => storeDraft(batchPlan(input), identity, scope);

  async function draftReply(id, input, identity, scope) {
    const contact = await readContact(id);
    const eventId = text(input.replyEventId, 800);
    const event = await events.findOne({ _id: eventId, contactId: contact._id, kind: "replied" }).lean();
    check(event?.replySource?.uid, 409, "Elige una respuesta recibida en el buzón y vinculada a esta ficha.");
    const subject = (event.note || "").replace(/\s*\[CMW-[a-f0-9]{24}\]/ig, "").replace(/[\r\n]+/g, " ").trim();
    const plan = batchPlan({ ...input, contactIds: [id], city: contact.city, campaign: contact.campaign || "Respuesta de campaña",
      subject: /^re:/i.test(subject) ? subject : "Re: " + (subject || "Chicago Metal Works") });
    return storeDraft({ ...plan, replySource: event.replySource }, identity, scope);
  }

  async function editDraft(id, input, actor) {
    return transaction(async session => {
      const batch = await readBatch(id, session);
      check(batch.status === "draft" && input.revision === batch.revision, 409,
        "El borrador cambió. Consulta su última versión antes de editarlo.");
      const original = { city: batch.city, campaign: batch.campaign, subject: batch.subject,
        contactIds: batch.recipients.map(row => String(row.contactId)), message: batch.message,
        sendAt: batch.requestedAt.toISOString().replace(/\.\d{3}Z$/, "Z"), intervalMinutes: batch.intervalMinutes };
      const update = batch.replySource ? { message: input.message ?? original.message, sendAt: input.sendAt ?? original.sendAt } : input;
      const { ids, ...plan } = batchPlan({ ...original, ...update });
      const rows = await batchContacts(ids, plan.city, batch.replySource, session);
      batch.set({ ...plan, preparedBy: actor, revision: randomUUID(), recipients: recipientsFor(rows, "draft") });
      return batch.save({ session });
    });
  }

  async function resumeBatch(batch, date, approver, session) {
    check(mail.enabled, 503, "El buzón oficial de campañas aún no está habilitado.");
    check(date > now(), 409, "La hora propuesta pasó. Pide una fecha nueva antes de aprobar.");
    const pending = batch.recipients.filter(row => row.state === "pending");
    check(pending.length && !batch.recipients.some(row => row.state === "sending"), 409,
      "Este lote no tiene pendientes disponibles para reprogramar.");
    for (const row of pending) row.state = "scheduled";
    batch.set({ status: "scheduled", nextAt: date, pauseReason: "", requestedAt: null, revision: null,
      approvedBy: approver, approvedAt: now() });
    if (!batch.replySource) await contacts.updateMany({
      _id: { $in: pending.map(row => row.contactId) }, queuedBatchId: batch._id,
    }, { $set: { deliveryStatus: "scheduled" } }, { session });
  }

  async function approveBatch(id, revision, approver) {
    return transaction(async session => {
      const batch = await readBatch(id, session);
      check(revision && batch.revision === revision && batch.requestedAt, 409, "El lote cambió. Revisa la versión actual.");
      if (batch.status === "draft") {
        const rows = await batchContacts(batch.recipients.map(row => String(row.contactId)), batch.city, batch.replySource, session);
        check(rows.every((row, i) => row.email === batch.recipients[i].email), 409,
          "Cambió un destinatario. Pide que actualicen el borrador.");
        return startBatch(batch, rows, batch.requestedAt, approver, session);
      }
      check(batch.status === "paused", 409, "El lote no necesita aprobación.");
      await resumeBatch(batch, batch.requestedAt, approver, session);
      return batch.save({ session });
    });
  }

  async function batchAction(id, input, actor) {
    return transaction(async session => {
      const batch = await readBatch(id, session);
      if (input.action === "pause" && batch.status === "scheduled") {
        batch.requestedAt = null;
        batch.revision = null;
        await pause(batch, actor ? `Pausado por ${actor}.` : "Pausado en el CRM.", session);
      } else if (input.action === "resume" && batch.status === "paused") {
        await resumeBatch(batch, future(input.sendAt), actor, session);
      } else if (input.action === "request_resume" && batch.status === "paused") {
        check(batch.recipients.some(row => row.state === "pending"), 409, "El lote no tiene destinatarios pendientes.");
        batch.set({ requestedAt: future(input.sendAt), revision: randomUUID(), preparedBy: actor });
      } else if (input.action === "cancel" && ["draft", "paused", "scheduled"].includes(batch.status)) {
        check(!batch.recipients.some(row => row.state === "sending"), 409, "Hay un envío en curso.");
        const remaining = batch.recipients.filter(row => ["draft", "pending", "scheduled"].includes(row.state));
        for (const row of remaining) row.state = "skipped";
        const filter = { _id: { $in: remaining.map(row => row.contactId) }, queuedBatchId: batch._id };
        const patch = { queuedBatchId: null, ...(!batch.replySource && { deliveryStatus: "pending" }) };
        await contacts.updateMany(filter, { $set: patch }, { session });
        batch.set({ status: "cancelled", nextAt: null, requestedAt: null, revision: null, pauseReason: "" });
      } else {
        check(false, 409, "Ese lote no admite la acción indicada.");
      }
      return batch.save({ session });
    });
  }

  async function recordOutcome(contact, kind, note, session, batch, recipient, key, extra) {
    const at = now();
    const current = !batch || sameId(contact.batchId, batch._id);
    if (["accepted", "sent"].includes(kind)) {
      if (current && (kind === "sent" || !contact.lastSentAt || recipient && !recipient.sentAt)) contact.lastSentAt = at;
      if (kind === "accepted") contact.acceptedAt = at;
    } else if (kind === "bounced") {
      contact.bouncedAt = at;
      contact.blockedEmail = recipient?.email || contact.email;
    } else if (kind === "replied") {
      contact.repliedAt = at;
      contact.temperature = "hot";
    }
    if (current) {
      contact.deliveryStatus = batch?.replySource && kind !== "bounced" ? "replied" :
        ["review", "skipped"].includes(kind) ? "pending" : kind;
      contact.needsReview = kind === "review";
    }
    if (recipient) {
      recipient.state = kind;
      recipient.reason = note;
      if (kind === "accepted" || kind === "sent") recipient.sentAt ||= at;
      if (["accepted", "bounced", "replied"].includes(kind)) recipient[kind + "At"] = at;
    }
    if (batch && sameId(contact.queuedBatchId, batch._id)) contact.queuedBatchId = null;
    await contact.save({ session });
    await log(contact, kind, note, session, key, batch?._id, extra);
    if (batch && ["bounced", "review"].includes(kind)) {
      await pause(batch, note, session);
    } else if (batch) {
      closeExpansionBatch(batch);
    }
    if (batch) await batch.save({ session });
  }

  async function manualOutcome(id, input, actor) {
    const status = input.status;
    const note = text(input.note, 1000);
    check(["pending", "sent", "accepted", "bounced", "replied"].includes(status) && note, 400, "Indica el estado y un detalle.");
    return transaction(async session => {
      const contact = await readContact(id, session);
      const batch = contact.batchId && await batches.findById(contact.batchId, null, { session });
      const row = batch?.recipients.find(item => sameId(item.contactId, contact._id));
      check(row?.state !== "sending", 409, "Hay un envío en curso. Vuelve a revisar en un momento.");
      if (status === "pending") {
        await releaseRecipient(contact, note, session);
        await recordOutcome(contact, status, note, session, null, null, undefined, { actor });
      } else {
        await recordOutcome(contact, status, note, session, batch, row, undefined, { actor });
      }
      return contact;
    });
  }

  async function convert(id, input, actor) {
    return transaction(async session => {
      const contact = await readContact(id, session);
      if (contact.hotLeadId) return { leadId: String(contact.hotLeadId) };
      const reason = text(input?.reason, 1000);
      check(contact.repliedAt || reason, 409, "Registra la respuesta o indica qué trabajo solicitó.");
      const queued = contact.queuedBatchId && await batches.findById(contact.queuedBatchId, "replySource", { session });
      if (!queued?.replySource) await releaseRecipient(contact, "El contacto pasó a Leads.", session);
      const tag = [contact.city, contact.campaign, contact.website].filter(Boolean).join(" · ");
      const fields = {
        fullName: contact.company, email: contact.email, phone: normalizePhone(contact.phone),
        phoneDisplay: contact.phone, city: contact.city === "Chicago-Daniel" ? "Chicago" : contact.city, projectType: contact.type,
        status: "contacted", qualificationTier: "hot", campaignDetachedAt: null, campaignConvertedAt: now(),
        lastContactAt: contact.repliedAt || now(), updatedAt: now(),
      };
      let leadId = contact.originalLeadId;
      if (leadId) {
        const updated = await leads.updateOne({ _id: leadId }, { $set: fields }, { session });
        check(updated.matchedCount, 409, "No encontré la ficha histórica de origen.");
      } else {
        const [newLead] = await leads.create([{
          ...fields, sourceType: "campaign_expansion", details: contact.notes, createdAt: now(),
        }], { session });
        leadId = newLead._id;
      }
      const history = await events.find({ contactId: contact._id }, null, { session }).sort({ at: 1 }).lean();
      if (history.length) await activity.insertMany(history.map(record => leadActivity(leadId, record)), { session });
      contact.hotLeadId = leadId;
      contact.convertedAt = now();
      contact.temperature = "hot";
      await contact.save({ session });
      await log(contact, "converted", [tag, reason, contact.notes].filter(Boolean).join("\n").slice(0, 6000), session, undefined, undefined, { actor });
      return { leadId: String(leadId) };
    });
  }

  async function receive(event, mailKey, subject, inbound) {
    return transaction(async session => {
      const identifier = event.attemptId;
      const query = identifier ? { "recipients._id": identifier } : {
        recipients: { $elemMatch: { email: { $in: event.emails }, state: { $in: ["sending", "accepted", "sent", "review"] },
          attemptedAt: { $gte: new Date(+now() - 30 * 86_400_000) } } },
      };
      const candidates = await batches.find(query, null, { session }).limit(2);
      if (candidates.length !== 1) return;
      const [batch] = candidates;
      const attempts = batch.recipients.filter(row => (!identifier || sameId(row._id, identifier)) &&
        event.emails.includes(row.email) && ["sending", "accepted", "sent", "review", "replied"].includes(row.state));
      if (attempts.length !== 1) return;
      const [recipient] = attempts;
      // A retry of an already recorded mailbox message must not reorder the timeline.
      const key = mailKey + ":" + recipient._id;
      if (await events.exists({ _id: key }).session(session)) return;
      const contact = await contacts.findById(recipient.contactId, null, { session });
      if (contact) await recordOutcome(contact, event.kind, text(subject, 240) || titles[event.kind],
        session, batch, recipient, key, inbound);
    });
  }

  async function scanInbox(current) {
    const oldUid = current.lastUid;
    const { path, messages } = await mail.inbox(oldUid);
    let lastUid = oldUid ?? 0;
    for (const message of messages.sort((a, b) => Number(a.uid) - Number(b.uid))) {
      const uid = Number(message.uid);
      if (!Number.isSafeInteger(uid) || uid <= lastUid) continue;
      const subject = text(message.subject, 500);
      const sender = campaignEmail(message.from?.address);
      if (oldUid != null && (/\[CMW-[a-f0-9]{24}\]/i.test(subject) ||
        /^(mailer-daemon|postmaster)@/.test(sender) || /undeliver|delivery status|mail delivery fail/i.test(subject))) {
        const event = readCampaignMailEvent(message, await mail.source(path, uid));
        if (event) {
          const messageId = text(message.messageId, 500);
          const inbound = event.kind === "replied" && messageId ? {
            message: text(await mail.messageText?.(path, uid).catch(() => ""), 8000),
            replySource: { uid, messageId, email: sender },
          } : undefined;
          await receive(event, "hostinger:" + (messageId || uid), subject, inbound);
        }
      }
      lastUid = uid;
    }
    await state.updateOne({ _id: clockId }, { $max: { lastUid }, $set: { inboxCheckedAt: now(), inboxError: "" } });
    return messages.length < 50;
  }

  async function recover() {
    const due = new Date(+now() - expiry);
    const stuck = await batches.findOne({ recipients: { $elemMatch: { state: "sending", attemptedAt: { $lte: due } } } })
      .select("_id").lean();
    if (!stuck) return;
    await transaction(async session => {
      const batch = await batches.findById(stuck._id, null, { session });
      const row = batch?.recipients.find(item => item.state === "sending" && item.attemptedAt <= due);
      if (!row) return;
      const contact = await contacts.findById(row.contactId, null, { session });
      if (contact) await recordOutcome(contact, "review", "El envío quedó sin confirmación. Revisa el buzón antes de continuar.",
        session, batch, row, "timeout:" + row._id);
    });
  }

  async function claim() {
    return transaction(async session => {
      const time = now();
      const clock = await state.findById(clockId, null, { session });
      if (clock.nextDispatchAt > time) return null;
      const batch = await batches.findOne({
        status: "scheduled", nextAt: { $lte: time }, "recipients.state": "scheduled",
      }, null, { session }).sort({ nextAt: 1, _id: 1 });
      if (!batch) return null;
      const row = batch.recipients.find(item => item.state === "scheduled");
      const contact = await contacts.findById(row.contactId, null, { session });
      if (!contact || !getAllowedEmails().map(campaignEmail).includes(batch.owner)) {
        await pause(batch, "El lote requiere revisión de un operador.", session);
        await batch.save({ session });
        return null;
      }
      const noLongerEligible = batch.replySource
        ? contact.email !== batch.replySource.email || contact.needsReview
        : contact.convertedAt || contact.repliedAt && contact.repliedAt >= (batch.approvedAt || batch.createdAt);
      if (contact.email !== row.email || contact.blockedEmail === row.email || noLongerEligible) {
        batch.nextAt = new Date(+time + batch.intervalMinutes * 60_000);
        await recordOutcome(contact, "skipped", "El contacto cambió o ya respondió.", session, batch, row, "skip:" + row._id);
        return null;
      }
      row.state = "sending";
      row.attemptedAt = time;
      // Serialize new sends across server instances, while keeping each batch isolated.
      clock.nextDispatchAt = new Date(+time + EXPANSION_MIN_INTERVAL * 60_000);
      batch.nextAt = new Date(+time + batch.intervalMinutes * 60_000);
      await clock.save({ session });
      await batch.save({ session });
      return { batch, row };
    });
  }

  let running = false;
  async function tick() {
    if (running || !mail.enabled || mongo.readyState !== 1) return;
    running = true;
    try {
      const active = await batches.exists({
        $or: [{ status: "scheduled" }, { "recipients.attemptedAt": { $gte: new Date(+now() - 30 * 86_400_000) } }],
      });
      if (!active) return;
      await state.updateOne({ _id: clockId }, { $setOnInsert: { nextDispatchAt: new Date(0) } }, { upsert: true });
      await recover();
      const clock = await state.findById(clockId).lean();
      if (!await scanInbox(clock)) return;
      const job = await claim();
      if (!job) return;
      const result = await mail.send(job.batch, job.row);
      await transaction(async session => {
        const batch = await batches.findById(job.batch._id, null, { session });
        const row = batch?.recipients.id(job.row._id);
        if (row?.state !== "sending") return;
        const contact = await contacts.findById(row.contactId, null, { session });
        if (contact) await recordOutcome(contact, result.kind, result.reason || batch.subject, session, batch, row,
          "send:" + row._id, { actor: batch.preparedBy, ...(result.kind === "accepted" && { message: batch.message }) });
      });
    } catch {
      await state.updateOne({ _id: clockId }, { $set: { inboxError: "No se pudo completar la revisión del buzón." } }).catch(() => {});
      console.warn("[Metal Works] No se pudo procesar Campañas / Expansión.");
    } finally { running = false; }
  }

  return { dashboard, createCampaign, detail, readBatch, importArchived, saveContact, addNote, schedule, draftBatch, draftReply,
    editDraft, approveBatch, batchAction, manualOutcome, convert, tick };
}
