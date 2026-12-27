import { randomUUID } from "node:crypto";
import express from "express";
import { CALL_STAFF } from "./customer-calls.js";
import { classifyMediaType } from "./media.js";
import { documentTextPhone } from "./client-document.js";

const webhook = "/webhooks/metalworks-crm/customer-sms";
const publicPath = "/chicago-metalworks/texts/";
const brand = "Chicago Metal Works & Fencing";
const emptyTwiml = "<Response/>";
const validSid = /^(?:SM|MM)[a-f\d]{32}$/i;
const apiLeadPaths = [
  "/api/metalworks-crm/v1/leads/:leadId/sms",
  "/api/metalworks-crm/v1/leads/:leadId/customer-sms",
];
const maxIncomingMedia = 10;
const validRequest = /^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i;
const statusOrder = ["sending", "accepted", "queued", "sent", "delivered"];
const failedStatuses = ["failed", "undelivered", "canceled"];
const customerPhone = (value) => /^\+1[2-9]\d{9}$/.test(value || "") ? value : "";
const messageText = (value) => typeof value === "string" ? value.trim() : "";
// The registered Twilio campaign only describes START. Texting the business first and
// the website form's consent box count too once the campaign says so (the switch).
const canText = (contact, campaignAllowsMore = false) =>
  Boolean(contact && !contact.optedOut && (contact.optInAt
    || (campaignAllowsMore && (contact.lastInboundAt || contact.formConsentAt))));
const consentTextPattern = /STOP/;
// Agustín, Rigoberto and Daniel text the line like any customer (START or a first text) so the
// assistants can send them reminders; their texts are kept, but never become leads or alerts.
const teamPhones = new Set(Object.values(CALL_STAFF).map((item) => item.phone));

export function customerSmsCommand(value, providerStatus) {
  const normalized = messageText(value).toUpperCase();
  const reported = messageText(providerStatus).toUpperCase();
  if (reported === "STOP" || /^(STOP|STOPALL|UNSUBSCRIBE|CANCEL|END|QUIT|REVOKE|OPTOUT)$/.test(normalized)) return "stop";
  if (reported === "START" || /^(START|UNSTOP)$/.test(normalized)) return "start";
  if (reported === "HELP" || /^(HELP|INFO)$/.test(normalized)) return "help";
  return "message";
}

function smsConfig(env) {
  const phone = customerPhone(env.CMWF_CUSTOMER_SMS_PHONE);
  const accountSid = env.CMWF_MESSAGES_TWILIO_ACCOUNT_SID?.trim() || "";
  const authToken = env.CMWF_MESSAGES_TWILIO_AUTH_TOKEN?.trim() || "";
  const serviceSid = env.CMWF_CUSTOMER_SMS_SERVICE_SID?.trim() || "";
  if (!phone || phone === env.CMWF_MESSAGES_PHONE?.trim() || !/^AC[a-f\d]{32}$/i.test(accountSid) || authToken.length < 16) return null;
  if (serviceSid && serviceSid === env.CMWF_MESSAGES_TWILIO_MESSAGING_SERVICE_SID?.trim()) return null;
  return {
    phone, accountSid, authToken, serviceSid,
    canSend: /^MG[a-f\d]{32}$/i.test(serviceSid) && env.CMWF_CUSTOMER_SMS_SEND_ENABLED === "1",
    replyToInbound: env.CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND === "1",
  };
}

function statusUpdateFilter(status) {
  const rank = statusOrder.indexOf(status);
  if (rank !== -1) return statusOrder.slice(0, rank + 1).concat("unknown");
  return failedStatuses.includes(status) ? statusOrder.slice(0, -1).concat("unknown", status) : [];
}

function defineModels(mongoose) {
  const contact = new mongoose.Schema({
    _id: String, optedOut: Boolean, lastInboundAt: Date, optInAt: Date, optInSource: String,
    formConsentAt: Date, formConsentText: String, formConsentPageUrl: String,
    // Every opt-in and opt-out, oldest first, so the record of consent is never overwritten.
    history: [{ _id: false, at: Date, event: String, source: String, text: String, pageUrl: String, leadId: String }],
  }, { versionKey: false });
  const message = new mongoose.Schema({
    _id: String, phone: String, direction: String, text: String, actor: String,
    status: String, twilioSid: String, createdAt: Date, agent: String, media: [String],
  }, { versionKey: false });
  message.index({ phone: 1, createdAt: -1 });
  return {
    contacts: mongoose.models.MetalworksCustomerSmsContact || mongoose.model("MetalworksCustomerSmsContact", contact),
    messages: mongoose.models.MetalworksCustomerSmsMessage || mongoose.model("MetalworksCustomerSmsMessage", message),
  };
}

function publicSmsPage(phone, campaignAllowsMore) {
  const display = phone.replace(/^\+1(\d{3})(\d{3})(\d{4})$/, "($1) $2-$3");
  const site = "https://www.chicagometalworksandfencing.com";
  return `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Customer texts | Chicago Metal Works &amp; Fencing</title><style>body{font-family:system-ui,sans-serif;color:#172b46;margin:0;padding:2rem 1.25rem;line-height:1.5}main{max-width:40rem;margin:auto}a{color:#204e9a}</style><body><main>
<h1>Text Chicago Metal Works &amp; Fencing</h1>
${campaignAllowsMore
    ? `<p>Text us at <a href="sms:${phone}">${display}</a> with your question or photos of your project. When you text us first, you agree to receive replies from Chicago Metal Works &amp; Fencing about your request, estimate, scheduling, or project. You can also text START to that number, or check the text-message box on our quote form.</p>`
    : `<p>Text START to <a href="sms:${phone}">${display}</a> to agree to receive customer care texts from Chicago Metal Works &amp; Fencing about your estimate, scheduling, or project. After that, text us your question or project details.</p>`}
<p>Message frequency varies. Message and data rates may apply. Reply STOP to opt out and HELP for help. Consent is not a condition of purchase.</p>
<p>For help, email <a href="mailto:info@cmwnf.com">info@cmwnf.com</a>. <a href="${site}/privacy.html">Privacy Policy</a> · <a href="${site}/terms.html">Terms of Service</a></p>
<h2 lang="es">Atención por texto en español</h2>
<p lang="es">${campaignAllowsMore
    ? "Escríbenos al " + display + " con tu pregunta o fotos de tu proyecto. Al escribirnos primero, aceptas recibir respuestas sobre tu solicitud, tu estimado, tus citas o tu proyecto. También puedes enviar START a ese número o marcar la casilla de mensajes de texto en nuestro formulario."
    : "Envía START al " + display + " para aceptar mensajes sobre tu estimado, tus citas o tu proyecto."} La frecuencia varía. Pueden aplicarse tarifas de mensajes y datos. Responde STOP para cancelar o HELP para ayuda. Tu consentimiento no es un requisito de compra.</p>
</main></body></html>`;
}

export function registerMetalworksCustomerSms(app, {
  actions, mongoose, leads, requireAuth, validate, findOpenLead, findApplicant, env = process.env, fetchImpl = fetch,
  assets = null, appendActivity = null, staffName = () => "", notifyTeam = null, onIncoming = null, notifyQuietMs = 90000,
}) {
  // A customer who sends several texts or photos in a row produces one alert, not five.
  const lastAlertByPhone = new Map();
  const config = smsConfig(env);
  const { contacts, messages } = defineModels(mongoose);
  const parseForm = express.urlencoded({ extended: false, limit: "16kb" });
  const leadPath = "/api/metalworks-crm/leads/:leadId/customer-sms";
  const error = (res, status, message, code) => res.status(status).json({ error: message, ...(code && { code }) });
  const empty = (res) => res.type("text/xml").send(emptyTwiml);

  app.get(publicPath, (_req, res) => config ? res.type("html").send(publicSmsPage(config.phone, config.replyToInbound)) : res.sendStatus(404));

  function signed(req) {
    return config && req.body?.AccountSid === config.accountSid && validate(req, config.authToken);
  }

  app.post(webhook, parseForm, async (req, res) => {
    const body = req.body || {};
    if (!signed(req) || body.To !== config.phone) return res.sendStatus(403);
    const phone = customerPhone(body.From);
    const sid = body.MessageSid || body.SmsSid;
    if (!phone || typeof sid !== "string" || !validSid.test(sid) || phone === config.phone) return res.sendStatus(400);
    const command = customerSmsCommand(body.Body, body.OptOutType);
    if (command === "help") return empty(res);
    const text = messageText(body.Body).slice(0, 1600) || (Number(body.NumMedia) > 0 ? "El cliente envió un archivo por MMS." : "");
    if (!text && command === "message") return empty(res);
    const now = new Date();
    let leadId = null;
    try {
      await mongoose.connection.transaction(async (session) => {
        await messages.create([{ _id: sid, phone, text, direction: "incoming", status: "received", createdAt: now }], { session });
        const flags = command === "stop" ? { optedOut: true }
          : command === "start" ? { optedOut: false, optInAt: now, optInSource: "start_keyword" } : {};
        const change = command === "stop" || command === "start"
          ? { $push: { history: { at: now, event: command === "stop" ? "opt_out" : "opt_in", source: `${command}_keyword` } } }
          : {};
        await contacts.updateOne({ _id: phone }, { $set: { ...flags, lastInboundAt: now }, ...change }, { upsert: true, session });
        if (command === "stop" || teamPhones.has(phone)) return;
        const lead = await findOpenLead(phone, now, session);
        // The lead list shows the latest text of each conversation, like a phone's message list.
        const preview = messageText(body.Body) || (Number(body.NumMedia) > 0 ? "📷 Foto" : text);
        const activity = {
          updatedAt: now, lastContactAt: now, lastCustomerSmsAt: now, lastUserMessage: text,
          lastSmsAt: now, lastSmsText: preview.slice(0, 300), lastSmsDirection: "in",
        };
        if (lead) {
          leadId = lead._id;
          await leads.updateOne({ _id: lead._id }, { $set: activity }, { session });
        } else {
          const [created] = await leads.create([{
            fullName: `SMS ${phone}`, phone: phone.slice(2), phoneDisplay: phone, sourceType: "customer_sms",
            sourceExternalSystem: "twilio_customer_sms", status: "new", details: text, ...activity,
          }], { session });
          leadId = created?._id || null;
        }
      });
      if (leadId || command === "stop") onIncoming?.();
      if (leadId && command !== "stop" && notifyTeam) {
        const lastAlert = lastAlertByPhone.get(phone) || 0;
        if (now.getTime() - lastAlert >= notifyQuietMs) {
          if (lastAlertByPhone.size > 500) lastAlertByPhone.clear();
          lastAlertByPhone.set(phone, now.getTime());
          void Promise.resolve()
            .then(() => notifyTeam({ leadId, phone, text, hasMedia: Number(body.NumMedia) > 0 }))
            .catch((err) => console.error("[metalworks-customer-sms] Team alert failed", { message: err?.message }));
        }
      }
      if (leadId && Number(body.NumMedia) > 0) {
        // Twilio waits at most 15 seconds for this answer, so the photos are copied afterwards.
        void saveIncomingMedia(sid, leadId, body, now).catch((err) => {
          console.error("[metalworks-customer-sms] Incoming photos could not be saved", { message: err?.message });
        });
      }
      return empty(res);
    } catch (err) {
      if (err?.code === 11000 && await messages.exists({ _id: sid, phone })) return empty(res);
      console.error("[metalworks-customer-sms] Incoming message could not be saved", { code: err?.code });
      return res.sendStatus(503);
    }
  });

  app.post(`${webhook}/status/:id`, parseForm, async (req, res) => {
    if (!signed(req) || !validRequest.test(req.params.id)) return res.sendStatus(403);
    const { MessageSid, MessageStatus, ErrorCode } = req.body;
    const phone = customerPhone(req.body.To);
    if (!phone || req.body.From !== config.phone || !validSid.test(MessageSid || "")) return res.sendStatus(400);
    const earlier = statusUpdateFilter(MessageStatus);
    if (!earlier.length) return res.sendStatus(204);
    const changed = await messages.updateOne({
      _id: req.params.id, phone, direction: "outgoing", status: { $in: earlier },
      $or: [{ twilioSid: MessageSid }, { twilioSid: { $exists: false } }],
    }, { $set: { status: MessageStatus, twilioSid: MessageSid } });
    if (changed.matchedCount && String(ErrorCode) === "21610") {
      await contacts.updateOne({ _id: phone }, { $set: { optedOut: true } }, { upsert: true });
    }
    return res.sendStatus(204);
  });

  function isTwilioMediaUrl(value) {
    try {
      const url = new URL(value);
      return url.protocol === "https:" && url.hostname === "api.twilio.com"
        && url.pathname.startsWith(`/2010-04-01/Accounts/${config.accountSid}/Messages/`);
    } catch {
      return false;
    }
  }

  // Photos a customer texts in are copied into the lead's photos, so they stay after Twilio deletes them.
  async function saveIncomingMedia(sid, leadId, body, receivedAt) {
    if (!assets) return;
    const authorization = `Basic ${Buffer.from(`${config.accountSid}:${config.authToken}`).toString("base64")}`;
    const saved = [];
    const count = Math.min(Number(body.NumMedia) || 0, maxIncomingMedia);
    for (let index = 0; index < count; index += 1) {
      const url = body[`MediaUrl${index}`];
      const type = classifyMediaType(body[`MediaContentType${index}`]);
      if (type?.kind !== "image" || !isTwilioMediaUrl(url)) continue;
      try {
        const response = await fetchImpl(url, { headers: { Authorization: authorization }, signal: AbortSignal.timeout(20000) });
        if (!response.ok) continue;
        const bytes = Buffer.from(await response.arrayBuffer());
        if (!bytes.length || bytes.length > type.maxBytes) continue;
        const extension = type.mimeType.split("/")[1].replace("jpeg", "jpg");
        const fileName = `texto-${sid.slice(-6).toLowerCase()}-${index + 1}.${extension}`;
        const doc = await assets.create({
          leadId, sourceType: "customer_sms", fileName, mimeType: type.mimeType, sizeBytes: bytes.length,
          storage: "mongo", fileData: bytes, uploadedAt: receivedAt, createdAt: receivedAt, updatedAt: receivedAt,
        });
        saved.push({ id: String(doc._id), fileName });
      } catch (err) {
        console.error("[metalworks-customer-sms] One incoming photo could not be copied", { message: err?.message });
      }
    }
    if (!saved.length) return;
    await messages.updateOne({ _id: sid }, { $set: { media: saved.map((item) => item.id) } });
    await leads.updateOne({ _id: leadId }, { $addToSet: { photoFileNames: { $each: saved.map((item) => item.fileName) } } });
    await appendActivity?.({
      leadId, activityType: "crm_photo_uploaded",
      title: saved.length === 1 ? "Foto recibida por texto" : `${saved.length} fotos recibidas por texto`,
      body: `El cliente mandó ${saved.map((item) => item.fileName).join(", ")} a la línea del negocio.`,
      meta: { via: "customer_sms", fileNames: saved.map((item) => item.fileName), assetIds: saved.map((item) => item.id) },
    });
  }

  async function leadPhone(req, res) {
    if (!mongoose.Types.ObjectId.isValid(req.params.leadId)) { error(res, 400, "Lead inválido."); return ""; }
    const lead = await leads.findById(req.params.leadId).select("phone phoneDisplay status").lean();
    if (!lead) { error(res, 404, "No encontré el lead."); return ""; }
    const digits = String(lead.phone || lead.phoneDisplay || "").replace(/\D/g, "");
    const candidate = customerPhone(digits.length === 10 ? `+1${digits}` : `+${digits}`);
    // The team's own contacts stay archived so they never count as leads, but keep their thread.
    const phone = lead.status !== "archived" || teamPhones.has(candidate) ? candidate : "";
    if (!phone || phone === config.phone) { error(res, 400, "La ficha activa necesita un teléfono de cliente de Estados Unidos."); return ""; }
    return phone;
  }

  async function readThread(req, res) {
    if (!await requireAuth(req, res)) return;
    if (!config) return res.json({ enabled: false });
    const phone = await leadPhone(req, res);
    if (!phone) return;
    const [contact, thread] = await Promise.all([
      contacts.findById(phone).lean(),
      listMessages(phone),
    ]);
    return res.json({ enabled: true, sender: config.phone, recipient: phone, canSend: config.canSend,
      hasConsent: canText(contact, config.replyToInbound), replyToInbound: config.replyToInbound,
      formConsentAt: contact?.formConsentAt || null, optedOut: Boolean(contact?.optedOut), messages: thread });
  }

  async function listMessages(rawPhone) {
    const phone = documentTextPhone(rawPhone);
    if (!phone || phone === config?.phone) return [];
    const items = await messages.find({ phone }).select("direction text status createdAt actor agent media")
      .sort({ createdAt: -1, _id: -1 }).limit(80).lean();
    // Staff emails stay on the server; the thread only says who wrote each message.
    return items.reverse().map(({ actor, agent, media, ...item }) => ({
      ...item,
      sender: item.direction === "outgoing" ? agent || staffName(actor) || "" : "",
      media: (media || []).map((id) => ({ id, url: `/api/metalworks-crm/assets/${encodeURIComponent(id)}/content` })),
    }));
  }

  // Reply to an applicant who texted the business. Quote-form consent is for project texts.
  function canReplyToApplicant(contact) {
    return Boolean(contact?.lastInboundAt && !contact.optedOut && (config.replyToInbound || contact.optInAt));
  }

  async function applicantTextStatus(applicant) {
    const phone = documentTextPhone(applicant?.phone || applicant?.phoneDisplay);
    if (!config?.canSend) return { reason: "sending_disabled" };
    if (applicant?.status === "archived") return { reason: "archived" };
    if (!phone || phone === config.phone) return { reason: "no_phone" };
    const contact = await contacts.findById(phone).lean();
    const reason = contact?.optedOut ? "opted_out" : canReplyToApplicant(contact) ? "" : "no_consent";
    return { sender: config.phone, recipient: phone, replyToInbound: config.replyToInbound, reason };
  }

  async function sendThread(req, res, { resolvePhone, applicant = false }) {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    if (!config?.canSend) return error(res, 503, "El envío de SMS espera la activación de la campaña de Twilio.", "sending_disabled");
    const phone = await resolvePhone(req, res);
    if (!phone) return;
    if (!req.body?.recipient) return error(res, 400, "Incluye recipient tal como lo devuelve el GET de la conversación.", "recipient_required");
    if (req.body.recipient !== phone) return error(res, 409, "El teléfono no coincide con la ficha. Consulta el GET de la conversación.", "recipient_changed");
    const id = req.body?.requestId ?? req.headers?.["idempotency-key"];
    if (typeof id !== "string" || !validRequest.test(id)) {
      return error(res, 400, "Incluye un UUID en requestId o en Idempotency-Key. Usa el mismo UUID al repetir la petición.", "invalid_request_id");
    }
    const text = messageText(req.body?.message);
    if (!text || text.length > 1450) return error(res, 400, "Escribe entre 1 y 1450 caracteres para el SMS.", "invalid_message");
    const contact = await contacts.findById(phone).lean();
    if (contact?.optedOut) return error(res, 409, "Este número canceló los textos. El destinatario debe mandar START para volver a recibirlos.", "opted_out");
    if (applicant ? !canReplyToApplicant(contact) : !canText(contact, config.replyToInbound)) {
      const notice = config.replyToInbound
        ? "Este contacto todavía no ha escrito a la línea del negocio."
        : "Este contacto debe enviar START a la línea del negocio para autorizar los SMS.";
      return error(res, 409, applicant ? notice : config.replyToInbound
        ? "Este cliente todavía no ha escrito a la línea del negocio ni ha dado permiso para recibir textos."
        : notice, "no_consent");
    }
    const track = { _id: id, phone, direction: "outgoing", text, actor: auth.email };
    const agent = req.metalworksApiKey?.label || auth.apiKeyLabel || "";
    try {
      await messages.create({ ...track, ...(agent ? { agent } : {}), status: "sending", createdAt: new Date() });
    } catch (err) {
      if (err?.code !== 11000) throw err;
      const prior = await messages.findOne(track).select("status").lean();
      return prior ? res.json({ status: prior.status }) : error(res, 409, "Ese UUID ya corresponde a otro SMS.", "idempotency_conflict");
    }

    const body = new URLSearchParams({ From: config.phone, To: phone, MessagingServiceSid: config.serviceSid,
      Body: `${brand}: ${text}\nReply STOP to opt out.`,
      StatusCallback: `https://totalelitecoaching.com${webhook}/status/${id}`,
    });
    let response;
    try {
      response = await fetchImpl(`https://api.twilio.com/2010-04-01/Accounts/${config.accountSid}/Messages.json`, {
        method: "POST", body, redirect: "error", signal: AbortSignal.timeout(12000),
        headers: { Authorization: `Basic ${Buffer.from(`${config.accountSid}:${config.authToken}`).toString("base64")}` },
      });
    } catch {
      await messages.updateOne({ _id: id, status: "sending" }, { $set: { status: "unknown" } });
      return res.json({ status: "unknown" });
    }
    const result = await response.json().catch(() => ({}));
    if (response.ok && validSid.test(result.sid || "")) {
      await messages.updateOne({ _id: id, status: { $in: ["sending", "unknown"] } }, { $set: { twilioSid: result.sid, status: "accepted" } });
      if (!applicant) {
        const sentAt = new Date();
        await leads.updateOne({ _id: req.params.leadId }, {
          $set: { lastSmsAt: sentAt, lastSmsText: text.slice(0, 300), lastSmsDirection: "out", lastContactAt: sentAt },
        }).catch((err) => console.error("[metalworks-customer-sms] Lead preview failed", { message: err?.message }));
      }
      return res.json({ status: "accepted" });
    }
    const status = response.status >= 400 && response.status < 500 ? "failed" : "unknown";
    await messages.updateOne({ _id: id, status: "sending" }, { $set: { status } });
    if (Number(result.code) === 21610) {
      await contacts.updateOne({ _id: phone }, { $set: { optedOut: true } });
      return error(res, 409, "El destinatario canceló los textos. Debe mandar START para volver a recibirlos.", "opted_out");
    }
    if (status === "failed") return error(res, 502, "Twilio rechazó el SMS. Revisa el estado de la línea o del destinatario.", "twilio_rejected");
    return res.json({ status });
  }

  const sendToLead = (req, res) => sendThread(req, res, { resolvePhone: leadPhone });

  if (findApplicant) {
    const sendApplicant = async (req, res) => {
      try {
        await sendThread(req, res, {
          applicant: true,
          async resolvePhone(req, res) {
            if (!mongoose.Types.ObjectId.isValid(req.params.applicantId)) {
              error(res, 400, "Candidato inválido.", "invalid_applicant");
              return "";
            }
            const person = await findApplicant(req.params.applicantId);
            if (!person || person.status === "archived") {
              error(res, 404, "No encontré ese candidato activo.", "applicant_not_found");
              return "";
            }
            const phone = documentTextPhone(person.phone || person.phoneDisplay);
            if (!phone || phone === config.phone) {
              error(res, 400, "El candidato necesita un número válido para recibir textos.", "no_phone");
              return "";
            }
            return phone;
          },
        });
      } catch (err) {
        console.error("[metalworks-customer-sms] Applicant reply could not be processed", { code: err?.code });
        if (!res.headersSent) error(res, 500, "No se pudo confirmar el envío del texto.", "send_unconfirmed");
      }
    };
    app.post("/api/metalworks-crm/applicants/:applicantId/customer-sms", sendApplicant);
    actions?.post("/applicants/:applicantId/sms", async ({ applicantId }, input) => {
      if (!mongoose.Types.ObjectId.isValid(applicantId)) actions.reject(400, "Candidato inválido.");
      const candidate = await findApplicant(applicantId);
      if (!candidate) actions.reject(404, "No encontré al candidato.");
      const status = await applicantTextStatus(candidate);
      if (status.reason) actions.reject(409, "No se puede enviar SMS al candidato. " + status.reason);
      const message = messageText(input.message);
      if (typeof input.message !== "string" || !message || message.length > 1450 ||
          typeof input.requestId !== "string" || !validRequest.test(input.requestId)) actions.reject(400, "Revisa texto y UUID.");
      return { action: "Responder por SMS al candidato", name: candidate.fullName, recipient: status.recipient,
        message: brand + ": " + message + "\nReply STOP to opt out." };
    }, (req, res, auth, data) => {
      req.body = { message: req.body.message, requestId: req.body.requestId, recipient: data.recipient };
      return sendApplicant(req, res);
    });
  }

  // The CRM screen and the assistants (personal API key, /v1/) read and write the same thread.
  app.get(leadPath, readThread);
  app.post(leadPath, sendToLead);
  for (const apiLeadPath of apiLeadPaths) {
    app.get(apiLeadPath, readThread);
    app.post(apiLeadPath, sendToLead);
  }

  // The website quote form's text-message box. The exact wording, date and page are kept
  // in the history; a customer who texted STOP stays opted out (only START undoes it).
  async function recordFormConsent(rawPhone, { text = "", at = new Date(), pageUrl = "", leadId = "" } = {}) {
    const digits = String(rawPhone || "").replace(/\D/g, "");
    const phone = customerPhone(digits.length === 10 ? `+1${digits}` : `+${digits}`);
    const consentText = messageText(text).slice(0, 600);
    if (!config || !phone || phone === config.phone || consentText.length < 40 || !consentTextPattern.test(consentText)) {
      return { saved: false };
    }
    const page = messageText(pageUrl).slice(0, 500);
    const existing = await contacts.findById(phone).select("optedOut").lean();
    const afterStop = Boolean(existing?.optedOut);
    const entry = {
      at, event: afterStop ? "form_consent_after_stop" : "opt_in", source: "website_form",
      text: consentText, pageUrl: page, leadId: leadId ? String(leadId) : "",
    };
    const update = { $push: { history: entry } };
    if (!afterStop) update.$set = { formConsentAt: at, formConsentText: consentText, formConsentPageUrl: page };
    await contacts.updateOne({ _id: phone }, update, { upsert: true });
    return { saved: true, afterStop };
  }

  // Agustín, Rigoberto and Daniel each have one contact in the CRM, archived so it never counts
  // as a lead, where the texts with the assistants stay (the thread is kept by phone).
  async function ensureTeamContacts() {
    const people = [];
    for (const [key, member] of Object.entries(CALL_STAFF)) {
      const filter = { sourceExternalSystem: "metalworks_team", sourceExternalId: key };
      let lead = await leads.findOne(filter).select("_id").lean();
      if (!lead) {
        [lead] = await leads.create([{
          ...filter, fullName: member.fullName, phone: member.phone.slice(2), phoneDisplay: member.phone,
          sourceType: "team_member", status: "archived", projectType: "Equipo de Chicago Metal Works",
          details: `${member.fullName} es del equipo de Chicago Metal Works (administrador del CRM), no es cliente. Aquí quedan los textos entre ${member.name} y los asistentes.`,
        }]);
      }
      people.push({ key, ...member, leadId: String(lead._id) });
    }
    return people;
  }

  // The team list for assistants: who they are, their contact, and whether texts can reach them.
  app.get("/api/metalworks-crm/v1/team", async (req, res) => {
    if (!await requireAuth(req, res)) return;
    res.set("Cache-Control", "private, no-store");
    if (!config) return res.json({ ok: true, team: [], textsEnabled: false });
    const people = await ensureTeamContacts();
    const team = await Promise.all(people.map(async (member) => {
      const [contact, last] = await Promise.all([
        contacts.findById(member.phone).lean(),
        messages.find({ phone: member.phone }).select("direction text createdAt").sort({ createdAt: -1, _id: -1 }).limit(1).lean(),
      ]);
      return {
        name: member.name, fullName: member.fullName, phone: member.phone, leadId: member.leadId,
        canText: Boolean(config.canSend && canText(contact, config.replyToInbound)), optedOut: Boolean(contact?.optedOut),
        lastMessage: last[0] ? { direction: last[0].direction, text: last[0].text, createdAt: last[0].createdAt } : null,
      };
    }));
    return res.json({ ok: true, as_of: new Date().toISOString(), team });
  });

  // A reminder from an assistant to someone on the team, through the same line and the same
  // permission rule as customers: they must have sent START or texted the line first.
  async function sendToTeam(phone, text, { actor = "", agent = "" } = {}) {
    if (!teamPhones.has(phone)) return { ok: false, reason: "not_team" };
    if (!config?.canSend) return { ok: false, reason: "sending_disabled" };
    const contact = await contacts.findById(phone).lean();
    if (contact?.optedOut) return { ok: false, reason: "opted_out" };
    if (!canText(contact, config.replyToInbound)) return { ok: false, reason: "no_consent" };
    // So the conversation always has a contact in the CRM to open it from.
    await ensureTeamContacts().catch((err) => console.error("[metalworks-customer-sms] Team contacts", { message: err?.message }));
    const id = randomUUID();
    const clean = messageText(text).slice(0, 1450);
    await messages.create({ _id: id, phone, direction: "outgoing", text: clean, actor, ...(agent ? { agent } : {}), status: "sending", createdAt: new Date() });
    const body = new URLSearchParams({ From: config.phone, To: phone, MessagingServiceSid: config.serviceSid,
      Body: `${brand}: ${clean}\nReply STOP to opt out.`,
      StatusCallback: `https://totalelitecoaching.com${webhook}/status/${id}`,
    });
    const response = await fetchImpl(`https://api.twilio.com/2010-04-01/Accounts/${config.accountSid}/Messages.json`, {
      method: "POST", body, redirect: "error", signal: AbortSignal.timeout(12000),
      headers: { Authorization: `Basic ${Buffer.from(`${config.accountSid}:${config.authToken}`).toString("base64")}` },
    }).catch(() => null);
    const result = response ? await response.json().catch(() => ({})) : {};
    if (response?.ok && validSid.test(result.sid || "")) {
      await messages.updateOne({ _id: id, status: { $in: ["sending", "unknown"] } },
        { $set: { twilioSid: result.sid, status: "accepted" } });
      return { ok: true, sid: result.sid };
    }
    const unknown = !response || response.status >= 500 || response.ok;
    await messages.updateOne({ _id: id, status: "sending" }, { $set: { status: unknown ? "unknown" : "failed" } });
    if (Number(result.code) === 21610) {
      await contacts.updateOne({ _id: phone }, { $set: { optedOut: true } });
      return { ok: false, reason: "opted_out" };
    }
    if (unknown) return { ok: false, reason: "send_status_unknown" };
    throw new Error("twilio_rejected");
  }

  // Whether a customer's number can get a text from the business line right now, and why not.
  async function textStatus(rawPhone) {
    const phone = documentTextPhone(rawPhone);
    if (!config) return { phone, canText: false, reason: "not_configured" };
    if (!phone || phone === config.phone) return { phone: "", canText: false, reason: "no_phone" };
    if (!config.canSend) return { phone, canText: false, reason: "sending_disabled" };
    const contact = await contacts.findById(phone).lean();
    if (contact?.optedOut) return { phone, canText: false, reason: "opted_out" };
    if (!canText(contact, config.replyToInbound)) return { phone, canText: false, reason: "no_consent" };
    return { phone, canText: true, reason: "" };
  }

  // An estimate or invoice link for the customer. It goes into their conversation like any text
  // from the CRM, under the same permission rules.
  async function sendDocumentText(rawPhone, text, { leadId = "", actor = "", agent = "", historyText = "" } = {}) {
    const status = await textStatus(rawPhone);
    if (!status.canText) return { ok: false, reason: status.reason };
    const { phone } = status;
    const id = randomUUID();
    const clean = messageText(text).slice(0, 1450);
    const visibleText = historyText || clean;
    await messages.create({ _id: id, phone, direction: "outgoing", text: visibleText, actor, ...(agent ? { agent } : {}), status: "sending", createdAt: new Date() });
    const body = new URLSearchParams({ From: config.phone, To: phone, MessagingServiceSid: config.serviceSid,
      Body: `${brand}: ${clean}\nReply STOP to opt out.`,
      StatusCallback: `https://totalelitecoaching.com${webhook}/status/${id}`,
    });
    const response = await fetchImpl(`https://api.twilio.com/2010-04-01/Accounts/${config.accountSid}/Messages.json`, {
      method: "POST", body, redirect: "error", signal: AbortSignal.timeout(12000),
      headers: { Authorization: `Basic ${Buffer.from(`${config.accountSid}:${config.authToken}`).toString("base64")}` },
    }).catch(() => null);
    const result = response ? await response.json().catch(() => ({})) : {};
    if (response?.ok && validSid.test(result.sid || "")) {
      await messages.updateOne({ _id: id }, { $set: { twilioSid: result.sid, status: "accepted" } });
      if (leadId) {
        const sentAt = new Date();
        await leads.updateOne({ _id: leadId }, {
          $set: { lastSmsAt: sentAt, lastSmsText: visibleText.slice(0, 300), lastSmsDirection: "out" },
        }).catch((err) => console.error("[metalworks-customer-sms] Lead preview failed", { message: err?.message }));
      }
      return { ok: true, sid: result.sid };
    }
    const unknown = !response || response.status >= 500 || response.ok;
    await messages.updateOne({ _id: id, status: "sending" }, { $set: { status: unknown ? "unknown" : "failed" } });
    if (Number(result.code) === 21610) await contacts.updateOne({ _id: phone }, { $set: { optedOut: true } });
    return { ok: false, reason: Number(result.code) === 21610 ? "opted_out" : "failed" };
  }

  return { recordFormConsent, sendToTeam, ensureTeamContacts, textStatus, sendDocumentText, listMessages, applicantTextStatus };
}
