import { createHmac, randomInt, timingSafeEqual } from "node:crypto";
import express from "express";

export const PHONE_ACCESS_PATH = "/metalworks-crm/phone-access/";
export const SMS_INFO_PATH = "/metalworks-crm/sms/";
const CODE_WINDOW = 5 * 60 * 1000;
const SMS_WINDOW = 365 * 24 * 60 * 60 * 1000;
const CALL_WINDOW = 10 * 60 * 1000;
const ATTEMPTS = 4;
const digits = /^\d{8}$/;
const policyOrigin = "https://www.chicagometalworksandfencing.com";
const form = express.urlencoded({ extended: false, limit: "2kb" });

export function createMetalworksPhoneAccess({ mongoose, key }) {
  const schema = new mongoose.Schema({
    _id: String,
    expiresAt: Date,
    hash: String,
    failures: Number,
    step: Number,
    acceptedAt: Date,
  }, { versionKey: false });
  schema.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  const sessions = mongoose.models.MetalworksPhoneAccess || mongoose.model("MetalworksPhoneAccess", schema);
  const digest = (...parts) => createHmac("sha256", key).update(parts.join("\n")).digest("hex");
  const id = (kind, grant, scope = "") => digest(kind, grant, scope);
  const codeFilter = (kind, grant, now) => ({
    _id: id(`code:${kind}`, grant), expiresAt: { $gt: now }, failures: { $lt: ATTEMPTS },
  });

  return {
    init: () => sessions.init(),
    csrf: (sessionId, grant) => digest("csrf", sessionId, grant),
    async issue(kind, grant, now = new Date()) {
      const code = String(randomInt(100000000)).padStart(8, "0");
      await sessions.updateOne({ _id: id(`code:${kind}`, grant) }, { $set: {
        hash: digest(kind, grant, code), failures: 0, expiresAt: new Date(now.getTime() + CODE_WINDOW),
      } }, { upsert: true });
      return code;
    },
    async consume(kind, grant, code, now = new Date()) {
      const filter = codeFilter(kind, grant, now);
      if (digits.test(code)) {
        const result = await sessions.deleteOne({ ...filter, hash: digest(kind, grant, code) });
        if (result.deletedCount) return true;
      }
      const failed = await sessions.findOneAndUpdate(filter, { $inc: { failures: 1 } }, { new: true }).lean();
      return failed && failed.failures < ATTEMPTS ? "retry" : false;
    },
    async enrollSms(grant, now = new Date()) {
      await sessions.updateOne({ _id: id("sms", grant) }, { $set: {
        acceptedAt: now, expiresAt: new Date(now.getTime() + SMS_WINDOW),
      } }, { upsert: true });
    },
    async hasSms(grant, now = new Date()) {
      return Boolean(await sessions.exists({ _id: id("sms", grant), expiresAt: { $gt: now } }));
    },
    revokeSms: (grant) => sessions.deleteOne({ _id: id("sms", grant) }),
    async openCall(grant, callId, now = new Date()) {
      await sessions.updateOne({ _id: id("call", grant, callId) }, { $setOnInsert: {
        step: 0, expiresAt: new Date(now.getTime() + CALL_WINDOW),
      } }, { upsert: true });
    },
    async nextTurn(grant, callId, step, now = new Date()) {
      const updated = await sessions.updateOne({
        _id: id("call", grant, callId), step, expiresAt: { $gt: now },
      }, { $inc: { step: 1 } });
      return Boolean(updated.modifiedCount);
    },
  };
}

function layout(title, body) {
  return `<!doctype html><html lang="es"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title>
    <main><h1>${title}</h1>${body}</main></html>`;
}

export function registerMetalworksSmsInfo(app, phone) {
  const publicInfo = layout("SMS internos de Chicago Metal Works &amp; Fencing", `
    <p>Programa privado para el equipo autorizado. Los textos sirven para consultar el CRM y confirmar cambios solicitados por el equipo.</p>
    <p>Para iniciar el alta, manda <strong>ACTIVAR</strong> por SMS al <a href="sms:${phone}">${phone}</a> desde tu celular autorizado. Al enviarlo aceptas recibir respuestas del asistente. La frecuencia depende de las consultas que envíes. Pueden aplicar tarifas de mensajes y datos.</p>
    <p>Para verificar tu cuenta y acceder al CRM por SMS, inicia sesión en el <a href="${PHONE_ACCESS_PATH}">CRM</a>, selecciona «Código para SMS» y manda ACTIVAR seguido de tu código de ocho dígitos al mismo número.</p>
    <p>Responde STOP para cancelar o HELP para ayuda. Si ya habías cancelado, manda START antes de activar el servicio con un código nuevo. También puedes escribir a <a href="mailto:info@cmwnf.com">info@cmwnf.com</a>. Los números, los datos de inscripción y el consentimiento SMS se utilizan para prestar el servicio y no se comparten con terceros para marketing.</p>
    <p><a href="${policyOrigin}/privacy.html">Política de privacidad</a> · <a href="${policyOrigin}/terms.html">Términos</a></p>`);
  app.get(SMS_INFO_PATH, (_req, res) => res.type("html").send(publicInfo));
}

export function registerMetalworksPhoneAccess(app, { phone, config, access, requireAuth, smsAvailable, voiceAvailable }) {
  const root = "/metalworks-crm/";
  function screen(req, res, next) {
    return Promise.resolve().then(async () => {
      res.set("Cache-Control", "no-store");
      const auth = await requireAuth(req, res);
      if (!auth) return;
      const binding = [...config.people.values()].find(({ user }) => user._id === auth.email.toLowerCase());
      if (!binding) return res.status(403).type("html").send(layout("Acceso telefónico", `<p>Tu cuenta todavía no tiene un celular autorizado.</p><p><a href="${root}">Volver al CRM</a></p>`));
      return await next(binding, access.csrf(String(auth.session._id), binding.grant));
    }).catch(() => {
      if (!res.headersSent) res.status(503).send("No pude verificar el acceso. Inténtalo de nuevo.");
    });
  }

  app.get(PHONE_ACCESS_PATH, (req, res) => screen(req, res, (_binding, csrf) => {
    res.type("html").send(layout("Asistente de Chicago", `
      <p>Usa el celular autorizado de tu cuenta. Cada código vence en cinco minutos.</p>
      <form method="post" action="${PHONE_ACCESS_PATH}"><input type="hidden" name="csrf" value="${csrf}">
      ${smsAvailable ? `<button name="kind" value="sms">Código para SMS</button> <a href="${SMS_INFO_PATH}">Condiciones del SMS</a>` : ""}
      ${voiceAvailable ? '<button name="kind" value="call">Código para una llamada</button>' : ""}</form>
      <p><a href="${root}">Volver al CRM</a></p>`));
  }));

  app.post(PHONE_ACCESS_PATH, form, (req, res) => screen(req, res, async (binding, csrf) => {
    const supplied = typeof req.body?.csrf === "string" ? req.body.csrf : "";
    if (!/^[0-9a-f]{64}$/.test(supplied) || !timingSafeEqual(Buffer.from(supplied), Buffer.from(csrf))) return res.sendStatus(403);
    const kind = req.body.kind;
    if (!((kind === "sms" && smsAvailable) || (kind === "call" && voiceAvailable))) return res.sendStatus(400);
    const code = await access.issue(kind, binding.grant);
    const instructions = kind === "call"
      ? `<p>Llama al <a href="tel:${phone}">${phone}</a> y marca el código con el teclado.</p>`
      : `<p>Desde tu celular autorizado, manda <strong>ACTIVAR ${code}</strong> por SMS al <a href="sms:${phone}">${phone}</a>. <a href="${SMS_INFO_PATH}">Ver condiciones</a>.</p>`;
    res.type("html").send(layout("Tu código temporal", `<p><strong>${code}</strong></p>${instructions}<p>Vence en cinco minutos y se puede usar una vez.</p><p><a href="${root}">Volver al CRM</a></p>`));
  }));
}
