import { createHmac } from "node:crypto";

import { createCoachSmsInbox, createCoachSmsJobs } from "../coach-sms-inbox.js";
import {
  createMetalworksIntentParser,
  createMetalworksMessageAssistant,
  metalworksMessageReplyLimit,
} from "./message-assistant.js";
import { createMetalworksMessageStateModel, createMetalworksMessageStore } from "./message-store.js";
import { createMetalworksPhoneAccess, registerMetalworksPhoneAccess, registerMetalworksSmsInfo } from "./phone-access.js";
import { registerMetalworksVoice } from "./voice.js";
import { createMetalworksVoiceOutput } from "./voice-output.js";

export const METALWORKS_MESSAGES_WEBHOOK = "/webhooks/metalworks-crm/messages";
const e164 = /^\+[1-9]\d{6,14}$/;
const emailAddress = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const read = (env, key) => String(env[key] || "").trim();

export function metalworksMessagingConfig(env) {
  const smsEnabled = read(env, "CMWF_MESSAGES_ENABLED") === "1";
  const voiceEnabled = read(env, "CMWF_VOICE_ENABLED") === "1";
  if (!smsEnabled && !voiceEnabled) return null;
  const phone = read(env, "CMWF_MESSAGES_PHONE");
  const accountSid = read(env, "CMWF_MESSAGES_TWILIO_ACCOUNT_SID");
  const authToken = read(env, "CMWF_MESSAGES_TWILIO_AUTH_TOKEN");
  const serviceSid = read(env, "CMWF_MESSAGES_TWILIO_MESSAGING_SERVICE_SID");
  const privateKey = read(env, "CMWF_MESSAGES_ENCRYPTION_KEY");
  const key = Buffer.from(privateKey, "base64url");
  const reservedLines = ["COACH_WA_INBOX_PHONE", "TWILIO_SMS_FROM", "TWILIO_WHATSAPP_FROM", "WHATSAPP_CHEF_NUMBER"]
    .map((name) => read(env, name).replace(/\D/g, "")).filter(Boolean);
  if (!e164.test(phone) || reservedLines.includes(phone.slice(1)) || !/^AC[a-f0-9]{32}$/i.test(accountSid) ||
      (serviceSid && !/^MG[a-f0-9]{32}$/i.test(serviceSid)) || authToken.length < 16 ||
      key.length !== 32 || key.toString("base64url") !== privateKey) return null;

  let users;
  try { users = JSON.parse(read(env, "CMWF_MESSAGES_USERS_JSON")); }
  catch { return null; }
  if (!users || typeof users !== "object" || Array.isArray(users)) return null;

  const people = new Map();
  for (const [number, rawEmail] of Object.entries(users)) {
    const email = typeof rawEmail === "string" ? rawEmail.trim().toLowerCase() : "";
    if (!e164.test(number) || number === phone || !emailAddress.test(email)) return null;
    const grant = createHmac("sha256", key).update([accountSid, phone, number, email].join("\n")).digest("hex");
    people.set(number.slice(1), { user: { _id: email }, grant });
  }
  return people.size ? { phone: phone.slice(1), accountSid, authToken, serviceSid, key, people, smsEnabled, voiceEnabled } : null;
}

async function sendMetalworksMessage(config, to, text, fetchImpl = fetch) {
  const clipped = text.slice(0, metalworksMessageReplyLimit("SMS"));
  const body = new URLSearchParams({
    From: "+" + config.phone,
    To: to,
    Body: "Chicago Metal Works: " + clipped + "\nPara dejar de recibir SMS, responde STOP.",
    ValidityPeriod: "300",
    ...(config.serviceSid ? { MessagingServiceSid: config.serviceSid } : {}),
  });
  const response = await fetchImpl("https://api.twilio.com/2010-04-01/Accounts/" + config.accountSid + "/Messages.json", {
    method: "POST", body,
    headers: { Authorization: "Basic " + Buffer.from(config.accountSid + ":" + config.authToken).toString("base64") },
    signal: AbortSignal.timeout(10000), redirect: "error",
  });
  if (!response.ok) throw Object.assign(new Error("Twilio did not accept the message"), { status: response.status });
  const { sid } = await response.json();
  if (!/^(?:SM|MM)[a-f0-9]{32}$/i.test(sid || "")) throw new Error("Twilio did not return a message ID");
  return sid;
}

export function registerMetalworksMessaging(app, {
  mongoose, env = process.env, validate, getAllowedEmails, requireAuth, request, leads, activities,
  normalizePhone, labelStatus, formatDate, sourceLabel, getTodayRange,
}) {
  const publishedPhone = read(env, "CMWF_MESSAGES_PHONE");
  if (e164.test(publishedPhone) && typeof app.get === "function") registerMetalworksSmsInfo(app, publishedPhone);
  const config = metalworksMessagingConfig(env);
  const apiKey = read(env, "OPENAI_API_KEY");
  if (!config || !apiKey || typeof validate !== "function" || typeof requireAuth !== "function") return null;

  const jobs = config.smsEnabled ? createCoachSmsJobs(mongoose, "MetalworksMessageJob") : null;
  const states = createMetalworksMessageStateModel(mongoose);
  const access = createMetalworksPhoneAccess({ mongoose, key: config.key });
  const caller = (digits) => {
    const binding = config.people.get(digits);
    return binding && getAllowedEmails().includes(binding.user._id) ? binding : null;
  };
  const assistantOptions = {
    key: config.key, labelStatus, normalizePhone, formatDate, sourceLabel,
    activeActor: (digits, owner, grant) => {
      const binding = caller(digits);
      return Boolean(binding && binding.user._id === owner && binding.grant === grant);
    },
    store: createMetalworksMessageStore({
      leads, activities, states, key: config.key, normalizePhone, getTodayRange,
      transaction: (work) => mongoose.connection.transaction(work),
    }),
  };
  const validateRequest = (req) => validate(req, config.authToken);
  const voiceOutput = config.voiceEnabled && read(env, "CMWF_OPENAI_VOICE_ENABLED") === "1"
    ? createMetalworksVoiceOutput({ app, mongoose, key: config.key, apiKey }) : null;
  registerMetalworksPhoneAccess(app, {
    phone: publishedPhone, config, access, requireAuth,
    smsAvailable: config.smsEnabled, voiceAvailable: config.voiceEnabled,
  });
  if (config.voiceEnabled) {
    registerMetalworksVoice(app, {
      config, caller, access, voiceOutput, validate: validateRequest,
      answer: createMetalworksMessageAssistant({
        ...assistantOptions,
        parseIntent: createMetalworksIntentParser({ request, apiKey, timeoutMs: 8500, voice: true }),
      }),
    });
  }

  let inbox;
  if (jobs) {
    const answer = createMetalworksMessageAssistant({
      ...assistantOptions, parseIntent: createMetalworksIntentParser({ request, apiKey }),
    });
    inbox = createCoachSmsInbox({
      config, enabled: true, jobs, caller,
      webhookPath: METALWORKS_MESSAGES_WEBHOOK,
      validate: validateRequest,
      async answer(event, messageId) {
        if (/^ACTIVAR$/i.test(event.text)) {
          return "Solicitaste el alta para el asistente. La frecuencia depende de tus consultas. Pueden aplicar tarifas de mensajes y datos. Responde HELP para ayuda. Para completar el alta, abre Acceso telefónico en el CRM y envía ACTIVAR con tu código.";
        }
        const activation = /^ACTIVAR\s+(\d{8})$/i.exec(event.text);
        if (activation) {
          const valid = await access.consume("sms", event.grant, activation[1]);
          if (valid !== true) return "No pude verificar ese código. Revisa el código vigente o genera otro desde el CRM.";
          await access.enrollSms(event.grant);
          return "SMS activados para el asistente. La frecuencia depende de tus consultas. Pueden aplicar tarifas de mensajes y datos. Responde HELP para ayuda.";
        }
        if (!await access.hasSms(event.grant)) {
          return "Para activar tus SMS de Chicago Metal Works, entra a Acceso telefónico en el CRM y sigue las instrucciones.";
        }
        return answer(event, messageId);
      },
      async handleOptOut(digits) {
        const who = caller(digits);
        if (who) await access.revokeSms(who.grant);
      },
      send: (to, text) => sendMetalworksMessage(config, to, text),
      fallbackReply: "No pude consultar el CRM o verificar ese cambio. Revisa la ficha antes de volver a intentarlo.",
      logPrefix: "[cmwf-messages]",
    });
    inbox.register(app);
  }
  // Texts a team member from the assistant line, only if that phone belongs to them in the
  // CRM and they turned on the assistant's texts (ACTIVAR) and have not sent STOP.
  async function textTeamMember(number, text) {
    const binding = config.smsEnabled ? caller(String(number || "").replace(/\D/g, "")) : null;
    if (!binding) return { ok: false, reason: "not_on_assistant_line" };
    if (!await access.hasSms(binding.grant)) return { ok: false, reason: "sms_not_activated" };
    const sid = await sendMetalworksMessage(config, number, text);
    return { ok: true, sid };
  }

  return {
    textTeamMember,
    init: () => Promise.all([jobs?.init(), states.init(), access.init(), voiceOutput?.init()]),
    canUsePhone: (email) => [...config.people.values()].some(({ user }) => user._id === String(email || "").toLowerCase()),
    start: () => inbox?.start(),
    stop: () => inbox?.stop(),
    busy: () => Boolean(inbox?.busy()),
  };
}
