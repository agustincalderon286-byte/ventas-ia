import { createHmac } from "node:crypto";

import { createCoachSmsInbox, createCoachSmsJobs } from "../coach-sms-inbox.js";
import {
  createMetalworksIntentParser,
  createMetalworksMessageAssistant,
  metalworksMessageReplyLimit,
} from "./message-assistant.js";
import { createMetalworksMessageStateModel, createMetalworksMessageStore } from "./message-store.js";

export const METALWORKS_MESSAGES_WEBHOOK = "/webhooks/metalworks-crm/messages";
const e164 = /^\+[1-9]\d{6,14}$/;
const emailAddress = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const read = (env, key) => String(env[key] || "").trim();

export function metalworksMessagingConfig(env) {
  if (read(env, "CMWF_MESSAGES_ENABLED") !== "1") return null;
  const phone = read(env, "CMWF_MESSAGES_PHONE");
  const accountSid = read(env, "CMWF_MESSAGES_TWILIO_ACCOUNT_SID");
  const authToken = read(env, "CMWF_MESSAGES_TWILIO_AUTH_TOKEN");
  const privateKey = read(env, "CMWF_MESSAGES_ENCRYPTION_KEY");
  const key = Buffer.from(privateKey, "base64url");
  const reservedLines = ["COACH_WA_INBOX_PHONE", "TWILIO_SMS_FROM", "TWILIO_WHATSAPP_FROM", "WHATSAPP_CHEF_NUMBER"]
    .map((name) => read(env, name).replace(/\D/g, "")).filter(Boolean);
  if (!e164.test(phone) || reservedLines.includes(phone.slice(1)) || !/^AC[a-f0-9]{32}$/i.test(accountSid) ||
      authToken.length < 16 || key.length !== 32 || key.toString("base64url") !== privateKey) return null;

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
  return people.size ? { phone: phone.slice(1), accountSid, authToken, key, people } : null;
}

async function sendMetalworksMessage(config, to, text, fetchImpl = fetch) {
  const prefix = to.startsWith("whatsapp:") ? "whatsapp:" : "";
  const clipped = text.slice(0, metalworksMessageReplyLimit(prefix ? "WhatsApp" : "SMS"));
  const body = new URLSearchParams({
    From: prefix + "+" + config.phone,
    To: to,
    Body: prefix ? clipped : clipped + "\nPara dejar de recibir SMS, responde STOP.",
    ...(prefix ? {} : { ValidityPeriod: "300" }),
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
  mongoose, env = process.env, validate, getAllowedEmails, request, leads, activities,
  normalizePhone, labelStatus, formatDate, sourceLabel, getTodayRange,
}) {
  const config = metalworksMessagingConfig(env);
  const apiKey = read(env, "OPENAI_API_KEY");
  if (!config || !apiKey || typeof validate !== "function") return null;

  const jobs = createCoachSmsJobs(mongoose, "MetalworksMessageJob");
  const states = createMetalworksMessageStateModel(mongoose);
  const caller = (digits) => {
    const binding = config.people.get(digits);
    return binding && getAllowedEmails().includes(binding.user._id) ? binding : null;
  };
  const answer = createMetalworksMessageAssistant({
    key: config.key, labelStatus, normalizePhone, formatDate, sourceLabel,
    activeActor: (digits, owner, grant) => {
      const binding = caller(digits);
      return Boolean(binding && binding.user._id === owner && binding.grant === grant);
    },
    parseIntent: createMetalworksIntentParser({ request, apiKey }),
    store: createMetalworksMessageStore({
      leads, activities, states, key: config.key, normalizePhone, getTodayRange,
      transaction: (work) => mongoose.connection.transaction(work),
    }),
  });
  const inbox = createCoachSmsInbox({
    config, enabled: true, jobs, caller, answer,
    webhookPath: METALWORKS_MESSAGES_WEBHOOK, acceptWhatsApp: true,
    validate: (req) => validate(req, config.authToken),
    send: (to, text) => sendMetalworksMessage(config, to, text),
    fallbackReply: "No pude consultar el CRM o verificar ese cambio. Revisa la ficha antes de volver a intentarlo.",
    logPrefix: "[cmwf-messages]",
  });
  inbox.register(app);
  return {
    init: () => Promise.all([jobs.init(), states.init()]),
    start: inbox.start,
    stop: inbox.stop,
    busy: inbox.busy,
  };
}
