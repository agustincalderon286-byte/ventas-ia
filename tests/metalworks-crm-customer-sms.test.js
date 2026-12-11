import assert from "node:assert/strict";
import test from "node:test";
import { customerSmsCommand, registerMetalworksCustomerSms } from "../src/metalworks-crm/customer-sms.js";

const number = "+17083406162";
const recipient = "+13125550101";
const account = "AC" + "1".repeat(32);
const service = "MG" + "2".repeat(32);
const smsId = "SM" + "3".repeat(32);
const requestId = "00000000-1111-2222-3333-444444444444";
const webhook = "/webhooks/metalworks-crm/customer-sms";
const thread = "/api/metalworks-crm/leads/:leadId/customer-sms";

function setup({ contact = null, sendEnabled = true, deps = {}, items = [], env = {} } = {}) {
  const handlers = new Map();
  const app = {
    get: (path, ...entries) => handlers.set("get " + path, entries.at(-1)),
    post: (path, ...entries) => handlers.set("post " + path, entries.at(-1)),
  };
  const writes = [];
  const sent = [];
  const store = {
    MetalworksCustomerSmsContact: {
      findById: () => ({ lean: async () => contact }),
      updateOne: async (filter, update) => { writes.push({ filter, update }); return { matchedCount: 1 }; },
    },
    MetalworksCustomerSmsMessage: {
      create: async (created) => { writes.push(created); },
      updateOne: async (filter, update) => { writes.push({ filter, update }); return { matchedCount: 1 }; },
      find: () => ({ select: () => ({ sort: () => ({ limit: () => ({ lean: async () => items.slice() }) }) }) }),
    },
  };
  const mongoose = {
    models: store,
    Schema: class { index() {} },
    connection: { transaction: (handler) => handler({}) },
    Types: { ObjectId: { isValid: () => true } },
  };
  const registered = registerMetalworksCustomerSms(app, {
    mongoose,
    leads: {
      findById: () => ({ select: () => ({ lean: async () => ({ phone: recipient.slice(2), status: "new" }) }) }),
      updateOne: async (...args) => { writes.push(args); },
    },
    requireAuth: async (_req, res) => res.session ? { email: "staff@example.test" } : res.sendStatus(401) && null,
    validate: (req) => req.signatureValid,
    findOpenLead: async () => ({ _id: "lead" }),
    env: {
      CMWF_MESSAGES_TWILIO_ACCOUNT_SID: account,
      CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "a".repeat(32),
      CMWF_CUSTOMER_SMS_PHONE: number,
      CMWF_CUSTOMER_SMS_SERVICE_SID: service,
      CMWF_CUSTOMER_SMS_SEND_ENABLED: sendEnabled ? "1" : "0",
      ...env,
    },
    fetchImpl: async (_url, { body }) => {
      sent.push(Object.fromEntries(body));
      return { ok: true, json: async () => ({ sid: smsId }) };
    },
    ...deps,
  });
  async function invoke(route, request, session = false) {
    const response = {
      code: 200, session,
      status(code) { this.code = code; return this; },
      sendStatus(code) { return this.status(code); },
      type() { return this; },
      send(body) { this.body = body; return this; },
      json(body) { return this.send(body); },
    };
    await handlers.get(route)({ params: { leadId: "lead" }, ...request }, response);
    return response;
  }
  return { invoke, sent, writes, registered, store };
}

test("customer SMS only accepts validated incoming webhooks for the customer line", async () => {
  const { invoke, writes } = setup();
  const body = { AccountSid: account, To: number, From: recipient, MessageSid: smsId, Body: "START" };
  assert.equal((await invoke("post " + webhook, { body })).code, 403);
  assert.equal((await invoke("post " + webhook, { body: { ...body, To: "+13125550102" }, signatureValid: true })).code, 403);
  assert.equal(writes.length, 0);
  assert.equal((await invoke("post " + webhook, { body, signatureValid: true })).code, 200);
  assert.equal(writes[1].update.$set.optedOut, false);
  assert.ok(writes[1].update.$set.optInAt instanceof Date);
  assert.equal(customerSmsCommand("yes"), "message");
  assert.equal(customerSmsCommand("stop"), "stop");
});

test("customer SMS sends only with CRM session, enabled sender, matching phone and opt-in", async () => {
  const body = { message: "Your railing estimate is ready.", recipient, requestId };
  const optedIn = { optInAt: new Date(), optedOut: false };
  const { invoke, sent } = setup({ contact: optedIn });
  assert.equal((await invoke("post " + thread, { body })).code, 401);
  assert.equal((await invoke("post " + thread, { body: { ...body, recipient: "+13125550102" } }, true)).code, 409);
  assert.equal((await setup({ contact: { optedOut: true } }).invoke("post " + thread, { body }, true)).code, 409);
  assert.equal((await setup({ contact: optedIn, sendEnabled: false }).invoke("post " + thread, { body }, true)).code, 503);
  assert.equal(sent.length, 0);
  assert.equal((await invoke("post " + thread, { body }, true)).body.status, "accepted");
  assert.equal(sent[0].From, number);
  assert.equal(sent[0].MessagingServiceSid, service);
  assert.equal(sent[0].To, recipient);
  assert.match(sent[0].Body, /Reply STOP to opt out/);
});

test("photos texted in are copied into the lead and linked to the message", async () => {
  const saved = [];
  const activity = [];
  const fetched = [];
  const mediaUrl = `https://api.twilio.com/2010-04-01/Accounts/${account}/Messages/${smsId}/Media/ME${"4".repeat(32)}`;
  const { invoke, writes } = setup({ deps: {
    assets: { create: async (doc) => { saved.push(doc); return { _id: "asset" + saved.length }; } },
    appendActivity: async (entry) => { activity.push(entry); },
    fetchImpl: async (url, options) => {
      fetched.push({ url, auth: options.headers.Authorization });
      return { ok: true, arrayBuffer: async () => new Uint8Array([1, 2, 3]).buffer };
    },
  } });
  const body = {
    AccountSid: account, To: number, From: recipient, MessageSid: "MM" + "5".repeat(32), Body: "", NumMedia: "3",
    MediaUrl0: mediaUrl, MediaContentType0: "image/jpeg",
    MediaUrl1: "https://example.test/not-twilio.jpg", MediaContentType1: "image/jpeg",
    MediaUrl2: mediaUrl, MediaContentType2: "text/vcard",
  };
  assert.equal((await invoke("post " + webhook, { body, signatureValid: true })).code, 200);
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(fetched.length, 1);
  assert.match(fetched[0].auth, /^Basic /);
  assert.equal(saved.length, 1);
  assert.equal(saved[0].leadId, "lead");
  assert.equal(saved[0].sourceType, "customer_sms");
  assert.equal(saved[0].mimeType, "image/jpeg");
  assert.ok(writes.some((entry) => entry.update?.$set?.media?.[0] === "asset1"));
  assert.equal(activity[0].title, "Foto recibida por texto");
});

test("the thread names who wrote each message without exposing staff emails", async () => {
  const items = [
    { _id: "a", direction: "incoming", text: "Hola", status: "received", createdAt: new Date(1) },
    { _id: "b", direction: "outgoing", text: "Gracias", status: "delivered", actor: "staff@example.test", createdAt: new Date(2) },
    { _id: "c", direction: "outgoing", text: "Listo", status: "sent", actor: "staff@example.test", agent: "Atlas", media: ["x1"], createdAt: new Date(3) },
  ].reverse();
  const { invoke } = setup({ items, deps: { staffName: (email) => email === "staff@example.test" ? "Rigo" : "" } });
  const { body } = await invoke("get " + thread, {}, true);
  assert.deepEqual(body.messages.map((item) => item.sender), ["", "Rigo", "Atlas"]);
  assert.equal(body.messages[2].media[0].url, "/api/metalworks-crm/assets/x1/content");
  assert.ok(!JSON.stringify(body).includes("staff@example.test"));
});

test("assistants read and send on the same thread through the v1 API", async () => {
  const optedIn = { optInAt: new Date(), optedOut: false };
  const { invoke, sent, writes } = setup({ contact: optedIn });
  const api = "/api/metalworks-crm/v1/leads/:leadId/sms";
  const body = { message: "Le confirmo la cita del sábado.", recipient, requestId };
  const result = await invoke("post " + api, { body, metalworksApiKey: { id: "k1", label: "Atlas" } }, true);
  assert.equal(result.body.status, "accepted");
  assert.equal(sent.length, 1);
  assert.equal(writes.find((entry) => entry.direction === "outgoing").agent, "Atlas");
  assert.equal((await invoke("get " + api, {}, true)).body.enabled, true);
});

test("a customer who texted first can get a reply only once the reply rule is turned on", async () => {
  const texted = { lastInboundAt: new Date(), optedOut: false };
  const body = { message: "Gracias por las fotos.", recipient, requestId };
  const off = setup({ contact: texted });
  assert.equal((await off.invoke("get " + thread, {}, true)).body.hasConsent, false);
  assert.equal((await off.invoke("post " + thread, { body }, true)).code, 409);
  const on = setup({ contact: texted, env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } });
  const view = (await on.invoke("get " + thread, {}, true)).body;
  assert.equal(view.hasConsent, true);
  assert.equal(view.replyToInbound, true);
  assert.equal((await on.invoke("post " + thread, { body }, true)).body.status, "accepted");
  const stopped = setup({ contact: { ...texted, optedOut: true }, env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } });
  assert.equal((await stopped.invoke("post " + thread, { body }, true)).code, 409);
});

test("the website form box records consent with its wording but never undoes STOP", async () => {
  const { registered, writes } = setup();
  const text = "I agree to receive texts from Chicago Metal Works & Fencing about my request. Reply STOP to opt out.";
  assert.equal(await registered.recordFormConsent("(312) 555-0101", { text }), true);
  const saved = writes.at(-1);
  assert.equal(saved.filter._id, recipient);
  assert.deepEqual(saved.filter.optedOut, { $ne: true });
  assert.equal(saved.update.$set.optInSource, "website_form");
  assert.equal(saved.update.$set.optInText, text);
  assert.equal(await registered.recordFormConsent("(312) 555-0101", { text: "" }), false);
  assert.equal(await registered.recordFormConsent("12", { text }), false);
});
