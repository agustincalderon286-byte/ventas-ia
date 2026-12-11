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

function setup({ contact = null, sendEnabled = true } = {}) {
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
      updateOne: async (filter, update) => { writes.push({ filter, update }); },
    },
    MetalworksCustomerSmsMessage: {
      create: async (items) => { writes.push(items); },
      updateOne: async (filter, update) => { writes.push({ filter, update }); return { matchedCount: 1 }; },
    },
  };
  const mongoose = {
    models: store,
    Schema: class { index() {} },
    connection: { transaction: (handler) => handler({}) },
    Types: { ObjectId: { isValid: () => true } },
  };
  registerMetalworksCustomerSms(app, {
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
    },
    fetchImpl: async (_url, { body }) => {
      sent.push(Object.fromEntries(body));
      return { ok: true, json: async () => ({ sid: smsId }) };
    },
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
  return { invoke, sent, writes };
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
