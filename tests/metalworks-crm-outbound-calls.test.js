import assert from "node:assert/strict";
import test from "node:test";
import { CALL_STAFF, normalizeCustomerPhone, registerMetalworksCustomerCalls } from "../src/metalworks-crm/customer-calls.js";

const hook = "/webhooks/metalworks-crm/customer-calls";
const api = "/api/metalworks-crm/leads/:leadId/customer-calls/outbound";
const business = "+13125550104";
const forward = "+13125550102";
const internal = "+13125550103";
const customer = "+13125550177";
const account = "AC" + "c".repeat(32);
const parent = "CA" + "d".repeat(32);
const child = "CA" + "e".repeat(32);
const leadId = "a".repeat(24);
const staffPhone = CALL_STAFF.rigoberto.phone;

function setup({ leadPhone = "3125550177" } = {}) {
  const routes = new Map();
  const twilio = [];
  const leadWrites = [];
  const records = new Map();
  const matches = (doc, query) => Object.entries(query).every(([key, value]) => {
    if (value && typeof value === "object" && "$exists" in value) return (doc[key] !== undefined) === value.$exists;
    if (value && typeof value === "object" && "$gt" in value) return doc[key] > value.$gt;
    return doc[key] === value;
  });
  const find = (query) => [...records.values()].find((doc) => matches(doc, query)) || null;
  const model = {
    updateOne: async (query, update, options = {}) => {
      const doc = find(query);
      if (doc) Object.assign(doc, update.$set);
      else if (options.upsert) records.set(query._id, { _id: query._id, ...update.$setOnInsert });
    },
    findOne: (query) => ({ lean: async () => find(query) }),
    findOneAndUpdate: async (query, update) => {
      const doc = find(query);
      if (!doc) return null;
      const before = { ...doc };
      Object.assign(doc, update.$set);
      return before;
    },
  };
  class Schema { static Types = { ObjectId: "ObjectId" }; index() {} }
  registerMetalworksCustomerCalls({
    post: (route, handler) => routes.set(route, handler),
    get: (route, handler) => routes.set(route, handler),
  }, {
    mongoose: { Schema, Types: { ObjectId: { isValid: (id) => /^[a-f0-9]{24}$/.test(id) } }, models: { MetalworksCustomerCall: model } },
    leads: {
      findById: () => ({ select: () => ({ lean: async () => ({ phone: leadPhone, fullName: "Maria <Lopez>" }) }) }),
      updateOne: async (...args) => { leadWrites.push(args); },
    },
    validate: (req) => req.signed === true,
    requireAuth: async (req, res) => req.session ? { email: "staff@example.test" } : (res.sendStatus(401), null),
    env: {
      NODE_ENV: "test", CMWF_CUSTOMER_SMS_PHONE: business, CMWF_CUSTOMER_CALL_FORWARD_TO: forward,
      CMWF_MESSAGES_PHONE: internal, CMWF_MESSAGES_TWILIO_ACCOUNT_SID: account,
      CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "dummy-auth-token", OPENAI_API_KEY: "dummy-api-key",
    },
    fetchImpl: async (url, options) => {
      twilio.push({ url, body: Object.fromEntries(options.body) });
      return { ok: true, json: async () => ({ sid: parent }) };
    },
  });
  function respond() {
    return {
      code: 200, headers: {}, type() { return this; }, set() { return this; },
      send(value) { this.xml = value; return this; }, json(value) { this.body = value; return this; },
      status(code) { this.code = code; return this; }, sendStatus(code) { this.code = code; return this; },
    };
  }
  async function start(body, session = true) {
    const res = respond();
    await routes.get(api)({ params: { leadId }, body, session }, res);
    return res;
  }
  async function hit(route, body, params = {}, signed = true) {
    const res = respond();
    await routes.get(hook + route)({ params, signed, body: { AccountSid: account, ...body } }, res);
    return res;
  }
  return { start, hit, twilio, records, leadWrites };
}

test("customer phones are normalized and only real US numbers pass", () => {
  assert.equal(normalizeCustomerPhone("(312) 555-0177"), customer);
  assert.equal(normalizeCustomerPhone("13125550177"), customer);
  assert.equal(normalizeCustomerPhone("555-0177"), "");
});

test("Llamar needs a session, a known staff cell and a customer phone that is not ours", async () => {
  const calls = setup();
  assert.equal((await calls.start({ staff: "rigoberto" }, false)).code, 401);
  assert.equal((await calls.start({ staff: "+13125550999" })).code, 400);
  assert.equal((await setup({ leadPhone: "" }).start({ staff: "rigoberto" })).code, 409);
  assert.equal((await setup({ leadPhone: staffPhone }).start({ staff: "rigoberto" })).code, 409);
  assert.equal(calls.twilio.length, 0);
});

test("the business line rings the staff cell first, then dials the customer after a keypress", async () => {
  const calls = setup();
  const started = await calls.start({ staff: "rigoberto" });
  assert.deepEqual(started.body, { ok: true, staffName: "Rigoberto" });
  assert.match(calls.twilio[0].url, /\/Calls\.json$/);
  assert.equal(calls.twilio[0].body.To, staffPhone);
  assert.equal(calls.twilio[0].body.From, business);
  assert.equal(calls.records.get(parent).direction, "outbound");
  assert.equal(calls.records.get(parent).phone, customer);
  assert.equal((await calls.start({ staff: "rigoberto" })).code, 429);

  const staffLeg = { From: business, To: staffPhone, CallSid: parent };
  assert.equal((await calls.hit("/outbound/answer", staffLeg, {}, false)).code, 403);
  assert.equal((await calls.hit("/outbound/answer", { ...staffLeg, To: "+13125550999" })).code, 403);
  const answer = await calls.hit("/outbound/answer", staffLeg);
  assert.match(answer.xml, /<Gather[^>]*numDigits="1"[^>]*\/outbound\/connect/);
  assert.match(answer.xml, /Maria &#60;Lopez&#62;/);
  assert.match(answer.xml, /se grabará/);

  const connect = await calls.hit("/outbound/connect", { ...staffLeg, Digits: "1" });
  assert.match(connect.xml, new RegExp(`<Dial callerId="\\${business}"`));
  assert.match(connect.xml, new RegExp(`/outbound/customer/${parent}"[^>]*>\\${customer}</Number>`));
  // A second keypress cannot dial the customer twice.
  assert.doesNotMatch((await calls.hit("/outbound/connect", { ...staffLeg, Digits: "1" })).xml, /<Dial/);

  const customerLeg = { From: business, To: customer, CallSid: child };
  assert.equal((await calls.hit("/outbound/customer/:sid", { ...customerLeg, To: "+13125550999" }, { sid: parent })).code, 403);
  const notice = await calls.hit("/outbound/customer/:sid", customerLeg, { sid: parent });
  assert.match(notice.xml, /caller-short\.wav<\/Play><Gather[^>]*\/outbound\/record\//);
  assert.equal(calls.twilio.length, 1, "no recording before the customer heard the notice");

  await calls.hit("/outbound/record/:sid", customerLeg, { sid: parent });
  assert.match(calls.twilio[1].url, new RegExp(`/Calls/${parent}/Recordings\\.json$`));
  assert.ok(calls.records.get(parent).staffNoticeCompletedAt instanceof Date);
  await calls.hit("/outbound/record/:sid", customerLeg, { sid: parent });
  assert.equal(calls.twilio.length, 2, "recording starts once");

  const ended = await calls.hit("/outbound/ended", { ...staffLeg, DialCallStatus: "completed", DialCallDuration: "95" });
  assert.equal(ended.xml, "<Response></Response>");
  assert.equal(calls.records.get(parent).callStatus, "completed");
  assert.equal(calls.records.get(parent).duration, 95);
  assert.ok(calls.leadWrites[0][1].$set.lastContactAt instanceof Date);
});

test("a staff member who never answers leaves no call to the customer", async () => {
  const calls = setup();
  await calls.start({ staff: "daniel" });
  const staffLeg = { From: business, To: CALL_STAFF.daniel.phone, CallSid: parent };
  await calls.hit("/outbound/status", { ...staffLeg, CallStatus: "no-answer" });
  assert.equal(calls.records.get(parent).callStatus, "staff-no-answer");
  assert.doesNotMatch((await calls.hit("/outbound/connect", { ...staffLeg, Digits: "1" })).xml, /<Dial/);
  const noAnswer = await calls.hit("/outbound/ended", { ...staffLeg, DialCallStatus: "no-answer" });
  assert.match(noAnswer.xml, /no contestó/);
});
