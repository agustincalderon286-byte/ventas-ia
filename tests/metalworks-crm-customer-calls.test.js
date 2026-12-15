import assert from "node:assert/strict";
import test from "node:test";
import { buildCustomerCallPushCopy, findApplicantLeadId, registerMetalworksCustomerCalls } from "../src/metalworks-crm/customer-calls.js";

const hook = "/webhooks/metalworks-crm/customer-calls";
const sender = "+13125550101";
const staff = "+13125550102";
const internal = "+13125550103";
const business = "+13125550104";
const callId = "CA" + "a".repeat(32);
const staffCall = "CA" + "b".repeat(32);
const account = "AC" + "c".repeat(32);

function setup({ forward = staff, permitted = true } = {}) {
  const routes = new Map();
  const writes = [];
  const twilioRequests = [];
  let state = {};
  class Schema { static Types = { ObjectId: "ObjectId" }; index() {} }
  const model = {
    updateOne: async (_filter, update) => {
      state = { ...state, ...update.$setOnInsert, ...update.$set };
      writes.push(update);
    },
    findById: () => ({ select: () => ({ lean: async () => state }) }),
    findOneAndUpdate: async (query, update) => {
      assert.equal(query._id, callId);
      if (!state.noticeCompletedAt || state.recordingRequestedAt) return null;
      state = { ...state, ...update.$set };
      return state;
    },
  };
  registerMetalworksCustomerCalls({
    post: (r, handler) => routes.set(r, handler),
    get: (r, handler) => routes.set(r, handler),
  }, {
    mongoose: { Schema, models: { MetalworksCustomerCall: model } },
    validate: (req) => req.signed === true,
    requireAuth: (_req, res) => permitted || (res.sendStatus(401), false),
    env: {
      NODE_ENV: "test", CMWF_CUSTOMER_SMS_PHONE: business, CMWF_CUSTOMER_CALL_FORWARD_TO: forward,
      CMWF_MESSAGES_PHONE: internal, CMWF_MESSAGES_TWILIO_ACCOUNT_SID: account,
      CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "dummy-auth-token", OPENAI_API_KEY: "dummy-api-key",
    },
    fetchImpl: async (url, options) => {
      twilioRequests.push({ url, body: Object.fromEntries(options.body) });
      return { ok: true };
    },
  });
  async function call(route, { to = business, sid = callId, signed = true } = {}) {
    const response = {
      status: 200, type() { return this; }, send(value) { this.xml = value; return this; },
      sendStatus(code) { this.status = code; return this; },
    };
    await routes.get(route)({ params: { sid: callId }, signed, body: { AccountSid: account, To: to, From: sender, CallSid: sid } }, response);
    return response;
  }
  return { call, writes, twilioRequests };
}

test("customer call routes keep the internal assistant line and unsigned requests out", async () => {
  const testCall = setup();
  assert.equal((await testCall.call(hook, { signed: false })).status, 403);
  assert.equal((await testCall.call(hook, { to: internal })).status, 403);
  assert.equal((await setup({ forward: business }).call(hook)).status, 403);
  assert.equal(testCall.writes.length, 0);
  assert.equal(testCall.twilioRequests.length, 0);
});

test("each notice finishes before recording starts and the staff needs no keypress", async () => {
  const testCall = setup();
  const opening = await testCall.call(hook);
  assert.match(opening.xml, /<Play>.*\/caller-short\.wav<\/Play><Pause length="3"\/><Redirect method="POST">.*\/connect\/short<\/Redirect>/);
  assert.doesNotMatch(opening.xml, /<Dial|<Record/);
  assert.equal(testCall.writes.length, 0);

  const staffLeg = { to: staff, sid: staffCall };
  assert.equal((await testCall.call(hook + "/staff/:sid", staffLeg)).status, 403);
  await testCall.call(hook + "/record/:sid", staffLeg);
  assert.equal(testCall.twilioRequests.length, 0);
  const connect = await testCall.call(hook + "/connect/short");
  assert.equal(testCall.writes[0].$setOnInsert.notice, "This call will be recorded for training and follow-up.");
  assert.match(connect.xml, /<Dial.*<Number.*\/staff/);
  assert.doesNotMatch(connect.xml, / record=/);
  assert.equal(testCall.twilioRequests.length, 0);

  const staffNotice = await testCall.call(hook + "/staff/:sid", staffLeg);
  assert.match(staffNotice.xml, /<Play>.*\/staff\.wav<\/Play><Gather.*actionOnEmptyResult="true".*\/record/);
  await testCall.call(hook + "/record/:sid", staffLeg);
  await testCall.call(hook + "/record/:sid", staffLeg);
  assert.equal(testCall.twilioRequests.length, 1);
  assert.ok(testCall.twilioRequests[0].url.endsWith(`/Calls/${callId}/Recordings.json`));
  assert.equal(testCall.twilioRequests[0].body.RecordingTrack, "both");
});

test("calls in progress retain the previous notice text", async () => {
  const testCall = setup();
  const connect = await testCall.call(hook + "/connect");
  assert.match(connect.xml, /<Dial/);
  assert.match(testCall.writes[0].$setOnInsert.notice, /recorded and transcribed/);
});

function missedSetup({ fallback = "+13125550105", ring, notifyTeam } = {}) {
  const routes = new Map();
  const activities = [];
  const alerts = [];
  const created = [];
  let state = { phone: sender, noticeCompletedAt: new Date() };
  class Schema { static Types = { ObjectId: "ObjectId" }; index() {} }
  const lean = async () => state;
  const model = {
    updateOne: async (filter, update) => {
      if (filter.receptionist && state.receptionist !== filter.receptionist) return;
      state = { ...state, ...update.$set };
    },
    findById: () => ({ select: () => ({ lean }), session: () => ({ lean }) }),
  };
  registerMetalworksCustomerCalls({
    post: (r, handler) => routes.set(r, handler),
    get: (r, handler) => routes.set(r, handler),
  }, {
    mongoose: {
      Schema, models: { MetalworksCustomerCall: model },
      connection: { transaction: async (work) => work("session") },
    },
    leads: {
      create: async ([lead]) => { created.push(lead); return [{ _id: "lead-1" }]; },
      updateOne: async () => {},
    },
    findOpenLead: async () => null,
    appendActivity: async (activity) => { activities.push(activity); },
    notifyTeam: notifyTeam || (async (alert) => { alerts.push(alert); }),
    validate: (req) => req.signed === true,
    requireAuth: () => true,
    env: {
      NODE_ENV: "test", CMWF_CUSTOMER_SMS_PHONE: business, CMWF_CUSTOMER_CALL_FORWARD_TO: staff,
      CMWF_MESSAGES_PHONE: internal, CMWF_MESSAGES_TWILIO_ACCOUNT_SID: account,
      CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "dummy-auth-token", OPENAI_API_KEY: "dummy-api-key",
      ...(fallback ? { CMWF_CUSTOMER_CALL_FALLBACK_TO: fallback } : {}),
      ...(ring ? { CMWF_CUSTOMER_CALL_RING_SECONDS: ring } : {}),
    },
    fetchImpl: async () => ({ ok: true }),
  });
  async function call(route, body = {}) {
    const response = {
      status: 200, type() { return this; }, send(value) { this.xml = value; return this; },
      sendStatus(code) { this.status = code; return this; },
    };
    await routes.get(route)({ params: {}, signed: true, body: { AccountSid: account, To: business, From: sender, CallSid: callId, ...body } }, response);
    return response;
  }
  return { call, activities, alerts, created, state: () => state };
}

test("the forward phone rings briefly so its own voicemail cannot take the call", async () => {
  assert.match((await missedSetup().call(hook + "/connect/short")).xml, /<Dial timeout="15" /);
  assert.match((await missedSetup({ ring: "22" }).call(hook + "/connect/short")).xml, /<Dial timeout="22" /);
  assert.match((await missedSetup({ ring: "90" }).call(hook + "/connect/short")).xml, /<Dial timeout="30" /);
});

test("an unanswered call goes to the receptionist with no keypress and stays as a missed call", async () => {
  const testCall = missedSetup();
  const ended = await testCall.call(hook + "/ended", { DialCallStatus: "no-answer" });
  assert.match(ended.xml, /^<Response><Dial timeout="40" action="[^"]*\/receptionist-ended" method="POST"><Number>\+13125550105<\/Number><\/Dial><\/Response>$/);
  assert.doesNotMatch(ended.xml, /Gather|Record|unavailable/);
  assert.equal(testCall.state().receptionist, "transferred");
  assert.equal(testCall.state().callStatus, "no-answer");
  assert.equal(testCall.created.length, 1);
  assert.equal(testCall.activities.length, 1);
  assert.equal(testCall.activities[0].title, "Llamada perdida");
  assert.match(testCall.activities[0].body, /recepcionista virtual/);
  assert.equal(testCall.activities[0].externalEventKey, `twilio:customer-call-missed:${callId}`);

  const done = await testCall.call(hook + "/receptionist-ended", { DialCallStatus: "completed" });
  assert.equal(done.xml, "<Response></Response>");
  assert.equal(testCall.state().receptionist, "answered");
});

test("without a receptionist, or when the caller hangs up, the call is still marked missed", async () => {
  const alone = missedSetup({ fallback: "" });
  const ended = await alone.call(hook + "/ended", { DialCallStatus: "no-answer" });
  assert.match(ended.xml, /unavailable\.wav/);
  assert.doesNotMatch(ended.xml, /<Dial/);
  assert.equal(alone.state().receptionist, undefined);
  assert.equal(alone.activities[0].body, "Nadie contestó. Hay que regresar la llamada.");

  const gone = missedSetup();
  const canceled = await gone.call(hook + "/ended", { DialCallStatus: "canceled" });
  assert.doesNotMatch(canceled.xml, /<Dial/);
  assert.equal(gone.activities[0].title, "Llamada perdida");

  const answered = missedSetup();
  assert.equal((await answered.call(hook + "/ended", { DialCallStatus: "completed" })).xml, "<Response></Response>");
  assert.equal(answered.activities.length, 0);
});

test("the receptionist number cannot be the business, forward or assistant line", async () => {
  for (const fallback of [business, staff, internal, "+1555"]) {
    const testCall = missedSetup({ fallback });
    assert.doesNotMatch((await testCall.call(hook + "/ended", { DialCallStatus: "no-answer" })).xml, /<Dial/);
  }
});

const settle = () => new Promise((resolve) => setImmediate(resolve));

test("every call to the business line alerts the team's phones, answered or missed", async () => {
  const toSofia = missedSetup();
  await toSofia.call(hook + "/ended", { DialCallStatus: "no-answer" });
  await settle();
  assert.deepEqual(toSofia.alerts, [{ leadId: "lead-1", kind: "receptionist", created: true }]);

  const answered = missedSetup();
  await answered.call(hook + "/ended", { DialCallStatus: "completed", DialCallDuration: "95" });
  await settle();
  assert.equal(answered.alerts.length, 1);
  assert.equal(answered.alerts[0].kind, "answered");
  assert.equal(answered.alerts[0].duration, 95);

  const hungUp = missedSetup();
  await hungUp.call(hook + "/ended", { DialCallStatus: "canceled" });
  await settle();
  assert.equal(hungUp.alerts[0].kind, "missed");
});

test("a failed alert never changes what Twilio hears", async () => {
  const broken = missedSetup({ notifyTeam: async () => { throw new Error("push down"); } });
  const ended = await broken.call(hook + "/ended", { DialCallStatus: "no-answer" });
  await settle();
  assert.match(ended.xml, /<Dial timeout="40"/);
  assert.equal(broken.state().receptionist, "transferred");
});

test("call alerts say who called and what happened, in Spanish", () => {
  assert.deepEqual(buildCustomerCallPushCopy({
    fullName: "Caller +13125550101", phone: "+13125550101", kind: "receptionist", created: true,
  }), { title: "Llamada perdida de (312) 555-0101", body: "Lead nuevo. Nadie contestó y pasó a Sofía. Hay que regresarla." });
  assert.deepEqual(buildCustomerCallPushCopy({
    fullName: "María López", kind: "answered", duration: 95, staffName: "Rigoberto",
  }), { title: "Llamada de María López", body: "Contestó Rigoberto (2 min)." });
  assert.equal(buildCustomerCallPushCopy({ kind: "answered", duration: 10 }).body, "Contestó el celular (10 s).");
  assert.equal(buildCustomerCallPushCopy({ kind: "missed" }).title, "Llamada perdida de número privado");
  const sofia = buildCustomerCallPushCopy({ phone: "3125550101", kind: "receptionist-summary", summary: "x".repeat(200) });
  assert.equal(sofia.title, "Sofía habló con (312) 555-0101");
  assert.equal(sofia.body.length, 120);
});

test("a candidate's calls are found under the lead it was moved from, even for older candidates", async () => {
  const leadA = "a".repeat(24);
  const leadB = "b".repeat(24);
  const chain = (value) => ({ select: () => ({ lean: async () => value }), sort: () => chain(value), lean: async () => value });
  const callQueries = [];
  const mongoose = {
    Types: { ObjectId: { isValid: (value) => /^[0-9a-f]{24}$/i.test(String(value)) } },
    models: { MetalworksCustomerCall: { findOne: (filter) => { callQueries.push(filter); return chain({ leadId: leadB }); } } },
  };
  const noActivity = { findOne: () => chain(null) };
  assert.equal(await findApplicantLeadId({ mongoose, activities: noActivity, applicant: { _id: "x", fromLeadId: leadA } }), leadA);
  const moved = { findOne: () => chain({ meta: { fromLeadId: leadA } }) };
  assert.equal(await findApplicantLeadId({ mongoose, activities: moved, applicant: { _id: "x" } }), leadA);
  assert.equal(await findApplicantLeadId({ mongoose, activities: noActivity, applicant: { _id: "x", phone: "3125550101" } }), leadB);
  assert.equal(callQueries[0].phone, "+13125550101");
  assert.equal(await findApplicantLeadId({ mongoose, activities: noActivity, applicant: { _id: "x", email: "a@b.co" } }), "");
});
