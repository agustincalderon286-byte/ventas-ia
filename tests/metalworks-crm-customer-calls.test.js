import assert from "node:assert/strict";
import test from "node:test";
import { registerMetalworksCustomerCalls } from "../src/metalworks-crm/customer-calls.js";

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
