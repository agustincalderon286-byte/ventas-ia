import assert from "node:assert/strict";
import test from "node:test";
import { normalizeCustomerPhone, registerMetalworksCustomerCalls } from "../src/metalworks-crm/customer-calls.js";
import { registerSofiaTranscriptWebhook } from "../src/metalworks-crm/sofia-transcripts.js";

const now = Date.parse("2026-01-15T20:05:04Z");
const phone = "+13125550101";
const receptionist = "+13125550102";
const token = "test-only-receptionist-key-not-a-real-secret";
const callId = "CA" + "a".repeat(32);
const leadId = "b".repeat(24);
const transcript = "Agent: ¿Cómo le puedo ayudar?\nCaller: Necesito reparar un portón.\n";
const recap = {
  from: phone,
  to: receptionist,
  startedAt: "2026-01-15T20:03:00Z",
  duration: 120,
  summary: "Solicita reparar un portón.",
  transcript,
};

function reply() {
  return {
    code: 200, status(value) { this.code = value; return this; },
    sendStatus(value) { return this.status(value); },
    json(body) { this.body = body; return this; },
    set() {},
  };
}

function syntheticCall(overrides = {}) {
  return {
    _id: callId, leadId, phone, receptionist: "answered", callStatus: "no-answer",
    createdAt: new Date("2026-01-15T20:02:38Z"),
    receptionistRoutedAt: new Date("2026-01-15T20:02:59Z"),
    ...overrides,
  };
}

function setup(records = [syntheticCall()]) {
  const activities = new Map();
  const alerts = [];
  let endpoint;
  const calls = {
    findOne(query) {
      return { lean: async () => records.find((doc) => doc.receptionistTranscriptKey === query.receptionistTranscriptKey) };
    },
    find(filter) {
      assert.equal(filter.phone, phone);
      return { sort: () => ({ limit: () => ({ lean: async () => records.filter((entry) =>
        entry.phone === filter.phone && entry.leadId && filter.receptionist.$in.includes(entry.receptionist) &&
        entry.createdAt >= filter.createdAt.$gte && entry.createdAt <= filter.createdAt.$lte) }) }) };
    },
    findOneAndUpdate(query, changes) {
      return { lean: async () => {
        const record = records.find((doc) => doc._id === query._id);
        if (!record || record.receptionistTranscriptKey || record.transcript) return null;
        Object.assign(record, changes.$set);
        return record;
      } };
    },
  };
  registerSofiaTranscriptWebhook({ post(path, handler) {
    assert.equal(path, "/webhooks/metalworks-crm/sofia-transcripts");
    endpoint = handler;
  } }, {
    calls, token, normalizePhone: normalizeCustomerPhone, receptionistPhone: receptionist,
    clock: () => now,
    appendActivity: async (activity) => activities.set(activity.externalEventKey, activity),
    onTranscript: (alert) => alerts.push(alert),
  });
  return {
    activities, alerts, records,
    async send(body = recap, key = token) {
      const response = reply();
      await endpoint({ body, get: () => key }, response);
      return response;
    },
  };
}

test("Sofia's recap enriches the already linked call once and preserves the missed-call status", async () => {
  const sut = setup();
  const first = await sut.send();
  const retry = await sut.send();
  assert.deepEqual(first.body, { ok: true, duplicate: false, leadId, callId });
  assert.deepEqual(retry.body, { ok: true, duplicate: true, leadId, callId });
  assert.equal(sut.records[0].transcript, transcript.trim());
  assert.equal(sut.records[0].summary, recap.summary);
  assert.equal(sut.records[0].receptionistDuration, 120);
  assert.equal(sut.records[0].callStatus, "no-answer");
  assert.equal(sut.activities.size, 1);
  assert.deepEqual(sut.alerts, [{ leadId, callId, summary: recap.summary }]);
});

test("a recap for another number or without the dedicated key never changes a call", async () => {
  const sut = setup();
  assert.equal((await sut.send(recap, "wrong")).code, 403);
  assert.equal((await sut.send({ ...recap, to: "+13125550103" })).code, 422);
  assert.equal((await sut.send({ ...recap, transcript: "{{voice_ai.formattedTranscript}}" })).code, 422);
  assert.equal(sut.activities.size, 0);
  assert.equal(sut.records[0].transcript, undefined);
});

test("a recap with ambiguous or missing call matches never writes to another lead", async () => {
  const other = syntheticCall({ _id: "CA" + "d".repeat(32), leadId: "d".repeat(24), receptionistRoutedAt: new Date("2026-01-15T20:03:03Z") });
  const ambiguous = setup([syntheticCall(), other]);
  const result = await ambiguous.send();
  assert.equal(result.code, 409);
  assert.equal(result.body.error, "receptionist_call_not_matched");
  assert.equal(ambiguous.activities.size, 0);
  assert.equal((await setup([]).send()).code, 409);
});

test("HighLevel's nested custom data can match older calls using the original caller and duration", async () => {
  const sut = setup([syntheticCall({ receptionistRoutedAt: undefined })]);
  const result = await sut.send({ phone, customData: {
    transcript, summary: recap.summary, endedAt: "2026-01-15T20:05:00Z", duration: "2:00",
  } });
  assert.equal(result.code, 200);
  assert.equal(result.body.callId, callId);
  assert.equal(sut.records[0].receptionistDuration, 120);
});

test("Muse can read a full transcript only under its own lead with CRM authentication", async () => {
  const routes = new Map();
  class Schema { static Types = { ObjectId: String }; index() {} }
  const calls = {
    findOne: (where) => ({ lean: async () => where._id === callId && where.leadId === leadId
      ? syntheticCall({ transcript, summary: recap.summary, receptionistDuration: 120 }) : null }),
    find: () => ({ sort: () => ({ limit: () => ({ select: () => ({
      lean: async () => [syntheticCall({ summary: recap.summary })],
    }) }) }) }),
  };
  registerMetalworksCustomerCalls({ post() {}, get: (path, handler) => routes.set(path, handler) }, {
    mongoose: { Schema, Types: { ObjectId: { isValid: (value) => /^[0-9a-f]{24}$/i.test(value) } },
      models: { MetalworksCustomerCall: calls } },
    env: { NODE_ENV: "test" },
    requireAuth: (req, res) => req.authorized || (res.sendStatus(401), false),
  });
  const route = "/api/metalworks-crm/v1/leads/:leadId/calls";
  const listResponse = reply();
  await routes.get(route)({ authorized: true, params: { leadId } }, listResponse);
  assert.equal(listResponse.body.calls[0].attendedBy, "Sofía");
  assert.equal(listResponse.body.calls[0].summary, recap.summary);
  assert.match(listResponse.body.calls[0].detailUrl, /\/calls\/CA[a-f0-9]{32}$/);
  const detail = routes.get(route + "/:callId");
  for (const [authorized, selectedLead, status] of [[false, leadId, 401], [true, "c".repeat(24), 404], [true, leadId, 200]]) {
    const response = reply();
    await detail({ authorized, params: { leadId: selectedLead, callId } }, response);
    assert.equal(response.code, status);
    if (status === 200) assert.equal(response.body.call.transcript, transcript);
    else assert.equal(response.body, undefined);
  }
});
