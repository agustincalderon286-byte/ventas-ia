import test from "node:test";
import assert from "node:assert/strict";

import {
  authenticateMetalworksApiKey,
  createMetalworksApiKeyToken,
  createMetalworksApiRateLimiter,
  hashMetalworksApiKey,
  readBearerToken,
} from "../src/metalworks-crm/api-keys.js";
import {
  buildApiLeadPatch,
  checkEstimateTotal,
  createPreviewTokenStore,
  isAcceptedApiDatetime,
  matchTeamMember,
  registerMetalworksCrmApiRoutes,
  zonedDayKey,
  zonedDayStart,
} from "../src/metalworks-crm/api-routes.js";

const OWNER = "owner@example.test";

function fakeKeyStore(docs) {
  return {
    findOne: async ({ keyHash }) => docs.find((doc) => doc.keyHash === keyHash) || null,
  };
}

function keyRequest(token, path = "/api/metalworks-crm/v1/leads") {
  return { headers: { authorization: `Bearer ${token}` }, originalUrl: path };
}

test("a key works only on /v1/, only while active, and only while its owner has CRM access", async () => {
  const token = createMetalworksApiKeyToken();
  const keyDoc = { _id: "k1", ownerEmail: OWNER, label: "Asistente", keyHash: hashMetalworksApiKey(token), save: async () => {} };
  const base = {
    ApiKey: fakeKeyStore([keyDoc]),
    getAllowedEmails: () => [OWNER],
    normalizeEmail: (value) => String(value || "").trim().toLowerCase(),
  };

  const ok = await authenticateMetalworksApiKey({ ...base, req: keyRequest(token) });
  assert.equal(ok.ok, true);
  assert.equal(ok.auth.email, OWNER);
  assert.equal(ok.auth.apiKeyLabel, "Asistente");

  const wrongPath = await authenticateMetalworksApiKey({ ...base, req: keyRequest(token, "/api/metalworks-crm/leads/1") });
  assert.equal(wrongPath.status, 403);

  const wrongKey = await authenticateMetalworksApiKey({ ...base, req: keyRequest(`${token}x`) });
  assert.equal(wrongKey.status, 401);

  const ownerRemoved = await authenticateMetalworksApiKey({ ...base, getAllowedEmails: () => [], req: keyRequest(token) });
  assert.equal(ownerRemoved.status, 401);

  const passwordChanged = await authenticateMetalworksApiKey({ ...base, getCredentialVersion: async () => "v2", req: keyRequest(token) });
  assert.equal(passwordChanged.status, 401);
  assert.equal(passwordChanged.code, "api_key_password_changed");

  const listedInCapitals = await authenticateMetalworksApiKey({ ...base, getAllowedEmails: () => [` ${OWNER.toUpperCase()} `], req: keyRequest(token) });
  assert.equal(listedInCapitals.ok, true);

  keyDoc.revokedAt = new Date();
  const revoked = await authenticateMetalworksApiKey({ ...base, req: keyRequest(token) });
  assert.equal(revoked.status, 401);
});

test("keys are random, prefixed, and only read from a Bearer header", () => {
  const first = createMetalworksApiKeyToken();
  const second = createMetalworksApiKeyToken();

  assert.match(first, /^cmw_[A-Za-z0-9_-]{40,}$/);
  assert.notEqual(first, second);
  assert.notEqual(hashMetalworksApiKey(first), first);
  assert.equal(readBearerToken(`Bearer ${first}`), first);
  assert.equal(readBearerToken(`Basic ${first}`), "");
});

test("each key gets 120 requests a minute", () => {
  const consume = createMetalworksApiRateLimiter({ limit: 2 });
  const now = Date.UTC(2026, 11, 10, 18, 0, 5);

  assert.equal(consume("k1", now).allowed, true);
  assert.equal(consume("k1", now).allowed, true);
  assert.equal(consume("k1", now).allowed, false);
  assert.equal(consume("k2", now).allowed, true);
  assert.equal(consume("k1", now + 60000).allowed, true);
});

test("the API only lets an assistant change the allowed fields", () => {
  const { patch, unknown } = buildApiLeadPatch({
    status: "contacted",
    assignedTo: "Rigo",
    total: 900,
    amountCollected: 300,
    privateNotes: "wipe",
    sourceType: "x",
  });

  assert.deepEqual(unknown, ["privateNotes", "sourceType"]);
  assert.deepEqual(buildApiLeadPatch({ phone: "1", phoneDisplay: "2" }).conflicts, ["phoneDisplay"]);
  assert.equal(patch.appointmentAssignedTo, "Rigo");
  assert.equal(patch.estimateAmount, 900);
  assert.equal(patch.invoiceDepositAmount, 300);
});

test("line items minus the discount must equal the total", () => {
  assert.equal(checkEstimateTotal({ estimateMaterialsCost: 500, estimateLaborCost: 400, estimateAmount: 900 }, {}).ok, true);
  assert.equal(checkEstimateTotal({ estimateLaborCost: 400, estimateDiscount: 50, estimateAmount: 900 }, { estimateMaterialsCost: 500 }).ok, false);
  assert.equal(checkEstimateTotal({ estimateAmount: 900 }, {}).ok, true);
});

test("team names match how people say them", () => {
  const team = ["Agustin", "Rigo", "Daniel"];

  assert.equal(matchTeamMember("Rigoberto", team), "Rigo");
  assert.equal(matchTeamMember("agustín", team), "Agustin");
  assert.equal(matchTeamMember("Joseph", team), null);
  assert.equal(matchTeamMember("Mar", ["Mario", "Maria"]), null);
  assert.equal(matchTeamMember("", team), "");
});

test("follow-up times must say the hour; a bare date is refused", () => {
  assert.equal(isAcceptedApiDatetime("2026-12-11T15:00"), true);
  assert.equal(isAcceptedApiDatetime("2026-12-11T21:00:00Z"), true);
  assert.equal(isAcceptedApiDatetime("2026-12-11T15:00:00-06:00"), true);
  assert.equal(isAcceptedApiDatetime("2026-12-11"), false);
  assert.equal(isAcceptedApiDatetime("mañana a las 3"), false);
});

test("days are Chicago days", () => {
  assert.equal(zonedDayStart("2026-12-10").toISOString(), "2026-12-10T06:00:00.000Z");
  assert.equal(zonedDayStart("2026-07-04").toISOString(), "2026-07-04T05:00:00.000Z");
  assert.equal(zonedDayKey(new Date("2026-12-11T03:00:00Z")), "2026-12-10");
});

function registerWithFakes(overrides = {}) {
  const routes = [];
  const app = {};
  for (const method of ["get", "post", "patch", "all"]) {
    app[method] = (path, handler) => routes.push({ method, path, handler });
  }
  const calls = { patch: [], send: [] };
  const lead = {
    _id: "64b000000000000000000001",
    fullName: "Test Client",
    phone: "+13125550100",
    email: "client@example.test",
    projectType: "Gate repair",
    location: "Chicago",
    clientDocumentDescription: "Repair the gate.",
    estimateAmount: 900,
    updatedAt: new Date("2026-12-10T18:00:00Z"),
  };

  registerMetalworksCrmApiRoutes(app, {
    requireAuth: async () => ({ email: OWNER, via: "api_key", apiKeyId: "k1", apiKeyLabel: "Asistente" }),
    mongoose: { Types: { ObjectId: { isValid: (value) => /^[a-f0-9]{24}$/.test(String(value)) } } },
    MetalworksLead: {
      findById: () => ({ lean: async () => lead, then: (resolve) => resolve(lead) }),
    },
    buildMetalworksClientDocumentSnapshot: () => ({ email: "client@example.test", documentType: "estimate", documentLabel: "Estimate", totalAmount: 900 }),
    cleanText: (value, limit = 200) => String(value ?? "").trim().slice(0, limit),
    getAllowedEmails: () => [OWNER],
    getMetalworksCrmProfile: () => ({ displayName: "Rigo" }),
    parseCrmDatetimeInput: (value) => new Date(value),
    statusOptions: ["new", "contacted", "quoted", "booked", "won", "lost", "archived"],
    closedStatuses: ["won", "lost", "archived"],
    handlers: {
      handleLeadPatch: async (req, res) => {
        calls.patch.push(req.body);
        res.json({ lead: { id: lead._id } });
      },
      handleSendDocument: async (req, res) => {
        calls.send.push(req.body);
        if (calls.failNext) {
          res.json({ ok: true, delivered: false, message: "No pude enviar." });
          return;
        }
        res.json({ ok: true, delivered: true });
      },
    },
    ...overrides,
  });

  return { routes, calls, lead };
}

function fakeResponse() {
  return {
    statusCode: 200,
    set() { return this; },
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(body) {
      this.body = body;
      return this;
    },
  };
}

test("PATCH refuses fields outside the list and unknown team members before touching the lead", async () => {
  const { routes, calls, lead } = registerWithFakes();
  const route = routes.find((item) => item.method === "patch" && String(item.path).endsWith("/leads/:leadId"));

  const forbidden = fakeResponse();
  await route.handler({ params: { leadId: lead._id }, body: { privateNotes: "" }, headers: {} }, forbidden);
  assert.equal(forbidden.statusCode, 422);
  assert.equal(forbidden.body.code, "unknown_fields");

  const stranger = fakeResponse();
  await route.handler({ params: { leadId: lead._id }, body: { assignedTo: "Joseph" }, headers: {} }, stranger);
  assert.equal(stranger.statusCode, 422);
  assert.equal(stranger.body.code, "unknown_team_member");

  const badStatus = fakeResponse();
  await route.handler({ params: { leadId: lead._id }, body: { status: "sold" }, headers: {} }, badStatus);
  assert.equal(badStatus.statusCode, 422);

  assert.equal(calls.patch.length, 0);

  const good = fakeResponse();
  await route.handler({ params: { leadId: lead._id }, body: { status: "contacted", assignedTo: "Rigoberto" }, headers: {} }, good);
  assert.equal(good.statusCode, 200);
  assert.deepEqual(calls.patch, [{ status: "contacted", appointmentAssignedTo: "Rigo" }]);
  assert.ok(good.body.as_of);
});

test("preview codes work once, for the same lead, person and document", () => {
  const store = createPreviewTokenStore();
  const confirm = { email: "client@example.test", documentType: "estimate", totalAmount: 900, updatedAt: "x" };
  const token = store.issue({ leadId: "a", actor: "k1", confirm });

  assert.equal(store.redeem({ token, leadId: "b", actor: "k1", confirm }), false);
  assert.equal(store.redeem({ token, leadId: "a", actor: "k2", confirm }), false);
  assert.equal(store.redeem({ token, leadId: "a", actor: "k1", confirm: { ...confirm, totalAmount: 1 } }), false);
  assert.equal(store.redeem({ token, leadId: "a", actor: "k1", confirm }), true);
  assert.equal(store.redeem({ token, leadId: "a", actor: "k1", confirm }), false);

  const expired = store.issue({ leadId: "a", actor: "k1", confirm }, 0);
  assert.equal(store.redeem({ token: expired, leadId: "a", actor: "k1", confirm }, 16 * 60 * 1000), false);
});

test("sending a document needs a fresh preview, and a failed send is not reported as sent", async () => {
  const { routes, calls, lead } = registerWithFakes({
    buildMetalworksClientDocumentSnapshot: () => ({ email: "client@example.test", documentType: "estimate", documentLabel: "Estimate", totalAmount: 900 }),
  });
  const send = routes.find((item) => item.method === "post" && String(item.path).endsWith("/document/send"));
  const preview = routes.find((item) => item.method === "get" && String(item.path).endsWith("/document"));

  const blind = fakeResponse();
  await send.handler({ params: { leadId: lead._id }, body: {}, headers: {} }, blind);
  assert.equal(blind.statusCode, 428);

  const madeUp = fakeResponse();
  const guessed = { email: "client@example.test", documentType: "estimate", totalAmount: 900, updatedAt: lead.updatedAt.toISOString() };
  await send.handler({ params: { leadId: lead._id }, body: { confirm: guessed }, headers: {} }, madeUp);
  assert.equal(madeUp.statusCode, 428);
  assert.equal(calls.send.length, 0);

  const previewRes = fakeResponse();
  await preview.handler({ params: { leadId: lead._id }, headers: {} }, previewRes);
  assert.equal(previewRes.body.preview.ready, true);
  const { confirm } = previewRes.body.preview;
  assert.ok(confirm.previewToken);

  const sent = fakeResponse();
  await send.handler({ params: { leadId: lead._id }, body: { confirm }, headers: {} }, sent);
  assert.equal(sent.statusCode, 200);
  assert.equal(calls.send.length, 1);
  assert.equal(calls.send[0].expected.previewToken, undefined);

  const reused = fakeResponse();
  await send.handler({ params: { leadId: lead._id }, body: { confirm }, headers: {} }, reused);
  assert.equal(reused.statusCode, 428);

  const second = fakeResponse();
  await preview.handler({ params: { leadId: lead._id }, headers: {} }, second);
  calls.failNext = true;
  const failed = fakeResponse();
  await send.handler({ params: { leadId: lead._id }, body: { confirm: second.body.preview.confirm }, headers: {} }, failed);
  assert.equal(failed.statusCode, 502);
  assert.equal(failed.body.code, "not_delivered");
  assert.equal(failed.body.ok, false);
});

test("clearing a follow-up that is on Google Calendar is refused, also through PATCH", async () => {
  const { routes, calls, lead } = registerWithFakes();
  lead.googleCalendarEventId = "gcal-1";
  const patch = routes.find((item) => item.method === "patch" && String(item.path).endsWith("/leads/:leadId"));

  const res = fakeResponse();
  await patch.handler({ params: { leadId: lead._id }, body: { nextActionAt: "" }, headers: {} }, res);
  assert.equal(res.statusCode, 409);
  assert.equal(res.body.code, "calendar_event");
  assert.equal(calls.patch.length, 0);
});

test("there is no delete route in the API", () => {
  const { routes } = registerWithFakes();

  assert.equal(routes.some((item) => item.method === "delete"), false);
});

test("assistants can text only Agustín, Rigoberto or Daniel, and it is noted on the lead", async () => {
  const sent = [];
  const notes = [];
  let answer = { ok: true, sid: "SM" + "a".repeat(32) };
  const { routes, lead } = registerWithFakes({
    textTeamMember: async (phone, text, who) => { sent.push({ phone, text, who }); return answer; },
    appendActivity: async (entry) => { notes.push(entry); },
  });
  const route = routes.find((item) => item.method === "post" && String(item.path).endsWith("/team/sms"));
  const post = async (body) => {
    const res = fakeResponse();
    await route.handler({ params: {}, body, headers: {} }, res);
    return res;
  };

  assert.equal((await post({ to: "Joseph", message: "Hola" })).body.code, "unknown_team_member");
  assert.equal((await post({ to: "+13125550100", message: "Hola" })).body.code, "unknown_team_member");
  assert.equal((await post({ to: "Rigo" })).body.code, "missing_message");
  assert.equal(sent.length, 0);

  const ok = await post({ to: "Rigo", message: "Anota cómo te fue con Test Client.", leadId: lead._id });
  assert.equal(ok.statusCode, 200);
  assert.equal(ok.body.to, "Rigoberto");
  assert.equal(sent[0].phone, "+17087316762");
  assert.equal(sent[0].text, "Anota cómo te fue con Test Client.");
  assert.equal(notes[0].activityType, "team_sms");
  assert.equal(String(notes[0].leadId), lead._id);

  answer = { ok: false, reason: "no_consent" };
  const notActive = await post({ to: "daniel", message: "Hola" });
  assert.equal(notActive.statusCode, 409);
  assert.match(notActive.body.error, /Daniel todavía no le ha escrito a la línea del negocio/);

  answer = { ok: true };
  // No daily limit: how often to remind is agreed between each person and their assistant.
  for (let i = 1; i <= 20; i += 1) assert.equal((await post({ to: "Rigoberto", message: `Recordatorio ${i}` })).statusCode, 200);
});

test("the assistant can check Rigo's SMS status and use the listed team number", async () => {
  const checks = [];
  const sends = [];
  const { routes, lead } = registerWithFakes({
    teamTextStatus: async (phone) => { checks.push(phone); return { canText: true, reason: "" }; },
    textTeamMember: async (phone, message, actor) => { sends.push({ phone, message, actor }); return { ok: true }; },
    appendActivity: async () => { throw Error("Test logging failure"); },
  });
  const invoke = async (method, req) => {
    const route = routes.find((item) => item.method === method && String(item.path).endsWith("/team/sms"));
    const res = fakeResponse();
    await route.handler({ headers: {}, params: {}, metalworksApiKey: { label: "Goku Blue fixture" }, ...req }, res);
    return res;
  };
  const preflight = await invoke("get", { query: { to: "Rigo" } });
  assert.equal(preflight.body.canSend, true);
  assert.equal(preflight.body.to, "Rigoberto");
  assert.deepEqual(checks, ["+17087316762"]);
  assert.equal(sends.length, 0);
  const accepted = await invoke("post", { body: { recipient: "+17087316762", message: "Hola", leadId: lead._id } });
  assert.equal(accepted.statusCode, 200);
  assert.equal(accepted.body.status, "accepted");
  assert.equal(accepted.body.activityRecorded, false);
  assert.equal(sends[0].actor.agent, "Goku Blue fixture");
  assert.equal((await invoke("post", { body: { recipient: "+13125550100", message: "Hola" } })).statusCode, 422);
  assert.equal(sends.length, 1);
});

test("without the assistant line the team text route says it is not ready", async () => {
  const { routes } = registerWithFakes();
  const route = routes.find((item) => item.method === "post" && String(item.path).endsWith("/team/sms"));
  const res = fakeResponse();
  await route.handler({ params: {}, body: { to: "Agustin", message: "Hola" }, headers: {} }, res);
  assert.equal(res.statusCode, 503);
});

test("the document preview says where it will go: email, text, or both, and is not ready with neither", async () => {
  let canText = true;
  const sends = [];
  const { routes, lead } = registerWithFakes({
    buildMetalworksClientDocumentSnapshot: (doc) => ({
      email: doc.email || "", phone: doc.phoneDisplay || "", documentType: "estimate", documentLabel: "Estimate", totalAmount: 900,
    }),
    handlers: {
      documentTextStatus: async (phone) => ({ phone, canText, reason: canText ? "" : "no_consent" }),
      handleSendDocument: async (req, res) => { sends.push(req.body); res.json({ ok: true, delivered: true }); },
    },
  });
  const preview = routes.find((item) => item.method === "get" && String(item.path).endsWith("/document"));
  const send = routes.find((item) => item.method === "post" && String(item.path).endsWith("/document/send"));
  lead.email = "";
  lead.phoneDisplay = "(312) 555-0100";

  const textOnly = fakeResponse();
  await preview.handler({ params: { leadId: lead._id }, headers: {} }, textOnly);
  assert.equal(textOnly.body.preview.ready, true);
  assert.deepEqual(textOnly.body.preview.channels, { email: null, text: "(312) 555-0100", textBlockedReason: null });
  assert.equal(textOnly.body.preview.confirm.phone, "(312) 555-0100");
  const sent = fakeResponse();
  await send.handler({ params: { leadId: lead._id }, body: { confirm: textOnly.body.preview.confirm }, headers: {} }, sent);
  assert.equal(sent.statusCode, 200);
  assert.equal(sends[0].expected.phone, "(312) 555-0100", "the phone is checked again when sending");

  canText = false;
  const nowhere = fakeResponse();
  await preview.handler({ params: { leadId: lead._id }, headers: {} }, nowhere);
  assert.equal(nowhere.body.preview.ready, false);
  assert.equal(nowhere.body.preview.confirm.previewToken, "");
  assert.equal(nowhere.body.preview.channels.textBlockedReason, "no_consent");
  assert.match(nowhere.body.preview.issues.at(-1), /No hay por dónde mandarlo/);
});
