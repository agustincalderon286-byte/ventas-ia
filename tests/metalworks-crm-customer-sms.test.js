import assert from "node:assert/strict";
import test from "node:test";
import { CALL_STAFF } from "../src/metalworks-crm/customer-calls.js";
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
      findById: () => ({ select() { return this; }, lean: async () => contact }),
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
      set() { return this; },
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
  const { invoke, sent, writes } = setup({ contact: optedIn });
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
  // The lead list previews the latest text, ours included.
  const preview = writes.find((entry) => Array.isArray(entry) && entry[1]?.$set?.lastSmsDirection === "out");
  assert.equal(preview[1].$set.lastSmsText, "Your railing estimate is ready.");
});

test("both assistant SMS paths require the verified number and a separate request identifier", async () => {
  const { invoke, sent } = setup({ contact: { optInAt: new Date() } });
  const path = "/api/metalworks-crm/v1/leads/:leadId/sms";
  const alias = "/api/metalworks-crm/v1/leads/:leadId/customer-sms";
  const body = { recipient, message: "Fixture" };
  assert.equal((await invoke("post " + path, { body }, true)).body.code, "invalid_request_id");
  assert.equal((await invoke("post " + alias, { body: { message: "Fixture" } }, true)).body.code, "recipient_required");
  assert.equal(sent.length, 0);
  assert.equal((await invoke("post " + alias, { body, headers: { "idempotency-key": requestId } }, true)).body.status, "accepted");
  assert.equal(sent.length, 1);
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

const formText = "Yes, I agree to receive text messages from Chicago Metal Works & Fencing about my quote request. Reply STOP to opt out, HELP for help.";

test("the website form box keeps the exact wording, date, page and lead in the consent history", async () => {
  const { registered, writes } = setup();
  const at = new Date("2026-12-11T18:00:00Z");
  const result = await registered.recordFormConsent("(312) 555-0101", {
    text: formText, at, pageUrl: "https://www.chicagometalworksandfencing.com/es/cotizacion", leadId: "lead1",
  });
  assert.deepEqual(result, { saved: true, afterStop: false });
  const saved = writes.at(-1);
  assert.equal(saved.filter._id, recipient);
  assert.equal(saved.update.$set.formConsentText, formText);
  assert.equal(saved.update.$set.formConsentAt, at);
  assert.equal(saved.update.$set.optInAt, undefined);
  assert.deepEqual(saved.update.$push.history, {
    at, event: "opt_in", source: "website_form", text: formText,
    pageUrl: "https://www.chicagometalworksandfencing.com/es/cotizacion", leadId: "lead1",
  });
});

test("the form box never undoes STOP and ignores missing or invalid consent text", async () => {
  const { registered, writes } = setup({ contact: { optedOut: true } });
  const result = await registered.recordFormConsent("(312) 555-0101", { text: formText });
  assert.deepEqual(result, { saved: true, afterStop: true });
  assert.equal(writes.at(-1).update.$set, undefined);
  assert.equal(writes.at(-1).update.$push.history.event, "form_consent_after_stop");
  const count = writes.length;
  assert.equal((await registered.recordFormConsent("(312) 555-0101", { text: "" })).saved, false);
  assert.equal((await registered.recordFormConsent("(312) 555-0101", { text: "yes" })).saved, false);
  assert.equal((await registered.recordFormConsent("12", { text: formText })).saved, false);
  assert.equal(writes.length, count);
});

test("form consent only allows texting once the campaign switch is on", async () => {
  const consented = { formConsentAt: new Date(), optedOut: false };
  const off = setup({ contact: consented });
  const offView = (await off.invoke("get " + thread, {}, true)).body;
  assert.equal(offView.hasConsent, false);
  assert.ok(offView.formConsentAt);
  const on = setup({ contact: consented, env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } });
  assert.equal((await on.invoke("get " + thread, {}, true)).body.hasConsent, true);
});

test("STOP and START are added to the consent history, and the public page matches the campaign", async () => {
  const { invoke, writes } = setup();
  const body = { AccountSid: account, To: number, From: recipient, MessageSid: smsId, Body: "STOP" };
  await invoke("post " + webhook, { body, signatureValid: true });
  assert.equal(writes[1].update.$push.history.event, "opt_out");
  const page = (await invoke("get /chicago-metalworks/texts/", {})).body;
  assert.match(page, /Text START to/);
  assert.doesNotMatch(page, /When you text us first/);
  const updated = (await setup({ env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } }).invoke("get /chicago-metalworks/texts/", {})).body;
  assert.match(updated, /When you text us first/);
});

test("a customer's text alerts the team once per burst, never for STOP, and marks the lead", async () => {
  const alerts = [];
  let updates = 0;
  const { invoke, writes } = setup({ deps: { onIncoming: () => updates++, notifyTeam: async (alert) => { alerts.push(alert); } } });
  const text = (sid, Body) => ({ AccountSid: account, To: number, From: recipient, MessageSid: sid, Body });
  await invoke("post " + webhook, { body: text("SM" + "a".repeat(32), "Hola, le mando fotos"), signatureValid: true });
  await invoke("post " + webhook, { body: text("SM" + "b".repeat(32), "Y otra cosa"), signatureValid: true });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(alerts.length, 1);
  assert.equal(updates, 2);
  assert.equal(alerts[0].leadId, "lead");
  assert.equal(alerts[0].text, "Hola, le mando fotos");
  assert.ok(writes.some((entry) => Array.isArray(entry) && entry[1]?.$set?.lastCustomerSmsAt instanceof Date));
  assert.ok(writes.some((entry) => Array.isArray(entry) && entry[1]?.$set?.lastSmsText === "Hola, le mando fotos"
    && entry[1].$set.lastSmsDirection === "in"));

  const other = setup({ deps: { notifyTeam: async (alert) => { alerts.push(alert); } } });
  await other.invoke("post " + webhook, { body: text("SM" + "c".repeat(32), "STOP"), signatureValid: true });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(alerts.length, 1);
});

test("the team texts the line like a customer, without becoming a lead, and then can get reminders", async () => {
  const rigo = CALL_STAFF.rigoberto.phone;
  const alerts = [];
  let looked = 0;
  const { invoke, writes } = setup({ deps: {
    notifyTeam: async (alert) => { alerts.push(alert); },
    findOpenLead: async () => { looked += 1; return { _id: "lead" }; },
  } });
  await invoke("post " + webhook, { body: { AccountSid: account, To: number, From: rigo, MessageSid: "SM" + "d".repeat(32), Body: "START" }, signatureValid: true });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(looked, 0);
  assert.equal(alerts.length, 0);
  assert.ok(writes.some((entry) => entry.filter?._id === rigo && entry.update?.$set?.optInAt instanceof Date));

  const reminder = "Rigo, la visita con Maria Lopez ya pasó. Anota cómo te fue.";
  const none = setup({ contact: null });
  assert.deepEqual(await none.registered.sendToTeam(rigo, reminder), { ok: false, reason: "no_consent" });
  assert.deepEqual(await setup({ contact: { optInAt: new Date(), optedOut: true } }).registered.sendToTeam(rigo, reminder), { ok: false, reason: "opted_out" });
  assert.deepEqual(await setup({ contact: { optInAt: new Date() }, sendEnabled: false }).registered.sendToTeam(rigo, reminder), { ok: false, reason: "sending_disabled" });
  assert.deepEqual(await setup({ contact: { optInAt: new Date() } }).registered.sendToTeam(recipient, reminder), { ok: false, reason: "not_team" });
  assert.equal(none.sent.length, 0);

  const ready = setup({ contact: { optInAt: new Date(), optedOut: false } });
  assert.equal((await ready.registered.sendToTeam(rigo, reminder, { agent: "Muse" })).ok, true);
  assert.equal(ready.sent[0].To, rigo);
  assert.equal(ready.sent[0].From, number);
  assert.match(ready.sent[0].Body, /Anota cómo te fue\.\nReply STOP to opt out\./);
  // Texting first also counts once the reply rule is on, exactly as for customers.
  const wrote = setup({ contact: { lastInboundAt: new Date() }, env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } });
  assert.equal((await wrote.registered.sendToTeam(rigo, reminder)).ok, true);
});

test("assistants find Agustín, Rigoberto and Daniel as archived team contacts with their thread", async () => {
  const created = [];
  const leads = {
    findOne: (filter) => ({ select: () => ({ lean: async () => created.find((item) => item.sourceExternalId === filter.sourceExternalId) || null }) }),
    create: async ([doc]) => { const saved = { _id: `team-${doc.sourceExternalId}`, ...doc }; created.push(saved); return [saved]; },
    findById: () => ({ select: () => ({ lean: async () => ({ phone: CALL_STAFF.daniel.phone.slice(2), status: "archived" }) }) }),
  };
  const { invoke } = setup({ contact: { optInAt: new Date() }, deps: { leads },
    items: [{ direction: "incoming", text: "Ya lo anoté", createdAt: new Date() }] });
  assert.equal((await invoke("get /api/metalworks-crm/v1/team", {})).code, 401);
  const first = (await invoke("get /api/metalworks-crm/v1/team", {}, true)).body;
  assert.deepEqual(first.team.map((item) => item.fullName), ["Agustín Calderón", "Rigoberto Calderón", "Daniel Calderón"]);
  assert.ok(created.every((item) => item.status === "archived" && item.sourceType === "team_member"));
  assert.equal(first.team[1].canText, true);
  assert.equal(first.team[1].lastMessage.text, "Ya lo anoté");
  await invoke("get /api/metalworks-crm/v1/team", {}, true);
  assert.equal(created.length, 3, "the contacts are created once");
  // Their archived contact still shows the conversation, unlike an archived customer.
  assert.equal((await invoke("get " + thread, {}, true)).body.enabled, true);
});

test("an estimate link is texted only to a customer who allowed texts, and stays in their conversation", async () => {
  const link = "Your estimate CMW-ABC123 for Steel gate ($625.00) is ready. Review and approve it here: https://totalelitecoaching.com/chicago-metalworks/estimate/abc";
  const none = setup({ contact: null });
  assert.deepEqual(await none.registered.textStatus("(312) 555-0101"), { phone: recipient, canText: false, reason: "no_consent" });
  assert.deepEqual(await none.registered.sendDocumentText("(312) 555-0101", link), { ok: false, reason: "no_consent" });
  assert.equal(none.sent.length, 0);
  assert.equal((await none.registered.textStatus("555-0101")).reason, "no_phone");
  assert.equal((await none.registered.textStatus(number)).reason, "no_phone", "never to the business line itself");
  assert.equal((await setup({ contact: { optInAt: new Date(), optedOut: true } }).registered.textStatus(recipient)).reason, "opted_out");
  assert.equal((await setup({ contact: { optInAt: new Date() }, sendEnabled: false }).registered.textStatus(recipient)).reason, "sending_disabled");

  const ready = setup({ contact: { optInAt: new Date() } });
  assert.deepEqual(await ready.registered.textStatus("312-555-0101"), { phone: recipient, canText: true, reason: "" });
  const result = await ready.registered.sendDocumentText("(312) 555-0101", link, { leadId: "lead", actor: "staff@example.test" });
  assert.equal(result.ok, true);
  assert.equal(ready.sent[0].To, recipient);
  assert.equal(ready.sent[0].From, number);
  assert.match(ready.sent[0].Body, /^Chicago Metal Works & Fencing: Your estimate CMW-ABC123/);
  assert.match(ready.sent[0].Body, /\nReply STOP to opt out\.$/);
  const saved = ready.writes.find((entry) => entry.direction === "outgoing");
  assert.equal(saved.phone, recipient);
  assert.equal(saved.text, link);
  assert.ok(ready.writes.some((entry) => Array.isArray(entry) && entry[1]?.$set?.lastSmsDirection === "out"));
  // Texting first counts once the reply rule is on, as for any other text.
  const wrote = setup({ contact: { lastInboundAt: new Date() }, env: { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" } });
  assert.equal((await wrote.registered.sendDocumentText(recipient, link)).ok, true);
});

test("an applicant can read an archived phone thread with SMS and MMS without enabling sending", async () => {
  const items = [
    { _id: "photo", direction: "incoming", media: ["photo-id"] },
    { _id: "text", direction: "outgoing", text: "Gracias por escribir", actor: "staff@example.test" },
  ];
  const { registered, invoke, sent, writes, store } = setup({
    items,
    sendEnabled: false,
    deps: { leads: { findById: () => ({ select: () => ({
      lean: async () => ({ phone: recipient, status: "archived" }),
    }) }) } },
  });
  const find = store.MetalworksCustomerSmsMessage.find;
  store.MetalworksCustomerSmsMessage.find = (filter) => {
    assert.deepEqual(filter, { phone: recipient });
    return find();
  };
  assert.equal((await invoke("get " + thread, {}, true)).code, 400);
  assert.deepEqual(await registered.listMessages("(312) 555-0101"), [
    { _id: "text", direction: "outgoing", sender: "", text: "Gracias por escribir", media: [] },
    { _id: "photo", direction: "incoming", sender: "", media: [
      { id: "photo-id", url: "/api/metalworks-crm/assets/photo-id/content" },
    ] },
  ]);
  assert.deepEqual(sent, []);
  assert.deepEqual(writes, []);
});

test("candidate replies use the business line and require actual inbound contact, even if quote consent exists", async () => {
  const route = "post /api/metalworks-crm/applicants/:applicantId/customer-sms";
  const active = { phone: recipient, status: "new" };
  const request = { params: { applicantId: "candidate" },
    body: { recipient, requestId, message: "Gracias por escribir sobre tu solicitud." } };
  const env = { CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND: "1" };
  const deps = { findApplicant: async () => active };

  const quoteOnly = setup({ deps, env, contact: { formConsentAt: new Date() } });
  assert.equal((await quoteOnly.registered.applicantTextStatus(active)).reason, "no_consent");
  assert.equal((await quoteOnly.invoke(route, request, true)).body.code, "no_consent");
  assert.equal(quoteOnly.sent.length, 0);

  const optedOut = setup({ deps, env, contact: { lastInboundAt: new Date(), optedOut: true } });
  assert.equal((await optedOut.invoke(route, request, true)).body.code, "opted_out");
  assert.equal(optedOut.sent.length, 0);

  const inbound = setup({ deps, env, contact: { lastInboundAt: new Date() } });
  assert.equal((await inbound.registered.applicantTextStatus(active)).reason, "");
  assert.equal((await inbound.invoke(route, request)).code, 401);
  assert.equal((await inbound.invoke(route, { ...request, body: { ...request.body, recipient: number } }, true)).body.code,
    "recipient_changed");
  assert.equal((await inbound.invoke(route, request, true)).body.status, "accepted");
  assert.equal(inbound.sent.length, 1);
  assert.equal(inbound.sent[0].From, number);
  assert.equal(inbound.sent[0].To, recipient);
  assert.equal(inbound.writes[0].text, request.body.message);
  assert.ok(inbound.writes.every(write => !Array.isArray(write)), "the reply does not write to a lead record");

  const archived = setup({ deps: { findApplicant: async () => ({ ...active, status: "archived" }) },
    env, contact: { lastInboundAt: new Date() } });
  assert.equal((await archived.invoke(route, request, true)).body.code, "applicant_not_found");
  assert.equal(archived.sent.length, 0);
});
