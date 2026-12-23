import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import express from "express";
import mongoose from "mongoose";
import { authenticateMetalworksApiKey, createMetalworksApiKeyToken, hashMetalworksApiKey } from "../src/metalworks-crm/api-keys.js";
import { expansionCompany, expansionModels } from "../src/metalworks-crm/expansion-model.js";
import { createExpansionMail, readCampaignMailEvent } from "../src/metalworks-crm/expansion-mail.js";
import { createExpansionService } from "../src/metalworks-crm/expansion-service.js";
import { registerMetalworksExpansion } from "../src/metalworks-crm/expansion-routes.js";

const bounce = email => [
  'Content-Type: multipart/report; report-type=delivery-status; boundary="dsn"', "",
  "--dsn", "Content-Type: message/delivery-status", "", "Reporting-MTA: dns; example.test", "",
  "Final-Recipient: rfc822; " + email, "Action: failed", "Status: 5.1.1", "--dsn--",
].join("\r\n");

test("recognizes only the six campaign prefixes and retains the company name", () => {
  assert.deepEqual(expansionCompany("Chicago – Daniel: Taller Sur"), { city: "Chicago-Daniel", company: "Taller Sur" });
  assert.deepEqual(expansionCompany("AUSTIN — Example"), { city: "Austin", company: "Example" });
  assert.equal(expansionCompany("Chicago: Example"), null);
  assert.equal(expansionCompany("Houstonian Builders"), null);
});

test("creates an independent campaign and prevents duplicate names in its city", async () => {
  const saved = new Map();
  const service = createExpansionService({
    campaigns: {
      async create(input) {
        if (saved.has(input._id)) throw Object.assign(Error(), { code: 11000 });
        saved.set(input._id, input);
        return input;
      },
    },
  });
  const actor = "operator@example.test";
  const draft = { city: "Chicago", name: "  Mobile  Welding ", subject: "Local repairs", message: "Draft text" };
  const campaign = await service.createCampaign(draft, actor);
  assert.equal(campaign.name, "Mobile Welding");
  assert.equal(campaign.message, "Draft text");
  assert.equal(campaign.createdBy, actor);
  await assert.rejects(() => service.createCampaign({ ...draft, name: "mobile welding" }, actor), { statusCode: 409 });
  assert.notEqual((await service.createCampaign({ ...draft, city: "Chicago-Daniel" }, actor))._id, campaign._id);
  await assert.rejects(() => service.createCampaign({ ...draft, subject: "A\nB" }, actor), { statusCode: 400 });
});

test("recognizes hard delivery failures and human replies and skips automatic replies", () => {
  const id = "abcdef123456abcdef123456";
  const subject = "Metals [CMW-" + id + "]";
  const email = "work@example.test";
  assert.deepEqual(readCampaignMailEvent({ subject }, bounce(email)), { kind: "bounced", attemptId: id, emails: [email] });
  const reply = { subject: "Re: " + subject, from: { address: email } };
  assert.deepEqual(readCampaignMailEvent(reply, "Auto-Submitted: no\r\n\r\nSend pricing."), {
    kind: "replied", attemptId: id, emails: [email],
  });
  assert.equal(readCampaignMailEvent(reply, "Auto-Submitted: auto-replied\r\n\r\nVacation"), null);
  assert.equal(readCampaignMailEvent({ subject }, bounce(email).replace("Status: 5.", "Status: 4.")), null);
});

test("threads replies only when the original mailbox message and sender still match", async () => {
  const sent = [];
  let source = { messageId: "<first@example.test>", from: { address: "customer@example.test" } };
  const mail = createExpansionMail({
    mongoose: { models: { MetalworksEmailPreference: {
      findOneAndUpdate: () => ({ lean: async () => ({ token: "fixture" }) }),
    } } },
    env: { CMWF_DOCUMENT_MAIL_TOKEN: "fixture", CMWF_FOLLOWUP_POSTAL_ADDRESS: "Fixture address" },
    fetchImpl: async (url, options) => {
      if (url.endsWith("/me")) return Response.json({ data: { mailboxes: [{ address: "info@cmwnf.com", resourceId: "mailbox-fixture" }] } });
      if (url.endsWith("/messages/11")) return Response.json({ data: source });
      if (url.endsWith("/send")) { sent.push(JSON.parse(options.body)); return new Response(null, { status: 204 }); }
      throw Error("Unexpected mail API call in test");
    },
  });
  const row = { email: "customer@example.test", _id: "abcdef123456abcdef123456" };
  const batch = { subject: "Re: Pricing", message: "Fixture reply", replySource: { uid: 11, messageId: source.messageId } };
  assert.equal((await mail.send(batch, row)).kind, "accepted");
  assert.deepEqual(sent[0].inReplyTo, { uid: 11, folder: "INBOX" });
  source = { ...source, messageId: "<changed@example.test>" };
  assert.equal((await mail.send(batch, row)).kind, "review");
  assert.equal(sent.length, 1);
});

test("authenticates agent writes and keeps sending approval in the CRM", async () => {
  const app = express();
  app.use(express.json());
  const getAuth = req => req.get("x-test-internal-user") ? { email: "operator@example.test" } : null;
  const token = createMetalworksApiKeyToken();
  const owner = "operator@example.test";
  const batch = { _id: "batch", city: "Miami", campaign: "Fixture", message: "Texto", status: "draft", revision: "test-review", recipients: [] };
  const calls = [];
  const contact = { _id: "fixture", city: "Miami", company: "Taller", deliveryStatus: "pending",
    temperature: "cold", originalLeadId: "private-field", blockedEmail: "private-field", notes: "Nota" };
  registerMetalworksExpansion(app, {
    privateDir: new URL("../private", import.meta.url).pathname, getAuth,
    async requireAuth(req, res) {
      if (req.headers.authorization) {
        const check = await authenticateMetalworksApiKey({
          req, normalizeEmail: text => text, getAllowedEmails: () => [owner],
          ApiKey: { findOne: async ({ keyHash }) => keyHash === hashMetalworksApiKey(token) ?
            { _id: "key", ownerEmail: owner, lastUsedAt: new Date() } : null },
        });
        if (check.ok) return check.auth;
        res.status(check.status).json({ code: check.code });
        return null;
      }
      const auth = getAuth(req);
      if (!auth) res.status(401).json({ error: "Session required" });
      return auth;
    },
    service: {
      dashboard: ({ city }) => ({ city, cities: [{ _id: city, city, total: 1 }],
        items: [contact], total: 1, page: 1, pageSize: 60, mailEnabled: true,
        batches: [{ _id: "batch", campaign: "Diciembre", owner: "private-field", recipients: [{ state: "pending" }] }] }),
      detail: () => ({ contact, campaignEvents: [{ kind: "imported", note: "Archivo original" }], priorActivity: [] }),
      saveContact: (id, input, actor) => { calls.push({ id, actor }); return { ...contact, ...input }; },
      createCampaign: (input, actor) => ({ ...input, createdBy: actor }),
      draftBatch: (input, who) => { calls.push(who); return batch; },
      approveBatch: () => { calls.push("approved"); return { ...batch, status: "scheduled" }; },
    },
  });
  const server = await new Promise((resolve, reject) => {
    const listener = app.listen(0, "127.0.0.1", () => resolve(listener));
    listener.once("error", reject);
  });
  try {
    const url = "http://127.0.0.1:" + server.address().port;
    const page = "/metalworks-crm/campanas/";
    const api = "/api/metalworks-crm/campanas?city=Miami";
    const authenticated = { headers: { "x-test-internal-user": "true" } };
    assert.equal((await fetch(url + page, { redirect: "manual" })).status, 302);
    assert.match(await (await fetch(url + page, authenticated)).text(), /Campañas \/ Expansión/);
    assert.equal((await fetch(url + api)).status, 401);
    assert.equal((await (await fetch(url + api, authenticated)).json()).city, "Miami");

    const v1 = "/api/metalworks-crm/v1/campaigns";
    const assistant = { headers: { authorization: "Bearer " + token } };
    assert.equal((await fetch(url + v1)).status, 401);
    assert.equal((await fetch(url + api, assistant)).status, 403);
    const response = await fetch(url + v1 + "?city=Miami&status=pending", assistant);
    assert.equal(response.headers.get("Cache-Control"), "private, no-store");
    const campaigns = await response.json();
    assert.equal(campaigns.city, "Miami");
    assert.equal(campaigns.contacts[0].company, "Taller");
    assert.equal(campaigns.contacts[0].notes, undefined);
    assert.equal(campaigns.batches[0].recipientCounts.pending, 1);
    assert.equal(campaigns.batches[0].owner, undefined);
    const detail = await (await fetch(url + v1 + "/contacts/fixture", assistant)).json();
    assert.equal(detail.contact.notes, "Nota");
    assert.equal(detail.history[0].kind, "imported");
    assert.equal(detail.contact.originalLeadId, undefined);
    const post = (endpoint, auth, body = {}) => fetch(url + endpoint, {
      method: "POST", body: JSON.stringify(body),
      headers: { ...auth.headers, "Content-Type": "application/json" },
    });
    const register = "/api/metalworks-crm/campanas/campanas";
    const campaignDraft = { city: "Chicago", name: "Mobile Welding" };
    assert.equal((await post(register, {}, campaignDraft)).status, 401);
    assert.equal((await post(register, assistant, campaignDraft)).status, 403);
    assert.equal((await (await post(register, authenticated, campaignDraft)).json()).city, "Chicago");
    assert.equal((await post(v1 + "/contacts", {}, { company: "Fixture" })).status, 401);
    const created = await post(v1 + "/contacts", assistant, { company: "Contacto actualizado" });
    assert.equal((await created.json()).contact.company, "Contacto actualizado");
    const draft = await post(v1 + "/batches", assistant);
    assert.equal((await draft.json()).batch.status, "draft");
    assert.equal((await post(v1 + "/batches/batch/approve", assistant)).status, 404);
    const approval = "/api/metalworks-crm/campanas/lotes/batch/aprobar";
    assert.equal((await post(approval, assistant)).status, 403);
    assert.equal(calls.length, 2);
    assert.equal((await (await post(approval, authenticated, { revision: "test-review" })).json()).status, "scheduled");
    assert.equal(calls.at(-1), "approved");
  } finally { await new Promise(resolve => server.close(resolve)); }
});

const mongoPort = Number(process.env.CMW_TEST_MONGO_PORT);
test("imports idempotently, isolates a bounced batch, resumes pending contacts, and converts with history",
  { skip: !mongoPort }, async () => {
    const db = new mongoose.Mongoose();
    const dbName = "cmw_expansion_test_" + randomUUID().replace(/-/g, "");
    await db.connect("mongodb://127.0.0.1:" + mongoPort + "/?directConnection=true", { dbName });
    try {
      const models = expansionModels(db);
      const leads = db.model("ExpansionFixtureLead", new db.Schema({
        fullName: String, email: String, status: String, details: String, qualificationTier: String,
        campaignDetachedAt: Date, campaignConvertedAt: Date, conversationHistory: [String],
      }));
      const activity = db.model("ExpansionFixtureActivity", new db.Schema({
        leadId: db.Schema.Types.ObjectId, title: String, body: String, activityType: String, createdAt: Date,
      }));
      await Promise.all([...Object.values(models), leads, activity].map(model => model.init()));
      let time = new Date();
      const advance = minutes => { time = new Date(+time + minutes * 60_000); };
      const future = () => new Date(+time + 60_000).toISOString().replace(/\.\d{3}Z$/, "Z");
      const transmissions = [];
      const mailbox = [];
      const service = createExpansionService({
        ...models, mongo: db.connection, leads, activity, now: () => time, parseLocal: value => new Date(value),
        getAllowedEmails: () => ["operator@example.test"], normalizePhone: value => value ?? "",
        mail: {
          enabled: true,
          async send(batch, row) {
            transmissions.push({ batchId: String(batch._id), attemptId: String(row._id), email: row.email,
              replyUid: batch.replySource?.uid });
            return { kind: "accepted" };
          },
          async inbox(after) { return { path: "fixture", messages: mailbox.filter(item => item.uid > (after ?? 0)) }; },
          async source(path, uid) { return mailbox.find(item => item.uid === uid).raw; },
          async messageText(path, uid) { return mailbox.find(item => item.uid === uid).plain; },
        },
      });
      const old = await leads.create({ fullName: "Houston: Soldaduras A", email: "a@example.test", status: "archived",
        details: "Archivo original", conversationHistory: ["Conversación anterior"] });
      await leads.create({ fullName: "Miami: Opening B", status: "contacted" });
      await activity.create({ leadId: old._id, title: "Nota previa", body: "Medidas", activityType: "note", createdAt: time });
      assert.deepEqual(await service.importArchived(), { imported: 1, remaining: 0 });
      assert.deepEqual(await service.importArchived(), { imported: 0, remaining: 0 });
      assert.ok((await leads.findById(old._id)).campaignDetachedAt);
      const archived = await models.contacts.findOne({ originalLeadId: old._id });
      assert.ok(archived.archivedAt);
      const pending = await service.saveContact(null, { city: "Houston", company: "Pendiente B", email: "b@example.test" });
      const other = await service.saveContact(null, { city: "Miami", company: "Trabajo C", email: "c@example.test" });
      const savedCampaign = await service.createCampaign({ city: "Chicago", name: "Mobile Welding", message: "Draft" });
      const campaignId = String(savedCampaign._id);
      const emptyCampaign = await service.dashboard({ city: "Chicago", campaignId });
      assert.equal(emptyCampaign.total, 0);
      assert.equal(emptyCampaign.campaign.message, "Draft");
      const legacy = await service.saveContact(null, { city: "Chicago-Daniel", company: "Legacy", campaign: "Existing label" });
      await assert.rejects(() => service.saveContact(String(legacy._id), { campaignId }), { statusCode: 400 });
      const moved = await service.saveContact(String(legacy._id), { city: "Chicago", campaignId });
      assert.equal(moved.deliveryStatus, "pending");
      assert.equal(moved.campaign, "Existing label");
      assert.equal(String(moved.campaignId), campaignId);
      assert.equal((await service.dashboard({ city: "Chicago", campaignId })).total, 1);
      assert.equal(await models.batches.countDocuments({ city: "Chicago" }), 0);
      const schedule = (city, contacts) => service.schedule({
        city, contactIds: contacts.map(row => String(row._id)), campaign: "Diciembre", subject: "Consulta", message: "Hola",
        sendAt: future(), intervalMinutes: 15,
      }, "operator@example.test");
      const first = await schedule("Houston", [archived, pending]);
      advance(0.1);
      const second = await schedule("Miami", [other]);

      advance(2);
      await service.tick();
      assert.deepEqual(transmissions.map(row => row.email), ["a@example.test"]);
      const subject = transmission => "Re: Consulta [CMW-" + transmission.attemptId + "]";
      mailbox.push({ uid: 1, subject: subject(transmissions[0]), from: { address: "mailer-daemon@example.test" },
        raw: bounce(archived.email) });
      await service.tick();
      assert.equal((await models.batches.findById(first._id)).status, "paused");
      assert.equal((await models.contacts.findById(pending._id)).deliveryStatus, "pending");
      assert.equal((await models.batches.findById(second._id)).status, "scheduled");

      advance(5);
      await service.tick();
      assert.deepEqual(transmissions.map(row => row.email), ["a@example.test", "c@example.test"]);
      mailbox.push({ uid: 2, messageId: "<reply@example.test>", subject: subject(transmissions[1]),
        from: { address: other.email }, raw: "\r\nSend pricing.", plain: "Send pricing." });
      await service.tick();
      assert.equal((await models.contacts.findById(other._id)).deliveryStatus, "replied");
      const { leadId } = await service.convert(String(archived._id), { reason: "Pidió cotización por teléfono" });
      assert.equal(leadId, String(old._id));
      assert.deepEqual(await service.convert(String(archived._id), {}), { leadId });
      assert.equal((await leads.findById(old._id)).status, "contacted");
      assert.equal((await leads.findById(old._id)).campaignDetachedAt, null);
      const detail = await service.detail(String(archived._id));
      assert.deepEqual(detail.conversation, ["Conversación anterior"]);
      assert.ok(detail.priorActivity.some(record => record.title === "Nota previa"));
      assert.ok(detail.priorActivity.some(record => record.activityType === "campaign_bounced"));

      const proposal = await service.batchAction(String(first._id), { action: "request_resume", sendAt: future() }, "Assistant fixture");
      assert.equal(proposal.status, "paused");
      assert.equal((await models.contacts.findById(pending._id)).deliveryStatus, "pending");
      await service.approveBatch(String(first._id), proposal.revision, "operator@example.test");
      advance(5);
      await service.tick();
      assert.deepEqual(transmissions.map(row => row.email), ["a@example.test", "c@example.test", "b@example.test"]);
      const dashboard = await service.dashboard({ city: "Houston", status: "accepted", temperature: "cold" });
      assert.equal(dashboard.total, 1);
      const counts = dashboard.cities.find(row => row.city === "Houston");
      assert.deepEqual([counts.sent, counts.accepted, counts.bounced, counts.converted], [2, 2, 1, 1]);
      assert.equal(dashboard.cities.find(row => row.city === "Miami").replies, 1);

      const agent = { owner: "operator@example.test", preparedBy: "Assistant fixture" };
      const contact = await service.saveContact(null, { city: "Houston", company: "Nuevo", email: "d@example.test" }, agent.preparedBy);
      await service.addNote(String(contact._id), { note: "Registrada por el asistente" }, agent.preparedBy);
      assert.ok((await service.detail(String(contact._id))).campaignEvents.some(event => event.kind === "note"));
      const draftInput = { city: "Houston", contactIds: [String(contact._id)], campaign: "Siguiente",
        subject: "Cotización", message: "Mensaje de prueba", sendAt: future() };
      const draft = await service.draftBatch(draftInput, agent, "scope_test");
      assert.equal(String((await service.draftBatch(draftInput, agent, "scope_test"))._id), String(draft._id));
      advance(10);
      await service.tick();
      assert.equal(transmissions.length, 3);
      assert.equal((await models.contacts.findById(contact._id)).deliveryStatus, "pending");
      const changed = await service.editDraft(String(draft._id), {
        revision: draft.revision, sendAt: future(), message: "Mensaje corregido",
      }, agent.preparedBy);
      await assert.rejects(() => service.approveBatch(String(draft._id), draft.revision, agent.owner), /lote cambió/);
      await service.approveBatch(String(draft._id), changed.revision, agent.owner);
      advance(5);
      await service.tick();
      assert.equal(transmissions.at(-1).email, contact.email);
      assert.equal(transmissions.length, 4);

      const incoming = (await service.detail(String(other._id))).campaignEvents.find(event => event.kind === "replied");
      assert.equal(incoming.message, "Send pricing.");
      const reply = await service.draftReply(String(other._id), {
        replyEventId: incoming._id, message: "Detallo la cotización.", sendAt: future(),
      }, agent);
      const converted = await service.convert(String(other._id), {}, agent.preparedBy);
      await service.approveBatch(String(reply._id), reply.revision, agent.owner);
      advance(5);
      await service.tick();
      assert.equal(transmissions.length, 5);
      assert.equal(transmissions.at(-1).replyUid, 2);
      assert.equal((await models.contacts.findById(other._id)).deliveryStatus, "replied");
      const convertedActivity = await activity.find({ leadId: converted.leadId }).lean();
      assert.ok(convertedActivity.some(record => record.body.includes("Detallo la cotización.")));
    } finally {
      await db.connection.dropDatabase();
      await db.disconnect();
    }
  });
