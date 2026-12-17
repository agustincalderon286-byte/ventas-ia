import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import express from "express";
import mongoose from "mongoose";
import { authenticateMetalworksApiKey, createMetalworksApiKeyToken, hashMetalworksApiKey } from "../src/metalworks-crm/api-keys.js";
import { expansionCompany, expansionModels } from "../src/metalworks-crm/expansion-model.js";
import { readCampaignMailEvent } from "../src/metalworks-crm/expansion-mail.js";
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

test("keeps the UI private and grants an authenticated assistant read-only access to campaigns", async () => {
  const app = express();
  app.use(express.json());
  const getAuth = req => req.get("x-test-internal-user") ? { email: "operator@example.test" } : null;
  const token = createMetalworksApiKeyToken();
  const owner = "operator@example.test";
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
    assert.equal((await fetch(url + v1, { ...assistant, method: "POST" })).status, 404);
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
            transmissions.push({ batchId: String(batch._id), attemptId: String(row._id), email: row.email });
            return { kind: "accepted" };
          },
          async inbox(after) { return { path: "fixture", messages: mailbox.filter(item => item.uid > (after ?? 0)) }; },
          async source(path, uid) { return mailbox.find(item => item.uid === uid).raw; },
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
      mailbox.push({ uid: 2, subject: subject(transmissions[1]), from: { address: other.email }, raw: "\r\nSend pricing." });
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

      await service.batchAction(String(first._id), { action: "resume", sendAt: future() });
      advance(5);
      await service.tick();
      assert.deepEqual(transmissions.map(row => row.email), ["a@example.test", "c@example.test", "b@example.test"]);
      const dashboard = await service.dashboard({ city: "Houston", status: "accepted", temperature: "cold" });
      assert.equal(dashboard.total, 1);
      const counts = dashboard.cities.find(row => row.city === "Houston");
      assert.deepEqual([counts.sent, counts.accepted, counts.bounced, counts.converted], [2, 2, 1, 1]);
      assert.equal(dashboard.cities.find(row => row.city === "Miami").replies, 1);
    } finally {
      await db.connection.dropDatabase();
      await db.disconnect();
    }
  });
