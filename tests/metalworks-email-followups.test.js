import test from "node:test";
import assert from "node:assert/strict";
import sharp from "sharp";
import { emailAudienceEntry, nextEmailFollowup, registerMetalworksEmailFollowups } from "../src/metalworks-crm/email-followups.js";
import { parseCrmDatetimeInput } from "../src/metalworks-crm.js";

const parse = value => parseCrmDatetimeInput(value, "America/Chicago");

test("monthly follow-ups preserve the Chicago hour and recover the original day after short months", () => {
  const anchor = parse("2027-01-31T18:00");
  const february = nextEmailFollowup(anchor, anchor, "monthly", parse);
  assert.equal(february.toISOString(), "2027-03-01T00:00:00.000Z");
  assert.equal(nextEmailFollowup(anchor, february, "monthly", parse).toISOString(), "2027-03-31T23:00:00.000Z");
  assert.equal(nextEmailFollowup(anchor, parse("2027-06-15T09:00"), "monthly", parse).toISOString(), "2027-06-30T23:00:00.000Z");
  assert.equal(nextEmailFollowup(anchor, february, null, parse), null);
});

test("intervals preserve local wall time when daylight saving starts", () => {
  const anchor = parse("2027-03-13T18:00");
  assert.equal(nextEmailFollowup(anchor, anchor, 1, parse).toISOString(), "2027-03-14T23:00:00.000Z");
});

test("posventa keeps its relationship filters while marketing permits staff-selected contacts", () => {
  const entry = lead => emailAudienceEntry(lead, "past_client", item => !!item.cold, value => value || "new");
  const lead = { _id: "lead", fullName: "Example", email: "Client@EXAMPLE.COM", status: "new" };
  assert.equal(entry(lead), null);
  const contacted = { ...lead, lastCustomerSmsAt: new Date("2026-01-01") };
  assert.equal(entry(contacted).email, "client@example.com");
  for (const status of ["lost", "archived"]) assert.equal(entry({ ...contacted, status }), null);
  assert.equal(entry({ ...contacted, cold: true }), null);
  assert.equal(entry({ ...lead, status: "won" }).email, "client@example.com");
  const promotion = lead => emailAudienceEntry(lead, "promotion", item => !!item.cold, value => value || "new");
  assert.equal(promotion({ ...lead, cold: true }).email, "client@example.com");
  assert.equal(promotion({ ...lead, status: "archived" }).email, "client@example.com");
  assert.equal(promotion({ ...lead, email: "invalid" }), null);
  assert.equal(emailAudienceEntry({ ...lead, status: "won" }, "estimate_followup", () => false, value => value), null);
});

function mockDatabase() {
  class Schema { index() {} }
  Schema.Types = { Mixed: Object };
  const equal = (value, target) => value instanceof Date && target instanceof Date ? +value === +target : value === target;
  const matches = (row, filter) => Object.entries(filter).every(([key, predicate]) => {
    const value = row[key];
    if (predicate && "$in" in Object(predicate)) return predicate.$in.includes(value);
    if (predicate && "$ne" in Object(predicate)) return (value ?? null) !== predicate.$ne;
    if (predicate && "$lte" in Object(predicate)) return value <= predicate.$lte;
    return equal(value, predicate);
  });
  const query = value => ({ lean: async () => structuredClone(value), sort() { return this; }, limit() { return this; }, select() { return this; } });
  const mongoose = { Schema, connection: { readyState: 1 }, models: {}, model(name) {
    const rows = new Map();
    const find = filter => [...rows.values()].filter(row => matches(row, filter));
    const update = (filter, changes, options = {}) => {
      let row = find(filter)[0];
      if (!row && options.upsert) {
        row = { ...filter, ...changes.$setOnInsert };
        rows.set(row._id, row);
      }
      if (row) Object.assign(row, changes.$set);
      return row;
    };
    return mongoose.models[name] = {
      find: filter => query(find(filter)),
      findById: id => query(rows.get(id)),
      findOne: filter => query(find(filter)[0]),
      exists: async filter => Boolean(find(filter).length),
      findOneAndUpdate: (filter, changes, options) => query(update(filter, changes, options)),
      updateOne: async (filter, changes) => ({ matchedCount: Number(Boolean(update(filter, changes))) }),
      async create(row) {
        if (rows.has(row._id)) throw Object.assign(Error("duplicate"), { code: 11000 });
        rows.set(row._id, structuredClone(row));
      },
    };
  } };
  return { mongoose, query };
}

test("draft, approve, send, log and unsubscribe without re-sending the same occurrence", async () => {
  const { mongoose, query } = mockDatabase();
  const app = { routes: new Map() };
  for (const method of ["get", "post"]) app[method] = (path, fn) => app.routes.set(method.toUpperCase() + " " + path, fn);
  const sendBodies = [];
  const history = [];
  const lead = { _id: "a".repeat(24), fullName: "Client", status: "won", email: "client@example.com" };
  let time = parse("2027-01-01T10:00");
  const options = {
    mongoose,
    requireAuth: async () => ({ email: "staff@example.com" }),
    leads: { find: () => query([lead]), findById: () => query(lead) },
    appendActivity: async value => history.push(value),
    normalizeStatus: value => value,
    isCold: () => false,
    parseLocal: parse,
    getAllowedEmails: () => ["staff@example.com"],
    env: { NODE_ENV: "test", CMWF_DOCUMENT_MAIL_TOKEN: "mock", CMWF_FOLLOWUP_POSTAL_ADDRESS: "Example postal address" },
    now: () => time,
    fetchImpl: async (url, options) => {
      if (url.endsWith("/me")) return Response.json({ data: { mailboxes: [{ address: "info@cmwnf.com", resourceId: "mailbox_mock" }] } });
      sendBodies.push(JSON.parse(options.body));
      return new Response(null, { status: 204 });
    },
  };
  const { tick } = registerMetalworksEmailFollowups(app, options);
  const base = "/api/metalworks-crm/v1/email-followups";
  async function call(method, path, body, params = {}) {
    const res = { code: 200, set() {}, type() { return this; }, status(n) { this.code = n; return this; },
      json(value) { this.body = value; }, send(value) { this.body = value; }, sendStatus(n) { this.code = n; } };
    await app.routes.get(method + " " + path)({ method, body, params, is: () => true, get: () => "test-request-" + (body?.subject || "other").replace(/[^a-zA-Z0-9]/g, "-") }, res);
    return res;
  }
  const payload = { leadIds: [lead._id, lead._id], purpose: "past_client", subject: "How is your gate?",
    message: "<Reply with feedback>", sendAt: "2027-01-02T18:00", interval: "monthly" };
  const { body: draft } = await call("POST", base, payload);
  assert.equal(draft.status, "draft");
  assert.equal(draft.recipients.length, 1);
  const replay = await call("POST", base, payload);
  assert.equal(replay.body.id, draft.id);
  assert.equal((await call("POST", base + "/:id/approve", {}, { id: draft.id })).code, 409);
  await tick();
  assert.equal(sendBodies.length, 0);
  const approved = await call("POST", base + "/:id/approve", draft.confirm, { id: draft.id });
  assert.equal(approved.body.status, "scheduled");
  time = parse("2027-01-02T18:00");
  await Promise.all([tick(), tick()]);
  await tick();
  assert.equal(sendBodies.length, 1);
  assert.deepEqual(sendBodies[0].to, [lead.email]);
  assert.match(sendBodies[0].html, /&lt;Reply with feedback&gt;/);
  assert.equal(history.length, 1);
  const optOutToken = /email-preferences\/([0-9a-f]{64})/.exec(sendBodies[0].text)[1];
  assert.equal((await call("POST", "/metalworks-crm/email-preferences/:token", {}, { token: optOutToken })).code, 200);
  time = parse("2027-02-02T18:00");
  await tick();
  assert.equal(sendBodies.length, 1);
  const result = await call("GET", base + "/:id", null, { id: draft.id });
  assert.deepEqual(new Set(result.body.attempts.map(item => item.state)), new Set(["accepted", "skipped"]));
  const internalWorker = registerMetalworksEmailFollowups(app, {
    ...options, env: { ...options.env, CMWF_FOLLOWUP_TEST_ONLY: "true" },
  });
  lead.email = "other@example.com";
  const internalAt = "2027-02-03T10:00";
  const blocked = await call("POST", base, { ...payload, subject: "Blocked", sendAt: internalAt });
  assert.equal((await call("POST", base + "/:id/approve", blocked.body.confirm, { id: blocked.body.id })).code, 409);
  const flyer = await sharp({ create: { width: 10, height: 10, channels: 3, background: "#14314c" } }).png().toBuffer();
  const internal = await call("POST", base, { purpose: "internal_test", sendAt: internalAt, subject: "Flyer interno",
    message: "Prueba", flyer: "data:image/png;base64," + flyer.toString("base64") });
  assert.deepEqual(internal.body.recipients.map(row => row.email), ["info@cmwnf.com"]);
  assert.equal((await call("POST", base + "/:id/approve", internal.body.confirm, { id: internal.body.id })).code, 200);
  time = parse(internalAt);
  await internalWorker.tick();
  assert.equal(sendBodies.length, 2);
  assert.deepEqual(sendBodies[1].to, ["info@cmwnf.com"]);
  assert.equal(sendBodies[1].attachments[0].contentType, "image/jpeg");
  assert.equal(history.length, 1);
});
