import test from "node:test";
import assert from "node:assert/strict";

import { registerMetalworksApplicantApiRoutes } from "../src/metalworks-crm/api-applicants.js";

const OWNER = "owner@example.test";
const LEAD_ID = "64b000000000000000000001";

function query(result) {
  const chain = { sort: () => chain, limit: () => chain, lean: async () => result };
  return chain;
}

function setup({ findApplicantLeadId } = {}) {
  const routes = [];
  const app = {};
  for (const method of ["get", "post", "patch"]) {
    app[method] = (path, handler) => routes.push({ method, path, handler });
  }

  const applicants = [];
  const activities = [];
  const finds = [];
  const lead = { _id: LEAD_ID, fullName: "Caller +13125550100", phone: "3125550100", phoneDisplay: "+13125550100", status: "new" };
  const leadUpdates = [];
  let nextId = 1;

  const withMethods = (row) => Object.assign(row, {
    toObject() { return { ...row }; },
    async save() { row.saved = (row.saved || 0) + 1; },
  });

  const MetalworksApplicant = {
    find(filter) { finds.push(filter); return query(applicants.filter((a) => (filter.status?.$ne ? a.status !== filter.status.$ne : !filter.status || a.status === filter.status))); },
    findOne(filter) {
      const match = applicants.find((a) => a.status !== "archived" && filter.$or.some((cond) => Object.entries(cond).every(([k, v]) => a[k] === v)));
      return query(match || null);
    },
    findById(id) {
      const found = applicants.find((a) => String(a._id) === String(id)) || null;
      return Object.assign(Promise.resolve(found), { lean: async () => found && { ...found } });
    },
    async create(fields) {
      const row = withMethods({ _id: `64c0000000000000000000${String(nextId++).padStart(2, "0")}`, ...fields });
      applicants.push(row);
      return row;
    },
  };

  registerMetalworksApplicantApiRoutes(app, {
    requireAuth: async () => ({ email: OWNER, via: "api_key", apiKeyId: "k1", apiKeyLabel: "Goku Blue" }),
    mongoose: { Types: { ObjectId: { isValid: (value) => /^[a-f0-9]{24}$/.test(String(value)) } } },
    MetalworksApplicant,
    MetalworksLead: {
      findById: (id) => query(String(id) === LEAD_ID ? { ...lead } : null),
      async updateOne(filter, change) {
        leadUpdates.push({ filter, change });
        const open = !filter.status.$nin.includes(lead.status);
        if (open) Object.assign(lead, change.$set);
        return { modifiedCount: open ? 1 : 0 };
      },
    },
    MetalworksLeadActivity: {
      findOne: (filter) => query(activities.find((a) => a.externalEventKey && a.externalEventKey === filter.externalEventKey) || null),
      find: (filter) => query(activities.filter((a) => String(a.applicantId) === String(filter.applicantId))),
    },
    cleanApplicant: (doc) => doc && {
      ...doc, id: String(doc._id), statusLabel: doc.status, phoneDisplay: doc.phoneDisplay, detailsSummary: doc.detailsSummary || "",
    },
    cleanActivity: (doc) => doc && { title: doc.title, body: doc.body },
    async appendActivity(entry) {
      const row = { ...entry, apiKeyLabel: entry.req ? "Goku Blue" : "" };
      delete row.req;
      activities.push(row);
      return row;
    },
    cleanText: (value, limit = 200) => String(value ?? "").trim().slice(0, limit),
    normalizePhone: (value) => String(value || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, ""),
    normalizeEmail: (value) => (/^\S+@\S+\.\S+$/.test(String(value || "").trim()) ? String(value).trim().toLowerCase() : ""),
    normalizeYesNo: (value) => (/^(s[ií]|yes)$/i.test(value) ? "yes" : /^no$/i.test(value) ? "no" : ""),
    parseCrmDatetimeInput: (value) => new Date(`${value}:00-06:00`),
    statusOptions: ["new", "interview_requested", "interview_scheduled", "archived"],
    closedLeadStatuses: ["won", "lost", "archived"],
    now: () => new Date("2026-12-14T18:00:00Z"),
    ...(findApplicantLeadId ? { findApplicantLeadId } : {}),
  });

  async function call(method, path, { body = {}, params = {}, query: q = {}, headers = {} } = {}) {
    const route = routes.find((item) => item.method === method && item.path === `/api/metalworks-crm/v1${path}`);
    assert.ok(route, `${method} ${path} exists`);
    const res = {
      statusCode: 200,
      body: null,
      status(code) { this.statusCode = code; return this; },
      json(payload) { this.body = payload; return this; },
    };
    await route.handler({ body, params, query: q, headers }, res);
    return res;
  }

  return { routes, call, applicants, activities, lead, leadUpdates, finds };
}

test("a job seeker who called becomes a candidate, and the call's lead is archived with a note", async () => {
  const { call, applicants, activities, lead } = setup();

  const res = await call("post", "/applicants", {
    body: { fullName: "Welder Test", positionApplied: "Soldador", hasTools: "sí", notes: "Rigo habló con él.", fromLeadId: LEAD_ID },
    headers: { "idempotency-key": "a1" },
  });

  assert.equal(res.statusCode, 201);
  assert.equal(res.body.applicant.fullName, "Welder Test");
  assert.equal(res.body.applicant.phone, "+13125550100");
  assert.equal(res.body.applicant.hasTools, "yes");
  assert.equal(res.body.archivedLeadId, LEAD_ID);
  assert.equal(applicants[0].phone, "3125550100");
  assert.equal(applicants[0].sourceType, "assistant_api");
  assert.equal(lead.status, "archived");

  const titles = activities.map((a) => a.title);
  assert.deepEqual(titles, ["Candidato agregado por asistente", "Nota privada", "Pasó a Candidatos"]);
  assert.ok(activities.every((a) => a.apiKeyLabel === "Goku Blue"), "every change says which assistant made it");
  assert.equal(activities[2].leadId, LEAD_ID);

  // Repeating the same request does not create a second candidate.
  const again = await call("post", "/applicants", { body: { fullName: "Welder Test", fromLeadId: LEAD_ID }, headers: { "idempotency-key": "a1" } });
  assert.equal(again.statusCode, 200);
  assert.equal(again.body.idempotentReplay, true);
  assert.equal(applicants.length, 1);
});

test("creating a candidate needs a valid phone or email, and refuses a duplicate unless allowed", async () => {
  const { call, applicants } = setup();

  assert.equal((await call("post", "/applicants", { body: { fullName: "No Contact" } })).body.code, "contact_required");
  assert.equal((await call("post", "/applicants", { body: { phone: "555" } })).body.code, "invalid_phone");
  assert.equal((await call("post", "/applicants", { body: { email: "nope" } })).body.code, "invalid_email");
  assert.equal((await call("post", "/applicants", { body: { phone: "3125550199", fromLeadId: "x" } })).body.code, "invalid_lead_id");
  assert.equal((await call("post", "/applicants", { body: { phone: "3125550199", fromLeadId: "64b000000000000000000009" } })).statusCode, 404);
  assert.equal(applicants.length, 0);

  assert.equal((await call("post", "/applicants", { body: { phone: "(312) 555-0199" } })).statusCode, 201);
  const duplicate = await call("post", "/applicants", { body: { phone: "312 555 0199" } });
  assert.equal(duplicate.statusCode, 409);
  assert.equal(duplicate.body.code, "possible_duplicate");
  assert.equal(duplicate.body.duplicate.id, applicants[0].id ?? String(applicants[0]._id));

  assert.equal((await call("post", "/applicants", { body: { phone: "312 555 0199", allowDuplicate: true } })).statusCode, 201);
  assert.equal(applicants.length, 2);
});

test("a lead that was already closed is not touched when its caller becomes a candidate", async () => {
  const { call, lead } = setup();
  lead.status = "won";
  const res = await call("post", "/applicants", { body: { fromLeadId: LEAD_ID } });
  assert.equal(res.statusCode, 201);
  assert.equal(res.body.archivedLeadId, undefined);
  assert.equal(lead.status, "won");
});

test("changing a candidate accepts only known fields, statuses and dates with an hour", async () => {
  const { call, applicants, activities } = setup();
  await call("post", "/applicants", { body: { phone: "3125550199" } });
  const id = String(applicants[0]._id);

  assert.equal((await call("patch", "/applicants/:applicantId", { params: { applicantId: id }, body: { privateNotes: "x" } })).body.code, "unknown_fields");
  assert.equal((await call("patch", "/applicants/:applicantId", { params: { applicantId: id }, body: { status: "hired" } })).body.code, "invalid_status");
  assert.equal((await call("patch", "/applicants/:applicantId", { params: { applicantId: id }, body: { nextActionAt: "2026-12-16" } })).body.code, "invalid_datetime");
  assert.equal((await call("patch", "/applicants/:applicantId", { params: { applicantId: id }, body: {} })).body.code, "nothing_to_change");
  assert.equal((await call("patch", "/applicants/:applicantId", { params: { applicantId: "bad" }, body: { status: "new" } })).statusCode, 400);
  assert.equal(applicants[0].saved, undefined);

  const ok = await call("patch", "/applicants/:applicantId", {
    params: { applicantId: id },
    body: { status: "interview_scheduled", nextAction: "Entrevista con Rigo", nextActionAt: "2026-12-16T10:00" },
  });
  assert.equal(ok.statusCode, 200);
  assert.equal(applicants[0].status, "interview_scheduled");
  assert.equal(applicants[0].nextActionAt.toISOString(), "2026-12-16T16:00:00.000Z");
  assert.equal(activities.at(-1).title, "Candidato actualizado");
});

test("notes on a candidate are saved once per Idempotency-Key and empty notes are refused", async () => {
  const { call, applicants, activities } = setup();
  await call("post", "/applicants", { body: { phone: "3125550199" } });
  const params = { applicantId: String(applicants[0]._id) };

  assert.equal((await call("post", "/applicants/:applicantId/notes", { params, body: { text: " " } })).body.code, "text_required");
  const first = await call("post", "/applicants/:applicantId/notes", { params, body: { text: "Tiene camioneta." }, headers: { "idempotency-key": "n1" } });
  const second = await call("post", "/applicants/:applicantId/notes", { params, body: { text: "Tiene camioneta." }, headers: { "idempotency-key": "n1" } });
  assert.equal(first.statusCode, 201);
  assert.equal(second.statusCode, 200);
  assert.equal(second.body.idempotentReplay, true);
  assert.equal(activities.filter((a) => a.body === "Tiene camioneta.").length, 1);
});

test("the list hides archived candidates and finds them by the last digits of the phone", async () => {
  const { call, finds } = setup();
  assert.equal((await call("get", "/applicants", { query: { status: "hired" } })).body.code, "invalid_status");

  await call("get", "/applicants");
  assert.deepEqual(finds.at(-1), { status: { $ne: "archived" } });

  await call("get", "/applicants", { query: { q: "(312) 555-0199" } });
  assert.deepEqual(finds.at(-1).phone, { $regex: "3125550199$" });

  await call("get", "/applicants", { query: { q: "juan.", status: "archived" } });
  assert.deepEqual(finds.at(-1), { status: "archived", fullName: { $regex: "juan\\.", $options: "i" } });
});

test("a candidate moved from a lead keeps the way to that lead's calls and transcripts", async () => {
  const { call, applicants } = setup({ findApplicantLeadId: async (doc) => (doc.fromLeadId ? String(doc.fromLeadId) : "") });
  const created = await call("post", "/applicants", { body: { fullName: "Welder Test", fromLeadId: LEAD_ID } });
  assert.equal(String(applicants[0].fromLeadId), LEAD_ID);
  const detail = await call("get", "/applicants/:applicantId", { params: { applicantId: created.body.applicant.id } });
  assert.equal(detail.body.applicant.leadId, LEAD_ID);
  assert.equal(detail.body.applicant.callsUrl, `/api/metalworks-crm/v1/leads/${LEAD_ID}/calls`);

  const plain = setup();
  const alone = await plain.call("post", "/applicants", { body: { fullName: "Walk In", phone: "3125550188" } });
  assert.equal(plain.applicants[0].fromLeadId, undefined);
  const aloneDetail = await plain.call("get", "/applicants/:applicantId", { params: { applicantId: alone.body.applicant.id } });
  assert.equal(aloneDetail.body.applicant.callsUrl, undefined);
});
