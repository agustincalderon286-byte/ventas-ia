import test from "node:test";
import assert from "node:assert/strict";

import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";

const DUP_ID = "aaaaaaaaaaaaaaaaaa188925";
const KEEP_ID = "bbbbbbbbbbbbbbbbbb187235";

function makeLead(fields) {
  return {
    ...fields,
    saved: 0,
    async save() {
      this.saved += 1;
      return this;
    },
  };
}

function setup({ duplicate = {}, keep = {}, mergedAway = [] } = {}) {
  const leads = {
    [DUP_ID]: makeLead({ _id: DUP_ID, fullName: "Maurice", status: "contacted", email: "m@example.test", phone: "3125550100", photoFileNames: ["a.jpg", "b.jpg"], details: "Porch stairs.", createdAt: new Date("2026-12-10T15:00:00Z"), ...duplicate }),
    [KEEP_ID]: makeLead({ _id: KEEP_ID, fullName: "Maurice Cueva", status: "contacted", email: "", phone: "3125550100", photoFileNames: ["b.jpg", "c.jpg"], ...keep }),
  };
  const assets = [
    { _id: "asset1", leadId: DUP_ID },
    { _id: "asset2", leadId: DUP_ID },
  ];
  const activities = [];
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "patch", "delete"]) {
    app[method] = (path, handler) => routes.set(`${method} ${path}`, handler);
  }

  const handlers = registerMetalworksCrmLeadOperationRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.test" }),
    mongoose: { Types: { ObjectId: { isValid: (value) => /^[a-f0-9]{24}$/.test(String(value)) } } },
    respondError: (res, status, error) => res.status(status).json({ ok: false, error }),
    MetalworksLead: {
      findById: (id) => {
        const doc = leads[String(id)] || null;
        return { lean: async () => doc, then: (resolve, reject) => Promise.resolve(doc).then(resolve, reject) };
      },
    },
    MetalworksLeadActivity: {
      exists: async ({ leadId, activityType }) => (activityType === "lead_merged_into" && mergedAway.includes(String(leadId)) ? { _id: "x" } : null),
      find: () => ({ sort: () => ({ limit: () => ({ lean: async () => [] }) }) }),
    },
    MetalworksLeadAsset: {
      find: ({ leadId }) => ({ select: () => ({ lean: async () => assets.filter((a) => a.leadId === String(leadId)) }) }),
      updateMany: async ({ leadId }, { $set }) => {
        assets.filter((a) => a.leadId === String(leadId)).forEach((a) => {
          a.leadId = String($set.leadId);
        });
      },
    },
    cleanText: (value, limit = 200) => String(value ?? "").trim().slice(0, limit),
    cleanMultilineText: (value, limit = 200) => String(value ?? "").trim().slice(0, limit),
    normalizeStatus: (value) => String(value || "new").toLowerCase(),
    labelStatus: (value) => value,
    labelLeadSourceGroup: () => "Website",
    getLeadSourceGroup: () => "website",
    mergeAssistantUniqueValues: (...lists) => [...new Set(lists.flat())],
    appendActivity: async (activity) => {
      activities.push(activity);
      return activity;
    },
    listLeadAssets: async (leadId) => assets.filter((a) => a.leadId === String(leadId)).map((a) => ({ id: a._id })),
    cleanLead: (doc) => ({ id: doc._id, status: doc.status, email: doc.email }),
    cleanActivity: (doc) => doc,
  });

  return { handlers, routes, leads, assets, activities };
}

function fakeResponse() {
  return {
    statusCode: 200,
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

function mergeRequest(body) {
  return { params: { leadId: DUP_ID }, body, headers: {} };
}

test("without confirm, merging only says what it would do", async () => {
  const { handlers, leads, assets, activities } = setup();
  const res = fakeResponse();
  await handlers.handleLeadMerge(mergeRequest({ into: KEEP_ID }), res);

  assert.equal(res.body.executed, false);
  assert.equal(res.body.plan.photosToMove, 2);
  assert.deepEqual(res.body.plan.fieldsToFill, ["email"]);
  assert.equal(leads[DUP_ID].status, "contacted");
  assert.equal(leads[DUP_ID].saved, 0);
  assert.equal(leads[KEEP_ID].saved, 0);
  assert.ok(assets.every((a) => a.leadId === DUP_ID));
  assert.equal(activities.length, 0);
});

test("a confirmed merge moves the photos, fills empty fields, archives the copy and deletes nothing", async () => {
  const { handlers, leads, assets, activities } = setup();
  const res = fakeResponse();
  await handlers.handleLeadMerge(mergeRequest({ into: KEEP_ID, confirm: true }), res);

  assert.equal(res.body.executed, true);
  assert.ok(assets.every((a) => a.leadId === KEEP_ID));
  assert.equal(leads[KEEP_ID].email, "m@example.test");
  assert.equal(leads[KEEP_ID].fullName, "Maurice Cueva");
  assert.deepEqual(leads[KEEP_ID].photoFileNames, ["b.jpg", "c.jpg", "a.jpg"]);
  assert.equal(leads[DUP_ID].status, "archived");
  assert.deepEqual(activities.map((a) => [a.leadId, a.activityType]), [
    [KEEP_ID, "lead_merged"],
    [DUP_ID, "lead_merged_into"],
  ]);
  assert.equal(activities[1].meta.previousStatus, "contacted");
  assert.deepEqual(activities[0].meta.movedAssetIds, ["asset1", "asset2"]);
});

test("a lead can't be merged twice, into itself, into a merged lead, or with a calendar event", async () => {
  const cases = [
    [{ mergedAway: [DUP_ID], duplicate: { status: "archived" } }, { into: KEEP_ID, confirm: true }, 409],
    [{ mergedAway: [KEEP_ID], keep: { status: "archived" } }, { into: KEEP_ID, confirm: true }, 409],
    [{ duplicate: { googleCalendarEventId: "evt1" } }, { into: KEEP_ID, confirm: true }, 409],
    [{}, { into: DUP_ID, confirm: true }, 400],
    [{}, { confirm: true }, 400],
  ];

  for (const [options, body, status] of cases) {
    const { handlers, leads, activities } = setup(options);
    const res = fakeResponse();
    await handlers.handleLeadMerge(mergeRequest(body), res);
    assert.equal(res.statusCode, status, JSON.stringify(body));
    assert.equal(leads[DUP_ID].saved, 0);
    assert.equal(activities.length, 0);
  }
});
