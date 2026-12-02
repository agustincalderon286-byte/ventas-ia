import test from "node:test";
import assert from "node:assert/strict";

import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";
import {
  formatDateTimeLabel,
  getClientIp,
  getMetalworksJobMapWindow,
  parseLeadAssetUploadsSkippingInvalid,
} from "../src/metalworks-crm.js";

function createResponse() {
  return {
    statusCode: 200,
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(payload) {
      this.body = payload;
      return this;
    },
  };
}

test("deleting a lead clears its activity, photos and chat push devices", async () => {
  const calls = [];
  const leadId = "64b7f0c2a1b2c3d4e5f60718";
  const model = (name) => ({
    deleteMany: async (query) => calls.push([name, "deleteMany", query]),
    deleteOne: async (query) => calls.push([name, "deleteOne", query]),
    updateMany: async (query) => calls.push([name, "updateMany", query]),
  });
  const routes = [];
  const app = {
    get: () => {},
    post: () => {},
    patch: () => {},
    delete: (path, handler) => routes.push({ path, handler }),
  };

  registerMetalworksCrmLeadOperationRoutes(app, {
    requireAuth: async () => ({ email: "admin@example.test" }),
    mongoose: { Types: { ObjectId: { isValid: () => true } } },
    respondError: (res, status, error) => res.status(status).json({ error }),
    cleanText: (value) => String(value || ""),
    MetalworksLead: {
      ...model("lead"),
      findById: () => ({ select: async () => ({ _id: leadId, fullName: "Test Customer" }) }),
    },
    MetalworksLeadActivity: model("activity"),
    MetalworksLeadAsset: model("asset"),
    MetalworksPublicChatWebPushDevice: model("pushDevice"),
  });

  const deleteRoute = routes.find((route) => route.path === "/api/metalworks-crm/leads/:leadId");
  const res = createResponse();
  await deleteRoute.handler({ params: { leadId } }, res);

  assert.equal(res.statusCode, 200);
  assert.equal(res.body.ok, true);
  assert.deepEqual(
    calls.map(([name, method]) => `${name}.${method}`).sort(),
    ["activity.deleteMany", "asset.deleteMany", "lead.deleteOne", "pushDevice.updateMany"],
  );
});

test("job map 'today' covers the Chicago calendar day, not the UTC day", () => {
  // 2026-12-01 23:30 UTC is 17:30 on Dec 1 in Chicago (CST, UTC-6).
  const window = getMetalworksJobMapWindow("today", new Date("2026-12-01T23:30:00Z"));

  assert.equal(window.start.toISOString(), "2026-12-01T06:00:00.000Z");
  assert.equal(window.end.toISOString(), "2026-12-02T05:59:59.999Z");
});

test("job map week window spans seven Chicago days across DST changes", () => {
  // Week starting Nov 1 2026 crosses the end of daylight saving time.
  const window = getMetalworksJobMapWindow("week", new Date("2026-11-01T12:00:00Z"));

  assert.equal(window.start.toISOString(), "2026-11-01T05:00:00.000Z");
  assert.equal(window.end.toISOString(), "2026-11-08T05:59:59.999Z");
});

test("date-time labels default to Chicago time", () => {
  assert.equal(formatDateTimeLabel("2026-12-02T03:00:00Z"), "Dec 1, 2026, 9:00 PM");
});

test("one invalid photo is skipped instead of rejecting the whole lead", () => {
  const validPhoto = {
    fileName: "gate.png",
    dataUrl: `data:image/png;base64,${Buffer.from("png-bytes").toString("base64")}`,
  };
  const parsed = parseLeadAssetUploadsSkippingInvalid(
    [validPhoto, { fileName: "notes.pdf", dataUrl: "data:application/pdf;base64,AAAA" }, { dataUrl: "" }],
    8,
  );

  assert.equal(parsed.length, 1);
  assert.equal(parsed[0].mimeType, "image/png");
  assert.deepEqual(parseLeadAssetUploadsSkippingInvalid(undefined), []);
});

test("client IP comes from Express's trusted req.ip, not a spoofable header", () => {
  const ip = getClientIp({
    ip: "203.0.113.10",
    headers: { "x-forwarded-for": "198.51.100.1, 203.0.113.10" },
  });

  assert.equal(ip, "203.0.113.10");
});
