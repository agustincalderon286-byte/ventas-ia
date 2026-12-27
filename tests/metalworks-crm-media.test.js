import test from "node:test";
import assert from "node:assert/strict";
import { Readable } from "node:stream";

import {
  METALWORKS_MEDIA_IMAGE_MAX_BYTES,
  METALWORKS_MEDIA_VIDEO_MAX_BYTES,
  buildMediaKey,
  classifyMediaType,
  cleanMediaFileName,
  createMetalworksMediaStore,
  parseMediaDataUrl,
  readRequestBody,
} from "../src/metalworks-crm/media.js";
import { registerMetalworksCrmApiRoutes } from "../src/metalworks-crm/api-routes.js";
import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";

const LEAD_ID = "64b000000000000000000001";
const V1 = "/api/metalworks-crm/v1";

test("photos and videos are told apart, with their own size limits", () => {
  assert.deepEqual(classifyMediaType("image/jpg"), { mimeType: "image/jpeg", kind: "image", maxBytes: METALWORKS_MEDIA_IMAGE_MAX_BYTES });
  assert.equal(classifyMediaType("video/quicktime").kind, "video");
  assert.equal(classifyMediaType("video/mp4; codecs=avc1").maxBytes, METALWORKS_MEDIA_VIDEO_MAX_BYTES);
  assert.equal(classifyMediaType("application/pdf"), null);
  assert.equal(classifyMediaType("text/html"), null);
  assert.deepEqual(parseMediaDataUrl("data:text/html;base64,PGI+"), { unsupportedType: "text/html" });
  assert.equal(parseMediaDataUrl("not a data url"), null);
  assert.equal(parseMediaDataUrl("data:image/png;base64,aGVsbG8=").buffer.toString(), "hello");
});

test("file names and storage keys can't escape the lead's folder", () => {
  assert.equal(cleanMediaFileName("../../etc/passwd"), "..-..-etc-passwd");
  assert.equal(cleanMediaFileName(""), "archivo");
  const key = buildMediaKey(LEAD_ID, "../Video de la reja.MOV", new Date("2026-12-10T12:00:00Z"));
  assert.match(key, new RegExp(`^leads/${LEAD_ID}/1796904000000-[a-f0-9]{12}-[A-Za-z0-9._-]+$`));
  assert.ok(!key.slice(`leads/${LEAD_ID}/`.length).includes("/"));
});

test("the video store stays off until its keys are set", () => {
  assert.equal(createMetalworksMediaStore({}), null);
  assert.equal(createMetalworksMediaStore({ METALWORKS_MEDIA_R2_ACCOUNT_ID: "a".repeat(32) }), null);
  assert.ok(
    createMetalworksMediaStore({
      METALWORKS_MEDIA_R2_ACCOUNT_ID: "a".repeat(32),
      METALWORKS_MEDIA_R2_ACCESS_KEY_ID: "id",
      METALWORKS_MEDIA_R2_SECRET_ACCESS_KEY: "secret",
    }),
  );
});

test("reading an upload stops at the size limit", async () => {
  assert.equal((await readRequestBody(Readable.from([Buffer.from("abc"), Buffer.from("de")]), 10)).toString(), "abcde");
  await assert.rejects(readRequestBody(Readable.from([Buffer.alloc(6), Buffer.alloc(6)]), 10), { code: "too_large" });
});

function setup({ mediaStore = null, existing = null, olderRecordings = [] } = {}) {
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "patch", "all", "delete"]) {
    app[method] = (path, handler) => routes.set(`${method} ${path}`, handler);
  }
  const lead = {
    _id: LEAD_ID,
    photoFileNames: ["old.jpg"],
    saved: 0,
    async save() {
      this.saved += 1;
    },
  };
  const created = [];
  const activities = [];

  registerMetalworksCrmApiRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.test", via: "api_key" }),
    mongoose: { Types: { ObjectId: { isValid: (value) => /^[a-f0-9]{24}$/.test(String(value)) } } },
    MetalworksLead: { findById: () => ({ lean: async () => lead, then: (resolve) => resolve(lead) }) },
    MetalworksLeadAsset: {
      findOne: query => ({ select: () => ({
        lean: async () => existing || created.find(row => query.uploadId && row.uploadId === query.uploadId),
      }) }),
      find: query => ({
        select: () => ({
          sort: () => ({ limit: () => ({ lean: async () => created }) }),
          lean: async () => [...created, ...olderRecordings].filter(row => row.leadId === query.leadId
            && row.sourceType === query.sourceType && query.$or.some(filter => filter.fileName
              ? !row.visitSessionId && filter.fileName.test(row.fileName)
              : filter.visitSessionId.$in.includes(row.visitSessionId))),
        }),
      }),
      create: async (fields) => {
        const doc = { _id: (BigInt("0x64b0000000000000000000aa") + BigInt(created.length)).toString(16), ...fields };
        created.push(doc);
        return doc;
      },
    },
    appendActivity: async (activity) => activities.push(activity),
    cleanText: (value, limit = 200) => String(value ?? "").trim().slice(0, limit),
    getAllowedEmails: () => [],
    getMetalworksCrmProfile: () => ({}),
    statusOptions: [],
    closedStatuses: [],
    handlers: {},
    mediaStore,
  });

  const list = async () => {
    const res = fakeResponse();
    await routes.get(`get ${V1}/leads/:leadId/media`)({ params: { leadId: LEAD_ID }, query: {} }, res);
    return res.body.assets;
  };
  return { upload: routes.get(`post ${V1}/leads/:leadId/media`), lead, created, activities, list };
}

function rawRequest(bytes, headers) {
  const req = Readable.from([bytes]);
  req.params = { leadId: LEAD_ID };
  req.headers = { "content-length": String(bytes.length), ...headers };
  req.body = {};
  return req;
}

function fakeResponse() {
  return {
    statusCode: 200,
    body: null,
    headers: {},
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(body) {
      this.body = body;
      return this;
    },
    set(name, value) { this.headers[name] = value; },
    setHeader(name, value) {
      this.headers[name] = value;
    },
    redirect(code, url) {
      this.statusCode = code;
      this.location = url;
    },
  };
}

test("a photo sent as raw bytes is saved on the lead and noted in its history", async () => {
  const { upload, lead, created, activities } = setup();
  const res = fakeResponse();
  await upload(rawRequest(Buffer.from("jpegbytes"), { "content-type": "image/jpeg", "x-file-name": encodeURIComponent("Reja frente.jpg") }), res);

  assert.equal(res.statusCode, 201);
  assert.equal(res.body.asset.kind, "image");
  assert.equal(res.body.asset.downloadUrl, `${V1}/assets/64b0000000000000000000aa/content`);
  assert.equal(created[0].storage, "mongo");
  assert.equal(created[0].fileData.toString(), "jpegbytes");
  assert.deepEqual(lead.photoFileNames, ["old.jpg", "Reja frente.jpg"]);
  assert.equal(activities[0].title, "Foto agregada");
});

test("a photo can also come as JSON, and an unknown type or oversized file is refused", async () => {
  const { upload, created } = setup();
  const res = fakeResponse();
  await upload({ params: { leadId: LEAD_ID }, headers: { "content-type": "application/json" }, body: { fileName: "a.png", dataUrl: "data:image/png;base64,aGVsbG8=" } }, res);
  assert.equal(res.statusCode, 201);
  assert.equal(created[0].sizeBytes, 5);

  const pdf = fakeResponse();
  await upload(rawRequest(Buffer.from("x"), { "content-type": "application/pdf" }), pdf);
  assert.equal(pdf.statusCode, 415);

  const big = fakeResponse();
  const req = rawRequest(Buffer.from("x"), { "content-type": "image/jpeg" });
  req.headers["content-length"] = String(METALWORKS_MEDIA_IMAGE_MAX_BYTES + 1);
  await upload(req, big);
  assert.equal(big.statusCode, 413);
  assert.equal(created.length, 1);
});

test("videos go to the video store; without it the API says so and saves nothing", async () => {
  const off = setup();
  const refused = fakeResponse();
  await off.upload(rawRequest(Buffer.from("movbytes"), { "content-type": "video/quicktime", "x-file-name": "reja.mov" }), refused);
  assert.equal(refused.statusCode, 503);
  assert.equal(refused.body.code, "video_storage_not_configured");
  assert.equal(off.created.length, 0);

  const puts = [];
  const on = setup({ mediaStore: { put: async (item) => puts.push(item) } });
  const res = fakeResponse();
  await on.upload(rawRequest(Buffer.from("movbytes"), { "content-type": "video/quicktime", "x-file-name": "reja.mov" }), res);
  assert.equal(res.statusCode, 201);
  assert.equal(res.body.asset.kind, "video");
  assert.equal(puts.length, 1);
  assert.equal(puts[0].contentLength, 8);
  assert.equal(puts[0].contentType, "video/quicktime");
  assert.equal(on.created[0].storage, "r2");
  assert.equal(on.created[0].r2Key, puts[0].key);
  assert.equal(on.created[0].fileData, undefined);
  assert.deepEqual(on.lead.photoFileNames, ["old.jpg"]);
  assert.equal(on.activities[0].title, "Video agregado");
});

test("an uploaded recording is associated with the lead and listed as audio", async () => {
  const { upload, created, activities, lead } = setup();
  const res = fakeResponse();
  const bytes = Buffer.from("recording-test-data");
  await upload(rawRequest(bytes, { "content-type": "audio/mp4", "x-file-name": "visita.m4a",
    "x-upload-id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee" }), res);
  assert.equal(res.statusCode, 201);
  assert.equal(res.body.asset.kind, "audio");
  assert.equal(res.body.asset.transcriptStatus, "awaiting_approval");
  assert.equal(created[0].transcriptRetryAt, undefined);
  assert.equal(created[0].visitTranscriptionApprovedAt, undefined);
  assert.match(res.body.asset.transcriptUrl, /\/transcript$/);
  assert.equal(created[0].leadId, LEAD_ID);
  assert.equal(created[0].sourceType, "field_visit_audio");
  assert.deepEqual(created[0].fileData, bytes);
  assert.deepEqual(lead.photoFileNames, ["old.jpg"]);
  assert.equal(activities[0].title, "Audio de visita agregado");
});

test("a photo keeps its shutter offset before and after its recording arrives, including a retry", async () => {
  const sessionId = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
  const olderRecordings = [{ _id: "foreign", leadId: "other-lead", visitSessionId: sessionId,
    mimeType: "audio/mp4", sourceType: "field_visit_audio" }];
  const { upload, list, created, lead } = setup({ olderRecordings });
  const photoHeaders = {
    "content-type": "image/jpeg", "x-visit-session-id": sessionId,
    "x-visit-offset-ms": "26826", "x-upload-id": "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee",
  };
  const uploadPhoto = async () => {
    const res = fakeResponse();
    await upload(rawRequest(Buffer.from("jpeg"), photoHeaders), res);
    return res;
  };
  assert.equal((await uploadPhoto()).statusCode, 201);
  assert.equal((await uploadPhoto()).body.duplicate, true);
  assert.equal(lead.saved, 1);
  assert.deepEqual((await list())[0].audioMoment, { status: "pending", offsetMs: 26826, approximate: false });

  const res = fakeResponse();
  await upload(rawRequest(Buffer.from("audio"), {
    "content-type": "audio/mp4", "x-visit-session-id": sessionId,
  }), res);
  assert.equal(res.statusCode, 201);
  const audio = created.pop(); // The audio is outside the photo's page of media.
  olderRecordings.push(audio);
  const [photo] = await list();
  assert.equal(photo.visitSessionId, sessionId);
  assert.equal(photo.visitOffsetMs, 26826);
  assert.deepEqual(photo.audioMoment, {
    status: "ready", audioAssetId: audio._id, offsetMs: 26826, approximate: false,
    audioUrl: `${V1}/assets/${audio._id}/content`,
    transcriptUrl: `${V1}/assets/${audio._id}/transcript`,
  });
});

test("capture metadata requires a session and a nonnegative photo offset, and preserves zero", async () => {
  const sessionId = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
  const { upload, created } = setup();
  for (const headers of [
    { "x-visit-offset-ms": "0" },
    { "x-visit-session-id": sessionId },
    { "x-visit-session-id": sessionId, "x-visit-offset-ms": "-1" },
    { "x-visit-session-id": sessionId, "x-visit-offset-ms": "1.5" },
    { "x-visit-session-id": "bad", "x-visit-offset-ms": "0" },
  ]) {
    const res = fakeResponse();
    await upload(rawRequest(Buffer.from("jpeg"), { "content-type": "image/jpeg", ...headers }), res);
    assert.equal(res.statusCode, 422);
  }
  assert.equal(created.length, 0);
  const res = fakeResponse();
  await upload(rawRequest(Buffer.from("jpeg"), {
    "content-type": "image/jpeg", "x-visit-session-id": sessionId, "x-visit-offset-ms": "0",
  }), res);
  assert.equal(res.body.asset.visitOffsetMs, 0);
});

test("legacy photos show an approximate time only with one candidate recording on the lead", async () => {
  const olderRecordings = [{
    _id: "64b0000000000000000000bb", leadId: LEAD_ID, sourceType: "field_visit_audio", mimeType: "audio/mp4",
    fileName: "Visita-2026-12-26T23-01-00-812Z.m4a", uploadedAt: new Date("2026-12-26T23:03:00Z"),
  }];
  const { upload, list } = setup({ olderRecordings });
  const res = fakeResponse();
  await upload(rawRequest(Buffer.from("jpeg"), {
    "content-type": "image/jpeg", "x-file-name": "Visita-foto-2026-12-26T23-01-27-098Z-abcdef12.jpg",
  }), res);
  const [photo] = await list();
  assert.equal(photo.audioMoment.offsetMs, 26286);
  assert.equal(photo.audioMoment.approximate, true);
  olderRecordings.push({ ...olderRecordings[0], _id: "64b0000000000000000000bc" });
  assert.equal((await list())[0].audioMoment, undefined);
});

test("the same file twice is not saved twice", async () => {
  const { upload, created } = setup({ existing: { _id: "64b0000000000000000000bb", fileName: "a.jpg", mimeType: "image/jpeg", sizeBytes: 3 } });
  const res = fakeResponse();
  await upload(rawRequest(Buffer.from("abc"), { "content-type": "image/jpeg", "x-file-name": "a.jpg" }), res);
  assert.equal(res.statusCode, 200);
  assert.equal(res.body.duplicate, true);
  assert.equal(created.length, 0);
});

test("opening a video sends the player to a short R2 link", async () => {
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "patch", "delete"]) {
    app[method] = (path, handler) => routes.set(`${method} ${path}`, handler);
  }
  const handlers = registerMetalworksCrmLeadOperationRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.test" }),
    mongoose: { Types: { ObjectId: { isValid: () => true } } },
    respondError: (res, status, error) => res.status(status).json({ ok: false, error }),
    MetalworksLeadAsset: {
      findById: () => ({ select: async () => ({ storage: "r2", r2Key: "leads/x/1-reja.mov", fileName: "reja.mov", mimeType: "video/quicktime" }) }),
    },
    mediaStore: { signedUrl: async (key) => `https://r2.example.test/${key}?sig=1` },
  });
  const res = fakeResponse();
  await handlers.handleAssetContent({ params: { assetId: "64b0000000000000000000aa" } }, res);
  assert.equal(res.statusCode, 302);
  assert.equal(res.location, "https://r2.example.test/leads/x/1-reja.mov?sig=1");
  assert.equal(res.headers["Cache-Control"], "no-store");
});
