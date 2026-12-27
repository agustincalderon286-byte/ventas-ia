import test from "node:test";
import assert from "node:assert/strict";
import sharp from "sharp";
import mongoose from "mongoose";
import { apiError } from "../src/metalworks-crm/api-routes.js";
import { inheritJobPhoto, registerJobPhotoRoutes } from "../src/metalworks-crm/job-photo.js";

const leadId = "a".repeat(24);
const assetId = "b".repeat(24);
const smsUrl = "https://media.plivo.com/visit.jpg";
const bytes = await sharp({ create: { width: 640, height: 320, channels: 3, background: "#234567" } }).png().toBuffer();

function setup(thumbnailModel) {
  const lead = { _id: leadId };
  const history = [];
  const downloads = [];
  const changes = [];
  const routes = {};
  const app = {
    get: (_, handler) => { routes.get = handler; },
    post: (_, handler) => { routes.post = handler; },
  };
  const photos = [
    { _id: assetId, leadId, mimeType: "image/png", fileData: bytes },
    { _id: "c".repeat(24), leadId: "other", mimeType: "image/png", fileData: bytes },
    { _id: "d".repeat(24), leadId, mimeType: "audio/mp4", fileData: bytes },
    { _id: "e".repeat(24), leadId, mimeType: "image/png", fileData: Buffer.from("malformed") },
  ];
  registerJobPhotoRoutes(app, {
    requireAuth: async (req, res) => {
      if (!req.auth) res.status(401);
      return req.auth;
    },
    onJobPhotoChanged: () => changes.push(lead.jobPhotoId),
    loadLeadOr404: async () => ({ ...lead }),
    isValidId: id => /^[a-f0-9]{24}$/.test(id),
    apiError,
    appendActivity: async activity => history.push(activity),
    MetalworksLead: {
      findOne: query => thumbnailModel ? thumbnailModel.findOne(query) : ({
        select: async () => query._id === lead._id && query.jobPhotoId === lead.jobPhotoId ? lead : null,
      }),
      updateOne: async (query, update) => {
        if (query._id !== lead._id || query.jobPhotoId !== (lead.jobPhotoId || null)) return { matchedCount: 0 };
        Object.assign(lead, update.$set);
        for (const key of Object.keys(update.$unset || {})) delete lead[key];
        return { matchedCount: 1 };
      },
    },
    MetalworksLeadAsset: {
      findOne: query => ({ select: async () => photos.find(row => row._id === query._id && row.leadId === query.leadId) }),
    },
    MetalworksLeadActivity: {
      exists: async query => query.leadId === leadId && query.activityType === "searchkings_sms" && query["meta.mediaUrls"] === smsUrl,
    },
    fetchImpl: async (url, options) => {
      downloads.push(url);
      assert.equal(options.redirect, "error");
      return new Response(bytes, { headers: { "content-type": "image/png" } });
    },
  });
  async function request(method, body, photoId = assetId, auth = { email: "staff@example.test" }) {
    const res = {
      statusCode: 200,
      status(code) { this.statusCode = code; return this; },
      set(name, value) { this[name] = value; },
      type(value) { this.mime = value; return this; },
      send(data) { this.body = data; },
      json(data) { this.body = data; },
    };
    await routes[method]({ params: { leadId, photoId }, auth, body }, res);
    return res;
  }
  return { lead, history, downloads, request, changes };
}

test("the selected job image yields a private thumbnail, survives retries and can be cleared", async () => {
  const { request, lead, history } = setup();
  const choice = { assetId, previousId: null };
  const selected = await request("post", choice);
  assert.equal(selected.body.jobPhoto.assetId, assetId);
  assert.equal(selected.body.jobPhoto.thumbnailUrl, `/api/metalworks-crm/v1/leads/${leadId}/job-photo/${assetId}`);
  assert.equal((await request("post", choice)).body.ok, true);
  assert.equal(history.length, 1);
  const image = await request("get");
  assert.equal(image.mime, "image/jpeg");
  assert.equal(image["Cache-Control"], "private, no-store");
  const { width, height } = await sharp(image.body).metadata();
  assert.deepEqual([width, height], [200, 200]);
  assert.equal((await request("post", { clear: true, previousId: null })).statusCode, 409);
  assert.equal((await request("post", { clear: true, previousId: assetId })).body.jobPhoto, null);
  assert.equal(lead.jobPhotoThumbnail, undefined);
  assert.equal((await request("get")).statusCode, 404);
});

test("both routes require staff auth, reject foreign or invalid media, and keep the prior choice", async () => {
  const { request, lead, history } = setup();
  for (const method of ["get", "post"]) assert.equal((await request(method, { assetId }, assetId, null)).statusCode, 401);
  await request("post", { assetId });
  for (const body of [{}, { clear: true, assetId }, { assetId: "c".repeat(24) }, { assetId: "d".repeat(24) }, { assetId: "e".repeat(24) }]) {
    assert.equal((await request("post", body)).statusCode, 422);
  }
  assert.equal(lead.jobPhotoId, assetId);
  assert.equal(history.length, 1);
});

test("only previously linked Plivo media is fetched, and replacing a photo invalidates the old URL", async () => {
  const { request, downloads, lead } = setup();
  await request("post", { assetId });
  for (const url of ["https://media.plivo.com/other.jpg", "https://example.com/photo.jpg", "https://media.plivo.com@other.test/a"]) {
    assert.equal((await request("post", { smsUrl: url })).statusCode, 422);
  }
  assert.equal(downloads.length, 0);
  const response = await request("post", { smsUrl, previousId: assetId });
  assert.equal(response.body.jobPhoto.assetId, null);
  assert.match(lead.jobPhotoId, /^sms-/);
  assert.equal((await request("get")).statusCode, 404);
  assert.deepEqual(downloads, [smsUrl]);
});

test("merging leads keeps a chosen photo or inherits one with the thumbnail", async () => {
  const { request, lead } = setup();
  await request("post", { assetId });
  const leads = { findById: () => ({ select: async () => lead }) };
  const keep = {};
  await inheritJobPhoto(leads, keep, [lead]);
  assert.equal(keep.jobPhotoId, assetId);
  assert.deepEqual(keep.jobPhotoThumbnail, lead.jobPhotoThumbnail);
  keep.jobPhotoId = "existing";
  await inheritJobPhoto(leads, keep, [lead]);
  assert.equal(keep.jobPhotoId, "existing");
});

test("two assistants choosing different photos from the same revision can only commit one", async () => {
  const { request, changes, history } = setup();
  const [first, second] = await Promise.all([
    request("post", { assetId, previousId: null }, assetId, { apiKeyId: "one" }),
    request("post", { smsUrl, previousId: null }, assetId, { apiKeyId: "two" }),
  ]);
  assert.deepEqual([first.statusCode, second.statusCode].sort(), [200, 409]);
  assert.equal(changes.length, 1);
  assert.equal(history.length, 1);
});

test("Mongoose includes the private thumbnail in the image route projection", async () => {
  const db = new mongoose.Mongoose();
  const model = db.model("ThumbnailLead", new db.Schema({
    jobPhotoId: String, jobPhotoThumbnail: { type: Buffer, select: false },
  }));
  model.collection.findOne = async (query, options) => {
    assert.equal(String(query._id), leadId);
    assert.equal(query.jobPhotoId, assetId);
    assert.equal(options.projection.jobPhotoThumbnail, 1);
    return { _id: query._id, jobPhotoThumbnail: bytes };
  };
  const { request } = setup(model);
  const result = await request("get");
  assert.equal(result.statusCode, 200);
  assert.ok(bytes.equals(result.body));
});
