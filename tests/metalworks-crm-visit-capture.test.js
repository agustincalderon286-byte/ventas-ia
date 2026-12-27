import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { runInNewContext } from "node:vm";
import { transcribeVisitAudio, startVisitTranscripts, registerVisitTranscriptionApproval } from "../src/metalworks-crm/visit-transcripts.js";
import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";

const source = readFileSync(new URL("../public/metalworks-crm/visit-capture.js", import.meta.url), "utf8");
const createVisitAudioRecorder = runInNewContext(source + "\ncreateVisitAudioRecorder", { File, Blob, Date, performance, crypto });

class FakeRecorder extends EventTarget {
  static instances = [];
  static isTypeSupported = type => type === "audio/webm;codecs=opus";
  constructor(stream, { mimeType }) {
    super();
    this.mimeType = mimeType;
    this.stream = stream;
    this.state = "inactive";
    FakeRecorder.instances.push(this);
  }
  start() { this.state = "recording"; }
  stop() {
    this.state = "inactive";
    const data = new Event("dataavailable");
    data.data = new Blob(["audio-ficticio"], { type: this.mimeType });
    this.dispatchEvent(data);
    this.dispatchEvent(new Event("stop"));
  }
}

test("switching leads saves the recording to the lead where the microphone started", async () => {
  let stopped = 0;
  const track = new EventTarget();
  track.stop = () => { stopped++; };
  const states = [];
  const saves = [];
  const recorder = createVisitAudioRecorder({
    mediaDevices: { getUserMedia: async () => ({ getTracks: () => [track], getAudioTracks: () => [track] }) },
    Recorder: FakeRecorder, onState: ({ status }) => states.push(status),
    onSave: async (leadId, file) => saves.push({ leadId, type: file.type, audio: await file.text() }),
    onError: error => assert.fail(error),
  });
  recorder.selectLead("lead-a");
  await recorder.start();
  assert.equal(recorder.busy(), true);
  recorder.selectLead("lead-b");
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(saves, [{ leadId: "lead-a", type: "audio/webm", audio: "audio-ficticio" }]);
  assert.deepEqual(states, ["opening", "recording", "saving", "idle"]);
  assert.equal(stopped, 1);
  assert.equal(recorder.busy(), false);
});

class FakeStream {
  constructor(tracks) { this.tracks = tracks; }
  getTracks() { return this.tracks; }
  getAudioTracks() { return this.tracks.filter(track => track.kind === "audio"); }
  getVideoTracks() { return this.tracks.filter(track => track.kind === "video"); }
}

function fakeTrack(kind) {
  const track = new EventTarget();
  Object.assign(track, {
    kind, readyState: "live", muted: false,
    stop: () => { track.readyState = "ended"; },
  });
  return track;
}

test("the combined mode opens both devices once and saves several stills while the microphone keeps recording", async () => {
  const audio = fakeTrack("audio");
  const camera = fakeTrack("video");
  const requests = [];
  const states = [];
  const saved = [];
  let tick = 1000;
  const recorder = createVisitAudioRecorder({
    mediaDevices: { getUserMedia: async options => {
      requests.push(options);
      return new FakeStream([audio, camera]);
    } },
    Recorder: FakeRecorder, Stream: FakeStream,
    onState: state => states.push(state), onError: error => assert.fail(error),
    now: () => tick,
    onPhoto: async (leadId, file, capture) => saved.push({ leadId, file, kind: "photo", ...capture }),
    onSave: async (leadId, file, _reason, _maxBytes, capture) => saved.push({ leadId, file: file.name, kind: "audio", ...capture }),
  });
  recorder.selectLead("lead-a");
  await recorder.start({ withCamera: true });
  assert.equal(requests.length, 1);
  assert.equal(requests[0].audio, true);
  assert.equal(requests[0].video.facingMode.ideal, "environment");
  assert.deepEqual([...FakeRecorder.instances.at(-1).stream.getTracks()], [audio]);
  assert.deepEqual([...states.at(-1).cameraStream.getTracks()], [camera]);

  await recorder.takePhoto(async () => "first.jpg");
  tick += 1204;
  await recorder.takePhoto(async () => "second.jpg");
  assert.equal(requests.length, 1);
  assert.equal(FakeRecorder.instances.at(-1).state, "recording");
  assert.equal(audio.readyState, "live");
  const [{ sessionId }] = saved;
  assert.match(sessionId, /^[a-f0-9-]{36}$/);
  assert.deepEqual(saved, [
    { leadId: "lead-a", file: "first.jpg", kind: "photo", sessionId, offsetMs: 0 },
    { leadId: "lead-a", file: "second.jpg", kind: "photo", sessionId, offsetMs: 1204 },
  ]);

  let encode;
  const encoding = recorder.takePhoto(() => new Promise(resolve => { encode = resolve; }));
  tick += 2500;
  recorder.selectLead("lead-b");
  encode("third.jpg");
  await encoding;
  assert.deepEqual(saved.find(row => row.file === "third.jpg"), {
    leadId: "lead-a", file: "third.jpg", kind: "photo", sessionId, offsetMs: 1204,
  });
  const audioFile = saved.find(row => row.kind === "audio");
  assert.equal(audioFile.leadId, "lead-a");
  assert.equal(audioFile.sessionId, sessionId);
  assert.equal(audioFile.offsetMs, undefined);
  assert.equal(audio.readyState, "ended");
  assert.equal(camera.readyState, "ended");
});

test("a lost camera or a photo error does not stop a recording", async () => {
  const audio = fakeTrack("audio");
  const camera = fakeTrack("video");
  const states = [];
  const errors = [];
  const recorder = createVisitAudioRecorder({
    mediaDevices: { getUserMedia: async () => new FakeStream([audio, camera]) },
    Recorder: FakeRecorder, Stream: FakeStream,
    onState: state => states.push(state), onError: error => errors.push(error),
    onPhoto: async () => { throw new Error("storage offline"); },
    onSave: async () => {},
  });
  recorder.selectLead("lead-a");
  await recorder.start({ withCamera: true });
  await assert.rejects(recorder.takePhoto(async () => "first.jpg"), /storage offline/);
  assert.equal(FakeRecorder.instances.at(-1).state, "recording");
  camera.readyState = "ended";
  camera.dispatchEvent(new Event("ended"));
  assert.equal(states.at(-1).status, "recording");
  assert.equal(states.at(-1).cameraStream, null);
  assert.equal(errors.length, 1);
  assert.equal(audio.readyState, "live");
  await assert.rejects(recorder.takePhoto(async () => "second.jpg"), /cámara/);
  recorder.stop();
});

test("a permission grant that arrives after switching leads cannot start a recording", async () => {
  let allow;
  let stopped = 0;
  const states = [];
  const count = FakeRecorder.instances.length;
  const recorder = createVisitAudioRecorder({
    mediaDevices: { getUserMedia: () => new Promise(resolve => { allow = resolve; }) },
    Recorder: FakeRecorder, onState: ({ status }) => states.push(status),
    onSave: () => assert.fail("Audio started for a stale lead"),
    onError: error => assert.fail(error),
  });
  recorder.selectLead("lead-a");
  const starting = recorder.start();
  recorder.selectLead("lead-b");
  allow({ getTracks: () => [{ stop: () => { stopped++; } }] });
  await starting;
  assert.equal(FakeRecorder.instances.length, count);
  assert.equal(stopped, 1);
  assert.deepEqual(states, ["opening", "idle"]);
});

test("transcription uploads supported browser recordings with a valid extension", async () => {
  const fake = Buffer.from("fixture");
  const result = await transcribeVisitAudio(fake, "audio/mp4", {
    apiKey: "fixture-key",
    fetchImpl: async (url, req) => {
      assert.equal(url, "https://api.openai.com/v1/audio/transcriptions");
      assert.equal(req.body.get("file").name, "visit.m4a");
      assert.equal(await req.body.get("file").text(), "fixture");
      assert.equal(req.body.get("model"), "gpt-transcribe");
      return new Response(JSON.stringify({ text: "Medir el pasamanos antes de cotizar." }));
    },
  });
  assert.deepEqual(result, { transcript: "Medir el pasamanos antes de cotizar.", truncated: false });
});

test("the worker claims a persisted recording and stores text on the same asset", async () => {
  const updates = [];
  const worker = startVisitTranscripts({
    env: { NODE_ENV: "test", OPENAI_API_KEY: "fixture-key" },
    assets: {
      findOneAndUpdate: (filter, change) => {
        assert.equal(filter.transcriptStatus, "pending");
        assert.deepEqual(filter.visitTranscriptionApprovedAt, { $type: "date" });
        assert.equal(change.$inc.transcriptAttempts, 1);
        return { select: async () => ({
          _id: "asset-a", mimeType: "audio/webm", fileData: Buffer.from("fixture"), transcriptAttempts: 1,
        }) };
      },
      updateOne: async (filter, update) => updates.push({ filter, update }),
    },
    fetchImpl: async () => new Response(JSON.stringify({ text: "Tres postes por revisar." })),
  });
  assert.equal(worker.available, true);
  await worker.processNext();
  assert.equal(updates[0].filter._id, "asset-a");
  assert.ok(updates[0].filter.transcriptWorker);
  assert.deepEqual(updates[0].update.$set, {
    transcriptStatus: "ready", visitTranscript: "Tres postes por revisar.", visitTranscriptTruncated: false,
  });
});

test("transcription requires a signed-in person, an explicit confirmation, and the asset's own lead", async () => {
  let handler;
  let kicked = 0;
  const updates = [];
  const leadId = "a".repeat(24);
  const assetId = "b".repeat(24);
  registerVisitTranscriptionApproval({ post: (_, action) => { handler = action; } }, {
    requireAuth: async (req) => req.auth,
    mongoose: { Types: { ObjectId: { isValid: value => /^[a-f\d]{24}$/.test(value) } } },
    assets: {
      async updateOne(filter, update) {
        if (filter._id !== assetId || filter.leadId !== leadId) return { modifiedCount: 0 };
        updates.push(update);
        return { modifiedCount: 1 };
      },
      findOne: () => ({ select: () => ({ lean: async () => null }) }),
    },
    worker: { available: true, kick: () => { kicked++; } },
  });
  const user = { email: "clerk@example.test", session: {} };
  const ask = async (body, auth = user, headers = {}) => {
    const res = { set() {}, status(code) { this.code = code; return this; }, json(value) { this.body = value; } };
    await handler({ auth, body, headers, params: { assetId } }, res);
    return res;
  };
  const confirmation = { leadId, confirm: "send_full_audio_to_openai" };
  assert.equal((await ask({ leadId })).code, 428);
  assert.equal((await ask(confirmation, { email: user.email, apiKeyId: "key" })).code, 403);
  assert.equal((await ask(confirmation, user, { "sec-fetch-site": "cross-site" })).code, 403);
  assert.equal((await ask({ ...confirmation, leadId: "c".repeat(24) })).code, 404);
  assert.equal(kicked, 0);
  assert.equal(updates.length, 0);
  assert.equal((await ask(confirmation, user, { "sec-fetch-site": "same-origin" })).code, 202);
  assert.equal(updates[0].$set.visitTranscriptionApprovedBy, user.email);
  assert.ok(updates[0].$set.visitTranscriptionApprovedAt instanceof Date);
  assert.equal(kicked, 1);
});

test("the signed-in media route serves byte ranges for an audio player", async () => {
  const app = { get() {}, post() {}, patch() {}, delete() {} };
  const media = registerMetalworksCrmLeadOperationRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.test" }),
    mongoose: { Types: { ObjectId: { isValid: () => true } } },
    normalizeLeadAssetMimeType: () => "",
    sanitizeLeadAssetFileName: name => name,
    MetalworksLeadAsset: {
      findById: () => ({ select: async () => ({ fileName: "visita.m4a", mimeType: "audio/mp4", fileData: Buffer.from("abcd") }) }),
    },
  });
  const headers = {};
  const bytes = [{ start: 0, end: 1 }];
  bytes.type = "bytes";
  const res = {
    setHeader: (name, value) => { headers[name] = value; },
    status(code) { this.lastStatus = code; return this; },
    send(body) { this.body = body; },
  };
  await media.handleAssetContent({ params: { assetId: "asset-a" }, headers: { range: "bytes=0-1" }, range: () => bytes }, res);
  assert.equal(res.lastStatus, 206);
  assert.equal(headers["Content-Type"], "audio/mp4");
  assert.equal(headers["Content-Range"], "bytes 0-1/4");
  assert.equal(headers["Cache-Control"], "private, no-store");
  assert.equal(res.body.toString(), "ab");
});
