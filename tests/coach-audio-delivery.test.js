import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";
import express from "express";
import mongoose from "mongoose";

const source = readFileSync(new URL("../server.js", import.meta.url), "utf8");
const routes = source.slice(source.indexOf('app.post("/api/coach/demo-analyses",'), source.indexOf('app.delete("/api/coach/demo-analyses/:id",'));
async function harness(run) {
  const app = express(); app.use(express.json());
  const records = new Map(), owner = new mongoose.Types.ObjectId();
  const counts = { transcriptions: 0, reports: 0 };
  const hydrate = value => {
    const copy = structuredClone(value);
    copy.toObject = () => { const { save, toObject, ...data } = copy; return structuredClone(data); };
    copy.save = async () => { records.set(String(copy._id), copy.toObject()); };
    return copy;
  };
  const models = {
    async create(data) { const value = { ...data, ownerUserId: String(data.ownerUserId), _id: String(new mongoose.Types.ObjectId()) }; records.set(value._id, value); return hydrate(value); },
    async findOne(query) {
      const value = [...records.values()].find(row => Object.entries(query).every(([key, expected]) => String(row[key]) === String(expected)));
      return value ? hydrate(value) : null;
    }
  };
  const context = {
    app, express, mongoose, Buffer, console, CoachDemoAnalysis: models,
    requireCoachActivo: async (req, res) => {
      if (req.headers['x-test-account'] === 'other') return { user: { _id: new mongoose.Types.ObjectId(), email: 'other@example.invalid' } };
      return { user: { _id: owner, email: 'test@example.invalid', name: 'Fictional test' } };
    },
    responderCoachError: (res, status, error) => res.status(status).json({ error }),
    // La bolsa de demos en la nube del plan: aquí siempre queda (se prueba aparte en coach-plans.test.js).
    planDeCuenta: async () => ({ ownerId: 'owner', plan: { name: 'Equipo', cloudDemos: 15 } }),
    coachPlanMeter: { takeCloudDemo: async () => true, returnCloudDemo: async () => {} }, demoLimitMessage: () => '',
    limpiarCoachDemoAnalysis: row => ({ ...row, id: String(row._id) }),
    normalizarCoachDemoKnownOutcome: value => value || 'unknown', truncarTextoPrompt: text => text,
    COACH_DEMO_MAX_CHUNKS: 30, COACH_DEMO_MAX_SECONDS: 5400, COACH_DEMO_MAX_CHUNK_BYTES: 8 * 1024 * 1024,
    COACH_DEMO_TRANSCRIPTION_MODEL: 'mock', COACH_DEMO_ANALYSIS_MODEL: 'mock',
    transcribirCoachDemoChunk: async buffer => { counts.transcriptions++; await new Promise(resolve => setTimeout(resolve, 20)); return { text: `Conversación ficticia suficientemente larga para la prueba ${buffer.toString()}`, languages: [] }; },
    analizarCoachDemoTranscript: async () => { counts.reports++; await new Promise(resolve => setTimeout(resolve, 20)); return { title: 'Fictional report' }; }
  };
  // Execute the actual production route handlers, with only database/auth/AI boundaries replaced.
  const lockStart = source.indexOf('const coachDemoMutations = new Map();');
  if (lockStart >= 0) vm.runInNewContext(source.slice(lockStart, source.indexOf('app.post("/api/coach/demo-analyses",', lockStart)) + routes, context);
  else vm.runInNewContext(routes, context);
  const server = await new Promise(resolve => { const s = app.listen(0, '127.0.0.1', () => resolve(s)); });
  const base = `http://127.0.0.1:${server.address().port}/api/coach/demo-analyses`;
  const request = async (path = '', body = {}, extra = {}) => {
    const response = await fetch(base + path, { method: 'POST', headers: { 'Content-Type': 'application/json', ...extra.headers }, body: JSON.stringify(body), ...extra });
    return { status: response.status, data: await response.json() };
  };
  const create = async () => (await request('', { consentConfirmed: true, clientRecordingId: `fixture-${records.size}` })).data.analysis.id;
  const chunk = (id, index, extra = {}) => request(`/${id}/chunks`, {}, {
    headers: { 'Content-Type': 'audio/mp4;codecs=mp4a.40.2', 'X-Coach-Chunk-Index': String(index), 'X-Coach-Chunk-Duration': '240', ...extra }, body: Buffer.from(`audio-${index}`.padEnd(64, '.'))
  });
  try { await run({ request, create, chunk, counts, records, base }); }
  finally { await new Promise(resolve => server.close(resolve)); }
}

test('five-byte microphone interruption is rejected without spending a transcription request', () => harness(async ({ create, request, counts }) => {
  const id = await create();
  const response = await request(`/${id}/chunks`, {}, { headers: { 'Content-Type': 'audio/webm', 'X-Coach-Chunk-Index': '0' }, body: Buffer.from('12345') });
  assert.equal(response.status, 422); assert.equal(counts.transcriptions, 0);
}));

test('explicit partial recovery skips corrupt segments, labels report, preserves metadata and rejects unsafe selections', () => harness(async ({ create, chunk, request, records, counts }) => {
  const id = await create();
  for (const index of [0, 2]) await chunk(id, index);
  records.get(id).chunks.push({ index: 1, durationSeconds: 240, sizeBytes: 5, status: 'error', text: '', error: 'corrupt' });
  assert.equal((await request(`/${id}/complete`)).status, 409);
  for (const selection of [[], [0, 0], [-1], [30], ['0']]) {
    assert.equal((await request(`/${id}/complete`, { allowPartial: true, includedChunkIndexes: selection })).status, 400);
  }
  assert.equal((await request(`/${id}/complete`, { allowPartial: true, includedChunkIndexes: [0, 1] })).status, 409);
  assert.equal((await request(`/${id}/complete`, { allowPartial: true, includedChunkIndexes: [0, 2] }, { headers: { 'Content-Type': 'application/json', 'x-test-account': 'other' } })).status, 404);
  const result = await request(`/${id}/complete`, { allowPartial: true, includedChunkIndexes: [0, 2] });
  assert.equal(result.status, 200); assert.equal(result.data.analysis.report.partial, true);
  assert.match(result.data.analysis.report.title, /Parcial/);
  assert.match(result.data.analysis.transcript, /minutos aproximados 8-12/);
  assert.match(result.data.analysis.transcript, /REPORTE PARCIAL/);
  assert.equal(records.get(id).chunks.length, 3);
  await request(`/${id}/complete`, { allowPartial: true, includedChunkIndexes: [0, 2] });
  assert.equal(counts.reports, 1);
}));

test('client stops automatic retries of empty chunks and preserves every local copy after explicit partial recovery', async () => {
  const client = readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  let local = { localId: 'local', serverSessionId: 'server', ownerEmail: 'test@example.invalid', consentConfirmed: true, status: 'ready', protectedChunks: 2 };
  let deleted = 0, requests = 0, submitted;
  const uploaded = [];
  const chunks = [0, 1].map(index => ({ index, key: String(index), blob: new Blob([new Uint8Array(index ? 5 : 1024)]) }));
  const sync = vm.runInNewContext(`(${client.slice(client.indexOf('async function syncTecOfflineRecordingUnlocked'), client.indexOf('async function syncTecOfflineRecordings()')).trim()})`, {
    navigator: { onLine: true }, tecActiveRecordingIds: new Set(),
    tecOfflineGet: async () => local, getTecCachedViewer: async () => ({ user: { email: 'test@example.invalid' } }),
    getTecAudioTail: async () => [], getTecOfflineAudioChunks: async () => chunks,
    uploadTecStoredAudioChunk: async (_id, chunk) => uploaded.push(chunk.index),
    apiRequest: async (_url, options) => { requests++; submitted = options.body; return { analysis: { id: 'server', status: 'completed', report: { title: '[Parcial]' } } }; },
    saveTecOfflineRecording: async value => (local = { ...local, ...value }),
    tecOfflineDelete: async () => { deleted++; }, window: { dispatchEvent() {} }, CustomEvent
  });
  await assert.rejects(sync('local'), /sin audio utilizable/);
  assert.equal(local.status, 'needs-review'); assert.equal(requests, 0);
  assert.equal(await sync('local'), null);
  local.status = 'ready'; local.analyzeCompletePartsOnly = true;
  await sync('local');
  assert.deepEqual(uploaded, [0]); assert.equal(submitted.allowPartial, true);
  assert.deepEqual(Array.from(submitted.includedChunkIndexes), [0]);
  assert.equal(local.status, 'partial-synced'); assert.equal(deleted, 0);
  assert.equal(await sync('local'), null); assert.equal(requests, 1);
});

test('a lost upload receipt can be retried after completion without leaving a permanent HTTP 409', () => harness(async ({ create, chunk, request, counts }) => {
  const id = await create();
  assert.equal((await chunk(id, 0)).status, 200);
  assert.equal((await request(`/${id}/complete`)).status, 200);
  const retried = await chunk(id, 0);
  assert.equal(retried.status, 200);
  assert.equal(retried.data.chunk.status, 'transcribed');
  assert.equal(retried.data.duplicate, true);
  assert.equal((await request(`/${id}/complete`)).status, 200);
  assert.deepEqual(counts, { transcriptions: 1, reports: 1 });
  assert.equal((await chunk(id, 1)).status, 409, 'unprocessed audio must never be acknowledged as saved');
  assert.equal((await chunk(id, 0, { 'X-Test-Account': 'other' })).status, 404);
}));

test('concurrent uploads and completion retries do not lose segments or run analysis twice', () => harness(async ({ create, chunk, request, counts, records }) => {
  const id = await create();
  const uploads = await Promise.all([chunk(id, 0), chunk(id, 1), chunk(id, 0)]);
  assert.ok(uploads.every(response => response.status === 200));
  assert.equal(records.get(id).chunks.length, 2);
  const completed = await Promise.all([request(`/${id}/complete`), request(`/${id}/complete`)]);
  assert.ok(completed.every(response => response.status === 200));
  assert.deepEqual(counts, { transcriptions: 2, reports: 1 });
}));

test('completion waits for all expected segments and an analysis failure does not block upload recovery', () => harness(async ({ create, chunk, request, counts, records }) => {
  const id = await create();
  await chunk(id, 0);
  assert.equal((await request(`/${id}/complete`, { expectedChunkIndexes: [0, 1] })).status, 409);
  assert.equal(counts.reports, 0);
  records.get(id).status = 'error';
  assert.equal((await chunk(id, 1)).status, 200);
  assert.equal((await request(`/${id}/complete`, { expectedChunkIndexes: [0, 1] })).status, 200);
  assert.equal(records.get(id).chunks.length, 2);
  assert.equal(counts.reports, 1);
}));

test('a transcribed silent segment is acknowledged on retry without another transcription', () => harness(async ({ create, chunk, request, counts, records }) => {
  const id = await create();
  await chunk(id, 0);
  await chunk(id, 1);
  records.get(id).chunks[0].text = '';
  await request(`/${id}/complete`);
  assert.equal((await chunk(id, 0)).status, 200);
  assert.equal(counts.transcriptions, 2);
}));

test('actual client sync recovers lost upload and report responses, clears pending state and keeps one report', () => harness(async ({ create, counts, records, base }) => {
  const id = await create();
  const client = readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  let local = { localId: 'local', serverSessionId: id, ownerEmail: 'test@example.invalid', consentConfirmed: true, status: 'ready', protectedChunks: 2 };
  const chunks = new Map([0, 1].map(index => [String(index), { key: String(index), index, durationSeconds: 240, mimeType: 'audio/mp4', blob: new Blob([`audio-${index}`.padEnd(64, '.')]) }]));
  const events = [], uploadIndices = [], receipts = new Map();
  let loseChunkReceipt = true, loseReportReceipt = true;
  const ctx = vm.createContext({
    navigator: { onLine: true }, Blob, AbortController, CustomEvent, tecActiveRecordingIds: new Set(),
    window: { setTimeout, clearTimeout, dispatchEvent: event => events.push(event) },
    fetch: async (url, options) => {
      if (url.endsWith('/chunks')) uploadIndices.push(options.headers['X-Coach-Chunk-Index']);
      const response = await fetch(base + url.replace('/api/coach/demo-analyses', ''), options);
      if (url.endsWith('/chunks') && loseChunkReceipt) { loseChunkReceipt = false; throw new TypeError('Lost upload response'); }
      if (url.endsWith('/complete') && loseReportReceipt) { loseReportReceipt = false; throw new TypeError('Lost report response'); }
      return response;
    },
    tecOfflineGet: async (store, key) => store === 'cache' ? receipts.get(key) : local,
    tecOfflinePut: async (store, item) => { assert.equal(store, 'cache'); receipts.set(item.key, item); },
    getTecCachedViewer: async () => ({ user: { email: 'test@example.invalid' } }),
    getTecAudioTail: async () => [], getTecOfflineAudioChunks: async () => [...chunks.values()],
    saveTecOfflineRecording: async value => (local = { ...local, ...value }),
    tecOfflineDelete: async (store, key) => { if (store === 'recordings') local = null; else if (store === 'cache') receipts.delete(key); else chunks.delete(key); }
  });
  vm.runInContext(client.slice(0, client.indexOf('\nconst ')) +
    client.slice(client.indexOf('async function uploadTecStoredAudioChunk'), client.indexOf('async function syncTecOfflineRecording(localId')) +
    client.slice(client.indexOf('async function syncTecOfflineRecordingUnlocked'), client.indexOf('async function syncTecOfflineRecordings()')), ctx);
  const sync = () => vm.runInContext('syncTecOfflineRecordingUnlocked("local")', ctx);
  await assert.rejects(sync(), /Lost upload/);
  assert.equal(chunks.size, 2); assert.equal(local.status, 'ready');
  await assert.rejects(sync(), /Lost report/);
  assert.equal(chunks.size, 2); assert.equal(local.status, 'ready');
  assert.equal(records.get(id).status, 'completed');
  const recovered = await sync();
  assert.equal(recovered.id, id); assert.equal(local, null); assert.equal(chunks.size, 0);
  assert.equal(events.at(-1).detail.analysis.id, id);
  assert.deepEqual(uploadIndices, ['0', '0', '1']); // Only the lost receipt caused an extra upload.
  assert.equal(receipts.size, 0);
  assert.deepEqual(counts, { transcriptions: 2, reports: 1 });
}));

test('queued local processing keeps the original and checks for a completed report without reuploading', async () => {
  const client = readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  const syncSource = client.slice(client.indexOf('async function syncTecOfflineRecordingUnlocked'), client.indexOf('async function syncTecOfflineRecordings()'));
  let row = { localId: 'local', serverSessionId: 'server', ownerEmail: 'test@example.invalid', consentConfirmed: true, status: 'ready' };
  const chunks = [{ key: 'local:0000', index: 0, blob: { size: 80 } }];
  let uploads = 0, status = 'queued_local';
  const events = [];
  const sync = vm.runInNewContext(`(${syncSource.trim()})`, {
    navigator: { onLine: true }, tecActiveRecordingIds: new Set(), CustomEvent,
    window: { dispatchEvent: event => events.push(event.detail) },
    tecOfflineGet: async () => row, getTecCachedViewer: async () => ({ user: { email: 'test@example.invalid' } }),
    getTecAudioTail: async () => [], getTecOfflineAudioChunks: async () => [...chunks],
    saveTecOfflineRecording: async item => (row = item), uploadTecStoredAudioChunk: async () => { uploads++; },
    apiRequest: async path => {
      assert.equal(path, `/api/coach/demo-analyses/server${row.status === 'syncing' ? '/complete' : ''}`);
      return { analysis: { id: 'server', status, ...(status === 'completed' ? { report: { title: 'Demo ficticia' } } : {}) } };
    },
    tecOfflineDelete: async store => { if (store === 'recordings') row = null; if (store === 'audioChunks') chunks.pop(); }
  });
  assert.equal((await sync('local')).status, 'queued_local');
  assert.equal(row.status, 'queued-local');
  await sync('local');
  assert.equal(chunks.length, 1);
  assert.equal(uploads, 1);
  assert.equal(events.length, 0);
  status = 'completed';
  assert.equal((await sync('local')).status, 'completed');
  assert.equal(chunks.length, 0);
  assert.equal(row, null);
  assert.equal(events[0].analysis.report.title, 'Demo ficticia');
});

test('the production empty-transcript case finishes in review instead of permanent HTTP 400 retries', () => harness(async ({ create, chunk, request, counts, records }) => {
  const id = await create();
  await chunk(id, 0);
  records.get(id).chunks[0].text = '';
  assert.equal((await request(`/${id}/complete`)).status, 422, 'old open clients must not mistake review for a completed report');
  const result = await request(`/${id}/complete`, { expectedChunkIndexes: [0], audioReviewVersion: 1 });
  assert.equal(result.status, 200); assert.equal(result.data.analysis.status, 'needs_audio');
  assert.equal(counts.reports, 0);
  assert.equal(records.get(id).chunks.length, 1);
  // An explicit retry can replace an empty transcript without inventing dialogue.
  assert.equal((await chunk(id, 0, { 'X-Coach-Retry-Empty': '1' })).status, 200);
  assert.equal((await request(`/${id}/complete`, { expectedChunkIndexes: [0] })).data.analysis.status, 'completed');
  assert.equal(counts.reports, 1); assert.equal(counts.transcriptions, 2);
}));

test('client retains audio for empty transcripts and stops automatic retries', async () => {
  const client = readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  let local = { localId: 'local', serverSessionId: 'server', ownerEmail: 'test@example.invalid', consentConfirmed: true, status: 'ready', protectedChunks: 1 };
  let requests = 0, deleted = 0;
  const sync = vm.runInNewContext(`(${client.slice(client.indexOf('async function syncTecOfflineRecordingUnlocked'), client.indexOf('async function syncTecOfflineRecordings()')).trim()})`, {
    navigator: { onLine: true }, tecActiveRecordingIds: new Set(),
    tecOfflineGet: async () => local, getTecCachedViewer: async () => ({ user: { email: 'test@example.invalid' } }),
    getTecAudioTail: async () => [], getTecOfflineAudioChunks: async () => [{ key: 'audio', blob: new Blob(['original audio'.repeat(5)]) }],
    uploadTecStoredAudioChunk: async () => {},
    apiRequest: async () => { requests++; return { analysis: { id: 'server', status: 'needs_audio', error: 'No dialogue' } }; },
    saveTecOfflineRecording: async value => (local = { ...local, ...value }),
    tecOfflineDelete: async () => { deleted++; }, window: { dispatchEvent() {} }, CustomEvent
  });
  assert.equal((await sync('local')).status, 'needs_audio');
  assert.equal(local.status, 'needs-audio'); assert.equal(deleted, 0);
  assert.equal(await sync('local'), null); assert.equal(requests, 1);
});

test('transcription rejects malformed success responses rather than silently accepting an empty transcript', async () => {
  const body = source.slice(source.indexOf('async function transcribirCoachDemoChunk'), source.indexOf('const COACH_DEMO_REPORT_SCHEMA'));
  let payload = {}, form;
  const transcribe = vm.runInNewContext(`(${body.trim()})`, {
    process: { env: { OPENAI_API_KEY: 'fictional-test-key' } }, COACH_DEMO_TRANSCRIPTION_MODEL: 'gpt-transcribe',
    FormData, Blob, fetch: async (_url, options) => { form = options.body; return { ok: true, json: async () => payload }; }
  });
  await assert.rejects(transcribe(Buffer.from('fictional')), /respuesta incompleta/);
  assert.equal(form.get('response_format'), 'json');
  payload = { text: '' }; assert.equal((await transcribe(Buffer.from('fictional'))).text, '');
  payload = { text: ' Texto de prueba ' }; assert.equal((await transcribe(Buffer.from('fictional'))).text, 'Texto de prueba');
});

test('a reviewed multi-segment short recording retranscribes each segment once per explicit attempt', () => harness(async ({ create, chunk, request, counts, records }) => {
  const id = await create();
  await chunk(id, 0);
  await chunk(id, 1);
  const initial = records.get(id);
  initial.chunks[0].text = 'Sí, claro.';
  initial.chunks[1].text = 'El viernes.';
  const complete = () => request(`/${id}/complete`, { expectedChunkIndexes: [0, 1], knownOutcome: 'follow_up', audioReviewVersion: 1 });
  const review = (await complete()).data.analysis;
  assert.equal(review.status, 'needs_audio');
  assert.equal(review.knownOutcome, 'follow_up');
  assert.equal(review.durationSeconds, 480);
  const retry = { 'X-Coach-Retry-Empty': '1', 'X-Coach-Retry-Id': 'retry-dialogue-1' };
  const [first, duplicate] = await Promise.all([chunk(id, 0, retry), chunk(id, 0, retry)]);
  assert.equal(first.status, 200);
  assert.equal(duplicate.data.duplicate, true);
  assert.equal((await chunk(id, 1, retry)).status, 200);
  assert.equal(counts.transcriptions, 4);
  assert.equal((await complete()).data.analysis.status, 'completed');
  assert.deepEqual(counts, { transcriptions: 4, reports: 1 });
  const completed = structuredClone(records.get(id));
  assert.equal((await chunk(id, 0, { ...retry, 'X-Coach-Retry-Id': 'later-attempt' })).data.duplicate, true);
  assert.deepEqual(records.get(id), completed);
  assert.deepEqual(counts, { transcriptions: 4, reports: 1 });
}));

test('recorded duration includes silent audio and partial reports count only included segments', () => harness(async ({ create, chunk, request, records }) => {
  const capture = async () => {
    const id = await create();
    for (const [index, seconds] of [40, 20, 10].entries()) {
      await chunk(id, index, { 'X-Coach-Chunk-Duration': String(seconds) });
    }
    records.get(id).chunks[0].text = '';
    return id;
  };
  const full = await capture();
  const result = (await request(`/${full}/complete`)).data.analysis;
  assert.equal(result.durationSeconds, 70);
  assert.doesNotMatch(result.transcript, /Segmento 1;/);
  const partial = await capture();
  const selected = (await request(`/${partial}/complete`, { allowPartial: true, includedChunkIndexes: [0, 2] })).data.analysis;
  assert.equal(selected.durationSeconds, 50);
  assert.doesNotMatch(selected.transcript, /Segmento [12];/);
  assert.match(selected.transcript, /Segmento 3;/);
}));

test("el recibo evita enviar o leer dos veces el audio nativo y cada reintento manual tiene identidad propia", async () => {
  const client = readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  const uploadSource = client.slice(client.indexOf('async function uploadTecStoredAudioChunk'), client.indexOf('async function syncTecOfflineRecording(localId'));
  const receipts = new Map(), sent = [];
  let reads = 0, wrongIndex = false;
  const upload = vm.runInNewContext(`(${uploadSource.trim()})`, {
    window: { TecNativeOffline: {} },
    tecOfflineGet: async (_store, key) => receipts.get(key),
    tecOfflinePut: async (_store, item) => receipts.set(item.key, item),
    materializeTecAudioBlob: async value => { reads++; assert.ok(value.nativeKey); return new Blob(['audio']); },
    fetch: async (_url, options) => {
      sent.push(options.headers);
      return Response.json({ ok: true, chunk: { index: wrongIndex ? 1 : 0, status: 'transcribed' } });
    }
  });
  const chunk = { index: 0, durationSeconds: 10, blob: { size: 50, nativeKey: 'original' } };
  await upload('first', chunk);
  await upload('first', chunk); // Normal completion reuses the live upload receipt.
  await upload('first', chunk, { retryId: 'retry-one' });
  await upload('first', chunk, { retryId: 'retry-one' }); // Recovery of the same retry.
  await upload('first', chunk, { retryId: 'retry-two' }); // New tap after insufficient dialogue.
  wrongIndex = true;
  await assert.rejects(upload('second', chunk), error => error.status === 502);
  wrongIndex = false;
  await upload('second', chunk);
  assert.deepEqual(sent.map(h => h['X-Coach-Retry-Id']), [undefined, 'retry-one', 'retry-two', undefined, undefined]);
  assert.equal(sent[1]['X-Coach-Retry-Empty'], '1');
  assert.equal(reads, sent.length);
});
