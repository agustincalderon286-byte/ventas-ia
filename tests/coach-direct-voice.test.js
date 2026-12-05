// Voz directa (llamada en vivo con tu Coach de TEC): solo para las cuentas del piloto, la llave de OpenAI se queda en el
// servidor y la sesión lleva la voz elegida, las instrucciones del Coach y la herramienta que consulta al Coach.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import {
  DIRECT_VOICE_PATH, DIRECT_VOICE_TOOLS, directVoiceAllowed, directVoiceInstructions, directVoiceName,
  directVoiceSession, registerCoachDirectVoice
} from '../src/coach-direct-voice.js';

const SELLER = { _id: 'u1', email: 'vendedor@example.invalid', name: 'Vendedor Prueba' };
const OFFER = 'v=0\r\no=- 1 2 IN IP4 127.0.0.1\r\ns=-\r\n';
const ANSWER = 'v=0\r\no=- 3 4 IN IP4 127.0.0.1\r\ns=-\r\n';

async function serve({ env = {}, user = SELLER, switched = false, fetcher } = {}) {
  const calls = [];
  const app = express();
  registerCoachDirectVoice(app, {
    requireActive: async () => ({ user }),
    switched: () => switched,
    env: { OPENAI_API_KEY: 'sk-test', COACH_DIRECT_VOICE_EMAILS: 'vendedor@example.invalid', ...env },
    fetcher: fetcher || (async (url, init) => { calls.push({ url, init }); return new Response(ANSWER, { status: 201 }); }),
    now: () => new Date('2026-12-04T18:00:00Z')
  });
  const server = app.listen(0);
  await new Promise(resolve => server.once('listening', resolve));
  const base = `http://127.0.0.1:${server.address().port}`;
  const post = (headers = {}, body = OFFER) => fetch(base + DIRECT_VOICE_PATH, {
    method: 'POST', body, headers: { 'Content-Type': 'application/sdp', 'X-TEC-Account-ID': 'u1', ...headers }
  });
  return { post, calls, close: () => new Promise(resolve => server.close(resolve)) };
}

test('solo las cuentas listadas tienen la voz directa', () => {
  const env = { COACH_DIRECT_VOICE_EMAILS: ' A@example.invalid , b@example.invalid' };
  assert.equal(directVoiceAllowed(env, 'a@example.invalid'), true);
  assert.equal(directVoiceAllowed(env, 'B@EXAMPLE.INVALID'), true);
  assert.equal(directVoiceAllowed(env, 'c@example.invalid'), false);
  assert.equal(directVoiceAllowed({}, 'a@example.invalid'), false);
  assert.equal(directVoiceAllowed(env, ''), false);
});

test('la voz pedida se valida contra la lista y si no, se usa la configurada o marin', () => {
  assert.equal(directVoiceName({}, 'ash'), 'ash');
  assert.equal(directVoiceName({}, 'ASH'), 'ash');
  assert.equal(directVoiceName({}, 'x" onload'), 'marin');
  assert.equal(directVoiceName({ COACH_DIRECT_VOICE_NAME: 'echo' }, ''), 'echo');
  assert.equal(directVoiceName({ COACH_DIRECT_VOICE_NAME: 'nope' }, ''), 'marin');
  assert.equal(directVoiceName({}, ''), 'marin');
});

test('las instrucciones fijan español, respuestas cortas, la hora del vendedor y no inventar', () => {
  const text = directVoiceInstructions({ sellerName: 'Ana <b>López</b>', timeZone: 'America/Chicago', now: new Date('2026-12-04T18:00:00Z') });
  assert.match(text, /español de México/);
  assert.match(text, /tu Coach de TEC/);
  assert.match(text, /No te llames Jorge/);
  assert.doesNotMatch(text, /Eres Jorge/);
  assert.match(text, /consultar_coach/);
  assert.match(text, /Nunca inventes precios/);
  assert.match(text, /Ana bLópezb/);
  assert.doesNotMatch(text, /</);
  assert.match(text, /12:00/);
  assert.match(directVoiceInstructions({ timeZone: 'Mars/Base' }), /America\/Chicago/);
});

test('la sesión lleva el modelo, la voz, la detección de turnos y una sola herramienta', () => {
  const session = directVoiceSession({}, { voice: 'verse', sellerName: 'Ana' });
  assert.equal(session.type, 'realtime');
  assert.equal(session.model, 'gpt-realtime-2.1');
  assert.equal(session.audio.output.voice, 'verse');
  assert.equal(session.audio.input.turn_detection.type, 'semantic_vad');
  assert.equal(session.audio.input.turn_detection.interrupt_response, true);
  assert.deepEqual(session.tools, DIRECT_VOICE_TOOLS);
  assert.equal(session.tools.length, 1);
  assert.deepEqual(session.tools[0].parameters.required, ['pregunta']);
  assert.equal(directVoiceSession({ COACH_DIRECT_VOICE_MODEL: 'gpt-realtime-2.1-mini' }).model, 'gpt-realtime-2.1-mini');
});

test('la llamada se reenvía a OpenAI con la llave del servidor y devuelve la respuesta SDP', async () => {
  const app = await serve();
  try {
    const response = await app.post({ 'X-TEC-Voice': 'ash', 'X-TEC-Time-Zone': 'America/Los_Angeles' });
    assert.equal(response.status, 200);
    assert.match(response.headers.get('content-type'), /application\/sdp/);
    assert.equal(await response.text(), ANSWER);
    assert.equal(app.calls.length, 1);
    const { url, init } = app.calls[0];
    assert.equal(url, 'https://api.openai.com/v1/realtime/calls');
    assert.equal(init.headers.Authorization, 'Bearer sk-test');
    assert.match(init.headers['OpenAI-Safety-Identifier'], /^[a-f0-9]{64}$/);
    assert.equal(init.body.get('sdp'), OFFER);
    const session = JSON.parse(init.body.get('session'));
    assert.equal(session.audio.output.voice, 'ash');
    assert.match(session.instructions, /Vendedor Prueba/);
    assert.match(session.instructions, /America\/Los_Angeles/);
  } finally { await app.close(); }
});

test('se rechaza otra cuenta, una cuenta fuera del piloto, una sesión cambiada o una oferta inválida', async () => {
  const cases = [
    [{}, { 'X-TEC-Account-ID': 'otra' }, OFFER, 403],
    [{ user: { ...SELLER, email: 'fuera@example.invalid' } }, {}, OFFER, 403],
    [{ switched: true }, {}, OFFER, 403],
    [{ env: { OPENAI_API_KEY: '' } }, {}, OFFER, 503],
    [{}, {}, 'hola', 400]
  ];
  for (const [options, headers, body, status] of cases) {
    const app = await serve(options);
    try {
      const response = await app.post(headers, body);
      assert.equal(response.status, status);
      assert.equal(app.calls.length, 0);
    } finally { await app.close(); }
  }
});

test('si OpenAI rechaza o no responde, se avisa sin gastar una llamada del día', async () => {
  let attempts = 0;
  const app = await serve({ fetcher: async () => { attempts++; if (attempts === 1) return new Response('{"error":{}}', { status: 400 }); throw new Error('net'); } });
  try {
    const refused = await app.post();
    assert.equal(refused.status, 502);
    assert.match((await refused.json()).error, /OpenAI no aceptó/);
    const offline = await app.post();
    assert.equal(offline.status, 503);
  } finally { await app.close(); }
});

test('hay un tope de llamadas por día', async () => {
  const app = await serve();
  try {
    for (let i = 0; i < 40; i++) assert.equal((await app.post()).status, 200);
    const blocked = await app.post();
    assert.equal(blocked.status, 429);
    assert.match((await blocked.json()).error, /Por hoy/);
  } finally { await app.close(); }
});

test('la app carga la llamada en vivo solo para el piloto y no enfoca el teclado durante la llamada', () => {
  const html = fs.readFileSync(new URL('../private/coach-app.html', import.meta.url), 'utf8');
  const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  const client = fs.readFileSync(new URL('../public/coach/coach-direct-voice.js', import.meta.url), 'utf8');
  assert.match(html, /coach-direct-voice\.js\?v=/);
  assert.match(html, /coach-direct-voice\.css\?v=/);
  assert.ok(html.indexOf('coach-direct-voice.js') < html.indexOf('/coach/app.js'));
  assert.match(app, /me\.directVoicePilot \? window\.TecCoachDirectVoice\?\.init/);
  assert.match(app, /options\.replyMode !== "live"/);
  assert.match(client, /createDataChannel\('oai-events'\)/);
  assert.match(client, /function_call_output/);
  assert.match(client, /tec:demo-recording/);
  assert.doesNotMatch(client, /sk-|OPENAI_API_KEY/);
});
