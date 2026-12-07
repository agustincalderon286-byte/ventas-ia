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
  // Bloque 1: en voz, «quedó guardado» solo si la respuesta del Coach trae un comprobante.
  assert.match(text, /Solo puedes decir que algo quedó guardado, agendado, movido, borrado o enviado cuando el resultado de la herramienta trae la palabra «Comprobante»/);
  assert.match(text, /Si no la trae, no quedó hecho/);
  assert.match(text, /El vendedor se llama Ana\./, "solo el primer nombre y sin etiquetas");
  assert.doesNotMatch(text, /López|<b>/);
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
    assert.match(session.instructions, /El vendedor se llama Vendedor\./);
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

test('la app de iPhone recibe una llave de 2 minutos con la sesión que fija el servidor', async () => {
  const calls = [];
  const app = express();
  registerCoachDirectVoice(app, {
    requireActive: async () => ({ user: SELLER }), switched: () => false,
    env: { OPENAI_API_KEY: 'sk-test', COACH_DIRECT_VOICE_EMAILS: 'vendedor@example.invalid' },
    fetcher: async (url, init) => { calls.push({ url, init }); return new Response(JSON.stringify({ value: 'ek_prueba', expires_at: 1765000000 }), { status: 200 }); },
    now: () => new Date('2026-12-05T18:00:00Z')
  });
  const server = app.listen(0);
  await new Promise(resolve => server.once('listening', resolve));
  try {
    const url = `http://127.0.0.1:${server.address().port}/api/coach/voz-directa/clave`;
    const post = (headers = {}) => fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': 'u1', ...headers }, body: JSON.stringify({ timeZone: 'America/Chicago', voice: 'marin' }) });
    const response = await post();
    assert.equal(response.status, 200);
    const reply = await response.json();
    assert.deepEqual({ ...reply, session: undefined }, { value: 'ek_prueba', expiresAt: 1765000000, model: 'gpt-realtime-2.1', session: undefined });
    // La app vuelve a mandar la sesión al conectar: sin el modelo (no se cambia a media sesión).
    assert.equal(reply.session.type, 'realtime');
    assert.equal(reply.session.model, undefined);
    assert.equal(reply.session.audio.output.voice, 'marin');
    assert.match(reply.session.instructions, /El vendedor se llama Vendedor\./);
    assert.equal(calls[0].url, 'https://api.openai.com/v1/realtime/client_secrets');
    assert.equal(calls[0].init.headers.Authorization, 'Bearer sk-test');
    const body = JSON.parse(calls[0].init.body);
    assert.deepEqual(body.expires_after, { anchor: 'created_at', seconds: 120 });
    assert.equal(body.session.audio.output.voice, 'marin');
    assert.deepEqual(body.session.audio.input.format, { type: 'audio/pcm', rate: 24000 });
    assert.match(body.session.instructions, /la llamada sigue mientras conecta/);
    assert.match(body.session.instructions, /El vendedor se llama Vendedor\./);
    assert.equal((await post({ 'X-TEC-Account-ID': 'otra' })).status, 403);
  } finally { server.close(); }
});

test('dentro de la app de iPhone la llamada la hace la app y la página solo la muestra', () => {
  const client = fs.readFileSync(new URL('../public/coach/coach-direct-voice.js', import.meta.url), 'utf8');
  const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  assert.match(client, /const nativeCall = window\.webkit\?\.messageHandlers\?\.tecCall \|\| null;/);
  assert.match(client, /nativeCall\.postMessage\(\{ action: 'start', accountId: String\(accountId\), \.\.\.chatSession\(\)/);
  assert.match(client, /window\.TecNativeCall = Object\.freeze\(\{/);
  // La página no cuelga la llamada de la app al ocultarse, al irse a Google ni al cerrar el chat.
  assert.match(client, /if \(phase !== 'idle' && !nativeCall\) hangup\(''\)/);
  assert.match(client, /if \(phase !== 'idle' && !nativeCall\) hangup\('Colgué al cerrar el Coach\.'\)/);
  assert.match(app, /chatSession: \(\) => \(\{ sessionId: getCoachChatSessionId\(\), visitorId: getCoachVisitorId\(\) \}\)/);
});

test('los avisos de la app durante la llamada solo guardan datos técnicos y tienen tope', async () => {
  const app = express();
  const logged = [];
  const original = console.info;
  console.info = (...args) => { if (args[0] === 'Coach native call') logged.push(args); };
  registerCoachDirectVoice(app, { requireActive: async () => ({ user: SELLER }), env: { OPENAI_API_KEY: 'sk', COACH_DIRECT_VOICE_EMAILS: 'vendedor@example.invalid' }, now: () => new Date('2026-12-05T18:00:00Z') });
  const server = app.listen(0);
  await new Promise(resolve => server.once('listening', resolve));
  try {
    const url = `http://127.0.0.1:${server.address().port}/api/coach/voz-directa/diagnostico`;
    const post = (body, account = 'u1') => fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': account }, body: JSON.stringify(body) });
    assert.equal((await post({ stage: 'audio<script>', detail: { running: true, rate: 48000, route: 'Speaker', 'mal nombre': 'x', nested: { a: 1 }, texto: 'a'.repeat(200) } })).status, 200);
    assert.deepEqual([logged[0][0], logged[0][1], JSON.parse(logged[0][2])], ['Coach native call', 'audioscript', { running: true, rate: 48000, route: 'Speaker', texto: 'a'.repeat(60) }]);
    assert.equal((await post({ stage: 'x' }, 'otra')).status, 403);
  } finally { console.info = original; server.close(); }
});

test('una sesión de administrador de visita en otra cuenta no puede usar la voz directa aunque quite la cookie', async () => {
  const app = express();
  registerCoachDirectVoice(app, { requireActive: async () => ({ user: SELLER, session: { accessMode: 'team_visit' } }), switched: () => false,
    env: { OPENAI_API_KEY: 'sk', COACH_DIRECT_VOICE_EMAILS: 'vendedor@example.invalid' }, fetcher: async () => { throw new Error('no debe llamar'); } });
  const server = app.listen(0);
  await new Promise(resolve => server.once('listening', resolve));
  try {
    const response = await fetch(`http://127.0.0.1:${server.address().port}/api/coach/voz-directa/clave`, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': 'u1' }, body: '{}' });
    assert.equal(response.status, 403);
  } finally { server.close(); }
});

test('nadie que no sea administrador puede crear una subcuenta con un correo de administración (auditoría 5-dic)', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  const seats = server.slice(server.indexOf('app.post("/api/coach/team/seats"'), server.indexOf('app.post("/api/coach/team/seats"') + 1500);
  assert.match(seats, /correoReservadoParaAdministracion\(email\) && !usuarioPuedeVerTorreControl\(auth\.user\)/);
  assert.match(server, /function correoReservadoParaAdministracion\(correo = ""\) \{\n  const normalizado = normalizarEmail\(correo\);\n  return Boolean\(normalizado\) && \(CONTROL_TOWER_ACCESS_EMAILS\.includes\(normalizado\) \|\| coachTieneAccesoDePrueba\(normalizado\)\);/);
});
