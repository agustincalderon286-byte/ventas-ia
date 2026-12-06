import assert from 'node:assert/strict';
import test from 'node:test';
import { EventEmitter } from 'node:events';
import express from 'express';
import { createLiveSession, createVoiceDetector, mulawToPcm, wav8k } from '../src/coach-wa-live-call.js';
import { createCoachCall, spokenAnswer } from '../src/coach-wa-call.js';
import { waInboxConfig } from '../src/coach-wa-inbox.js';

// PCM16 → μ-law, to build test audio as Twilio would send it.
function toMulaw(sample) {
  const sign = sample < 0 ? 0x80 : 0;
  let value = Math.min(32635, Math.abs(sample)) + 0x84;
  let exponent = 7;
  for (let mask = 0x4000; (value & mask) === 0 && exponent > 0; mask >>= 1) exponent--;
  const mantissa = (value >> (exponent + 3)) & 0x0f;
  return ~(sign | (exponent << 4) | mantissa) & 0xff;
}
const tone = ms => Buffer.from(Array.from({ length: ms * 8 }, (_, i) => toMulaw(Math.round(8000 * Math.sin(i / 3)))));
const quiet = ms => Buffer.from(Array.from({ length: ms * 8 }, () => toMulaw(20)));
const tick = () => new Promise(resolve => setTimeout(resolve, 15));

function fakeSocket() {
  const socket = new EventEmitter();
  socket.sent = [];
  socket.closed = false;
  socket.send = text => socket.sent.push(JSON.parse(text));
  socket.close = () => { socket.closed = true; socket.emit('close'); };
  socket.twilio = message => socket.emit('message', Buffer.from(JSON.stringify(message)));
  socket.audio = buffer => { for (let i = 0; i < buffer.length; i += 160) socket.twilio({ event: 'media', media: { payload: buffer.subarray(i, i + 160).toString('base64') } }); };
  return socket;
}

function session(overrides = {}) {
  const socket = fakeSocket();
  const said = [], heard = [], asked = [];
  const call = { from: '13125550199', name: 'Ana' };
  createLiveSession(socket, {
    claim: (sid, token) => (sid === 'CA1' && token === 'ok' ? call : null),
    talk: async (from, text) => { asked.push({ from, text }); return { text: 'En tu agenda de hoy: 11:00 Demo con Ana. Luego llama a Luis.', options: [] }; },
    transcribe: async wav => { heard.push(wav); return 'Qué tengo hoy'; },
    speak: async (text, push) => { said.push(text); push(Buffer.from([1, 2, 3])); },
    spoken: spokenAnswer, filler: async () => [Buffer.from([9])], fillerDelay: 20, ...overrides
  });
  const start = () => socket.twilio({ event: 'start', streamSid: 'MZ1', start: { streamSid: 'MZ1', callSid: 'CA1', customParameters: { token: 'ok' } } });
  return { socket, said, heard, asked, call, start };
}

test('μ-law se decodifica y el WAV de 8 kHz lleva su encabezado', () => {
  const pcm = mulawToPcm(Buffer.from([toMulaw(1000), toMulaw(-1000), 0xff]));
  assert.ok(Math.abs(pcm.readInt16LE(0) - 1000) < 40);
  assert.ok(Math.abs(pcm.readInt16LE(2) + 1000) < 40);
  assert.equal(pcm.readInt16LE(4), 0);
  const wav = wav8k(pcm);
  assert.equal(wav.subarray(0, 4).toString(), 'RIFF');
  assert.equal(wav.readUInt32LE(24), 8000);
});

test('el detector entrega una frase al terminar de hablar y no cuenta el ruido', () => {
  const phrases = [];
  let speech = 0;
  const detector = createVoiceDetector({ onSpeech: () => speech++, onUtterance: audio => phrases.push(audio) });
  detector.feed(quiet(400));
  detector.feed(Buffer.from(tone(40)));
  detector.feed(quiet(800));
  assert.equal(phrases.length, 0, 'un golpe de 40 ms no es una frase');
  detector.feed(tone(700));
  assert.equal(speech, 1, 'a medio segundo de voz avisa para callar a Jorge');
  assert.equal(phrases.length, 0, 'mientras hablas no contesta');
  detector.feed(quiet(700));
  assert.equal(phrases.length, 1);
  assert.ok(phrases[0].length >= 700 * 16, 'la frase incluye toda la voz');
});

test('una conexión que no presenta una llamada verificada se cierra sola', async () => {
  const s = session({ startWithin: 20 });
  await new Promise(resolve => setTimeout(resolve, 40));
  assert.ok(s.socket.closed);
});

test('sin la ficha de la llamada verificada no se abre el audio', async () => {
  const s = session();
  s.socket.twilio({ event: 'start', streamSid: 'MZ1', start: { streamSid: 'MZ1', callSid: 'CA1', customParameters: { token: 'otra' } } });
  await tick();
  assert.ok(s.socket.closed);
  assert.equal(s.said.length, 0);
});

test('Jorge saluda, escucha la frase, contesta frase por frase y se calla si lo interrumpes', async () => {
  const s = session();
  s.start();
  await tick();
  assert.deepEqual(s.said, ['Hola Ana, soy tu Coach de TEC.', '¿En qué te ayudo?']);
  assert.ok(s.socket.sent.some(m => m.event === 'media' && m.streamSid === 'MZ1'));
  s.socket.audio(Buffer.concat([tone(600), quiet(700)]));
  await tick(); await tick();
  assert.equal(s.heard.length, 1, 'transcribe la frase completa una vez');
  assert.deepEqual(s.asked, [{ from: '13125550199', text: 'Qué tengo hoy' }]);
  assert.deepEqual(s.said.slice(2), ['En tu agenda de hoy: 11:00 Demo con Ana.', 'Luego llama a Luis.']);
  // Jorge sigue «hablando» (Twilio no ha confirmado las marcas): hablar encima lo calla.
  s.socket.audio(tone(600));
  assert.ok(s.socket.sent.some(m => m.event === 'clear' && m.streamSid === 'MZ1'));
});

test('si el Coach tarda, Jorge dice «Déjame revisar» y luego contesta', async () => {
  let finish;
  const s = session({ talk: () => new Promise(resolve => { finish = resolve; }) });
  s.start(); await tick();
  s.socket.audio(Buffer.concat([tone(600), quiet(700)]));
  await new Promise(resolve => setTimeout(resolve, 60));
  const filler = s.socket.sent.filter(m => m.event === 'media' && m.media.payload === Buffer.from([9]).toString('base64'));
  assert.equal(filler.length, 1);
  finish({ text: 'Listo.', options: [] });
  await tick();
  assert.equal(s.said.at(-1), 'Listo.');
});

test('marcar una tecla elige la opción y despedirse cuelga al terminar de hablar', async () => {
  const s = session();
  s.start(); await tick();
  s.socket.twilio({ event: 'dtmf', dtmf: { digit: '1' } });
  await tick();
  assert.equal(s.asked[0].text, '1');
  const bye = session({ transcribe: async () => 'Gracias Jorge' });
  bye.start(); await tick();
  bye.socket.audio(Buffer.concat([tone(600), quiet(700)]));
  await tick(); await tick();
  assert.equal(bye.asked.length, 0, 'despedirse no llega al Coach');
  assert.equal(bye.call.ending, 'bye');
  assert.ok(!bye.socket.closed, 'no cuelga antes de que se oiga la despedida');
  bye.socket.twilio({ event: 'mark', mark: { name: 'bye' } });
  assert.ok(bye.socket.closed);
});

test('interrumpir a Jorge no cuenta como falla de la voz: la llamada en vivo sigue', async () => {
  let release;
  const s = session({ speak: async (text, push, signal) => {
    push(Buffer.from([1]));
    if (text.startsWith('En tu agenda')) await new Promise((resolve, reject) => { release = resolve; signal.addEventListener('abort', () => reject(new Error('AbortError'))); });
  } });
  s.start(); await tick();
  s.socket.audio(Buffer.concat([tone(600), quiet(700)]));
  await tick(); await tick();
  s.socket.audio(tone(600));
  await tick();
  assert.ok(s.socket.sent.some(m => m.event === 'clear'));
  assert.ok(!s.socket.closed, 'sigue en vivo');
  assert.equal(s.call.ending, undefined);
  release?.();
});

test('si la voz de Jorge falla, la llamada sigue por turnos en lugar de quedarse muda', async () => {
  const s = session({ speak: async () => { throw new Error('Azure'); } });
  s.start(); await tick();
  assert.ok(s.socket.closed);
  assert.equal(s.call.ending, 'fallback');
});

test('la llamada verificada abre el audio en vivo con una ficha de un solo uso', async t => {
  const key = Buffer.alloc(32, 7);
  const config = waInboxConfig({ COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: 'vendedora@example.com', COACH_WA_INBOX_PHONE: '12025550111',
    TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' }, key);
  const app = express();
  const coachCall = createCoachCall({ config, validate: () => true, voice: null, live: () => true, waitStep: 30,
    inbox: { async caller() { return { user: { name: 'Ana Prueba' } }; }, async talk() { return { text: 'ok', options: [] }; } } });
  coachCall.register(app);
  const listener = app.listen(0); t.after(() => listener.close());
  const url = 'http://127.0.0.1:' + listener.address().port;
  const base = { AccountSid: config.accountSid, To: '+12025550111', From: '+13125550199', CallSid: 'CA' + 'a'.repeat(32) };
  const post = async (path, body) => (await fetch(url + path, { method: 'POST', body: new URLSearchParams(body) })).text();
  const twiml = await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  assert.match(twiml, /<Connect action="\/webhooks\/twilio\/voice\/after" method="POST"><Stream url="wss:\/\/totalelitecoaching\.com\/webhooks\/twilio\/voice\/stream">/);
  const token = /name="token" value="([a-f0-9]{48})"/.exec(twiml)[1];
  assert.equal(coachCall.claim(base.CallSid, 'mal'), null);
  assert.equal(coachCall.claim(base.CallSid, token).name, 'Ana');
  assert.equal(coachCall.claim(base.CallSid, token), null, 'la ficha sirve una sola vez');
  assert.match(await post('/webhooks/twilio/voice/after', base), /Se me trabó la línea un momento\. Sigamos/);
  const again = await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  const second = /name="token" value="([a-f0-9]{48})"/.exec(again)[1];
  coachCall.claim(base.CallSid, second).ending = 'bye';
  assert.match(await post('/webhooks/twilio/voice/after', base), /<Hangup\/>/);
});

test('en la llamada «Qué tengo hoy» contesta al instante con las frases fijas, sin esperar al agente', async () => {
  const { createCoachWaInbox } = await import('../src/coach-wa-inbox.js');
  const key = Buffer.alloc(32, 7);
  const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };
  const config = waInboxConfig({ COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
    TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' }, key);
  let agentCalls = 0;
  const bindings = { findOne: query => ({ lean: async () => ({ _id: 'owner1', contact: query.contact, zone: 'America/Chicago' }) }),
    exists: async () => true, updateOne: async () => ({ matchedCount: 1 }) };
  const inbox = createCoachWaInbox({ config, bindings, jobs: {}, transport: {}, validate: () => true, getUser: async () => user, eligible: async () => true,
    myDay: () => ({ async state() { return { citas: { events: [{ title: 'Demo con Ana', time: '11:00' }], agenda: [], upcoming: [] } }; } }),
    agent: async () => { agentCalls++; return { text: 'del agente', options: [] }; } });
  const fast = await inbox.talk('13125550199', '¿Qué tengo hoy?', { fixedFirst: true });
  assert.equal(fast.text, 'En tu agenda de hoy: 11:00 · Demo con Ana.');
  assert.equal(agentCalls, 0);
  const free = await inbox.talk('13125550199', 'Ayúdame a preparar la demo de mañana', { fixedFirst: true });
  assert.equal(free.text, 'del agente', 'lo demás lo contesta el agente');
  assert.equal((await inbox.talk('13125550199', '¿Qué tengo hoy?')).text, 'del agente', 'en WhatsApp sigue primero el agente');
});

test('«Déjame revisar» se dice una sola vez aunque lo interrumpas varias veces', async () => {
  const pending = [];
  // Cada respuesta se queda hablando hasta que la interrumpes.
  const s = session({ talk: () => new Promise(resolve => pending.push(resolve)), transcribe: async () => 'Cuánto cuesta la olla de 8 cuartos',
    speak: async (text, push, signal) => {
      push(Buffer.from([1]));
      if (text.startsWith('Respuesta')) await new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(new Error('AbortError'))));
    } });
  s.start(); await tick();
  for (let i = 0; i < 3; i++) {
    s.socket.audio(Buffer.concat([tone(600), quiet(700)]));
    await new Promise(resolve => setTimeout(resolve, 50));
    pending.shift()?.({ text: 'Respuesta ' + i + '.', options: [] });
    await tick();
  }
  const fillers = s.socket.sent.filter(m => m.event === 'media' && m.media.payload === Buffer.from([9]).toString('base64'));
  assert.equal(fillers.length, 1);
  assert.ok(s.socket.sent.filter(m => m.event === 'clear').length >= 2, 'cada vez que le hablas encima se calla');
});

test('«ajá» u «ok» mientras Jorge habla no es una pregunta nueva', async () => {
  let release;
  const s = session({ transcribe: async () => 'Ajá', speak: async (text, push) => {
    push(Buffer.from([1]));
    if (text.startsWith('En tu agenda')) await new Promise(resolve => { release = resolve; });
  } });
  s.start(); await tick();
  s.socket.twilio({ event: 'dtmf', dtmf: { digit: '1' } });
  await tick();
  s.socket.audio(Buffer.concat([tone(300), quiet(700)]));
  await tick(); await tick();
  assert.equal(s.asked.length, 1, 'el «ajá» no llega al Coach');
  release?.();
});

test('la llamada recuerda las últimas preguntas para entender «¿y la garantía?»', async () => {
  const histories = [];
  const again = session({ talk: async (from, text, history) => { histories.push(history.map(m => m.role)); return { text: 'Listo.', options: [] }; } });
  again.start(); await tick();
  again.socket.twilio({ event: 'dtmf', dtmf: { digit: '1' } }); await tick();
  again.socket.twilio({ event: 'dtmf', dtmf: { digit: '2' } }); await tick();
  assert.deepEqual(histories, [[], ['user', 'assistant']]);
});

test('en la llamada, precios y garantías los contesta lo que sabe el Coach', async () => {
  const { createCoachWaInbox } = await import('../src/coach-wa-inbox.js');
  const key = Buffer.alloc(32, 7);
  const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };
  const config = waInboxConfig({ COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
    TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' }, key);
  const bindings = { findOne: query => ({ lean: async () => ({ _id: 'owner1', contact: query.contact, zone: 'America/Chicago' }) }),
    exists: async () => true, updateOne: async () => ({ matchedCount: 1 }) };
  const asked = [];
  let agentCalls = 0;
  const inbox = createCoachWaInbox({ config, bindings, jobs: {}, transport: {}, validate: () => true, getUser: async () => user, eligible: async () => true,
    myDay: () => null, agent: async () => { agentCalls++; return { text: 'agente', options: [] }; },
    coach: async args => { asked.push(args); return 'La garantía de las ollas es de por vida.'; } });
  const reply = await inbox.talk('13125550199', '¿Y la garantía de las ollas?', { fixedFirst: true, history: [{ role: 'user', content: 'Cuánto cuesta la olla' }] });
  assert.equal(reply.text, 'La garantía de las ollas es de por vida.');
  assert.equal(agentCalls, 0, 'no pasa por el agente de conexiones');
  assert.equal(asked[0].channel, 'call');
  assert.equal(asked[0].history.length, 1);
});

test('por teléfono, «confírmala» llega al agente con la propuesta; no contesta la frase fija de citas', async () => {
  const { createCoachWaInbox } = await import('../src/coach-wa-inbox.js');
  const key = Buffer.alloc(32, 7);
  const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };
  const config = waInboxConfig({ COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
    TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' }, key);
  const bindings = { findOne: query => ({ lean: async () => ({ _id: 'owner1', contact: query.contact, zone: 'America/Chicago' }) }),
    exists: async () => true, updateOne: async () => ({ matchedCount: 1 }) };
  const asked = [];
  const inbox = createCoachWaInbox({ config, bindings, jobs: {}, transport: {}, validate: () => true, getUser: async () => user, eligible: async () => true,
    myDay: () => null, agent: async ({ text }) => { asked.push(text); return { text: 'Cita: ✓ guardada en Seguimientos TEC.', options: [] }; } });
  for (const phrase of ['Confírmala', 'Sí, confirma la cita', 'Agéndame la cita']) {
    const reply = await inbox.talk('13125550199', phrase, { fixedFirst: true });
    assert.equal(reply.text, 'Cita: ✓ guardada en Seguimientos TEC.', phrase);
  }
  assert.equal(asked.length, 3);
});
