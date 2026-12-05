// Llamada por teléfono con la voz directa de OpenAI: el audio de Twilio pasa tal cual, la voz se puede
// interrumpir, las consultas van al mismo agente y, si la voz directa no arranca, la llamada sigue por turnos.
import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { callSessionConfig, chooseCallSession, createRealtimeCallSession } from '../src/coach-call-realtime.js';

function fakeTwilio() {
  const socket = new EventEmitter();
  socket.sent = []; socket.closed = false;
  socket.send = text => socket.sent.push(JSON.parse(text));
  socket.close = () => { if (!socket.closed) { socket.closed = true; socket.emit('close'); } };
  socket.push = message => socket.emit('message', Buffer.from(JSON.stringify(message)));
  return socket;
}
function fakeOpenAi() {
  const ai = new EventEmitter();
  ai.readyState = 0; ai.sent = []; ai.url = ''; ai.options = null;
  ai.send = text => ai.sent.push(JSON.parse(text));
  ai.close = () => { ai.readyState = 3; };
  ai.open = () => { ai.readyState = 1; ai.emit('open'); };
  ai.push = event => ai.emit('message', Buffer.from(JSON.stringify(event)));
  return ai;
}
const tick = () => new Promise(resolve => setImmediate(resolve));

function start({ call = { from: '15550100', name: 'Ana', zone: 'America/Chicago', userId: 'u1' }, talk = async () => ({ text: 'Tienes dos citas.', options: [] }) } = {}) {
  const twilio = fakeTwilio(), ai = fakeOpenAi(), asked = [];
  createRealtimeCallSession(twilio, {
    claim: (sid, token) => (sid === 'CA1' && token === 'ok' ? call : null),
    talk: async (...args) => { asked.push(args); return talk(...args); },
    spoken: answer => answer.text + (answer.options?.length ? ' Opción 1: ' + answer.options[0] + '.' : ''),
    env: { OPENAI_API_KEY: 'sk-test' },
    Open: (url, options) => { ai.url = url; ai.options = options; return ai; }
  });
  twilio.push({ event: 'start', start: { streamSid: 'MZ1', callSid: 'CA1', customParameters: { token: 'ok' } } });
  return { twilio, ai, asked, call };
}

test('la sesión usa μ-law de Twilio, la voz Marin, las reglas de teléfono y la herramienta para colgar', () => {
  const session = callSessionConfig({}, { name: 'Ana' });
  assert.deepEqual(session.audio.input.format, { type: 'audio/pcmu' });
  assert.deepEqual(session.audio.output.format, { type: 'audio/pcmu' });
  assert.equal(session.audio.output.voice, 'marin');
  assert.match(session.instructions, /tu Coach de TEC/);
  assert.match(session.instructions, /llamada de teléfono: no hay pantalla/);
  assert.deepEqual(session.tools.map(tool => tool.name), ['consultar_coach', 'terminar_llamada']);
});

test('una llamada verificada abre la voz directa con la llave del servidor y saluda como tu Coach de TEC', () => {
  const { ai } = start();
  assert.equal(ai.url, 'wss://api.openai.com/v1/realtime?model=gpt-realtime-2.1');
  assert.equal(ai.options.headers.Authorization, 'Bearer sk-test');
  assert.match(ai.options.headers['OpenAI-Safety-Identifier'], /^[a-f0-9]{64}$/);
  ai.open();
  assert.equal(ai.sent[0].type, 'session.update');
  assert.equal(ai.sent[1].type, 'response.create');
  assert.match(ai.sent[1].response.instructions, /Hola Ana, soy tu Coach de TEC/);
});

test('una llamada sin verificar no abre nada', () => {
  const twilio = fakeTwilio(); let opened = false;
  createRealtimeCallSession(twilio, { claim: () => null, talk: async () => null, spoken: String, env: {}, Open: () => { opened = true; } });
  twilio.push({ event: 'start', start: { streamSid: 'MZ1', callSid: 'CA9', customParameters: { token: 'x' } } });
  assert.equal(opened, false);
  assert.equal(twilio.closed, true);
});

test('el audio pasa tal cual en las dos direcciones y al interrumpir se calla y recorta lo que no se oyó', () => {
  const { twilio, ai } = start();
  ai.open(); ai.sent.length = 0;
  twilio.push({ event: 'media', media: { payload: 'AAAA', timestamp: '1000' } });
  assert.deepEqual(ai.sent[0], { type: 'input_audio_buffer.append', audio: 'AAAA' });
  ai.push({ type: 'response.output_audio.delta', delta: 'BBBB', item_id: 'item1' });
  assert.deepEqual(twilio.sent.find(m => m.event === 'media'), { event: 'media', streamSid: 'MZ1', media: { payload: 'BBBB' } });
  twilio.push({ event: 'media', media: { payload: 'CCCC', timestamp: '1640' } });
  ai.push({ type: 'input_audio_buffer.speech_started' });
  assert.ok(twilio.sent.some(m => m.event === 'clear' && m.streamSid === 'MZ1'));
  assert.deepEqual(ai.sent.find(e => e.type === 'conversation.item.truncate'), { type: 'conversation.item.truncate', item_id: 'item1', content_index: 0, audio_end_ms: 640 });
});

test('las consultas van al mismo agente con su historial y la respuesta regresa a la voz', async () => {
  const { ai, asked } = start({ talk: async () => ({ text: 'Mañana tienes dos citas.', options: ['Ver la primera'] }) });
  ai.open(); ai.sent.length = 0;
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'consultar_coach', call_id: 'c1', arguments: '{"pregunta":"¿Qué tengo mañana?"}' }] } });
  await tick();
  assert.deepEqual(asked[0].slice(0, 2), ['15550100', '¿Qué tengo mañana?']);
  const output = ai.sent.find(e => e.type === 'conversation.item.create');
  assert.equal(output.item.call_id, 'c1');
  assert.deepEqual(JSON.parse(output.item.output), { ok: true, respuesta: 'Mañana tienes dos citas. Opción 1: Ver la primera.' });
  assert.equal(ai.sent.at(-1).type, 'response.create');
  // La misma llamada a la herramienta no se repite.
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'consultar_coach', call_id: 'c1', arguments: '{}' }] } });
  await tick();
  assert.equal(asked.length, 1);
});

test('si el número ya no está vinculado, se lo dice y se despide', async () => {
  const { ai } = start({ talk: async () => null });
  ai.open(); ai.sent.length = 0;
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'consultar_coach', call_id: 'c1', arguments: '{"pregunta":"mi agenda"}' }] } });
  await tick();
  assert.match(JSON.parse(ai.sent[0].item.output).respuesta, /ya no está vinculado/);
});

test('al despedirse cuelga cuando termina de sonar la despedida', async () => {
  const { twilio, ai, call } = start();
  ai.open();
  ai.push({ type: 'response.output_audio.delta', delta: 'BBBB', item_id: 'bye-item' });
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'terminar_llamada', call_id: 'c9', arguments: '{}' }] } });
  await tick();
  assert.equal(call.ending, 'bye');
  assert.deepEqual(twilio.sent.at(-1), { event: 'mark', streamSid: 'MZ1', mark: { name: 'bye' } });
  assert.equal(twilio.closed, false);
  twilio.push({ event: 'mark', mark: { name: 'r' } });
  twilio.push({ event: 'mark', mark: { name: 'bye' } });
  assert.equal(twilio.closed, true);
});

test('si la voz directa falla antes de saludar, la llamada sigue por turnos con la voz de siempre', () => {
  const { twilio, ai, call } = start();
  ai.emit('error', new Error('x'));
  assert.equal(call.ending, 'fallback');
  assert.equal(twilio.closed, true);
});

test('el selector elige la sesión con el primer «start» y le pasa ese mismo mensaje', () => {
  const twilio = fakeTwilio(), got = { classic: [], direct: [] };
  const make = name => proxy => proxy.on('message', raw => got[name].push(JSON.parse(String(raw)).event));
  chooseCallSession(twilio, { pick: sid => (sid === 'CA1' ? 'direct' : 'classic'), sessions: { classic: make('classic'), direct: make('direct') } });
  twilio.push({ event: 'connected' });
  twilio.push({ event: 'start', start: { callSid: 'CA1' } });
  twilio.push({ event: 'media', media: { payload: 'AA' } });
  assert.deepEqual(got, { classic: [], direct: ['start', 'media'] });
});

test('si el Coach sigue hablando cuando llega la consulta, la respuesta espera y no se pierde (llamada del 4-dic, 10:24 pm)', async () => {
  const { ai } = start();
  ai.open();
  ai.push({ type: 'response.done', response: { output: [] } }); // terminó el saludo
  ai.sent.length = 0;
  // El vendedor vuelve a hablar mientras se consulta: OpenAI ya está armando otra respuesta.
  ai.push({ type: 'response.created' });
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'consultar_coach', call_id: 'c1', arguments: '{"pregunta":"¿Qué tengo mañana?"}' }] } });
  ai.push({ type: 'response.created' });
  await tick();
  assert.equal(ai.sent.filter(e => e.type === 'response.create').length, 0, 'no pide otra respuesta mientras hay una en curso');
  ai.push({ type: 'response.done', response: { output: [] } });
  assert.equal(ai.sent.filter(e => e.type === 'response.create').length, 1, 'la pide en cuanto termina');
  // Y si OpenAI la rechaza por ocupado, se vuelve a pedir al terminar la que sigue.
  ai.push({ type: 'error', error: { code: 'conversation_already_has_active_response' } });
  ai.push({ type: 'response.done', response: { output: [] } });
  assert.equal(ai.sent.filter(e => e.type === 'response.create').length, 2);
});

test('por teléfono la IA no puede confirmar: un «sí» suyo no llega al agente y el teclado sí (auditoría 5-dic)', async () => {
  const { ai, asked, twilio } = start({ talk: async (from, text) => ({ text: text === '1' ? 'Listo, se envió el correo.' : 'Hay un borrador.', options: [] }) });
  ai.open(); ai.sent.length = 0;
  ai.push({ type: 'response.done', response: { output: [{ type: 'function_call', name: 'consultar_coach', call_id: 'c1', arguments: '{"pregunta":"Sí"}' }] } });
  await tick();
  assert.equal(asked.length, 0, 'un «sí» escrito por la IA no se manda al agente');
  assert.match(JSON.parse(ai.sent.find(e => e.type === 'conversation.item.create').item.output).respuesta, /marque el número en el teclado/);
  twilio.push({ event: 'dtmf', dtmf: { digit: '1' } });
  await tick(); await tick();
  assert.deepEqual(asked.at(-1).slice(0, 2), ['15550100', '1'], 'el número marcado va directo al agente');
  const note = ai.sent.filter(e => e.type === 'conversation.item.create').at(-1).item.content[0].text;
  assert.match(note, /Marqué el 1 en el teclado\. Respuesta del Coach: Listo, se envió el correo\./);
});

test('las instrucciones del teléfono no hablan de chat ni de tarjetas y piden el teclado para confirmar', () => {
  const session = callSessionConfig({}, { name: 'Ana' });
  assert.doesNotMatch(session.instructions, /dejaste en el chat|tarjeta «Conectar» en el chat/);
  assert.match(session.instructions, /marque el número en el teclado/);
});

test('una llamada en silencio por 2 minutos se cuelga sola', async () => {
  let clock = 0;
  const twilio = fakeTwilio(), ai = fakeOpenAi();
  const originalSetInterval = global.setInterval;
  let tickFn = null;
  global.setInterval = (fn) => { tickFn = fn; return { unref() {} }; };
  try {
    createRealtimeCallSession(twilio, { claim: () => ({ from: '15550101', name: 'Ana' }), talk: async () => null, spoken: String,
      env: { OPENAI_API_KEY: 'k' }, Open: () => ai, now: () => clock, idleLimit: 120_000 });
    twilio.push({ event: 'start', start: { streamSid: 'MZ1', callSid: 'CA1', customParameters: { token: 'ok' } } });
    ai.open();
    clock = 60_000; tickFn();
    assert.equal(twilio.closed, false);
    clock = 121_000; tickFn();
    assert.equal(twilio.closed, true);
  } finally { global.setInterval = originalSetInterval; }
});
