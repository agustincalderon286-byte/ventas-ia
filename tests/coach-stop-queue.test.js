import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');

// La pantalla del chat con el piloto encendido: un Coach que tarda hasta que la prueba lo suelta.
function fixture({ pilot = true } = {}) {
  const messages = [], sent = [], pending = [];
  const card = () => { const notes = []; return { notes, appendChild: n => notes.push(n), querySelector: () => notes.length ? { remove: () => notes.splice(0) } : null }; };
  const helpers = app.slice(app.indexOf('function createCoachAgentContexts'), app.indexOf('function addCoachMessage('));
  const source = helpers + app.slice(app.indexOf('  const sendCoachMessage = async'), app.indexOf('  coachVoice = window.TecCoachVoice?.init'));
  let session = 's1';
  const context = { String, Number, Array, Promise, AbortController, CustomEvent: class { constructor(type, init) { this.type = type; this.detail = init?.detail; } },
    chatMessages: null, floatingChatMessages: null, me: { user: { id: 'alice' }, museStylePilot: true, previewPilot: pilot },
    document: { createElement: () => ({}) },
    window: { sessionStorage: { getItem: () => 'cierre' }, dispatchEvent() {}, setTimeout() {} }, COACH_WORKSPACE_TAB_KEY: 'workspace', coachChatBusy: false, coachVoice: null,
    addCoachMessage: (container, role, text) => { const m = { role, text, card: card() }; messages.push(m); return [m]; },
    updateCoachMessage: (handles, text) => { handles[0].text = text; }, showCoachWorking: (handles, text) => { handles[0].working = text; },
    clearCoachChatInputs() {}, toggleCoachChatBusy(value) { context.coachChatBusy = value; }, setCoachChatStatusText() {},
    getCoachDemoStageMeta: () => ({ id: 'conexion' }), getCoachDemoStageId: () => 'conexion', getCoachChatSessionId: () => session, getCoachVisitorId: () => 'v', getCoachDemoEvents: () => [],
    getActiveCoachHealthSurveyContext: () => null, getActiveCoachProgram414Context: () => null, getActiveCoachOrderCalcContext: () => null, getActiveCoachDecisionContext: () => null,
    getActiveCoachDemoOutcomeContext: () => null, getActiveCoachCrmContext: () => null, renderCoachRepLeadSummary() {}, renderActiveLeadContext() {}, retireCoachOffers() {},
    floatingCoachMode: 'idle', floatingChatInput: null, chatInput: { focus() {} },
    streamCoachChatReply: (body, handlers) => new Promise((resolve, reject) => {
      sent.push(body.pregunta);
      handlers.signal?.addEventListener('abort', () => reject(Object.assign(new Error('aborted'), { name: 'AbortError' })));
      pending.push({ handlers, finish: text => resolve({ respuesta: text }) });
    }) };
  const send = vm.runInNewContext(source + ';sendCoachMessage', context);
  const tick = () => new Promise(resolve => setImmediate(resolve));
  return { send, messages, sent, pending, tick, context, switchSession: () => { session = 's2'; } };
}

test('«Parar» corta la respuesta: se queda lo que alcanzó a escribir y dice claro que no se guardó ni se envió nada', async () => {
  const f = fixture();
  const first = f.send('¿Qué tengo hoy?'); await f.tick();
  assert.equal(typeof f.send.stop, 'function');
  f.send.stop();
  assert.deepEqual({ ...await first }, { ok: false, reply: 'Lo detuve. No se guardó ni se envió nada.', stopped: true });
  assert.equal(f.messages.at(-1).text, 'Lo detuve. No se guardó ni se envió nada.');
  assert.equal(f.context.coachChatBusy, false); assert.equal(f.send.stop, null);

  const second = f.send('Explícame la garantía'); await f.tick();
  f.pending.at(-1).handlers.onDelta('La garantía cubre');
  f.send.stop();
  assert.equal((await second).reply, 'La garantía cubre\n\n(Lo detuviste aquí.)');
});

test('otra pregunta mientras el Coach trabaja espera en la cola y se contesta al terminar, sin perder el encargo en curso', async () => {
  const f = fixture();
  const first = f.send('Prepárame el día'); await f.tick();
  const second = f.send('¿Y la garantía de la sartén?'); await f.tick();
  assert.deepEqual(f.sent, ['Prepárame el día']);
  assert.equal(f.messages.at(-1).card.notes[0].textContent, 'En cola: te contesto en cuanto termine lo anterior.');
  f.pending[0].finish('Tu día está listo.');
  assert.equal((await first).reply, 'Tu día está listo.');
  await f.tick();
  assert.deepEqual(f.sent, ['Prepárame el día', '¿Y la garantía de la sartén?']);
  assert.equal(f.messages.filter(m => m.role === 'user').length, 2, 'la pregunta en cola no se repite en pantalla');
  assert.equal(f.messages.find(m => m.text === '¿Y la garantía de la sartén?').card.notes.length, 0);
  f.pending[1].finish('Es de 50 años.');
  assert.equal((await second).reply, 'Es de 50 años.');
});

test('la cola admite tres preguntas; un botón de confirmar, una nota de voz o un comando nunca quedan en cola', async () => {
  const f = fixture();
  f.send('uno'); await f.tick();
  for (const text of ['dos', 'tres', 'cuatro']) f.send(text);
  assert.match((await f.send('cinco')).reply, /Ya hay tres preguntas esperando/);
  assert.match((await f.send('TECPLAN confirmar abc', { displayText: 'Confirmar' })).reply, /todavía está contestando/);
  assert.match((await f.send('TECPLAN confirmar abc')).reply, /todavía está contestando/);
  assert.match((await f.send('hola', { replyMode: 'audio' })).reply, /todavía está contestando/);
  assert.equal(f.send.queue.length, 3);
});

test('si el vendedor cambia de conversación, lo que esperaba en la cola se descarta en vez de contestarse en otro chat', async () => {
  const f = fixture();
  const first = f.send('uno'); await f.tick();
  const second = f.send('dos'), third = f.send('tres');
  f.switchSession();
  f.pending[0].finish('listo'); await first; await f.tick();
  assert.deepEqual({ ...await second }, { ok: false }); assert.deepEqual({ ...await third }, { ok: false });
  assert.deepEqual(f.sent, ['uno']); assert.equal(f.send.queue.length, 0);
});

test('fuera del piloto todo sigue igual: sin cola y con el aviso de siempre', async () => {
  const f = fixture({ pilot: false });
  f.send('uno'); await f.tick();
  assert.deepEqual({ ...await f.send('dos') }, { ok: false, reply: 'El Coach todavía está contestando otra pregunta.' });
});

test('el servidor deja de trabajar cuando el vendedor toca «Parar» y avisa qué está revisando el Coach de consejos', () => {
  assert.match(server, /res\.on\?\.\("close", \(\) => \{ if \(!res\.writableEnded\) chatClienteCerro = true; \}\)/);
  assert.match(server, /stopped: \(\) => coachVistaPrevia && chatClienteCerro/);
  const status = vm.runInNewContext(server.slice(server.indexOf('function estadoTrabajoCoachClasico'), server.indexOf('\n}\n', server.indexOf('function estadoTrabajoCoachClasico')) + 3) + ';estadoTrabajoCoachClasico',
    { practiceState: q => /practicar/.test(q) ? { mode: 'practice' } : null, guiaLideresCoach: q => /objeción/.test(q) ? 'lecciones' : '',
      guiaVentasCoach: q => /cita/.test(q) ? 'guía' : '', classifyCoachQuestion: q => ({ price: /cuesta/.test(q), warranty: /garantía/.test(q) }) });
  assert.equal(status('Quiero practicar el cierre'), 'Preparando el ensayo…');
  assert.equal(status('Me pusieron la objeción del precio'), 'Revisando lo que enseñan los líderes…');
  assert.equal(status('¿Quién confirma la cita?'), 'Revisando la guía del equipo…');
  assert.equal(status('¿Cuánto cuesta la sartén de 10 pulgadas?'), 'Buscando el precio en el catálogo…');
  assert.equal(status('¿Qué garantía tiene la olla?'), 'Revisando la garantía oficial…');
  assert.equal(status('Hola'), 'Buscando en la biblioteca de TEC…');
});
