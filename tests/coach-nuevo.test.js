// El Coach nuevo (7-dic-2026): un solo agente que busca por su cuenta. Solo lee, solo vista previa, en su propia página.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { createCoachNuevo, nuevoInstructions, gradeAnswer, NUEVO_EVAL, NUEVO_TOOL_NAMES, registerCoachNuevo, runNuevoEval } from '../src/coach-nuevo.js';
import { agentTools } from '../src/coach-agent-tools.js';

function memoryStore() {
  const docs = new Map();
  return { docs, load: async scope => docs.get(scope) || null, save: async (scope, prev, data) => { docs.set(scope, { revision: 'r' + docs.size, data }); return 'r'; } };
}
function setup({ accepted = true, text = 'Luz Pérez está en seguimiento. Su teléfono es [[tel:{T}]].' } = {}) {
  const calls = { run: [], charged: [] };
  const memory = memoryStore();
  const turn = createCoachNuevo({
    run: async args => {
      calls.run.push(args);
      const found = await args.execute('buscar_cliente_tec', { nombre: 'Luz Pérez' });
      const token = found.fichas?.[0]?.telefono?.slice(2, -2) || 'tel:000000';
      args.onUsage({ inputTokens: 10, outputTokens: 5 });
      return { text: text.replace('{T}', token.split(':')[1]), trace: [{ name: 'buscar_cliente_tec', estado: 'ok' }, { name: 'buscar_guia_y_lideres', estado: 'ok' }] };
    },
    bindTools: () => async name => ({ estado: 'ok', herramienta: name }),
    tools: agentTools, memory,
    budget: { allow: async () => true, charge: async (owner, model, usage) => calls.charged.push([owner, model, usage]) },
    consent: { accepted: async () => accepted },
    clients: { search: async () => [{ name: 'Luz Pérez', phone: '+17735550101', address: '2059 Desplaines St', status: 'seguimiento', statusLabel: 'Seguimiento', notes: 'Quiere el extractor' }] }
  });
  return { turn, calls, memory };
}
const auth = { user: { _id: 'u1', email: 'vendedor@example.com', name: 'Agustín Prueba' } };

test('un solo agente con todas las herramientas de lectura: busca él, y los datos privados solo los ve el vendedor', async () => {
  const { turn, calls, memory } = setup();
  const reply = await turn({ auth, conversation: 'c1', text: '¿Cómo va Luz Pérez?' });
  assert.equal(reply.respuesta, 'Luz Pérez está en seguimiento. Su teléfono es +17735550101.');
  assert.deepEqual(reply.links[0], { kind: 'tel', text: '+17735550101', to: '+17735550101', label: 'Luz Pérez' });
  assert.deepEqual(reply.busquedas, ['buscar_cliente_tec', 'buscar_guia_y_lideres']);
  const run = calls.run[0];
  assert.deepEqual(run.tools.map(t => t.name).sort(), [...NUEVO_TOOL_NAMES, 'buscar_cliente_tec'].sort(), 'todas las de lectura y ninguna más');
  assert.ok(!run.tools.some(t => /^preparar_|crear_|guardar_|anotar_/.test(t.name)), 'esta versión no guarda nada');
  assert.equal(run.model, 'gpt-6.2-sol');
  assert.equal(run.maxCallsPerStep, 8, 'puede buscar varias cosas a la vez');
  assert.equal(run.requestTimeoutMs, 50000);
  assert.equal(calls.charged[0][0], 'u1', 'se cobra a su presupuesto del mes');
  const saved = [...memory.docs.values()][0].data;
  assert.match(saved.turns[0].assistant, /\[\[tel:[a-f0-9]{6}\]\]/, 'la memoria guarda el marcador, no el teléfono');
  assert.doesNotMatch(JSON.stringify(saved.turns), /7735550101/);
  // La siguiente pregunta de la misma conversación lleva lo anterior.
  await turn({ auth, conversation: 'c1', text: '¿Y qué le ofrezco?' });
  assert.equal(calls.run[1].input.length, 3);
});

test('sin el permiso de usar sus cuentas, solo ve la biblioteca, la guía y los precios', async () => {
  const { turn, calls } = setup({ accepted: false, text: 'Hola' });
  const reply = await turn({ auth, conversation: 'c2', text: 'Hola' });
  assert.deepEqual(calls.run[0].tools.map(t => t.name).sort(), ['buscar_en_tec', 'buscar_guia_y_lideres', 'consultar_precio']);
  assert.equal(reply.cuentas, false);
});

test('las instrucciones son cortas y traen solo lo que no se negocia', () => {
  const text = nuevoInstructions({ name: 'Ana', now: new Date('2026-12-07T18:00:00Z') });
  assert.ok(text.length < 4000, 'una página');
  for (const rule of [/busca varias veces/, /Alex Dey, Adrián Olmedo/, /solo de la biblioteca de TEC/, /solo lee: no guardas, no agendas, no envías/, /telemarketing llama/, /No prometas ingresos/, /\[\[tel:ab12cd\]\]/])
    assert.match(text, rule);
});

test('las preguntas de prueba revisan lo que dijo, lo que no debe decir y dónde buscó', () => {
  const caro = NUEVO_EVAL.find(item => /está caro/.test(item.pregunta));
  assert.equal(gradeAnswer(caro, 'Mejor piensa en positivo.', []).bien, false);
  assert.deepEqual(gradeAnswer(caro, 'Alex Dey enseña el cierre del amarre…', ['buscar_guia_y_lideres']).problemas, []);
  const inventado = NUEVO_EVAL.find(item => /Cohete/.test(item.pregunta));
  assert.match(gradeAnswer(inventado, 'Cuesta $999', ['buscar_en_tec']).problemas[0], /Dijo lo que no debe/);
  assert.ok(NUEVO_EVAL.length >= 15);
});

test('las pruebas se corren contra el Coach nuevo, cada una en su propia conversación', async () => {
  const seen = new Set();
  const result = await runNuevoEval(async ({ conversation, text }) => { seen.add(conversation); return { respuesta: /Olmedo/.test(text) ? 'Adrián Olmedo es un líder' : '', busquedas: ['buscar_guia_y_lideres'] }; },
    { auth, items: NUEVO_EVAL.filter(item => /Olmedo/.test(item.pregunta)) });
  assert.equal(result.total, 2);
  assert.equal(result.bien, 2);
  assert.equal(seen.size, 2);
});

test('las rutas: solo vista previa, su propia sesión y su número de cuenta', async () => {
  const app = express(); app.use(express.json());
  let allowedUser = true;
  registerCoachNuevo(app, { requireActive: async () => ({ user: { _id: 'u1', name: 'Agustín Prueba', email: 'a@example.com' }, session: { accessMode: 'direct' } }),
    allowed: () => allowedUser, turn: () => async ({ text }) => ({ respuesta: 'eco: ' + text }), page: new URL('../private/coach-nuevo.html', import.meta.url).pathname });
  const server = app.listen(0); const base = 'http://127.0.0.1:' + server.address().port;
  try {
    assert.deepEqual(await (await fetch(base + '/api/coach/nuevo/estado')).json(), { accountId: 'u1', nombre: 'Agustín' });
    const post = (headers = {}) => fetch(base + '/api/coach/nuevo/mensaje', { method: 'POST', headers: { 'Content-Type': 'application/json', ...headers }, body: JSON.stringify({ texto: 'hola' }) });
    assert.equal((await post()).status, 403, 'sin su número de cuenta no contesta');
    assert.deepEqual(await (await post({ 'X-TEC-Account-ID': 'u1' })).json(), { respuesta: 'eco: hola' });
    assert.match(await (await fetch(base + '/coach/nuevo')).text(), /Coach nuevo/);
    allowedUser = false;
    assert.equal((await post({ 'X-TEC-Account-ID': 'u1' })).status, 404, 'fuera de la vista previa no existe');
    assert.equal((await fetch(base + '/coach/nuevo', { redirect: 'manual' })).status, 302);
  } finally { server.close(); }
});

test('está conectado en el servidor y la página usa el dictado de la app', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /registerCoachNuevo\(app, \{ requireActive: requireCoachActivo, allowed: user => coachPreviewAllowed\(user\?\.email\), turn: \(\) => runCoachConnectedAgent\.coachNuevo,/);
  assert.match(server, /leadCards: \{ search: \(user, nombre\) => coachLeadCards\.search\(user, nombre\),/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /agent\.coachNuevo = createCoachNuevo\(\{ run: runAgentLoop, bindTools: bindAgentTools, tools: agentTools,/);
  const page = fs.readFileSync(new URL('../private/coach-nuevo.html', import.meta.url), 'utf8');
  assert.match(page, /fetch\('\/api\/coach\/voice\/transcribe'/);
  assert.match(page, /'X-TEC-Account-ID': cuenta/);
  const loop = fs.readFileSync(new URL('../src/coach-agent-loop.js', import.meta.url), 'utf8');
  assert.match(loop, /serialize\(result,tool\?\.maxResult \|\| MAX_RESULT\)/, 'la guía completa cabe en el resultado');
});
