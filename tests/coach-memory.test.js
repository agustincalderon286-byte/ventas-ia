// «Lo que tu Coach sabe de ti»: aprende del vendedor, lo usa en todos lados y él lo controla.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { createSellerMemory, registerSellerMemory, cleanFact, scrubForMemory, extractInstructions, MEMORY_PATH } from '../src/coach-memory.js';

const key = Buffer.alloc(32, 9);
function memoryStore() {
  const docs = new Map();
  return {
    docs,
    findById(id) { return { lean: async () => docs.has(id) ? { ...docs.get(id) } : null }; },
    async updateOne(filter, update, options = {}) {
      const doc = docs.get(filter._id);
      if (!doc) {
        if (!options.upsert) return { modifiedCount: 0 };
        docs.set(filter._id, { _id: filter._id, ...update.$set }); return { upsertedCount: 1 };
      }
      if ('revision' in filter) {
        const want = filter.revision?.$in ? filter.revision.$in : [filter.revision];
        if (!want.includes(doc.revision ?? null) && !(want.includes(0) && doc.revision === undefined)) return { modifiedCount: 0 };
      }
      Object.assign(doc, update.$set); return { modifiedCount: 1 };
    }
  };
}

test('aprende de la conversación, cambia y borra datos, y no guarda dos veces lo mismo', async () => {
  const store = memoryStore();
  let reply = { agregar: [{ texto: 'Su telemarketer se llama Lupita', tipo: 'equipo' }, { texto: 'Quiere llegar a 4 ventas por semana', tipo: 'meta' }], cambiar: [], borrar: [] };
  const seen = [];
  const memory = createSellerMemory({ key, store, now: () => 1000, extract: async args => { seen.push(args); return reply; } });
  assert.equal(await memory.learn({ owner: 'u1', message: 'Mi telemarketer es Lupita y quiero 4 ventas por semana', reply: 'Muy bien' }), true);
  let { facts } = await memory.read('u1');
  assert.deepEqual(facts.map(f => [f.text, f.kind]), [['Su telemarketer se llama Lupita', 'equipo'], ['Quiere llegar a 4 ventas por semana', 'meta']]);
  assert.doesNotMatch(JSON.stringify(store.docs.get('u1')), /Lupita/, 'va cifrado');
  reply = { agregar: [{ texto: 'su telemarketer se llama lupita', tipo: 'equipo' }], cambiar: [{ id: facts[1].id, texto: 'Quiere llegar a 5 ventas por semana' }], borrar: [] };
  await memory.learn({ owner: 'u1', message: 'Ahora mi meta es de 5 ventas por semana' });
  ({ facts } = await memory.read('u1'));
  assert.deepEqual(facts.map(f => f.text), ['Su telemarketer se llama Lupita', 'Quiere llegar a 5 ventas por semana']);
  assert.deepEqual(seen[1].facts.map(f => f.text), ['Su telemarketer se llama Lupita', 'Quiere llegar a 4 ventas por semana']);
  reply = { agregar: [], cambiar: [], borrar: [facts[0].id] };
  await memory.learn({ owner: 'u1', message: 'Olvida lo de Lupita, ya no trabaja conmigo' });
  assert.deepEqual((await memory.read('u1')).facts.map(f => f.text), ['Quiere llegar a 5 ventas por semana']);
  assert.equal(await memory.learn({ owner: 'u1', message: 'ok' }), false, 'un «ok» no se revisa');
});

test('nunca guarda teléfonos, correos ni enlaces, y no le manda a la memoria los datos de contacto', async () => {
  assert.equal(cleanFact('Su teléfono es (312) 555-0101 y su correo ana@ejemplo.com https://x.com'), 'Su teléfono es y su correo');
  assert.equal(scrubForMemory('Llama a Rosa al 773-555-0182, vive en 5036 S Damen Ave, Chicago'), 'Llama a Rosa al [teléfono], vive en [dirección], Chicago');
  assert.match(extractInstructions, /ni nada de sus clientes/);
});

test('lo usa como nota para el Coach solo si hay datos y no está apagado; el vendedor puede borrar y apagar', async () => {
  const store = memoryStore();
  const memory = createSellerMemory({ key, store, extract: async () => ({ agregar: [{ texto: 'Trabaja la zona de Cicero', tipo: 'zona' }], cambiar: [], borrar: [] }) });
  assert.equal(await memory.promptFor('u1'), '');
  await memory.learn({ owner: 'u1', message: 'Yo trabajo sobre todo en Cicero' });
  assert.match(await memory.promptFor('u1'), /LO QUE SABES DEL VENDEDOR[\s\S]*- Trabaja la zona de Cicero/);
  await memory.setPaused('u1', true);
  assert.equal(await memory.promptFor('u1'), '');
  assert.equal(await memory.learn({ owner: 'u1', message: 'También trabajo en Berwyn' }), false, 'apagado no aprende');
  await memory.setPaused('u1', false);
  const { facts } = await memory.read('u1');
  assert.equal(await memory.remove('u1', facts[0].id), true);
  assert.equal(await memory.promptFor('u1'), '');
  assert.deepEqual(await createSellerMemory({ key: Buffer.alloc(0), store }).read('u1'), { paused: false, facts: [] });
});

test('solo el propio vendedor ve y cambia su memoria (no una visita de administrador)', async () => {
  const store = memoryStore();
  const memory = createSellerMemory({ key, store, extract: async () => ({ agregar: [{ texto: 'Prefiere respuestas cortas', tipo: 'preferencia' }], cambiar: [], borrar: [] }) });
  await memory.learn({ owner: 'u1', message: 'Contéstame corto por favor' });
  const app = express(); app.use(express.json());
  registerSellerMemory(app, { memory, requireActive: async req => ({ user: { _id: 'u1' }, session: { accessMode: req.get('x-visit') ? 'team_visit' : 'direct' } }) });
  const server = app.listen(0);
  try {
    await new Promise(resolve => server.once('listening', resolve));
    const base = `http://127.0.0.1:${server.address().port}`;
    const get = headers => fetch(base + MEMORY_PATH, { headers });
    const list = await (await get({ 'X-TEC-Account-ID': 'u1' })).json();
    assert.equal(list.facts[0].text, 'Prefiere respuestas cortas');
    assert.equal((await get({ 'X-TEC-Account-ID': 'u1', 'x-visit': '1' })).status, 403);
    assert.equal((await get({ 'X-TEC-Account-ID': 'otra' })).status, 403);
    const post = (path, body) => fetch(base + MEMORY_PATH + path, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': 'u1' }, body: JSON.stringify(body) });
    assert.equal((await post('/borrar', { id: 'zzzz' })).status, 404);
    assert.equal((await post('/borrar', { id: list.facts[0].id })).status, 204);
    assert.equal((await post('/pausa', { paused: true })).status, 204);
    assert.deepEqual(await (await get({ 'X-TEC-Account-ID': 'u1' })).json(), { paused: true, facts: [] });
  } finally { server.close(); }
});

test('la memoria llega al chat, al asistente, a la llamada, al teléfono, a WhatsApp y a la revisión de la mañana', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const notasVendedor = await coachMemory\.promptFor\(String\(coachAuth\.user\._id\)\)/);
  assert.match(server, /void coachMemory\.learn\(\{ owner: String\(coachAuth\.user\._id\), message: preguntaLimpia,\n\s+reply: payload\.coachMailAgent \|\| payload\.coachAgentLoop \? "" : payload\.respuesta \}\)/);
  assert.match(server, /agentDependencies: \{ memoryFor: owner => coachMemory\.promptFor\(owner\) \}/);
  assert.match(server, /memoryFor: owner => coachMemory\.promptFor\(owner\)\n\}\);/);
  assert.match(server, /memoryFor: call => call\?\.userId \? coachMemory\.promptFor\(call\.userId\) : ""/);
  assert.match(server, /learn: \(\{ owner, message \}\) => coachMemory\.learn\(\{ owner, message, reply: "" \}\)/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /agentDependencies\.memoryFor\?\.\(owner\)/);
  const muse = fs.readFileSync(new URL('../public/coach/coach-muse.js', import.meta.url), 'utf8');
  assert.match(muse, /'Lo que tu Coach sabe de ti'/);
});
