// «Lo que tu Coach sabe de ti»: aprende del vendedor, lo usa en todos lados y él lo controla.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { createSellerMemory, registerSellerMemory, cleanFact, scrubForMemory, extractInstructions, MEMORY_PATH, tidyFacts, tidyInstructions } from '../src/coach-memory.js';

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
  assert.match(server, /agentDependencies: \{ memoryFor: owner => coachMemory\.promptFor\(owner\), activity: coachDesk\.activity \}/);
  assert.match(server, /memoryFor: owner => coachMemory\.promptFor\(owner\)\n\}\);/);
  assert.match(server, /memoryFor: call => call\?\.userId \? coachMemory\.promptFor\(call\.userId\) : ""/);
  assert.match(server, /learn: \(\{ owner, message \}\) => coachMemory\.learn\(\{ owner, message, reply: "" \}\)/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /agentDependencies\.memoryFor\?\.\(owner\)/);
  const muse = fs.readFileSync(new URL('../public/coach/coach-muse.js', import.meta.url), 'utf8');
  assert.match(muse, /'Lo que tu Coach sabe de ti'/);
});

// Bloque 4 (Muse/TEC): el repaso de cada noche.
test('repaso de la noche: junta lo repetido, deja que el modelo quite lo que un dato nuevo corrigió y nunca agrega', async () => {
  const facts = [
    { id: 'a1', text: 'Su telemarketer se llama Lupita', kind: 'equipo', at: 1 }, { id: 'a2', text: 'su telemarketer se llama lupita', kind: 'equipo', at: 5 },
    { id: 'a3', text: 'Quiere 4 ventas por semana', kind: 'meta', at: 2 }, { id: 'a4', text: 'Quiere 4 ventas por semana para ir a la convención', kind: 'meta', at: 3 },
    { id: 'a5', text: 'Trabaja en Blue Island', kind: 'zona', at: 4 }, { id: 'a6', text: 'Trabaja en Blue Island', kind: 'otro', at: 6 }];
  const tidy = tidyFacts(facts);
  assert.equal(tidy.merged, 3);
  assert.deepEqual(tidy.facts.map(fact => fact.id), ['a4', 'a2', 'a6'], 'se queda el más completo o el más nuevo');
  assert.deepEqual(tidyFacts([{ id: 'x', text: 'Vende ollas', kind: 'otro', at: 1 }, { id: 'y', text: 'Vende ollas y sartenes', kind: 'meta', at: 2 }]).merged, 0, 'temas distintos no se juntan');
  assert.match(tidyInstructions, /No agregues información que no esté en la lista/);

  const store = memoryStore(); let time = 1000;
  const calls = [];
  let reply = { cambiar: [], borrar: [] };
  const memory = createSellerMemory({ key, store, now: () => time, extract: async () => ({ agregar: toAdd.splice(0, 1), cambiar: [], borrar: [] }), tidier: async args => { calls.push(args); return reply; } });
  const toAdd = ['Su telemarketer se llama Lupita', 'su telemarketer se llama Lupita ', 'Quiere 4 ventas por semana', 'Su meta es de 5 ventas por semana desde diciembre', 'Trabaja en Blue Island',
    'Prefiere que le hablen directo', 'Le cuesta la objeción del precio', 'Vende sobre todo el sistema de 10 piezas'].map(texto => ({ texto, tipo: texto.includes('entas') ? 'meta' : 'otro' }));
  for (let i = 0; i < 8; i++) { time += 10; await memory.learn({ owner: 'u1', message: 'mensaje largo número ' + i }); }
  let before = (await memory.read('u1')).facts;
  assert.equal(before.length, 7, 'aprender ya evita el duplicado exacto');
  // El modelo junta las dos metas: borra la vieja; un id que no existe y un intento de agregar se ignoran.
  const old = before.find(fact => fact.text === 'Quiere 4 ventas por semana'), fresh = before.find(fact => fact.text.startsWith('Su meta es de 5'));
  reply = { cambiar: [{ id: fresh.id, texto: 'Su meta es de 5 ventas por semana desde diciembre (antes 4), 708-555-0101' }, { id: 'nuevo', texto: 'Dato inventado' }], borrar: [old.id, 'zz'] };
  assert.equal(await memory.tidy('u1'), 1);
  const after = (await memory.read('u1')).facts;
  assert.equal(after.length, 6);
  assert.equal(after.find(fact => fact.id === fresh.id).text, 'Su meta es de 5 ventas por semana desde diciembre (antes 4),');
  assert.ok(!after.some(fact => /inventado/.test(fact.text)));
  assert.deepEqual(Object.keys(calls[0].facts[0]).sort(), ['id', 'kind', 'text']);
  // Si el modelo pide borrar más de la mitad, no se le hace caso.
  reply = { cambiar: [], borrar: after.slice(0, 4).map(fact => fact.id) };
  assert.equal(await memory.tidy('u1'), 0);
  assert.equal((await memory.read('u1')).facts.length, 6);
  // Apagada, no se toca.
  await memory.setPaused('u1', true);
  reply = { cambiar: [], borrar: [after[0].id] };
  assert.equal(await memory.tidy('u1'), 0);
});

test('el repaso corre una vez por noche por vendedor, después de las 9:30 p. m. de su zona', async () => {
  const store = memoryStore();
  const updates = store.updateOne.bind(store);
  // El almacén de prueba aprende a apartar la noche: solo si hay memoria y ese día no se ha repasado.
  store.updateOne = async (filter, update, options) => {
    if (!('tidiedDay' in filter)) return updates(filter, update, options);
    const doc = store.docs.get(filter._id);
    if (!doc?.sealed || doc.tidiedDay === filter.tidiedDay.$ne) return { modifiedCount: 0 };
    Object.assign(doc, update.$set); return { modifiedCount: 1 };
  };
  let extra = [{ texto: 'Trabaja en Blue Island', tipo: 'zona' }];
  const memory = createSellerMemory({ key, store, now: () => 5000, extract: async () => ({ agregar: extra, cambiar: [], borrar: [] }), tidier: async () => null });
  assert.deepEqual(await memory.nightly('u1', { day: '2026-12-06', minutes: 22 * 60 }), { ran: false, changed: 0 }, 'sin memoria no hay nada que repasar');
  await memory.learn({ owner: 'u1', message: 'Trabajo en Blue Island siempre' });
  extra = [{ texto: 'Trabaja en Blue Island y Chicago', tipo: 'zona' }];
  await memory.learn({ owner: 'u1', message: 'También trabajo en Chicago' });
  assert.deepEqual(await memory.nightly('u1', { day: '2026-12-06', minutes: 21 * 60 }), { ran: false, changed: 0 }, 'antes de las 9:30 p. m. no');
  assert.deepEqual(await memory.nightly('u1', { day: '2026-12-06', minutes: 21 * 60 + 30 }), { ran: true, changed: 1 });
  assert.deepEqual((await memory.read('u1')).facts.map(fact => fact.text), ['Trabaja en Blue Island y Chicago']);
  assert.deepEqual(await memory.nightly('u1', { day: '2026-12-06', minutes: 23 * 60 }), { ran: false, changed: 0 }, 'una vez por noche');
  assert.deepEqual(await memory.nightly('u1', { day: '2026-12-07', minutes: 22 * 60 }), { ran: true, changed: 0 }, 'la noche siguiente vuelve a revisar');
});
