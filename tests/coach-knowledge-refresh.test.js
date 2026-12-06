// Revisión semanal de la página oficial: aplica lo nuevo si se leyó bien, avisa, y no toca nada si salió rara.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createKnowledgeRefresh, validateOfficial, describeChange, priceListNotice, whatsappText, pushText, REFRESH_EVERY_MS } from '../src/coach-knowledge-refresh.js';
import { applyLiveCoachSources, searchCoachKnowledge, currentCoachSourceDocument, COACH_KNOWLEDGE_VERSION } from '../src/knowledge/coach-knowledge.js';

const warranty = { file: 'garantia.json', label: 'la garantía', list: 'secciones', key: 'titulo', min: 2 };
const returns = { file: 'devolucion.json', label: 'la política de devolución', text: 'contenido', must: ['60 días'] };
const doc = sections => ({ metadata: { fetched_at: String(Math.random()) }, secciones: sections.map(([titulo, contenido]) => ({ titulo, contenido })) });

function memoryStore() {
  const rows = new Map();
  return { rows,
    find(query) { return { lean: async () => [...rows.values()].filter(row => query._id.$in.includes(row._id)) }; },
    findById(id) { return { lean: async () => rows.get(id) || null }; },
    async updateOne(filter, update) { rows.set(filter._id, { ...(rows.get(filter._id) || { _id: filter._id }), ...update.$set }); } };
}

test('valida lo que trae la página antes de usarla', () => {
  const before = doc([['Ollas', '50 años'], ['Blender', '7 años'], ['Cuchillos', '50 años']]);
  assert.equal(validateOfficial(warranty, doc([['Ollas', '50 años']]), before), 'traje 1 de al menos 2');
  assert.match(validateOfficial({ ...warranty, min: 1 }, doc([['Ollas', '50 años'], ['Blender', '7 años']]), doc(Array.from({ length: 5 }, (_, i) => ['S' + i, 'x']))), /antes había 5/);
  assert.equal(validateOfficial(warranty, before, before), '');
  assert.match(validateOfficial(returns, { contenido: 'Política sin plazos' }, null), /no encontré «60 días»/);
  assert.equal(describeChange(warranty, before, doc([['Ollas', '50 años'], ['Blender', '10 años'], ['Cuchillos', '50 años'], ['Elite', '50 años']])),
    '1 cambió (Blender), 1 nueva (Elite)');
});

test('si cambió y se leyó bien, el Coach usa lo nuevo y avisa; la semana siguiente no vuelve a revisar antes de tiempo', async () => {
  const store = memoryStore();
  let clock = Date.parse('2026-12-07T15:00:00Z');
  const notices = [], applied = [];
  let page = doc([['Ollas', '50 años'], ['Blender', '7 años']]);
  const refresh = createKnowledgeRefresh({ sources: [warranty], store, now: () => clock, log: () => {},
    fetchers: { 'garantia.json': async () => page },
    current: () => doc([['Ollas', '50 años'], ['Blender', '7 años']]),
    apply: docs => { applied.push(docs); return { applied: Object.keys(docs) }; },
    priceInfo: () => ({ vigente_desde: '2026-11-01' }),
    notify: async message => { notices.push(message); } });
  assert.deepEqual((await refresh.check()).changed, [], 'igual que antes: nada que avisar');
  assert.equal(notices.length, 0);
  page = doc([['Ollas', '50 años'], ['Blender', '10 años']]);
  assert.equal(await refresh.check(), null, 'todavía no pasa una semana');
  clock += REFRESH_EVERY_MS;
  const report = await refresh.check();
  assert.deepEqual(report.changed, [{ label: 'la garantía', summary: '1 cambió (Blender)' }]);
  assert.equal(applied.at(-1)['garantia.json'].secciones[1].contenido, '10 años');
  assert.match(notices[0].text, /Cambió la garantía: 1 cambió \(Blender\)\.\nEl Coach ya usa lo nuevo\./);
  assert.equal(refresh.pushMessage().body, 'Cambió en la página oficial: la garantía. El Coach ya usa lo nuevo.');
  // Al reiniciar el servidor, vuelve a usar lo aprobado.
  assert.deepEqual((await refresh.load()).applied, ['garantia.json']);
});

test('si la página sale rara no cambia nada y avisa; la lista de precios sin fecha se recuerda una vez al mes', async () => {
  const store = memoryStore();
  const notices = [];
  let applied = 0;
  const refresh = createKnowledgeRefresh({ sources: [warranty], store, now: () => Date.parse('2026-12-07T15:00:00Z'), log: () => {},
    fetchers: { 'garantia.json': async () => doc([]) }, current: () => doc([['Ollas', '50 años'], ['Blender', '7 años']]),
    apply: () => { applied++; }, priceInfo: () => ({ vigente_desde: null }), notify: async message => { notices.push(message); } });
  const report = await refresh.check();
  assert.equal(applied, 0);
  assert.deepEqual(report.problems, [{ label: 'la garantía', reason: 'traje 0 de al menos 2' }]);
  assert.match(notices[0].text, /No pude leer bien la garantía \(traje 0 de al menos 2\); sigo con lo anterior\.\n• Tu lista de precios no tiene fecha/);
  const second = await refresh.check({ force: true });
  assert.equal(second.price, '', 'el recordatorio de precios no se repite antes de un mes');
  assert.equal(priceListNotice({ vigente_desde: '2026-01-01' }, Date.parse('2026-12-07')), 'Tu lista de precios tiene 340 días: ¿hay una más nueva?');
  assert.equal(priceListNotice({ vigente_desde: '2026-11-01' }, Date.parse('2026-12-07')), '');
  assert.ok(pushText({ changed: [], problems: [], price: 'x'.repeat(400) }).body.length <= 230);
  assert.match(whatsappText({ changed: [], problems: [], price: 'Hola' }), /^Tu Coach de TEC: revisé la página oficial de Royal Prestige\.\n• Hola$/);
});

test('el Coach cambia a la versión nueva de la página sin reiniciar', () => {
  const original = COACH_KNOWLEDGE_VERSION;
  const garantia = structuredClone(currentCoachSourceDocument('royalprestige_garantia_site.json'));
  const blender = garantia.secciones.find(section => /power blender max/i.test(section.titulo));
  blender.contenido = 'Prueba: el motor tiene garantía de 99 años.';
  const result = applyLiveCoachSources({ 'royalprestige_garantia_site.json': garantia, 'otro.json': {} });
  assert.deepEqual(result.applied, ['royalprestige_garantia_site.json']);
  assert.notEqual(result.version, original);
  const found = searchCoachKnowledge('garantía de la power blender max');
  assert.ok(found.records.some(record => /99 años/.test(record.text)));
  // Se regresa a la versión del proyecto para no afectar otras pruebas.
  applyLiveCoachSources({ 'royalprestige_garantia_site.json': currentCoachSourceDocument('royalprestige_garantia_site.json') });
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /args\.slot === 'saber' \? coachKnowledgeRefresh\.pushMessage\(\)/);
  assert.match(server, /filter\(item => !\/test site sync\/i\.test/);
});
