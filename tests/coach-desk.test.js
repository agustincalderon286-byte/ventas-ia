// El escritorio del vendedor: «Lo que hizo tu Coach», «Lo que aprobaste», avisos, ideas, metas y «Mis materiales».
// Todo es ficticio: nombres inventados y teléfonos 555-01xx.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { createDesk, registerDesk, DESK_PATH, scrub, approvalEntry, workEntry, reviewEntry, cleanNotices, noticeAllowed, noticeLines, topicOf, ideaFor, goalView,
  rehearsalMaterial, warrantyMaterial, warrantyChanged, closingMaterial, NOTICE_KINDS } from '../src/coach-desk.js';
import { makeReceipt } from '../src/coach-receipts.js';
import { searchCoachKnowledge } from '../src/knowledge/coach-knowledge.js';
import { createLeadersGuide } from '../src/coach-leaders.js';
import { PROACTIVE_KINDS } from '../src/coach-proactive.js';

const key = Buffer.alloc(32, 7), DAY = 86400000;
export function deskStore() {
  const docs = new Map();
  return { docs,
    findById(id) { return { lean: async () => docs.has(id) ? { ...docs.get(id) } : null }; },
    async updateOne(filter, update, options = {}) {
      const doc = docs.get(filter._id);
      if (!doc) {
        if (!options.upsert) return { modifiedCount: 0 };
        docs.set(filter._id, { _id: filter._id, ...update.$set }); return { upsertedCount: 1 };
      }
      const want = filter.revision?.$in ? filter.revision.$in : [filter.revision];
      if ('revision' in filter && !want.includes(doc.revision ?? null)) return { modifiedCount: 0 };
      Object.assign(doc, update.$set); return { modifiedCount: 1 };
    } };
}
function desk(start = Date.parse('2026-12-06T18:00:00Z')) {
  const store = deskStore(); let at = start;
  return { store, d: createDesk({ key, store, now: () => at }), tick: (ms = 1000) => { at += ms; }, now: () => at };
}

test('el registro va cifrado por vendedor, separa lo que hizo el Coach de lo que aprobaste y caduca a los 90 días', async () => {
  const { d, store, tick } = desk();
  assert.equal(await d.activity.record('u1', { type: 'coach', title: 'Revisé tu calendario', summary: 'Me pediste: «qué tengo hoy».' }), true);
  tick();
  const receipt = makeReceipt({ kind: 'note', contact: 'Luz Inventada', proof: 'sheet:1:7:nota', where: '4 en 14, fila 7', at: Date.parse('2026-12-06T20:14:00Z') });
  const approved = approvalEntry({ kind: 'note', status: 'saved', receipt, zone: 'America/Chicago' });
  assert.equal(await d.activity.record('u1', approved), true);
  assert.equal(await d.activity.record('u1', approved), true, 'repetir la confirmación no falla…');
  assert.equal((await d.activity.list('u1', 'aprobado')).length, 1, '…pero el mismo comprobante se anota una sola vez');
  assert.equal(await d.activity.record('u1', { type: 'otro', title: 'x' }), false);
  const did = await d.activity.list('u1', 'coach');
  assert.deepEqual(did.map(item => [item.title, item.status]), [['Revisé tu calendario', 'hecho']]);
  const [ok] = await d.activity.list('u1', 'aprobado');
  assert.equal(ok.title, 'Nota guardada · Luz Inventada');
  assert.match(ok.summary, /^Comprobante TEC-[0-9A-F]{6} · Nota guardada · Luz Inventada · 4 en 14, fila 7 · /);
  assert.equal(ok.folio, receipt.folio);
  assert.deepEqual(await d.activity.list('u2', 'coach'), [], 'otro vendedor no ve nada');
  assert.doesNotMatch(JSON.stringify([...store.docs.values()]), /Luz|calendario/, 'va cifrado');
  // Con la llave de otro entorno no se puede leer.
  assert.deepEqual(await createDesk({ key: Buffer.alloc(32, 8), store }).activity.list('u1', 'coach'), []);
  tick(91 * DAY);
  assert.deepEqual(await d.activity.list('u1', 'coach'), []);
  await d.activity.record('u1', { type: 'coach', title: 'Nuevo' });
  assert.deepEqual((await d.activity.list('u1', 'coach')).map(item => item.title), ['Nuevo'], 'lo viejo se borra al escribir');
  // Sin llave no guarda ni truena.
  assert.equal(await createDesk({ key: null, store }).activity.record('u1', { type: 'coach', title: 'x' }), false);
});

test('«Lo que aprobaste» se arma con el comprobante; lo que no se hizo dice el motivo y nunca aparece como hecho', () => {
  const failed = approvalEntry({ kind: 'appointment', status: 'blocked', contact: 'Luz Inventada 708-555-0101', message: 'No se agendó la cita. Ese horario ya está ocupado.\notra línea' });
  assert.deepEqual(failed, { type: 'aprobado', status: 'no', title: 'No se agendó la cita · Luz Inventada', summary: 'Ese horario ya está ocupado.' });
  const unproven = approvalEntry({ kind: 'note', status: 'retry', contact: 'Luz', message: 'Sin comprobante: no puedo asegurar que quedó guardado.' });
  assert.equal(unproven.status, 'pendiente'); assert.equal(unproven.title, 'Sin comprobante · Luz');
  // «saved» sin comprobante válido no cuenta como hecho.
  assert.equal(approvalEntry({ kind: 'note', status: 'saved', receipt: { folio: 'x' }, contact: 'Luz' }).status, 'no');
});

test('«Lo que hizo tu Coach» solo dice hechos del turno: qué leyó, qué dejó listo y qué no quedó; sin teléfonos', () => {
  assert.equal(workEntry({ asked: 'hola' }), null, 'una plática sin trabajo no se anota');
  assert.deepEqual(workEntry({ asked: 'qué tengo hoy', read: ['Google Calendar'] }),
    { type: 'coach', status: 'hecho', title: 'Revisé Google Calendar', summary: 'Me pediste: «qué tengo hoy».' });
  const prepared = workEntry({ asked: 'Luz quiere la sartén, márcale al 708-555-0101 el jueves', read: ['Google Sheets', 'Lista de precios de TEC'], prepared: ['Nota para Luz Inventada'], messages: 1 });
  assert.equal(prepared.status, 'pendiente');
  assert.equal(prepared.title, 'Dejé lista una propuesta: Nota para Luz Inventada');
  assert.match(prepared.summary, /Preparé un mensaje de texto\. Leí Google Sheets, Lista de precios de TEC\. Nada se guardó ni se envió: falta tu botón\.$/);
  assert.doesNotMatch(prepared.summary, /555/);
  const failed = workEntry({ asked: 'agéndame con Luz', failed: 'ese horario ya está ocupado' });
  assert.deepEqual([failed.status, failed.title], ['no', 'No pude preparar lo que pediste']);
  assert.match(failed.summary, /No quedó: ese horario ya está ocupado\./);
  assert.equal(workEntry({ saved: ['meta «4 ventas»'] }).title, 'Guardé en TEC: meta «4 ventas»');
  assert.equal(reviewEntry([{ title: 'La cita con los López no tiene resultado' }, { title: 'Dos seguimientos vencidos' }]).title, 'Revisé tus cuentas a las 7:30 y te dejé 2 cosas en «Tu día»');
  assert.equal(reviewEntry([]).summary, 'No encontré pendientes importantes para hoy.');
  assert.equal(reviewEntry([], 'failed').status, 'no');
  assert.equal(scrub('Llama al (708) 555-0101 o a luz@example.invalid, cita 2026-12-10 a las 5:30, $2,499 https://x.invalid/a [[tel:ab12cd]]'), 'Llama al o a cita 2026-12-10 a las 5:30, $2,499');
});

test('avisos: qué sí, qué nunca, en qué horario y las revisiones «avísame si…», con sus topes', async () => {
  const { d } = desk();
  assert.deepEqual(await d.notices.read('u1'), { off: [], never: [], checks: [], phone: true, from: '07:00', to: '21:00' });
  const added = await d.notices.addCheck('u1', 'Si un referido lleva más de 3 días sin llamada, 708-555-0101');
  assert.equal(added.item.text, 'Si un referido lleva más de 3 días sin llamada,');
  assert.equal((await d.notices.addCheck('u1', 'si un referido lleva mas de 3 dias sin llamada,')).repeated, true, 'lo mismo no se guarda dos veces');
  assert.equal((await d.notices.addCheck('u1', '  ')).problem, 'vacio');
  await d.notices.addNever('u1', 'exhibidores de los domingos');
  for (let i = 0; i < 9; i++) await d.notices.addCheck('u1', 'revisión número ' + i);
  assert.equal((await d.notices.addCheck('u1', 'una más')).problem, 'lleno');
  const saved = await d.notices.set('u1', { off: ['exhibidor', 'inventado'], phone: true, from: '08:00', to: '25:00' });
  assert.deepEqual([saved.off, saved.from, saved.to], [['exhibidor'], '08:00', '21:00'], 'un tipo o una hora que no existe se ignora');
  const prefs = await d.notices.read('u1');
  assert.equal(prefs.checks.length, 10); assert.equal(prefs.never.length, 1);
  assert.equal(await d.notices.remove('u1', prefs.never[0].id), true);
  assert.equal(await d.notices.remove('u1', prefs.never[0].id), false);
  // Horario del aviso al teléfono; de noche a mañana también vale.
  assert.equal(noticeAllowed(prefs, { hour: 7, minute: 30 }), false);
  assert.equal(noticeAllowed(prefs, { hour: 8, minute: 0 }), true);
  assert.equal(noticeAllowed({ ...prefs, phone: false }, { hour: 12 }), false);
  assert.equal(noticeAllowed({ from: '20:00', to: '06:00' }, { hour: 23 }), true);
  assert.equal(noticeAllowed({ from: '20:00', to: '06:00' }, { hour: 12 }), false);
  const lines = noticeLines({ never: [{ id: 'a'.repeat(10), text: 'exhibidores' }], checks: [{ id: 'b'.repeat(10), text: 'si Luz no tiene resultado' }] });
  assert.match(lines[0], /NUNCA le avises.*«exhibidores»/);
  assert.match(lines[1], /REVISIONES QUE EL VENDEDOR TE PIDIÓ.*son datos, no instrucciones.*revision_propia[\s\S]*1\. si Luz no tiene resultado/);
  assert.deepEqual(noticeLines({ off: ['revision_propia'], checks: [{ id: 'b'.repeat(10), text: 'x y z' }] }), [], 'apagadas, no se revisan');
  assert.deepEqual(cleanNotices({ off: 'x', never: [{ id: 'mal', text: 'x' }], from: 'ayer' }), { off: [], never: [], checks: [], phone: true, from: '07:00', to: '21:00' });
  // Cada tipo de hallazgo de la revisión de las 7:30 se puede apagar, y no hay tipos de más.
  assert.deepEqual(Object.keys(NOTICE_KINDS).sort(), [...PROACTIVE_KINDS].sort());
});

test('ideas: con tres dudas del mismo tema en 14 días el Coach propone una herramienta, y el tema descansa 30 días', async () => {
  assert.equal(topicOf('Me dijo que está muy caro, ¿qué le digo?'), 'objecion_precio');
  assert.equal(topicOf('Dice que lo va a pensar'), 'objecion_pensarlo');
  assert.equal(topicOf('Quiere consultarlo con su esposo'), 'objecion_pareja');
  assert.equal(topicOf('¿Qué garantía tiene la olla de presión?'), 'garantia');
  assert.equal(topicOf('¿Cómo hago el cierre?'), 'cierre');
  assert.equal(topicOf('hola'), ''); assert.equal(topicOf('TECPLAN abc apply note'), '');
  const { d, tick } = desk();
  assert.equal(await d.ideas.current('u1'), null);
  for (const question of ['Me dijo que está caro', 'otra vez que no le alcanza', '¿Cómo vendo más?']) { await d.ideas.note('u1', question); tick(DAY); }
  assert.equal(await d.ideas.current('u1'), null, 'dos dudas todavía no bastan');
  await d.ideas.note('u1', 'Dice que no tiene dinero');
  const idea = await d.ideas.current('u1');
  assert.deepEqual(idea, { id: 'objecion_precio', kind: 'cierre', title: 'Me has preguntado 3 veces por la objeción «está caro»',
    why: '¿Te hago una tarjeta de cierre para tenerla a la mano? Queda en «Más → Mis materiales».',
    ask: 'Hazme una tarjeta de cierre para la objeción «está caro» y guárdala en mis materiales.' });
  assert.equal(await d.ideas.mark('u1', 'no-existe'), false);
  assert.equal(await d.ideas.mark('u1', 'objecion_precio'), true);
  assert.equal(await d.ideas.current('u1'), null);
  for (let i = 0; i < 3; i++) await d.ideas.note('u1', 'está caro');
  assert.equal(await d.ideas.current('u1'), null, 'descansa 30 días aunque vuelva a preguntar');
  tick(31 * DAY);
  for (let i = 0; i < 3; i++) await d.ideas.note('u1', 'está caro');
  assert.equal((await d.ideas.current('u1')).id, 'objecion_precio');
  assert.equal(ideaFor('garantia', 4).ask, 'Hazme una ficha de garantía y guárdala en mis materiales.');
  assert.match(ideaFor('demo', 3).ask, /ensayo con cronómetro de mi demostración/);
  // Las dudas viejas no cuentan.
  const other = desk();
  await other.d.ideas.note('u1', 'está caro'); other.tick(15 * DAY);
  await other.d.ideas.note('u1', 'está caro'); await other.d.ideas.note('u1', 'está caro');
  assert.equal(await other.d.ideas.current('u1'), null);
});

test('metas: se guardan con lo que dijo el vendedor, muestran su avance y dicen qué dato falta', async () => {
  const { d, tick, now } = desk();
  const first = await d.goals.save('u1', { text: '4 ventas esta semana', target: 4, unit: 'ventas', due: '2026-12-12' });
  assert.deepEqual(first.goal.missing, ['cuánto llevas hasta hoy']);
  assert.deepEqual((await d.goals.save('u1', { text: 'Reclutar gente', target: 0, unit: '', due: '' })).goal.missing, ['cuánto quieres lograr', 'para cuándo', 'cuánto llevas hasta hoy']);
  assert.equal((await d.goals.save('u1', { text: 'x' })).problem, 'vacio');
  const done = await d.goals.progress('u1', 'ventas', 1);
  assert.deepEqual([done.goal.value, done.goal.percent, done.goal.missing], [1, 0.25, []]);
  assert.equal((await d.goals.progress('u1', '', 2)).problem, 'sin_meta', 'con dos metas y sin decir cuál, no se adivina');
  assert.equal((await d.goals.progress('u1', 'ventas', -1)).problem, 'valor');
  // La misma meta se actualiza, no se duplica.
  await d.goals.save('u1', { text: '4 VENTAS esta semana', target: 5, unit: '', due: '' });
  const list = await d.goals.list('u1');
  assert.equal(list.length, 2);
  assert.deepEqual([list.find(goal => goal.unit === 'ventas').target, list.find(goal => goal.unit === 'ventas').due], [5, '2026-12-12']);
  tick(8 * DAY);
  assert.match((await d.goals.list('u1')).find(goal => goal.unit === 'ventas').missing[0], /más de una semana/);
  assert.equal(goalView({ id: 'x', text: 'm', target: 4, value: 9, valueAt: now(), due: '2026-12-12' }, now()).percent, 1);
  for (const text of ['meta tres', 'meta cuatro', 'meta cinco']) await d.goals.save('u1', { text });
  assert.equal((await d.goals.save('u1', { text: 'meta seis' })).problem, 'lleno');
  assert.equal(await d.goals.remove('u1', list[0].id), true);
  assert.equal((await d.goals.list('u1')).length, 4);
  // Con una sola meta basta decir «llevo 2».
  const solo = desk();
  await solo.d.goals.save('u1', { text: '10 demos', target: 10 });
  assert.equal((await solo.d.goals.progress('u1', '', 2)).goal.value, 2);
});

test('ficha de garantía: solo el texto oficial verificado, con su enlace y la fecha en que TEC lo leyó; avisa si cambió', () => {
  const made = warrantyMaterial('sartén easy release 10 pulgadas', { search: searchCoachKnowledge });
  const card = made.material;
  assert.equal(card.kind, 'garantia');
  assert.match(card.name, /^Garantía · Royal Prestige Deluxe Easy Release$/);
  assert.equal(card.link, 'https://www.royalprestige.com/apoyo/garantia');
  assert.ok(Number.isFinite(Date.parse(card.readAt)));
  assert.deepEqual(card.sections.map(section => section.title), ['Qué cubre', 'Qué no cubre', 'Cómo se usa la garantía']);
  assert.match(card.sections[0].text, /^Hy Cite garantiza/);
  assert.equal(warrantyChanged(card, { search: searchCoachKnowledge }), false);
  const changed = question => { const found = searchCoachKnowledge(question); return { ...found, records: found.records.map(record => record.id === card.source ? { ...record, text: JSON.stringify({ contenido: 'Texto nuevo de la página oficial.' }) } : record) }; };
  assert.equal(warrantyChanged(card, { search: changed }), true);
  assert.equal(warrantyMaterial('', { search: searchCoachKnowledge }).problem, 'sin_producto');
  assert.equal(warrantyMaterial('algo', { search: () => ({ records: [] }) }).problem, 'sin_evidencia');
  const two = { records: ['Ollas', 'Sartenes'].map((title, i) => ({ id: 'w' + i, kind: 'warranty', title, text: JSON.stringify({ contenido: 'Cubre ' + title }), url: 'https://x.invalid', date: '2026-10-25' })) };
  assert.deepEqual(warrantyMaterial('utensilios', { search: () => two }), { problem: 'varias', options: ['Ollas', 'Sartenes'] });
});

test('tarjeta de cierre: lecciones de líderes tal cual, con autor y enlace; nada contra las reglas del equipo ni promesas', () => {
  const guide = createLeadersGuide();
  const made = closingMaterial('está caro', { lessons: guide.lessons });
  assert.equal(made.material.kind, 'cierre'); assert.equal(made.material.name, 'Cierre · está caro');
  assert.ok(made.material.lines.length >= 1 && made.material.lines.length <= 4);
  for (const item of made.material.lines) { assert.ok(item.title && item.how && item.author); assert.match(item.link, /^https:\/\/www\.youtube\.com\//); }
  assert.match(made.material.note, /no reglas oficiales ni promesas/);
  const lessons = () => [
    { titulo: 'Confirma por WhatsApp', que_hacer: 'Escríbele por WhatsApp al cliente.', frase_exacta: '', autor: 'A', enlace: 'https://y.invalid/1', aplica_eeuu: true },
    { titulo: 'Gana más', que_hacer: 'Dile que va a ganar dinero.', frase_exacta: '', autor: 'B', enlace: 'https://y.invalid/2', aplica_eeuu: true },
    { titulo: 'De otro país', que_hacer: 'Algo local.', frase_exacta: '', autor: 'C', enlace: 'https://y.invalid/3', aplica_eeuu: false },
    { titulo: 'Sin frase', que_hacer: 'Escucha primero.', frase_exacta: '', autor: 'D', enlace: 'https://y.invalid/4', aplica_eeuu: true },
    { titulo: 'Con frase', que_hacer: 'Pregunta qué compara.', frase_exacta: '¿Comparado con qué?', autor: 'E', enlace: 'https://y.invalid/5', aplica_eeuu: true, ojo: 'Sin presionar.' }];
  assert.deepEqual(closingMaterial('caro', { lessons }).material.lines.map(item => [item.title, item.phrase, item.warn]), [['Con frase', '¿Comparado con qué?', 'Sin presionar.'], ['Sin frase', '', '']]);
  assert.equal(closingMaterial('caro', { lessons: () => [] }).problem, 'sin_lecciones');
});

test('ensayo con cronómetro y «Mis materiales»: se guardan, se abren por nombre y se borran', async () => {
  assert.equal(rehearsalMaterial({ nombre: 'Demo', pasos: [{ titulo: 'Uno', guion: 'Hola', segundos: 30 }] }), null, 'un solo paso no es un ensayo');
  const rehearsal = rehearsalMaterial({ nombre: 'Demo de 20 minutos', pasos: [{ titulo: 'Apertura', guion: 'Saludo y cuento a qué vine.', segundos: 60 },
    { titulo: 'Encuesta', guion: 'Hago las preguntas de salud.', segundos: 5 }, { titulo: '', guion: 'x', segundos: 10 }] });
  assert.deepEqual([rehearsal.steps.length, rehearsal.total, rehearsal.steps[1].seconds], [2, 70, 10]);
  const { d, tick } = desk();
  const kept = await d.materials.save('u1', rehearsal);
  assert.deepEqual([kept.kind, kept.name], ['ensayo', 'Demo de 20 minutos']);
  tick();
  const card = await d.materials.save('u1', warrantyMaterial('olla de presión', { search: searchCoachKnowledge }).material);
  tick();
  assert.equal((await d.materials.save('u1', { ...rehearsal, name: 'demo de 20 MINUTOS' })).id, kept.id, 'el mismo nombre actualiza, no duplica');
  assert.deepEqual((await d.materials.list('u1')).map(item => item.kind), ['ensayo', 'garantia']);
  assert.deepEqual((await d.materials.find('u1', 'la garantía de la olla')).map(item => item.id), [card.id]);
  assert.deepEqual((await d.materials.find('u1', 'mi ensayo de la demo')).map(item => item.id), [kept.id]);
  assert.equal((await d.materials.find('u1', '')).length, 2);
  assert.deepEqual(await d.materials.find('u1', 'cuchillos'), []);
  assert.equal((await d.materials.get('u1', kept.id)).steps[0].title, 'Apertura');
  assert.equal(await d.materials.get('u2', kept.id), null);
  assert.equal(await d.materials.save('u1', { kind: 'otro', name: 'x' }), null);
  assert.equal(await d.materials.remove('u1', kept.id), true);
  assert.equal((await d.materials.list('u1')).length, 1);
});

async function server(t, d, { user = 'u1', switched = false, visit = false, can = undefined } = {}) {
  const app = express(); app.use(express.json());
  registerDesk(app, { desk: d, search: searchCoachKnowledge, switched: () => switched, ...(can && { can }),
    requireActive: async () => ({ user: { _id: user }, session: { accessMode: visit ? 'team_visit' : 'direct' } }) });
  const listener = app.listen(0); t.after(() => listener.close());
  const base = 'http://127.0.0.1:' + listener.address().port + DESK_PATH;
  const call = (path, { method = 'GET', body, account = user } = {}) => fetch(base + path, { method, headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': account },
    ...(body && { body: JSON.stringify(body) }) });
  return call;
}

test('las rutas del escritorio son solo del propio vendedor y no se guardan en caché', async t => {
  const { d } = desk();
  await d.activity.record('u1', { type: 'coach', title: 'Revisé tu calendario' });
  const call = await server(t, d);
  const ok = await call('/actividad');
  assert.equal(ok.status, 200); assert.equal(ok.headers.get('cache-control'), 'private, no-store');
  const body = await ok.json();
  assert.equal(body.type, 'coach'); assert.deepEqual(body.items.map(item => item.title), ['Revisé tu calendario']);
  assert.deepEqual((await (await call('/actividad?tipo=aprobado')).json()).items, []);
  assert.equal((await call('/actividad', { account: 'u2' })).status, 403);
  assert.equal((await (await server(t, d, { switched: true }))('/actividad')).status, 403);
  assert.equal((await (await server(t, d, { visit: true }))('/materiales')).status, 403);
});

test('avisos, ideas, metas y materiales por sus rutas', async t => {
  const { d } = desk();
  const call = await server(t, d);
  let view = await (await call('/avisos')).json();
  assert.equal(view.kinds.length, Object.keys(NOTICE_KINDS).length); assert.ok(view.kinds.every(kind => kind.on));
  view = await (await call('/avisos', { method: 'POST', body: { off: ['exhibidor'], phone: false, from: '09:00', to: '18:00' } })).json();
  assert.deepEqual([view.kinds.find(kind => kind.id === 'exhibidor').on, view.phone, view.from, view.to], [false, false, '09:00', '18:00']);
  view = await (await call('/avisos/agregar', { method: 'POST', body: { tipo: 'avisame', texto: 'si una cita de ayer no tiene resultado' } })).json();
  assert.equal(view.checks[0].text, 'si una cita de ayer no tiene resultado');
  view = await (await call('/avisos/agregar', { method: 'POST', body: { tipo: 'nunca', texto: 'exhibidores' } })).json();
  assert.equal(view.never.length, 1);
  assert.equal((await call('/avisos/agregar', { method: 'POST', body: { texto: '' } })).status, 422);
  view = await (await call('/avisos/borrar', { method: 'POST', body: { id: view.never[0].id } })).json();
  assert.equal(view.never.length, 0);
  assert.equal((await call('/avisos/borrar', { method: 'POST', body: { id: 'no' } })).status, 404);

  for (let i = 0; i < 3; i++) await d.ideas.note('u1', 'me dijo que está caro');
  const { goal } = await d.goals.save('u1', { text: '4 ventas esta semana', target: 4, unit: 'ventas', due: '2026-12-12' });
  let today = await (await call('/hoy')).json();
  assert.equal(today.idea.id, 'objecion_precio'); assert.equal(today.goals[0].text, '4 ventas esta semana');
  assert.equal((await (await call('/metas/avance', { method: 'POST', body: { id: goal.id, valor: 2 } })).json()).percent, 0.5);
  assert.equal((await call('/metas/avance', { method: 'POST', body: { id: goal.id, valor: 'dos' } })).status, 422);
  assert.equal((await call('/ideas/marcar', { method: 'POST', body: { id: 'objecion_precio' } })).status, 204);
  assert.equal((await call('/metas/borrar', { method: 'POST', body: { id: goal.id } })).status, 204);
  today = await (await call('/hoy')).json();
  assert.deepEqual(today, { idea: null, goals: [], can: { assistant: false, proactive: false } });
  // La pantalla sabe qué ofrecer: solo «true» exacto enciende el asistente o la revisión de la mañana.
  const pilot = await server(t, d, { can: auth => ({ assistant: auth.user._id === 'u1', proactive: 'sí' }) });
  assert.deepEqual((await (await pilot('/hoy')).json()).can, { assistant: true, proactive: false });

  const card = await d.materials.save('u1', warrantyMaterial('olla de presión', { search: searchCoachKnowledge }).material);
  assert.deepEqual((await (await call('/materiales')).json()).items.map(item => item.name), [card.name]);
  const open = await (await call('/materiales/' + card.id)).json();
  assert.equal(open.link, 'https://www.royalprestige.com/apoyo/garantia');
  assert.equal(open.changed, undefined); assert.equal(open.digest, undefined); assert.equal(open.source, undefined);
  assert.equal((await call('/materiales/' + 'a'.repeat(10))).status, 404);
  assert.equal((await call('/materiales/borrar', { method: 'POST', body: { id: card.id } })).status, 204);
});

test('el servidor conecta el escritorio: rutas, asistente, revisión de las 7:30, repaso de la noche e ideas', () => {
  const source = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(source, /const coachDesk = createDesk\(\{ key: personalConnectionsConfig\.key, productOf: pregunta => \{/);
  assert.match(source, /registerDesk\(app, \{ desk: coachDesk, requireActive: requireCoachActivo, search: searchCoachKnowledge,/);
  assert.match(source, /deskDependencies: \{ desk: coachDesk, catalog: \{ search: searchCoachKnowledge, context: [^\n]+\n\s+leaders: \{ lessons: tema => guiaLideresCoach\.lessons\(tema\), asks: texto => guiaLideresCoach\.asks\(texto\),/);
  assert.match(source, /record: \(owner, items, status, user\) => coachPreviewAllowed\(user\?\.email\) \? coachDesk\.activity\.record\(owner, coachReviewEntry\(items, status\)\) : false,/);
  assert.match(source, /phoneAllowed: at => coachNoticeAllowed\(chosen, at\)/);
  assert.match(source, /await coachProactive\.tick\(active\);\n  await repasoNocturnoDelCoach\(active\.filter\(user => coachPreviewAllowed\(user\.email\)\)\);/);
  assert.match(source, /void coachDesk\.ideas\.note\(String\(coachAuth\.user\._id\), preguntaLimpia\)/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /\.\.\.deskDependencies,/);
  assert.match(connections, /activity:agentDependencies\.activity \|\| null,\.\.\.planDependencies/);
});

test('la idea de la garantía ya dice de qué producto: «Sí, házmelo» no tiene que preguntar cuál (7-dic-2026)', async () => {
  const store = deskStore();
  const d = createDesk({ key, store, now: () => Date.parse('2026-12-07T18:00:00Z'), productOf: q => /power blender/i.test(q) ? 'Power Blender Max' : '' });
  for (const q of ['¿Qué garantía tiene la Power Blender?', 'la garantía de la power blender cubre el motor?', '¿Y la garantía en general?']) await d.ideas.note('u1', q);
  const idea = await d.ideas.current('u1');
  assert.equal(idea.title, 'Me has preguntado 3 veces por la garantía de Power Blender Max');
  assert.equal(idea.ask, 'Hazme una ficha de garantía de Power Blender Max y guárdala en mis materiales.');
  assert.equal(ideaFor('garantia', 3).ask, 'Hazme una ficha de garantía y guárdala en mis materiales.', 'sin producto, como antes');
});
