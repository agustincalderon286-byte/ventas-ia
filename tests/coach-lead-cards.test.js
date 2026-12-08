// Tarjetas de clientes en el chat: la ficha con llamar y micrófono; nada se guarda sin «Confirmar» y con comprobante.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { leadLookupName, cardFromRecord, checkProposal, updatesFromChanges, localToDate, createLeadCards, leadCardsReply, leadTurn, spokenProposal } from '../src/coach-lead-cards.js';
import { approvalEntry } from '../src/coach-desk.js';
import { makeReceipt } from '../src/coach-receipts.js';

test('reconoce cuándo el vendedor pide la información de un cliente y saca el nombre', () => {
  const cases = {
    'Dame la info de Luz Pérez': 'luz perez',
    '¿Cuál es el teléfono de Juan García?': 'juan garcia',
    'búscame a doña Rosa Martínez por favor': 'rosa martinez',
    'Pásame la ficha de la señora Ana López': 'ana lopez',
    'datos del cliente Pedro Ruiz': 'pedro ruiz'
  };
  for (const [text, name] of Object.entries(cases)) assert.equal(leadLookupName(text), name, text);
  for (const text of ['¿Qué tengo mañana?', 'Dame la info de mis citas de hoy', 'El cliente dice que está caro', '¿Quién es Adrián Olmedo?', 'dame los datos de mis leads'])
    assert.equal(leadLookupName(text), '', text);
});

test('la tarjeta trae nombre, dirección, teléfono para llamar, notas, estado y siguiente paso', () => {
  const card = cardFromRecord({ _id: 'a'.repeat(24), leadName: 'Luz Pérez', phone: '(773) 555-0101', address: '2059 Desplaines St', city: 'Blue Island', zipCode: '60406',
    lastNote: 'Quiere el extractor', status: 'seguimiento', nextAction: 'llamar', nextActionAt: '2026-12-10T23:00:00Z', sourceType: 'programa_4_en_14' },
  { statusLabel: s => s === 'seguimiento' ? 'Seguimiento' : s, lastActivity: 'Estado CRM: Seguimiento.' });
  assert.equal(card.phone, '+17735550101');
  assert.equal(card.address, '2059 Desplaines St, Blue Island, 60406');
  assert.equal(card.statusLabel, 'Seguimiento');
  assert.equal(card.source, '4 en 14');
  assert.equal(card.lastEvent, 'Estado CRM: Seguimiento.');
});

test('lo que propone el Coach no inventa montos ni fechas, y pregunta lo que falta', () => {
  const now = Date.parse('2026-12-07T18:00:00Z');
  const ok = checkProposal({ resultado: 'venta', monto: 1899, nota: 'Quiere el extractor, su tel 773-555-0101', siguiente: 'llamar', cuando_texto: 'el jueves después de las 5', cuando: '2026-12-10T17:00', dudas: '' },
    'Salí con venta de 1,899 y que le llame el jueves después de las 5', { now });
  assert.equal(ok.monto, 1899);
  assert.equal(ok.cuando, '2026-12-10T23:00:00.000Z', 'las 5 pm de Chicago');
  assert.doesNotMatch(ok.nota, /773/);
  assert.deepEqual(ok.dudas, []);
  const invented = checkProposal({ resultado: 'venta', monto: 2500, nota: '', siguiente: '', cuando_texto: '', cuando: '2027-09-01T10:00', dudas: '' }, 'Sí compró', { now });
  assert.equal(invented.monto, 0);
  assert.equal(invented.cuando, '');
  assert.ok(invented.dudas.some(d => /monto|cuánto/.test(d)));
  assert.equal(localToDate('2026-07-04T12:00', 'America/Chicago').toISOString(), '2026-07-04T17:00:00.000Z', 'horario de verano');
});

test('los cambios confirmados se convierten en los campos de la ficha', () => {
  const now = Date.parse('2026-12-07T18:00:00Z');
  assert.deepEqual(updatesFromChanges({ resultado: 'venta', monto: 1899, nota: 'Quiere el extractor', siguiente: 'llamar', cuando: '2026-12-10T23:00:00.000Z', cuandoTexto: 'el jueves después de las 5' }, now),
    { status: 'venta', saleAmount: 1899, lastNote: 'Quiere el extractor Siguiente: el jueves después de las 5.', nextAction: 'llamar', nextActionAt: '2026-12-10T23:00:00.000Z' });
  assert.deepEqual(updatesFromChanges({ resultado: 'sin_cambio', nota: '' }, now), {});
  assert.deepEqual(updatesFromChanges({ resultado: 'inventado', siguiente: 'whatsapp' }, now), {}, 'nada fuera de lo permitido');
});

function fakeModels(doc) {
  const records = { find: () => ({ sort: () => ({ limit: () => ({ lean: async () => [doc] }) }) }), findOne: () => ({ lean: async () => doc }) };
  const activities = { findOne: () => ({ sort: () => ({ select: () => ({ lean: async () => ({ body: 'Nota: llamó ayer' }) }) }) }) };
  return { records, activities };
}

test('solo guarda con «Confirmar»: con prueba da comprobante y queda en «Lo que aprobaste»; sin prueba lo dice', async () => {
  const doc = { _id: 'b'.repeat(24), leadName: 'Luz Pérez', phone: '7735550101', status: 'cita_agendada', crmRecordId: 'crm1' };
  const recorded = [];
  let saved = null;
  const cards = createLeadCards({ ...fakeModels(doc), viewerQuery: async (user, extra) => ({ owner: user.id, ...extra }), statusLabel: s => s,
    save: async (user, id, body) => { saved = body; return { recordDoc: doc, activityDoc: { _id: 'act123' } }; },
    propose: async () => ({ resultado: 'venta', monto: 1899, nota: 'Quiere el extractor', siguiente: 'llamar', cuando_texto: 'el jueves', cuando: '', dudas: '' }),
    desk: { activity: { record: async (owner, entry) => { recorded.push([owner, entry]); } } }, now: () => Date.parse('2026-12-07T18:00:00Z') });
  const user = { id: 'u1' };
  const proposal = await cards.proposal(user, doc._id, 'Salió con venta de 1899, quiere el extractor');
  assert.equal(proposal.propuesta.resultado, 'venta');
  assert.equal(saved, null, 'proponer no guarda nada');
  const done = await cards.confirm(user, 'u1', doc._id, { ...proposal.propuesta });
  assert.equal(done.saved, true);
  assert.match(done.comprobante, /^Comprobante TEC-[0-9A-F]{6} · Ficha actualizada · Luz Pérez · Ficha de TEC/);
  assert.equal(saved.status, 'venta');
  assert.equal(recorded[0][1].status, 'hecho');
  const noProof = createLeadCards({ ...fakeModels(doc), viewerQuery: async () => ({}), statusLabel: s => s, save: async () => ({ recordDoc: doc, activityDoc: null }),
    propose: async () => null, desk: { activity: { record: async (owner, entry) => recorded.push([owner, entry]) } } });
  const unsure = await noProof.confirm(user, 'u1', doc._id, { resultado: 'seguimiento' });
  assert.equal(unsure.saved, false);
  assert.match(unsure.mensaje, /no pude comprobar/);
  assert.equal(recorded.at(-1)[1].status, 'pendiente');
  assert.equal((await noProof.proposal(user, doc._id, 'algo pasó')).status, 502, 'si no entiende el audio, lo dice');
});

test('la respuesta del chat trae las tarjetas, o dice que no encontró al cliente', () => {
  const one = leadCardsReply('luz perez', [{ id: 'c'.repeat(24), name: 'Luz Pérez', phone: '+17735550101', statusLabel: 'Seguimiento' }], 'America/Chicago', 1000);
  assert.equal(one.coachMailAgent, true);
  assert.equal(one.coachLeadAgent, true);
  assert.equal(one.coachHelpActions[0].type, 'leadCard');
  // En la llamada no hay pantalla: el Coach dice quién es, la terminación del teléfono y el estado.
  assert.match(one.respuesta, /Encontré a Luz Pérez: teléfono terminación 0101, estado Seguimiento\./);
  assert.deepEqual(one.coachLeadActive, { id: 'c'.repeat(24), name: 'Luz Pérez', at: 1000 });
  assert.match(leadCardsReply('xyz', []).respuesta, /No encontré a «xyz»/);
});

function voiceCards() {
  const calls = { proposal: [], confirm: [] };
  const card = { id: 'd'.repeat(24), name: 'Luz Pérez' };
  return { calls, card, cards: {
    proposal: async (user, id, text) => { calls.proposal.push([id, text]); return { card, propuesta: { resultado: 'venta', resultadoLabel: 'Venta', monto: 1899, nota: 'Quiere el extractor', siguiente: 'llamar', cuando: '', cuandoTexto: 'el jueves', dudas: [] } }; },
    confirm: async (user, owner, id, changes, zone, via) => { calls.confirm.push([owner, id, changes, via]); return { saved: true, comprobante: 'Comprobante TEC-ABC123 · Ficha actualizada · Luz Pérez · Ficha de TEC', card }; }
  } };
}

test('por voz: con la ficha abierta propone lo que contó, lo lee y solo guarda con un «sí» claro', async () => {
  const now = Date.parse('2026-12-07T18:00:00Z');
  const { calls, card, cards } = voiceCards();
  const active = { id: card.id, name: card.name, at: now - 60000 };
  const proposed = await leadTurn({ cards, user: { id: 'u1' }, owner: 'u1', text: 'Salí con venta de 1,899 y quiere el extractor', body: { coachLeadActive: active }, now });
  assert.equal(calls.confirm.length, 0, 'proponer no guarda');
  assert.match(proposed.respuesta, /^Voy a guardar en la ficha de Luz Pérez: venta de \$1,899; nota: Quiere el extractor; siguiente paso: llamar el jueves\./);
  assert.match(proposed.respuesta, /¿Lo guardo\? Dime «sí»/);
  const pending = proposed.coachLeadPending;
  assert.equal(pending.id, card.id);
  // «Sí, pero…» no confirma: es una corrección y se vuelve a proponer.
  const corrected = await leadTurn({ cards, user: { id: 'u1' }, owner: 'u1', text: 'sí, pero fue de 1,500', body: { coachLeadActive: active, coachLeadPending: pending }, now });
  assert.equal(calls.confirm.length, 0);
  assert.match(calls.proposal.at(-1)[1], /Corrección: sí, pero fue de 1,500/);
  assert.ok(corrected.coachLeadPending);
  const saved = await leadTurn({ cards, user: { id: 'u1' }, owner: 'u1', text: 'Sí, guárdalo', body: { coachLeadActive: active, coachLeadPending: pending }, now });
  assert.deepEqual(calls.confirm[0].slice(0, 2), ['u1', card.id]);
  assert.equal(calls.confirm[0][3], 'voz', 'queda como confirmado por voz');
  assert.match(saved.respuesta, /^Listo, quedó guardado\. Comprobante TEC-ABC123/);
  assert.equal(saved.coachLeadPending, null);
  const no = await leadTurn({ cards, user: { id: 'u1' }, owner: 'u1', text: 'no', body: { coachLeadActive: active, coachLeadPending: pending }, now });
  assert.match(no.respuesta, /no guardé nada en la ficha de Luz Pérez/);
  assert.equal(calls.confirm.length, 1);
});

test('por voz: la propuesta vence, la ficha abierta también, y con dos cosas pendientes pregunta cuál', async () => {
  const now = Date.parse('2026-12-07T18:00:00Z');
  const { calls, card, cards } = voiceCards();
  const old = { id: card.id, cambios: { resultado: 'venta' }, at: now - 16 * 60000 };
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: 'sí', body: { coachLeadPending: old }, now }), null, 'pasados 15 minutos un «sí» ya no guarda');
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: 'Salí con venta', body: { coachLeadActive: { id: card.id, name: card.name, at: now - 31 * 60000 } }, now }), null);
  const fresh = { id: card.id, cambios: { resultado: 'venta' }, at: now - 60000 };
  const both = await leadTurn({ cards, user: {}, owner: 'u1', text: 'sí', body: { coachLeadPending: fresh, coachPlanPending: 'e'.repeat(24) }, now });
  assert.match(both.respuesta, /Tengo dos cosas por confirmar/);
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: 'confirma la cita', body: { coachLeadPending: fresh, coachPlanPending: 'e'.repeat(24) }, now }), null, 'la cita la confirma el plan');
  await leadTurn({ cards, user: {}, owner: 'u1', text: 'guarda la ficha', body: { coachLeadPending: fresh, coachPlanPending: 'e'.repeat(24) }, now });
  assert.equal(calls.confirm.length, 1);
  // Mientras el Coach espera otra respuesta, o si es una pregunta, no toca la ficha.
  const active = { id: card.id, name: card.name, at: now };
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: 'quedó en llamarle', body: { coachLeadActive: active, coachQuestionFocus: 'plan' }, now }), null);
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: '¿cuánto cuesta la demo?', body: { coachLeadActive: active }, now }), null);
  assert.equal(await leadTurn({ cards, user: {}, owner: 'u1', text: 'gracias coach', body: { coachLeadActive: active }, now }), null);
});

test('lo confirmado por voz queda anotado así en «Lo que aprobaste»', () => {
  const receipt = makeReceipt({ kind: 'crm', contact: 'Luz Pérez', proof: 'act123', where: 'Ficha de TEC', at: Date.parse('2026-12-07T18:00:00Z') });
  const button = approvalEntry({ kind: 'crm', status: 'saved', receipt });
  const voice = approvalEntry({ kind: 'crm', status: 'saved', receipt, via: 'voz' });
  assert.equal(voice.status, 'hecho');
  assert.doesNotMatch(button.summary, /por voz/);
  assert.match(voice.summary, / · Confirmado por voz$/);
  assert.equal(spokenProposal({ name: 'Ana' }, { resultado: 'sin_cambio' }), '', 'sin nada que guardar no propone');
});

test('está conectado: rutas, chat (vista previa), guardado igual que el CRM, tarjeta en la app y caché', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /async function actualizarCoachCrmRegistro\(user, recordId, body = \{\}\)/);
  assert.match(server, /const result = await actualizarCoachCrmRegistro\(auth\.user, recordId, req\.body \|\| \{\}\);/);
  assert.match(server, /save: actualizarCoachCrmRegistro, desk: coachDesk/);
  assert.match(server, /registerLeadCards\(app, \{ cards: coachLeadCards, requireActive: requireCoachActivo, allowed: user => coachPreviewAllowed\(user\?\.email\)/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /if \(preview && [^\n]*deskDependencies\.leadCards\?\.lookup\)/);
  assert.match(connections, /deskDependencies\.leadCards\.turn\(args\.auth\?\.user, args\.text, body\)/);
  assert.match(server, /turn: \(user, texto, body\) => leadTurn\(\{ cards: coachLeadCards, user, owner: String\(user\?\._id \|\| ""\)/);
  const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  assert.match(app, /action\?\.type === "leadCard" && globalThis\.window\?\.TecLeadCard/);
  assert.match(app, /if \(lead\.pending\) body\.coachLeadPending = lead\.pending;/);
  assert.match(app, /data\?\.coachLeadAgent === true/);
  assert.match(app, /window\.TecLeadCard\?\.init\(\{ accountId: me\.user\.id, request: apiRequest \}\)/);
  const html = fs.readFileSync(new URL('../private/coach-app.html', import.meta.url), 'utf8');
  const sw = fs.readFileSync(new URL('../public/coach/sw.js', import.meta.url), 'utf8');
  for (const file of ['coach-lead-card.js', 'coach-lead-card.css']) { assert.ok(html.includes('/coach/' + file + '?v='), file); assert.ok(sw.includes('/coach/' + file + '?v='), file); }
  const client = fs.readFileSync(new URL('../public/coach/coach-lead-card.js', import.meta.url), 'utf8');
  assert.match(client, /"Confirmar y guardar"/);
  assert.match(client, /\/api\/coach\/voice\/transcribe/);
  assert.match(client, /href = "tel:" \+ current\.phone/);
});
