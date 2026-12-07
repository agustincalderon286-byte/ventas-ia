// Bloques 3 a 5 en el asistente: cerrar la visita con una frase (precio verificado), «Antes de salir»,
// avisos y metas guardados en TEC, y «Mis materiales». Todo es ficticio: nombres inventados y teléfonos 555-01xx.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createCoachSheetTools } from '../src/coach-sheets-tools.js';
import { createAgentTools, agentTools } from '../src/coach-agent-tools.js';
import { createSellerAgent, sellerInstructions, catalogOnly, deskRequest, workingStatus } from '../src/coach-agent-seller.js';
import { AGENDA_HEADERS, TEC_SHEET_IDS } from '../src/coach-sheets-template.js';
import { createDesk } from '../src/coach-desk.js';
import { departureBrief, clockMinutes, clockLabel } from '../src/coach-departure.js';
import { draftProblems } from '../src/coach-draft-facts.js';
import { searchCoachKnowledge } from '../src/knowledge/coach-knowledge.js';
import { createLeadersGuide, practiceState } from '../src/coach-leaders.js';

const ZONE = 'America/Chicago', NOW = Date.parse('2026-11-24T21:30:00Z'), owner = 'o1';   // martes 24 nov, 3:30 p. m. en Chicago
const serial = iso => (Date.parse(iso + 'T00:00:00Z') - Date.UTC(1899, 11, 30)) / 86400000;
function store() {
  const docs = new Map();
  return { docs, findById: id => ({ lean: async () => docs.has(id) ? { ...docs.get(id) } : null }),
    async updateOne(filter, update, options = {}) {
      const doc = docs.get(filter._id);
      if (!doc) { if (!options.upsert) return { modifiedCount: 0 }; docs.set(filter._id, { _id: filter._id, ...update.$set }); return { upsertedCount: 1 }; }
      const want = filter.revision?.$in ? filter.revision.$in : [filter.revision];
      if ('revision' in filter && !want.includes(doc.revision ?? null)) return { modifiedCount: 0 };
      Object.assign(doc, update.$set); return { modifiedCount: 1 };
    } };
}
function tools({ rows = null, events = null, ficha = true, proactive = true, desk = createDesk({ key: Buffer.alloc(32, 5), store: store(), now: () => NOW }), turn = {} } = {}) {
  const agenda = [AGENDA_HEADERS, ...(rows || [
    [serial('2026-11-24'), 17 / 24, 'Vendedor de prueba', 'Telemarketer A', 'Laura Inventada', '312-555-0108', '707 Calle Ejemplo, Blue Island, IL', '4 en 14', 'Amiga de la anfitriona. Quiere ver la olla grande.', 'Pendiente', '', '', ''],
    [serial('2026-11-24'), 19 / 24, 'Vendedor de prueba', 'Telemarketer A', 'Marta Inventada', '312-555-0109', '', 'Boletas', '', '', '', '', '']])];
  const google = { tecTabs: async () => ({ agenda: { sheetId: TEC_SHEET_IDS.agenda, gridProperties: { rowCount: 2000 } }, summary: { sheetId: 4 } }),
    rangeValues: async () => structuredClone(agenda) };
  const real = createCoachSheetTools({ google });
  const sheetTools = { agenda: real.agenda, search: async () => ficha ? { total: 1, contacts: [{ fullName: 'Laura Inventada', host: 'Rosa', kind: 'referrals', sheetTitle: '4 en 14', row: 9,
    status: 'Interesada', result: 'Quiere la olla grande', followupDate: '2026-11-24', history: '20/11 pidió que la visiten el martes después de las 5', identityKey: 'id-laura', noCalls: false,
    rawPhone: '312-555-0108', address: '707 Calle Ejemplo, Blue Island, IL' }] } : { total: 0, contacts: [] } };
  const config = { pilot: ['a@example.invalid'], sheetsPilot: ['a@example.invalid'], calendarReady: true, sheetsReady: true };
  const calendar = { getConnection: async () => ({ grant: 'g', calendarId: 'c', mailbox: 'a@example.invalid', availabilityEnabled: true }),
    readAgenda: async () => events === 'fallo' ? { availabilityEnabled: true, events: { status: 'rejected' }, busy: { status: 'rejected' } }
      : { availabilityEnabled: true, events: { status: 'fulfilled', value: events || [] }, busy: { status: 'fulfilled', value: [] } } };
  const actor = { owner, session: 's1', email: 'a@example.invalid', name: 'Agustín', zone: ZONE, current: async () => true, now: () => NOW };
  const execute = createAgentTools({ config, calendar, store: { findById: () => ({ lean: async () => null }) },
    sheets: { access: async () => ({ token: 't', grant: 'g1', spreadsheetId: 'hoja-tec-123456', ticketsSheetId: 2, referralsSheetId: 1 }), current: async () => true },
    sheetTools, channels: { findAppointments: async () => ({ matches: [] }) }, desk, catalog: { search: searchCoachKnowledge }, leaders: { lessons: createLeadersGuide().lessons },
    proactiveOn: () => proactive })(actor, {}, turn);
  return { execute, desk, turn };
}

test('antes de salir: elige la próxima cita de hoy y avisa de lo que cambió o no coincide, sin adivinar', () => {
  assert.equal(clockMinutes('2026-11-24 17:05'), 1025); assert.equal(clockMinutes('sin hora'), null);
  assert.equal(clockLabel(1020), '5:00 p. m.'); assert.equal(clockLabel(9 * 60 + 5), '9:05 a. m.'); assert.equal(clockLabel(0), '12:00 a. m.');
  const laura = { cliente: 'Laura Inventada', hora: '17:00', resultado: 'Pendiente', direccion: '[[dir:aaaaaa]]', telefono: '[[tel:bbbbbb]]', enCalendario: 'sí' };
  const marta = { cliente: 'Marta Inventada', hora: '19:00', resultado: 'sin resultado', direccion: 'sin dirección', telefono: 'sin teléfono', enCalendario: 'no' };
  const same = [{ titulo: 'Demo · Laura Inventada', inicio: '2026-11-24 17:00', fin: '2026-11-24 18:00' }];
  // Todo coincide: sin avisos, salvo que después hay otra cita.
  assert.deepEqual(departureBrief({ citas: [marta, laura], eventos: same, nowMinutes: 15 * 60 + 30 }), { cita: laura, avisos: ['Después tienes otra cita a las 7:00 p. m. con Marta Inventada.'] });
  // La hora del calendario cambió.
  const moved = departureBrief({ citas: [laura], eventos: [{ ...same[0], inicio: '2026-11-24 18:00' }], nowMinutes: 15 * 60 });
  assert.deepEqual(moved.avisos, ['No coincide la hora: en la Agenda es a las 5:00 p. m. y en tu calendario a las 6:00 p. m.. Que tu telemarketing te confirme cuál es la correcta.']);
  // Por nombre, con datos que faltan y sin estar en el calendario.
  const second = departureBrief({ citas: [laura, marta], eventos: same, cliente: 'marta', nowMinutes: 15 * 60 });
  assert.equal(second.cita, marta);
  assert.deepEqual(second.avisos, ['La Agenda no tiene la dirección. Pídesela a tu telemarketing antes de salir.', 'La Agenda no tiene el teléfono del cliente.',
    'Esta cita no está en tu calendario «Seguimientos TEC». Si quieres, te la preparo para que la confirmes con tu botón.']);
  // Cancelada en la Agenda, ya pasó, invitación rechazada y otra cosa encimada.
  const hard = departureBrief({ citas: [{ ...laura, resultado: 'Canceló' }], cliente: 'Laura', nowMinutes: 18 * 60,
    eventos: [{ ...same[0], invitacion: 'rechazada' }, { titulo: 'Junta de oficina', inicio: '2026-11-24 17:30', fin: '2026-11-24 18:30' }] });
  assert.deepEqual(hard.avisos, ['En la Agenda esta cita ya tiene resultado: «Canceló». Pregúntale a tu telemarketing antes de salir.', 'La hora de la cita ya pasó: era a las 5:00 p. m..',
    'En tu calendario la invitación de esta cita aparece rechazada.', 'A esa hora también tienes en tu calendario «Junta de oficina» a las 5:30 p. m..']);
  // Sin calendario legible se usa lo que dijo la Agenda; la cita cancelada no se propone sola.
  assert.deepEqual(departureBrief({ citas: [marta], eventos: null, nowMinutes: 0 }).avisos.at(-1), 'Esta cita no está en tu calendario «Seguimientos TEC». Si quieres, te la preparo para que la confirmes con tu botón.');
  assert.deepEqual(departureBrief({ citas: [{ ...laura, resultado: 'Canceló' }], nowMinutes: 0 }), { cita: null, motivo: 'todas_con_resultado' });
  assert.deepEqual(departureBrief({ citas: [], nowMinutes: 0 }), { cita: null, motivo: 'sin_citas' });
  assert.deepEqual(departureBrief({ citas: [laura], cliente: 'Pedro', nowMinutes: 0 }), { cita: null, motivo: 'sin_coincidencia', citasDeHoy: [{ cliente: 'Laura Inventada', hora: '17:00' }] });
  // Si la de las 5 ya pasó hace más de una hora, la próxima es la de las 7.
  assert.equal(departureBrief({ citas: [laura, marta], eventos: null, nowMinutes: 18 * 60 + 30 }).cita, marta);
});

test('la herramienta «antes de salir» junta la cita, la dirección con marcador, el último compromiso y los avisos', async () => {
  const { execute } = tools({ events: [{ title: 'Demo · Laura Inventada', start: '2026-11-25T00:00:00Z', end: '2026-11-25T01:00:00Z' }] });
  const brief = await execute('antes_de_salir', { cliente: '' });
  assert.equal(brief.estado, 'ok'); assert.equal(brief.hoy, '2026-11-24'); assert.equal(brief.horaActual, '15:30');
  assert.deepEqual([brief.cita.cliente, brief.cita.hora, brief.cita.telemarketer], ['Laura Inventada', '17:00', 'Telemarketer A']);
  assert.match(brief.cita.direccion, /^\[\[dir:[a-f0-9]{6}\]\]$/); assert.match(brief.cita.telefono, /^\[\[tel:[a-f0-9]{6}\]\]$/);
  assert.equal(brief.cita.ref, undefined);
  assert.doesNotMatch(JSON.stringify(brief), /555-0108|Calle Ejemplo/, 'el teléfono y la dirección reales no llegan al modelo');
  assert.deepEqual(brief.ultimoCompromiso, { estadoFicha: 'Interesada', resultado: 'Quiere la olla grande', proximaFecha: '2026-11-24', historial: '20/11 pidió que la visiten el martes después de las 5' });
  assert.deepEqual(brief.avisos, ['No coincide la hora: en la Agenda es a las 5:00 p. m. y en tu calendario a las 6:00 p. m.. Que tu telemarketing te confirme cuál es la correcta.',
    'Después tienes otra cita a las 7:00 p. m. con Marta Inventada.']);
  assert.match(brief.nota, /no confirma citas ni le escribe al cliente/);
  // Sin ficha clara y sin calendario legible lo dice; no inventa.
  const bare = await tools({ events: 'fallo', ficha: false }).execute('antes_de_salir', { cliente: 'Marta' });
  assert.equal(bare.ultimoCompromiso, 'sin ficha clara en la hoja'); assert.equal(bare.calendario, 'no se pudo leer su calendario');
  assert.match(bare.avisos[0], /no tiene la dirección/);
  const none = await tools({ rows: [] }).execute('antes_de_salir', { cliente: '' });
  assert.deepEqual([none.estado, none.sinCita], ['ok', true]); assert.match(none.nota, /no tiene citas para hoy/);
  const other = await tools().execute('antes_de_salir', { cliente: 'Pedro' });
  assert.deepEqual(other.citasDeHoy.map(cita => cita.cliente), ['Laura Inventada', 'Marta Inventada']);
});

test('el precio sale de la lista verificada: con varios modelos se pregunta cuál, y solo ese precio pasa a un mensaje', async () => {
  const { execute, turn } = tools();
  const many = await execute('consultar_precio', { producto: 'sartén de 10 pulgadas' });
  assert.equal(many.estado, 'ok'); assert.ok(many.precios.length >= 2);
  assert.match(many.nota, /Pregúntale al vendedor cuál es/);
  const one = await execute('consultar_precio', { producto: 'easy release 10 pulgadas' });
  assert.deepEqual(one.precios, [{ producto: 'EASY RELEASE 10"', codigo: 'CO9738', precio: '$849' }]);
  assert.match(one.nota, /único precio que puedes escribir/);
  assert.equal((await execute('consultar_precio', { producto: 'nave espacial de titanio' })).estado, 'sin_evidencia');
  assert.equal((await execute('consultar_precio', { producto: ' ' })).estado, 'peticion_invalida');
  // El precio leído queda como evidencia para el revisor de borradores; uno distinto se detiene.
  const said = 'Luz quiere la sartén easy release de 10 pulgadas y pidió el precio';
  const priced = text => draftProblems(text, { said, seen: turn.seen, now: NOW, zone: ZONE }).filter(item => item.dato === 'dinero');
  assert.deepEqual(priced('Hola Luz, la sartén Easy Release de 10" está en $849. Saludos, Agustín'), []);
  assert.equal(priced('Hola Luz, la sartén está en $799 esta semana. Saludos, Agustín').length, 1);
  const offline = createAgentTools({ config: {} })({ owner, email: 'a@example.invalid', zone: ZONE, current: async () => true, now: () => NOW }, {}, {});
  assert.equal((await offline('consultar_precio', { producto: 'sartén' })).estado, 'no_disponible');
});

test('«avísame si…», «nunca me avises» y las metas se guardan en TEC y se dice con claridad dónde quedan', async () => {
  const { execute, desk, turn } = tools();
  const check = await execute('guardar_revision', { tipo: 'avisame', texto: 'si una cita de ayer no tiene resultado' });
  assert.equal(check.estado, 'guardado'); assert.match(check.nota, /cada mañana a las 7:30.*Más → Avisos de tu Coach/);
  assert.equal((await execute('guardar_revision', { tipo: 'avisame', texto: 'Si una cita de ayer NO tiene resultado' })).yaEstaba, true);
  assert.equal((await execute('guardar_revision', { tipo: 'nunca', texto: 'exhibidores' })).estado, 'guardado');
  assert.equal((await execute('guardar_revision', { tipo: 'avisame', texto: '' })).estado, 'no_guardado');
  const prefs = await desk.notices.read(owner);
  assert.deepEqual([prefs.checks.map(item => item.text), prefs.never.map(item => item.text)], [['si una cita de ayer no tiene resultado'], ['exhibidores']]);
  // Sin la revisión de las 7:30 activada se le dice la verdad.
  assert.match((await tools({ proactive: false }).execute('guardar_revision', { tipo: 'avisame', texto: 'si hay citas nuevas' })).nota, /todavía no está activada en su cuenta/);

  const goal = await execute('guardar_meta', { meta: '4 ventas esta semana', objetivo: 4, unidad: 'ventas', fechaLimite: '' });
  assert.equal(goal.estado, 'guardado'); assert.deepEqual(goal.falta, ['para cuándo', 'cuánto llevas hasta hoy']);
  assert.match(goal.nota, /Pregúntaselo en una sola pregunta corta\. Nunca prometas/);
  const progress = await execute('anotar_avance_meta', { meta: '', llevo: 1 });
  assert.deepEqual(progress.meta, { texto: '4 ventas esta semana', llevo: 1, objetivo: 4, faltan: 3 });
  await execute('guardar_meta', { meta: '10 demos al mes', objetivo: 10, unidad: 'demos', fechaLimite: '2026-11-30' });
  const unclear = await execute('anotar_avance_meta', { meta: '', llevo: 2 });
  assert.equal(unclear.estado, 'no_guardado'); assert.deepEqual(unclear.metas.sort(), ['10 demos al mes', '4 ventas esta semana']);
  assert.deepEqual(turn.desk.map(item => [item.view, item.label]), [['avisos', 'Ver mis avisos'], ['avisos', 'Ver mis avisos'], ['avisos', 'Ver mis avisos'], ['metas', 'Ver mis metas'], ['metas', 'Ver mis metas'], ['metas', 'Ver mis metas']]);
  assert.equal(turn.seen, undefined, 'guardar en el escritorio no es una lectura de sus cuentas');
  const off = createAgentTools({ config: {} })({ owner, email: 'a@example.invalid', zone: ZONE, current: async () => true, now: () => NOW }, {}, {});
  for (const [name, args] of [['guardar_revision', { tipo: 'nunca', texto: 'x' }], ['guardar_meta', { meta: 'm', objetivo: 1, unidad: '', fechaLimite: '' }], ['anotar_avance_meta', { meta: '', llevo: 1 }],
    ['crear_material', { tipo: 'cierre', tema: 'caro', pasos: [] }], ['abrir_material', { nombre: '' }]]) assert.equal((await off(name, args)).estado, 'no_disponible', name);
});

test('«Mis materiales» desde el chat: garantía oficial, tarjeta de cierre y ensayo; se abren después por su nombre', async () => {
  const { execute, desk, turn } = tools({ turn: { said: 'Ármame un ensayo de mi demo de 20 minutos' } });
  const warranty = await execute('crear_material', { tipo: 'garantia', tema: 'olla de presión', pasos: [] });
  assert.equal(warranty.estado, 'guardado'); assert.equal(warranty.fuente, 'Página oficial de garantía de Royal Prestige');
  assert.deepEqual(warranty.material, { tipo: 'Ficha de garantía', nombre: 'Garantía · Olla de Presión y Piezas Relacionadas' });
  assert.equal((await execute('crear_material', { tipo: 'garantia', tema: 'nave espacial de titanio', pasos: [] })).estado, 'sin_evidencia');
  const closing = await execute('crear_material', { tipo: 'cierre', tema: 'está caro', pasos: [] });
  assert.equal(closing.estado, 'guardado'); assert.ok(closing.lecciones.length >= 1);
  const steps = [{ titulo: 'Apertura', guion: 'Saludo y cuento a qué vine.', segundos: 60 }, { titulo: 'Cierre', guion: 'Pregunto con cuál sistema se quedan.', segundos: 120 }];
  const rehearsal = await execute('crear_material', { tipo: 'ensayo', tema: 'Demo de 20 minutos', pasos: steps });
  assert.equal(rehearsal.estado, 'guardado');
  assert.equal((await execute('crear_material', { tipo: 'ensayo', tema: 'Corto', pasos: steps.slice(0, 1) })).estado, 'peticion_invalida');
  // Un guion con un precio o una promesa de ingresos que el vendedor no dijo no se guarda.
  const invented = await execute('crear_material', { tipo: 'ensayo', tema: 'Con precio', pasos: [steps[0], { titulo: 'Precio', guion: 'El sistema cuesta $2,499 y con esto vas a ganar $5,000 al mes.', segundos: 30 }] });
  assert.equal(invented.estado, 'falta_dato'); assert.match(invented.nota, /No se creó nada/);
  assert.deepEqual((await desk.materials.list(owner)).map(item => item.kind).sort(), ['cierre', 'ensayo', 'garantia']);
  assert.deepEqual(turn.desk.map(item => item.view), ['material', 'material', 'material']);
  assert.match(turn.desk[0].label, /^Abrir · Garantía · Olla de Presión/);
  const open = await execute('abrir_material', { nombre: 'mi tarjeta de cierre' });
  assert.deepEqual(open.materiales, [{ tipo: 'Tarjeta de cierre', nombre: 'Cierre · está caro' }]);
  assert.deepEqual(turn.deskOpen.map(item => item.label), ['Abrir · Cierre · está caro']);
  assert.equal((await execute('abrir_material', { nombre: 'cuchillos' })).estado, 'sin_coincidencia');
  for (const name of ['consultar_precio', 'antes_de_salir', 'guardar_revision', 'guardar_meta', 'anotar_avance_meta', 'crear_material', 'abrir_material']) {
    const tool = agentTools.find(item => item.name === name);
    assert.deepEqual(tool.parameters.required, Object.keys(tool.parameters.properties), name);
    assert.ok(workingStatus([name]), name + ' dice qué está haciendo');
  }
});

// ---------- El asistente del vendedor ----------
const usage = { inputTokens: 10, cachedInputTokens: 0, outputTokens: 5, requests: 1 };
function seller({ effect, run, activity = null, preview = ['a@example.invalid'] }) {
  const auth = { user: { _id: owner, email: 'A@example.invalid', name: 'Agustín', accountType: 'owner' }, session: { tokenHash: 'th', accessMode: 'direct' } };
  const agent = createSellerAgent({ config: { loopPilot: ['a@example.invalid'], previewPilot: preview, agentModel: 'gpt-6.2-sol' }, activity,
    bindTools: (actor, refs, turn) => async (name, args) => effect(name, turn, args),
    memory: { load: async () => null, save: async () => 'rev2' }, plans: { load: async () => null, save: async () => 'a'.repeat(24) },
    mailContext: async () => '', inboxToken: () => '', budget: { allow: async () => true, charge: async () => {} }, consent: { accepted: async () => new Date(NOW) },
    readSession: async () => auth, switched: () => false, run, now: () => NOW, log: () => {} });
  return text => agent({ req: { body: { coachPlanVersion: 1, accountId: owner, coachTimeZone: ZONE } }, auth, sessionId: 'conv', text });
}

test('lo guardado en TEC se dice con hechos, trae su botón, queda en «Lo que hizo tu Coach» y no se toma por mentira', async () => {
  const log = [];
  const ask = seller({ activity: { record: async (who, entry) => { log.push([who, entry]); return true; } },
    effect: (name, turn) => { (turn.desk ||= []).push({ what: 'tarjeta de cierre «Cierre · está caro»', view: 'material', id: 'ab12cd34ef', label: 'Abrir · Cierre · está caro' }); return { estado: 'guardado' }; },
    run: async options => { await options.execute('crear_material', {}); return { text: 'Ya te guardé la tarjeta de cierre en Mis materiales.', trace: [{ name: 'crear_material', estado: 'guardado' }], steps: 1, usage }; } });
  const reply = await ask('Hazme una tarjeta de cierre para cuando dicen que está caro');
  assert.equal(reply.respuesta, 'Ya te guardé la tarjeta de cierre en Mis materiales.\n\nGuardado en TEC: tarjeta de cierre «Cierre · está caro».');
  assert.deepEqual(reply.coachHelpActions, [{ type: 'deskOpen', view: 'material', id: 'ab12cd34ef', label: 'Abrir · Cierre · está caro' }]);
  assert.equal(log.length, 1); assert.equal(log[0][0], owner);
  assert.deepEqual([log[0][1].type, log[0][1].status, log[0][1].title], ['coach', 'hecho', 'Guardé en TEC: tarjeta de cierre «Cierre · está caro»']);
  assert.match(log[0][1].summary, /^Me pediste: «Hazme una tarjeta de cierre/);

  // Sin que la herramienta haya guardado, «ya lo guardé» sigue siendo falso: no llega al vendedor.
  const lying = seller({ effect: () => ({ estado: 'no_guardado' }),
    run: async options => { await options.execute('guardar_meta', {}); return { text: 'Ya guardé tu meta.', trace: [{ name: 'guardar_meta', estado: 'no_guardado' }], steps: 1, usage }; } });
  const honest = await lying('Mi meta es de 4 ventas esta semana, guárdala');
  assert.ok(honest === null || !/Ya guardé tu meta/.test(honest.respuesta));

  // Una lectura deja su registro; una plática sin trabajo, no.
  const reads = [];
  const reader = seller({ activity: { record: async (who, entry) => { if (entry) reads.push(entry); return Boolean(entry); } }, effect: () => ({ estado: 'ok' }),
    run: async options => { await options.execute('antes_de_salir', {}); return { text: 'Tu cita es a las 5 con Laura.', trace: [{ name: 'antes_de_salir', estado: 'ok' }], steps: 1, usage }; } });
  assert.match((await reader('ya voy a salir a mi cita')).respuesta, /Fuentes consultadas: tu Agenda y tu calendario\.$/);
  assert.deepEqual(reads.map(entry => entry.title), ['Revisé tu Agenda y tu calendario']);
});

test('los pedidos del escritorio llegan al asistente, y «ensayo con cronómetro» no abre una práctica con cliente', () => {
  for (const text of ['Hazme una ficha de garantía de la sartén de 10', 'quiero una tarjeta de cierre para la olla', 'avísame si la sartén sube de precio', 'ábreme mis materiales de la olla'])
    assert.equal(catalogOnly(text), false, text);
  assert.equal(catalogOnly('¿Cuánto cuesta la sartén de 10 pulgadas?'), true, 'una pregunta de precio sola sigue con el Coach de consejos');
  assert.equal(deskRequest('Ya voy a salir'), true); assert.equal(deskRequest('¿puedo pagar con tarjeta?'), false);
  assert.equal(practiceState('Ármame un ensayo con cronómetro de mi demo', []), null);
  assert.equal(practiceState('Guarda un ensayo en mis materiales', []), null);
  assert.equal(practiceState('Quiero practicar el cierre', []).mode, 'practice');
  const instructions = sellerInstructions({ name: 'Agustín', zone: ZONE, now: NOW, preview: true });
  for (const part of [/Cerrar la visita con una frase/, /consultar_precio; si hay varios modelos, pregunta cuál/, /«Listo para tu botón: …», «Pendiente: …»/, /La llamada de seguimiento la hace su telemarketing/,
    /Tú nunca le escribes al cliente ni confirmas citas/, /10 días con el producto sin abrir \(20 en Nueva York\)/, /3 días hábiles por ley/, /Los pedidos van en Royal One/, /No prometas ingresos/,
    /Antes de salir:.*usa antes_de_salir/, /guardar_revision.*guardar_meta.*anotar_avance_meta.*crear_material.*abrir_material/, /únicamente si la herramienta respondió «guardado»/]) assert.match(instructions, part);
});
