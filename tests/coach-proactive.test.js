// «Tu Coach trabajó por ti»: la revisión de las 7:30, sus hallazgos y lo que aprende de «No me sirve».
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createProactive, parseFindings, proactiveInstructions, avoidKinds, localDay, FOLLOWUP_TODAY } from '../src/coach-proactive.js';

function stores() {
  const works = new Map(), feedback = new Map();
  const workStore = {
    works,
    async create(doc) { if (works.has(doc._id)) { const e = new Error('dup'); e.code = 11000; throw e; } works.set(doc._id, structuredClone(doc)); },
    findOneAndUpdate(filter, update, options = {}) { return { lean: async () => {
      const doc = works.get(filter._id);
      if (!doc) return null;
      if (filter.status?.$ne && doc.status === filter.status.$ne) return null;
      if (filter.$or && !filter.$or.some(rule => rule.manual?.$exists === false ? doc.manual === undefined : (doc.manual ?? 0) < rule.manual.$lt)) return null;
      if (filter.items?.$elemMatch) {
        const item = doc.items.find(entry => entry.id === filter.items.$elemMatch.id && entry.state === filter.items.$elemMatch.state);
        if (!item) return null;
        const before = structuredClone(doc);
        item.state = update.$set['items.$.state'];
        return options.new === false ? before : doc;
      }
      Object.assign(doc, update.$set || {});
      for (const [k, v] of Object.entries(update.$inc || {})) doc[k] = (doc[k] || 0) + v;
      return structuredClone(doc);
    } }; },
    async updateOne(filter, update) { const doc = works.get(filter._id); if (doc) Object.assign(doc, update.$set || {}); },
    findById(id) { return { lean: async () => works.has(id) ? structuredClone(works.get(id)) : null }; }
  };
  const feedbackStore = {
    feedback,
    async updateOne(filter, update) {
      const doc = feedback.get(filter._id) || { _id: filter._id, used: {}, dismissed: {} };
      Object.assign(doc, update.$set || {});
      for (const [path, v] of Object.entries(update.$inc || {})) { const [group, kind] = path.split('.'); doc[group][kind] = (doc[group][kind] || 0) + v; }
      feedback.set(filter._id, doc);
    },
    findById(id) { return { lean: async () => feedback.has(id) ? structuredClone(feedback.get(id)) : null }; }
  };
  return { works: workStore, feedback: feedbackStore };
}
const user = { _id: 'u1', email: 'Vendedor@example.invalid', name: 'Ana Prueba' };
const answer = JSON.stringify({ hallazgos: [
  { tipo: 'cita_sin_resultado', titulo: 'La cita de ayer con los López no tiene resultado', porque: 'Si la guardas hoy, tu resumen queda al día.', pedido: 'Prepárame el resultado de la cita de ayer con los López' },
  { tipo: 'personas_sin_llamar', titulo: 'Tres referidos de Rosa sin llamar (312) 555-0101 [[tel:abc123]]', porque: 'Llevan 5 días.', pedido: 'Hazme la lista para mi telemarketing' },
  { tipo: 'nada', titulo: 'Sin pedido' }
] });

test('a las 7:30 de su zona revisa una sola vez al día y avisa al teléfono si encontró algo', async () => {
  const { works, feedback } = stores();
  let time = Date.parse('2026-12-07T13:00:00Z'); // 7:00 am en Chicago
  const scans = [], notices = [];
  const proactive = createProactive({ works, feedback, now: () => time, log: () => {},
    scan: async args => { scans.push(args); return { text: answer }; }, notify: async owner => { notices.push(owner); return 1; } });
  assert.equal(await proactive.runFor(user), 'early');
  time = Date.parse('2026-12-07T13:31:00Z'); // 7:31
  assert.equal(await proactive.runFor(user), 'ready');
  assert.equal(await proactive.runFor(user), 'done', 'una vez al día');
  assert.equal(scans.length, 1);
  assert.equal(scans[0].email, 'vendedor@example.invalid');
  assert.equal(scans[0].name, 'Ana');
  assert.equal(scans[0].today, '2026-12-07');
  assert.deepEqual(notices, ['u1']);
  const today = await proactive.today('u1', 'America/Chicago');
  assert.equal(today.items.length, 2, 'el hallazgo sin pedido no se muestra');
  assert.doesNotMatch(JSON.stringify(today), /555|\[\[/, 'sin teléfonos ni marcadores');
  // Mañana vuelve a revisar.
  time += 24 * 3600 * 1000;
  assert.equal(await proactive.runFor(user), 'ready');
});

test('sin nada importante no avisa; si falla, no se repite ese día; «Revisa ahora» solo 2 veces', async () => {
  const { works, feedback } = stores();
  const time = Date.parse('2026-12-07T15:00:00Z');
  const notices = [];
  let reply = { text: '{"hallazgos":[]}' };
  const proactive = createProactive({ works, feedback, now: () => time, log: () => {}, scan: async () => reply, notify: async owner => { notices.push(owner); } });
  assert.equal(await proactive.runFor(user), 'empty');
  assert.deepEqual(notices, []);
  reply = { text: 'no es JSON' };
  assert.equal(await proactive.runFor(user, { manual: true }), 'failed');
  reply = { text: answer };
  assert.equal(await proactive.runFor(user, { manual: true }), 'ready');
  assert.equal(await proactive.runFor(user, { manual: true }), 'busy', 'máximo 2 a mano por día');
});

test('«No me sirve» dos veces de un tipo hace que el Coach deje de proponerlo', async () => {
  const { works, feedback } = stores();
  let time = Date.parse('2026-12-07T15:00:00Z');
  const instructions = [];
  const proactive = createProactive({ works, feedback, now: () => time, log: () => {},
    scan: async args => { instructions.push(proactiveInstructions(args)); return { text: answer }; } });
  for (let day = 0; day < 2; day++) {
    await proactive.runFor(user);
    const today = await proactive.today('u1', '');
    const item = today.items.find(entry => entry.kind === 'personas_sin_llamar');
    assert.equal(await proactive.mark('u1', today.day, item.id, 'dismissed'), true);
    assert.equal(await proactive.mark('u1', today.day, item.id, 'dismissed'), false, 'una sola vez');
    time += 24 * 3600 * 1000;
  }
  await proactive.runFor(user);
  assert.doesNotMatch(instructions[0], /no le sirven/);
  assert.match(instructions[2], /no le sirven estos tipos de hallazgo; no los propongas: personas_sin_llamar\./);
  assert.deepEqual(avoidKinds({ used: { meta_semana: 1 }, dismissed: { meta_semana: 3 } }), [], 'si alguna vez lo usó, se sigue proponiendo');
  assert.equal(await proactive.mark('u1', 'x', 'abc', 'used'), false);
});

test('las instrucciones respetan cómo trabajan los vendedores y piden solo JSON; el día sale en su zona', () => {
  const text = proactiveInstructions({ name: 'Ana', today: '2026-12-07', avoid: [] });
  assert.match(text, /nunca confirman citas/);
  assert.match(text, /las llamadas las hace su telemarketing/);
  assert.match(text, /Nunca escribas teléfonos/);
  assert.match(text, /Responde solo con JSON/);
  assert.equal(parseFindings('{"otra":1}'), null);
  assert.equal(parseFindings('Aquí está: {"hallazgos":[]} listo').length, 0);
  assert.deepEqual(localDay(Date.parse('2026-12-07T05:30:00Z'), 'America/Chicago'), { day: '2026-12-06', hour: 23, minute: 30 });
});

test('la revisión usa solo herramientas de lectura, con el permiso y el tope del asistente; la tarjeta sale en «Tu día»', () => {
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /const readOnlyTools = new Set\(\['leer_mi_dia', 'leer_agenda_hoja', 'buscar_referidos', 'priorizar_llamadas', 'consultar_agenda', 'leer_resumen', 'leads_por_zona'\]\);/);
  assert.match(connections, /if \(!await agentConsent\.accepted\(owner\) \|\| !await agentBudget\.allow\(owner\)\) return \{ text: '\{"hallazgos":\[\]\}' \};/);
  assert.match(connections, /if \(spent\) await agentBudget\.charge\(owner, config\.agentModel, spent\)/);
  const muse = fs.readFileSync(new URL('../public/coach/coach-muse.js', import.meta.url), 'utf8');
  assert.match(muse, /if \(workHandlers\) root\.append\(workCard\(work, \{ talk, \.\.\.workHandlers \}\)\);/);
  assert.match(muse, /go\.addEventListener\('click', \(\) => \{ onMark\(item, 'used'\); row\.remove\(\); talk\(item\.ask\); \}\);/);
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const sent = await coachDayPush\.notifyNow\(String\(owner\), "coach"\)/);
  assert.match(server, /if \(work\?\.items\?\.length\) await coachWaInbox\.notifyIfOpen\(String\(owner\), coachWorkWhatsAppText\(work\)\)/);
  assert.match(server, /setInterval\(\(\) => \{ revisarTrabajoDelCoach\(\)/);
});

// Bloque 4 (Muse/TEC): avisos a su gusto y revisiones propias.
test('la revisión respeta «Avisos de tu Coach»: tipos apagados, lo que nunca, sus «avísame si…», su horario y deja registro', async () => {
  const { works, feedback } = stores();
  const time = Date.parse('2026-12-07T13:31:00Z'); // 7:31 am en Chicago
  const scans = [], notices = [], log = [];
  const chosen = { off: ['personas_sin_llamar', 'inventado'], lines: ['REVISIONES QUE EL VENDEDOR TE PIDIÓ: 1. si Luz no tiene resultado'], phoneAllowed: at => at.hour >= 8 };
  const proactive = createProactive({ works, feedback, now: () => time, log: () => {}, prefs: async () => chosen, record: async (owner, items, status) => { log.push([owner, items.length, status]); return true; },
    scan: async args => { scans.push(args); return { text: answer }; }, notify: async owner => { notices.push(owner); return 1; } });
  assert.equal(await proactive.runFor(user), 'ready');
  assert.deepEqual(scans[0].avoid, ['personas_sin_llamar']);
  assert.deepEqual(scans[0].extra, chosen.lines);
  const today = await proactive.today('u1', 'America/Chicago');
  assert.deepEqual(today.items.map(item => item.kind), ['cita_sin_resultado'], 'lo apagado no sale aunque el modelo lo proponga');
  assert.deepEqual(notices, [], 'a las 7:31 su teléfono todavía está en silencio; la tarjeta sí sale');
  assert.deepEqual(log, [['u1', 1, 'ready']]);
  assert.equal(await proactive.zoneOf('u1'), 'America/Chicago');
  // Si las preferencias no se pueden leer, la revisión sigue como antes.
  const plain = stores(), sent = [];
  const fallback = createProactive({ works: plain.works, feedback: plain.feedback, now: () => time, log: () => {}, prefs: async () => { throw new Error('sin base'); },
    scan: async () => ({ text: answer }), notify: async owner => { sent.push(owner); return 1; } });
  assert.equal(await fallback.runFor(user), 'ready'); assert.deepEqual(sent, ['u1']);
  const text = proactiveInstructions({ name: 'Ana', today: '2026-12-07', extra: [FOLLOWUP_TODAY, ...chosen.lines] });
  assert.match(text, /seguimiento_hoy.*Tráeme la ficha de \[nombre\] con su botón para llamar/);
  // Vista previa: sin esas líneas, la revisión de la mañana pide lo mismo que antes.
  assert.doesNotMatch(proactiveInstructions({ name: 'Ana', today: '2026-12-07' }), /Seguimientos acordados para hoy|REVISIONES QUE EL VENDEDOR/);
  // A las preferencias y al registro les llega de quién es la cuenta, para decidir si tiene la vista previa.
  const seen = [], third = stores();
  const aware = createProactive({ works: third.works, feedback: third.feedback, now: () => time, log: () => {}, scan: async () => ({ text: answer }),
    prefs: async (owner, who) => { seen.push(['prefs', owner, who?.email]); return null; }, record: async (owner, items, status, who) => { seen.push(['record', owner, who?.email]); return true; } });
  await aware.runFor(user);
  assert.deepEqual(seen, [['prefs', 'u1', user.email], ['record', 'u1', user.email]]);
  assert.match(text, /REVISIONES QUE EL VENDEDOR TE PIDIÓ: 1\. si Luz no tiene resultado/);
  assert.match(text, /tipo \(uno de: [^)]*seguimiento_hoy[^)]*revision_propia/);
});
