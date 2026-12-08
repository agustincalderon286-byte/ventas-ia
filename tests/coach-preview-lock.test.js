// Vista previa (candado): lo nuevo de los bloques 2 a 5 sale solo para las cuentas de COACH_PREVIEW_EMAILS.
// Aquí se prueba el candado por el lado del servidor; la pantalla se prueba en coach-desk-ui.test.js.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { createSellerAgent, sellerInstructions, previewRules, previewSellers, inPreview, catalogOnly, leaderOnly } from '../src/coach-agent-seller.js';
import { connectionConfig } from '../src/coach-connections.js';
import { createLeadersGuide, LEADERS_USE, LEADERS_PRACTICE, LEADERS_RULES, LEADERS_WHO } from '../src/coach-leaders.js';
import { createDesk, registerDesk, DESK_PATH } from '../src/coach-desk.js';

const ZONE = 'America/Chicago', NOW = Date.parse('2026-11-24T21:30:00Z'), owner = 'o1';
const usage = { inputTokens: 10, cachedInputTokens: 0, outputTokens: 5, requests: 1 };

test('la lista de la vista previa: por ahora solo Agustín; se abre con COACH_PREVIEW_EMAILS y «*» es para todos', () => {
  assert.deepEqual(previewSellers({}), ['agustincalderon286@gmail.com']);
  assert.deepEqual(previewSellers({ COACH_PREVIEW_EMAILS: ' Ana@Example.invalid, luz@example.invalid ' }), ['ana@example.invalid', 'luz@example.invalid']);
  assert.deepEqual(previewSellers({ COACH_PREVIEW_EMAILS: '' }), [], 'vacía la apaga para todos');
  const config = connectionConfig({});
  assert.deepEqual(config.previewPilot, ['agustincalderon286@gmail.com']);
  assert.equal(inPreview(config, 'AgustinCalderon286@gmail.com '), true);
  assert.equal(inPreview(config, 'calderonrigoberto51@gmail.com'), false);
  assert.equal(inPreview(config, ''), false);
  assert.equal(inPreview({}, 'agustincalderon286@gmail.com'), false, 'sin lista, nadie');
  assert.equal(inPreview({ previewPilot: ['*'] }, 'quien@example.invalid'), true);
});

function seller({ preview, run, activity }) {
  const auth = { user: { _id: owner, email: 'A@example.invalid', name: 'Ana', accountType: 'owner' }, session: { tokenHash: 'th', accessMode: 'direct' } };
  const agent = createSellerAgent({ config: { loopPilot: ['a@example.invalid'], previewPilot: preview, agentModel: 'gpt-6.2-sol' }, activity,
    bindTools: () => async () => ({ estado: 'ok' }),
    memory: { load: async () => null, save: async () => 'rev2' }, plans: { load: async () => null, save: async () => 'a'.repeat(24) },
    mailContext: async () => '', inboxToken: () => '', budget: { allow: async () => true, charge: async () => {} }, consent: { accepted: async () => new Date(NOW) },
    readSession: async () => auth, switched: () => false, run, now: () => NOW, log: () => {} });
  return text => agent({ req: { body: { coachPlanVersion: 1, accountId: owner, coachTimeZone: ZONE } }, auth, sessionId: 'conv', text });
}
const NEW_TOOLS = ['consultar_precio', 'antes_de_salir', 'guardar_revision', 'guardar_meta', 'anotar_avance_meta', 'crear_material', 'abrir_material'];

test('el asistente de una cuenta sin vista previa no recibe las herramientas ni las instrucciones nuevas, y no deja registro', async () => {
  for (const preview of [['a@example.invalid'], [], undefined]) {
    const on = Boolean(preview?.length), log = [];
    let seen = null;
    const ask = seller({ preview, activity: { record: async (who, entry) => { if (entry) log.push(entry); return true; } },
      run: async options => { seen = options; await options.execute('leer_mi_dia', {}); return { text: 'Hoy tienes una cita a las 5.', trace: [{ name: 'leer_mi_dia', estado: 'ok' }], steps: 1, usage }; } });
    const reply = await ask('¿qué tengo hoy?');
    assert.ok(reply?.respuesta, 'el asistente de siempre sigue contestando');
    const names = seen.tools.map(tool => tool.name);
    for (const name of NEW_TOOLS) assert.equal(names.includes(name), on, name + ' · vista previa ' + on);
    assert.ok(names.includes('leer_mi_dia') && names.includes('leer_agenda_hoja'), 'las herramientas de siempre siguen');
    assert.equal(seen.instructions.includes('Cerrar la visita con una frase'), on);
    assert.equal(seen.instructions.includes('antes_de_salir'), on);
    assert.equal(seen.instructions.includes('guardar_revision'), on);
    // La regla del equipo va para todos: no es una función nueva.
    assert.match(seen.instructions, /Tú nunca le escribes al cliente ni confirmas citas/);
    assert.equal(log.length, on ? 1 : 0, '«Lo que hizo tu Coach» solo en la vista previa');
  }
});

test('las instrucciones de siempre no cambian sin la vista previa, y con ella solo se agregan las cinco nuevas', () => {
  const base = { name: 'Ana', zone: ZONE, now: NOW };
  const plain = sellerInstructions(base), full = sellerInstructions({ ...base, preview: true });
  assert.equal(full.replace(previewRules, ''), plain);
  assert.equal(previewRules.trim().split('\n').length, 5);
  assert.match(previewRules, /^\n- Cerrar la visita con una frase:[^\n]+\n- Antes de salir:[^\n]+\n- Avisos, metas y materiales se guardan en TEC[^\n]+\n- Confirmar con un «sí»: [^\n]+\n- Líderes y consejo de ventas: [^\n]+buscar_guia_y_lideres[^\n]+pasar_al_coach[^\n]+$/);
});

test('sin vista previa, «ficha de garantía» o «antes de salir» siguen el camino de siempre', () => {
  const text = 'Hazme una ficha de garantía de la sartén de 10';
  assert.equal(catalogOnly(text), false, 'con vista previa lo atiende el asistente');
  assert.equal(catalogOnly(text, { desk: false }), true, 'sin ella lo contesta el Coach de consejos, como antes');
  assert.equal(catalogOnly('¿Cuánto cuesta la sartén de 10 pulgadas?', { desk: false }), true);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /const preview=inPreview\(config,args\.auth\?\.user\?\.email\);\n[^\n]+catalogOnly\(args\.text,\{desk:preview\}\)\) return null;/);
});

test('los líderes: sin vista previa las lecciones van como antes, sin la forma nueva ni el ensayo', () => {
  const guide = createLeadersGuide();
  const question = 'El cliente dice que está muy caro, ¿cómo lo cierro?';
  const full = guide(question), plain = guide(question, { enhanced: false });
  assert.ok(full.includes(LEADERS_USE));
  assert.ok(plain.startsWith('\n' + LEADERS_RULES) && !plain.includes(LEADERS_USE));
  assert.equal(full.replace('\n' + LEADERS_USE, ''), plain, 'las mismas lecciones, sin las instrucciones nuevas');
  const history = [{ role: 'user', content: 'Quiero practicar el está caro' }];
  assert.ok(guide('Quiero practicar el está caro', { history }).includes(LEADERS_PRACTICE));
  assert.ok(!guide('Quiero practicar el está caro', { history, enhanced: false }).includes(LEADERS_PRACTICE));
});

test('las rutas del escritorio contestan 403 a una cuenta sin vista previa', async t => {
  const docs = new Map();
  const store = { findById: id => ({ lean: async () => docs.get(id) || null }), updateOne: async () => ({ modifiedCount: 0 }), create: async doc => { docs.set(doc._id, doc); } };
  const desk = createDesk({ key: Buffer.alloc(32, 7), store });
  const app = express(); app.use(express.json());
  registerDesk(app, { desk, allowed: auth => auth.user.email === 'si@example.invalid',
    requireActive: async req => ({ user: { _id: 'u1', email: req.get('X-Test-Email') }, session: { accessMode: 'direct' } }) });
  const listener = app.listen(0); t.after(() => listener.close());
  const call = (path, email, method = 'GET') => fetch('http://127.0.0.1:' + listener.address().port + DESK_PATH + path,
    { method, headers: { 'Content-Type': 'application/json', 'X-TEC-Account-ID': 'u1', 'X-Test-Email': email }, ...(method === 'POST' && { body: '{}' }) });
  for (const path of ['/actividad', '/avisos', '/hoy', '/materiales']) {
    const no = await call(path, 'no@example.invalid');
    assert.equal(no.status, 403, path);
    assert.match((await no.json()).error, /todavía no está activado en tu cuenta/);
    assert.equal((await call(path, 'si@example.invalid')).status, 200, path);
  }
  assert.equal((await call('/avisos/agregar', 'no@example.invalid', 'POST')).status, 403);
});

test('el servidor pone el candado en cada punto nuevo', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const coachPreviewAllowed = email => coachInPreview\(personalConnectionsConfig, normalizarEmail\(email \|\| ""\)\);/);
  // La app solo enseña lo nuevo dentro del estilo nuevo y a las cuentas de la lista.
  assert.match(server, /previewPilot: museStyleAllowed\(process\.env, auth\.user\.email\) && coachPreviewAllowed\(auth\.user\.email\) && !parsearCookies/);
  assert.match(server, /allowed: auth => coachPreviewAllowed\(auth\.user\?\.email\),/);
  // Revisión de la mañana, avisos y repaso de la noche.
  assert.match(server, /prefs: async \(owner, user\) => \{\n    if \(!coachPreviewAllowed\(user\?\.email\)\) return null;/);
  assert.match(server, /lines: \[COACH_FOLLOWUP_TODAY, \.\.\.coachNoticeLines\(chosen\)\]/);
  assert.match(server, /repasoNocturnoDelCoach\(active\.filter\(user => coachPreviewAllowed\(user\.email\)\)\)/);
  // El chat: ensayo, «Parar», el estado de trabajo, la forma nueva de usar a los líderes y las ideas.
  assert.match(server, /coachVistaPrevia = modoChat === "coach" && typeof coachPreviewAllowed === "function" && coachPreviewAllowed\(coachAuth\?\.user\?\.email\);/);
  assert.match(server, /const ensayoAbierto = coachVistaPrevia && /);
  assert.match(server, /stopped: \(\) => coachVistaPrevia && chatClienteCerro/);
  assert.match(server, /if \(coachVistaPrevia\) sendChatStreamEvent\("status", \{ message: estadoTrabajoCoachClasico/);
  assert.match(server, /construirContextoEstaticoCoach\(preguntaLimpia, cacheHistory, \{ enhanced: coachVistaPrevia \}\)/);
  assert.match(server, /function construirContextoEstaticoCoach\(pregunta, history = \[\], \{ enhanced = false \} = \{\}\) \{/);
  assert.match(server, /coachPreviewAllowed\(coachAuth\.user\.email\)\) void coachDesk\.ideas\.note\(/);
  // La memoria rápida no mezcla respuestas de la vista previa con las de los demás.
  assert.match(server, /extra: \{\n        coachVistaPrevia,\n        preferFastCoachContext,/);
  const plan = fs.readFileSync(new URL('../src/coach-conversation-plan.js', import.meta.url), 'utf8');
  assert.match(plan, /const preview=Boolean\(inPilot\(config\.previewPilot\)\);/);
  assert.match(plan, /if \(activity && preview\) await/);
  assert.match(plan, /view\(s,revision,prefix,\{report:preview\}\)/);
});

// Lo que Agustín vio en su teléfono el 6-dic-2026: «¿Sabes quién es Adrián Olmedo?» → «¿De tus contactos o de tu Hoja TEC?»,
// y «si el cliente me dice que está caro, ¿qué le digo?» → una respuesta fija, sin la lección de ningún líder.
test('preguntar por un líder con su nombre lo contesta el Coach con su ficha, no el asistente de las cuentas', () => {
  const guide = createLeadersGuide();
  for (const text of ['Sabes quien es adrian olmedo', 'Saves quien es laura olmedo?', '¿Qué dice Adrián Olmedo del cierre?', '¿Conoces a César Olmedo?',
    '¿Quiénes son los líderes de Master Legacy?', 'Es un vendedor de royal prestige de master legacy']) {
    assert.equal(guide.asks(text), true, text);
    assert.equal(leaderOnly(text, guide.asks), true, text);
  }
  // Un nombre que no es de un líder, o un pedido sobre sus cuentas aunque el nombre coincida, sigue con el asistente.
  for (const text of ['¿Quién es Juan Pérez?', 'Agenda una cita con Laura Olmedo mañana', 'Llama a Adrián Olmedo', '¿Quién es mi cliente Laura Olmedo?',
    'Hazme una tarjeta de cierre con frases de Adrián Olmedo', 'Laura Olmedo quiere la sartén de 10', '¿Qué tengo hoy?', '']) {
    assert.equal(leaderOnly(text, guide.asks), false, text);
  }
  assert.equal(leaderOnly('Sabes quien es adrian olmedo', undefined), false, 'sin la guía de líderes no se desvía nada');
  assert.equal(leaderOnly('Sabes quien es adrian olmedo', () => { throw new Error('falló'); }), false);
});

test('la ficha del líder llega con la orden de presentarlo, y solo en la vista previa', () => {
  const guide = createLeadersGuide();
  const full = guide('Sabes quien es adrian olmedo'), plain = guide('Sabes quien es adrian olmedo', { enhanced: false });
  assert.match(full, /QUIÉN ES:\n- Adrián Olmedo — Master Premier Network Leader/);
  assert.ok(full.includes(LEADERS_WHO));
  assert.match(LEADERS_WHO, /No le preguntes dónde escuchó el nombre ni si es uno de sus contactos/);
  assert.match(LEADERS_WHO, /No inventes datos que no estén en la ficha/);
  assert.ok(plain.includes('QUIÉN ES:') && !plain.includes(LEADERS_WHO) && !plain.includes(LEADERS_USE));
  assert.match(guide('Saves quien es laura olmedo?'), /- Laura Olmedo — Master de Territorio/);
  // Una objeción sin nombre de líder no trae esa orden.
  assert.ok(!guide('El cliente dice que está caro, ¿qué le digo?').includes(LEADERS_WHO));
});

test('el desvío de los líderes y el de «está caro» están puestos solo para la vista previa', () => {
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /if \(preview && !\/\^TEC\[A-Z\]\+ \/\.test\(args\.text \|\| ''\) && !body\?\.coachDraftFocus && leaderOnly\(args\.text,deskDependencies\.leaders\?\.asks\)\) return null;/);
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /asks: texto => guiaLideresCoach\.asks\(texto\)/);
  // Con una venta abierta, «¿qué le digo?» ya no cae en la respuesta fija cuando un líder enseña cómo contestarlo.
  assert.match(server, /const leccionDeLider = coachVistaPrevia && Boolean\(guiaLideresCoach\(preguntaLimpia\)\);\n      const turboQuickReply = !leccionDeLider && !teamChatQuestion && COACH_TURBO_MODE/);
  const guide = createLeadersGuide();
  for (const text of ['Si el ciente me dice que esta caro que le digo', 'Me dice que lo va a pensar, ¿qué le digo?']) {
    const lessons = guide(text);
    assert.ok(lessons.includes(LEADERS_USE), text);
    assert.match(lessons, /https:\/\//, 'trae el enlace al minuto');
  }
  // Una pregunta que ningún líder cubre conserva la respuesta rápida de siempre.
  assert.equal(guide('dame un guion'), '');
});

test('en el chat completo: con vista previa la pregunta por un líder ni siquiera llega al asistente; sin ella todo sigue igual', async () => {
  const { randomBytes } = await import('node:crypto');
  const { registerCoachConnections } = await import('../src/coach-connections.js');
  const key = randomBytes(32), id = 'test-seller', mail = 'vendedor@example.invalid';
  const auth = { user: { _id: id, email: mail, name: 'Vendedor Ficticio' }, session: { tokenHash: 'hash-de-sesion' } };
  const guide = createLeadersGuide();
  const build = previewEmails => {
    const seen = { runs: 0 };
    const agent = registerCoachConnections({ get() {}, post() {} }, {
      config: { ...connectionConfig({ COACH_CONNECTIONS_PILOT_EMAILS: mail, COACH_AGENT_LOOP_EMAILS: mail, COACH_PREVIEW_EMAILS: previewEmails }), key, ready: true, calendarReady: true },
      requireActive: async () => auth, switched: () => false, readSheetsSession: async () => auth,
      store: { findById: () => ({ lean: async () => null }) }, gmail: {},
      deskDependencies: { leaders: { lessons: topic => guide.lessons(topic), asks: text => guide.asks(text) } },
      agentDependencies: {
        memory: { load: async () => null, save: async () => 'rev' }, plans: { load: async () => null }, budget: { allow: async () => true, charge: async () => 0 },
        consent: { accepted: async () => new Date() }, reviewLog: null,
        run: async () => { seen.runs++; return { text: '¿Te refieres a alguien de tus contactos o de tu Hoja TEC?', trace: [], steps: 1, usage: { inputTokens: 1, cachedInputTokens: 0, outputTokens: 1 } }; } } });
    const ask = text => agent({ req: { body: { coachPlanVersion: 1, accountId: id, coachTimeZone: ZONE, mode: 'coach' } }, auth, sessionId: 'conversacion-1', text });
    return { ask, seen };
  };
  const on = build(mail);
  assert.equal(await on.ask('Sabes quien es adrian olmedo'), null, 'lo contesta el Coach, que sí tiene la ficha');
  assert.equal(await on.ask('Saves quien es laura olmedo?'), null);
  assert.equal(on.seen.runs, 0);
  await on.ask('Agenda una cita con Laura Olmedo mañana a las 5');
  assert.equal(on.seen.runs, 1, 'un encargo sobre sus cuentas sí llega al asistente');
  const off = build('');
  await off.ask('Sabes quien es adrian olmedo');
  assert.equal(off.seen.runs, 1, 'sin vista previa, igual que antes');
});
