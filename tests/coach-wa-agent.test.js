import assert from 'node:assert/strict';
import test from 'node:test';
import { createHmac } from 'node:crypto';
import { chosenOption, createWaAgent, linkOf, optionOf, recordContexts, splitMessage, waAwareSession, WA_AGENT_SESSION } from '../src/coach-wa-agent.js';
import { createCoachWaInbox, dueReminder, waInboxConfig } from '../src/coach-wa-inbox.js';
import { coachWaInboxTransport } from '../src/coach-wa-inbox-transport.js';
import { sealToken } from '../src/coach-hycite-gmail.js';

const key = Buffer.alloc(32, 7);
const revision = 'a'.repeat(24);
const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };

test('los botones del Coach se vuelven opciones y enlaces de WhatsApp', () => {
  assert.deepEqual(optionOf({ type: 'planAction', revision, op: 'apply', arg: 'appointment', label: 'Confirmar cita' }),
    { label: 'Confirmar cita', text: 'TECPLAN ' + revision + ' apply appointment' });
  assert.equal(optionOf({ type: 'calendarConfirm', id: 'abcdef123456' }).text, 'Confirmar cita ABCDEF123456');
  assert.equal(optionOf({ type: 'planAction', revision: 'x', op: 'apply', arg: 'a', label: 'L' }), null);
  assert.equal(linkOf({ type: 'callOpen', to: '+13125550123', label: 'Llamar a Ana' }), 'Llamar a Ana: +13125550123');
  assert.equal(linkOf({ type: 'callOpen', to: '3125550123' }), '');
  assert.match(linkOf({ type: 'smsOpen', to: '+13125550123', text: 'Hola Ana' }), /sms:\+13125550123\?&body=Hola%20Ana/);
});

test('«sí» confirma solo cuando hay una única confirmación; los números eligen', () => {
  const options = [{ label: 'Confirmar cita', text: 'A' }, { label: 'Cerrar propuesta', text: 'B' }];
  assert.equal(chosenOption('Sí', options).text, 'A');
  assert.equal(chosenOption('2', options).text, 'B');
  assert.equal(chosenOption('Sí', [...options, { label: 'Confirmar únicamente: Nota', text: 'C' }]), null);
  assert.equal(chosenOption('confirmó el sábado', options), null);
  assert.equal(chosenOption('1', []), null);
});

test('las fichas pendientes siguen la misma regla que el chat web', () => {
  const plan = recordContexts({ tokens: {} }, {}, { coachMailAgent: true, coachPlanAgent: true, coachPlanPending: revision });
  assert.equal(plan.tokens.plan, revision);
  const mail = recordContexts(plan, { coachPlanPending: revision }, { coachMailAgent: true, coachMailPending: 'tok' });
  assert.equal(mail.tokens.mail, 'tok');
  assert.equal(mail.tokens.plan, undefined, 'una respuesta de otro canal sin plan retira la propuesta');
});

test('divide respuestas largas en mensajes de WhatsApp', () => {
  const parts = splitMessage(('Párrafo largo. '.repeat(60) + '\n').repeat(3));
  assert.ok(parts.length >= 2 && parts.every(part => part.length <= 1500));
});

test('el agente recibe una sesión propia de WhatsApp y su propuesta se confirma con «sí»', async () => {
  const calls = [];
  let linked = true;
  const runAgent = async args => {
    calls.push(args);
    assert.equal(args.auth.session.accessMode, 'direct');
    assert.equal(args.req.body.coachTimeZone, 'America/Chicago');
    assert.equal(args.req.headers.cookie, undefined);
    const live = await waAwareSession(() => null)(args.req);
    if (!live) return null;
    if (args.text.startsWith('TECPLAN')) return { mode: 'coach', coachMailAgent: true, coachPlanAgent: true, respuesta: 'Cita: ✓ guardada.', coachHelpActions: [] };
    return { mode: 'coach', coachMailAgent: true, coachPlanAgent: true, coachPlanPending: revision, respuesta: 'Te dejé lista la cita con Ana el sábado a las 10.',
      coachHelpActions: [{ type: 'planAction', revision, op: 'apply', arg: 'appointment', label: 'Confirmar cita' },
        { type: 'planAction', revision, op: 'close', arg: '0', label: 'Cerrar propuesta' }, { type: 'callOpen', to: '+13125550123', label: 'Llamar a Ana' }] };
  };
  const ask = createWaAgent({ runAgent: () => runAgent, key, now: () => 1e12 });
  const base = { user, zone: 'America/Chicago', contact: 'c1', live: async () => linked };
  const first = await ask({ ...base, text: 'Confirmó el sábado a las diez' });
  assert.match(first.text, /Te dejé lista la cita/);
  assert.match(first.text, /1\. Confirmar cita\n2\. Cerrar propuesta\nResponde con el número \(o «sí» para confirmar\)/);
  assert.match(first.text, /Llamar a Ana: \+13125550123/);
  assert.equal(first.speech, 'Te dejé lista la cita con Ana el sábado a las 10.');
  assert.ok(!first.sealed.includes(revision), 'el estado va cifrado');
  const second = await ask({ ...base, sealed: first.sealed, text: 'Sí' });
  assert.equal(calls[1].text, 'TECPLAN ' + revision + ' apply appointment');
  assert.equal(calls[1].req.body.coachPlanPending, revision);
  assert.match(second.text, /guardada/);
  linked = false;
  assert.equal(await ask({ ...base, sealed: first.sealed, text: 'Hola' }), null, 'sin vinculación el agente no lee nada');
  assert.equal((await ask({ ...base, user: { ...user, _id: 'otro' }, sealed: first.sealed, text: '1' })), null, 'el estado de otro vendedor no se abre');
});

test('los recordatorios tocan a las 8 am y 9 pm en la zona del vendedor', () => {
  assert.equal(dueReminder(Date.parse('2026-11-28T14:30:00Z'), 'America/Chicago').key, '2026-11-28:8');
  assert.equal(dueReminder(Date.parse('2026-11-29T03:10:00Z'), 'America/Chicago').key, '2026-11-28:21');
  assert.equal(dueReminder(Date.parse('2026-11-28T19:00:00Z'), 'America/Chicago'), null);
});

const env = { COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
  TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' };

function reminderFixture({ lastInbound, template = '' }) {
  const config = waInboxConfig({ ...env, COACH_WA_INBOX_REMINDER_TEMPLATE: template }, key);
  const at = Date.parse('2026-11-28T14:05:00Z');
  const row = { _id: 'owner1', contact: 'c1', zone: 'America/Chicago', phone: sealToken('13125550199', key, 'coach-wa-inbox-phone:owner1'),
    reminders: [], lastInbound };
  const sent = [];
  const bindings = {
    find: () => ({ limit: () => ({ lean: async () => [row] }) }),
    findOne: query => ({ lean: async () => query._id === row._id ? row : null }),
    async updateOne(query, update) {
      if (query.reminders?.$ne && row.reminders.includes(query.reminders.$ne)) return { modifiedCount: 0 };
      row.reminders.push(...update.$push.reminders.$each);
      return { modifiedCount: 1 };
    }
  };
  const inbox = createCoachWaInbox({ config, bindings, jobs: {}, now: () => at, validate: () => true,
    getUser: async () => user, eligible: async () => true,
    myDay: () => ({ async pushMessage({ slot }) { return { title: 'Buenos días, Ana', body: 'Hoy tienes 2 citas. Slot ' + slot + '.' }; } }),
    transport: { async lineStatus() { return 'online'; }, async send(to, text) { sent.push({ to, text }); },
      async template(to, sid, vars) { sent.push({ to, sid, vars }); } } });
  return { inbox, sent, row, at };
}

test('dentro de la ventana de 24 h el recordatorio va como texto, una sola vez', async t => {
  const f = reminderFixture({ lastInbound: new Date(Date.parse('2026-11-28T14:05:00Z') - 3600000) });
  f.inbox.start(); t.after(f.inbox.stop);
  await new Promise(resolve => setTimeout(resolve, 20));
  await f.inbox.remind(); await f.inbox.remind();
  assert.equal(f.sent.length, 1);
  assert.deepEqual(f.sent[0], { to: '13125550199', text: 'Buenos días, Ana. Hoy tienes 2 citas. Slot 8.' });
});

test('fuera de la ventana usa la plantilla aprobada, y sin plantilla no escribe', async t => {
  const old = new Date(Date.parse('2026-11-26T10:00:00Z'));
  const f = reminderFixture({ lastInbound: old, template: 'HX' + 'c'.repeat(32) });
  f.inbox.start(); t.after(f.inbox.stop);
  await new Promise(resolve => setTimeout(resolve, 20));
  await f.inbox.remind();
  assert.equal(f.sent[0].sid, 'HX' + 'c'.repeat(32));
  assert.deepEqual(f.sent[0].vars, { 1: 'Ana', 2: 'Hoy tienes 2 citas. Slot 8.' });
  const g = reminderFixture({ lastInbound: old });
  g.inbox.start(); t.after(g.inbox.stop);
  await new Promise(resolve => setTimeout(resolve, 20));
  await g.inbox.remind();
  assert.equal(g.sent.length, 0);
  assert.equal(g.row.reminders.length, 0);
});

test('Twilio recibe la plantilla con ContentSid y variables', async () => {
  const config = waInboxConfig(env, key);
  let form;
  const transport = coachWaInboxTransport(config, { fetcher: async (_url, init) => { form = init.body; return Response.json({ sid: 'SM' + '1'.repeat(32) }); } });
  await transport.template('13125550199', 'HX' + 'c'.repeat(32), { 1: 'Ana', 2: 'Hoy' });
  assert.equal(form.get('ContentSid'), 'HX' + 'c'.repeat(32));
  assert.equal(form.get('ContentVariables'), '{"1":"Ana","2":"Hoy"}');
  assert.equal(form.get('Body'), null);
  await assert.rejects(transport.template('13125550199', 'mal', {}));
});

test('«confírmala», «sí, agéndala por favor» o «está bien» aceptan la única propuesta; «no», «cámbiala» o una fecha no', () => {
  const options = [{ label: 'Confirmar cita', text: 'A' }, { label: 'Cerrar propuesta', text: 'B' }];
  for (const yes of ['Confírmala', 'Sí, confírmala', 'Sí, agéndala por favor', 'Está bien', 'Dale, guárdala', 'Confirma la cita', 'Perfecto, confírmala ya', 'ok'])
    assert.equal(chosenOption(yes, options)?.text, 'A', yes);
  for (const no of ['No la confirmes', 'Cámbiala a las 4', 'Confirmó el sábado', 'Todavía no', 'Espera'])
    assert.equal(chosenOption(no, options), null, no);
});

test('«Tu Coach trabajó por ti» también llega por WhatsApp, pero solo con la ventana de 24 h abierta', async t => {
  const f = reminderFixture({ lastInbound: new Date(Date.parse('2026-11-28T14:05:00Z') - 3600000) });
  f.inbox.start(); t.after(f.inbox.stop);
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(await f.inbox.notifyIfOpen('owner1', 'Tu Coach de TEC: te preparé 2 cosas para hoy.'), true);
  assert.deepEqual(f.sent, [{ to: '13125550199', text: 'Tu Coach de TEC: te preparé 2 cosas para hoy.' }]);
  assert.equal(await f.inbox.notifyIfOpen('otra', 'hola'), false);
  const closed = reminderFixture({ lastInbound: new Date(Date.parse('2026-11-26T10:00:00Z')), template: 'HX' + 'c'.repeat(32) });
  closed.inbox.start(); t.after(closed.inbox.stop);
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(await closed.inbox.notifyIfOpen('owner1', 'Tu Coach de TEC: te preparé algo.'), false);
  assert.equal(closed.sent.length, 0, 'fuera de la ventana no se manda nada, ni con plantilla');
});

test('con «*» la línea del Coach atiende a cualquier vendedor con cuenta activa y número vinculado', async () => {
  const config = waInboxConfig({ ...env, COACH_WA_INBOX_SELLERS: '*' }, key);
  assert.equal(config.ready, true);
  const contact = createHmac('sha256', key).update('coach-wa-inbox:' + config.phone + ':' + '13125550199').digest('hex');
  const make = eligible => createCoachWaInbox({ config, jobs: {}, validate: () => true, transport: {},
    bindings: { findOne: query => ({ lean: async () => query.contact === contact ? { _id: 'owner1', contact } : null }) },
    getUser: async () => ({ ...user, email: 'otra.vendedora@example.com' }), eligible: async () => eligible });
  assert.equal((await make(true).caller('13125550199'))?.user.email, 'otra.vendedora@example.com');
  assert.equal(await make(false).caller('13125550199'), null, 'sin cuenta activa no contesta');
  assert.equal(await make(true).caller('13125550100'), null, 'un número sin vincular no entra');
});
