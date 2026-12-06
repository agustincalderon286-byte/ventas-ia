import assert from 'node:assert/strict';
import test from 'node:test';
import express from 'express';
import { attested, createCoachCall, spokenAnswer } from '../src/coach-wa-call.js';
import { chosenOption, createWaAgent } from '../src/coach-wa-agent.js';
import { createCoachWaInbox, waInboxConfig } from '../src/coach-wa-inbox.js';
import { sealToken } from '../src/coach-hycite-gmail.js';

const key = Buffer.alloc(32, 7);
const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };
const env = { COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
  TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' };
const config = waInboxConfig(env, key);
const sid = 'CA' + 'a'.repeat(32);
const base = { AccountSid: config.accountSid, To: '+12025550111', From: '+13125550199', CallSid: sid };

async function server(t, inbox, options = {}) {
  const app = express();
  let signedOk = true;
  createCoachCall({ config, inbox, validate: () => signedOk, voice: options.voice ?? null, waitStep: 30, ...options }).register(app);
  const listener = app.listen(0);
  t.after(() => listener.close());
  const url = 'http://127.0.0.1:' + listener.address().port;
  const post = async (path, body) => {
    const response = await fetch(url + path, { method: 'POST', body: new URLSearchParams(body) });
    return { status: response.status, text: await response.text() };
  };
  return { post, unsign: () => { signedOk = false; } };
}

test('solo contesta si el operador garantiza el número (STIR/SHAKEN A)', () => {
  assert.ok(attested('TN-Validation-Passed-A'));
  assert.ok(attested('TN-Validation-Passed-A-Passthrough'));
  assert.ok(!attested('TN-Validation-Passed-B'));
  assert.ok(!attested('TN-Validation-Passed-C'));
  assert.ok(!attested(''));
  assert.ok(!attested('No-TN-Validation'));
});

test('una llamada sin verificar o de un número no vinculado se cuelga sin leer nada', async t => {
  const looked = [];
  const inbox = { async caller(from) { looked.push(from); return null; }, async talk() { throw new Error('no debe hablar'); } };
  const { post, unsign } = await server(t, inbox);
  const spoofed = await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-C' });
  assert.match(spoofed.text, /Esta línea es para vendedores de TEC con su número vinculado/);
  assert.doesNotMatch(spoofed.text, /Jorge/);
  assert.match(spoofed.text, /<Hangup\/>/);
  assert.equal(looked.length, 0, 'sin nivel A ni siquiera se busca la vinculación');
  const unlinked = await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  assert.match(unlinked.text, /Si eres vendedor, vincúlalo en Mis conexiones/);
  assert.deepEqual(looked, ['13125550199']);
  const turn = await post('/webhooks/twilio/voice/turn', { ...base, SpeechResult: 'Qué sigue' });
  assert.match(turn.text, /Se cortó la sesión/, 'un turno sin llamada verificada no llega al agente');
  unsign();
  assert.equal((await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' })).status, 403);
});

test('el vendedor verificado habla con Jorge: saludo, respuesta con opciones y despedida', async t => {
  const said = [];
  const inbox = {
    async caller() { return { user, binding: { _id: 'owner1' }, contact: 'c1' }; },
    async talk(from, text) {
      said.push({ from, text });
      return { text: 'Te dejé lista la cita.\n\n1. Confirmar cita', speech: 'Te dejé lista la cita con Ana.', options: ['Confirmar cita', 'Cerrar propuesta'], copied: true };
    }
  };
  const made = [];
  const { post } = await server(t, inbox, { voice: async text => made.push(text) && 'https://totalelitecoaching.com/webhooks/coach/whatsapp-audio/' + 'b'.repeat(64) + '.mp3?' + text.length });
  const hello = await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  assert.match(hello.text, /<Gather input="speech dtmf" language="es-MX"/);
  assert.match(hello.text, /<Play>https:\/\/totalelitecoaching\.com\/webhooks\/coach\/whatsapp-audio\//);
  const answer = await post('/webhooks/twilio/voice/turn', { ...base, SpeechResult: 'Confirmó el sábado a las diez' });
  assert.deepEqual(said, [{ from: '13125550199', text: 'Confirmó el sábado a las diez' }]);
  assert.match(answer.text, /<Gather/);
  const digit = await post('/webhooks/twilio/voice/turn', { ...base, Digits: '1' });
  assert.equal(said[1].text, '1', 'marcar una tecla elige la opción');
  assert.match(digit.text, /<Gather/);
  const bye = await post('/webhooks/twilio/voice/turn', { ...base, SpeechResult: 'Gracias Jorge' });
  assert.match(bye.text, /<Hangup\/>/);
  assert.equal(said.length, 2, 'despedirse no llega al agente');
  const other = await post('/webhooks/twilio/voice/turn', { ...base, From: '+13125550100', SpeechResult: 'Qué sigue' });
  assert.match(other.text, /<Hangup\/>/, 'otro número con el mismo CallSid se cuelga');
  assert.equal(said.length, 2);
  assert.equal(made.filter(text => text.startsWith('No te escuché')).length, 1, 'las frases fijas se hacen una sola vez');
});

test('si el agente tarda, Jorge pide un momento y entrega la respuesta después', async t => {
  let finish;
  const inbox = { async caller() { return { user, binding: {}, contact: 'c1' }; },
    talk: () => new Promise(resolve => { finish = resolve; }) };
  const { post } = await server(t, inbox);
  await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  const first = await post('/webhooks/twilio/voice/turn', { ...base, SpeechResult: 'Qué tengo hoy' });
  assert.match(first.text, /Dame un momento/);
  assert.match(first.text, /<Redirect method="POST">\/webhooks\/twilio\/voice\/wait<\/Redirect>/);
  finish({ text: 'En tu agenda de hoy: 11:00 · Demo con Ana.', options: [] });
  const ready = await post('/webhooks/twilio/voice/wait', { ...base });
  assert.match(ready.text, /En tu agenda de hoy: 11:00 Demo con Ana\./);
  assert.match(ready.text, /<Say language="es-MX">/, 'sin voz de Azure usa la voz de Twilio');
});

test('si nunca termina, no deja la llamada colgada ni finge que se guardó', async t => {
  const inbox = { async caller() { return { user, binding: {}, contact: 'c1' }; }, talk: () => new Promise(() => {}) };
  const { post } = await server(t, inbox);
  await post('/webhooks/twilio/voice', { ...base, StirVerstat: 'TN-Validation-Passed-A' });
  let reply = await post('/webhooks/twilio/voice/turn', { ...base, SpeechResult: 'Qué sigue' });
  for (let i = 0; i < 6 && /Redirect/.test(reply.text); i++) reply = await post('/webhooks/twilio/voice/wait', { ...base });
  assert.match(reply.text, /No alcancé a terminar esa consulta\. Revisa Mi día/);
  assert.match(reply.text, /<Gather/);
});

test('la voz lee los teléfonos cifra por cifra, dice las opciones y no lee enlaces', () => {
  const words = spokenAnswer({ text: 'Ana López, +13125550123. Llámale. https://totalelitecoaching.com/coach/app/', options: ['Confirmar cita'] });
  assert.match(words, /1 3 1 2 5 5 5 0 1 2 3/);
  assert.doesNotMatch(words, /https/);
  assert.match(words, /Opción 1: Confirmar cita\. Di el número de la opción o márcalo\./);
  assert.match(spokenAnswer({ text: 'Listo', copied: true }), /Te lo mandé también por WhatsApp/);
});

test('«la dos» u «opción uno» eligen la opción como el número', () => {
  const options = [{ label: 'Confirmar cita', text: 'A' }, { label: 'Cerrar propuesta', text: 'B' }];
  assert.equal(chosenOption('La dos', options).text, 'B');
  assert.equal(chosenOption('Opción uno', options).text, 'A');
  assert.equal(chosenOption('opción 2', options).text, 'B');
  assert.equal(chosenOption('dos citas', options), null);
});

test('la llamada usa el mismo agente y contexto, no abre la ventana de WhatsApp y manda copia solo con la ventana abierta', async () => {
  const at = Date.parse('2026-11-28T16:00:00Z');
  const row = { _id: 'owner1', contact: null, zone: 'America/Chicago', phone: sealToken('13125550199', key, 'coach-wa-inbox-phone:owner1'),
    lastInbound: new Date(at - 3600000) };
  const updates = [];
  const sent = [];
  let inbox;
  const bindings = {
    findOne: query => ({ lean: async () => (query.contact === row.contact ? { ...row } : null) }),
    exists: async query => query.contact === row.contact,
    async updateOne(query, update) { updates.push(update); if (update.$set?.agent) row.agent = update.$set.agent; return { matchedCount: 1, modifiedCount: 1 }; }
  };
  const runAgent = async () => ({ mode: 'coach', coachMailAgent: true, respuesta: 'Llama a Luis, +13125550123.', coachHelpActions: [{ type: 'callOpen', to: '+13125550123', label: 'Llamar a Luis' }] });
  inbox = createCoachWaInbox({ config, bindings, jobs: {}, now: () => at, validate: () => true, getUser: async () => user, eligible: async () => true,
    myDay: () => null, agent: createWaAgent({ runAgent: () => runAgent, key, now: () => at }),
    transport: { async lineStatus() { return 'online'; }, async send(to, text) { sent.push({ to, text }); } } });
  inbox.start(); inbox.stop();
  await new Promise(resolve => setTimeout(resolve, 20));
  // contactOf es interno: la fila responde a la vinculación que pida la bandeja.
  bindings.findOne = query => ({ lean: async () => (query.contact || query._id ? { ...row, contact: query.contact || row.contact } : null) });
  bindings.exists = async () => true;
  const answer = await inbox.talk('13125550199', 'A quién le marco');
  assert.match(answer.text, /Llama a Luis/);
  assert.ok(row.agent, 'el contexto del agente queda guardado como en WhatsApp');
  assert.ok(!updates.some(update => update.$set?.lastInbound), 'la llamada no abre la ventana de 24 h');
  assert.equal(answer.copied, true);
  assert.equal(sent[0].to, '13125550199');
  assert.match(sent[0].text, /Llamar a Luis: \+13125550123/);
  row.lastInbound = new Date(at - 2 * 24 * 3600000);
  sent.length = 0;
  const closed = await inbox.talk('13125550199', 'A quién le marco');
  assert.equal(closed.copied, false);
  assert.equal(sent.length, 0, 'con la ventana cerrada no se escribe por WhatsApp');
  assert.equal(await createCoachWaInbox({ config, bindings, jobs: {}, transport: {}, getUser: async () => ({ ...user, email: 'otra@example.com' }), eligible: async () => true, myDay: () => null }).talk('13125550199', 'Hola'), null,
    'quien no está en el piloto no habla con Jorge');
});
