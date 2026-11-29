import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync, statSync } from 'node:fs';
import { createCoachSheetsConnections } from '../src/coach-sheets-connections.js';
import { sealToken } from '../src/coach-hycite-gmail.js';
import { createWaKnowledge } from '../src/coach-wa-knowledge.js';
import { createCoachWaInbox, waInboxConfig } from '../src/coach-wa-inbox.js';
import { createAgentTools } from '../src/coach-agent-tools.js';
import { createCoachSheetTools } from '../src/coach-sheets-tools.js';

const key = Buffer.alloc(32, 7);
const owner = '64b000000000000000000001';
const scope = name => 'https://www.googleapis.com/auth/' + name;

function sheetsWith(granted) {
  const doc = { _id: owner, grant: 'g'.repeat(43), encryptedToken: sealToken('refresh-de-prueba', key, 'sheets-refresh:' + owner),
    spreadsheetId: 'hoja-de-prueba-123', ticketsSheetId: 0, referralsSheetId: 9 };
  const store = { findOne: () => ({ lean: async () => doc }), exists: async () => true };
  const google = { refresh: async () => ({ access_token: 'acceso', scope: granted }) };
  return createCoachSheetsConnections({ config: { key, sheetsReady: true, origin: 'https://totalelitecoaching.com' }, store, google }).service;
}

test('la hoja abre aunque Google devuelva también los permisos de Calendar, Contactos o Gmail que la cuenta ya dio a TEC', async () => {
  const together = [scope('drive.file'), 'openid', scope('userinfo.email'), scope('calendar.app.created'), scope('calendar.freebusy'), scope('contacts'), scope('gmail.readonly')].join(' ');
  const book = await sheetsWith(together).access(owner);
  assert.equal(book.token, 'acceso');
  assert.equal(book.spreadsheetId, 'hoja-de-prueba-123');
});

test('un permiso ajeno a TEC (Drive completo) o la falta del de hojas sigue pidiendo autorizar', async () => {
  await assert.rejects(sheetsWith([scope('drive.file'), scope('drive')].join(' ')).access(owner), error => error.reauthorize === true);
  await assert.rejects(sheetsWith([scope('calendar.freebusy'), 'openid'].join(' ')).access(owner), error => error.reauthorize === true);
});

test('si la hoja conectada no tiene «Agenda», Jorge dice que el permiso está bien y no pide autorizar otra vez', async () => {
  const google = { tecTabs: async () => ({ agenda: null, summary: null }) };
  const sheetTools = createCoachSheetTools({ google });
  const config = { pilot: [], sheetsPilot: ['a@example.invalid'], sheetsReady: true };
  const sheets = { access: async () => ({ token: 't', grant: 'g1', spreadsheetId: 'hoja-vieja-123456', ticketsSheetId: 0, referralsSheetId: 9 }), current: async () => true };
  const actor = { owner: 'o1', session: 's1', email: 'a@example.invalid', zone: 'America/Chicago', current: async () => true, now: () => Date.parse('2026-11-29T18:00:00Z') };
  const execute = createAgentTools({ config, sheets, sheetTools })(actor, {}, {});
  const result = await execute('leer_agenda_hoja', { desde: '2026-11-29', hasta: '2026-11-29' });
  assert.equal(result.estado, 'no_disponible', 'no es un problema de conexión: no agrega el aviso de Mis conexiones');
  assert.equal(result.permisoDeGoogle, 'correcto');
  assert.match(result.nota, /No le pidas volver a autorizar/);
  assert.match(result.nota, /pestaña «Agenda»/);
});

test('las preguntas de precio y garantía se contestan con lo que sabe el Coach, con el contexto de producto', async () => {
  let sent;
  const ask = createWaKnowledge({ env: { OPENAI_API_KEY: 'clave-de-prueba' },
    knowledge: question => 'CATALOGO: olla de prueba, precio de lista $999, garantía de por vida. Pregunta: ' + question,
    fetcher: async (_url, init) => { sent = JSON.parse(init.body); return Response.json({ choices: [{ message: { content: 'La olla de prueba está en $999 de lista y tiene garantía de por vida.' } }] }); } });
  const answer = await ask({ text: '¿Cuánto cuesta la olla y qué garantía tiene?' });
  assert.match(answer, /\$999/);
  assert.ok(sent.messages.some(m => m.content.includes('garantía de por vida')), 'el modelo recibe el catálogo');
  assert.ok(sent.messages.some(m => /nunca lo inventes/.test(m.content)));
  assert.equal(await createWaKnowledge({ env: {}, knowledge: () => '' })({ text: 'Hola' }), null, 'sin clave no contesta');
});

test('en WhatsApp, lo que el agente pasa al Coach ya no termina en «Puedes decir…»', async () => {
  const user = { _id: 'owner1', email: 'vendedora@example.com', name: 'Ana Prueba' };
  const config = waInboxConfig({ COACH_WA_INBOX_ENABLED: '1', COACH_WA_INBOX_SELLERS: user.email, COACH_WA_INBOX_PHONE: '12025550111',
    TWILIO_ACCOUNT_SID: 'AC' + '1'.repeat(32), TWILIO_AUTH_TOKEN: 'firma-ficticia-para-pruebas' }, key);
  const bindings = { findOne: query => ({ lean: async () => ({ _id: 'owner1', contact: query.contact, zone: 'America/Chicago' }) }),
    exists: async () => true, updateOne: async () => ({ matchedCount: 1 }) };
  const asked = [];
  const inbox = createCoachWaInbox({ config, bindings, jobs: {}, transport: {}, validate: () => true, getUser: async () => user, eligible: async () => true,
    myDay: () => null, agent: async () => null, coach: async ({ text }) => { asked.push(text); return 'La garantía es de por vida.'; } });
  const reply = await inbox.talk('13125550199', '¿Qué garantía tienen las ollas?');
  assert.equal(reply.text, 'La garantía es de por vida.');
  assert.deepEqual(asked, ['¿Qué garantía tienen las ollas?']);
  const fixed = await inbox.talk('13125550199', 'A quién le marco');
  assert.notEqual(fixed.text, 'La garantía es de por vida.', 'las frases fijas siguen igual');
});

test('la imagen de la vista previa es ligera y cuadrada para que WhatsApp la muestre nítida', () => {
  const path = new URL('../public/coach/assets/brand/tec-share-square.jpg', import.meta.url);
  assert.ok(statSync(path).size < 300 * 1024, 'menos de 300 KB');
  for (const page of ['index.html', 'login/index.html', 'planes/index.html']) {
    const html = readFileSync(new URL('../public/coach/' + page, import.meta.url), 'utf8');
    assert.match(html, /og:image" content="https:\/\/totalelitecoaching\.com\/coach\/assets\/brand\/tec-share-square\.jpg/, page);
    assert.match(html, /og:image:width" content="800"/, page);
    assert.match(html, /og:image:height" content="800"/, page);
  }
});
