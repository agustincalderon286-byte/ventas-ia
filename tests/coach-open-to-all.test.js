// Abrir a todos (6-dic-2026): «*» en las listas abre la pantalla nueva, la voz directa, el asistente, Calendar, la hoja,
// flyers y Maps, sin abrir Gmail ni Contactos (Google todavía no los aprueba).
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { directVoiceAllowed } from '../src/coach-direct-voice.js';
import { museStyleAllowed } from '../src/coach-chat-connect.js';
import { connectionConfig } from '../src/coach-connections.js';

const anyone = 'vendedor.nuevo@example.invalid';

test('«*» abre la voz directa y la pantalla nueva a cualquier vendedor; sin «*» sigue la lista', () => {
  assert.equal(directVoiceAllowed({ COACH_DIRECT_VOICE_EMAILS: '*' }, anyone), true);
  assert.equal(directVoiceAllowed({ COACH_DIRECT_VOICE_EMAILS: 'otro@example.invalid' }, anyone), false);
  assert.equal(directVoiceAllowed({ COACH_DIRECT_VOICE_EMAILS: '*' }, ''), false);
  assert.equal(museStyleAllowed({ COACH_MUSE_STYLE_EMAILS: '*' }, anyone), true);
  assert.equal(museStyleAllowed({ COACH_MUSE_STYLE_EMAILS: 'otro@example.invalid' }, anyone), false);
});

test('Calendar y el plan se abren a todos sin abrir Gmail ni Contactos', () => {
  const config = connectionConfig({
    COACH_CONNECTIONS_PILOT_EMAILS: 'piloto@example.invalid', COACH_CALENDAR_PILOT_EMAILS: '*', COACH_SHEETS_PILOT_EMAILS: '*',
    COACH_PLAN_PILOT_EMAILS: '*', COACH_CONTACTS_PILOT_EMAILS: 'piloto@example.invalid', COACH_AGENT_LOOP_EMAILS: '*', COACH_MARKETING_EMAILS: '*'
  });
  assert.deepEqual(config.pilot, ['piloto@example.invalid'], 'Gmail sigue solo en el piloto');
  assert.ok(config.calendarPilot.includes('*'));
  assert.ok(config.sheetsPilot.includes('*'));
  assert.deepEqual(config.planPilot, ['*']);
  assert.deepEqual(config.contactsPilot, ['piloto@example.invalid'], 'Contactos sigue solo en el piloto');
  assert.deepEqual(config.loopPilot, ['*']);
  assert.deepEqual(config.marketingPilot, ['*']);
  // Sin las listas nuevas, todo queda como antes.
  const before = connectionConfig({ COACH_CONNECTIONS_PILOT_EMAILS: 'piloto@example.invalid', COACH_PLAN_PILOT_EMAILS: 'plan@example.invalid' });
  assert.deepEqual(before.calendarPilot, ['piloto@example.invalid']);
  assert.deepEqual(before.contactsPilot, ['plan@example.invalid']);
});

test('la ubicación del teléfono también se abre con «*»', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /locationPilot: \[ "\*", normalizarEmail\(auth\.user\.email\) \]\.some\(item => marketingPilot\(process\.env\)\.includes\(item\)\)/);
});
