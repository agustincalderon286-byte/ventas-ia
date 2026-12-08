// Confirmar con «sí» (7-dic-2026): solo un sí limpio confirma; «sí, pero…», «espera» o un dato nuevo no.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { explicitYes, explicitNo } from '../src/coach-voice-confirm.js';
import { directVoiceInstructions } from '../src/coach-direct-voice.js';

test('solo un «sí» claro confirma', () => {
  for (const yes of ['Sí', 'sí.', 'Sí, confírmalo', 'confírmala', 'dale', 'Sí por favor', 'ok', 'agéndala', 'guarda la ficha', 'confirma la cita', 'sí, todo bien', 'Claro que sí', 'Listo, hazlo'])
    assert.equal(explicitYes(yes), true, yes);
  for (const not of ['sí, pero a las 2', 'espera', 'no', 'sí pero mejor el jueves', 'cámbiala a las 5', 'sí a las 3', '¿qué cita?', 'sí, otra cosa', 'confirma la cita de Rosa', 'todavía no', ''])
    assert.equal(explicitYes(not), false, not);
  for (const no of ['No', 'no gracias', 'olvídalo', 'cancélala', 'mejor no']) assert.equal(explicitNo(no), true, no);
  for (const other of ['no, fue de 1,500', 'no contestó', 'sí']) assert.equal(explicitNo(other), false, other);
});

test('en la llamada de la app la voz lee lo que va a hacer y pasa el «sí» al Coach; sin vista previa sigue el botón', () => {
  const preview = directVoiceInstructions({ voiceConfirm: true });
  assert.match(preview, /pregúntale «¿lo confirmo\?»/);
  assert.match(preview, /consultar_coach con exactamente «sí, confírmalo»/);
  assert.match(preview, /No le pidas que abra la app ni que toque un botón/);
  assert.doesNotMatch(preview, /el botón de confirmar está ahí/);
  assert.match(directVoiceInstructions({}), /el botón de confirmar está ahí/);
  // En la línea telefónica (para después) sigue el teclado.
  assert.match(directVoiceInstructions({ channel: 'phone', voiceConfirm: true }), /marcadas en el teclado/);
});

test('está conectado: el chat pasa el «sí» al plan (vista previa) y la llamada lo activa por cuenta', () => {
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.match(connections, /if \(explicitYes\(args\.text\)\) \{ const confirmedPlan = await runPlan\(\{\.\.\.args,voiceConfirm:true,legacyFocus:''\}\)/);
  assert.match(connections, /if \(preview && body\?\.coachPlanVersion === 1 && /);
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /voiceConfirmFor: user => typeof coachPreviewAllowed === "function" && coachPreviewAllowed\(user\?\.email\)/);
  const seller = fs.readFileSync(new URL('../src/coach-agent-seller.js', import.meta.url), 'utf8');
  assert.match(seller, /confírmala con el botón'\+\(preview \? ', o dime «sí»\.' : '\.'\)/);
  const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  assert.match(app, /const text = plainCoachText\(content\);/, 'sin asteriscos en el chat');
});
