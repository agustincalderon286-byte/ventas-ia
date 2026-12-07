// Prueba de Terra (7-dic-2026): solo las cuentas de COACH_TERRA_EMAILS; todos los demás siguen con Luna.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { TEC_CHAT_MODEL, TEC_CHAT_MODEL_TRIAL, chatModelFor } from '../src/tec-chat-model.js';

test('Terra solo para las cuentas de la lista; sin la variable nada cambia', () => {
  assert.equal(TEC_CHAT_MODEL, 'gpt-6-luna');
  assert.equal(TEC_CHAT_MODEL_TRIAL, 'gpt-6.1-terra');
  const env = { COACH_TERRA_EMAILS: 'prueba@tec.test, otra@tec.test' };
  assert.equal(chatModelFor('Prueba@TEC.test', env), 'gpt-6.1-terra');
  assert.equal(chatModelFor('vendedor@tec.test', env), 'gpt-6-luna');
  assert.equal(chatModelFor('', env), 'gpt-6-luna');
  assert.equal(chatModelFor('prueba@tec.test', {}), 'gpt-6-luna');
  assert.equal(chatModelFor('cualquiera@tec.test', { COACH_TERRA_EMAILS: '*' }), 'gpt-6.1-terra');
  assert.equal(chatModelFor('prueba@tec.test', { ...env, COACH_TRIAL_CHAT_MODEL: 'gpt-6.2-sol' }), 'gpt-6.2-sol');
});

test('el chat usa el modelo de la cuenta, guarda aparte sus respuestas y si el de prueba falla contesta Luna', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const modeloChat = modoChat === "coach" \? chatModelFor\(coachAuth\?\.user\?\.email\) : TEC_CHAT_MODEL;/);
  assert.match(server, /\.\.\.\(modeloChat !== TEC_CHAT_MODEL \? \{ modeloChat \} : \{\}\)\n\s+\}/);
  assert.match(server, /model: modeloChat, reasoning_effort: "low",/);
  assert.match(server, /if \(!response\.ok\) \{\s+console\.warn\("\[modelo\] " \+ modeloChat[\s\S]{0,120}response = await pedirModeloChat\(\{ \.\.\.openAiPayload, model: TEC_CHAT_MODEL \}\);/);
});
