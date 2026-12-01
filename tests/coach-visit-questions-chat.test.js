import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

function load() {
  const store = new Map();
  const listeners = {};
  const window = { addEventListener: (name, fn) => { listeners[name] = fn; } };
  const context = { window, document: { addEventListener() {}, hidden: false, createElement() { throw new Error('no debe crear tarjetas'); } },
    sessionStorage: { getItem: key => store.get(key) ?? null, setItem: (key, value) => store.set(key, value) }, setTimeout, console };
  vm.runInNewContext(readFileSync(new URL('../public/coach/visit-questions.js', import.meta.url), 'utf8'), context);
  return window.TecVisitQuestions;
}
const tick = ms => new Promise(resolve => setTimeout(resolve, ms));

test('Jorge pregunta los datos de la visita en un mensaje del chat, sin tarjeta fija, y no los repite', async () => {
  const messages = [];
  let pending = { items: [{ id: 'v1', host: 'Ana López', questions: [{ ask: '¿Cómo terminó la visita?' }, { ask: '¿Su teléfono?' }], waiting: [] }],
    news: [{ id: 'v1', host: 'Ana López', lines: ['Encuesta guardada.'], questions: 2 }] };
  const request = async (url, options) => {
    if (url.endsWith('/pending')) return pending;
    if (url.endsWith('/answer')) return { understood: true, saved: ['Venta anotada.'], questions: [{ ask: '¿Su teléfono?' }], waiting: [] };
    return {};
  };
  const visit = load().init({ accountId: 'a1', request, addMessage: text => messages.push(text), openChat() {}, forms: [{}] });
  await tick(20);
  assert.equal(messages[0], 'Listo, revisé tu demo con Ana López. Ya guardé: Encuesta guardada.');
  assert.match(messages[1], /^Para terminar tu visita con Ana López me faltan 2 datos:\n1\. ¿Cómo terminó la visita\?\n2\. ¿Su teléfono\?\nContéstame con un audio/);
  await visit.refresh();
  assert.equal(messages.length, 2, 'las mismas preguntas no se repiten');
  const reply = await visit.answer('Hubo venta');
  assert.equal(reply, 'Guardé: Venta anotada.');
  await tick(80);
  assert.match(messages[2], /me falta 1 dato:\n¿Su teléfono\?/, 'lo que falta se pregunta después de la respuesta');
});
