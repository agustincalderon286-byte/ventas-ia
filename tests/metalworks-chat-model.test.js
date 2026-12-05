import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { METALWORKS_CHAT_MODEL, requestMetalworksResponse } from '../src/metalworks-crm.js';

const reply = text => ({ output: [{ type: 'message', content: [{ type: 'output_text', text }] }] });
const body = { max_output_tokens: 240, reasoning: { effort: 'low' }, text: { verbosity: 'low', format: { type: 'text' } },
  input: [{ role: 'user', content: 'Cliente de prueba: necesito un barandal de 10 pies en Cicero' }] };

test('los dos chats del CRM usan gpt-6.1-terra, el reemplazo de gpt-5-mini que se retira el 11 de diciembre', () => {
  assert.equal(METALWORKS_CHAT_MODEL, 'gpt-6.1-terra');
  const source = readFileSync(new URL('../src/metalworks-crm.js', import.meta.url), 'utf8');
  assert.ok(!/["']gpt-5-mini["']/.test(source), 'ningún chat pide el modelo que se retira');
  assert.equal(source.match(/requestMetalworksResponse\(\{/g)?.length, 2, 'los dos chats pasan por la misma llamada');
});

test('una respuesta normal manda el modelo nuevo y las mismas opciones', async () => {
  const sent = [];
  const fetchImpl = async (url, init) => { sent.push({ url, body: JSON.parse(init.body), auth: init.headers.Authorization }); return Response.json(reply('Con gusto, ¿me das tu teléfono?')); };
  const { response, data } = await requestMetalworksResponse(body, { apiKey: 'clave-de-prueba', fetchImpl });
  assert.equal(response.status, 200);
  assert.equal(data.output[0].content[0].text, 'Con gusto, ¿me das tu teléfono?');
  assert.equal(sent.length, 1);
  assert.equal(sent[0].url, 'https://api.openai.com/v1/responses');
  assert.equal(sent[0].body.model, 'gpt-6.1-terra');
  assert.deepEqual(sent[0].body.reasoning, { effort: 'low' });
  assert.equal(sent[0].auth, 'Bearer clave-de-prueba');
});

test('si OpenAI rechaza «respuestas breves», reintenta una vez sin esa opción en vez de dar la respuesta fija', async () => {
  const sent = [];
  const fetchImpl = async (_url, init) => {
    sent.push(JSON.parse(init.body));
    return sent.length === 1
      ? Response.json({ error: { code: 'unsupported_parameter', param: 'text.verbosity', message: 'no' } }, { status: 400 })
      : Response.json(reply('Listo.'));
  };
  const { response, data } = await requestMetalworksResponse(body, { apiKey: 'k', fetchImpl });
  assert.equal(response.status, 200);
  assert.equal(data.output[0].content[0].text, 'Listo.');
  assert.equal(sent.length, 2);
  assert.deepEqual(sent[1].text, { format: { type: 'text' } });
  assert.deepEqual(sent[1].reasoning, { effort: 'low' }, 'lo demás no cambia');
});

test('si rechaza el nivel de razonamiento, reintenta sin él; cualquier otro error no se reintenta', async () => {
  let calls = 0;
  const reasoning = async () => (++calls === 1 ? Response.json({ error: { param: 'reasoning.effort' } }, { status: 400 }) : Response.json(reply('Ok.')));
  const retried = await requestMetalworksResponse(body, { apiKey: 'k', fetchImpl: reasoning });
  assert.equal(retried.response.status, 200);
  assert.equal(calls, 2);
  let other = 0;
  const failing = async () => { other++; return Response.json({ error: { code: 'model_not_found', param: 'model' } }, { status: 404 }); };
  const failed = await requestMetalworksResponse(body, { apiKey: 'k', fetchImpl: failing });
  assert.equal(failed.response.status, 404);
  assert.equal(other, 1);
});
