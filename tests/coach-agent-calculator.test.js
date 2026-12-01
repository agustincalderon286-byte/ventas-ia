import assert from 'node:assert/strict';
import test from 'node:test';
import { runAgentLoop } from '../src/coach-agent-loop.js';
import { turnMicros } from '../src/coach-agent-budget.js';
import { calculatorRules, sellerInstructions } from '../src/coach-agent-seller.js';

test('el agente puede usar la calculadora de OpenAI y se cuentan sus sesiones', async () => {
  const bodies = [];
  const fetchImpl = async (_url, init) => {
    bodies.push(JSON.parse(init.body));
    return Response.json({ status: 'completed', usage: { input_tokens: 100, output_tokens: 20 }, output: [
      { type: 'code_interpreter_call', id: 'ci_1', container_id: 'cntr_1', code: 'print(3200*0.05)' },
      { type: 'message', content: [{ type: 'output_text', text: 'La mensualidad estimada es de $176.' }] }
    ] });
  };
  const hosted = [{ type: 'code_interpreter', container: { type: 'auto', memory_limit: '1g' } }];
  const result = await runAgentLoop({ model: 'gpt-6-luna', instructions: 'x', input: [{ role: 'user', content: '¿mensualidad de 3,200?' }],
    tools: [], execute: async () => ({}), hosted, fetchImpl, apiKey: 'clave-de-prueba' });
  assert.equal(result.text, 'La mensualidad estimada es de $176.');
  assert.deepEqual(bodies[0].tools, hosted);
  assert.equal(result.usage.containers, 1);
  const plain = await runAgentLoop({ model: 'gpt-6-luna', instructions: 'x', input: [], tools: [], execute: async () => ({}), fetchImpl, apiKey: 'clave-de-prueba' });
  assert.deepEqual(bodies[1].tools, [], 'sin activarla no se manda la calculadora');
  assert.equal(plain.usage.containers, 1, 'el conteo viene de lo que corrió el modelo');
});

test('cada sesión de la calculadora suma 3 centavos al presupuesto del vendedor', () => {
  const usage = { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0 };
  assert.equal(turnMicros('gpt-6-luna', { ...usage, containers: 2 }) - turnMicros('gpt-6-luna', usage), 60_000);
});

test('las instrucciones de la calculadora solo van cuando está activa y protegen los datos de contacto', () => {
  const base = { name: 'Ana', zone: 'America/Chicago', now: Date.parse('2026-11-30T15:00:00Z') };
  assert.ok(!sellerInstructions(base).includes('Calculadora:'));
  const on = sellerInstructions({ ...base, calculator: true });
  assert.ok(on.endsWith(calculatorRules));
  assert.match(calculatorRules, /no escribas nombres, teléfonos, direcciones ni correos/);
  assert.match(calculatorRules, /nunca inventes tasas de interés/);
});

test('la calculadora se puede activar solo para ciertos correos', async () => {
  const { connectionConfig } = await import('../src/coach-connections.js');
  assert.equal(connectionConfig({ COACH_AGENT_CODE: '1' }).codeTool, true);
  assert.deepEqual(connectionConfig({ COACH_AGENT_CODE: 'Vendedora@Example.com, mal' }).codeTool, ['vendedora@example.com']);
  assert.equal(connectionConfig({}).codeTool, false);
});

test('precios y productos pasan al Coach con catálogo; si además pide una acción, se queda con el asistente', async () => {
  const { catalogOnly } = await import('../src/coach-agent-seller.js');
  for (const q of ['¿Cuánto cuesta la Power Blender Max?', 'Dame el total de la Power Blender Max, la chocolatera y el extractor de jugos', '¿Qué garantía tienen las ollas?'])
    assert.ok(catalogOnly(q), q);
  for (const q of ['Mándale a Ana el precio de la olla por correo', 'Agenda una cita para enseñarle el purificador', '¿Qué citas tengo hoy?'])
    assert.ok(!catalogOnly(q), q);
});

test('la búsqueda en internet se cuenta, cuesta un centavo y la respuesta lleva sus fuentes', async () => {
  const bodies = [];
  const fetchImpl = async (_url, init) => {
    bodies.push(JSON.parse(init.body));
    return Response.json({ status: 'completed', usage: { input_tokens: 100, output_tokens: 20 }, output: [
      { type: 'web_search_call', id: 'ws_1', status: 'completed' },
      { type: 'message', content: [{ type: 'output_text', text: 'Mañana en Elgin hay 20% de lluvia.',
        annotations: [{ type: 'url_citation', url: 'https://weather.example.com/elgin?utm_source=openai' }] }] }
    ] });
  };
  const result = await runAgentLoop({ model: 'gpt-6-luna', instructions: 'x', input: [], tools: [], execute: async () => ({}),
    hosted: [{ type: 'web_search' }], fetchImpl, apiKey: 'clave-de-prueba' });
  assert.deepEqual(bodies[0].tools, [{ type: 'web_search' }]);
  assert.equal(result.usage.searches, 1);
  assert.equal(result.text, 'Mañana en Elgin hay 20% de lluvia.\n\nFuentes: https://weather.example.com/elgin');
  const base = { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0 };
  assert.equal(turnMicros('gpt-6-luna', { ...base, searches: 3 }) - turnMicros('gpt-6-luna', base), 30_000);
});

test('la búsqueda se prende aparte, nunca para precios de Royal Prestige ni con datos de clientes', async () => {
  const { connectionConfig } = await import('../src/coach-connections.js');
  const { webRules } = await import('../src/coach-agent-seller.js');
  assert.equal(connectionConfig({ COACH_AGENT_WEB: '1' }).webTool, true);
  assert.equal(connectionConfig({ COACH_AGENT_CODE: '1' }).webTool, false);
  const base = { name: 'Ana', zone: 'America/Chicago', now: Date.parse('2026-11-30T15:00:00Z') };
  assert.ok(sellerInstructions({ ...base, web: true }).endsWith(webRules));
  assert.match(webRules, /Nunca la uses para precios, garantías/);
  assert.match(webRules, /no escribas nombres, teléfonos, direcciones ni correos/);
});
