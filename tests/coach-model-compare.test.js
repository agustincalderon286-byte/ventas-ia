import assert from 'node:assert/strict';
import test from 'node:test';
import { CASES, compare, costOf, report } from '../scripts/coach-model-compare.mjs';

test('la comparación sin --run no llama a OpenAI', async () => {
  const lines = [];
  const out = await compare([], { key: '', fetchImpl: async () => { throw new Error('no debe llamar'); }, emit: line => lines.push(line) });
  assert.equal(out, null);
  assert.match(lines[0], /10 preguntas × gpt-6-luna, gpt-6.1-terra/);
});

test('con --run pregunta lo mismo a cada modelo con el catálogo y arma el reporte con precio, tiempo y costo', async () => {
  const bodies = [];
  const fetchImpl = async (_url, init) => {
    const body = JSON.parse(init.body);
    bodies.push(body);
    const price = body.input.at(-1).content.includes('chocolatera') ? 'La chocolatera cuesta $599.' : 'Respuesta de prueba.';
    return Response.json({ output: [{ type: 'message', content: [{ type: 'output_text', text: price }] }], usage: { input_tokens: 1000, output_tokens: 100 } });
  };
  const results = await compare(['--run'], { key: 'k', fetchImpl, emit: () => {} });
  assert.equal(bodies.length, CASES.length * 2);
  assert.deepEqual([...new Set(bodies.map(body => body.model))], ['gpt-6-luna', 'gpt-6.1-terra']);
  assert.ok(bodies.every(body => body.input[2].content.includes('BIBLIOTECA TEC')), 'cada pregunta lleva el catálogo');
  const text = report(results, ['gpt-6-luna', 'gpt-6.1-terra']);
  assert.match(text, /\| gpt-6-luna \| 10 de 10 \| 1 de 2 \|/);
  assert.equal(costOf('gpt-6.1-terra', { input_tokens: 1000, output_tokens: 100 }), (1000 * 1 + 100 * 5) / 1e6);
});
