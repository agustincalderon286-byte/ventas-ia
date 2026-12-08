// El Coach que busca por su cuenta (vista previa, 7-dic-2026): busca con sus propias palabras y nunca dice un precio sin fuente.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { runCoachSearchAgent, unverifiedAmounts, moneyIn } from '../src/coach-search-agent.js';
import { buildCoachKnowledgeContext } from '../src/knowledge/coach-knowledge.js';

const payload = { model: 'm', reasoning_effort: 'low', stream: true, messages: [{ role: 'system', content: 'BIBLIOTECA TEC: OLLA DE PRESION DE 10 LITROS {"Precio":1499}' }, { role: 'user', content: 'precio olla, chocolatera y extractor' }] };
function fakeModel(replies) {
  const sent = [];
  const fetcher = async (url, init) => {
    const body = JSON.parse(init.body);
    sent.push(body);
    const message = replies.shift();
    return { ok: true, json: async () => ({ choices: [{ message }] }) };
  };
  return { fetcher, sent };
}
const call = (id, name, consulta) => ({ id, type: 'function', function: { name, arguments: JSON.stringify({ consulta }) } });

test('busca lo que le falta con sus propias palabras y contesta con lo que encontró', async () => {
  const { fetcher, sent } = fakeModel([
    { content: null, tool_calls: [call('1', 'buscar_en_tec', 'precio chocolatera'), call('2', 'buscar_en_tec', 'precio juicer')] },
    { content: 'Olla de presión de 10 litros: $1,499. Chocolatera: $599. Extractor de jugos: $' + moneyIn(buildCoachKnowledgeContext('precio extractor de jugos'))[0].toLocaleString('en-US') + '.' }
  ]);
  const seen = [];
  const result = await runCoachSearchAgent({ payload, apiKey: 'k', fetcher, asked: 'precio olla, chocolatera y extractor',
    search: q => buildCoachKnowledgeContext(q), guide: () => '', onSearch: (tool, q) => seen.push(q) });
  assert.ok(result, 'contesta');
  assert.match(result.content, /Chocolatera: \$599/);
  assert.deepEqual(seen, ['precio chocolatera', 'precio juicer']);
  assert.equal(sent[0].stream, undefined, 'las búsquedas no van en streaming');
  assert.equal(sent[0].tools.length, 2);
  assert.match(sent[0].messages.at(-1).content, /BÚSQUEDA PROPIA/);
  assert.equal(sent[1].messages.filter(m => m.role === 'tool').length, 2, 'el modelo ve lo que encontró');
});

test('un precio que no leyó no sale: se le pide corregir y, si insiste, contesta el Coach de siempre', async () => {
  const fixedOnce = fakeModel([{ content: 'La chocolatera cuesta $650.' }, { content: 'La olla cuesta $1,499; la chocolatera no la encontré.' }]);
  const ok = await runCoachSearchAgent({ payload, apiKey: 'k', fetcher: fixedOnce.fetcher, search: () => '', guide: () => '', log: () => {} });
  assert.equal(ok.content, 'La olla cuesta $1,499; la chocolatera no la encontré.');
  assert.match(fixedOnce.sent[1].messages.at(-1).content, /importes que no leíste en la biblioteca \(\$650\)/);
  const stubborn = fakeModel([{ content: 'Cuesta $650.' }, { content: 'Cuesta $650.' }]);
  assert.equal(await runCoachSearchAgent({ payload, apiKey: 'k', fetcher: stubborn.fetcher, search: () => '', guide: () => '', log: () => {} }), null);
  const broken = async () => ({ ok: false, status: 500 });
  assert.equal(await runCoachSearchAgent({ payload, apiKey: 'k', fetcher: broken, search: () => '', guide: () => '', log: () => {} }), null, 'si falla, contesta el de siempre');
});

test('sumas de paquete y estimados de la regla de TEC sí se permiten', () => {
  const evidence = '{"Precio":1499} {"Precio":599} {"Precio":899}';
  assert.deepEqual(unverifiedAmounts('Paquete: $2,997. Con impuesto y envío estimados: $3,446.55. Mensualidad estimada: $172.33.', evidence), []);
  assert.deepEqual(unverifiedAmounts('El paquete sale en $2,500.', evidence), [2500]);
  assert.deepEqual(unverifiedAmounts('Con enganche de $300.', evidence, 'si da $300 de enganche'), [], 'lo que dijo el vendedor se puede repetir');
});

test('está conectado solo para la vista previa, con su propia caché y un interruptor para apagarlo', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const buscadorCoach = modoChat === "coach" && coachVistaPrevia && !teamChatContext && String\(process\.env\.COACH_SEARCH_AGENT \|\| ""\)\.toLowerCase\(\) !== "off";/);
  assert.match(server, /\.\.\.\(buscadorCoach \? \{ buscadorCoach: 1 \} : \{\}\),/);
  assert.match(server, /if \(buscadorCoach\) \{\n\s+const busqueda = await runCoachSearchAgent\(/);
  assert.match(server, /if \(!respuestaIA\) \{\n\s+if \(shouldStreamResponse\) \{\n\s+openAiPayload\.stream = true;/);
});

test('la guía dice quién enseña cada cosa (Alex Dey, Adrián Olmedo) y el asistente la puede buscar', async () => {
  const { createSalesGuide } = await import('../src/coach-sales-guide.js');
  const guide = createSalesGuide();
  const caro = guide('El cliente dice que está caro');
  assert.match(caro, /Fuente: 12 Cierres de Ventas Más Poderosos — Alex Dey\. Cuando lo uses, di que lo enseña Alex Dey\./);
  assert.match(caro, /Fuente: Puntos Finos de Venta — Adrián Olmedo/, 'los puntos finos de Olmedo también salen con «está caro»');
  assert.match(guide('los cierres de Alex Day'), /Alex Dey/, 'aunque el dictado lo escriba «Day»');
  assert.match(guide('¿Qué enseña Olmedo?'), /Adrián Olmedo/);
  assert.ok(caro.length > 30000, 'los 12 cierres caben completos');
  const tools = fs.readFileSync(new URL('../src/coach-agent-tools.js', import.meta.url), 'utf8');
  assert.match(tools, /tool\('buscar_guia_y_lideres','library',/);
  assert.match(tools, /tool\('buscar_en_tec','library',/);
  const seller = fs.readFileSync(new URL('../src/coach-agent-seller.js', import.meta.url), 'utf8');
  assert.match(seller, /const previewSources=\['catalog','departure','desk','material','library'\];/, 'solo en la vista previa');
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /guide: consulta => guiaVentasCoach\(consulta\) \+ guiaLideresCoach\(consulta, \{ enhanced: true \}\) \}/);
});
