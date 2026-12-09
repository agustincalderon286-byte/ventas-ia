import { COACH_FINANCING_RULE } from './coach-financing.js';
import { installmentRates } from '../public/coach/order-calculator.js';

// El Coach que busca por su cuenta (decisión de Agustín, 7-dic-2026; primero solo en su cuenta).
// Antes, el código decidía con reglas qué parte de la biblioteca veía el modelo: si una regla fallaba (por ejemplo,
// «olla» dejaba fuera la chocolatera), el modelo nunca veía el dato y decía «no tengo precio verificado».
// Ahora el modelo recibe lo mismo de siempre como punto de partida y, además, herramientas para buscar en la
// biblioteca de TEC con las palabras que él elija, varias veces, hasta encontrarlo (como lo hace Muse).
// La regla dura queda al final, sobre la respuesta: ningún precio puede salir si no lo leyó en la biblioteca.

export const SEARCH_TOOLS = Object.freeze([
  { type: 'function', function: {
    name: 'buscar_en_tec',
    description: 'Busca en la biblioteca oficial de TEC: lista de precios, fichas de producto, garantías, devoluciones, cancelación, formas de pago, cuidado y recetas. ' +
      'Puedes llamarla varias veces: con otras palabras, con un sinónimo (extractor / juicer, licuadora / blender), con el código (CO0101) o un producto por búsqueda.',
    parameters: { type: 'object', additionalProperties: false, properties: { consulta: { type: 'string', description: 'Qué buscar, en pocas palabras. Ej.: «precio chocolatera», «garantía Power Blender Max».' } }, required: ['consulta'] }
  } },
  { type: 'function', function: {
    name: 'buscar_guia_y_lideres',
    description: 'Busca en la guía de ventas del equipo (cierres, objeciones, citas, reclutamiento, plan de negocio) y en lo que enseñan los líderes de Master Legacy Talk (quién es quién, sus lecciones con el enlace al minuto).',
    parameters: { type: 'object', additionalProperties: false, properties: { consulta: { type: 'string', description: 'El tema o el nombre del líder. Ej.: «objeción está caro», «Adrián Olmedo».' } }, required: ['consulta'] }
  } }
]);

export const SEARCH_RULES = [
  'BÚSQUEDA PROPIA: además de los documentos de arriba tienes herramientas para buscar en la biblioteca de TEC.',
  'Si lo que te piden no está completo en los documentos (por ejemplo, piden tres precios y solo ves uno), búscalo tú con buscar_en_tec: un producto por búsqueda, y si no aparece prueba otra palabra, un sinónimo o el código antes de rendirte.',
  'Nunca digas que no tienes un precio, una garantía o un dato sin haberlo buscado al menos dos veces con palabras distintas.',
  'Los precios de catálogo salen de los documentos o de tus búsquedas. ' + COACH_FINANCING_RULE,
  'Para objeciones, cierres, referidos, reclutamiento o un líder (Adrián Olmedo, Alex Dey…), busca con buscar_guia_y_lideres antes de contestar y usa lo que enseñan: la frase lista para decir, quién la enseña y, si hay, el enlace al minuto. Nada de consejos genéricos.',
  'No le cuentes al vendedor cómo buscaste: contesta directo con lo que encontraste.'
].join('\n');

const MAX_ROUNDS = 5;
const MAX_CALLS = 8;
const clean = (value, max) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);

// Cantidades en dólares que aparecen en un texto («$1,499», «"Precio": "399"»).
export function moneyIn(text) {
  const found = [];
  const source = String(text || '');
  for (const match of source.matchAll(/\$\s?(\d{1,3}(?:,\d{3})+|\d+)(?:\.(\d{1,2}))?/g)) found.push(Number(match[1].replace(/,/g, '') + (match[2] ? '.' + match[2] : '')));
  for (const match of source.matchAll(/"?precio"?\s*[:=]\s*"?\$?\s?(\d{1,3}(?:,\d{3})+|\d+)(?:\.(\d{1,2}))?/gi)) found.push(Number(match[1].replace(/,/g, '') + (match[2] ? '.' + match[2] : '')));
  return found.filter(Number.isFinite);
}

// Lo que se permite decir: los precios leídos, sus sumas (paquetes) y los estimados de la regla de TEC
// Incluye los pagos que salen de aplicar la tabla a las bases o a los totales estimados.
export function allowedAmounts(evidence, asked = '') {
  const base = [...new Set(moneyIn(evidence).filter(n => n > 0))].slice(0, 40);
  const prices = [...new Set(base)].sort((a, b) => b - a).slice(0, 10);
  const sums = new Set(base);
  const limit = Math.min(prices.length, 8);
  for (let mask = 1; mask < (1 << limit); mask++) {
    let total = 0;
    for (let i = 0; i < limit; i++) if (mask & (1 << i)) total += prices[i];
    sums.add(Math.round(total * 100) / 100);
  }
  const allowed = new Set();
  const factors = [1, 1.1, 1.05, 1.15, 0.1, 0.05, 0.15,
    ...Object.values(installmentRates).flatMap(rate => [1, 1.05, 1.1, 1.15].map(total => rate * total / 10000))];
  for (const value of sums) for (const factor of factors) allowed.add(value * factor);
  for (const value of moneyIn(asked)) allowed.add(value);
  return [...allowed];
}

export function unverifiedAmounts(answer, evidence, asked = '') {
  const allowed = allowedAmounts(evidence, asked);
  return [...new Set(moneyIn(answer))].filter(amount => amount > 0 && !allowed.some(ok => Math.abs(ok - amount) <= Math.max(1, ok * 0.005)));
}

// search(consulta) → texto de la biblioteca · guide(consulta) → texto de la guía y los líderes.
// Devuelve { content, searches } o null si algo falla (entonces contesta el Coach de siempre).
export async function runCoachSearchAgent({ payload, search, guide, apiKey = process.env.OPENAI_API_KEY, fetcher = fetch, onSearch = () => {}, asked = '', timeoutMs = 45000, log = console.warn }) {
  if (!apiKey || !payload?.messages?.length) return null;
  const { stream, ...base } = payload;
  const messages = [...base.messages, { role: 'system', content: SEARCH_RULES }];
  let evidence = messages.filter(m => m.role === 'system').map(m => String(m.content || '')).join('\n');
  const searches = [];
  let calls = 0;
  const ask = async (extra = {}) => {
    const response = await fetcher('https://api.openai.com/v1/chat/completions', {
      method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + apiKey },
      body: JSON.stringify({ ...base, messages, tools: SEARCH_TOOLS, ...extra }), signal: AbortSignal.timeout(timeoutMs)
    });
    if (!response.ok) throw Object.assign(new Error('modelo ' + response.status), { status: response.status });
    const data = await response.json();
    return data?.choices?.[0]?.message || null;
  };
  try {
    for (let round = 0; round < MAX_ROUNDS; round++) {
      const last = round === MAX_ROUNDS - 1 || calls >= MAX_CALLS;
      const message = await ask(last ? { tool_choice: 'none' } : { tool_choice: 'auto' });
      if (!message) return null;
      const toolCalls = Array.isArray(message.tool_calls) ? message.tool_calls : [];
      if (!toolCalls.length) {
        let content = typeof message.content === 'string' ? message.content.trim() : '';
        if (!content) return null;
        // La regla dura: un precio que no salió de la biblioteca no se dice. Se le pide corregir una vez.
        let wrong = unverifiedAmounts(content, evidence, asked);
        if (wrong.length) {
          messages.push({ role: 'assistant', content }, { role: 'system', content: 'Tu respuesta trae importes que no leíste en la biblioteca (' + wrong.map(n => '$' + n.toLocaleString('en-US')).join(', ') +
            '). Corrígela usando solo los precios que leíste o que buscaste. Si un precio no aparece, dilo así; no lo calcules ni lo supongas.' });
          const fixed = await ask({ tool_choice: 'none' });
          content = typeof fixed?.content === 'string' ? fixed.content.trim() : '';
          wrong = content ? unverifiedAmounts(content, evidence, asked) : ['sin respuesta'];
          if (wrong.length) { log('[buscador] La respuesta traía importes sin fuente; contesta el Coach de siempre.'); return null; }
        }
        return { content, searches };
      }
      messages.push({ role: 'assistant', content: message.content || null, tool_calls: toolCalls });
      for (const call of toolCalls) {
        calls += 1;
        let query = '';
        try { query = clean(JSON.parse(call.function?.arguments || '{}').consulta, 160); } catch {}
        let result = '';
        if (!query) result = 'Falta la consulta.';
        else if (calls > MAX_CALLS) result = 'Ya buscaste suficiente: contesta con lo que tienes.';
        else {
          searches.push({ tool: call.function?.name, query });
          onSearch(call.function?.name, query);
          try {
            result = call.function?.name === 'buscar_guia_y_lideres' ? String(await guide(query) || '') : String(await search(query) || '');
          } catch { result = ''; }
          result = result.trim() ? result.slice(0, call.function?.name === 'buscar_guia_y_lideres' ? 40000 : 9000) : 'No encontré nada con «' + query + '». Prueba con otra palabra, un sinónimo o el código.';
          evidence += '\n' + result;
        }
        messages.push({ role: 'tool', tool_call_id: call.id, content: result });
      }
    }
    return null;
  } catch (error) {
    log('[buscador] No se pudo completar la búsqueda (' + String(error?.status || error?.name || 'error').slice(0, 30) + '); contesta el Coach de siempre.');
    return null;
  }
}
