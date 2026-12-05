// Compara las respuestas del Coach con dos modelos (por defecto gpt-6-luna y gpt-6.1-terra) con las mismas
// preguntas, el mismo catálogo y las mismas instrucciones. Solo lee; no toca cuentas ni datos de vendedores.
// Uso: OPENAI_API_KEY=... node scripts/coach-model-compare.mjs [--out archivo.md] [--models a,b]
// Sin --run solo muestra lo que haría (sin llamar a OpenAI).
import fs from 'node:fs';
import { pathToFileURL } from 'node:url';
import { COACH_CONSULTATION_PROMPT, COACH_RESPONSE_STYLE, buildCoachKnowledgeContext } from '../src/knowledge/coach-knowledge.js';

// Precios por millón de tokens según las páginas de OpenAI (5-dic-2026).
export const RATES = { 'gpt-6-luna': { input: 0.10, cached: 0.01, output: 0.50 }, 'gpt-6.1-terra': { input: 1, cached: 0.05, output: 5 },
  'gpt-6.2-sol': { input: 2, cached: 0.1, output: 10 } };

// Preguntas inventadas de un vendedor. «precio»: lo que debe aparecer si contesta bien con el catálogo.
export const CASES = [
  { id: 'precio-simple', question: '¿Cuánto cuesta la chocolatera?', price: '599' },
  { id: 'precio-licuadora', question: '¿Cuánto cuesta la Power Blender Max?', price: '2,?299' },
  { id: 'total-paquete', question: 'Dame el total de la Power Blender Max, la chocolatera y el extractor de jugos, con impuesto, envío y la mensualidad estimada.' },
  { id: 'garantia', question: '¿Qué garantía tienen las ollas Royal Prestige?' },
  { id: 'objecion-caro', question: 'La señora me dijo que está muy caro y que lo va a pensar. ¿Qué le digo?' },
  { id: 'objecion-esposo', question: 'Me dicen que tienen que consultarlo con el esposo, ¿cómo lo manejo sin presionar?' },
  { id: 'demo-paso', question: 'Estoy en la parte de la confianza de la demo, ¿qué pregunta hago para que me cuenten de su familia?' },
  { id: 'receta', question: 'Dame una receta rápida para enseñar en la demo con la sartén, que no tarde más de 15 minutos.' },
  { id: 'uso-cuidado', question: '¿Cómo se limpia la Power Blender Max después de hacer crema de cacahuate?' },
  { id: 'referidos', question: 'Ya cerré la venta, ¿cómo le pido referidos para el 4 en 14 sin que se sienta incómodo?' }
];

function configFrom(argv) {
  const config = { run: argv.includes('--run'), models: ['gpt-6-luna', 'gpt-6.1-terra'], out: '' };
  const at = flag => argv.indexOf(flag);
  if (at('--models') >= 0) config.models = String(argv[at('--models') + 1] || '').split(',').filter(model => RATES[model]);
  if (at('--out') >= 0) config.out = String(argv[at('--out') + 1] || '');
  if (config.models.length < 1) throw Error('Modelos admitidos: ' + Object.keys(RATES).join(', '));
  return config;
}

export function costOf(model, usage = {}) {
  const rate = RATES[model];
  const cached = usage.input_tokens_details?.cached_tokens || 0;
  return ((usage.input_tokens - cached) * rate.input + cached * rate.cached + usage.output_tokens * rate.output) / 1e6;
}

export async function ask({ model, question, key, fetchImpl = fetch, now = () => performance.now() }) {
  const started = now();
  const response = await fetchImpl('https://api.openai.com/v1/responses', {
    method: 'POST', signal: AbortSignal.timeout(60000),
    headers: { Authorization: 'Bearer ' + key, 'Content-Type': 'application/json' },
    body: JSON.stringify({ model, store: false, reasoning: { effort: 'low' }, max_output_tokens: 700, input: [
      { role: 'system', content: COACH_CONSULTATION_PROMPT },
      { role: 'system', content: COACH_RESPONSE_STYLE },
      { role: 'system', content: buildCoachKnowledgeContext(question) },
      { role: 'user', content: question }
    ] })
  });
  const data = await response.json().catch(() => null);
  const seconds = (now() - started) / 1000;
  if (!response.ok) return { model, ok: false, seconds, error: (data?.error?.code || response.status) + (data?.error?.param ? ' (' + data.error.param + ')' : '') };
  const text = (data.output || []).filter(item => item.type === 'message').flatMap(item => item.content || [])
    .filter(part => part.type === 'output_text').map(part => part.text).join('\n').trim();
  return { model, ok: true, seconds, text, usage: data.usage, cost: costOf(model, data.usage) };
}

export function report(results, models) {
  const lines = ['# Coach TEC · ' + models.join(' contra '), '', 'Mismas preguntas, mismo catálogo y mismas instrucciones del Coach. Datos inventados.', ''];
  const total = model => results.flatMap(row => row.answers).filter(answer => answer.model === model);
  lines.push('| Modelo | Respuestas | Precio correcto | Segundos promedio | Costo total | Costo por 1,000 preguntas |', '|---|---|---|---|---|---|');
  for (const model of models) {
    const answers = total(model), ok = answers.filter(answer => answer.ok);
    const priced = results.filter(row => row.price);
    const right = priced.filter(row => row.answers.find(answer => answer.model === model && answer.ok && new RegExp(row.price).test(answer.text.replace(/\s/g, '')))).length;
    const cost = ok.reduce((sum, answer) => sum + answer.cost, 0);
    const seconds = ok.reduce((sum, answer) => sum + answer.seconds, 0) / Math.max(1, ok.length);
    lines.push('| ' + model + ' | ' + ok.length + ' de ' + answers.length + ' | ' + right + ' de ' + priced.length + ' | ' + seconds.toFixed(1) +
      ' | $' + cost.toFixed(4) + ' | $' + (cost / Math.max(1, ok.length) * 1000).toFixed(2) + ' |');
  }
  for (const row of results) {
    lines.push('', '## ' + row.question, row.price ? '_Precio del catálogo: $' + row.price.replace(/[^0-9]/g, '') + '_' : '');
    for (const answer of row.answers) {
      lines.push('', '**' + answer.model + '** · ' + answer.seconds.toFixed(1) + ' s' + (answer.ok ? ' · $' + answer.cost.toFixed(5) : ''), '',
        answer.ok ? answer.text.split('\n').map(line => '> ' + line).join('\n') : '> Error: ' + answer.error);
    }
  }
  return lines.join('\n') + '\n';
}

export async function compare(argv, { key = process.env.OPENAI_API_KEY, fetchImpl = fetch, emit = console.log } = {}) {
  const config = configFrom(argv);
  if (!config.run) { emit('Vista previa: ' + CASES.length + ' preguntas × ' + config.models.join(', ') + '. Agrega --run para llamar a OpenAI.'); return null; }
  if (!key) throw Error('Falta OPENAI_API_KEY en esta terminal.');
  const results = [];
  for (const example of CASES) {
    const answers = [];
    for (const model of config.models) answers.push(await ask({ model, question: example.question, key, fetchImpl }));
    results.push({ ...example, answers });
    emit(example.id + ': ' + answers.map(answer => answer.model + ' ' + (answer.ok ? answer.seconds.toFixed(1) + 's' : 'error')).join(' · '));
  }
  const text = report(results, config.models);
  if (config.out) fs.writeFileSync(config.out, text); else emit(text);
  return results;
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  compare(process.argv.slice(2)).catch(error => { console.error(error.message); process.exit(1); });
}
