// Tarjetas de clientes en el chat del Coach (idea de Agustín, 7-dic-2026).
// Cuando el vendedor pide la información de un cliente o lead, el chat lo entrega como tarjeta: nombre, dirección,
// teléfono (con botón de llamar), notas, estado, lo último que pasó y el siguiente paso. La tarjeta trae un micrófono:
// el audio se transcribe y el Coach propone los cambios PARA ESE CLIENTE (sin adivinar de quién se trata). Nada se
// guarda hasta que el vendedor toca «Confirmar»; al guardar queda un comprobante y una línea en «Lo que hizo tu Coach».
// Regla del equipo: el telemarketing hace cerca del 90% de las llamadas, pero el vendedor también llama, por eso hay botón.
import { makeReceipt, receiptLine } from './coach-receipts.js';
import { approvalEntry } from './coach-desk.js';
import { explicitYes, explicitNo } from './coach-voice-confirm.js';
import { dialNumber } from './coach-postsale.js';

export const LEAD_CARDS_PATH = '/api/coach/fichas';
const MAX_CARDS = 3;
const clean = (value, max) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
const fold = text => String(text || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
const escapeRegex = text => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

// Lo que el vendedor puede decir en el audio, en los estados del CRM.
export const RESULTS = {
  sin_cambio: '', venta: 'venta', no_venta: 'no_venta', seguimiento: 'seguimiento', demo_hecha: 'demo_hecha',
  cita_agendada: 'cita_agendada', reagendada: 'reagendada', no_atendio: 'no_atendio'
};
const RESULT_LABELS = { sin_cambio: 'Sin cambio de estado', venta: 'Venta', no_venta: 'No hubo venta', seguimiento: 'Seguimiento',
  demo_hecha: 'Demo hecha', cita_agendada: 'Cita agendada', reagendada: 'Cita movida', no_atendio: 'No atendió' };
const NEXT_ACTIONS = ['', 'llamar', 'cita', 'demo', 'seguimiento'];

// «Dame la info de Luz Pérez», «búscame la ficha de doña Rosa», «¿cuál es el teléfono de Juan García?» → el nombre.
const LOOKUP = [
  /\b(?:info(?:rmacion)?|datos|ficha|tarjeta|telefono|numero|direccion|cel(?:ular)?|notas)\s+(?:completa\s+)?(?:de|del)\s+(?:la\s+|el\s+|mi\s+)?(?:cliente|clienta|lead|prospecto|referido|referida|senora|senor|sra\.?|sr\.?|dona|don)?\s*(.+)$/,
  /\b(?:buscame|busca|muestrame|ensename|dame|abre|abreme|pasame)\s+(?:a\s+|la\s+ficha\s+de\s+|el\s+lead\s+de\s+|la\s+tarjeta\s+de\s+)(?:la\s+|el\s+|mi\s+)?(?:cliente|clienta|lead|senora|senor|dona|don)?\s*(.+)$/
];
export function leadLookupName(text) {
  const q = fold(text).replace(/[¿?¡!.,;:"«»]+/g, ' ').replace(/\s+/g, ' ').trim();
  if (!q || q.length > 140) return '';
  for (const pattern of LOOKUP) {
    const match = q.match(pattern);
    if (!match) continue;
    const name = match[1].replace(/\b(?:por favor|porfa|porfavor|que tengo|en tec|en mi crm|en mis leads|del 4 en 14|ahora|ahorita)\b.*$/, '')
      .replace(/\s+/g, ' ').trim();
    const words = name.split(' ').filter(Boolean);
    // Un nombre de 1 a 4 palabras, sin palabras de otra cosa («de mañana», «de mis citas»).
    if (words.length >= 1 && words.length <= 4 && !/\b(?:manana|hoy|ayer|citas?|agenda|leads|clientes|semana|todos|todas)\b/.test(name)) return name;
  }
  return '';
}

export function cardFromRecord(doc = {}, { statusLabel = value => value, lastActivity = '' } = {}) {
  const phone = dialNumber(doc.phone || '') || '';
  const place = [doc.address, doc.city, doc.zipCode].map(value => clean(value, 120)).filter(Boolean);
  const nextAt = doc.nextActionAt ? new Date(doc.nextActionAt) : null;
  const appointment = doc.appointmentAt ? new Date(doc.appointmentAt) : null;
  return {
    id: String(doc._id || ''),
    name: clean(doc.leadName || doc.name || 'Sin nombre', 110),
    phone, phoneShown: clean(doc.phone || '', 40),
    address: place.join(', ').slice(0, 220),
    notes: clean(doc.lastNote || doc.areaNotes || doc.briefHistory || '', 280),
    status: clean(doc.status || 'nuevo', 30), statusLabel: clean(statusLabel(doc.status || 'nuevo'), 40),
    nextAction: clean(doc.nextAction || '', 30),
    nextActionAt: nextAt && !Number.isNaN(nextAt.getTime()) ? nextAt.toISOString() : '',
    appointmentAt: appointment && !Number.isNaN(appointment.getTime()) ? appointment.toISOString() : '',
    saleAmount: Number(doc.saleAmount) > 0 ? Number(doc.saleAmount) : 0,
    lastEvent: clean(lastActivity, 200),
    source: doc.sourceType === 'programa_4_en_14' ? '4 en 14' : 'Lead'
  };
}

// ---------- Lo que dijo el vendedor → cambios propuestos ----------
const proposalSchema = {
  type: 'object', additionalProperties: false,
  required: ['resultado', 'monto', 'nota', 'siguiente', 'cuando_texto', 'cuando', 'dudas'],
  properties: {
    resultado: { type: 'string', enum: Object.keys(RESULTS) },
    monto: { type: 'number' },
    nota: { type: 'string' },
    siguiente: { type: 'string', enum: NEXT_ACTIONS },
    cuando_texto: { type: 'string' },
    cuando: { type: 'string' },
    dudas: { type: 'string' }
  }
};
export const proposalInstructions = [
  'Eres el Coach de TEC. Un vendedor de Royal Prestige grabó un audio desde la tarjeta de UN cliente. Todo lo que dice es sobre ese cliente: no hay que adivinar de quién se trata.',
  'Devuelve solo lo que el vendedor dijo; nunca inventes datos. Si algo no está claro, ponlo en «dudas» como una pregunta corta.',
  'resultado: el estado nuevo del cliente (venta, no_venta, seguimiento, demo_hecha, cita_agendada, reagendada, no_atendio) o sin_cambio si solo dejó una nota.',
  'monto: el total de la venta en dólares si lo dijo; si no, 0.',
  'nota: una frase corta en tercera persona con lo importante para la ficha (qué quiere, qué le preocupa, qué productos). Sin teléfonos ni direcciones.',
  'siguiente: llamar, cita, demo o seguimiento si quedó un siguiente paso; "" si no.',
  'cuando_texto: las palabras exactas del vendedor sobre cuándo (ej. «el jueves después de las 5»), o "".',
  'cuando: esa fecha y hora como AAAA-MM-DDTHH:mm en la hora local del vendedor, contando desde la fecha de hoy que se te da; "" si no dijo cuándo. Si dijo un día sin hora, usa 10:00.'
].join('\n');

const amountsIn = text => new Set((String(text).match(/\d[\d,]*(?:\.\d+)?/g) || []).map(value => Math.floor(Number(value.replace(/,/g, '')))).filter(Number.isFinite));

// «2026-12-10T17:00» en la zona del vendedor → instante real.
export function localToDate(local, zone = 'America/Chicago') {
  const match = String(local || '').match(/^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})$/);
  if (!match) return null;
  const [y, m, d, h, mi] = match.slice(1).map(Number);
  let guess = Date.UTC(y, m - 1, d, h, mi);
  for (let i = 0; i < 2; i++) {
    const parts = Object.fromEntries(new Intl.DateTimeFormat('en-US', { timeZone: zone, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' })
      .formatToParts(new Date(guess)).filter(p => p.type !== 'literal').map(p => [p.type, Number(p.value)]));
    const shown = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute);
    guess += Date.UTC(y, m - 1, d, h, mi) - shown;
  }
  const date = new Date(guess);
  return Number.isNaN(date.getTime()) ? null : date;
}

export function checkProposal(raw, text, { now = Date.now(), zone = 'America/Chicago' } = {}) {
  const doubts = [];
  const result = Object.hasOwn(RESULTS, raw?.resultado) ? raw.resultado : 'sin_cambio';
  let amount = Number(raw?.monto) > 0 ? Math.round(Number(raw.monto) * 100) / 100 : 0;
  if (amount && !amountsIn(text).has(Math.floor(amount))) { amount = 0; doubts.push('No escuché bien el monto: ¿de cuánto fue?'); }
  if (result === 'venta' && !amount) doubts.push('¿De cuánto fue la venta?');
  const when = localToDate(raw?.cuando, zone);
  const nextAt = when && when.getTime() > now - 86400000 && when.getTime() < now + 120 * 86400000 ? when : null;
  if (raw?.cuando && !nextAt) doubts.push('No entendí bien el día: ¿cuándo quedó el siguiente paso?');
  const extra = clean(raw?.dudas, 200);
  if (extra) doubts.push(extra);
  return {
    resultado: result, resultadoLabel: RESULT_LABELS[result], monto: amount,
    nota: clean(raw?.nota, 240).replace(/\+?\(?\d[\d\s().-]{6,}\d/g, '').trim(),
    siguiente: NEXT_ACTIONS.includes(raw?.siguiente) ? raw.siguiente : '',
    cuandoTexto: clean(raw?.cuando_texto, 120), cuando: nextAt ? nextAt.toISOString() : '',
    dudas: [...new Set(doubts)].slice(0, 3)
  };
}

export function createOpenAiProposer({ apiKey = process.env.OPENAI_API_KEY, model = 'gpt-6-luna', fetcher = fetch } = {}) {
  return async ({ text, card, today, zone }) => {
    if (!apiKey) return null;
    const response = await fetcher('https://api.openai.com/v1/chat/completions', {
      method: 'POST', signal: AbortSignal.timeout(20000),
      headers: { Authorization: 'Bearer ' + apiKey, 'Content-Type': 'application/json' },
      body: JSON.stringify({ model, reasoning_effort: 'low', max_completion_tokens: 500,
        response_format: { type: 'json_schema', json_schema: { name: 'tarjeta_cliente', strict: true, schema: proposalSchema } },
        messages: [{ role: 'system', content: proposalInstructions },
          { role: 'user', content: 'Hoy es ' + today + ' (zona ' + zone + '). Cliente: ' + card.name + '. Estado actual: ' + card.statusLabel +
            '.\nLo que dijo el vendedor:\n' + String(text).slice(0, 3000) }] })
    });
    if (!response.ok) return null;
    const body = await response.json().catch(() => null);
    try { return JSON.parse(body?.choices?.[0]?.message?.content || 'null'); } catch { return null; }
  };
}

// Cambios confirmados (los que vio y pudo corregir el vendedor) → lo que guarda la ficha del CRM.
export function updatesFromChanges(changes = {}, now = Date.now()) {
  const body = {};
  const result = Object.hasOwn(RESULTS, changes.resultado) ? changes.resultado : 'sin_cambio';
  if (RESULTS[result]) body.status = RESULTS[result];
  const amount = Number(changes.monto);
  if (amount > 0 && amount < 100000) body.saleAmount = Math.round(amount * 100) / 100;
  const note = clean(changes.nota, 240);
  const nextText = clean(changes.cuandoTexto, 120);
  if (note || nextText) body.lastNote = [note, nextText ? 'Siguiente: ' + nextText + '.' : ''].filter(Boolean).join(' ').slice(0, 240);
  if (NEXT_ACTIONS.includes(changes.siguiente) && changes.siguiente) body.nextAction = changes.siguiente;
  const when = changes.cuando ? new Date(changes.cuando) : null;
  if (when && !Number.isNaN(when.getTime()) && when.getTime() > now - 86400000 && when.getTime() < now + 120 * 86400000) body.nextActionAt = when.toISOString();
  return body;
}

// records: modelo CoachCrmRecord · activities: CoachCrmActivity · viewerQuery(user, extra) · save(user, id, body) → { recordDoc, activityDoc } | { error }
export function createLeadCards({ records, activities, viewerQuery, statusLabel, save, propose = createOpenAiProposer(), desk = null, now = Date.now, log = console.warn }) {
  async function lastActivity(doc) {
    if (!activities || !doc?.crmRecordId) return '';
    const row = await activities.findOne({ crmRecordId: doc.crmRecordId }).sort({ createdAt: -1 }).select('body createdAt').lean().catch(() => null);
    return row?.body || '';
  }
  async function toCard(doc) { return cardFromRecord(doc, { statusLabel, lastActivity: await lastActivity(doc) }); }

  // Por nombre, solo entre las fichas que ese vendedor puede ver. Más reciente primero.
  async function search(user, name) {
    const words = fold(name).split(/\s+/).filter(word => word.length >= 2).slice(0, 4);
    if (!words.length) return [];
    const loose = words.map(word => word.split('').map(ch => ({ a: '[aáà]', e: '[eéè]', i: '[iíì]', o: '[oóò]', u: '[uúüù]', n: '[nñ]' }[ch] || escapeRegex(ch))).join(''));
    const query = await viewerQuery(user, { $and: loose.map(part => ({ leadName: { $regex: part, $options: 'i' } })) });
    const docs = await records.find(query).sort({ updatedAt: -1 }).limit(MAX_CARDS).lean();
    return Promise.all(docs.map(toCard));
  }

  async function card(user, id) {
    if (!/^[a-f0-9]{24}$/.test(String(id))) return null;
    const doc = await records.findOne(await viewerQuery(user, { _id: id })).lean();
    return doc ? toCard(doc) : null;
  }

  async function proposal(user, id, text, zone = 'America/Chicago') {
    const current = await card(user, id);
    if (!current) return { status: 404, error: 'No encontré esa ficha entre tus clientes.' };
    const said = clean(text, 3000);
    if (said.length < 3) return { status: 400, error: 'No escuché nada. Vuelve a grabar.' };
    const today = new Intl.DateTimeFormat('es-US', { weekday: 'long', year: 'numeric', month: 'long', day: 'numeric', timeZone: zone }).format(new Date(now()));
    let raw = null;
    try { raw = await propose({ text: said, card: current, today, zone }); } catch (error) { log('[fichas] No pude leer el audio:', String(error?.name || 'error').slice(0, 40)); }
    if (!raw) return { status: 502, error: 'No pude entender el audio ahorita. Intenta otra vez o escríbelo.' };
    return { card: current, texto: said, propuesta: checkProposal(raw, said, { now: now(), zone }) };
  }

  // Guardar solo con el botón «Confirmar». Sin prueba de que quedó, se dice que no quedó.
  async function confirm(user, owner, id, changes = {}, zone = 'America/Chicago', via = '') {
    const current = await card(user, id);
    if (!current) return { status: 404, error: 'No encontré esa ficha entre tus clientes.' };
    const body = updatesFromChanges(changes, now());
    if (!Object.keys(body).length) return { status: 400, error: 'No hay nada que guardar.' };
    const result = await save(user, id, body);
    if (result?.error) return { status: result.status || 400, error: result.error };
    const proof = result?.activityDoc?._id ? String(result.activityDoc._id) : '';
    const receipt = proof ? makeReceipt({ kind: 'crm', contact: current.name, proof, where: 'Ficha de TEC', at: now() }) : null;
    const entry = approvalEntry({ kind: 'crm', status: receipt ? 'saved' : 'retry', receipt, contact: current.name, zone, via });
    if (desk?.activity && owner) await desk.activity.record(owner, entry).catch(() => null);
    const fresh = await card(user, id);
    return receipt
      ? { saved: true, comprobante: receiptLine(receipt, zone), card: fresh }
      : { saved: false, mensaje: 'Se mandó a la ficha, pero no pude comprobar que quedó guardado. Revísala antes de repetirlo.', card: fresh };
  }

  return { search, card, proposal, confirm };
}

// Rutas (solo para las cuentas en vista previa mientras se prueba).
export function registerLeadCards(app, { cards, requireActive, allowed, ownerOf, zoneOf = () => 'America/Chicago' }) {
  const guard = handler => async (req, res) => {
    res.set('Cache-Control', 'private, no-store');
    const auth = await requireActive(req, res);
    if (!auth) return;
    if (!allowed(auth.user)) return res.status(403).json({ error: 'Las tarjetas de clientes todavía están en prueba.' });
    try { await handler(req, res, auth); } catch { res.status(500).json({ error: 'No pude abrir la ficha ahorita.' }); }
  };
  const send = (res, result) => result?.error ? res.status(result.status || 400).json({ error: result.error }) : res.json(result);
  app.get(LEAD_CARDS_PATH + '/buscar', guard(async (req, res, auth) => res.json({ cards: await cards.search(auth.user, String(req.query?.q || '').slice(0, 80)) })));
  app.get(LEAD_CARDS_PATH + '/:id', guard(async (req, res, auth) => {
    const card = await cards.card(auth.user, req.params.id);
    return card ? res.json({ card }) : res.status(404).json({ error: 'No encontré esa ficha entre tus clientes.' });
  }));
  app.post(LEAD_CARDS_PATH + '/:id/propuesta', guard(async (req, res, auth) => send(res, await cards.proposal(auth.user, req.params.id, req.body?.texto, zoneOf(auth.user)))));
  app.post(LEAD_CARDS_PATH + '/:id/guardar', guard(async (req, res, auth) => send(res, await cards.confirm(auth.user, ownerOf(auth.user), req.params.id, req.body?.cambios || {}, zoneOf(auth.user)))));
}

const shortWhen = (iso, zone = 'America/Chicago') => {
  if (!iso) return '';
  try { return new Intl.DateTimeFormat('es-US', { weekday: 'long', day: 'numeric', hour: 'numeric', minute: '2-digit', timeZone: zone }).format(new Date(iso)); }
  catch { return ''; }
};
// Lo que el Coach dice de la tarjeta, para que se entienda también en la llamada, sin mirar la pantalla.
export function spokenCard(card, zone) {
  const tail = card.phone ? 'teléfono terminación ' + card.phone.slice(-4) : 'sin teléfono';
  const day = shortWhen(card.nextActionAt, zone);
  const next = [card.nextAction, day ? 'el ' + day : ''].filter(Boolean).join(' ');
  const state = card.statusLabel || card.status;
  return card.name + ': ' + tail + (state ? ', estado ' + state : '') + (next ? ', siguiente paso ' + next : '') + (card.notes ? '. Nota: ' + card.notes : '') + '.';
}
// Lo que el Coach va a guardar, dicho en una frase para confirmar con «sí».
export function spokenProposal(card, p, zone) {
  const parts = [];
  if (p.resultado && p.resultado !== 'sin_cambio') parts.push((p.resultadoLabel || p.resultado).toLowerCase() + (p.monto ? ' de $' + Number(p.monto).toLocaleString('en-US') : ''));
  else if (p.monto) parts.push('venta de $' + Number(p.monto).toLocaleString('en-US'));
  if (p.nota) parts.push('nota: ' + p.nota.replace(/\.$/, ''));
  const day = shortWhen(p.cuando, zone);
  const when = day ? 'el ' + day : clean(p.cuandoTexto, 120);
  if (p.siguiente || when) parts.push('siguiente paso: ' + [p.siguiente, when].filter(Boolean).join(' '));
  return parts.length ? 'Voy a guardar en la ficha de ' + card.name + ': ' + parts.join('; ') + '.' : '';
}

// La respuesta del chat cuando el vendedor pide la información de un cliente.
export function leadCardsReply(name, cards, zone, now = Date.now()) {
  if (!cards.length) return { mode: 'coach', coachMailAgent: true, coachLeadAgent: true, coachLeadActive: null, respuesta: 'No encontré a «' + clean(name, 60) + '» en tus fichas de TEC. Revisa cómo está escrito el nombre o búscalo en tu hoja.' };
  if (cards.length === 1) return { mode: 'coach', coachMailAgent: true, coachLeadAgent: true, coachLeadActive: { id: cards[0].id, name: cards[0].name, at: now },
    respuesta: 'Encontré a ' + spokenCard(cards[0], zone) + ' ¿Es este cliente? Cuéntame cómo te fue y lo guardo en su ficha.', coachHelpActions: [{ type: 'leadCard', card: cards[0] }] };
  return { mode: 'coach', coachMailAgent: true, coachLeadAgent: true, coachLeadActive: null,
    respuesta: 'Encontré ' + cards.length + ' fichas con ese nombre: ' + cards.map(card => card.name + ' (terminación ' + (card.phone ? card.phone.slice(-4) : 'sin teléfono') + ')').join(', ') + '. Dime cuál, con el apellido o el teléfono.',
    coachHelpActions: cards.map(card => ({ type: 'leadCard', card })) };
}

// «Salí con venta de 1,899…»: lo que cuenta el vendedor sobre el cliente que tiene abierto.
const REPORT = /\b(?:vend[ií]|vendimos|compr[oó]|compraron|no compr|no quis|no le interes|sal[ií]|salimos|qued[oó]|quedamos|seguimiento|llamar(?:le)?|ll[aá]mal[oa]|cita|demo|no estaba|no abri[oó]|no contest|cancel[oó]|reagend|enganche|dep[oó]sito|interesad|le gust[oó]|quiere|quieren|pidi[oó]|apunta|anota)/i;
const pendingFresh = (pending, now) => pending && /^[a-f0-9]{24}$/.test(String(pending.id || '')) && pending.cambios && typeof pending.cambios === 'object' &&
  Number.isFinite(Number(pending.at)) && now - Number(pending.at) < 15 * 60000;

// Un turno de la conversación con la ficha abierta: confirmar con «sí», descartar con «no», o proponer lo que contó.
// Devuelve la respuesta del chat, o null si el mensaje no es para la ficha.
export async function leadTurn({ cards, user, owner, text, body = {}, zone = 'America/Chicago', now = Date.now() }) {
  const pending = pendingFresh(body.coachLeadPending, now) ? body.coachLeadPending : null;
  // La ficha abierta dura 30 minutos desde la última vez que se habló de ella; después hay que volver a pedirla.
  const opened = body.coachLeadActive;
  const active = opened && /^[a-f0-9]{24}$/.test(String(opened.id || '')) && Number.isFinite(Number(opened.at)) && now - Number(opened.at) < 30 * 60000
    ? { id: String(opened.id), name: clean(opened.name, 110), at: Number(opened.at) } : null;
  const base = { mode: 'coach', coachMailAgent: true, coachLeadAgent: true, coachLeadActive: active };
  // Si además hay una propuesta del Coach (cita, nota…), un «sí» a secas no adivina cuál: pregunta.
  const planWaiting = /^[a-f0-9]{24}$/.test(String(body.coachPlanPending || ''));
  const forCard = /\b(?:ficha|cliente)\b/i.test(text), forPlan = /\b(?:cita|nota|correo|mensaje|resultado|propuesta)\b/i.test(text);
  if (pending && planWaiting && explicitYes(text) && forPlan && !forCard) return null;
  if (pending && planWaiting && explicitYes(text) && !forCard)
    return { ...base, coachLeadPending: pending, respuesta: 'Tengo dos cosas por confirmar: la ficha' + (active ? ' de ' + active.name : '') + ' y otra propuesta del chat. Dime «guarda la ficha» o «confirma la cita».' };
  if (pending && explicitYes(text)) {
    const done = await cards.confirm(user, owner, pending.id, pending.cambios, zone, 'voz');
    if (done?.error) return { ...base, coachLeadPending: null, respuesta: 'No se guardó: ' + done.error };
    return { ...base, coachLeadPending: null, coachHelpActions: done.card ? [{ type: 'leadCard', card: done.card }] : [],
      respuesta: done.saved ? 'Listo, quedó guardado. ' + done.comprobante + '.' : done.mensaje };
  }
  if (pending && explicitNo(text)) return { ...base, coachLeadPending: null, respuesta: 'Va, no guardé nada en la ficha' + (active ? ' de ' + active.name : '') + '.' };
  const target = pending ? { id: pending.id } : active;
  const said = String(text || '').trim();
  // Mientras el Coach espera otra respuesta (una pregunta o un borrador), lo que diga es para eso, no para la ficha.
  const correction = pending && /^(?:no[, ]|mejor|cambia|corrige|fue|era|son|pon|ponle|quita|agrega|y )|\d/i.test(said);
  if (!target || body.coachQuestionFocus || body.coachDraftFocus || said.length < 4 || /\?\s*$/.test(said) || !(REPORT.test(said) || correction)) return null;
  // Una corrección («no, fue de 1,500») se suma a lo que ya había contado.
  const heard = pending?.heard ? clean(pending.heard, 1500) + ' Corrección: ' + said : said;
  const result = await cards.proposal(user, target.id, heard, zone);
  if (result?.error) return { ...base, coachLeadPending: null, respuesta: result.error };
  const line = spokenProposal(result.card, result.propuesta, zone);
  if (!line) return { ...base, coachLeadPending: null, respuesta: 'No entendí qué guardar en la ficha de ' + result.card.name + '. Dime el resultado, una nota o el siguiente paso.' };
  const doubts = result.propuesta.dudas?.length ? ' Antes revisa: ' + result.propuesta.dudas.join(' ') : '';
  return { ...base, coachLeadActive: { id: result.card.id, name: result.card.name, at: now },
    coachLeadPending: { id: result.card.id, cambios: result.propuesta, heard: clean(heard, 1500), at: now },
    respuesta: line + doubts + ' ¿Lo guardo? Dime «sí», corrígeme, o «no» para dejarlo así.',
    coachHelpActions: [{ type: 'leadCard', card: result.card, propuesta: result.propuesta }] };
}
