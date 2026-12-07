// «Tu Coach trabajó por ti» (piloto COACH_PROACTIVE_EMAILS, decisión de Agustín 6-dic-2026).
// Cada mañana, a las 7:30 en la zona del vendedor, el Coach revisa solo sus cuentas (Mi día, la Agenda que llena el
// telemarketing, su hoja y su calendario) y le deja hasta 3 hallazgos con el trabajo que le conviene: no una ficha
// automática, sino lo que haría un buen gerente. Solo lee: no guarda ni manda nada. Cada hallazgo trae el pedido
// exacto que, con un toque en «Revisar», el Coach prepara en el chat (y el vendedor confirma con su botón, como siempre).
// Respeta cómo trabajan: no se confirman citas, no se escribe a clientes y las llamadas las hace el telemarketing.
import mongoose from 'mongoose';
import { randomBytes } from 'node:crypto';

export const PROACTIVE_PATH = '/api/coach/trabajo-del-coach';
export const PROACTIVE_KINDS = ['cita_sin_resultado', 'personas_sin_llamar', 'seguimiento_vencido', 'seguimiento_hoy', 'meta_semana', 'cita_proxima', 'exhibidor', 'revision_propia', 'otro'];
const RUN_AT = { hour: 7, minute: 30 };
// Tope para que un día con errores no siga gastando: una revisión por vendedor al día (más 2 a mano para probar).
const MANUAL_PER_DAY = 2;
const DAY = 24 * 3600 * 1000;

const itemSchema = new mongoose.Schema({ id: String, kind: String, title: String, why: String, ask: String, state: String }, { _id: false });
const workSchema = new mongoose.Schema({ _id: String, owner: String, day: String, status: String, items: [itemSchema], manual: Number,
  startedAt: Date, readyAt: Date, expireAt: { type: Date, index: { expires: 0 } } }, { versionKey: false });
const feedbackSchema = new mongoose.Schema({ _id: String, zone: String, used: { type: Map, of: Number }, dismissed: { type: Map, of: Number }, updatedAt: Date },
  { versionKey: false });
const WorkStore = mongoose.models.CoachProactiveWork || mongoose.model('CoachProactiveWork', workSchema);
const FeedbackStore = mongoose.models.CoachProactiveFeedback || mongoose.model('CoachProactiveFeedback', feedbackSchema);

const clean = (value, max) => String(value ?? '').replace(/\[\[[^\]]*\]\]/g, '').replace(/\+?\d[\d\s().-]{6,}\d/g, '')
  .replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
export const validZone = zone => { try { return zone && new Intl.DateTimeFormat('en-US', { timeZone: zone }).format() && zone; } catch { return ''; } };

export function localDay(at, zone) {
  const parts = new Intl.DateTimeFormat('en-CA', { timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
    .formatToParts(new Date(at));
  const part = type => parts.find(p => p.type === type).value;
  return { day: part('year') + '-' + part('month') + '-' + part('day'), hour: Number(part('hour')), minute: Number(part('minute')) };
}

// Lo que el Coach no debe volver a proponer: tipos que el vendedor descartó 2 veces o más sin usar ninguno.
export function avoidKinds(feedback) {
  const used = feedback?.used instanceof Map ? Object.fromEntries(feedback.used) : feedback?.used || {};
  const dismissed = feedback?.dismissed instanceof Map ? Object.fromEntries(feedback.dismissed) : feedback?.dismissed || {};
  return PROACTIVE_KINDS.filter(kind => (dismissed[kind] || 0) >= 2 && !(used[kind] > 0));
}

// Los seguimientos acordados para hoy (vista previa): se suma a «extra» para las cuentas que la tienen.
export const FOLLOWUP_TODAY = 'Seguimientos acordados para hoy: si una ficha tiene su seguimiento hoy (lo que el vendedor acordó con el cliente, por ejemplo «llamarle el jueves después de las 5»), ponla como hallazgo de tipo «seguimiento_hoy», con la hora acordada si está en sus notas, y con este pedido: «Tráeme la ficha de [nombre] con su botón para llamar y lo que acordamos». La llamada la hace su telemarketing o él, como él decida.';
// extra: lo que el vendedor pidió en «Avisos de tu Coach» (qué nunca avisarle y sus revisiones «avísame si…»).
export function proactiveInstructions({ name = '', today, avoid = [], extra = [] }) {
  return [
    'Eres el Coach de TEC de ' + (name || 'este vendedor') + ', vendedor de Royal Prestige. Hoy es ' + today + '. Estás trabajando por tu cuenta, antes de que él empiece su día: nadie te pidió nada.',
    'Revisa con tus herramientas: leer_mi_dia; leer_agenda_hoja de ayer a dentro de 2 días; buscar_referidos con seguimiento «vencidos» y «hoy»; consultar_agenda de hoy. Si algo falta conectar, no lo menciones.',
    'Busca máximo 3 cosas que de verdad le ayuden HOY, como lo haría un buen gerente. Ejemplos: una cita de la Agenda que ya pasó y no tiene resultado; referidos o fichas con seguimiento vencido que nadie ha llamado (propón pasárselos a su telemarketing); cuánto le falta para su meta de leads de la semana y una idea concreta; una cita de hoy o mañana que conviene preparar.',
    'Cómo trabajan sus vendedores: nunca confirman citas, no les escriben a clientes por WhatsApp, casi no llaman (las llamadas las hace su telemarketing) y no dan seguimiento con mensajes de agradecimiento. No propongas nada de eso.',
    ...(avoid.length ? ['El vendedor ya dijo que no le sirven estos tipos de hallazgo; no los propongas: ' + avoid.join(', ') + '.'] : []),
    ...extra,
    'Si no hay nada que valga la pena, devuelve la lista vacía: es mejor no molestarlo. No inventes datos.',
    'Para cada hallazgo: tipo (uno de: ' + PROACTIVE_KINDS.join(', ') + '); titulo (máximo 80 caracteres, concreto, con nombres, dirigido a él: «La cita de ayer con los López no tiene resultado»); porque (una frase, máximo 160 caracteres); pedido (lo que él le diría al Coach para que le prepare ese trabajo, en primera persona, máximo 240 caracteres: «Prepárame el resultado de la cita de ayer con los López para guardarlo en mi hoja»).',
    'Nunca escribas teléfonos, direcciones, correos ni marcadores como [[tel:…]]: solo nombres.',
    'Responde solo con JSON, sin texto antes ni después: {"hallazgos":[{"tipo":"…","titulo":"…","porque":"…","pedido":"…"}]}'
  ].join('\n');
}

export function parseFindings(text) {
  const raw = String(text || '');
  const start = raw.indexOf('{'), end = raw.lastIndexOf('}');
  if (start < 0 || end <= start) return null;
  let data;
  try { data = JSON.parse(raw.slice(start, end + 1)); } catch { return null; }
  if (!Array.isArray(data?.hallazgos)) return null;
  return data.hallazgos.slice(0, 3).map(item => ({
    id: randomBytes(6).toString('hex'),
    kind: PROACTIVE_KINDS.includes(item?.tipo) ? item.tipo : 'otro',
    title: clean(item?.titulo, 80), why: clean(item?.porque, 160), ask: clean(item?.pedido, 240), state: 'new'
  })).filter(item => item.title && item.ask);
}

// scan({ owner, email, name, zone, now }) → { text } con la respuesta del modelo (la arma coach-connections con las
// herramientas de solo lectura del asistente). notify(owner) manda el aviso al teléfono.
// prefs(owner) → lo que el vendedor eligió en «Avisos de tu Coach»: { off: tipos apagados, lines: texto para la revisión,
// phoneAllowed({hour,minute}) }. record(owner, items, status) deja la revisión en «Lo que hizo tu Coach».
export function createProactive({ scan, notify = async () => 0, works = WorkStore, feedback = FeedbackStore, now = Date.now, log = console.warn,
  prefs = async () => null, record = async () => false }) {
  const zoneOf = async owner => validZone((await feedback.findById(String(owner), 'zone').lean())?.zone) || 'America/Chicago';

  async function runFor(user, { manual = false } = {}) {
    const owner = String(user._id), zone = await zoneOf(owner), at = now();
    const { day, hour, minute } = localDay(at, zone);
    const _id = owner + ':' + day;
    if (!manual && (hour < RUN_AT.hour || (hour === RUN_AT.hour && minute < RUN_AT.minute))) return 'early';
    // Se aparta el día: si otra vuelta (u otro servidor) ya lo tomó, no se repite.
    if (manual) {
      const taken = await works.findOneAndUpdate({ _id, status: { $ne: 'running' }, $or: [{ manual: { $exists: false } }, { manual: { $lt: MANUAL_PER_DAY } }] },
        { $set: { status: 'running', startedAt: new Date(at), owner, day }, $inc: { manual: 1 } }, { new: true }).lean();
      if (!taken) {
        try { await works.create({ _id, owner, day, status: 'running', items: [], manual: 1, startedAt: new Date(at), expireAt: new Date(at + 8 * DAY) }); }
        catch { return 'busy'; }
      }
    } else {
      try { await works.create({ _id, owner, day, status: 'running', items: [], startedAt: new Date(at), expireAt: new Date(at + 8 * DAY) }); }
      catch { return 'done'; }
    }
    try {
      const chosen = await Promise.resolve().then(() => prefs(owner, user)).catch(() => null);
      const off = Array.isArray(chosen?.off) ? chosen.off.filter(kind => PROACTIVE_KINDS.includes(kind)) : [];
      const avoid = [...new Set([...avoidKinds(await feedback.findById(owner).lean()), ...off])];
      const result = await scan({ owner, email: String(user.email || '').toLowerCase(), name: String(user.name || '').trim().split(/\s+/)[0], zone, now: at, avoid, today: day,
        extra: Array.isArray(chosen?.lines) ? chosen.lines : [] });
      // Lo que apagó en «Avisos de tu Coach» no sale aunque el modelo lo proponga.
      const items = parseFindings(result?.text)?.filter(item => !off.includes(item.kind));
      if (!items) {
        await works.updateOne({ _id }, { $set: { status: 'failed', readyAt: new Date(now()) } });
        await Promise.resolve().then(() => record(owner, [], 'failed', user)).catch(() => false);
        return 'failed';
      }
      await works.updateOne({ _id }, { $set: { status: items.length ? 'ready' : 'empty', items, readyAt: new Date(now()) } });
      await Promise.resolve().then(() => record(owner, items, items.length ? 'ready' : 'empty', user)).catch(() => false);
      // El aviso al teléfono respeta su horario; la tarjeta en «Tu día» sale siempre.
      const quiet = typeof chosen?.phoneAllowed === 'function' && !chosen.phoneAllowed(localDay(now(), zone));
      if (items.length && !quiet) await notify(owner).catch(() => 0);
      return items.length ? 'ready' : 'empty';
    } catch (error) {
      log('[coach-trabajo] La revisión no terminó:', String(error?.name || 'error').slice(0, 40));
      await works.updateOne({ _id }, { $set: { status: 'failed', readyAt: new Date(now()) } }).catch(() => {});
      await Promise.resolve().then(() => record(owner, [], 'failed', user)).catch(() => false);
      return 'failed';
    }
  }

  // Una vuelta del reloj: revisa a los vendedores del piloto a quienes ya les toca. Uno a la vez, para no saturar.
  let running = false;
  async function tick(users) {
    if (running) return;
    running = true;
    try { for (const user of users) await runFor(user); }
    finally { running = false; }
  }

  async function today(owner, zone) {
    const valid = validZone(zone);
    if (valid) await feedback.updateOne({ _id: String(owner) }, { $set: { zone: valid, updatedAt: new Date(now()) } }, { upsert: true });
    const { day } = localDay(now(), valid || await zoneOf(owner));
    const doc = await works.findById(String(owner) + ':' + day).lean();
    return { day, status: doc?.status || 'pending', items: (doc?.items || []).filter(item => item.state === 'new')
      .map(({ id, kind, title, why, ask }) => ({ id, kind, title, why, ask })) };
  }

  async function mark(owner, day, itemId, action) {
    if (!/^\d{4}-\d{2}-\d{2}$/.test(day) || !/^[a-f0-9]{12}$/.test(itemId) || !['used', 'dismissed'].includes(action)) return false;
    const doc = await works.findOneAndUpdate({ _id: String(owner) + ':' + day, items: { $elemMatch: { id: itemId, state: 'new' } } },
      { $set: { 'items.$.state': action } }, { new: false }).lean();
    const item = doc?.items?.find(entry => entry.id === itemId);
    if (!item) return false;
    await feedback.updateOne({ _id: String(owner) }, { $inc: { [action + '.' + item.kind]: 1 }, $set: { updatedAt: new Date(now()) } }, { upsert: true });
    return true;
  }

  return { runFor, tick, today, mark, zoneOf };
}

export function registerProactive(app, { proactive, requireActive, allowed, switched = () => false }) {
  const own = handler => async (req, res) => {
    res.set('Cache-Control', 'private, no-store');
    const auth = await requireActive(req, res);
    if (!auth) return;
    const direct = auth.session?.accessMode === 'direct' || (!auth.session?.accessMode && auth.user.accountType !== 'seat');
    if (!direct || switched(req) || !allowed(auth.user) || req.get('X-TEC-Account-ID') !== String(auth.user._id)) return res.status(403).json({ error: 'No disponible.' });
    try { await handler(req, res, auth); } catch { res.status(500).json({ error: 'No pude revisar lo que te preparé. Intenta en un momento.' }); }
  };
  app.get(PROACTIVE_PATH, own(async (req, res, auth) => res.json(await proactive.today(auth.user._id, String(req.query.zone || '')))));
  app.post(PROACTIVE_PATH + '/marcar', own(async (req, res, auth) => {
    const ok = await proactive.mark(auth.user._id, String(req.body?.day || ''), String(req.body?.id || ''), String(req.body?.action || ''));
    res.status(ok ? 204 : 404).end();
  }));
  // Para probar sin esperar a mañana: el Coach revisa ahora (máximo 2 veces al día).
  app.post(PROACTIVE_PATH + '/ahora', own(async (req, res, auth) => {
    const result = await proactive.runFor(auth.user, { manual: true });
    res.json({ result, ...(await proactive.today(auth.user._id, '')) });
  }));
}
