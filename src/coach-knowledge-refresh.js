// Revisión semanal de la página oficial de Royal Prestige (decisión de Agustín, 6-dic-2026).
// Una vez por semana el servidor lee garantía, devoluciones, pagos, consejos y fichas de productos, y los compara con
// lo que sabe el Coach. Si algo cambió y la página se leyó bien, el Coach usa lo nuevo desde ese momento (sin reiniciar)
// y se le avisa a Agustín qué cambió. Si la página sale rara (vacía, cortada, otro formato) no se cambia nada y también
// se avisa. Cada mes recuerda la lista de precios si no tiene fecha o tiene más de 90 días.
import mongoose from 'mongoose';

export const REFRESH_EVERY_MS = 7 * 24 * 3600 * 1000;
export const PRICE_REMINDER_EVERY_MS = 30 * 24 * 3600 * 1000;
export const PRICE_LIST_MAX_AGE_DAYS = 90;

// min: el mínimo de piezas que tiene que traer la página (las cifras del 25-oct-2026, con margen).
export const OFFICIAL_SOURCES = [
  { file: 'royalprestige_garantia_site.json', label: 'la garantía', list: 'secciones', key: 'titulo', min: 39 },
  { file: 'tec_returns_us.json', label: 'la política de devolución', text: 'contenido', must: ['60 días', '20 días'] },
  { file: 'royalprestige_pagos_site.json', label: 'las formas de pago', list: 'metodos_pago', key: 'nombre', min: 4 },
  { file: 'royalprestige_consejos_site.json', label: 'los consejos de uso y cuidado', list: 'consejos', key: 'pregunta', min: 15 },
  { file: 'royalprestige_productos_site.json', label: 'las fichas de productos', list: 'productos', key: 'titulo', min: 49 }
];

const schema = new mongoose.Schema({ _id: String, doc: mongoose.Schema.Types.Mixed, changedAt: Date, checkedAt: Date,
  report: mongoose.Schema.Types.Mixed, priceReminderAt: Date }, { versionKey: false, minimize: false });
const Store = mongoose.models.CoachKnowledgeLive || mongoose.model('CoachKnowledgeLive', schema, 'tec_knowledge_live');
const STATE = 'estado';

// Lo que cuenta para comparar: el contenido, no la hora en que se leyó.
const content = doc => { const { metadata, ...rest } = doc || {}; return JSON.stringify(rest); };
const items = (source, doc) => (Array.isArray(doc?.[source.list]) ? doc[source.list] : []);

export function validateOfficial(source, doc, current) {
  if (!doc || typeof doc !== 'object') return 'la página no devolvió nada';
  if (source.text) {
    const text = String(doc[source.text] || '');
    const missing = (source.must || []).filter(part => !text.includes(part));
    if (missing.length) return 'no encontré «' + missing.join('», «') + '»';
    if (current && text.length < String(current[source.text] || '').length * 0.6) return 'el texto salió mucho más corto que antes';
    return '';
  }
  const list = items(source, doc);
  if (list.length < source.min) return 'traje ' + list.length + ' de al menos ' + source.min;
  if (current && list.length < items(source, current).length * 0.8) return 'traje ' + list.length + ' y antes había ' + items(source, current).length;
  if (list.some(item => !String(item?.[source.key] || '').trim())) return 'hay piezas sin título';
  return '';
}

// «1 cambió (Power Blender Max), 1 nueva (…)»: para que Agustín entienda sin abrir nada.
export function describeChange(source, before, after) {
  if (source.text) return 'cambió el texto';
  const map = doc => new Map(items(source, doc).map(item => [String(item[source.key]).trim(), JSON.stringify(item)]));
  const old = map(before), now = map(after);
  const added = [...now.keys()].filter(key => !old.has(key));
  const removed = [...old.keys()].filter(key => !now.has(key));
  const changed = [...now.keys()].filter(key => old.has(key) && old.get(key) !== now.get(key));
  const part = (count, one, many, names) => count ? count + ' ' + (count === 1 ? one : many) + ' (' + names.slice(0, 3).join(', ') + (names.length > 3 ? '…' : '') + ')' : '';
  return [part(changed.length, 'cambió', 'cambiaron', changed), part(added.length, 'nueva', 'nuevas', added),
    part(removed.length, 'ya no está', 'ya no están', removed)].filter(Boolean).join(', ') || 'cambió el formato';
}

export function priceListNotice(info, now = Date.now()) {
  const since = Date.parse(info?.vigente_desde || '');
  if (!Number.isFinite(since)) return 'Tu lista de precios no tiene fecha: mándame la lista 2026 al público para ponérsela.';
  const days = Math.floor((now - since) / 86400000);
  return days > PRICE_LIST_MAX_AGE_DAYS ? 'Tu lista de precios tiene ' + days + ' días: ¿hay una más nueva?' : '';
}

export function createKnowledgeRefresh({ fetchers, apply, current, notify, priceInfo = () => null, store = Store,
  now = Date.now, log = console.warn, sources = OFFICIAL_SOURCES }) {
  let running = false;
  let lastPush = null;

  async function liveDocs() {
    const docs = await store.find({ _id: { $in: sources.map(source => source.file) } }).lean();
    return Object.fromEntries(docs.filter(row => row.doc).map(row => [row._id, row.doc]));
  }

  // Al arrancar: el Coach vuelve a usar lo último que la revisión aprobó.
  async function load() {
    const docs = await liveDocs();
    return Object.keys(docs).length ? apply(docs) : { applied: [] };
  }

  async function check({ force = false } = {}) {
    if (running) return null;
    running = true;
    try {
      const state = await store.findById(STATE).lean();
      const at = now();
      if (!force && state?.checkedAt && at - new Date(state.checkedAt).getTime() < REFRESH_EVERY_MS) return null;
      const live = await liveDocs();
      const changed = [], problems = [];
      for (const source of sources) {
        const before = live[source.file] || current(source.file);
        let doc;
        try { doc = await fetchers[source.file](); }
        catch (error) { problems.push({ label: source.label, reason: 'no pude abrir la página (' + String(error?.status || error?.name || 'error').slice(0, 30) + ')' }); continue; }
        const invalid = validateOfficial(source, doc, before);
        if (invalid) { problems.push({ label: source.label, reason: invalid }); continue; }
        if (content(doc) === content(before)) continue;
        changed.push({ label: source.label, summary: describeChange(source, before, doc) });
        await store.updateOne({ _id: source.file }, { $set: { doc, changedAt: new Date(at) } }, { upsert: true });
        live[source.file] = doc;
      }
      if (changed.length) apply(live);
      let price = '';
      const remindedAt = state?.priceReminderAt ? new Date(state.priceReminderAt).getTime() : 0;
      if (at - remindedAt >= PRICE_REMINDER_EVERY_MS) price = priceListNotice(priceInfo(), at);
      const report = { at: new Date(at).toISOString(), changed, problems, price };
      await store.updateOne({ _id: STATE }, { $set: { checkedAt: new Date(at), report, ...(price ? { priceReminderAt: new Date(at) } : {}) } }, { upsert: true });
      if (changed.length || problems.length || price) {
        lastPush = pushText(report);
        await notify({ text: whatsappText(report), push: lastPush }).catch(() => null);
      }
      if (changed.length || problems.length) log('[saber] Revisión de la página oficial:', JSON.stringify({ changed: changed.map(c => c.label), problems: problems.map(p => p.label) }));
      return report;
    } finally { running = false; }
  }

  return { load, check, tick: () => check().catch(error => log('[saber] Revisión pendiente:', String(error?.name || 'error').slice(0, 40))),
    pushMessage: () => lastPush || { title: 'Tu Coach de TEC', body: 'Revisé la página oficial de Royal Prestige.' } };
}

// El aviso del teléfono se ve con la pantalla bloqueada: solo qué cambió, sin detalles.
export function pushText(report) {
  const parts = [];
  if (report.changed.length) parts.push('Cambió en la página oficial: ' + report.changed.map(c => c.label).join(', ') + '. El Coach ya usa lo nuevo.');
  if (report.problems.length) parts.push('No pude leer bien ' + report.problems.map(p => p.label).join(', ') + '; sigo con lo anterior.');
  if (report.price) parts.push(report.price);
  return { title: 'Tu Coach de TEC', body: parts.join(' ').slice(0, 230) };
}

export function whatsappText(report) {
  const lines = ['Tu Coach de TEC: revisé la página oficial de Royal Prestige.'];
  for (const change of report.changed) lines.push('• Cambió ' + change.label + ': ' + change.summary + '.');
  if (report.changed.length) lines.push('El Coach ya usa lo nuevo.');
  for (const problem of report.problems) lines.push('• No pude leer bien ' + problem.label + ' (' + problem.reason + '); sigo con lo anterior.');
  if (report.price) lines.push('• ' + report.price);
  return lines.join('\n');
}
