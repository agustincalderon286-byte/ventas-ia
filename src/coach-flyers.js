// Flyers y publicaciones del Coach (piloto COACH_MARKETING_EMAILS).
// La IA de imágenes de OpenAI hace solo la foto de fondo, sin letras ni logos; el texto exacto (fecha, lugar,
// nombre del vendedor) lo pone TEC encima en el teléfono, para que nunca salga mal escrito.
// Estilo TEC (azul marino y rojo), «Distribuidor independiente» y nada de logos de otras marcas.
// Cada flyer se guarda 7 días y solo lo ve su dueño. Máximo FLYER_DAILY_LIMIT por vendedor al día (cuestan).
import mongoose from 'mongoose';
import { randomBytes } from 'node:crypto';

export const FLYER_PATH = '/api/coach/flyers/';
export const FLYER_KINDS = ['exhibidor', 'demo', 'reclutamiento', 'evento', 'promocion'];
export const FLYER_DAILY_LIMIT = 10;
const DAY = 24 * 60 * 60 * 1000;
// Si el servidor se reinició a media creación, el flyer no se queda «creándose» para siempre.
const STALE_MS = 4 * 60 * 1000;
const idPattern = /^[a-f0-9]{24}$/;

// La imagen guardada llega como Buffer, Uint8Array o Binary de MongoDB (con .lean()). Se copia solo su parte usada:
// el ArrayBuffer de fondo puede ser más grande (Node reparte memoria en bloques de 64 KB).
function bytes(value) {
  if (!value) return null;
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof Uint8Array) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  if (value._bsontype === 'Binary' && value.buffer instanceof Uint8Array) {
    const length = Number.isInteger(value.position) ? value.position : value.buffer.byteLength;
    return Buffer.from(value.buffer.buffer, value.buffer.byteOffset, length);
  }
  return null;
}

const schema = new mongoose.Schema({
  _id: String, owner: { type: String, index: true }, status: String, kind: String,
  fields: { titulo: String, fecha: String, lugar: String, detalles: String, contacto: String, vendedor: String },
  caption: String, image: Buffer, mime: String, createdAt: Date, expireAt: { type: Date, index: { expires: 0 } }
}, { versionKey: false });
const Store = mongoose.models.CoachFlyer || mongoose.model('CoachFlyer', schema);

const clean = (value, max) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
const emails = value => String(value || '').toLowerCase().split(',').map(item => item.trim()).filter(Boolean);
export const marketingPilot = env => emails(env.COACH_MARKETING_EMAILS);

const moods = {
  exhibidor: 'a bright, welcoming cooking display booth at a community fair with stainless steel cookware and colorful fresh vegetables',
  demo: 'a warm family dinner table at home with steaming stainless steel pots and a healthy home-cooked meal',
  reclutamiento: 'a confident, friendly young professional team smiling in a modern kitchen, sense of opportunity and growth',
  evento: 'a festive community gathering with families enjoying healthy food together',
  promocion: 'elegant premium stainless steel cookware on a clean kitchen counter with fresh ingredients'
};

// La escena la propone el modelo del Coach (en inglés); se limita y se le agregan las reglas fijas.
export function flyerPrompt(kind, scene) {
  const base = clean(scene, 300) || moods[kind] || moods.demo;
  return 'Vertical photo for the background of a flyer. ' + base + '. Photorealistic, natural warm light, appetizing, ' +
    'Latino family-friendly atmosphere, subtle navy blue and red accents. Keep the top third and the bottom third calm and ' +
    'uncluttered so text can be placed over them. Absolutely no text, letters, numbers, words, watermarks, signs or logos ' +
    'anywhere in the image, and no brand names on the cookware.';
}

export function createFlyers({ apiKey = process.env.OPENAI_API_KEY, store = Store, fetcher = fetch, now = Date.now,
  // gpt-image-1 se apagó el 23-oct-2026; COACH_FLYER_IMAGE_MODEL permite cambiarlo sin publicar código.
  model = process.env.COACH_FLYER_IMAGE_MODEL || 'gpt-image-2', dailyLimit = FLYER_DAILY_LIMIT, log = console.warn } = {}) {
  async function generate(id, prompt) {
    try {
      const response = await fetcher('https://api.openai.com/v1/images/generations', {
        method: 'POST', signal: AbortSignal.timeout(150000),
        headers: { Authorization: 'Bearer ' + apiKey, 'Content-Type': 'application/json' },
        body: JSON.stringify({ model, prompt, size: '1024x1536', quality: 'medium', output_format: 'jpeg', output_compression: 82, n: 1 })
      });
      const body = await response.json().catch(() => ({}));
      const b64 = body?.data?.[0]?.b64_json;
      if (!response.ok || typeof b64 !== 'string') {
        // Solo el código del error, nunca el texto del flyer.
        log('[flyers] La imagen no se creó:', response.status, clean(body?.error?.code || body?.error?.type || '', 60), clean(body?.error?.param || '', 40), model);
        await store.updateOne({ _id: id }, { $set: { status: 'failed' } });
        return;
      }
      const image = Buffer.from(b64, 'base64');
      if (image.length < 1000 || image.length > 6_000_000) throw Error('tamaño');
      await store.updateOne({ _id: id }, { $set: { status: 'ready', image, mime: 'image/jpeg' } });
    } catch (error) {
      log('[flyers] La imagen no se creó:', clean(error?.name || 'error', 40));
      await store.updateOne({ _id: id }, { $set: { status: 'failed' } }).catch(() => {});
    }
  }

  const api = {
    get ready() { return Boolean(apiKey); },
    async create({ owner, kind, fields, caption, scene }) {
      if (!apiKey) return { unavailable: true };
      const since = new Date(now() - DAY);
      if (await store.countDocuments({ owner: String(owner), createdAt: { $gte: since } }) >= dailyLimit) return { limit: true };
      const id = randomBytes(12).toString('hex');
      const safeKind = FLYER_KINDS.includes(kind) ? kind : 'demo';
      await store.create({ _id: id, owner: String(owner), status: 'pending', kind: safeKind,
        fields: { titulo: clean(fields.titulo, 60), fecha: clean(fields.fecha, 60), lugar: clean(fields.lugar, 120),
          detalles: clean(fields.detalles, 160), contacto: clean(fields.contacto, 60), vendedor: clean(fields.vendedor, 60) },
        caption: clean(caption, 700), createdAt: new Date(now()), expireAt: new Date(now() + 7 * DAY) });
      // Se crea aparte: el chat contesta de inmediato y la tarjeta espera la imagen.
      generate(id, flyerPrompt(safeKind, scene));
      return { id };
    },
    async read(owner, id) {
      if (!idPattern.test(String(id))) return null;
      const doc = await store.findOne({ _id: id, owner: String(owner) }, 'status kind fields caption createdAt').lean();
      if (!doc) return null;
      const stale = doc.status === 'pending' && now() - new Date(doc.createdAt).getTime() > STALE_MS;
      return { status: stale ? 'failed' : doc.status, kind: doc.kind, fields: doc.fields || {}, caption: doc.caption || '' };
    },
    async image(owner, id) {
      if (!idPattern.test(String(id))) return null;
      const doc = await store.findOne({ _id: id, owner: String(owner), status: 'ready' }, 'image mime').lean();
      const image = bytes(doc?.image);
      return image ? { image, mime: doc.mime || 'image/jpeg' } : null;
    },
    register(app, own, allowed) {
      app.get(FLYER_PATH + ':flyer', own(async (req, res, { id, email }) => {
        if (!allowed(email)) return res.status(403).json({ error: 'Los flyers no están activados para esta cuenta.' });
        const flyer = await api.read(id, req.params.flyer);
        if (!flyer) return res.status(404).json({ error: 'Ese flyer ya no está disponible.' });
        res.json(flyer);
      }));
      app.get(FLYER_PATH + ':flyer/imagen', own(async (req, res, { id, email }) => {
        if (!allowed(email)) return res.sendStatus(403);
        const found = await api.image(id, req.params.flyer);
        if (!found) return res.sendStatus(404);
        res.type(found.mime).send(found.image);
      }));
    }
  };
  return api;
}
