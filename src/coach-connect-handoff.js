// Conectar Google desde la app de iPhone. Google no deja dar permisos dentro de una app (WKWebView), así que la app
// abre Google en una ventana de Safari, que no tiene la sesión de TEC: al regresar de Google salía «Necesitas iniciar
// sesión». Para eso, la app pide aquí un pase de un solo uso (2 minutos) y abre la ventana de Safari con él; el pase
// abre una sesión corta (30 minutos) solo en esa ventana, y de ahí sigue el mismo camino de siempre a Google.
// Solo para servicios cuyo regreso exige que la cuenta de Google sea la misma que la de TEC (Sheets, Calendar,
// Contactos): así un pase ajeno nunca puede ligar el Google de una persona a la cuenta de otra. Gmail queda fuera.
import mongoose from 'mongoose';
import { createHash, randomBytes } from 'node:crypto';

export const HANDOFF_START = '/api/coach/conexiones/pase';
export const HANDOFF_ENTER = '/mis-conexiones/pase';
export const HANDOFF_SERVICES = ['sheets', 'calendar', 'contacts'];
// Marca de la ventana de Safari: al terminar, se muestra «vuelve a TEC» en lugar de abrir la app web ahí.
export const HANDOFF_COOKIE = 'tec_conexion_app';
export const HANDOFF_DONE = '/mis-conexiones/listo';
const PASS_MS = 2 * 60 * 1000;
export const HANDOFF_SESSION_MS = 30 * 60 * 1000;

const schema = new mongoose.Schema({ _id: String, userId: String, service: String, expiresAt: { type: Date, index: { expires: 0 } } }, { versionKey: false });
const Store = mongoose.models.CoachConnectHandoff || mongoose.model('CoachConnectHandoff', schema);
const digest = value => createHash('sha256').update('tec-connect-handoff\n' + value).digest('hex');
const esc = value => String(value).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

// La app de iPhone solo manda a Safari lo que no es de su propio dominio: por eso el pase va por «www», que el
// servidor redirige al dominio principal ya dentro de la ventana de Safari.
export function handoffOrigin(appOrigin) {
  const url = new URL(appOrigin);
  if (url.protocol === 'https:' && !url.hostname.startsWith('www.') && url.hostname.includes('.') && !/^\d+\./.test(url.hostname)) url.hostname = 'www.' + url.hostname;
  return url.origin;
}

export function handoffPage(res, title, text, status = 200) {
  res.status(status).set({ 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer',
    'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'" })
    .type('html').send('<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">' +
      '<title>' + esc(title) + '</title><style>body{margin:0;font-family:-apple-system,system-ui,sans-serif;background:#f3f5f9;color:#102b4e;display:grid;place-items:center;min-height:100vh}' +
      'main{max-width:420px;margin:24px;padding:28px;border-radius:20px;background:#fff;text-align:center;box-shadow:0 8px 30px #102b4e14}h1{font-size:1.35rem;margin:0 0 12px}p{margin:0;line-height:1.5;color:#3a5068}</style></head>' +
      '<body><main><h1>' + esc(title) + '</h1><p>' + esc(text) + '</p></main></body></html>');
}

export function registerConnectHandoff(app, { requireActive, switched, createSession, origin, store = Store, now = Date.now }) {
  const passOrigin = handoffOrigin(origin);

  app.post(HANDOFF_START, async (req, res) => {
    res.set('Cache-Control', 'no-store');
    const auth = await requireActive(req, res);
    if (!auth) return;
    const direct = auth.session?.accessMode === 'direct' || (!auth.session?.accessMode && auth.user.accountType !== 'seat');
    if (!direct || switched(req) || !auth.session?.tokenHash || req.get('X-TEC-Account-ID') !== String(auth.user._id)) {
      return res.status(403).json({ error: 'Abre tu propia sesión para conectar tus cuentas.' });
    }
    const site = req.get('Sec-Fetch-Site');
    if (site && site !== 'same-origin') return res.status(403).json({ error: 'Pide el pase desde TEC.' });
    const service = String(req.body?.service || '');
    if (!HANDOFF_SERVICES.includes(service)) return res.status(400).json({ error: 'Esa conexión se hace en Mis conexiones.' });
    const token = randomBytes(32).toString('base64url');
    await store.create({ _id: digest(token), userId: String(auth.user._id), service, expiresAt: new Date(now() + PASS_MS) });
    const url = new URL(HANDOFF_ENTER, passOrigin);
    url.search = new URLSearchParams({ t: token, conectar: service }).toString();
    res.json({ url: url.href });
  });

  app.get(HANDOFF_ENTER, async (req, res) => {
    const token = typeof req.query.t === 'string' ? req.query.t : '';
    if (!/^[A-Za-z0-9_-]{43}$/.test(token)) return handoffPage(res, 'Enlace no válido', 'Vuelve a TEC y toca «Conectar» otra vez.', 400);
    // Un solo uso: se borra al leerlo, aunque después algo falle.
    const pass = await store.findOneAndDelete({ _id: digest(token), expiresAt: { $gt: new Date(now()) } }).lean();
    if (!pass || !HANDOFF_SERVICES.includes(pass.service)) {
      return handoffPage(res, 'Este enlace ya se usó o venció', 'Vuelve a TEC y toca «Conectar» otra vez.', 410);
    }
    if (!await createSession(req, res, pass.userId)) {
      return handoffPage(res, 'No pude abrir tu cuenta', 'Vuelve a TEC y revisa que tu membresía esté activa.', 403);
    }
    res.cookie(HANDOFF_COOKIE, '1', { httpOnly: true, sameSite: 'lax', secure: true, path: '/', maxAge: HANDOFF_SESSION_MS });
    res.set({ 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' });
    return res.redirect(303, '/mis-conexiones/?conectar=' + encodeURIComponent(pass.service) + '&desde=chat');
  });

  // Fin del camino en la ventana de Safari: solo el resultado y «vuelve a TEC». La app revisa sola al volver.
  app.get(HANDOFF_DONE, (req, res) => {
    const result = typeof req.query.conexion === 'string' ? req.query.conexion : '';
    res.clearCookie(HANDOFF_COOKIE, { httpOnly: true, sameSite: 'lax', secure: true, path: '/' });
    if (DONE_OK.has(result)) return handoffPage(res, 'Listo, ya quedó conectado', 'Toca «Cerrar» arriba para volver a TEC. Tu Coach sigue con lo que le pediste.');
    return handoffPage(res, 'No se completó la conexión', (DONE_PROBLEMS[result] || 'Puedes intentarlo otra vez desde TEC.') + ' Toca «Cerrar» arriba para volver a TEC.');
  });
}

const DONE_OK = new Set(['calendarConnected', 'availabilityConnected', 'availabilityMissing', 'contactsConnected', 'sheetsConnected', 'sheetsCreated', 'sheetsMapped', 'sheetsImported']);
const DONE_PROBLEMS = {
  denied: 'Google no dio el permiso. Si quieres, inténtalo otra vez y toca «Permitir».',
  expired: 'La conexión tardó demasiado y se canceló.',
  calendarWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.',
  contactsWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.',
  sheetsWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.'
};
