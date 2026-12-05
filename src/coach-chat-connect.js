import crypto from 'node:crypto';
import { HANDOFF_COOKIE, HANDOFF_DONE } from './coach-connect-handoff.js';

// Conectar desde el chat: la tarjeta «Conectar» del Coach abre /mis-conexiones/?conectar=<servicio>&desde=chat.
// Esa página (con sus mismas comprobaciones de sesión y piloto) manda sola el formulario del servicio a Google,
// y al volver de Google se regresa al chat del Coach con el resultado en lugar de quedarse en Mis conexiones.

export const CHAT_CONNECT_COOKIE = 'tec_conexion_chat';

// Piloto del Coach con pocos botones (Tu día, tarjetas en el chat y barra de abajo): solo las cuentas listadas.
export function museStyleAllowed(env, account) {
  const listed = String(env?.COACH_MUSE_STYLE_EMAILS || '').toLowerCase().split(',').map(value => value.trim()).filter(Boolean);
  return Boolean(account) && (listed.includes('*') || listed.includes(String(account).trim().toLowerCase()));
}
const CHAT_PAGE = '/coach/app/';
export const CHAT_CONNECT_SERVICES = Object.freeze({
  gmail: { action: '/api/coach/conexiones/gmail/start', label: 'Gmail', fields: {} },
  calendar: { action: '/api/coach/conexiones/calendar/start', label: 'Google Calendar', fields: { availability: 'yes' } },
  sheets: { action: '/api/coach/conexiones/sheets/start', label: 'tu hoja de Google', fields: {} },
  contacts: { action: '/api/coach/conexiones/contactos/start', label: 'Contactos de Google', fields: {} }
});
// Resultados que terminan la conexión (bien o mal). «sheetsPickFile» no: falta elegir la hoja en Mis conexiones.
const FINAL_RESULTS = new Set(['connected', 'sendEnabled', 'calendarConnected', 'availabilityConnected', 'availabilityMissing',
  'contactsConnected', 'sheetsConnected', 'sheetsCreated', 'sheetsMapped', 'sheetsImported',
  'denied', 'expired', 'failed', 'busy', 'reconnect', 'calendarWrongAccount', 'calendarFailed', 'calendarDisabled', 'calendarPending',
  'contactsWrongAccount', 'contactsMissingScope', 'contactsNoOffline', 'contactsFailed', 'contactsDisabled',
  'sheetsWrongAccount', 'sheetsFailed', 'sheetsDisabled', 'sheetsReconnect', 'sheetsFileUnavailable']);

const escapeHtml = value => String(value).replace(/[&<>"']/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[char]);
const hasCookie = req => String(req?.headers?.cookie || '').split(';').some(part => part.trim().startsWith(CHAT_CONNECT_COOKIE + '='));
const cookie = maxAge => `${CHAT_CONNECT_COOKIE}=1; Path=/; Max-Age=${maxAge}; HttpOnly; Secure; SameSite=Lax`;

// El servicio pedido desde el chat, solo si la cuenta lo tiene disponible. Si no, se muestra Mis conexiones normal.
export function chatConnectRequest(query, available = {}) {
  if (query?.desde !== 'chat' || typeof query.conectar !== 'string') return '';
  const service = query.conectar;
  return Object.hasOwn(CHAT_CONNECT_SERVICES, service) && available[service] === true ? service : '';
}

// Página mínima que envía sola el formulario a Google. Sin JavaScript queda un botón para tocar.
export function sendChatConnectPage(res, { service, csrf }) {
  const target = CHAT_CONNECT_SERVICES[service];
  const nonce = crypto.randomBytes(16).toString('base64');
  const fields = Object.entries({ csrf, ...target.fields })
    .map(([name, value]) => `<input type="hidden" name="${escapeHtml(name)}" value="${escapeHtml(value)}">`).join('');
  res.append('Set-Cookie', cookie(900));
  res.set({ 'Cache-Control': 'private, no-store', 'Referrer-Policy': 'same-origin',
    'Content-Security-Policy': `default-src 'none'; script-src 'nonce-${nonce}'; style-src 'nonce-${nonce}'; base-uri 'none'; frame-ancestors 'none'; form-action 'self' https://accounts.google.com` });
  res.type('html').send(`<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Conectar ${escapeHtml(target.label)}</title><style nonce="${nonce}">body{margin:0;min-height:100vh;display:grid;place-items:center;font-family:system-ui,sans-serif;background:#f4f7fa;color:#18374f}main{text-align:center;padding:24px}button{min-height:48px;padding:10px 22px;border:0;border-radius:12px;background:#18374f;color:#fff;font:inherit;font-weight:700}</style></head>
<body><main><p>Abriendo Google para conectar ${escapeHtml(target.label)}…</p><form method="post" action="${escapeHtml(target.action)}">${fields}<button type="submit">Continuar con Google</button></form></main>
<script nonce="${nonce}">document.forms[0].submit();</script></body></html>`);
}

// Al terminar la conexión que empezó en el chat, se regresa al chat con el resultado.
export function chatConnectReturn(res, result) {
  const req = res?.req;
  if (!hasCookie(req) || !FINAL_RESULTS.has(result)) return '';
  res.append('Set-Cookie', cookie(0));
  // Desde la app de iPhone esto pasa en una ventana de Safari: ahí se dice «vuelve a TEC» en vez de abrir la app web.
  const fromApp = String(req?.headers?.cookie || '').split(';').some(part => part.trim().startsWith(HANDOFF_COOKIE + '='));
  return (fromApp ? HANDOFF_DONE : CHAT_PAGE) + '?conexion=' + encodeURIComponent(result);
}
