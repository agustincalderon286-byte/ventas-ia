// «Mi Coach en WhatsApp» con el mismo agente del chat del Coach (registerCoachConnections).
// El chat web guarda en el navegador las fichas pendientes (plan, correo, calendario…) y muestra botones;
// aquí esas fichas se guardan cifradas en la vinculación y los botones se vuelven opciones numeradas
// que el vendedor contesta con «1», «2» o «sí». Nada se guarda ni se envía sin esa respuesta: el agente
// solo prepara propuestas, igual que en la web.
import { createHash } from 'node:crypto';
import { openToken, sealToken } from './coach-hycite-gmail.js';

// Marca de una petición interna de WhatsApp. Un cliente HTTP no puede poner un Symbol en req.
export const WA_AGENT_SESSION = Symbol('coach-wa-agent-session');
const fields = { mail: 'coachMailPending', calendar: 'coachCalendarPending', whatsapp: 'coachWhatsAppPending', sheets: 'coachSheetsPending',
  contacts: 'coachContactsPending', route: 'coachRoutePending', plan: 'coachPlanPending' };
const previewTypes = ['mailConfirm', 'waPersonalConfirm', 'waCloudSend'];
const commandLabels = { mailConfirm: 'Confirmar envío', mailCancel: 'Cancelar borrador', mailRetryReceipt: 'Confirmar envío',
  calendarConfirm: 'Confirmar cita', calendarCancel: 'Descartar cita', waPersonalConfirm: 'Confirmar borrador WhatsApp', waCancel: 'Descartar WhatsApp' };
const shownLabels = { ...commandLabels, mailRetryReceipt: 'Registrar horarios enviados' };
const STATE_TTL = 24 * 60 * 60 * 1000;
const MAX_OPTIONS = 9;
const hash = value => createHash('sha256').update(value).digest('hex');
const fold = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[¿?¡!.,]/g, ' ').replace(/\s+/g, ' ').trim();
const line = (value, max = 140) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
const phonePattern = /^\+[1-9]\d{6,14}$/;

// Lo que un botón del chat web enviaría como mensaje. null si el botón no se puede usar por WhatsApp.
export function optionOf(action) {
  if (action?.type === 'planAction' && /^[a-f0-9]{24}$/.test(action.revision || '') && ['apply', 'slot', 'contact', 'close', 'page'].includes(action.op) &&
    /^[a-z0-9,]{1,40}$/.test(action.arg || '') && line(action.label)) {
    return { label: line(action.label), text: ['TECPLAN', action.revision, action.op, action.arg].join(' ') };
  }
  if (Object.hasOwn(commandLabels, action?.type) && /^[a-f0-9]{12}$/i.test(action.id || '')) {
    return { label: shownLabels[action.type], text: commandLabels[action.type] + ' ' + action.id.toUpperCase() };
  }
  if (action?.type === 'calendarSlot' && [1, 2].includes(action.choice) && /^[a-f0-9]{32}$/.test(action.searchId || '')) {
    return { label: line(action.label) || 'Horario ' + action.choice, text: 'Elegir horario ' + action.choice + ' ' + action.searchId };
  }
  return null;
}

// Enlaces que en la web son botones de abrir (llamar, mensaje, mapa, calendario): por WhatsApp van como texto tocable.
export function linkOf(action) {
  if (['planCall', 'callOpen'].includes(action?.type)) {
    const to = action.type === 'planCall' ? action.phone : action.to;
    return phonePattern.test(to || '') ? line(action.label || 'Llamar') + ': ' + to : '';
  }
  if (action?.type === 'smsOpen' && phonePattern.test(action.to || '') && typeof action.text === 'string' && action.text.trim()) {
    return line(action.label || 'Mensaje de texto') + ': sms:' + action.to + '?&body=' + encodeURIComponent(action.text.slice(0, 1000));
  }
  if (action?.type === 'waOpen' && phonePattern.test(action.to || '') && typeof action.text === 'string' && action.text.trim()) {
    return 'Abrir en tu WhatsApp: https://wa.me/' + action.to.slice(1) + '?text=' + encodeURIComponent(action.text.slice(0, 1500));
  }
  if (action?.type === 'routeMap') {
    try {
      const url = new URL(action.url);
      if (url.origin === 'https://www.google.com' && url.pathname === '/maps/dir/' && !url.username && !url.password) return line(action.label || 'Trayecto') + ': ' + url.href;
    } catch { /* not a map link */ }
    return '';
  }
  if (action?.type === 'calendarEvent' && /^https:\/\/(?:calendar\.google\.com|www\.google\.com)\/calendar\/[^\s\\]*$/.test(action.url || '')) return 'Ver en Google Calendar: ' + action.url;
  if (action?.type === 'connections') return 'Mis conexiones: https://totalelitecoaching.com/mis-conexiones/';
  return '';
}

// «sí», «confírmala», «sí, agéndala por favor», «está bien, guárdala»…: aceptar la única propuesta que se puede confirmar.
const confirmPhrase = new RegExp('^(?:(?:si|sip|claro|ok|okay|va|vale|dale|sale|perfecto|esta bien|de acuerdo|adelante|correcto|exacto|asi es)(?: (?:si|claro|por favor))?)?' +
  '(?: ?(?:confirm[a-z]*|agend[a-z]*|guard[a-z]*|registr[a-z]*|apunt[a-z]*|anot[a-z]*|hazlo|hazla|ponla|ponlo))?' +
  '(?: (?:la|el|esa|ese|esta|este|mi) (?:cita|propuesta|seguimiento|nota))?(?: (?:por favor|porfa|ya))?$');

// Respuesta del vendedor a las opciones guardadas: número, o «sí» cuando hay una sola confirmación.
export function chosenOption(text, options = []) {
  if (!options.length) return null;
  // En una llamada o una nota de voz el número llega en palabras («la dos», «opción uno»).
  const spoken = { uno: 1, una: 1, primera: 1, primero: 1, dos: 2, segunda: 2, segundo: 2, tres: 3, tercera: 3, tercero: 3,
    cuatro: 4, cinco: 5, seis: 6, siete: 7, ocho: 8, nueve: 9 };
  const phrase = fold(text).replace(/^(?:la |el )?(?:opcion |numero )?(?:la |el )?/, '');
  if (!phrase) return null;
  const number = /^([1-9])$/.exec(phrase)?.[1] || spoken[phrase];
  if (number) return options[Number(number) - 1] || null;
  if (confirmPhrase.test(phrase) && !/\b(?:no|nunca|todavia no|aun no|espera|cancela|cambia|mueve)\b/.test(phrase)) {
    const confirms = options.filter(option => /^(?:confirmar|registrar)/i.test(option.label));
    return confirms.length === 1 ? confirms[0] : null;
  }
  return null;
}

// Versión de servidor del registro de contextos del chat web (createCoachAgentContexts en public/coach/app.js).
export function recordContexts(state, body, data, actions = []) {
  const next = { tokens: { ...state.tokens }, draftFocus: [...(state.draftFocus || [])], questionFocus: state.questionFocus || '' };
  if (data?.coachMailAgent !== true) return next;
  const channel = data.coachContactsAgent === true ? 'contacts' : data.coachRouteAgent === true ? 'route' : data.coachPlanAgent === true ? 'plan'
    : data.coachSheetsAgent === true ? 'sheets' : data.coachWhatsAppAgent === true ? 'whatsapp' : data.coachCalendarAgent === true ? 'calendar' : 'mail';
  const field = fields[channel];
  const sent = typeof body[field] === 'string' ? body[field] : '';
  const updatesToken = Object.hasOwn(data, field) || data.coachOfferAgent !== true;
  const token = updatesToken ? (typeof data[field] === 'string' ? data[field] : '') : sent;
  if (updatesToken) {
    if (token) next.tokens[channel] = token; else delete next.tokens[channel];
    next.questionFocus = token ? channel : '';
  }
  if (channel !== 'plan' && data.coachPlanPending === undefined) delete next.tokens.plan;
  if (actions.some(action => previewTypes.includes(action?.type))) next.draftFocus = [...next.draftFocus.filter(item => item !== channel), channel];
  else if (updatesToken && (!token || token !== sent)) next.draftFocus = next.draftFocus.filter(item => item !== channel);
  return next;
}

function attachContexts(state, body) {
  for (const [channel, field] of Object.entries(fields)) if (state.tokens?.[channel]) body[field] = state.tokens[channel];
  const focus = (state.draftFocus || []).filter(channel => state.tokens?.[channel]).pop();
  if (focus) body.coachDraftFocus = focus;
  if (state.questionFocus && state.tokens?.[state.questionFocus]) body.coachQuestionFocus = state.questionFocus;
}

// Divide un texto largo en mensajes de WhatsApp (Twilio acepta 1600 caracteres), por párrafos cuando se puede.
export function splitMessage(text, size = 1500) {
  const parts = [];
  let rest = String(text || '').trim();
  while (rest.length > size) {
    let cut = rest.lastIndexOf('\n', size);
    if (cut < size / 2) cut = rest.lastIndexOf(' ', size);
    if (cut < size / 2) cut = size;
    parts.push(rest.slice(0, cut).trim());
    rest = rest.slice(cut).trim();
  }
  if (rest) parts.push(rest);
  return parts.slice(0, 4);
}

// runAgent(): el agente del Coach (args {req,auth,sessionId,text}), o null mientras no exista.
export function createWaAgent({ runAgent, key, now = Date.now }) {
  const aad = (owner, contact) => 'coach-wa-agent:' + owner + ':' + contact;
  const empty = () => ({ tokens: {}, options: [] });
  function open(sealed, owner, contact) {
    if (typeof sealed !== 'string' || !sealed) return empty();
    try {
      const state = JSON.parse(openToken(sealed, key, aad(owner, contact)));
      return state.until > now() ? state : empty();
    } catch { return empty(); }
  }
  const seal = (state, owner, contact) => sealToken(JSON.stringify({ ...state, until: now() + STATE_TTL }), key, aad(owner, contact));

  // live(): true mientras su WhatsApp siga vinculado y su cuenta activa. Los agentes la consultan antes de leer o escribir.
  return async function ask({ user, zone, contact, sealed, text, live }) {
    const agent = runAgent();
    if (!agent || typeof text !== 'string' || !text.trim()) return null;
    const owner = String(user._id);
    const state = open(sealed, owner, contact);
    const chosen = chosenOption(text, state.options);
    const message = chosen ? chosen.text : text.trim();
    const auth = { user, session: { tokenHash: hash('coach-wa-inbox:' + owner + ':' + contact), accessMode: 'direct' } };
    const body = { coachPlanVersion: 1, accountId: owner, sessionId: 'whatsapp', coachTimeZone: zone, pregunta: message };
    attachContexts(state, body);
    const session = async () => (await live() ? auth : null);
    const req = { body, headers: {}, query: {}, path: '/chat', method: 'POST', get: () => undefined, [WA_AGENT_SESSION]: session };
    const result = await agent({ req, auth, sessionId: 'whatsapp:' + hash(contact).slice(0, 24), text: message });
    if (!result || typeof result.respuesta !== 'string' || !result.respuesta.trim()) {
      return chosen ? { text: 'Esa opción ya no está vigente. Pídemelo otra vez para preparar una nueva.', sealed: seal({ ...state, options: [] }, owner, contact) } : null;
    }
    const actions = Array.isArray(result.coachHelpActions) ? result.coachHelpActions : [];
    const next = recordContexts(state, body, result, actions);
    const options = actions.map(optionOf).filter(Boolean).slice(0, MAX_OPTIONS);
    const links = [...new Set(actions.map(linkOf).filter(Boolean))].slice(0, 8);
    const lines = [result.respuesta.trim()];
    if (links.length) lines.push(links.join('\n'));
    if (options.length) {
      lines.push(options.map((option, index) => (index + 1) + '. ' + option.label).join('\n') +
        '\nResponde con el número' + (options.some(option => /^(?:confirmar|registrar)/i.test(option.label)) ? ' (o «sí» para confirmar)' : '') + '.');
    }
    // speech: lo que se dice en la nota de voz (sin números de opción ni enlaces).
    return { text: lines.join('\n\n'), speech: result.respuesta.trim(), detailed: lines.length > 1, options: options.map(option => option.label),
      sealed: seal({ ...next, options }, owner, contact) };
  };
}

// La sesión que ven los agentes: la de WhatsApp para una petición interna, la de la cookie para las demás.
export function waAwareSession(readSession) {
  return req => (typeof req?.[WA_AGENT_SESSION] === 'function' ? req[WA_AGENT_SESSION]() : readSession(req));
}
