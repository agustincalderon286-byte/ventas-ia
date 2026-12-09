import express from 'express';
import crypto from 'node:crypto';

// Voz directa: el teléfono habla con el modelo de voz de OpenAI en vivo (WebRTC), sin pasar por
// transcripción → chat → Azure. La llave de OpenAI se queda en el servidor: el navegador manda su oferta
// SDP aquí y el servidor la reenvía a /v1/realtime/calls con la configuración del Coach.
// Para datos o acciones, el modelo de voz llama a «consultar_coach» y el navegador pasa la pregunta al
// chat normal del Coach (mismas herramientas, permisos y botones de confirmar).

export const DIRECT_VOICE_PATH = '/api/coach/voz-directa/llamada';
// La app de iPhone hace la llamada por su cuenta (sigue en segundo plano): pide aquí una llave temporal de OpenAI.
export const DIRECT_VOICE_END_PATH = '/api/coach/voz-directa/fin';
export const DIRECT_VOICE_KEY_PATH = '/api/coach/voz-directa/clave';
const KEY_SECONDS = 120;
export const DIRECT_VOICES = Object.freeze(['marin', 'cedar', 'ash', 'echo', 'verse', 'ballad']);
const DEFAULT_MODEL = 'gpt-realtime-2.1';
// Marin: la que eligió el dueño de oído el 4-dic-2026 (suena humana y pronuncia bien español e inglés).
const DEFAULT_VOICE = 'marin';
const MAX_SDP_BYTES = 64 * 1024;
const MAX_CALLS_PER_DAY = 40;

export function directVoiceAllowed(env, email) {
  const listed = String(env.COACH_DIRECT_VOICE_EMAILS || '').toLowerCase().split(',').map(value => value.trim()).filter(Boolean);
  // «*» = todos los vendedores (desde el 6-dic-2026 la limita la bolsa de minutos de cada plan).
  return Boolean(email) && (listed.includes('*') || listed.includes(String(email).trim().toLowerCase()));
}

export function directVoiceName(env, requested) {
  const value = String(requested || '').trim().toLowerCase();
  if (DIRECT_VOICES.includes(value)) return value;
  const configured = String(env.COACH_DIRECT_VOICE_NAME || '').trim().toLowerCase();
  return DIRECT_VOICES.includes(configured) ? configured : DEFAULT_VOICE;
}

function validTimeZone(value) {
  const zone = String(value || '').trim();
  if (!zone || zone.length > 64) return 'America/Chicago';
  try { new Intl.DateTimeFormat('es-MX', { timeZone: zone }); return zone; } catch { return 'America/Chicago'; }
}

// channel: 'web' (página), 'app' (app de iPhone) o 'phone' (línea telefónica: no hay pantalla ni chat).
// voiceConfirm (vista previa, 7-dic-2026): en la llamada de la app, un «sí» claro del vendedor confirma la última propuesta, igual que el botón.
export function directVoiceInstructions({ sellerName = '', timeZone = 'America/Chicago', now = new Date(), native = false, channel = native ? 'app' : 'web', voiceConfirm = false } = {}) {
  const sayYes = voiceConfirm && channel !== 'phone';
  const phone = channel === 'phone';
  // Solo el primer nombre: «Hola Agustín», no «Hola Agustin Calderon».
  const name = String(sellerName || '').replace(/[^\p{L}\p{M} .'-]/gu, '').trim().split(/\s+/)[0].slice(0, 40);
  const zone = validTimeZone(timeZone);
  const today = new Intl.DateTimeFormat('es-MX', { timeZone: zone, dateStyle: 'full', timeStyle: 'short' }).format(now);
  return [
    'Eres «tu Coach de TEC», el coach de ventas de TEC para vendedores de Royal Prestige. Estás en una llamada de voz en vivo con el vendedor.',
    'No tienes nombre propio: si te presentas o te preguntan quién eres, di solo «tu Coach de TEC». No te llames Jorge ni de otra forma.',
    'Al hablar de ti evita palabras con género (di «aquí estoy» o «con gusto» en lugar de «estoy listo» o «estoy lista»).',
    'Habla siempre en español de México, de tú, como un compañero con experiencia: cálido, directo y seguro. No cambies de idioma aunque escuches otro acento.',
    'Contesta corto: de una a tres frases. Nada de listas largas ni de leer enlaces. Si te interrumpe, deja de hablar y escúchalo.',
    name ? `El vendedor se llama ${name}.` : '',
    `Ahora es ${today} (zona ${zone}).`,
    'Contesta tú directo cuando sea práctica o consejo general: ánimo, cómo abrir o llevar una demo, manejar objeciones, cerrar, practicar un diálogo haciendo de cliente.',
    'Usa la herramienta consultar_coach, con lo que pidió en sus propias palabras, cada vez que necesite un dato real o una acción: sus citas, agenda, leads, clientes, referidos, la hoja del 4 en 14, sus correos, Mi día, metas, ventas; precios, productos, garantías, planes de pago, promociones o el catálogo; o agendar, guardar, anotar, mover, borrar o preparar algo.',
    'Antes de usar la herramienta di algo muy corto, como «Déjame revisar». Nunca inventes precios, datos de clientes ni citas.',
    'Para una estimación de pago, transmite el número de pagos y el importe mensual de la herramienta. Di siempre que RoyalOne confirma los pagos finales. Conserva el saldo, anticipo, descuento y plazo que dijo el vendedor al consultar.',
    phone
      ? 'Cuando la herramienta conteste, resume en voz lo importante en máximo tres frases. Si trae opciones numeradas, dilas con su número y pídele que marque el número en el teclado del teléfono para elegir o confirmar.'
      : sayYes
      ? 'Cuando la herramienta conteste, resume en voz lo importante en máximo tres frases. Si trae una lista larga u opciones, di que se lo dejaste en el chat.'
      : 'Cuando la herramienta conteste, resume en voz lo importante en máximo tres frases. Si trae una lista larga, opciones o botones para confirmar, di que se lo dejaste en el chat.',
    // «Ya quedó» solo con comprobante (src/coach-receipts.js): la respuesta escrita lo trae cuando Google confirmó el guardado.
    'Solo puedes decir que algo quedó guardado, agendado, movido, borrado o enviado cuando el resultado de la herramienta trae la palabra «Comprobante». Si no la trae, no quedó hecho: di que quedó como propuesta por confirmar, o que no se pudo y el motivo que dice el resultado. Nunca lo des por hecho por tu cuenta.',
    'Cuando sí haya comprobante, di qué quedó, de quién y dónde en una frase. No leas el folio del comprobante letra por letra.',
    phone
      ? 'Tú nunca confirmas un envío ni una cita: las confirmaciones solo valen marcadas en el teclado por el vendedor.'
      : sayYes
      ? [
          'Cuando el resultado traiga algo por confirmar (una cita, una nota, la ficha de un cliente), léele exactamente lo que se va a hacer, con nombre, día y hora o lo que se va a guardar, y pregúntale «¿lo confirmo?». No le pidas que abra la app ni que toque un botón: puede confirmar con la voz.',
          'Si contesta con un «sí» claro («sí», «confírmalo», «dale», «guárdalo»), usa consultar_coach con exactamente «sí, confírmalo» y nada más; si nombró qué («confirma la cita», «guarda la ficha»), pásalo tal cual. Si dice «sí, pero…», un cambio o un dato nuevo, NO es un sí: pasa su corrección con consultar_coach. Si dice «no», usa consultar_coach con «no».',
          'Tú nunca das algo por confirmado: solo el resultado de la herramienta con «Comprobante» dice que quedó.'
        ].join('\n')
      : 'Si el resultado pide confirmar en el chat, díselo: el botón de confirmar está ahí.',
    phone
      ? 'Si el resultado dice que falta conectar algo (su hoja, Gmail, Calendar o Contactos), dile que lo conecte desde la app de TEC en Mis conexiones.'
      : native
      ? 'Si el resultado dice que falta conectar algo (su hoja, Gmail, Calendar o Contactos), dile que le dejaste la tarjeta «Conectar» en el chat de TEC; que la toque, que la llamada sigue mientras conecta y que al terminar le avisas y sigues con lo que pidió.'
      : 'Si el resultado dice que falta conectar algo (su hoja, Gmail, Calendar o Contactos), dile que le dejaste la tarjeta «Conectar» en el chat, que al tocarla se corta la llamada y que al volver la retoman donde iban.',
    'Calles y ciudades de Estados Unidos dilas como se pronuncian en inglés.'
  ].filter(Boolean).join('\n');
}

export const DIRECT_VOICE_TOOLS = Object.freeze([{
  type: 'function',
  name: 'consultar_coach',
  description: 'Pregunta al Coach TEC completo, que tiene los datos y las herramientas del vendedor (citas, agenda, leads, hoja 4 en 14, correos, Mi día, CRM, catálogo, precios, garantías y acciones con confirmación). Devuelve la respuesta escrita del Coach.',
  parameters: {
    type: 'object',
    properties: { pregunta: { type: 'string', description: 'Lo que pidió el vendedor, en sus palabras y con todos los detalles que dijo.' } },
    required: ['pregunta'],
    additionalProperties: false
  }
}]);

// memory: «Lo que tu Coach sabe de ti» (src/coach-memory.js), para que la voz también se acuerde del vendedor.
export function directVoiceSession(env, { voice, sellerName, timeZone, now, native = false, memory = '', voiceConfirm = false } = {}) {
  return {
    type: 'realtime',
    model: String(env.COACH_DIRECT_VOICE_MODEL || DEFAULT_MODEL).trim(),
    instructions: [directVoiceInstructions({ sellerName, timeZone, now, native, voiceConfirm }), memory].filter(Boolean).join('\n'),
    output_modalities: ['audio'],
    max_output_tokens: 1024,
    audio: {
      input: {
        noise_reduction: { type: 'near_field' },
        turn_detection: { type: 'semantic_vad', eagerness: 'high', create_response: true, interrupt_response: true }
      },
      output: { voice: directVoiceName(env, voice) }
    },
    tools: DIRECT_VOICE_TOOLS,
    tool_choice: 'auto'
  };
}

// meter (opcional): la bolsa de minutos del plan. start(auth) aparta minutos y da callId; finish(callId, segundos, auth) cobra lo usado.
export function registerCoachDirectVoice(app, { requireActive, switched = () => false, env = process.env, fetcher = fetch, now = () => new Date(), meter = null, memoryFor = async () => '', voiceConfirmFor = () => false } = {}) {
  const usage = new Map();
  const sdpBody = express.text({ type: ['application/sdp', 'text/plain'], limit: MAX_SDP_BYTES });
  // Mismas reglas para la llamada de la página y la de la app: cuenta, piloto, llave del servidor y tope diario.
  async function admit(req, res) {
    const auth = await requireActive(req, res);
    if (!auth) return null;
    res.set('Cache-Control', 'private, no-store');
    const userId = String(auth.user._id);
    if (req.get('X-TEC-Account-ID') !== userId) { res.status(403).json({ error: 'La cuenta cambió. Vuelve a abrir el Coach.' }); return null; }
    // Una sesión de administrador «de visita» en otra cuenta se reconoce por el servidor (accessMode), no solo por la cookie.
    const visiting = switched(req) || auth.session?.accessMode === 'team_visit';
    if (!directVoiceAllowed(env, auth.user.email) || visiting) { res.status(403).json({ error: 'La voz directa todavía no está activa para esta cuenta.' }); return null; }
    if (!env.OPENAI_API_KEY) { res.status(503).json({ error: 'La voz directa no está disponible en este momento.' }); return null; }
    const day = now().toISOString().slice(0, 10), key = `${userId}:${day}`;
    for (const stored of usage.keys()) if (!stored.endsWith(day)) usage.delete(stored);
    const count = usage.get(key) || 0;
    if (count >= MAX_CALLS_PER_DAY) { res.status(429).json({ error: 'Por hoy ya usaste todas las llamadas en vivo. Puedes escribirle o mandarle audio al Coach.' }); return null; }
    usage.set(key, count + 1);
    const giveBack = () => usage.set(key, Math.max(0, (usage.get(key) || 1) - 1));
    // Minutos de la bolsa del plan (compartida con las subcuentas): sin minutos no se abre la llamada.
    let callId = '';
    if (meter) {
      const taken = await meter.start(auth).catch(() => ({ ok: false, message: 'No pude revisar los minutos de tu plan. Intenta en un momento.' }));
      if (!taken?.ok) { giveBack(); res.status(429).json({ error: taken?.message || 'Ya no quedan minutos de voz este mes.' }); return null; }
      callId = taken.callId;
    }
    // Si la llamada no arrancó, se devuelve solo esta (sin borrar las que empezaron al mismo tiempo) y sus minutos.
    return { auth, userId, callId, release: () => { giveBack(); if (callId) meter.finish(callId, 0, auth).catch(() => {}); } };
  }
  // Al colgar, la página avisa cuánto duró la llamada para devolver a la bolsa los minutos apartados que no se usaron.
  app.post(DIRECT_VOICE_END_PATH, express.json({ limit: '2kb' }), async (req, res) => {
    const auth = await requireActive(req, res);
    if (!auth) return;
    res.set('Cache-Control', 'private, no-store');
    if (meter) await meter.finish(String(req.body?.callId || ''), Number(req.body?.seconds), auth).catch(() => {});
    res.status(204).end();
  });
  app.post(DIRECT_VOICE_PATH, sdpBody, async (req, res) => {
    const sdp = typeof req.body === 'string' ? req.body : '';
    if (!sdp.startsWith('v=0') || sdp.length > MAX_SDP_BYTES) {
      if (!await requireActive(req, res)) return;
      return res.status(400).json({ error: 'No pude preparar la llamada. Vuelve a intentarlo.' });
    }
    const admitted = await admit(req, res);
    if (!admitted) return;
    const { auth, userId } = admitted;

    const session = directVoiceSession(env, {
      voice: req.get('X-TEC-Voice'), sellerName: auth.user.name, timeZone: req.get('X-TEC-Time-Zone'), now: now(),
      memory: await Promise.resolve().then(() => memoryFor(userId)).catch(() => ''), voiceConfirm: Boolean(voiceConfirmFor(auth.user))
    });
    const form = new FormData();
    form.set('sdp', sdp);
    form.set('session', JSON.stringify(session));
    try {
      const upstream = await fetcher('https://api.openai.com/v1/realtime/calls', {
        method: 'POST', redirect: 'error', signal: AbortSignal.timeout(20000),
        headers: {
          Authorization: `Bearer ${env.OPENAI_API_KEY}`,
          'OpenAI-Safety-Identifier': crypto.createHash('sha256').update(userId).digest('hex')
        },
        body: form
      });
      const answer = await upstream.text();
      if (!upstream.ok || !answer.startsWith('v=0')) {
        console.warn('Coach direct voice refused', { status: upstream.status });
        admitted.release();
        return res.status(502).json({ error: 'OpenAI no aceptó la llamada en este momento. Vuelve a intentarlo.' });
      }
      console.info('Coach direct voice call', { model: session.model, voice: session.audio.output.voice });
      if (admitted.callId) res.set('X-TEC-Call-ID', admitted.callId);
      res.type('application/sdp').send(answer);
    } catch (error) {
      console.warn('Coach direct voice unavailable', { code: error.code || error.name });
      admitted.release();
      res.status(503).json({ error: 'No pude conectar la llamada. Revisa tu señal e inténtalo otra vez.' });
    }
  });

  // Avisos de la app durante la llamada para encontrar fallas (sin nombres, teléfonos ni lo que se habla).
  const diagnostics = new Map();
  app.post('/api/coach/voz-directa/diagnostico', express.json({ limit: '2kb' }), async (req, res) => {
    const auth = await requireActive(req, res);
    if (!auth) return;
    const userId = String(auth.user._id);
    if (req.get('X-TEC-Account-ID') !== userId || !directVoiceAllowed(env, auth.user.email)) return res.status(403).json({ error: 'No permitido.' });
    const minute = Math.floor(now().getTime() / 60000), key = userId + ':' + minute;
    for (const stored of diagnostics.keys()) if (!stored.endsWith(':' + minute)) diagnostics.delete(stored);
    const count = (diagnostics.get(key) || 0) + 1;
    diagnostics.set(key, count);
    if (count > 60) return res.status(429).json({ ok: false });
    const stage = String(req.body?.stage || '').replace(/[^a-z0-9-]/gi, '').slice(0, 40);
    const detail = {};
    for (const [name, value] of Object.entries(req.body?.detail || {}).slice(0, 12)) {
      if (!/^[a-z][a-z0-9]{0,24}$/i.test(name)) continue;
      if (typeof value === 'number' && Number.isFinite(value)) detail[name] = Math.round(value * 100) / 100;
      else if (typeof value === 'boolean') detail[name] = value;
      // Sin dígitos en el texto: así nunca queda un teléfono en el registro.
      else if (typeof value === 'string') detail[name] = value.replace(/\d/g, '').replace(/[^\w .:/-]/g, '').slice(0, 60);
    }
    // En una sola línea para que el registro no la corte.
    console.info('Coach native call', stage, JSON.stringify(detail));
    res.json({ ok: true });
  });

  // Llave de 2 minutos para que la app de iPhone abra la llamada directo con OpenAI. La sesión (instrucciones,
  // voz y herramienta) la fija el servidor dentro de la llave; la app no la puede cambiar por otra cuenta.
  app.post(DIRECT_VOICE_KEY_PATH, express.json({ limit: '4kb' }), async (req, res) => {
    const admitted = await admit(req, res);
    if (!admitted) return;
    const { auth, userId } = admitted;
    const session = directVoiceSession(env, { voice: req.body?.voice, sellerName: auth.user.name, timeZone: req.body?.timeZone, now: now(), native: true,
      memory: await Promise.resolve().then(() => memoryFor(String(auth.user._id))).catch(() => ''), voiceConfirm: Boolean(voiceConfirmFor(auth.user)) });
    session.audio.input.format = { type: 'audio/pcm', rate: 24000 };
    session.audio.output.format = { type: 'audio/pcm', rate: 24000 };
    try {
      const upstream = await fetcher('https://api.openai.com/v1/realtime/client_secrets', {
        method: 'POST', redirect: 'error', signal: AbortSignal.timeout(20000),
        headers: { Authorization: `Bearer ${env.OPENAI_API_KEY}`, 'Content-Type': 'application/json',
          'OpenAI-Safety-Identifier': crypto.createHash('sha256').update(userId).digest('hex') },
        body: JSON.stringify({ expires_after: { anchor: 'created_at', seconds: KEY_SECONDS }, session })
      });
      const data = await upstream.json().catch(() => ({}));
      const value = typeof data.value === 'string' ? data.value : '';
      if (!upstream.ok || !value) {
        console.warn('Coach native voice key refused', { status: upstream.status, code: data?.error?.code || undefined });
        admitted.release();
        return res.status(502).json({ error: 'OpenAI no aceptó la llamada en este momento. Vuelve a intentarlo.' });
      }
      console.info('Coach native voice key', { model: session.model, voice: session.audio.output.voice });
      // La app vuelve a mandar esta sesión al conectar, por si la llave no la aplicó (instrucciones, voz y herramienta).
      const { model, ...sessionUpdate } = session;
      res.json({ value, expiresAt: Number(data.expires_at) || 0, model: session.model, session: sessionUpdate, ...(admitted.callId && { callId: admitted.callId }) });
    } catch (error) {
      console.warn('Coach native voice key unavailable', { code: error.code || error.name });
      admitted.release();
      res.status(503).json({ error: 'No pude conectar la llamada. Revisa tu señal e inténtalo otra vez.' });
    }
  });
}
