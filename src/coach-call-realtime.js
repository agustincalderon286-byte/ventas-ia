import crypto from 'node:crypto';
import { directVoiceInstructions, directVoiceName, DIRECT_VOICE_TOOLS } from './coach-direct-voice.js';

// Llamada por teléfono con la voz directa de OpenAI. Twilio manda el audio de la llamada (μ-law a 8 kHz) y
// OpenAI lo entiende tal cual: no se transcribe ni se genera la voz aparte, así contesta casi al instante y
// se le puede interrumpir. Para datos o acciones usa «consultar_coach», que pasa la pregunta al mismo agente
// de WhatsApp y de la llamada de siempre. No se graba la llamada.

const MINUTE = 60_000;
const IDLE_LIMIT = 2 * MINUTE;
const CALLS_PER_DAY = 40;
const dailyCalls = new Map();
// «Sí», «dale», «confirmo» o un número dichos por la IA no confirman nada: solo el teclado del teléfono.
const bareConfirmation = /^(?:si|sí|ok|okay|dale|va|claro|adelante|de acuerdo|confirm[oa]r?|confirmo el envio|confirmar envio|[1-9]|opcion [1-9]|la [1-9])[.!]?$/i;
const foldText = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().trim();
const keypadOptions = text => String(text || '').replace('Di el número de la opción o márcalo.', 'Marca el número de la opción en el teclado del teléfono.');
const DEFAULT_MODEL = 'gpt-realtime-2.1';
const HANGUP_TOOL = Object.freeze({
  type: 'function',
  name: 'terminar_llamada',
  description: 'Termina la llamada cuando el vendedor se despide o pide colgar. Despídete en una frase corta antes de usarla.',
  parameters: { type: 'object', properties: {}, additionalProperties: false }
});
const PHONE_RULES = [
  'Esta conversación es una llamada de teléfono: no hay pantalla. Nunca digas que algo quedó en el chat.',
  'Si el vendedor dice «sí», «confirma», «dale» o un número para elegir una opción, pídele que lo marque en el teclado del teléfono: solo así queda confirmado.',
  'Si el vendedor se despide («adiós», «es todo», «gracias, bye»), despídete en una frase corta y usa terminar_llamada.'
];

// Elige la sesión de audio con el primer mensaje «start» de Twilio y le pasa todos los mensajes, incluido ese.
// pick(callSid) → el nombre de la sesión; sessions[nombre](socket) la crea.
export function chooseCallSession(socket, { pick, sessions }) {
  const listeners = { message: [], close: [] };
  const proxy = { send: message => socket.send(message), close: () => socket.close(), on: (event, fn) => { (listeners[event] ||= []).push(fn); } };
  let chosen = '';
  const waiting = setTimeout(() => { if (!chosen) socket.close(); }, 10_000);
  waiting.unref?.();
  socket.on('message', raw => {
    if (!chosen) {
      let message;
      try { message = JSON.parse(String(raw)); } catch { return; }
      if (message.event !== 'start') return;
      let name = 'classic';
      try { name = pick(message.start?.callSid) || 'classic'; } catch {}
      chosen = Object.hasOwn(sessions, name) ? name : 'classic';
      clearTimeout(waiting);
      sessions[chosen](proxy);
    }
    for (const fn of listeners.message) fn(raw);
  });
  socket.on('close', (...args) => { clearTimeout(waiting); for (const fn of listeners.close) fn(...args); });
}

export function callSessionConfig(env, { name = '', zone = 'America/Chicago', now = new Date(), memory = '' } = {}) {
  return {
    type: 'realtime',
    instructions: [directVoiceInstructions({ sellerName: name, timeZone: zone, now, channel: 'phone' }), ...PHONE_RULES, memory].filter(Boolean).join('\n'),
    output_modalities: ['audio'],
    max_output_tokens: 1024,
    audio: {
      input: {
        format: { type: 'audio/pcmu' },
        noise_reduction: { type: 'near_field' },
        turn_detection: { type: 'semantic_vad', eagerness: 'high', create_response: true, interrupt_response: true }
      },
      output: { format: { type: 'audio/pcmu' }, voice: directVoiceName(env) }
    },
    tools: [...DIRECT_VOICE_TOOLS, HANGUP_TOOL],
    tool_choice: 'auto'
  };
}

// socket: el WebSocket de Twilio ({ send, close, on }). claim(callSid, token) → la llamada verificada, una vez.
// talk(from, text, history) → la respuesta del agente ({ text, options, copied }) o null si el número ya no está vinculado.
// spoken(answer) → el texto para decir en voz. Open(url, options) abre el WebSocket hacia OpenAI.
// meter (opcional): la bolsa de minutos del plan. start(call) → { ok, callId }; finish(callId, segundos) al colgar.
// Sin minutos en la bolsa, la llamada sigue con el Coach clásico (más barato), no con la voz directa.
export function createRealtimeCallSession(socket, { claim, talk, spoken, env = process.env, Open, now = Date.now, limit = 30 * MINUTE, startWithin = 10_000, idleLimit = IDLE_LIMIT, meter = null, memoryFor = null }) {
  let meterCall = '', meterStart = 0;
  let call = null, streamSid = '', ai = null, closing = false, timer = null, opened = false, greeted = false;
  let lastItem = '', responseStart = null, latest = 0, marks = [], responding = false, waiting = null, lastRequested = null;
  let lastActivity = now(), watchdog = null, keypadBusy = Promise.resolve();
  const history = [], handled = new Set();
  const log = (...parts) => console.info('[mi-coach-llamada]', ...parts);
  const toTwilio = message => { try { socket.send(JSON.stringify(message)); } catch { /* llamada terminada */ } };
  const toAi = event => { if (ai?.readyState !== 1) return false; ai.send(JSON.stringify(event)); return true; };
  // OpenAI acepta una sola respuesta a la vez. Si ya está hablando (o el vendedor le acaba de hablar),
  // la respuesta pedida espera a que esa termine: así nunca se pierde lo que trajo una consulta.
  function respond(response) {
    if (responding) { waiting = response || waiting || {}; return; }
    // Solo cuenta como «en curso» si de verdad se envió (antes de conectar se pierde y se pide al abrir).
    lastRequested = response || {};
    if (toAi(response ? { type: 'response.create', response } : { type: 'response.create' })) responding = true;
    else waiting = lastRequested;
  }

  // Si la voz directa no arranca, la llamada sigue por turnos con la voz de siempre (Twilio vuelve a preguntar).
  function fallback(reason) {
    if (closing) return;
    log('Direct voice fallback:', reason);
    closing = true;
    if (call && !greeted) call.ending = 'fallback';
    try { ai?.close(); } catch {}
    socket.close();
  }
  function hangUp() {
    if (closing) return;
    closing = true;
    if (call) call.ending = 'bye';
    // Se cuelga cuando Twilio termina de reproducir la despedida.
    toTwilio({ event: 'mark', streamSid, mark: { name: 'bye' } });
  }

  // Interrumpir: Twilio deja de sonar lo que ya mandamos y OpenAI recorta su respuesta a lo que sí se oyó.
  function interrupt() {
    if (!marks.length || responseStart === null) return;
    const heard = Math.max(0, latest - responseStart);
    if (lastItem) toAi({ type: 'conversation.item.truncate', item_id: lastItem, content_index: 0, audio_end_ms: heard });
    toTwilio({ event: 'clear', streamSid });
    marks = []; lastItem = ''; responseStart = null;
  }

  async function runTools(items) {
    const calls = items.filter(item => item?.type === 'function_call' && item.call_id && !handled.has(item.call_id));
    if (!calls.length) return;
    let ending = false;
    for (const item of calls) {
      handled.add(item.call_id);
      let output;
      if (item.name === 'terminar_llamada') { ending = true; output = { ok: true }; }
      else {
        let question = '';
        try { question = String(JSON.parse(item.arguments || '{}').pregunta || '').trim().slice(0, 600); } catch {}
        if (!question) output = { ok: false, respuesta: 'No entendí qué consultar. Pídele que lo repita.' };
        else if (bareConfirmation.test(foldText(question))) {
          output = { ok: false, respuesta: 'Para confirmar o elegir una opción, pídele que marque el número en el teclado del teléfono.' };
        } else {
          const answer = await talk(call.from, question, history.slice(-4))
            .catch(() => ({ text: 'No pude terminar esa consulta. Revisa Mi día antes de repetirla, por si algo alcanzó a guardarse.', options: [] }));
          if (!answer) output = { ok: false, respuesta: 'Su número ya no está vinculado a Mi Coach. Dile que lo revise en Mis conexiones y despídete.' };
          else {
            history.push({ role: 'user', content: question }, { role: 'assistant', content: String(answer.text || '').slice(0, 1500) });
            if (history.length > 8) history.splice(0, history.length - 8);
            output = { ok: true, respuesta: keypadOptions(spoken(answer)).slice(0, 4000) };
          }
        }
      }
      if (closing) return;
      toAi({ type: 'conversation.item.create', item: { type: 'function_call_output', call_id: item.call_id, output: JSON.stringify(output) } });
    }
    if (ending) return hangUp();
    respond();
  }

  function onAi(raw) {
    let event;
    try { event = JSON.parse(String(raw)); } catch { return; }
    switch (event.type) {
      case 'response.output_audio.delta':
        if (!event.delta || closing) break;
        greeted = true;
        lastActivity = now();
        toTwilio({ event: 'media', streamSid, media: { payload: event.delta } });
        // Cada respuesta nueva se mide desde su propio inicio, para recortar bien si el vendedor la interrumpe.
        if (responseStart === null || (event.item_id && event.item_id !== lastItem)) responseStart = latest;
        if (event.item_id) lastItem = event.item_id;
        toTwilio({ event: 'mark', streamSid, mark: { name: 'r' } });
        marks.push('r');
        break;
      case 'input_audio_buffer.speech_started':
        lastActivity = now();
        interrupt();
        break;
      case 'response.created':
        responding = true;
        break;
      case 'response.done': {
        responding = false;
        if (waiting && !closing) { const next = waiting; waiting = null; respond(Object.keys(next).length ? next : null); }
        runTools(event.response?.output || []).catch(() => fallback('tool failed'));
        break;
      }
      case 'error':
        // Pidió una respuesta mientras otra seguía: se vuelve a pedir en cuanto termine.
        if (event.error?.code === 'conversation_already_has_active_response') { responding = true; waiting ||= lastRequested || {}; break; }
        console.warn('[mi-coach-llamada] Direct voice error:', event.error?.code || event.error?.type || 'error');
        if (!greeted) fallback('error before greeting');
        break;
    }
  }

  function open() {
    const model = String(env.COACH_CALL_VOICE_MODEL || env.COACH_DIRECT_VOICE_MODEL || DEFAULT_MODEL).trim();
    try {
      ai = Open('wss://api.openai.com/v1/realtime?model=' + encodeURIComponent(model), {
        headers: { Authorization: 'Bearer ' + env.OPENAI_API_KEY,
          'OpenAI-Safety-Identifier': crypto.createHash('sha256').update(String(call.userId || call.from)).digest('hex') }
      });
    } catch { return fallback('connect failed'); }
    const ready = setTimeout(() => { if (!opened) fallback('connect timeout'); }, 8000);
    ready.unref?.();
    ai.on('open', () => {
      opened = true;
      clearTimeout(ready);
      toAi({ type: 'session.update', session: callSessionConfig(env, { name: call.name, zone: call.zone, now: new Date(now()), memory: call.memory || '' }) });
      // Si llegó algo antes de conectar, se pide ahora; si no, el saludo.
      if (waiting) { const next = waiting; waiting = null; respond(Object.keys(next).length ? next : null); }
      else respond({ instructions: 'Eres tu Coach de TEC y hablas en español de México. Saluda en una sola frase: «Hola' + (call.name ? ' ' + call.name : '') + ', soy tu Coach de TEC. ¿En qué te ayudo?»' });
      log('Direct voice started');
    });
    ai.on('message', onAi);
    ai.on('error', () => fallback('socket error'));
    ai.on('close', () => { if (!closing) fallback('socket closed'); });
  }

  // Arranca la voz directa: tope de duración, vigilante de silencio y conexión con OpenAI.
  function begin() {
    timer = setTimeout(() => {
      respond({ instructions: 'Eres tu Coach de TEC. Dile en español que ya llevan un buen rato, despídete en una frase y usa terminar_llamada.' });
      // Si no se despide en un minuto (p. ej. le siguen hablando), se cuelga de todos modos.
      const hard = setTimeout(() => { if (!closing) { log('Direct voice hard limit'); hangUp(); socket.close(); } }, MINUTE);
      hard.unref?.();
    }, limit);
    timer.unref?.();
    // Sin voz de nadie por 2 minutos (teléfono olvidado en el bolsillo): se despide y cuelga.
    watchdog = setInterval(() => {
      if (closing || !opened || now() - lastActivity < idleLimit) return;
      log('Direct voice idle hang-up');
      hangUp();
      socket.close();
    }, 15_000);
    watchdog.unref?.();
    open();
  }

  const unclaimed = setTimeout(() => { if (!call) socket.close(); }, startWithin);
  unclaimed.unref?.();
  socket.on('message', raw => {
    let message;
    try { message = JSON.parse(String(raw)); } catch { return; }
    if (message.event === 'start' && !call) {
      streamSid = String(message.start?.streamSid || message.streamSid || '');
      call = claim(message.start?.callSid, message.start?.customParameters?.token);
      if (!call || !streamSid) { log('Live audio refused: call not verified'); socket.close(); return; }
      // Tope diario por número, igual que la app y la página.
      const day = new Date(now()).toISOString().slice(0, 10), key = call.from + ':' + day;
      for (const stored of dailyCalls.keys()) if (!stored.endsWith(day)) dailyCalls.delete(stored);
      const count = (dailyCalls.get(key) || 0) + 1;
      dailyCalls.set(key, count);
      if (count > CALLS_PER_DAY) { call.ending = 'fallback'; log('Direct voice daily cap reached'); socket.close(); return; }
      const started = call;
      if (!meter && !memoryFor) { begin(); return; }
      // Lo que el Coach sabe del vendedor, antes de conectar la voz (si falla, la llamada sigue sin memoria).
      const memory = memoryFor ? Promise.resolve().then(() => memoryFor(started)).catch(() => '') : Promise.resolve('');
      if (!meter) { memory.then(text => { started.memory = text; if (!closing) begin(); }); return; }
      Promise.all([Promise.resolve().then(() => meter.start(started)), memory]).then(([taken, text]) => {
        started.memory = text;
        if (closing) { if (taken?.ok) meter.finish(taken.callId, 0); return; }
        if (!taken?.ok) { started.ending = 'fallback'; log('Plan voice minutes used up'); socket.close(); return; }
        meterCall = taken.callId; meterStart = now();
        begin();
      }, () => { started.ending = 'fallback'; socket.close(); });
      return;
    }
    if (!call) return;
    if (message.event === 'media' && typeof message.media?.payload === 'string') {
      latest = Number(message.media.timestamp) || latest;
      if (opened && !closing) toAi({ type: 'input_audio_buffer.append', audio: message.media.payload });
    } else if (message.event === 'dtmf' && /^[0-9]$/.test(message.dtmf?.digit || '')) {
      // El número marcado va directo al agente (es la confirmación real del vendedor) y la voz solo cuenta el resultado.
      const digit = message.dtmf.digit;
      lastActivity = now();
      interrupt();
      keypadBusy = keypadBusy.then(async () => {
        const answer = await talk(call.from, digit, history.slice(-4)).catch(() => null);
        if (closing) return;
        const result = answer ? keypadOptions(spoken(answer)).slice(0, 3000) : 'No pude completar esa opción. Que lo intente otra vez.';
        if (answer) {
          history.push({ role: 'user', content: digit }, { role: 'assistant', content: String(answer.text || '').slice(0, 1500) });
          if (history.length > 8) history.splice(0, history.length - 8);
        }
        toAi({ type: 'conversation.item.create', item: { type: 'message', role: 'user', content: [{ type: 'input_text',
          text: '[Marqué el ' + digit + ' en el teclado. Respuesta del Coach: ' + result + '] Dímelo en voz, corto.' }] } });
        respond();
      }).catch(() => {});
    } else if (message.event === 'mark') {
      marks.shift();
      if (!marks.length) responseStart = null;
      if (message.mark?.name === 'bye') socket.close();
    } else if (message.event === 'stop') { log('Live audio stopped by Twilio'); socket.close(); }
  });
  socket.on('close', () => {
    clearTimeout(unclaimed); clearTimeout(timer); clearInterval(watchdog);
    if (meterCall) { const id = meterCall; meterCall = ''; Promise.resolve().then(() => meter.finish(id, (now() - meterStart) / 1000)).catch(() => {}); }
    closing = true;
    try { ai?.close(); } catch {}
  });
}
