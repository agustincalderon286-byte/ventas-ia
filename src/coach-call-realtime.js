import crypto from 'node:crypto';
import { directVoiceInstructions, directVoiceName, DIRECT_VOICE_TOOLS } from './coach-direct-voice.js';

// Llamada por teléfono con la voz directa de OpenAI. Twilio manda el audio de la llamada (μ-law a 8 kHz) y
// OpenAI lo entiende tal cual: no se transcribe ni se genera la voz aparte, así contesta casi al instante y
// se le puede interrumpir. Para datos o acciones usa «consultar_coach», que pasa la pregunta al mismo agente
// de WhatsApp y de la llamada de siempre. No se graba la llamada.

const MINUTE = 60_000;
const DEFAULT_MODEL = 'gpt-realtime-2.1';
const HANGUP_TOOL = Object.freeze({
  type: 'function',
  name: 'terminar_llamada',
  description: 'Termina la llamada cuando el vendedor se despide o pide colgar. Despídete en una frase corta antes de usarla.',
  parameters: { type: 'object', properties: {}, additionalProperties: false }
});
const PHONE_RULES = [
  'Esta conversación es una llamada de teléfono: no hay pantalla. Nunca digas que algo quedó en el chat; si la respuesta trae opciones, dilas con su número para que el vendedor diga o marque el número.',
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

export function callSessionConfig(env, { name = '', zone = 'America/Chicago', now = new Date() } = {}) {
  return {
    type: 'realtime',
    instructions: [directVoiceInstructions({ sellerName: name, timeZone: zone, now }), ...PHONE_RULES].join('\n'),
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
export function createRealtimeCallSession(socket, { claim, talk, spoken, env = process.env, Open, now = Date.now, limit = 30 * MINUTE, startWithin = 10_000 }) {
  let call = null, streamSid = '', ai = null, closing = false, timer = null, opened = false, greeted = false;
  let lastItem = '', responseStart = null, latest = 0, marks = [], responding = false, waiting = null;
  const history = [], handled = new Set();
  const log = (...parts) => console.info('[mi-coach-llamada]', ...parts);
  const toTwilio = message => { try { socket.send(JSON.stringify(message)); } catch { /* llamada terminada */ } };
  const toAi = event => { if (ai?.readyState === 1) ai.send(JSON.stringify(event)); };
  // OpenAI acepta una sola respuesta a la vez. Si ya está hablando (o el vendedor le acaba de hablar),
  // la respuesta pedida espera a que esa termine: así nunca se pierde lo que trajo una consulta.
  function respond(response) {
    if (responding) { waiting = response || waiting || {}; return; }
    responding = true;
    toAi(response ? { type: 'response.create', response } : { type: 'response.create' });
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
        else {
          const answer = await talk(call.from, question, history.slice(-4))
            .catch(() => ({ text: 'No pude terminar esa consulta. Revisa Mi día antes de repetirla, por si algo alcanzó a guardarse.', options: [] }));
          if (!answer) output = { ok: false, respuesta: 'Su número ya no está vinculado a Mi Coach. Dile que lo revise en Mis conexiones y despídete.' };
          else {
            history.push({ role: 'user', content: question }, { role: 'assistant', content: String(answer.text || '').slice(0, 1500) });
            if (history.length > 8) history.splice(0, history.length - 8);
            output = { ok: true, respuesta: spoken(answer).slice(0, 4000) };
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
        toTwilio({ event: 'media', streamSid, media: { payload: event.delta } });
        if (responseStart === null) responseStart = latest;
        if (event.item_id) lastItem = event.item_id;
        toTwilio({ event: 'mark', streamSid, mark: { name: 'r' } });
        marks.push('r');
        break;
      case 'input_audio_buffer.speech_started':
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
        if (event.error?.code === 'conversation_already_has_active_response') { responding = true; waiting ||= {}; break; }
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
      toAi({ type: 'session.update', session: callSessionConfig(env, { name: call.name, zone: call.zone, now: new Date(now()) }) });
      respond({ instructions: 'Saluda en una sola frase: «Hola' + (call.name ? ' ' + call.name : '') + ', soy tu Coach de TEC. ¿En qué te ayudo?»' });
      log('Direct voice started');
    });
    ai.on('message', onAi);
    ai.on('error', () => fallback('socket error'));
    ai.on('close', () => { if (!closing) fallback('socket closed'); });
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
      timer = setTimeout(() => {
        respond({ instructions: 'Dile que ya llevan un buen rato, despídete en una frase y usa terminar_llamada.' });
      }, limit);
      timer.unref?.();
      open();
      return;
    }
    if (!call) return;
    if (message.event === 'media' && typeof message.media?.payload === 'string') {
      latest = Number(message.media.timestamp) || latest;
      if (opened && !closing) toAi({ type: 'input_audio_buffer.append', audio: message.media.payload });
    } else if (message.event === 'dtmf' && /^[0-9]$/.test(message.dtmf?.digit || '')) {
      interrupt();
      toAi({ type: 'conversation.item.create', item: { type: 'message', role: 'user', content: [{ type: 'input_text', text: 'Marqué el ' + message.dtmf.digit }] } });
      respond();
    } else if (message.event === 'mark') {
      marks.shift();
      if (!marks.length) responseStart = null;
      if (message.mark?.name === 'bye') socket.close();
    } else if (message.event === 'stop') { log('Live audio stopped by Twilio'); socket.close(); }
  });
  socket.on('close', () => {
    clearTimeout(unclaimed); clearTimeout(timer);
    closing = true;
    try { ai?.close(); } catch {}
  });
}
