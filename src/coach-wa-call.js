// «Llámale a Jorge»: el vendedor marca al número de Mi Coach y habla con el mismo agente que en WhatsApp.
// Solo contesta a un número vinculado y activo, y solo si el operador garantiza el número que llama
// (STIR/SHAKEN nivel A): un identificador falsificado no puede leer la agenda de nadie.
// No se graba la llamada ni se guarda lo que se dijo; solo el contexto cifrado del agente, igual que en WhatsApp.
import express from 'express';
import { speechText } from './coach-voice.js';
import { COACH_CALL_STREAM, liveToken } from './coach-wa-live-call.js';

export const COACH_CALL_WEBHOOK = '/webhooks/twilio/voice';
const turnPath = COACH_CALL_WEBHOOK + '/turn';
const waitPath = COACH_CALL_WEBHOOK + '/wait';
const afterPath = COACH_CALL_WEBHOOK + '/after';
const MINUTE = 60_000;
const CALL_LIMIT = 30 * MINUTE;
const MAX_TURNS = 40;
const WAIT_STEP = 7000; // Twilio waits 15 s for each answer, including the time to make Jorge's voice.
const MAX_WAITS = 5;
const callSid = /^CA[a-f0-9]{32}$/i;
const goodbye = /^(?:adios|bye|eso es todo|es todo|nada mas|ya es todo|ya esta|gracias(?: jorge)?(?: adios)?|muchas gracias|hasta luego|cuelga|colgar)$/;
const fold = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[¿?¡!.,]/g, ' ').replace(/\s+/g, ' ').trim();
const escape = value => String(value).replace(/[<>&'"]/g, char => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', "'": '&apos;', '"': '&quot;' })[char]);
const hints = 'Coach, Mi día, qué sigue, a quién le marco, siguiente llamada, no contestó, volver a llamar, no le interesa, sacó cita, mi agenda, mi última demo, 4 en 14, confirmar, opción uno, opción dos';

export function attested(value) {
  return /^TN-Validation-Passed-A(?:-[A-Za-z]+)?$/.test(String(value || ''));
}

// Lo que Jorge dice en voz: sin enlaces ni signos, con las opciones dichas por número.
export function spokenAnswer(answer) {
  let words = speechText(answer.speech || answer.text).replace(/\+\d{8,15}|\b\d{10,11}\b/g, number => number.replace(/\D/g, '').split('').join(' '))
    .replace(/[✓✔•·]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 900);
  const options = (answer.options || []).slice(0, 5);
  if (options.length) {
    words += ' ' + options.map((label, index) => 'Opción ' + (index + 1) + ': ' + label + '.').join(' ') + ' Di el número de la opción o márcalo.';
  }
  if (answer.copied) words += ' Te lo mandé también por WhatsApp.';
  return words || 'Listo.';
}

// live(): true cuando el audio en vivo está listo (librería ws cargada y claves de voz); si no, la llamada va por turnos.
export function createCoachCall({ config, inbox, validate, voice, live = () => false, now = Date.now, waitStep = WAIT_STEP }) {
  const calls = new Map();
  const parser = express.urlencoded({ extended: false, limit: '64kb' });
  const xml = (res, body) => res.type('text/xml').send('<?xml version="1.0" encoding="UTF-8"?><Response>' + body + '</Response>');

  // Fixed phrases are spoken once and reused for 10 minutes (the stored audio lasts 15), so a turn makes one audio, not two.
  const fixed = new Map();
  async function say(text, { reuse = false } = {}) {
    const kept = reuse && fixed.get(text);
    if (kept && now() - kept.at < 10 * MINUTE) return kept.xml;
    try {
      const url = voice ? await voice(text) : null;
      if (url) {
        const xmlPlay = '<Play>' + escape(url) + '</Play>';
        if (reuse) fixed.set(text, { xml: xmlPlay, at: now() });
        return xmlPlay;
      }
    } catch { console.warn('[mi-coach-llamada] Jorge voice unavailable; using Twilio voice.'); }
    return '<Say language="es-MX">' + escape(text) + '</Say>';
  }
  const listen = async text => '<Gather input="speech dtmf" language="es-MX" speechTimeout="auto" timeout="8" numDigits="1" ' +
    'action="' + turnPath + '" method="POST" hints="' + escape(hints) + '">' + await say(text) + '</Gather>' +
    await say('No te escuché. Cuando quieras, vuelve a llamarme.', { reuse: true }) + '<Hangup/>';
  const end = async text => await say(text) + '<Hangup/>';

  function sweep() {
    for (const [sid, call] of calls) if (now() - call.started > CALL_LIMIT) calls.delete(sid);
  }
  // A signed request from Twilio for this line and account; From is the caller as Twilio received it.
  function signed(req) {
    const body = req.body || {};
    // The reason is logged without numbers, so a rejected call can be explained.
    const reject = reason => { console.warn('[mi-coach-llamada] Request rejected:', req.path, reason); return null; };
    if (!validate(req)) return reject('signature');
    if (body.AccountSid !== config.accountSid || body.To !== '+' + config.phone) return reject('account or number');
    if (!callSid.test(body.CallSid || '')) return reject('call id');
    const from = /^\+([1-9]\d{6,14})$/.exec(body.From || '')?.[1];
    return from && from !== config.phone ? { sid: body.CallSid, from } : reject('caller id');
  }

  // Respond with the answer if it is ready within one step; otherwise keep the line busy and check again.
  async function deliver(res, call) {
    const ready = await Promise.race([call.pending, new Promise(resolve => setTimeout(() => resolve(undefined), waitStep).unref())]);
    if (ready === undefined) {
      call.waits += 1;
      if (call.waits > MAX_WAITS) {
        call.pending = null;
        return xml(res, await listen('No alcancé a terminar esa consulta. Revisa Mi día antes de repetirla, por si algo alcanzó a guardarse. ¿Te ayudo con otra cosa?'));
      }
      return xml(res, (call.waits === 1 ? await say('Dame un momento.', { reuse: true }) : '<Pause length="1"/>') + '<Redirect method="POST">' + waitPath + '</Redirect>');
    }
    call.pending = null;
    if (!ready) {
      calls.delete(call.sid);
      return xml(res, await end('Tu número ya no está vinculado a Mi Coach. Revisa Mis conexiones.'));
    }
    return xml(res, await listen(spokenAnswer(ready)));
  }

  function register(app) {
    if (!config.ready || !inbox) return;
    app.post(COACH_CALL_WEBHOOK, parser, async (req, res) => {
      const event = signed(req);
      if (!event) return res.sendStatus(403);
      sweep();
      try {
        const who = attested(req.body.StirVerstat) ? await inbox.caller(event.from) : null;
        console.info('[mi-coach-llamada] Call', who ? 'answered' : attested(req.body.StirVerstat) ? 'declined: not linked' : 'declined: caller not verified');
        if (!who) {
          return xml(res, await end('Hola, soy tu Coach de TEC. Esta línea es para vendedores de TEC con su número vinculado. Si eres vendedor, vincúlalo en Mis conexiones, dentro de TEC. Gracias por llamar.'));
        }
        const name = String(who.user.name || '').trim().split(/\s+/)[0];
        const call = { sid: event.sid, from: event.from, name, started: now(), turns: 0, waits: 0, pending: null,
          userId: String(who.user._id || ''), account: String(who.user.email || '').toLowerCase(), zone: String(who.binding?.zone || '') };
        calls.set(event.sid, call);
        if (live()) {
          // Single-use token, valid one minute: only this verified call can open its live audio.
          call.token = liveToken();
          call.tokenUntil = now() + MINUTE;
          return xml(res, '<Connect action="' + afterPath + '" method="POST"><Stream url="wss://totalelitecoaching.com' + COACH_CALL_STREAM + '">' +
            '<Parameter name="token" value="' + call.token + '"/></Stream></Connect>');
        }
        return xml(res, await listen('Hola' + (name ? ' ' + name : '') + ', soy tu Coach de TEC. ¿En qué te ayudo?'));
      } catch (error) {
        console.warn('[mi-coach-llamada] Call setup failed:', error?.name || 'error');
        return xml(res, await end('Ahorita no puedo atenderte. Escríbeme por WhatsApp o inténtalo en unos minutos.'));
      }
    });

    app.post(turnPath, parser, async (req, res) => {
      const event = signed(req);
      if (!event) return res.sendStatus(403);
      const call = calls.get(event.sid);
      // Only calls verified at the start; the From of each signed request must stay the same.
      if (!call || call.from !== event.from) return xml(res, await end('Se cortó la sesión. Vuelve a llamarme.'));
      if (call.pending) return deliver(res, call);
      const digits = /^[1-9]$/.test(req.body.Digits || '') ? req.body.Digits : '';
      const text = digits || String(req.body.SpeechResult || '').trim().slice(0, 600);
      if (!text) return xml(res, await listen('No te entendí. ¿Me lo repites?'));
      if (goodbye.test(fold(text)) || call.turns >= MAX_TURNS || now() - call.started > CALL_LIMIT) {
        calls.delete(event.sid);
        return xml(res, await end('Con gusto. Aquí estoy cuando me necesites.'));
      }
      call.turns += 1;
      call.waits = 0;
      call.pending = inbox.talk(event.from, text).catch(() => ({ text: 'No pude terminar esa consulta. Revisa Mi día antes de repetirla, por si algo alcanzó a guardarse.', options: [] }));
      return deliver(res, call);
    });

    // When the live audio closes: hang up after a goodbye; otherwise keep talking turn by turn.
    app.post(afterPath, parser, async (req, res) => {
      const event = signed(req);
      if (!event) return res.sendStatus(403);
      const call = calls.get(event.sid);
      // CallStatus «completed»: you hung up; nothing more to say.
      if (!call || call.from !== event.from || call.ending === 'bye' || req.body.CallStatus === 'completed') {
        calls.delete(event.sid);
        return res.type('text/xml').send('<?xml version="1.0" encoding="UTF-8"?><Response><Hangup/></Response>');
      }
      console.warn('[mi-coach-llamada] Live audio ended early; continuing turn by turn. Status:', /^[a-z-]{1,20}$/.test(req.body.CallStatus || '') ? req.body.CallStatus : 'unknown');
      return xml(res, await listen('Se me trabó la línea un momento. Sigamos: ¿en qué te ayudo?'));
    });

    app.post(waitPath, parser, async (req, res) => {
      const event = signed(req);
      if (!event) return res.sendStatus(403);
      const call = calls.get(event.sid);
      if (!call || call.from !== event.from || !call.pending) return xml(res, await end('Se cortó la sesión. Vuelve a llamarme.'));
      return deliver(res, call);
    });
  }
  // The live audio claims the call once, with its token, before the minute runs out.
  function claim(sid, token) {
    const call = calls.get(String(sid || ''));
    if (!call?.token || typeof token !== 'string' || token !== call.token || now() > call.tokenUntil) return null;
    call.token = null;
    return call;
  }
  // Qué llamada abre el audio, sin gastar su ficha: sirve para elegir la voz directa o la de siempre.
  function peek(sid) {
    const call = calls.get(String(sid || ''));
    return call?.token && now() <= call.tokenUntil ? { account: call.account } : null;
  }
  return { register, claim, peek, active: () => calls.size };
}
