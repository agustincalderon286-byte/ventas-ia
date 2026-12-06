// Llamada en vivo con Jorge: Twilio manda el audio de la llamada por WebSocket (Media Streams) y Jorge contesta
// con su voz de Azure mientras se genera. El servidor detecta cuándo terminas de hablar (0.6 s de silencio),
// transcribe esa frase y responde; si hablas encima de Jorge, se calla y te escucha.
// No se graba la llamada: el audio de cada frase vive solo en memoria hasta transcribirse.
import { randomBytes } from 'node:crypto';

export const COACH_CALL_STREAM = '/webhooks/twilio/voice/stream';
const FRAME = 160; // 20 ms de μ-law a 8 kHz
const MINUTE = 60_000;
const goodbye = /^(?:adios|bye|eso es todo|es todo|nada mas|ya es todo|ya esta|gracias(?: jorge)?(?: adios)?|muchas gracias|hasta luego|cuelga|colgar)$/;
const fold = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[¿?¡!.,]/g, ' ').replace(/\s+/g, ' ').trim();
export const FILLER = 'Déjame revisar.';
// Lo que se dice mientras el otro habla para mostrar que escuchas: no es una pregunta ni corta a Jorge.
const backchannel = /^(?:aja|aha|mhm|mm+|ajam|ok|okay|oki|si|sip|claro|sale|va|bueno|ah|eh|oh|ya|orale|perfecto|exacto|entiendo)(?: (?:si|ok|claro|ya))*$/;

// G.711 μ-law → PCM16 little-endian.
export function mulawToPcm(buffer) {
  const out = Buffer.alloc(buffer.length * 2);
  for (let i = 0; i < buffer.length; i++) {
    const u = ~buffer[i] & 0xff;
    let t = ((u & 0x0f) << 3) + 0x84;
    t <<= (u & 0x70) >> 4;
    out.writeInt16LE((u & 0x80) ? 0x84 - t : t - 0x84, i * 2);
  }
  return out;
}

export function wav8k(pcm) {
  const header = Buffer.alloc(44);
  header.write('RIFF'); header.writeUInt32LE(36 + pcm.length, 4); header.write('WAVE', 8); header.write('fmt ', 12);
  header.writeUInt32LE(16, 16); header.writeUInt16LE(1, 20); header.writeUInt16LE(1, 22); header.writeUInt32LE(8000, 24);
  header.writeUInt32LE(16000, 28); header.writeUInt16LE(2, 32); header.writeUInt16LE(16, 34); header.write('data', 36); header.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([header, pcm]);
}

// Detector de voz por energía con piso de ruido adaptable. onSpeech: llevas medio segundo hablando (para callar a Jorge).
// onUtterance: terminaste la frase (0.6 s de silencio) con al menos 240 ms de voz.
export function createVoiceDetector({ onSpeech, onStart, onUtterance, silenceFrames = 30, maxFrames = 1500, bargeFrames = 25 }) {
  let floor = 200, voiced = 0, run = 0, silence = 0, speaking = false, announced = false;
  let frames = [];
  const before = [];
  let pending = Buffer.alloc(0);
  function frame(pcm) {
    let sum = 0;
    for (let i = 0; i < pcm.length; i += 2) { const s = pcm.readInt16LE(i); sum += s * s; }
    const rms = Math.sqrt(sum / (pcm.length / 2));
    const loud = rms > Math.max(500, floor * 3.5);
    if (!speaking) {
      floor = loud ? floor : floor * 0.95 + rms * 0.05;
      before.push(pcm); if (before.length > 10) before.shift();
      run = loud ? run + 1 : 0;
      if (run >= 3) { speaking = true; frames = [...before]; voiced = run; silence = 0; announced = false; onStart?.(); }
      return;
    }
    frames.push(pcm);
    if (loud) { voiced += 1; silence = 0; } else silence += 1;
    if (!announced && voiced >= bargeFrames) { announced = true; onSpeech?.(); }
    if (silence >= silenceFrames || frames.length >= maxFrames) {
      const enough = voiced >= 12;
      const audio = Buffer.concat(frames);
      speaking = false; run = 0; frames = []; before.length = 0;
      if (enough) onUtterance(audio);
    }
  }
  return {
    feed(mulaw) {
      pending = Buffer.concat([pending, mulaw]);
      while (pending.length >= FRAME) { frame(mulawToPcm(pending.subarray(0, FRAME))); pending = pending.subarray(FRAME); }
    }
  };
}

// Each sentence goes to Azure as soon as the previous one is sent, so Jorge starts talking after the first.
const sentences = text => String(text).split(/(?<=[.!?…]["»)]*)\s+/).map(part => part.trim()).filter(Boolean);

// One live call. socket: { send(string), close(), on('message'|'close', fn) } as the ws library gives it.
// claim(callSid, token) → the verified call ({ from, name }) once, or null.
export function createLiveSession(socket, { claim, talk, transcribe, speak, spoken, filler, now = Date.now, fillerDelay = 900, limit = 30 * MINUTE, startWithin = 10_000 }) {
  let streamSid = '', call = null, generation = 0, controller = null, marks = 0, played = 0, closing = false, turns = 0;
  let queue = Promise.resolve(), waiting = 0, started = 0, timer = null, fillerAt = -Infinity, overlapping = false;
  const history = [];
  const send = message => { try { socket.send(JSON.stringify(message)); } catch { /* call already gone */ } };
  const log = (...parts) => console.info('[mi-coach-llamada]', ...parts);
  const fallback = reason => { log('Live audio fallback:', reason); call.ending = 'fallback'; closing = true; socket.close(); };
  const speakingNow = () => played < marks;
  function hush() {
    generation += 1;
    controller?.abort();
    if (speakingNow()) send({ event: 'clear', streamSid });
  }
  // Speaks text sentence by sentence as Azure produces it. Returns false if it was interrupted.
  async function say(text) {
    const mine = generation;
    for (const part of sentences(text)) {
      if (mine !== generation) return false;
      controller = new AbortController();
      const push = chunk => { if (mine === generation) send({ event: 'media', streamSid, media: { payload: Buffer.from(chunk).toString('base64') } }); };
      try {
        if (part === FILLER && filler) { for (const chunk of await filler()) push(chunk); }
        else await speak(part, push, controller.signal);
      } catch (error) {
        // Being interrupted cancels the voice on purpose: that is not a voice failure.
        if (mine !== generation) return false;
        throw error;
      }
      if (mine !== generation) return false;
      marks += 1;
      send({ event: 'mark', streamSid, mark: { name: 'm' + marks } });
    }
    return true;
  }
  function finish(text) {
    if (closing) return;
    closing = true;
    call.ending = 'bye';
    void say(text).catch(() => null).then(() => {
      marks += 1;
      send({ event: 'mark', streamSid, mark: { name: 'bye' } });
    });
  }
  async function turn(input) {
    let text = input;
    const began = now();
    if (Buffer.isBuffer(input)) {
      try { text = String(await transcribe(wav8k(input)) || '').trim().slice(0, 600); }
      catch { log('Transcription failed'); if (!waiting) await say('No te escuché bien. ¿Me lo repites?').catch(() => null); return; }
    }
    const heard = now();
    if (!text || closing) return;
    // «Ajá», «ok», «sí» dichos mientras Jorge hablaba: lo escuchas, no le estás preguntando nada.
    if (input.overlapped && backchannel.test(fold(text))) return;
    if (goodbye.test(fold(text)) || (turns += 1) > 40 || now() - started > limit) return finish('Con gusto. Aquí estoy cuando me necesites.');
    const answer = talk(call.from, text, history.slice(-4)).catch(() => ({ text: 'No pude terminar esa consulta. Revisa Mi día antes de repetirla, por si algo alcanzó a guardarse.', options: [] }));
    const quick = await Promise.race([answer, new Promise(resolve => setTimeout(() => resolve(undefined), fillerDelay).unref?.())]);
    // «Déjame revisar» una sola vez: no se repite si ya lo dijo hace poco aunque lo interrumpas.
    if (quick === undefined && !waiting && now() - fillerAt > 15_000) { fillerAt = now(); await say(FILLER).catch(() => null); }
    const ready = await answer;
    log('Turn timing ms:', 'transcribe', heard - began, 'answer', now() - heard);
    if (waiting) return; // ya dijiste otra cosa: esa respuesta va primero
    if (!ready) return finish('Tu número ya no está vinculado a Mi Coach. Revisa Mis conexiones.');
    history.push({ role: 'user', content: text }, { role: 'assistant', content: ready.text });
    if (history.length > 8) history.splice(0, history.length - 8);
    try { if (await say(spoken(ready))) fillerAt = -Infinity; }
    catch { fallback('voice failed'); }
  }
  const enqueue = (input, overlapped = false) => {
    if (Buffer.isBuffer(input)) input = Object.assign(input, { overlapped });
    waiting += 1;
    queue = queue.then(() => { waiting -= 1; return turn(input); }).catch(() => null);
  };
  const detector = createVoiceDetector({
    onStart: () => { overlapping = speakingNow(); },
    onSpeech: () => { if (speakingNow() && !closing) hush(); },
    onUtterance: audio => { if (call && !closing) enqueue(audio, overlapping); }
  });

  // A connection that does not present a verified call quickly is closed.
  const unclaimed = setTimeout(() => { if (!call) socket.close(); }, startWithin);
  unclaimed.unref?.();
  socket.on('message', async raw => {
    let message;
    try { message = JSON.parse(String(raw)); } catch { return; }
    if (message.event === 'start' && !call) {
      streamSid = String(message.start?.streamSid || message.streamSid || '');
      call = claim(message.start?.callSid, message.start?.customParameters?.token);
      if (!call || !streamSid) { log('Live audio refused: call not verified'); socket.close(); return; }
      log('Live audio started');
      started = now();
      timer = setTimeout(() => finish('Ya llevamos un buen rato. Te dejo para que sigas; llámame cuando quieras.'), limit);
      timer.unref?.();
      try { await say('Hola' + (call.name ? ' ' + call.name : '') + ', soy tu Coach de TEC. ¿En qué te ayudo?'); }
      catch { fallback('greeting voice failed'); }
      return;
    }
    if (!call) return;
    if (message.event === 'media' && typeof message.media?.payload === 'string') detector.feed(Buffer.from(message.media.payload, 'base64'));
    else if (message.event === 'dtmf' && /^[0-9]$/.test(message.dtmf?.digit || '')) { hush(); enqueue(message.dtmf.digit); }
    else if (message.event === 'mark') {
      played += 1;
      if (message.mark?.name === 'bye') socket.close();
    }
    else if (message.event === 'stop') { log('Live audio stopped by Twilio'); socket.close(); }
  });
  socket.on('close', () => { clearTimeout(unclaimed); clearTimeout(timer); generation += 1; controller?.abort(); });
}

// Fichas de un solo uso para que solo una llamada verificada abra el audio en vivo.
export function liveToken() { return randomBytes(24).toString('hex'); }

// Conecta el WebSocket de Twilio al servidor HTTP. Sin la librería ws, la llamada sigue por turnos.
export async function attachLiveCalls(server, { session, load = () => import('ws') }) {
  let WebSocketServer;
  try { ({ WebSocketServer } = await load()); } catch { console.warn('[mi-coach-llamada] Live audio unavailable; calls stay turn by turn.'); return false; }
  const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
  server.on('upgrade', (req, socket, head) => {
    const path = String(req.url || '').split('?')[0];
    if (path !== COACH_CALL_STREAM) {
      if (server.listenerCount('upgrade') === 1) socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, ws => session(ws));
  });
  return true;
}
