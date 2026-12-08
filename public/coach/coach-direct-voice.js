(() => {
  'use strict';
  // Llamada en vivo con tu Coach de TEC: el teléfono habla directo con la voz de OpenAI (WebRTC). Un toque llama y otro
  // cuelga; se le puede interrumpir. Cuando hace falta un dato o una acción, la voz pide «consultar_coach» y aquí
  // se manda esa pregunta al chat normal del Coach, que contesta con sus herramientas y deja sus botones en el chat.
  const PATH = '/api/coach/voz-directa/llamada', END_PATH = '/api/coach/voz-directa/fin';
  const MAX_CALL_MS = 15 * 60 * 1000, IDLE_MS = 2 * 60 * 1000, AWAY_MS = 2 * 60 * 1000;
  const VOICE_KEY = 'tec-direct-voice';
  const VOICES = [['marin', 'Marin (mujer)'], ['cedar', 'Cedar'], ['ash', 'Ash'], ['echo', 'Echo'], ['verse', 'Verse'], ['ballad', 'Ballad']];
  const DEFAULT_VOICE = 'marin';
  const TRANSCRIPTION_EVENT = 'tec-transcripcion';
  const PHONE_ICON = '<svg viewBox="0 0 24 24" aria-hidden="true"><path class="call" d="M6.6 3.5 9 3l1.6 4-2 1.3a11 11 0 0 0 7.1 7.1l1.3-2 4 1.6-.5 2.4a2 2 0 0 1-2 1.6A15.6 15.6 0 0 1 3 5.5a2 2 0 0 1 1.6-2z"/><path class="wave" d="M15 3.5a5.5 5.5 0 0 1 5.5 5.5M15 7a2 2 0 0 1 2 2"/></svg>';
  const clock = ms => { const s = Math.floor(ms / 1000); return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`; };

  function storedVoice() {
    try { const value = window.localStorage.getItem(VOICE_KEY); if (VOICES.some(([id]) => id === value)) return value; } catch {}
    return DEFAULT_VOICE;
  }

  // Dentro de la app de iPhone la llamada la hace la app (sigue en segundo plano, con el androide flotando);
  // esta página solo la muestra. En Safari o Chrome la hace la página con WebRTC.
  function init({ accountId, forms = [], ask, onCallChange = () => {}, chatSession = () => ({}), showExchange = () => {} }) {
    if (!accountId || !forms.length || typeof ask !== 'function') return null;
    const nativeCall = window.webkit?.messageHandlers?.tecCall || null;
    if (!nativeCall && (!window.RTCPeerConnection || !navigator.mediaDevices?.getUserMedia)) return null;
    let phase = 'idle', pc = null, channel = null, stream = null, player = null, wakeLock = null;
    let callId = '', startedAt = 0, lastActivity = 0, hiddenAt = 0, timer = null, token = 0, voice = storedVoice();
    let caption = '', statusText = '', notice = '', toolRunning = false, toolsInFlight = 0, heardTimer = null, meterStop = () => {};
    let demoRecording = document.documentElement?.dataset?.tecDemoRecording === 'true';
    const handledCalls = new Set(), controls = [];

    function render() {
      const live = phase !== 'idle';
      for (const item of controls) {
        const recording = item.form.classList.contains('is-voice-recording');
        item.button.classList.toggle('is-live', live);
        item.button.setAttribute('aria-pressed', live ? 'true' : 'false');
        item.button.disabled = !live && (demoRecording || recording);
        item.button.title = live ? 'Colgar la llamada con tu Coach' : demoRecording ? 'Mientras grabas la demo, escríbele al Coach' : 'Hablar en vivo con tu Coach';
        item.button.setAttribute('aria-label', item.button.title);
        item.form.classList.toggle('is-live-call', live);
        item.panel.hidden = !live && !notice;
        item.panel.classList.toggle('is-live', live);
        item.panel.classList.toggle('is-listening', live && /^Te escucho/.test(statusText));
        item.state.textContent = live ? statusText : notice;
        item.caption.textContent = live ? caption : '';
        item.caption.hidden = !live || !caption;
        item.time.textContent = live && startedAt ? clock(Date.now() - startedAt) : '';
        item.time.hidden = !live;
        item.voice.value = voice;
        item.voiceRow.hidden = !live;
        item.hangup.hidden = !live;
      }
    }
    // El androide sigue la llamada: te escucha, piensa (también mientras revisa en TEC) o habla.
    const avatar = state => window.dispatchEvent(new CustomEvent('tec:coach-avatar', { detail: { state } }));
    const status = text => { statusText = text; avatar(/^Te escucho/.test(text) ? 'escuchando' : /hablando/.test(text) ? 'hablando' : 'pensando'); render(); };
    const send = event => { if (channel?.readyState === 'open') channel.send(JSON.stringify(event)); };
    // OpenAI acepta una sola respuesta a la vez: si el Coach sigue hablando, la siguiente espera a que termine
    // para no perder lo que trajo una consulta.
    let responding = false, waiting = null, lastRequested = null;
    function respond(response) {
      if (responding) { waiting = response || waiting || {}; return; }
      lastRequested = response || {};
      // Solo cuenta como «en curso» si de verdad salió; si el canal no está abierto, se pide al abrir.
      if (channel?.readyState !== 'open') { waiting = lastRequested; return; }
      responding = true;
      send(response ? { type: 'response.create', response } : { type: 'response.create' });
    }

    function audioSession(type) { try { if (navigator.audioSession && navigator.audioSession.type !== type) navigator.audioSession.type = type; } catch {} }

    // Al colgar se avisa cuánto duró para devolver a la bolsa del plan los minutos apartados que no se usaron.
    function reportEnd() {
      if (!startedAt && !callId) return;
      const body = JSON.stringify({ callId, seconds: startedAt ? Math.round((Date.now() - startedAt) / 1000) : 0 });
      callId = '';
      try { fetch(END_PATH, { method: 'POST', credentials: 'same-origin', keepalive: true, headers: { 'Content-Type': 'application/json' }, body }).catch(() => {}); } catch {}
    }

    function hangup(message = '', { fromNative = false } = {}) {
      if (nativeCall) window.TecCoachAvatar?.hold?.(false);
      if (phase !== 'idle' || callId) reportEnd();
      if (nativeCall && !fromNative && phase !== 'idle') nativeCall.postMessage({ action: 'hangup' }).catch(() => {});
      token++;
      window.clearInterval(timer); timer = null;
      window.clearTimeout(heardTimer); heardTimer = null;
      meterStop();
      try { channel?.close(); } catch {}
      try { pc?.getSenders().forEach(sender => sender.track?.stop()); pc?.close(); } catch {}
      stream?.getTracks().forEach(track => track.stop());
      if (player) { player.pause(); player.srcObject = null; player.remove(); }
      wakeLock?.release().catch(() => {});
      pc = channel = stream = player = wakeLock = null;
      const wasLive = phase !== 'idle';
      phase = 'idle'; caption = ''; statusText = ''; startedAt = 0; toolRunning = false; toolsInFlight = 0; handledCalls.clear(); responding = false; waiting = null; lastRequested = null;
      notice = message;
      if (wasLive) avatar('esperando');
      audioSession('auto');
      render();
      if (wasLive) onCallChange(false);
      if (message) window.setTimeout(() => { if (notice === message && phase === 'idle') { notice = ''; render(); } }, 8000);
    }

    async function runTools(items) {
      const calls = items.filter(item => item?.type === 'function_call' && item.call_id && !handledCalls.has(item.call_id));
      if (!calls.length) return;
      const mine = token;
      toolsInFlight += 1; toolRunning = true; lastActivity = Date.now();
      for (const call of calls) {
        handledCalls.add(call.call_id);
        let question = '';
        try { question = String(JSON.parse(call.arguments || '{}').pregunta || '').trim(); } catch {}
        let output;
        if (call.name !== 'consultar_coach' || !question) output = { ok: false, respuesta: 'No entendí qué consultar. Pídele al vendedor que lo repita.' };
        else {
          status('Revisando en TEC…');
          try {
            // Lo que va haciendo el Coach («Revisando tu calendario…») se ve también en la llamada.
            const result = await ask(question, text => { if (mine === token && text) status(text); });
            output = { ok: result?.ok === true, respuesta: String(result?.reply || 'El Coach no pudo contestar en este momento.').replace(/\*\*/g, '').slice(0, 6000) };
            if (result?.hasActions) output.nota = 'Lo que se propone también queda con su botón en el chat de TEC.';
          } catch (error) {
            output = { ok: false, respuesta: error?.message || 'El Coach no pudo contestar en este momento.' };
          }
        }
        if (mine !== token) return;
        send({ type: 'conversation.item.create', item: { type: 'function_call_output', call_id: call.call_id, output: JSON.stringify(output) } });
      }
      // Con dos consultas a la vez, «revisando» sigue hasta que terminen las dos.
      toolsInFlight = Math.max(0, toolsInFlight - 1); toolRunning = toolsInFlight > 0; lastActivity = Date.now();
      respond();
      status('Tu Coach está hablando');
    }

    function onEvent(event) {
      if (!event?.type) return;
      switch (event.type) {
        case 'input_audio_buffer.speech_started':
          window.clearTimeout(heardTimer);
          lastActivity = Date.now(); caption = ''; if (!toolRunning) status('Te escucho');
          break;
        case 'input_audio_buffer.speech_stopped':
          // Si la respuesta tarda, se avisa que sí te escuchó: nunca un silencio sin explicación.
          window.clearTimeout(heardTimer);
          heardTimer = window.setTimeout(() => { if (phase === 'live' && !toolRunning && statusText === 'Te escucho') status('Te escuché, estoy pensando…'); }, 900);
          break;
        case 'conversation.item.input_audio_transcription.completed':
          if (event.transcript) { caption = `Tú: ${String(event.transcript).trim()}`; render(); }
          break;
        case 'response.output_audio_transcript.delta':
          window.clearTimeout(heardTimer);
          lastActivity = Date.now();
          if (!caption.startsWith('Coach: ')) caption = 'Coach: ';
          caption += event.delta || '';
          if (!toolRunning && statusText !== 'Tu Coach está hablando') { status('Tu Coach está hablando'); break; }
          render();
          break;
        case 'output_audio_buffer.stopped':
          if (!toolRunning) status('Te escucho');
          break;
        case 'response.created':
          responding = true;
          break;
        case 'response.done': {
          lastActivity = Date.now();
          responding = false;
          if (waiting) { const next = waiting; waiting = null; respond(Object.keys(next).length ? next : null); }
          runTools(event.response?.output || []);
          break;
        }
        case 'error':
          // La transcripción de lo que dice el vendedor es solo un subtítulo: si falla, la llamada sigue.
          if (event.error?.event_id === TRANSCRIPTION_EVENT) break;
          // Pidió una respuesta mientras otra seguía: se vuelve a pedir en cuanto termine.
          if (event.error?.code === 'conversation_already_has_active_response') { responding = true; waiting ||= lastRequested || {}; break; }
          console.warn('Voz directa', event.error?.code || event.error?.type || 'error');
          break;
      }
    }

    // Las barritas del panel se mueven con tu voz mientras te escucha: así se ve que el micrófono sí te oye.
    function startMeter(captured, mine) {
      const Context = window.AudioContext || window.webkitAudioContext;
      if (!Context || !window.requestAnimationFrame) return;
      let context, frame;
      try {
        context = new Context();
        const source = context.createMediaStreamSource(captured), analyser = context.createAnalyser();
        analyser.fftSize = 512; source.connect(analyser);
        const data = new Float32Array(analyser.fftSize);
        let level = 0;
        const update = () => {
          if (mine !== token) return;
          analyser.getFloatTimeDomainData(data);
          let energy = 0; for (const sample of data) energy += sample * sample;
          level = Math.max(level * 0.8, Math.min(1, Math.sqrt(energy / data.length) * 7));
          controls.forEach(item => item.panel.style.setProperty('--live-level', level.toFixed(3)));
          frame = window.requestAnimationFrame(update);
        };
        context.resume?.().catch(() => {});
        update();
      } catch { context?.close?.().catch(() => {}); return; }
      meterStop = () => {
        window.cancelAnimationFrame(frame);
        context?.close?.().catch(() => {});
        controls.forEach(item => item.panel.style.removeProperty('--live-level'));
        meterStop = () => {};
      };
    }

    function keepAwake(mine) {
      navigator.wakeLock?.request?.('screen').then(lock => { if (mine === token && phase !== 'idle') wakeLock = lock; else lock.release().catch(() => {}); }, () => {});
    }

    // resumeText: al volver de conectar algo, la llamada nueva sigue con lo que el vendedor había pedido.
    async function callNative(resumeText) {
      window.TecCoachAvatar?.hold?.(true);
      const mine = ++token;
      notice = ''; phase = 'connecting'; caption = '';
      status('Llamando a tu Coach…');
      onCallChange(true);
      try {
        await nativeCall.postMessage({ action: 'start', accountId: String(accountId), ...chatSession(), voice,
          timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone || 'America/Chicago', resumeText: String(resumeText || '') });
        if (mine !== token) return;
        if (phase === 'connecting') phase = 'live';
        startedAt ||= Date.now();
        window.clearInterval(timer); timer = window.setInterval(render, 1000);
        render();
      } catch (error) {
        if (mine === token) hangup(String(error?.message || error || 'No pude conectar la llamada.'), { fromNative: true });
      }
    }

    async function call({ resumeText = '' } = {}) {
      if (nativeCall) {
        // Ya hay llamada: lo que pasó (p. ej. «Ya conecté mi hoja») se le dice dentro de la misma llamada.
        if (phase !== 'idle') { if (resumeText) nativeCall.postMessage({ action: 'say', text: String(resumeText) }).catch(() => {}); return; }
        if (demoRecording) return;
        return callNative(resumeText);
      }
      if (phase !== 'idle' || demoRecording) return;
      const mine = ++token;
      notice = ''; phase = 'connecting'; handledCalls.clear(); caption = '';
      status('Llamando a tu Coach…');
      onCallChange(true);
      // El reproductor se crea dentro del toque para que el navegador deje sonar la voz.
      player = document.createElement('audio');
      player.autoplay = true; player.setAttribute('playsinline', ''); player.hidden = true;
      document.body.append(player);
      player.play().catch(() => {});
      try {
        audioSession('play-and-record');
        const captured = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true }, video: false });
        if (mine !== token) { captured.getTracks().forEach(track => track.stop()); return; }
        stream = captured;
        startMeter(captured, mine);
        pc = new RTCPeerConnection();
        pc.ontrack = event => { if (player && mine === token) { player.srcObject = event.streams[0]; player.play().catch(() => {}); } };
        stream.getTracks().forEach(track => pc.addTrack(track, stream));
        channel = pc.createDataChannel('oai-events');
        channel.addEventListener('message', message => { if (mine !== token) return; try { onEvent(JSON.parse(message.data)); } catch {} });
        channel.addEventListener('open', () => {
          if (mine !== token) return;
          phase = 'live'; startedAt = lastActivity = Date.now();
          send({ type: 'session.update', event_id: TRANSCRIPTION_EVENT, session: { type: 'realtime', audio: { input: { transcription: { model: 'gpt-realtime-whisper', language: 'es' } } } } });
          if (resumeText) {
            send({ type: 'conversation.item.create', item: { type: 'message', role: 'user', content: [{ type: 'input_text', text: String(resumeText).slice(0, 1500) }] } });
            respond();
          } else {
            // El saludo va como indicación aparte: si fuera «instructions» de la respuesta, reemplazaría las del Coach
            // (su nombre, su voz y sus reglas) y saldría «[tu nombre]».
            send({ type: 'conversation.item.create', item: { type: 'message', role: 'system', content: [{ type: 'input_text', text: 'La llamada acaba de empezar: saluda al vendedor por su nombre en una sola frase corta y pregúntale en qué le ayudas.' }] } });
            respond();
          }
          status('Tu Coach está hablando');
          keepAwake(mine);
          timer = window.setInterval(tick, 1000);
        });
        pc.addEventListener('connectionstatechange', () => {
          if (mine === token && ['failed', 'closed'].includes(pc?.connectionState)) hangup('Se cortó la llamada. Toca el teléfono para volver a llamar.');
        });
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);
        const response = await fetch(PATH, {
          method: 'POST', credentials: 'same-origin',
          headers: {
            'Content-Type': 'application/sdp', 'X-TEC-Account-ID': String(accountId), 'X-TEC-Voice': voice,
            'X-TEC-Time-Zone': Intl.DateTimeFormat().resolvedOptions().timeZone || ''
          },
          body: offer.sdp
        });
        callId = response.headers.get('X-TEC-Call-ID') || '';
        if (!response.ok) {
          const data = await response.json().catch(() => ({}));
          throw new Error(data.error || 'No pude conectar la llamada. Vuelve a intentarlo.');
        }
        const answer = await response.text();
        if (mine !== token) return;
        await pc.setRemoteDescription({ type: 'answer', sdp: answer });
      } catch (error) {
        if (mine !== token) return;
        const message = error?.name === 'NotAllowedError'
          ? 'El micrófono está bloqueado. ' + (window.TecCoachVoice?.microphoneSettings?.() || 'Activa el micrófono para TEC.')
          : error?.message || 'No pude conectar la llamada.';
        hangup(message);
      }
    }

    function tick() {
      const now = Date.now();
      if (phase !== 'live') return;
      if (now - startedAt >= MAX_CALL_MS) return hangup('La llamada llegó a 15 minutos y colgué. Toca el teléfono para seguir.');
      if (!toolRunning && now - lastActivity >= IDLE_MS) return hangup('Colgué porque no escuché nada en 2 minutos.');
      render();
    }

    for (const form of forms) {
      const tools = form.querySelector('.coach-voice-tools') || form;
      const button = document.createElement('button');
      button.type = 'button'; button.className = 'coach-live-call'; button.innerHTML = PHONE_ICON;
      button.addEventListener('click', event => { event.preventDefault(); if (phase === 'idle') call(); else hangup('Llamada terminada.'); });
      tools.prepend(button);
      const panel = document.createElement('div');
      panel.className = 'coach-live-panel'; panel.hidden = true;
      const head = document.createElement('div'); head.className = 'coach-live-head';
      // Piloto «Tu día»: el androide aparece grande en la llamada.
      // En la app de iPhone el androide ya está en el círculo de la app; aquí no se repite.
      if (window.TecCoachMuse?.enabled && window.TecCoachAvatar && !nativeCall) panel.append(window.TecCoachAvatar.create({ size: 96, className: 'coach-live-avatar' }));
      const dot = document.createElement('span'); dot.className = 'coach-live-dot'; dot.setAttribute('aria-hidden', 'true');
      const state = document.createElement('span'); state.className = 'coach-live-state'; state.setAttribute('role', 'status'); state.setAttribute('aria-live', 'polite');
      const time = document.createElement('span'); time.className = 'coach-live-time'; time.setAttribute('aria-hidden', 'true');
      const hangupButton = document.createElement('button'); hangupButton.type = 'button'; hangupButton.className = 'coach-live-hangup'; hangupButton.textContent = 'Colgar';
      hangupButton.addEventListener('click', () => hangup('Llamada terminada.'));
      const meter = document.createElement('span'); meter.className = 'coach-live-meter'; meter.setAttribute('aria-hidden', 'true'); meter.innerHTML = '<i></i><i></i><i></i><i></i>';
      head.append(dot, state, meter, time, hangupButton);
      const captionNode = document.createElement('p'); captionNode.className = 'coach-live-caption'; captionNode.hidden = true;
      const voiceRow = document.createElement('label'); voiceRow.className = 'coach-live-voice';
      const voiceLabel = document.createElement('span'); voiceLabel.textContent = 'Voz';
      const select = document.createElement('select');
      VOICES.forEach(([id, label]) => { const option = document.createElement('option'); option.value = id; option.textContent = label; select.append(option); });
      // La voz no cambia a media llamada: se cuelga y se vuelve a llamar con la nueva para compararlas de oído.
      select.addEventListener('change', () => {
        voice = VOICES.some(([id]) => id === select.value) ? select.value : DEFAULT_VOICE;
        try { window.localStorage.setItem(VOICE_KEY, voice); } catch {}
        if (phase !== 'idle') { hangup(''); call(); }
      });
      voiceRow.append(voiceLabel, select);
      panel.append(head, captionNode, voiceRow);
      form.append(panel);
      controls.push({ form, button, panel, state, caption: captionNode, time, voice: select, voiceRow, hangup: hangupButton });
      // En la app la llamada sigue aunque se cierre el chat (queda la burbuja del androide).
      form.closest('dialog')?.addEventListener('close', () => { if (phase !== 'idle' && !nativeCall) hangup('Colgué al cerrar el Coach.'); });
      new MutationObserver(render).observe(form, { attributes: true, attributeFilter: ['class'] });
    }

    window.addEventListener('tec:demo-recording', event => {
      demoRecording = event.detail?.recording === true;
      if (demoRecording && phase !== 'idle') hangup('Estás grabando la demo: colgué la llamada. Escríbele al Coach mientras tanto.');
      else render();
    });
    window.addEventListener('tec:coach-session-change', () => { if (phase !== 'idle') hangup('Cambiaste de conversación y colgué la llamada.'); });
    // Con la pantalla bloqueada el teléfono puede congelar la página; si estuvo fuera mucho rato, se cuelga al volver.
    document.addEventListener('visibilitychange', () => {
      if (nativeCall) return;
      if (document.hidden) { hiddenAt = Date.now(); return; }
      if (phase !== 'idle' && hiddenAt && Date.now() - hiddenAt > AWAY_MS) hangup('Colgué porque la pantalla estuvo apagada un rato.');
      hiddenAt = 0;
    });
    window.addEventListener('pagehide', () => { if (phase !== 'idle' && !nativeCall) hangup(''); });
    if (nativeCall) {
      // La app avisa aquí lo que pasa en la llamada, y pregunta al chat cuando la voz necesita datos.
      window.TecNativeCall = Object.freeze({
        receive(event) {
          if (!event?.type) return;
          if (event.type === 'end') { if (phase !== 'idle') hangup(String(event.message || ''), { fromNative: true }); return; }
          if (phase === 'idle') { phase = 'live'; startedAt ||= Date.now(); window.clearInterval(timer); timer = window.setInterval(render, 1000); onCallChange(true); window.TecCoachAvatar?.hold?.(true); }
          if (event.type === 'status') status(String(event.text || ''));
          else if (event.type === 'caption') { caption = String(event.text || ''); render(); }
        },
        async ask(question) {
          const result = await ask(String(question || ''), text => { if (text) status(text); });
          return { ok: result?.ok === true, reply: String(result?.reply || 'El Coach no pudo contestar en este momento.'), hasActions: Boolean(result?.hasActions) };
        }
      });
      // Al volver a la página (p. ej. después de conectar Google) la llamada puede seguir: se muestra, y lo que se
      // habló mientras la página no estaba aparece en el chat.
      nativeCall.postMessage({ action: 'status' }).then(state => {
        (Array.isArray(state?.exchanges) ? state.exchanges : []).forEach(item => { try { showExchange(item); } catch {} });
        if (!state?.active || phase !== 'idle') return;
        phase = 'live'; startedAt = Number(state.startedAt) || Date.now(); caption = String(state.caption || '');
        window.TecCoachAvatar?.hold?.(true);
        window.clearInterval(timer); timer = window.setInterval(render, 1000);
        onCallChange(true);
        status(String(state.status || 'Te escucho'));
      }).catch(() => {});
    }
    render();
    const isLive = () => nativeCall ? nativeCall.postMessage({ action: 'status' }).then(state => Boolean(state?.active), () => phase !== 'idle') : Promise.resolve(phase !== 'idle');
    return { hangup: () => hangup(''), start: (options = {}) => { if (phase === 'idle' || (nativeCall && options.resumeText)) call(options); },
      get active() { return phase !== 'idle'; }, get native() { return Boolean(nativeCall); }, isLive };
  }

  window.TecCoachDirectVoice = Object.freeze({ init });
})();
