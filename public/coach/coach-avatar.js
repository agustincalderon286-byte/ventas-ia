(() => {
  'use strict';
  // El androide de «tu Coach de TEC». Cambia según lo que hace el Coach: escuchando, pensando o hablando.
  // Cualquier parte de la app avisa con el evento «tec:coach-avatar» y todos los muñequitos en pantalla cambian juntos.
  // Cada estado es un video en bucle de 5 s (los que hizo Agustín); la foto del primer cuadro sale mientras carga.
  const STATES = ['escuchando', 'pensando', 'hablando'];
  const ALIAS = { esperando: 'escuchando' };
  const VIDEOS = true;
  const VERSION = '20261205-androide2';
  const BASE = '/coach/assets/avatar/';
  const LABELS = { escuchando: 'Tu Coach te escucha', pensando: 'Tu Coach está pensando', hablando: 'Tu Coach está hablando' };
  let current = 'escuchando', held = false;
  const mounted = new Set();
  const reduced = () => window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches;
  const src = (state, ext) => BASE + state + '.' + ext + '?v=' + VERSION;

  // Un muñequito que ya estuvo en pantalla y se quitó (p. ej. al rearmar «Tu día») se olvida: deja de observarse
  // y su video suelta lo que tenía cargado.
  function forget(item) {
    mounted.delete(item);
    item.observer?.disconnect();
    if (item.video) { item.video.pause(); item.video.replaceChildren(); item.video.removeAttribute('poster'); try { item.video.load(); } catch {} }
  }
  function prune() {
    for (const item of mounted) { if (item.root.isConnected) item.seen = true; else if (item.seen) forget(item); }
  }

  function paint(item) {
    const state = current;
    item.root.dataset.state = state;
    item.root.setAttribute('aria-label', LABELS[state]);
    item.image.src = src(state, 'jpg');
    if (!item.video) return;
    if (item.video.dataset.state === state) return;
    item.video.dataset.state = state;
    item.video.poster = src(state, 'jpg');
    item.video.replaceChildren(...[['mp4', 'video/mp4'], ['webm', 'video/webm']].map(([ext, type]) => {
      const source = document.createElement('source'); source.src = src(state, ext); source.type = type; return source;
    }));
    item.video.load();
    if (item.visible && !document.hidden && !held) item.video.play().catch(() => {});
  }

  function create({ size = 48, className = '' } = {}) {
    const root = document.createElement('span');
    root.className = 'tec-avatar' + (className ? ' ' + className : '');
    root.style.setProperty('--tec-avatar-size', size + 'px');
    root.setAttribute('role', 'img');
    const image = document.createElement('img');
    image.alt = ''; image.decoding = 'async'; image.width = size; image.height = size;
    root.append(image);
    let video = null;
    if (VIDEOS && !reduced()) {
      video = document.createElement('video');
      video.muted = true; video.defaultMuted = true; video.loop = true; video.autoplay = true; video.playsInline = true;
      video.setAttribute('muted', ''); video.setAttribute('autoplay', ''); video.setAttribute('loop', ''); video.setAttribute('playsinline', ''); video.setAttribute('aria-hidden', 'true');
      // No se descarga hasta que se ve en pantalla (la foto sale mientras tanto).
      video.preload = 'none';
      // Si el video no carga, se queda la foto.
      video.addEventListener('error', () => { video.hidden = true; }, true);
      root.append(video);
    }
    const item = { root, image, video, visible: true, seen: false, observer: null };
    // Solo se reproduce mientras se ve en pantalla, para no gastar batería.
    if (video && typeof IntersectionObserver !== 'undefined') {
      item.visible = false;
      item.observer = new IntersectionObserver(entries => {
        if (!root.isConnected) { if (item.seen) forget(item); return; }
        item.seen = true;
        item.visible = entries.some(entry => entry.isIntersecting);
        if (item.visible) video.preload = 'auto';
        if (item.visible && !document.hidden && !held) video.play().catch(() => {}); else video.pause();
      });
      item.observer.observe(root);
    } else if (video) video.preload = 'auto';
    prune();
    mounted.add(item);
    paint(item);
    return root;
  }

  function setState(state) {
    const next = ALIAS[state] || state;
    if (!STATES.includes(next) || next === current) return;
    current = next;
    for (const item of mounted) { if (item.root.isConnected) paint(item); else if (item.seen) forget(item); }
  }

  window.addEventListener('tec:coach-avatar', event => setState(event.detail?.state));
  // La app de iPhone (y el modo de ahorro de batería) solo deja arrancar videos después de un toque:
  // con cualquier toque se ponen a andar los que estén en pantalla y detenidos.
  const wake = () => { if (document.hidden || held) return; for (const item of mounted) if (item.video && item.visible && item.video.paused && item.root.isConnected) item.video.play().catch(() => {}); };
  for (const type of ['pointerdown', 'touchend', 'click', 'keydown']) document.addEventListener(type, wake, { capture: true, passive: true });
  // Fuera de pantalla los videos se pausan para no gastar batería.
  document.addEventListener('visibilitychange', () => {
    for (const item of mounted) if (item.video) { if (document.hidden || !item.visible || held) item.video.pause(); else item.video.play().catch(() => {}); }
  });
  // Mientras la app de iPhone tiene una llamada, los videos de la página se quedan en su foto: así no le
  // mueven el sonido del teléfono a la llamada (el androide que se mueve es el de la app).
  function hold(value) {
    held = Boolean(value);
    for (const item of mounted) {
      if (!item.video) continue;
      item.video.hidden = held;
      if (held) item.video.pause(); else if (item.visible && !document.hidden) item.video.play().catch(() => {});
    }
  }
  window.TecCoachAvatar = Object.freeze({ create, setState, hold, get state() { return current; } });
})();
