(() => {
  'use strict';
  // TEC Coach con pocos botones (piloto COACH_MUSE_STYLE_EMAILS):
  // · tarjetas «Conectar» dentro del chat que regresan al mismo chat y siguen con lo que pediste;
  // · «Tu día», la primera pantalla, con tarjetas que se arman solas con tus datos de TEC;
  // · una barra de abajo con cuatro botones: Tu día, Coach, Cierre y Más.
  const RESUME_KEY = 'tec-muse-resume', LAST_KEY = 'tec-muse-last-question', SUMMARY_PATH = '/api/coach/conexiones/resumen',
    LOGO_PATH = '/coach/assets/conexiones/', LOGO_VERSION = '20261206';
  // Las tarjetas ya no se esconden ni se califican: se borra lo que quedó guardado de antes para que todas vuelvan a salir.
  const OLD_KEYS = ['tec-muse-hidden', 'tec-muse-liked'];
  const RESUME_MS = 20 * 60 * 1000, REFRESH_MS = 5 * 60 * 1000, RETRY_FIRST_MS = 30 * 1000, RETRY_MS = 2 * 60 * 1000;
  const SERVICES = {
    gmail: { logo: 'gmail', name: 'Gmail', inline: 'tu Gmail', why: 'Para leer tus correos y los avisos de HyCite.', glyph: 'M4 7l8 6 8-6M4 6h16v12H4z' },
    calendar: { logo: 'calendar', name: 'Google Calendar', inline: 'tu Google Calendar', why: 'Para ver tus citas y agendar nuevas.', glyph: 'M5 6h14v13H5zM5 10h14M9 4v4M15 4v4' },
    sheets: { logo: 'sheets', name: 'Google Sheets', inline: 'tu hoja de Google', why: 'Para leer tus leads, referidos y la agenda del telemarketing.', glyph: 'M5 4h14v16H5zM5 9h14M5 14h14M10 9v11' },
    // Tu WhatsApp con tu Coach (para el negocio, nunca para escribir a clientes): se vincula en Mis conexiones con tu número.
    whatsapp: { logo: 'whatsapp', name: 'Tu Coach en WhatsApp', inline: 'tu WhatsApp', why: 'Para escribirle o mandarle audios a tu Coach desde tu WhatsApp.',
      page: '/mis-conexiones/#mi-coach-whatsapp', glyph: 'M5 19l1.3-3.9A7.5 7.5 0 1 1 9 18z' },
    contacts: { logo: 'contacts', name: 'Contactos de Google', inline: 'tus Contactos de Google', why: 'Para encontrar a tus clientes por su nombre.', glyph: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM5 20a7 7 0 0 1 14 0' }
  };
  const SERVICE_OF_RESULT = { connected: 'gmail', sendEnabled: 'gmail', calendarConnected: 'calendar', availabilityConnected: 'calendar',
    availabilityMissing: 'calendar', contactsConnected: 'contacts', sheetsConnected: 'sheets', sheetsCreated: 'sheets', sheetsMapped: 'sheets', sheetsImported: 'sheets' };
  const PROBLEMS = {
    denied: 'Google no dio el permiso. Si quieres, inténtalo otra vez y toca «Permitir».',
    expired: 'La conexión tardó demasiado y se canceló. Inténtalo otra vez.',
    calendarWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.',
    contactsWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.',
    sheetsWrongAccount: 'Elige en Google la misma cuenta que usas en TEC.'
  };
  let enabled = false, callActive = () => false;
  const storage = { get(key) { try { return window.sessionStorage.getItem(key); } catch { return null; } },
    set(key, value) { try { window.sessionStorage.setItem(key, value); } catch {} }, drop(key) { try { window.sessionStorage.removeItem(key); } catch {} } };
  const el = (tag, className, text) => { const node = document.createElement(tag); if (className) node.className = className; if (text !== undefined) node.textContent = text; return node; };
  const icon = path => { const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg'); svg.setAttribute('viewBox', '0 0 24 24'); svg.setAttribute('aria-hidden', 'true');
    const p = document.createElementNS('http://www.w3.org/2000/svg', 'path'); p.setAttribute('d', path); svg.append(p); return svg; };

  function rememberQuestion(text) { if (enabled && text) storage.set(LAST_KEY, String(text).slice(0, 2000)); }

  // Tarjetas «Conectar» que el Coach pone dentro del chat cuando le falta una conexión.
  // `items` trae el estado de cada cuenta ({id, connected}); sin él, todas salen con su botón «Conectar».
  function connectList(items, { reconnect = false } = {}) {
    const wrap = el('div', 'muse-connect-list');
    for (const item of items.filter(entry => Object.hasOwn(SERVICES, entry.id)).slice(0, 5)) {
      const id = item.id, service = SERVICES[id];
      const card = el('div', 'muse-connect-card' + (item.connected ? ' is-connected' : ''));
      // El logo oficial de cada servicio de Google, guardado dentro de TEC (carga rápido y sin pedirle nada a Google).
      const badge = el('span', 'muse-connect-icon is-logo');
      const logo = el('img'); logo.src = LOGO_PATH + service.logo + '.png?v=' + LOGO_VERSION; logo.alt = ''; logo.width = 32; logo.height = 32; logo.decoding = 'async';
      logo.addEventListener('error', () => { badge.classList.remove('is-logo'); badge.replaceChildren(icon(service.glyph)); }, { once: true });
      badge.append(logo);
      const copy = el('div', 'muse-connect-copy');
      copy.append(el('strong', '', service.name), el('small', '', service.why));
      card.append(badge, copy);
      if (item.connected) card.append(el('span', 'muse-connect-done', '✓ Conectado'));
      else {
        const button = el('button', 'muse-connect-button', reconnect ? 'Volver a conectar' : 'Conectar');
        button.type = 'button';
        button.addEventListener('click', async () => {
          // WhatsApp no pasa por Google: se vincula con tu número en su sección de Mis conexiones.
          if (service.page) { window.location.href = service.page; return; }
          // Si estaba en llamada, al volver se ofrece seguirla (ir a Google corta la llamada).
          const resume = { question: storage.get(LAST_KEY) || '', service: id, at: Date.now(), inCall: Boolean(callActive()) };
          // En la app de iPhone, Google se abre en una ventana de Safari con un pase de un solo uso: ahí no está la
          // sesión de la app. La app se queda abierta detrás y revisa sola cuándo quedó conectado.
          if (nativeApp() && HANDOFF_SERVICES.includes(id) && summaryRequest) {
            button.disabled = true; button.textContent = 'Abriendo Google…';
            try {
              const pass = await summaryRequest(HANDOFF_PATH, { method: 'POST', body: { service: id }, headers: { 'X-TEC-Account-ID': accountOf() }, timeoutMs: 12000 });
              if (typeof pass?.url !== 'string' || !/^https:\/\//.test(pass.url)) throw new Error('sin pase');
              storage.set(RESUME_KEY, JSON.stringify({ ...resume, inApp: true }));
              watchConnection(id);
              window.location.href = pass.url;
            } catch {
              button.textContent = 'No se pudo abrir Google. Toca para intentar otra vez';
            } finally { window.setTimeout(() => { button.disabled = false; if (/Abriendo/.test(button.textContent)) button.textContent = 'Conectar'; }, 4000); }
            return;
          }
          storage.set(RESUME_KEY, JSON.stringify(resume));
          window.location.href = '/mis-conexiones/?conectar=' + encodeURIComponent(id) + '&desde=chat';
        });
        card.append(button);
      }
      wrap.append(card);
    }
    return wrap.childElementCount ? wrap : null;
  }

  // Qué cuentas puede conectar este vendedor y cuáles ya tiene, como la hoja «Connect» de Muse.
  let summaryRequest = null, ownerId = '', onConnected = null, watchTimer = 0;
  const accountOf = () => ownerId;
  const HANDOFF_PATH = '/api/coach/conexiones/pase', HANDOFF_SERVICES = ['sheets', 'calendar', 'contacts'];
  const WATCH_MS = 4000, WATCH_LIMIT_MS = 15 * 60 * 1000;
  const nativeApp = () => Boolean(window.webkit?.messageHandlers?.tecCall) || /TEC-iOS/.test(navigator.userAgent || '');
  // Mientras la ventana de Safari está abierta encima, la app sigue viva: cada 4 s pregunta si ya quedó conectado.
  function watchConnection(service) {
    window.clearTimeout(watchTimer);
    const started = Date.now();
    const tick = async () => {
      let items = [];
      try { items = await readSummary(); } catch {}
      if (items.some(item => item.id === service && item.connected)) { if (onConnected) onConnected(service); return; }
      if (Date.now() - started < WATCH_LIMIT_MS) watchTimer = window.setTimeout(tick, WATCH_MS);
    };
    watchTimer = window.setTimeout(tick, WATCH_MS);
  }
  function readSummary() {
    if (!summaryRequest) return Promise.reject(new Error('sin lector'));
    return summaryRequest(SUMMARY_PATH, { timeoutMs: 12000 }).then(data => (Array.isArray(data?.services) ? data.services : [])
      .filter(item => item && Object.hasOwn(SERVICES, item.id)).map(item => ({ id: item.id, connected: item.connected === true })));
  }
  function overviewCards() {
    const box = el('div', 'muse-connect-overview');
    const wait = el('p', 'muse-connect-wait', 'Revisando tus conexiones…'); wait.setAttribute('role', 'status');
    box.append(wait);
    readSummary().then(items => {
      const list = items.length ? connectList(items) : null;
      box.replaceChildren(list || el('p', 'muse-connect-wait', 'Por ahora tu cuenta no tiene conexiones disponibles.'));
    }, () => {
      const link = el('a', 'muse-feed-action', 'Abrir Mis conexiones'); link.href = '/mis-conexiones/';
      box.replaceChildren(el('p', 'muse-connect-wait', 'No pude revisar tus conexiones.'), link);
    });
    return box;
  }

  function connectionCards(action, { connected = false } = {}) {
    if (!enabled) return null;
    if (action?.overview) return overviewCards();
    const services = (Array.isArray(action?.services) ? action.services : []).filter(id => Object.hasOwn(SERVICES, id));
    if (!services.length) return null;
    return connectList(services.map(id => ({ id, connected })), { reconnect: Boolean(action.reconnect) });
  }

  // Al volver de Google: avisa en el chat y, si todo salió bien, termina lo que habías pedido.
  function resumeAfterConnect(handlers) {
    const params = new URLSearchParams(window.location.search);
    const code = params.get('conexion');
    // Desde la app de iPhone no se regresa con ?conexion=: la app avisa cuando ve la cuenta conectada.
    onConnected = service => { window.clearTimeout(watchTimer); finishConnect(CONNECTED_CODE[service], handlers); };
    if (!code) return;
    params.delete('conexion');
    const url = new URL(window.location.href); url.search = params.toString();
    window.history.replaceState(null, '', url);
    finishConnect(code, handlers);
  }

  const CONNECTED_CODE = { sheets: 'sheetsConnected', calendar: 'calendarConnected', contacts: 'contactsConnected' };
  function finishConnect(code, { ask, openChat, addMessage, call, callLive }) {
    if (!code) return;
    let resume = null;
    try { resume = JSON.parse(storage.get(RESUME_KEY) || 'null'); } catch {}
    storage.drop(RESUME_KEY);
    const fresh = resume && Date.now() - Number(resume.at || 0) < RESUME_MS;
    const service = SERVICE_OF_RESULT[code] || (fresh && Object.hasOwn(SERVICES, resume.service) ? resume.service : '');
    openChat();
    if (SERVICE_OF_RESULT[code]) {
      const pending = fresh && resume.question ? resume.question : '';
      if (pending && resume.inCall && call && callLive) {
        // En la app de iPhone la llamada siguió mientras se conectaba: se le avisa dentro de la misma llamada.
        const text = 'Ya conecté ' + SERVICES[service].inline + '. Sigue con lo que te pedí: ' + pending;
        const shown = callLive().then(live => {
          if (!live) return false;
          addMessage('Listo, ya conectamos ' + SERVICES[service].inline + '. Le avisé a tu Coach en la llamada para que siga.');
          call({ resumeText: text });
          return true;
        }, () => false);
        shown.then(done => { if (!done) offerResume(); });
        return;
      }
      if (pending && resume.inCall && call) return offerResume();
      function offerResume() {
        // La llamada se cortó al ir a Google: un toque la retoma donde iba (o se sigue por escrito).
        const handles = addMessage('Listo, ya conectamos ' + SERVICES[service].inline + '. Mientras se conectaba se cortó la llamada; ¿la seguimos?');
        handles.forEach(handle => {
          const bar = el('div', 'muse-resume-actions');
          const again = el('button', 'muse-connect-button', 'Seguir la llamada'); again.type = 'button';
          const write = el('button', 'muse-feed-action', 'Seguir por escrito'); write.type = 'button';
          const done = () => bar.querySelectorAll('button').forEach(button => { button.disabled = true; });
          again.addEventListener('click', () => { done(); call({ resumeText: 'Ya conecté ' + SERVICES[service].inline + '. Sigue con lo que te pedí: ' + pending }); });
          write.addEventListener('click', () => { done(); ask(pending); });
          bar.append(again, write);
          handle.card.append(bar);
        });
        return;
      }
      const handles = addMessage('Listo, ya conectamos ' + SERVICES[service].inline + '.' + (pending ? ' Sigo con lo que me pediste.' : ''));
      handles.forEach(handle => { const cards = connectionCards({ services: [service] }, { connected: true }); if (cards) handle.card.append(cards); });
      if (pending) window.setTimeout(() => ask(pending), 400);
      return;
    }
    const handles = addMessage(PROBLEMS[code] || 'No se completó la conexión. Puedes intentarlo otra vez.');
    if (service) handles.forEach(handle => { const cards = connectionCards({ services: [service] }); if (cards) handle.card.append(cards); });
  }

  // ---------- Tu día ----------
  function feedCard({ kind, tone = 'info', title, text, rows = [], actions = [] }) {
    const card = el('article', 'muse-feed-card is-' + tone);
    card.dataset.kind = kind;
    card.append(el('h3', '', title));
    if (text) card.append(el('p', '', text));
    if (rows.length) {
      const box = el('dl', 'muse-feed-rows');
      rows.filter(([, value]) => value).forEach(([label, value]) => { box.append(el('dt', '', label), el('dd', '', value)); });
      if (box.childElementCount) card.append(box);
    }
    if (actions.length) {
      const bar = el('div', 'muse-feed-actions');
      actions.forEach(action => {
        const node = action.href ? el('a', 'muse-feed-action', action.label) : el('button', 'muse-feed-action', action.label);
        if (action.href) { node.href = action.href; node.target = '_blank'; node.rel = 'noopener noreferrer'; }
        else { node.type = 'button'; node.addEventListener('click', action.run); }
        if (action.primary) node.classList.add('is-primary');
        bar.append(node);
      });
      card.append(bar);
    }
    return card;
  }

  const mapsLink = address => 'https://www.google.com/maps/search/?api=1&query=' + encodeURIComponent(address);

  function buildCards(state, { talk, setWorkspace, visitPending, connections = null, desk = null }) {
    const cards = [];
    const citas = state?.citas || {};
    for (const row of (citas.agenda || []).slice(0, 6)) {
      cards.push({ kind: 'cita', tone: 'urgent', title: (row.time ? 'Cita a las ' + row.time : 'Cita de hoy') + (row.client ? ' con ' + row.client : ''),
        text: row.origin ? 'La agendó el telemarketing · ' + row.origin : 'La agendó el telemarketing.', rows: [['Dirección', row.address]],
        actions: [...(row.address ? [{ label: 'Cómo llegar', href: mapsLink(row.address) }] : []),
          // «Antes de salir»: el Coach junta la cita, tu calendario y lo que cambió (solo con el asistente con herramientas).
          ...(desk?.can?.assistant ? [{ label: 'Antes de salir', run: () => talk('Antes de salir a mi cita de hoy' + (row.client ? ' con ' + row.client : '') + ': ¿qué debo saber?') }] : []),
          { label: 'Prepárame la demo', primary: true, run: () => talk('Prepárame para la demo de hoy' + (row.time ? ' a las ' + row.time : '') + (row.client ? ' con ' + row.client : '') + '.') }] });
    }
    const events = (citas.events || []).filter(event => event.at > Date.now() - 60 * 60 * 1000).slice(0, 5);
    if (events.length) {
      cards.push({ kind: 'calendario', tone: 'urgent', title: 'Hoy en tu calendario', text: events.map(event => event.time + ' · ' + event.title).join('\n'),
        actions: [{ label: 'Revisarlo con el Coach', primary: true, run: () => talk('¿Qué tengo hoy en mi calendario y cómo me preparo?') }] });
    }
    if (visitPending) {
      cards.push({ kind: 'visita', tone: 'pending', title: 'A tu última demo le faltan datos', text: 'Contesta lo que falta para guardar los referidos, la encuesta y el seguimiento.',
        actions: [{ label: 'Completar', primary: true, run: () => talk('') }] });
    }
    // Las cuentas que faltan, con las que ya están: el vendedor ve qué puede conectar sin tener que preguntar.
    if (connections?.some(item => !item.connected)) {
      const missing = connections.filter(item => !item.connected).length;
      cards.push({ kind: 'conexiones', tone: 'pending', title: missing === 1 ? 'Te falta conectar una cuenta' : 'Conecta tus cuentas',
        text: 'Así tu Coach ve tus citas, tu hoja y tus correos sin que tengas que pedírselo.', connectItems: connections });
    }
    for (const exhibitor of state?.exhibitorsToday || []) {
      cards.push({ kind: 'exhibidor', tone: 'info', title: 'Exhibidor hoy en ' + exhibitor.place,
        rows: [['Hora', [exhibitor.start, exhibitor.end].filter(Boolean).join(' a ')], ['Dirección', exhibitor.address]],
        actions: exhibitor.address ? [{ label: 'Cómo llegar', href: mapsLink(exhibitor.address), primary: true }] : [] });
    }
    const goal = state?.goal;
    if (goal) {
      const target = goal.personal || goal.standard;
      cards.push({ kind: 'meta', tone: goal.remaining ? 'info' : 'done', title: 'Llevas ' + goal.weekLeads + ' de ' + target + ' leads esta semana',
        text: goal.remaining ? 'Te faltan ' + goal.remaining + ': unos ' + goal.dailyTarget + ' por día en lo que queda de la semana.' : '¡Ya llegaste a tu meta de la semana!',
        progress: Math.min(1, goal.weekLeads / Math.max(1, target)),
        actions: goal.remaining ? [{ label: 'Plan para hoy', primary: true, run: () => talk('Hazme un plan para hoy para llegar a mi meta de leads.') }] : [] });
    }
    if (state?.askExhibitor) {
      cards.push({ kind: 'sin-exhibidor', tone: 'pending', title: 'No tienes exhibidor esta semana', text: 'Anota tus horarios de exhibidor para que el Coach te los recuerde.',
        actions: [{ label: 'Anotar exhibidor', primary: true, run: () => setWorkspace('actividad') }] });
    }
    const upcoming = (citas.upcoming || []).slice(0, 3);
    if (upcoming.length) cards.push({ kind: 'proximas', tone: 'info', title: 'Tus próximas citas', text: upcoming.map(item => item.when + ' · ' + item.title).join('\n') });
    if (state && !connections && citas.calendarConnected === false) cards.push({ kind: 'conectar-calendario', tone: 'pending', title: 'Conecta tu calendario', text: 'Así tus citas salen aquí solas.', connect: 'calendar' });
    return cards;
  }

  // «Tu Coach trabajó por ti»: lo que el Coach encontró solo en la mañana. «Revisar» se lo pide al chat (él prepara
  // el trabajo y tú confirmas con su botón); «No me sirve» le enseña qué no proponerte.
  function workCard(work, { talk, onMark, onRunNow }) {
    const card = el('article', 'muse-feed-card is-coach-work');
    card.dataset.kind = 'trabajo-del-coach';
    const items = Array.isArray(work?.items) ? work.items : [];
    card.append(el('p', 'muse-work-eyebrow', 'Tu Coach trabajó por ti'));
    if (!items.length) {
      card.append(el('h3', '', work?.status === 'running' ? 'Estoy revisando tus cuentas…' : work?.status === 'empty' ? 'Revisé tus cuentas: hoy no hay pendientes importantes.'
        : 'Cada mañana a las 7:30 reviso tus cuentas y te dejo aquí lo que te conviene hacer.'));
      if (onRunNow && work?.status !== 'running') {
        const now = el('button', 'muse-feed-action', 'Revisa ahora'); now.type = 'button';
        now.addEventListener('click', () => { now.disabled = true; now.textContent = 'Revisando… (menos de 2 minutos)'; onRunNow(); });
        const bar = el('div', 'muse-feed-actions'); bar.append(now); card.append(bar);
      }
      return card;
    }
    card.append(el('h3', '', items.length === 1 ? 'Te preparé una cosa para hoy' : 'Te preparé ' + items.length + ' cosas para hoy'));
    const list = el('ol', 'muse-work-list');
    for (const item of items) {
      const row = el('li', 'muse-work-item');
      row.append(el('strong', '', item.title));
      if (item.why) row.append(el('p', '', item.why));
      const bar = el('div', 'muse-feed-actions');
      const go = el('button', 'muse-feed-action is-primary', 'Revisar'); go.type = 'button';
      go.addEventListener('click', () => { onMark(item, 'used'); row.remove(); talk(item.ask); });
      const no = el('button', 'muse-feed-action', 'No me sirve'); no.type = 'button';
      no.addEventListener('click', () => { onMark(item, 'dismissed'); row.remove(); if (!list.childElementCount) card.remove(); });
      bar.append(go, no); row.append(bar); list.append(row);
    }
    card.append(list);
    return card;
  }

  function renderFeed(root, { state, loading = false, error = '', retry = null, name, talk, setWorkspace, visitPending, call, connections = null, work = null, workHandlers = null, desk = null }) {
    root.replaceChildren();
    root.setAttribute('aria-busy', String(loading));
    const head = el('header', 'muse-feed-head');
    if (window.TecCoachAvatar) head.append(window.TecCoachAvatar.create({ size: 76, className: 'muse-feed-avatar' }));
    const hour = new Date().getHours();
    head.append(el('p', 'muse-feed-hello', (hour < 12 ? 'Buenos días' : hour < 19 ? 'Buenas tardes' : 'Buenas noches') + (name ? ', ' + name : '')));
    head.append(el('h2', '', 'Tu día'));
    if (state?.recommendation?.reason) head.append(el('p', 'muse-feed-tip', state.recommendation.reason));
    const quick = el('div', 'muse-feed-quick');
    if (call) { const button = el('button', 'muse-feed-call', 'Llamar a tu Coach'); button.type = 'button'; button.addEventListener('click', call); quick.append(button); }
    const chat = el('button', 'muse-feed-chat', 'Escribirle'); chat.type = 'button'; chat.addEventListener('click', () => talk('')); quick.append(chat);
    head.append(quick);
    root.append(head);
    if (workHandlers) root.append(workCard(work, { talk, ...workHandlers }));
    // La idea del Coach y tus metas (coach-desk.js): salen aunque el resto del día todavía esté cargando.
    const deskCards = desk && window.TecCoachDesk ? window.TecCoachDesk.cards(desk) : [];
    root.append(...deskCards);
    // Mientras carga no se dice «Todo al día»: todavía no sabemos.
    if (loading && !state) {
      const wait = el('div', 'muse-feed-loading');
      wait.setAttribute('role', 'status');
      wait.append(el('span', 'muse-feed-loading-bar'), el('span', 'muse-feed-loading-bar'), el('p', '', 'Cargando tu día…'));
      root.append(wait);
      return;
    }
    if (error) {
      const note = el('div', 'muse-feed-note is-error');
      note.setAttribute('role', 'status');
      note.append(el('p', '', error));
      if (retry) { const again = el('button', 'muse-feed-action', 'Reintentar'); again.type = 'button'; again.addEventListener('click', retry); note.append(again); }
      root.append(note);
    }
    // Con error y sin datos no hay tarjetas: no se puede decir que todo está al día.
    if (!state) return;
    const cards = buildCards(state, { talk, setWorkspace, visitPending, connections, desk });
    if (!cards.length) {
      // Con una idea o una meta a la vista no se dice «Todo al día».
      if (deskCards.length) return;
      root.append(feedCard({ kind: 'al-dia', tone: 'done', title: 'Todo al día', text: 'No hay nada pendiente por ahora. Pídele al Coach un plan para prospectar.',
        actions: [{ label: 'Hablar con el Coach', primary: true, run: () => talk('¿Qué me recomiendas hacer ahora?') }] }));
      return;
    }
    for (const card of cards) {
      if (card.connect || card.connectItems) {
        const node = feedCard({ ...card, actions: [] });
        const connect = card.connectItems ? connectList(card.connectItems) : connectionCards({ services: [card.connect] });
        if (connect) node.append(connect);
        root.append(node);
        continue;
      }
      const node = feedCard(card);
      if (card.progress !== undefined) {
        const bar = el('div', 'muse-feed-progress'); bar.setAttribute('role', 'progressbar');
        bar.setAttribute('aria-valuemin', '0'); bar.setAttribute('aria-valuemax', '100'); bar.setAttribute('aria-valuenow', String(Math.round(card.progress * 100)));
        const fill = el('span'); fill.style.width = Math.round(card.progress * 100) + '%'; bar.append(fill);
        node.insertBefore(bar, node.querySelector('.muse-feed-actions'));
      }
      root.append(node);
    }
  }

  // ---------- Barra de abajo ----------
  function buildNav({ setWorkspace, openChat }) {
    const nav = el('nav', 'muse-nav'); nav.setAttribute('aria-label', 'Secciones de TEC');
    const items = [
      ['tudia', 'Tu día', 'M4 11l8-7 8 7v9H4z'],
      ['coach', 'Coach', 'M4 5h16v11H9l-5 4z'],
      ['cierre', 'Cierre', 'M5 12l4 4 10-10'],
      ['mas', 'Más', 'M5 12h.01M12 12h.01M19 12h.01']
    ];
    const buttons = {};
    for (const [id, label, path] of items) {
      const button = el('button', 'muse-nav-item'); button.type = 'button'; button.dataset.museNav = id;
      button.append(icon(path), el('span', '', label));
      nav.append(button); buttons[id] = button;
    }
    const sheet = el('dialog', 'muse-more'); sheet.setAttribute('aria-label', 'Más secciones');
    const close = el('button', 'muse-more-close', 'Cerrar'); close.type = 'button'; close.addEventListener('click', () => sheet.close());
    const list = el('div', 'muse-more-list');
    sheet.append(el('h2', '', 'Más'), list, close);
    sheet.addEventListener('click', event => { if (event.target === sheet) sheet.close(); });
    // Sin showModal (navegadores viejos) el atributo «open» se quita a mano.
    if (typeof sheet.close !== 'function') sheet.close = () => sheet.removeAttribute('open');
    // Lo que estaba en el encabezado: Nuevo cliente, Mensajes (con los que no has leído) y Torre.
    const unread = () => { const badge = document.querySelector('[data-coach-unread-badge]'); return badge && !badge.hidden ? Number(badge.textContent) || 0 : 0; };
    // Tu plan y cuánto queda de la bolsa del mes (compartida con tus subcuentas).
    function planBox() {
      const box = el('section', 'muse-plan'); box.setAttribute('aria-live', 'polite');
      // Escondida hasta saber el plan: las cuentas gratis, de prueba o de la Torre no tienen plan que mostrar.
      box.hidden = true;
      if (!summaryRequest) return box;
      summaryRequest('/api/coach/plan', { timeoutMs: 10000 }).then(plan => {
        if (!plan?.name) return;
        box.hidden = false;
        const row = (label, used, limit, unit) => {
          const line = el('div', 'muse-plan-row' + (limit && used / limit >= 0.8 ? ' is-low' : ''));
          line.append(el('span', '', label), el('strong', '', used + ' de ' + limit + (unit ? ' ' + unit : '')));
          const bar = el('span', 'muse-plan-bar'); const fill = el('i'); fill.style.width = Math.min(100, limit ? Math.round(used / limit * 100) : 0) + '%'; bar.append(fill);
          line.append(bar);
          return line;
        };
        box.replaceChildren(el('h3', 'muse-plan-name', 'Plan ' + plan.name + ' · $' + plan.priceUsd + ' al mes'),
          row('Minutos de voz', plan.voice.used, plan.voice.limit, 'min'),
          row('Demos en la nube', plan.cloudDemos.used, plan.cloudDemos.limit, ''),
          ...(plan.seats.limit ? [row('Subcuentas activas', plan.seats.used, plan.seats.limit, '')] : []));
        if (plan.voice.limit && plan.voice.used / plan.voice.limit >= 0.8) box.append(el('p', 'muse-plan-note', 'Te queda poca voz este mes. Puedes seguir escribiéndole o mandándole audios a tu Coach; se renueva el día 1.'));
      }, () => { box.hidden = true; });
      return box;
    }
    // «Lo que tu Coach sabe de ti»: lo que aprendió de tus conversaciones. Borras lo que quieras o lo apagas.
    const MEMORY_PATH = '/api/coach/memoria';
    function memoryView() {
      const view = el('section', 'muse-memory');
      const headers = { 'X-TEC-Account-ID': ownerId };
      const draw = state => {
        view.replaceChildren(el('h3', '', 'Lo que tu Coach sabe de ti'));
        view.append(el('p', 'muse-memory-note', 'Lo aprende de tus conversaciones para que no tengas que repetírselo. Solo tú lo ves. Nunca guarda datos de tus clientes.'));
        const facts = Array.isArray(state?.facts) ? state.facts : [];
        if (!facts.length) view.append(el('p', 'muse-memory-empty', state?.paused ? 'Está apagado: tu Coach no está aprendiendo de tus conversaciones.' : 'Todavía no sabe nada de ti. Platícale de tus metas, tu equipo y cómo trabajas.'));
        const ul = el('ul', 'muse-memory-list');
        for (const fact of facts) {
          const li = el('li', 'muse-memory-item');
          li.append(el('span', '', fact.text));
          const del = el('button', 'muse-memory-delete', 'Borrar'); del.type = 'button'; del.setAttribute('aria-label', 'Borrar: ' + fact.text);
          del.addEventListener('click', () => { del.disabled = true; summaryRequest(MEMORY_PATH + '/borrar', { method: 'POST', headers, body: { id: fact.id } }).then(() => li.remove(), () => { del.disabled = false; }); });
          li.append(del); ul.append(li);
        }
        if (facts.length) view.append(ul);
        const bar = el('div', 'muse-feed-actions');
        const toggle = el('button', 'muse-feed-action', state?.paused ? 'Volver a aprender' : 'Dejar de aprender'); toggle.type = 'button';
        toggle.addEventListener('click', () => summaryRequest(MEMORY_PATH + '/pausa', { method: 'POST', headers, body: { paused: !state?.paused } }).then(load, () => {}));
        bar.append(toggle);
        if (facts.length) {
          const all = el('button', 'muse-feed-action', 'Borrar todo'); all.type = 'button';
          all.addEventListener('click', () => { if (window.confirm('¿Borrar todo lo que tu Coach sabe de ti?')) summaryRequest(MEMORY_PATH + '/borrar', { method: 'POST', headers, body: { id: 'todo' } }).then(load, () => {}); });
          bar.append(all);
        }
        view.append(bar);
      };
      const load = () => summaryRequest(MEMORY_PATH, { headers, timeoutMs: 10000 }).then(draw, () => { view.replaceChildren(el('p', 'muse-memory-empty', 'No pude leer lo que tu Coach sabe de ti. Intenta en un momento.')); });
      view.append(el('p', 'muse-memory-empty', 'Revisando…'));
      if (summaryRequest) load();
      return view;
    }
    function fillMore() {
      list.replaceChildren(planBox());
      if (summaryRequest && ownerId) {
        const memoryItem = el('button', 'muse-more-item', 'Lo que tu Coach sabe de ti'); memoryItem.type = 'button';
        memoryItem.addEventListener('click', () => { memoryItem.replaceWith(memoryView()); });
        list.append(memoryItem);
        // El escritorio: lo que hizo tu Coach, lo que aprobaste, avisos, metas y materiales.
        for (const item of window.TecCoachDesk?.moreItems(() => sheet.close()) || []) list.append(item);
      }
      const newClient = document.querySelector('[data-coach-new-client]');
      if (newClient && !newClient.hidden) {
        const item = el('button', 'muse-more-item is-main', '↻ Nuevo cliente (empezar de cero)'); item.type = 'button';
        item.addEventListener('click', () => { sheet.close(); newClient.click(); });
        list.append(item);
      }
      // En la app instalada desde la página (PWA) no hay botón de recargar del navegador: aquí está.
      const reload = el('button', 'muse-more-item', 'Recargar TEC'); reload.type = 'button';
      reload.addEventListener('click', () => { sheet.close(); window.location.reload(); });
      list.append(reload);
      const messages = document.querySelector('[data-coach-open-messages]');
      if (messages && !messages.hidden) {
        const item = el('button', 'muse-more-item', 'Mensajes'); item.type = 'button';
        const count = unread(); if (count) item.append(el('span', 'muse-more-count', String(count)));
        item.addEventListener('click', () => { sheet.close(); messages.click(); });
        list.append(item);
      }
      document.querySelectorAll('.coach-workspace-tabs [data-coach-workspace-tab]').forEach(tab => {
        const id = tab.dataset.coachWorkspaceTab;
        if (tab.hidden || ['tudia', 'cierre'].includes(id)) return;
        const item = el('button', 'muse-more-item', tab.textContent.trim()); item.type = 'button';
        item.addEventListener('click', () => { sheet.close(); setWorkspace(id); });
        list.append(item);
      });
      // «Mi cuenta», que estaba en la barra de arriba: tutorial, plan, conexiones, torre, salir…
      // Sin «Inicio» (saca de la app), sin la guía repetida (está dentro de «Tutorial y ayuda») y el Chef solo para
      // quien también ve la Torre. «Instalar TEC» no sale dentro de la app de iPhone (coach-install.js lo esconde).
      const admin = [...document.querySelectorAll('[data-control-tower-link]')].some(node => !node.hidden);
      const skip = node => node.matches('[data-open-coach-onboarding], a[href="/coach/"]') || (node.matches('[data-tec-chef-admin-link]') && !admin);
      const account = [...document.querySelectorAll('[data-visit-account-menu] .coach-nav-links > :is(a, button)')].filter(node => !node.hidden && !skip(node));
      if (account.length) {
        const name = document.querySelector('[data-coach-user-name]')?.textContent.trim();
        list.append(el('h3', 'muse-more-group', name ? 'Mi cuenta · ' + name : 'Mi cuenta'));
        for (const node of account) {
          const label = node.textContent.trim();
          if (!label) continue;
          const item = node.tagName === 'A' ? el('a', 'muse-more-item', label) : el('button', 'muse-more-item', label);
          if (node.tagName === 'A') item.href = node.getAttribute('href');
          else { item.type = 'button'; item.addEventListener('click', () => { sheet.close(); node.click(); }); }
          if (node.hasAttribute('data-coach-logout')) item.classList.add('is-exit');
          list.append(item);
        }
      }
    }
    // Punto rojo en «Más» cuando hay mensajes sin leer.
    const dot = el('span', 'muse-nav-dot'); dot.hidden = true; dot.setAttribute('aria-hidden', 'true'); buttons.mas.append(dot);
    const syncDot = () => { const count = unread(); dot.hidden = !count; dot.textContent = count > 9 ? '9+' : String(count || '');
      buttons.mas.setAttribute('aria-label', count ? 'Más, ' + count + ' mensajes sin leer' : 'Más'); };
    const badge = document.querySelector('[data-coach-unread-badge]');
    if (badge) new MutationObserver(syncDot).observe(badge, { attributes: true, attributeFilter: ['hidden'], childList: true, characterData: true, subtree: true });
    syncDot();
    buttons.tudia.addEventListener('click', () => setWorkspace('tudia'));
    buttons.cierre.addEventListener('click', () => setWorkspace('cierre'));
    buttons.coach.addEventListener('click', () => openChat());
    buttons.mas.addEventListener('click', () => {
      fillMore();
      if (sheet.open) return;
      if (typeof sheet.showModal === 'function') sheet.showModal(); else sheet.setAttribute('open', '');
    });
    const mark = workspace => {
      // Para el CSS: RoyalOne y Audio solo flotan en Cierre (o mientras se graba una demo).
      if (workspace) document.documentElement.dataset.museWorkspace = workspace;
      Object.entries(buttons).forEach(([id, button]) => {
        const on = id === workspace || (id === 'mas' && !['tudia', 'cierre'].includes(workspace));
        button.classList.toggle('is-active', on);
        if (on) button.setAttribute('aria-current', 'page'); else button.removeAttribute('aria-current');
      });
    };
    window.addEventListener('coach:workspace-change', event => mark(event.detail?.workspace));
    document.body.append(nav, sheet);
    mark(document.querySelector('.coach-workspace-tabs [data-coach-workspace-tab].is-active')?.dataset.coachWorkspaceTab || 'tudia');
  }

  // Antes de preparar las pestañas: aparece «Tu día» como primera pantalla.
  // «Nuevo cliente» a la mano en Cierre (la barra de arriba ya no existe) y su aviso donde se ve, no en la barra escondida.
  function newClientShortcut() {
    const real = document.querySelector('[data-coach-new-client]');
    const toolbar = document.querySelector('[data-coach-order-toolbar]');
    if (real && toolbar && !toolbar.querySelector('.muse-new-client')) {
      const button = el('button', 'muse-new-client', '↻ Nuevo cliente'); button.type = 'button';
      button.addEventListener('click', () => real.click());
      toolbar.prepend(button);
    }
    window.addEventListener('coach:new-client', () => {
      document.querySelector('.muse-toast')?.remove();
      const toast = el('div', 'muse-toast'); toast.setAttribute('role', 'status');
      toast.append(el('strong', '', 'Listo para un nuevo cliente.'), el('span', '', 'Se limpiaron la encuesta, la calculadora, las notas y el chat. Lo guardado, los envíos pendientes y las grabaciones se conservan.'));
      document.body.append(toast);
      window.setTimeout(() => toast.remove(), 7000);
    });
  }

  // Al escribir en el chat del Coach se esconde lo que no se usa (aviso del micrófono, «Listo», llamar).
  function typingMode() {
    const panel = document.querySelector('[data-coach-float-panel]');
    const input = panel?.querySelector('[data-coach-chat-input-floating]');
    if (!panel || !input) return;
    input.addEventListener('focus', () => panel.classList.add('is-typing'));
    input.addEventListener('blur', () => window.setTimeout(() => { if (document.activeElement !== input) panel.classList.remove('is-typing'); }, 150));
  }

  function prepare() {
    enabled = true;
    newClientShortcut();
    typingMode();
    document.documentElement.dataset.tecMuseStyle = 'true';
    for (const key of OLD_KEYS) { try { window.localStorage.removeItem(key); } catch {} }
    document.querySelectorAll('[data-muse-only]').forEach(node => { node.hidden = false; });
    // El androide arriba del chat, junto al título.
    const title = document.querySelector('.coach-float-header h3');
    if (title && window.TecCoachAvatar && !title.parentElement.querySelector('.tec-avatar')) {
      title.textContent = 'Tu Coach de TEC';
      title.before(window.TecCoachAvatar.create({ size: 44, className: 'coach-header-avatar' }));
    }
  }

  function init({ me, ask, openChat, addMessage, request, setWorkspace, call, resumeCall = null, callActive: callActiveFn = null, callLive = null, hasVisitPending = () => false }) {
    if (!enabled) return null;
    summaryRequest = request;
    ownerId = String(me?.user?.id || '');
    const talk = text => { openChat(); if (text) ask(text); };
    if (typeof callActiveFn === 'function') callActive = callActiveFn;
    resumeAfterConnect({ ask, openChat, addMessage, call: resumeCall, callLive });
    // El escritorio (registro, avisos, metas, materiales) está en vista previa: solo para las cuentas que la tienen.
    if (me?.previewPilot) window.TecCoachDesk?.init({ request, ownerId, talk });
    buildNav({ setWorkspace, openChat });
    const root = document.querySelector('[data-muse-feed]');
    if (!root) return null;
    const name = String(me?.user?.name || '').trim().split(/\s+/)[0] || '';
    const accountId = String(me?.user?.id || '');
    let loading = false, loadedAt = 0, lastState = null, failures = 0, retryTimer = 0, retryDue = false, connections = null, work = null, desk = null;
    const readDesk = () => window.TecCoachDesk ? window.TecCoachDesk.today().then(data => { desk = data; }, () => {}) : Promise.resolve();
    const zoneNow = () => { try { return Intl.DateTimeFormat().resolvedOptions().timeZone || 'America/Chicago'; } catch { return 'America/Chicago'; } };
    const WORK_PATH = '/api/coach/trabajo-del-coach';
    const workHeaders = { 'X-TEC-Account-ID': accountId };
    const readWork = () => me?.proactivePilot ? request(WORK_PATH + '?zone=' + encodeURIComponent(zoneNow()), { headers: workHeaders, timeoutMs: 12000 })
      .then(data => { work = data; }, () => {}) : Promise.resolve();
    const workHandlers = me?.proactivePilot ? {
      onMark: (item, action) => { request(WORK_PATH + '/marcar', { method: 'POST', headers: workHeaders, body: { day: work?.day || '', id: item.id, action } }).catch(() => {}); },
      onRunNow: () => {
        work = { ...(work || {}), status: 'running', items: [] }; draw();
        request(WORK_PATH + '/ahora', { method: 'POST', headers: workHeaders, body: {}, timeoutMs: 150000 })
          .then(data => { work = data; }, () => { work = { ...(work || {}), status: 'pending' }; }).finally(() => draw());
      }
    } : null;
    const visible = () => !document.hidden && !root.hidden;
    const draw = extra => renderFeed(root, { state: lastState, name, talk, setWorkspace, visitPending: hasVisitPending(), call, connections, work, workHandlers, desk, ...extra });
    // Si no se pudo leer, se vuelve a intentar solo: a los 30 s y luego cada 2 min mientras «Tu día» esté a la vista.
    function scheduleRetry() {
      window.clearTimeout(retryTimer);
      retryTimer = window.setTimeout(() => { if (visible()) refresh(); else retryDue = true; }, failures > 1 ? RETRY_MS : RETRY_FIRST_MS);
    }
    async function refresh() {
      if (loading) return;
      loading = true; retryDue = false;
      window.clearTimeout(retryTimer);
      if (!lastState) draw({ loading: true });
      // Las conexiones se leen junto con el día; si fallan, «Tu día» sale igual, sin esa tarjeta.
      const linked = Promise.all([readSummary().then(items => { connections = items; }, () => {}), readWork(), readDesk()]);
      let error = '', retry = true;
      try {
        const zone = (() => { try { return Intl.DateTimeFormat().resolvedOptions().timeZone || 'America/Chicago'; } catch { return 'America/Chicago'; } })();
        // La misma lectura que «Mi día» (cuenta y zona): app.js comparte la que ya va en camino.
        lastState = await request('/api/coach/mi-dia?accountId=' + encodeURIComponent(accountId) + '&zone=' + encodeURIComponent(zone),
          { headers: { 'X-TEC-Account-ID': accountId }, timeoutMs: 15000 });
        failures = 0;
        loadedAt = Date.now();
      } catch (problem) {
        failures += 1;
        // 403: la cuenta cambió o «Mi día» no está activo; reintentar solo no lo arregla.
        retry = problem?.status !== 403;
        error = retry ? 'No pude leer tus datos del día. Lo vuelvo a intentar solo en un momento.' : (problem?.message || 'No pude leer tus datos del día.');
      } finally { loading = false; }
      await linked;
      draw({ error, retry: error ? refresh : null });
      if (error && retry) scheduleRetry();
    }
    refresh();
    const resume = () => { if (retryDue || (!loading && Date.now() - loadedAt > REFRESH_MS && loadedAt)) refresh(); };
    window.addEventListener('coach:workspace-change', event => {
      if (event.detail?.workspace !== 'tudia') return;
      if (retryDue || (loadedAt && Date.now() - loadedAt > 60000)) refresh();
    });
    document.addEventListener('visibilitychange', () => { if (visible()) resume(); });
    return { refresh };
  }

  window.TecCoachMuse = Object.freeze({ prepare, init, connectionCards, rememberQuestion, get enabled() { return enabled; } });
})();
