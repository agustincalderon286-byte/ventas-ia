// El escritorio del vendedor en la pantalla (piloto estilo Muse, plan Muse/TEC bloques 2 a 5):
// «Lo que hizo tu Coach», «Lo que aprobaste», «Avisos de tu Coach», «Mis metas» y «Mis materiales» en «Más»;
// la idea del Coach y las metas en «Tu día». Todo sale de /api/coach/escritorio: lo que de verdad quedó guardado,
// nunca un resumen inventado. Solo lo ve el dueño de la cuenta.
(() => {
  'use strict';
  const PATH = '/api/coach/escritorio';
  const VIEWS = ['coach', 'aprobado', 'avisos', 'metas', 'materiales', 'material'];
  const ID = /^[a-f0-9]{10}$/;
  const el = (tag, className, text) => { const node = document.createElement(tag); if (className) node.className = className; if (text !== undefined) node.textContent = text; return node; };
  const button = (label, className, run) => { const node = el('button', className, label); node.type = 'button'; if (run) node.addEventListener('click', run); return node; };

  let request = null, ownerId = '', talk = () => {}, can = { assistant: false, proactive: false };
  let sheet = null, heading = null, back = null, body = null, stopClock = null;

  const headers = () => ({ 'X-TEC-Account-ID': ownerId });
  const get = path => request(PATH + path, { headers: headers(), timeoutMs: 12000 });
  const post = (path, payload) => request(PATH + path, { method: 'POST', headers: headers(), body: payload, timeoutMs: 12000 });

  // ---------- Textos ----------
  const clock = seconds => { const total = Math.max(0, Math.round(seconds)); return Math.floor(total / 60) + ':' + String(total % 60).padStart(2, '0'); };
  const amount = value => Number(value).toLocaleString('es-MX', { maximumFractionDigits: 1 });
  const dayKey = date => date.getFullYear() + '-' + date.getMonth() + '-' + date.getDate();
  function dayLabel(at, now = Date.now()) {
    const date = new Date(at), today = new Date(now), before = new Date(now - 24 * 60 * 60 * 1000);
    if (dayKey(date) === dayKey(today)) return 'Hoy';
    if (dayKey(date) === dayKey(before)) return 'Ayer';
    return date.toLocaleDateString('es-MX', { weekday: 'long', day: 'numeric', month: 'long' });
  }
  const hourLabel = at => new Date(at).toLocaleTimeString('es-MX', { hour: 'numeric', minute: '2-digit' });
  // «2026-12-31» → «31 de diciembre». Se arma a mano para que el día no se recorra por la zona horaria.
  function dueLabel(day) {
    const found = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(day || ''));
    if (!found) return '';
    return new Date(Number(found[1]), Number(found[2]) - 1, Number(found[3])).toLocaleDateString('es-MX', { day: 'numeric', month: 'long' });
  }
  // Si el vendedor nunca dijo cuánto lleva, no se dice «Llevas 0»: solo la meta y la fecha que sí dio.
  function goalLine(goal) {
    const unit = goal.unit ? ' ' + goal.unit : '';
    const told = !(Array.isArray(goal.missing) ? goal.missing : []).some(text => /^cuánto llevas hasta hoy/.test(text));
    const parts = [];
    if (told) parts.push('Llevas ' + amount(goal.value) + (goal.target ? ' de ' + amount(goal.target) : '') + unit);
    else if (goal.target) parts.push('Meta: ' + amount(goal.target) + unit);
    if (goal.due) parts.push('para el ' + dueLabel(goal.due));
    return parts.join(' · ');
  }
  const safeLink = url => /^https:\/\/[^\s]+$/.test(String(url || '')) ? String(url) : '';

  function progressBar(percent) {
    const bar = el('div', 'muse-feed-progress'); bar.setAttribute('role', 'progressbar');
    const value = Math.round(Math.min(1, Math.max(0, Number(percent) || 0)) * 100);
    bar.setAttribute('aria-valuemin', '0'); bar.setAttribute('aria-valuemax', '100'); bar.setAttribute('aria-valuenow', String(value));
    const fill = el('span'); fill.style.width = value + '%'; bar.append(fill);
    return bar;
  }

  // ---------- El cronómetro del ensayo (sin pantalla: solo cuenta) ----------
  // Lleva el tiempo real de cada paso contra su meta. «now» entra por fuera para poder probarlo.
  function rehearsalClock(steps, now = () => Date.now()) {
    const list = (Array.isArray(steps) ? steps : []).map(step => ({ title: String(step?.title || ''), script: String(step?.script || ''), seconds: Number(step?.seconds) || 0 }));
    let index = 0, spent = list.map(() => 0), startedAt = 0, done = false;
    const running = () => startedAt > 0;
    const current = () => spent[index] + (running() ? (now() - startedAt) / 1000 : 0);
    const hold = () => { if (running()) { spent[index] = current(); startedAt = 0; } };
    return {
      get index() { return index; }, get done() { return done; }, get running() { return running(); },
      get step() { return list[index] || null; }, get elapsed() { return done ? 0 : current(); },
      start() { if (!done && !running() && list.length) startedAt = now(); },
      pause: hold,
      // Pasa al siguiente paso sin parar el reloj; en el último, termina.
      next() {
        if (done || !list.length) return;
        const was = running(); hold();
        if (index >= list.length - 1) { done = true; return; }
        index += 1;
        if (was) startedAt = now();
      },
      reset() { index = 0; spent = list.map(() => 0); startedAt = 0; done = false; },
      // Lo que se enseña al terminar: tu tiempo contra la meta, paso por paso y en total.
      result() {
        const rows = list.map((step, at) => ({ title: step.title, seconds: Math.round(spent[at]), target: step.seconds, over: Math.round(spent[at]) - step.seconds }));
        const total = rows.reduce((sum, row) => sum + row.seconds, 0), target = rows.reduce((sum, row) => sum + row.target, 0);
        return { rows, total, target, over: total - target };
      }
    };
  }

  // ---------- La ventana ----------
  function frame(title, { backTo = null } = {}) {
    if (stopClock) { stopClock(); stopClock = null; }
    heading.textContent = title;
    back.hidden = !backTo;
    back.onclick = backTo;
    body.replaceChildren();
    return body;
  }
  const waiting = text => { const note = el('p', 'muse-desk-empty', text || 'Revisando…'); note.setAttribute('role', 'status'); return note; };
  const failed = (root, text, retry) => {
    const note = el('p', 'muse-desk-empty', text); note.setAttribute('role', 'status');
    root.replaceChildren(note);
    if (retry) root.append(button('Reintentar', 'muse-feed-action', retry));
  };
  function ensureSheet() {
    if (sheet) return;
    sheet = el('dialog', 'muse-desk'); sheet.setAttribute('aria-label', 'Tu escritorio del Coach');
    const head = el('header', 'muse-desk-head');
    back = button('‹ Atrás', 'muse-desk-back'); back.hidden = true;
    heading = el('h2', '', '');
    head.append(back, heading);
    body = el('div', 'muse-desk-body');
    const close = button('Cerrar', 'muse-more-close', () => shut());
    sheet.append(head, body, close);
    sheet.addEventListener('click', event => { if (event.target === sheet) shut(); });
    sheet.addEventListener('close', () => { if (stopClock) { stopClock(); stopClock = null; } });
    if (typeof sheet.close !== 'function') sheet.close = () => sheet.removeAttribute('open');
    document.body.append(sheet);
  }
  function shut() {
    if (stopClock) { stopClock(); stopClock = null; }
    if (sheet) sheet.close();
  }
  // Cierra la ventana y le pide algo al Coach en el chat.
  const askCoach = text => { shut(); talk(text); };

  // ---------- «Lo que hizo tu Coach» y «Lo que aprobaste» ----------
  const STATUS = { hecho: 'Hecho', pendiente: 'Pendiente', no: 'No se hizo' };
  function activityView(type) {
    const mine = type === 'aprobado';
    const root = frame(mine ? 'Lo que aprobaste' : 'Lo que hizo tu Coach');
    const tabs = el('div', 'muse-desk-tabs');
    const first = button('Lo que hizo tu Coach', 'muse-desk-tab' + (mine ? '' : ' is-active'), () => activityView('coach'));
    const second = button('Lo que aprobaste', 'muse-desk-tab' + (mine ? ' is-active' : ''), () => activityView('aprobado'));
    tabs.append(first, second);
    const note = el('p', 'muse-desk-note', mine
      ? 'Lo que confirmaste con tu botón. Lo que quedó guardado trae su comprobante; lo que dice «No se hizo» no se guardó.'
      : 'Lo que tu Coach leyó, preparó y guardó por ti. Sale de lo que de verdad pasó, no de un resumen.');
    const list = el('div', 'muse-desk-list');
    list.append(waiting());
    root.append(tabs, note, list);
    const load = () => get('/actividad?tipo=' + (mine ? 'aprobado' : 'coach')).then(data => {
      const items = Array.isArray(data?.items) ? data.items : [];
      list.replaceChildren();
      if (!items.length) {
        list.append(el('p', 'muse-desk-empty', mine ? 'Todavía no has confirmado nada con tu botón. Cuando lo hagas, aquí queda con su comprobante.'
          : 'Todavía no hay nada. Cuando tu Coach lea, prepare o guarde algo por ti, aquí lo vas a ver.'));
        return;
      }
      let day = '';
      for (const item of items) {
        const label = dayLabel(item.at);
        if (label !== day) { day = label; list.append(el('h3', 'muse-desk-day', label)); }
        const row = el('article', 'muse-desk-entry is-' + (Object.hasOwn(STATUS, item.status) ? item.status : 'hecho'));
        const top = el('div', 'muse-desk-entry-top');
        top.append(el('span', 'muse-desk-chip', STATUS[item.status] || 'Hecho'), el('time', '', hourLabel(item.at)));
        row.append(top, el('strong', '', item.title));
        if (item.summary) row.append(el('p', '', item.summary));
        if (item.folio) row.append(el('p', 'muse-desk-folio', 'Comprobante ' + item.folio));
        list.append(row);
      }
    }, () => failed(list, 'No pude leer el registro. Intenta en un momento.', load));
    load();
  }

  // ---------- «Avisos de tu Coach» ----------
  function noticesView() {
    const root = frame('Avisos de tu Coach');
    const box = el('div', 'muse-desk-list');
    box.append(waiting());
    root.append(box);
    const problem = el('p', 'muse-desk-error'); problem.setAttribute('role', 'status'); problem.hidden = true;
    const fail = error => { problem.textContent = error?.message || 'No se guardó. Intenta otra vez.'; problem.hidden = false; };
    function draw(state) {
      problem.hidden = true;
      box.replaceChildren();
      if (!can.proactive) box.append(el('p', 'muse-desk-note', 'La revisión de cada mañana todavía no está activada en tu cuenta. Lo que dejes aquí queda guardado para cuando se active.'));
      box.append(el('h3', 'muse-desk-day', 'De qué quieres que te avise'));
      box.append(el('p', 'muse-desk-note', 'Cada mañana a las 7:30 tu Coach revisa tus cuentas. Apaga lo que no te sirva.'));
      const kinds = Array.isArray(state?.kinds) ? state.kinds : [];
      const boxes = [];
      for (const kind of kinds) {
        const row = el('label', 'muse-desk-switch');
        const check = el('input'); check.type = 'checkbox'; check.checked = kind.on !== false; check.dataset.kind = kind.id;
        check.addEventListener('change', () => save({ off: boxes.filter(item => !item.checked).map(item => item.dataset.kind) }));
        boxes.push(check);
        row.append(check, el('span', '', kind.label));
        box.append(row);
      }
      box.append(el('h3', 'muse-desk-day', 'Avisos en tu teléfono'));
      const phoneRow = el('label', 'muse-desk-switch');
      const phone = el('input'); phone.type = 'checkbox'; phone.checked = state?.phone !== false;
      phone.addEventListener('change', () => save({ phone: phone.checked }));
      phoneRow.append(phone, el('span', '', 'Mandarme el aviso al teléfono'));
      const hours = el('div', 'muse-desk-hours');
      const from = el('input'); from.type = 'time'; from.value = state?.from || '07:00'; from.setAttribute('aria-label', 'Desde qué hora');
      const to = el('input'); to.type = 'time'; to.value = state?.to || '21:00'; to.setAttribute('aria-label', 'Hasta qué hora');
      const saveHours = () => { if (from.value && to.value) save({ from: from.value, to: to.value }); };
      from.addEventListener('change', saveHours); to.addEventListener('change', saveHours);
      const slot = (label, input) => { const box = el('label', 'muse-desk-hour'); box.append(el('span', '', label), input); return box; };
      hours.append(slot('Desde', from), slot('Hasta', to));
      box.append(phoneRow, hours, el('p', 'muse-desk-note', 'Fuera de ese horario no te suena el teléfono; la tarjeta en «Tu día» sale igual.'));

      const section = (title, hint, items, kind, placeholder) => {
        box.append(el('h3', 'muse-desk-day', title), el('p', 'muse-desk-note', hint));
        const ul = el('ul', 'muse-memory-list');
        for (const item of Array.isArray(items) ? items : []) {
          const li = el('li', 'muse-memory-item');
          li.append(el('span', '', item.text));
          const del = button('Borrar', 'muse-memory-delete', () => { del.disabled = true; post('/avisos/borrar', { id: item.id }).then(draw, error => { del.disabled = false; fail(error); }); });
          del.setAttribute('aria-label', 'Borrar: ' + item.text);
          li.append(del); ul.append(li);
        }
        if (Array.isArray(items) && items.length) box.append(ul);
        const form = el('form', 'muse-desk-add');
        const input = el('input'); input.type = 'text'; input.maxLength = 160; input.placeholder = placeholder; input.setAttribute('aria-label', title);
        const add = el('button', 'muse-feed-action', 'Agregar'); add.type = 'submit';
        form.append(input, add);
        form.addEventListener('submit', event => {
          event.preventDefault?.();
          const text = String(input.value || '').trim();
          if (!text) return;
          add.disabled = true;
          post('/avisos/agregar', { tipo: kind, texto: text }).then(draw, error => { add.disabled = false; fail(error); });
        });
        box.append(form);
      };
      section('Revisa también cada mañana', 'Tus propias revisiones. Ejemplo: «si alguien de la feria del sábado sigue sin cita».', state?.checks, 'avisame', 'Avísame si…');
      section('Nunca me avises de', 'Lo que no quieres que tu Coach te proponga.', state?.never, 'nunca', 'No me avises de…');
      box.append(problem);
    }
    const save = change => post('/avisos', change).then(draw, fail);
    const load = () => get('/avisos').then(draw, () => failed(box, 'No pude leer tus avisos. Intenta en un momento.', load));
    load();
  }

  // ---------- «Mis metas» ----------
  function goalBlock(goal, { onChange, full = false }) {
    const card = el('article', 'muse-desk-goal' + (goal.reached ? ' is-reached' : ''));
    card.append(el('strong', '', goal.text));
    const line = (goal.reached ? '¡Meta cumplida! ' : '') + goalLine(goal);
    if (line) card.append(el('p', '', line));
    if (goal.target) card.append(progressBar(goal.percent));
    const missing = Array.isArray(goal.missing) ? goal.missing : [];
    if (missing.length) card.append(el('p', 'muse-desk-missing', 'Me falta saber: ' + missing.join('; ') + '.'));
    if (!full) return card;
    const problem = el('p', 'muse-desk-error'); problem.setAttribute('role', 'status'); problem.hidden = true;
    const form = el('form', 'muse-desk-add');
    const input = el('input'); input.type = 'number'; input.min = '0'; input.step = 'any'; input.inputMode = 'decimal';
    input.placeholder = '¿Cuánto llevas?'; input.setAttribute('aria-label', '¿Cuánto llevas de «' + goal.text + '»?');
    const save = el('button', 'muse-feed-action is-primary', 'Anotar avance'); save.type = 'submit';
    form.append(input, save);
    form.addEventListener('submit', event => {
      event.preventDefault?.();
      const value = Number(String(input.value || '').replace(',', '.'));
      if (String(input.value || '').trim() === '' || !Number.isFinite(value) || value < 0) { problem.textContent = 'Escribe un número.'; problem.hidden = false; return; }
      save.disabled = true; problem.hidden = true;
      post('/metas/avance', { id: goal.id, valor: value }).then(onChange, error => { save.disabled = false; problem.textContent = error?.message || 'No se guardó. Intenta otra vez.'; problem.hidden = false; });
    });
    const bar = el('div', 'muse-feed-actions');
    if (missing.length && can.assistant) bar.append(button('Completar con mi Coach', 'muse-feed-action', () => askCoach('Quiero completar mi meta «' + goal.text + '». Pregúntame lo que te falta saber.')));
    const del = button('Borrar meta', 'muse-memory-delete', () => {
      if (!window.confirm('¿Borrar la meta «' + goal.text + '»?')) return;
      del.disabled = true;
      post('/metas/borrar', { id: goal.id }).then(onChange, () => { del.disabled = false; problem.textContent = 'No se borró. Intenta otra vez.'; problem.hidden = false; });
    });
    bar.append(del);
    card.append(form, bar, problem);
    return card;
  }
  function goalsView() {
    const root = frame('Mis metas');
    const list = el('div', 'muse-desk-list');
    list.append(waiting());
    root.append(el('p', 'muse-desk-note', 'Tú pones la meta y el avance; tu Coach te los recuerda en «Tu día». Nunca inventa cuánto llevas.'), list);
    const load = () => get('/hoy').then(data => {
      if (data?.can) can = { assistant: data.can.assistant === true, proactive: data.can.proactive === true };
      const goals = Array.isArray(data?.goals) ? data.goals : [];
      list.replaceChildren();
      if (!goals.length) list.append(el('p', 'muse-desk-empty', can.assistant ? 'Todavía no tienes metas. Dile a tu Coach, por ejemplo: «Mi meta es hacer 20 demostraciones este mes».'
        : 'Todavía no tienes metas guardadas.'));
      for (const goal of goals) list.append(goalBlock(goal, { onChange: load, full: true }));
      if (can.assistant && goals.length < 5) list.append(button('Poner una meta nueva', 'muse-feed-action is-primary', () => askCoach('Quiero ponerme una meta nueva. Pregúntame cuál, cuánto y para cuándo.')));
    }, () => failed(list, 'No pude leer tus metas. Intenta en un momento.', load));
    load();
  }

  // ---------- «Mis materiales» ----------
  const KIND_LABELS = { ensayo: 'Ensayo con cronómetro', garantia: 'Ficha de garantía', cierre: 'Tarjeta de cierre' };
  const NEW_MATERIAL = [
    ['Ensayo con cronómetro', 'Ármame un ensayo con cronómetro de mi demostración y guárdalo en mis materiales.'],
    ['Ficha de garantía', 'Hazme una ficha de garantía y guárdala en mis materiales. Pregúntame de qué producto.'],
    ['Tarjeta de cierre', 'Hazme una tarjeta de cierre y guárdala en mis materiales. Pregúntame para qué objeción.']
  ];
  function materialsView() {
    const root = frame('Mis materiales');
    const list = el('div', 'muse-desk-list');
    list.append(waiting());
    root.append(el('p', 'muse-desk-note', 'Lo que tu Coach te preparó para tenerlo a la mano. Ábrelo aquí o pídeselo por su nombre en el chat.'), list);
    const load = () => get('/materiales').then(data => {
      const items = Array.isArray(data?.items) ? data.items : [];
      const labels = { ...KIND_LABELS, ...(data?.kinds || {}) };
      list.replaceChildren();
      if (!items.length) list.append(el('p', 'muse-desk-empty', 'Todavía no tienes materiales.' + (can.assistant ? ' Pídele uno a tu Coach:' : '')));
      for (const item of items) {
        const row = button('', 'muse-desk-material', () => materialView(item.id));
        row.append(el('strong', '', item.name), el('span', '', (labels[item.kind] || 'Material') + (item.at ? ' · ' + dayLabel(item.at).toLowerCase() : '')));
        list.append(row);
      }
      if (can.assistant) {
        if (items.length) list.append(el('h3', 'muse-desk-day', 'Pídele uno nuevo a tu Coach'));
        const bar = el('div', 'muse-feed-actions');
        for (const [label, ask] of NEW_MATERIAL) bar.append(button(label, 'muse-feed-action', () => askCoach(ask)));
        list.append(bar);
      }
    }, () => failed(list, 'No pude leer tus materiales. Intenta en un momento.', load));
    load();
  }

  function rehearsalBody(material) {
    const box = el('div', 'muse-desk-rehearsal');
    const watch = rehearsalClock(material.steps);
    const count = el('p', 'muse-desk-step-count'), title = el('h3', 'muse-desk-step-title'), script = el('p', 'muse-desk-script');
    const time = el('p', 'muse-desk-clock', '0:00'); time.setAttribute('role', 'timer');
    const target = el('p', 'muse-desk-target');
    const main = button('Empezar', 'muse-feed-action is-primary'), next = button('Siguiente paso', 'muse-feed-action'), again = button('Volver a empezar', 'muse-feed-action');
    const bar = el('div', 'muse-feed-actions'); bar.append(main, next, again);
    const result = el('div', 'muse-desk-result'); result.hidden = true;
    let timer = 0;
    const tick = () => {
      const step = watch.step;
      if (!step || watch.done) return;
      time.textContent = clock(watch.elapsed);
      time.classList.toggle('is-over', watch.elapsed > step.seconds);
    };
    const halt = () => { if (timer) { window.clearInterval(timer); timer = 0; } };
    const run = () => { halt(); timer = window.setInterval(tick, 250); };
    function draw() {
      const step = watch.step, steps = material.steps.length;
      if (watch.done) {
        halt();
        const summary = watch.result();
        count.textContent = 'Ensayo terminado'; title.textContent = ''; script.textContent = ''; script.hidden = true;
        time.textContent = clock(summary.total); time.classList.toggle('is-over', summary.over > 0);
        target.textContent = 'Meta ' + clock(summary.target) + ' · ' + (summary.over > 0 ? 'te pasaste ' + clock(summary.over) : summary.over < 0 ? 'te sobraron ' + clock(-summary.over) : 'justo en el tiempo');
        result.replaceChildren();
        for (const row of summary.rows) {
          const line = el('div', 'muse-desk-result-row' + (row.over > 0 ? ' is-over' : ''));
          line.append(el('span', '', row.title), el('strong', '', clock(row.seconds) + ' de ' + clock(row.target)));
          result.append(line);
        }
        result.hidden = false; main.hidden = true; next.hidden = true;
        return;
      }
      script.hidden = false; result.hidden = true; main.hidden = false; next.hidden = false;
      count.textContent = 'Paso ' + (watch.index + 1) + ' de ' + steps;
      title.textContent = step?.title || '';
      script.textContent = step?.script || '';
      target.textContent = 'Meta de este paso: ' + clock(step?.seconds || 0);
      main.textContent = watch.running ? 'Pausa' : watch.elapsed > 0 || watch.index > 0 ? 'Seguir' : 'Empezar';
      next.textContent = watch.index >= steps - 1 ? 'Terminar' : 'Siguiente paso';
      tick();
    }
    main.addEventListener('click', () => { if (watch.running) { watch.pause(); halt(); } else { watch.start(); run(); } draw(); });
    next.addEventListener('click', () => { watch.next(); draw(); });
    again.addEventListener('click', () => { halt(); watch.reset(); time.classList.toggle('is-over', false); draw(); });
    stopClock = halt;
    box.append(el('p', 'muse-desk-note', material.steps.length + ' pasos · ' + clock(material.total || 0) + ' en total. Dilo en voz alta: el reloj te dice si vas en tiempo.'),
      count, title, script, time, target, bar, result);
    draw();
    return box;
  }
  function warrantyBody(material, changed) {
    const box = el('div', 'muse-desk-card');
    if (changed) {
      const warn = el('div', 'muse-desk-warn');
      warn.append(el('p', '', 'La página oficial cambió desde que se hizo esta ficha. Antes de usarla con un cliente, pide una nueva.'));
      if (can.assistant) warn.append(button('Hacer una ficha nueva', 'muse-feed-action is-primary', () => askCoach('Actualiza mi ficha de garantía de ' + (material.product || material.name) + ' y guárdala en mis materiales.')));
      box.append(warn);
    }
    for (const section of Array.isArray(material.sections) ? material.sections : []) box.append(el('h3', 'muse-desk-day', section.title), el('p', 'muse-desk-text', section.text));
    const read = Date.parse(material.readAt || '');
    box.append(el('p', 'muse-desk-note', 'Texto oficial de Royal Prestige' + (Number.isFinite(read) ? ', leído por TEC el ' + new Date(read).toLocaleDateString('es-MX', { day: 'numeric', month: 'long', year: 'numeric' }) : '') + '. TEC no le agrega ni le quita nada.'));
    const link = safeLink(material.link);
    if (link) { const open = el('a', 'muse-feed-action', 'Ver la página oficial'); open.href = link; open.target = '_blank'; open.rel = 'noopener noreferrer'; box.append(open); }
    return box;
  }
  function closingBody(material) {
    const box = el('div', 'muse-desk-card');
    for (const line of Array.isArray(material.lines) ? material.lines : []) {
      const item = el('article', 'muse-desk-line');
      item.append(el('strong', '', line.title));
      if (line.phrase) item.append(el('blockquote', 'muse-desk-phrase', '«' + line.phrase + '»'));
      if (line.how) item.append(el('p', '', line.how));
      if (line.author) item.append(el('p', 'muse-desk-author', 'Lo enseña ' + line.author));
      if (line.warn) item.append(el('p', 'muse-desk-missing', 'Ojo: ' + line.warn));
      const link = safeLink(line.link);
      if (link) { const open = el('a', 'muse-feed-action', 'Ver el minuto'); open.href = link; open.target = '_blank'; open.rel = 'noopener noreferrer'; item.append(open); }
      box.append(item);
    }
    if (material.note) box.append(el('p', 'muse-desk-note', material.note));
    return box;
  }
  function materialView(id) {
    const root = frame('Mis materiales', { backTo: materialsView });
    if (!ID.test(String(id || ''))) { root.append(el('p', 'muse-desk-empty', 'Ese material ya no está.')); return; }
    const box = el('div', 'muse-desk-list');
    box.append(waiting());
    root.append(box);
    const load = () => get('/materiales/' + id).then(material => {
      if (stopClock) { stopClock(); stopClock = null; }
      heading.textContent = material?.name || 'Material';
      box.replaceChildren();
      box.append(el('p', 'muse-desk-kind', KIND_LABELS[material?.kind] || 'Material'));
      if (material?.kind === 'ensayo' && Array.isArray(material.steps) && material.steps.length) box.append(rehearsalBody(material));
      else if (material?.kind === 'garantia') box.append(warrantyBody(material, material.changed === true));
      else if (material?.kind === 'cierre') box.append(closingBody(material));
      else { box.append(el('p', 'muse-desk-empty', 'No pude abrir este material.')); return; }
      const del = button('Borrar este material', 'muse-memory-delete', () => {
        if (!window.confirm('¿Borrar «' + (material.name || 'este material') + '»?')) return;
        del.disabled = true;
        post('/materiales/borrar', { id }).then(materialsView, () => { del.disabled = false; });
      });
      box.append(del);
    }, error => failed(box, error?.status === 404 ? 'Ese material ya no está.' : 'No pude abrir ese material. Intenta en un momento.', error?.status === 404 ? null : load));
    load();
  }

  // ---------- Abrir desde «Más» o desde un botón del chat ----------
  function open(view, id) {
    if (!request || !ownerId || !VIEWS.includes(view)) return false;
    ensureSheet();
    if (view === 'coach' || view === 'aprobado') activityView(view);
    else if (view === 'avisos') noticesView();
    else if (view === 'metas') goalsView();
    else if (view === 'material') materialView(id);
    else materialsView();
    if (!sheet.open) { if (typeof sheet.showModal === 'function') sheet.showModal(); else sheet.setAttribute('open', ''); }
    return true;
  }
  // Los renglones para la hoja «Más». «close» cierra esa hoja antes de abrir la ventana.
  function moreItems(close = () => {}) {
    if (!request || !ownerId) return [];
    const rows = [['coach', 'Lo que hizo tu Coach'], ['aprobado', 'Lo que aprobaste'], ['avisos', 'Avisos de tu Coach'], ['metas', 'Mis metas'], ['materiales', 'Mis materiales']];
    return rows.map(([view, label]) => button(label, 'muse-more-item', () => { close(); open(view); }));
  }

  // ---------- «Tu día»: la idea del Coach y tus metas ----------
  function today() {
    if (!request || !ownerId) return Promise.resolve(null);
    return get('/hoy').then(data => {
      if (data?.can) can = { assistant: data.can.assistant === true, proactive: data.can.proactive === true };
      return data;
    });
  }
  function cards(data) {
    const nodes = [];
    const idea = data?.idea;
    if (idea?.id && idea.title && can.assistant) {
      const card = el('article', 'muse-feed-card is-info'); card.dataset.kind = 'idea-del-coach';
      card.append(el('p', 'muse-work-eyebrow', 'Una idea de tu Coach'), el('h3', '', idea.title));
      if (idea.why) card.append(el('p', '', idea.why));
      const mark = () => { post('/ideas/marcar', { id: idea.id }).catch(() => {}); data.idea = null; card.remove(); };
      const bar = el('div', 'muse-feed-actions');
      bar.append(button('Sí, házmelo', 'muse-feed-action is-primary', () => { mark(); if (idea.ask) talk(idea.ask); }), button('No me sirve', 'muse-feed-action', mark));
      card.append(bar);
      nodes.push(card);
    }
    for (const goal of (Array.isArray(data?.goals) ? data.goals : []).slice(0, 3)) {
      const card = el('article', 'muse-feed-card ' + (goal.reached ? 'is-done' : 'is-pending')); card.dataset.kind = 'meta-propia';
      card.append(el('p', 'muse-work-eyebrow', goal.reached ? 'Meta cumplida' : 'Tu meta'), el('h3', '', goal.text));
      if (goalLine(goal)) card.append(el('p', '', goalLine(goal)));
      if (goal.target) card.append(progressBar(goal.percent));
      const missing = Array.isArray(goal.missing) ? goal.missing : [];
      if (missing.length) card.append(el('p', 'muse-desk-missing', 'Me falta saber: ' + missing.join('; ') + '.'));
      const bar = el('div', 'muse-feed-actions');
      bar.append(button('Anotar avance', 'muse-feed-action is-primary', () => open('metas')));
      card.append(bar);
      nodes.push(card);
    }
    return nodes;
  }

  function init(options = {}) {
    request = typeof options.request === 'function' ? options.request : null;
    ownerId = String(options.ownerId || '');
    talk = typeof options.talk === 'function' ? options.talk : () => {};
    return Boolean(request && ownerId);
  }

  window.TecCoachDesk = Object.freeze({ init, open, moreItems, today, cards, rehearsalClock, get ready() { return Boolean(request && ownerId); }, get can() { return { ...can }; } });
})();
