// «Tu día» del piloto: lo que se ve mientras carga, cuando falla y cuando todo está al día, sin «Me sirve / No me sirve»,
// y la hoja «Más» sin Inicio, sin la guía repetida y con el Chef solo para quien ve la Torre.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const read = path => fs.readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const source = read('public/coach/coach-muse.js');

class Element {
  constructor(tag, attrs = {}) {
    this.tagName = String(tag).toUpperCase(); this.children = []; this.parentElement = null; this.attrs = { ...attrs }; this.dataset = {};
    this.listeners = {}; this.hidden = false; this.ownText = ''; this.className = ''; this.open = false;
    this.classList = { toggle: (name, on) => { const set = new Set(this.className.split(' ').filter(Boolean)); if (on ?? !set.has(name)) set.add(name); else set.delete(name); this.className = [...set].join(' '); },
      add: name => this.classList.toggle(name, true), contains: name => this.className.split(' ').includes(name) };
  }
  set textContent(value) { this.children = []; this.ownText = String(value); }
  get textContent() { return this.ownText + this.children.map(child => child.textContent).join(''); }
  get isConnected() { let node = this; while (node.parentElement) node = node.parentElement; return node.root === true; }
  append(...nodes) { for (const node of nodes) { node.parentElement = this; this.children.push(node); } }
  before(node) { const list = this.parentElement.children; node.parentElement = this.parentElement; list.splice(list.indexOf(this), 0, node); }
  insertBefore(node, ref) { if (!ref) return this.append(node); node.parentElement = this; this.children.splice(this.children.indexOf(ref), 0, node); }
  replaceChildren(...nodes) { this.children = []; this.ownText = ''; this.append(...nodes); }
  setAttribute(name, value) { this.attrs[name] = String(value); if (name === 'open') this.open = true; }
  getAttribute(name) { return this.attrs[name] ?? null; }
  hasAttribute(name) { return name in this.attrs; }
  removeAttribute(name) { delete this.attrs[name]; if (name === 'open') this.open = false; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  click() { for (const fn of this.listeners.click || []) fn({ target: this }); }
  all() { return this.children.flatMap(child => [child, ...child.all()]); }
  querySelector(selector) { const cls = selector.startsWith('.') ? selector.slice(1).split(',')[0].trim() : ''; return this.all().find(node => node.classList.contains(cls)) || null; }
  // Solo lo que usa la hoja «Más»: [atributo] y a[href="…"].
  matches(selector) {
    return selector.split(',').map(part => part.trim()).some(part => {
      const href = /^a\[href="([^"]+)"\]$/.exec(part);
      if (href) return this.tagName === 'A' && this.attrs.href === href[1];
      const attr = /^\[([^\]=]+)\]$/.exec(part);
      return Boolean(attr && this.hasAttribute(attr[1]));
    });
  }
}

function fixture({ admin = false, hideMap = true } = {}) {
  const timers = [], events = {}, docEvents = {}, requests = [], summaries = [];
  const html = new Element('html'); html.root = true;
  const body = new Element('body'); html.append(body);
  const feed = new Element('section'); body.append(feed);
  const tabs = ['tudia', 'cierre', 'actividad'].map(id => { const tab = new Element('button'); tab.dataset.coachWorkspaceTab = id; tab.textContent = id === 'actividad' ? 'Mi actividad' : id; if (id === 'tudia') tab.className = 'is-active'; return tab; });
  const account = [
    new Element('button', { 'data-open-coach-tutorial': '' }), new Element('button', { 'data-open-coach-onboarding': '' }),
    new Element('a', { href: '/coach/' }), new Element('a', { href: '/coach/planes/' }),
    new Element('a', { href: '/coach/chef/', 'data-tec-chef-admin-link': '' }), new Element('a', { href: '/control/', 'data-control-tower-link': '' }),
    new Element('button', { 'data-coach-logout': '' })
  ];
  ['Tutorial y ayuda', 'Guía de bienvenida', 'Inicio', 'Plan', 'Chef', 'Torre', 'Cerrar sesión'].forEach((text, index) => { account[index].textContent = text; });
  account[5].hidden = !admin;
  const lists = {
    '[data-muse-feed]': [feed], '.coach-workspace-tabs [data-coach-workspace-tab]': tabs,
    '.coach-workspace-tabs [data-coach-workspace-tab].is-active': [tabs[0]],
    '[data-visit-account-menu] .coach-nav-links > :is(a, button)': account,
    '[data-control-tower-link]': [account[5]]
  };
  const removed = [];
  const document = {
    hidden: false, documentElement: html, body,
    createElement: tag => new Element(tag), createElementNS: (ns, tag) => new Element(tag),
    querySelector: selector => (lists[selector] || [])[0] || null, querySelectorAll: selector => lists[selector] || [],
    addEventListener: (type, fn) => { (docEvents[type] ||= []).push(fn); }
  };
  const local = new Map(hideMap ? [['tec-muse-hidden', JSON.stringify({ cita: Date.now() + 1e9 })]] : []);
  const window = {
    location: { search: '', href: 'https://tec.invalid/coach/app/' }, history: { replaceState() {} },
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    localStorage: { getItem: key => local.get(key) ?? null, setItem: (key, value) => local.set(key, value), removeItem: key => { removed.push(key); local.delete(key); } },
    setTimeout: (fn, ms) => { timers.push({ fn, ms }); return timers.length; }, clearTimeout() {},
    addEventListener: (type, fn) => { (events[type] ||= []).push(fn); }
  };
  const context = { window, document, URL, URLSearchParams, Intl };
  vm.createContext(context);
  vm.runInContext(source, context);
  const muse = window.TecCoachMuse;
  muse.prepare();
  let answer = () => Promise.reject(Object.assign(new Error('sin red'), { status: 503 }));
  const asked = [];
  const api = muse.init({
    me: { user: { id: 'acct-1', name: 'Ana Prueba' } }, request: (url, options) => {
      // Las conexiones se leen aparte; si fallan, «Tu día» sale igual, sin esa tarjeta.
      if (url === '/api/coach/conexiones/resumen') { summaries.push(url); return Promise.reject(Object.assign(new Error('sin red'), { status: 503 })); }
      requests.push({ url, options }); return answer(url, options); },
    ask: text => asked.push(text), openChat() {}, addMessage: () => [], setWorkspace() {}, call: null
  });
  const sheet = body.children.find(node => node.tagName === 'DIALOG');
  return { feed, timers, events, requests, summaries, api, sheet, removed, html, setAnswer: fn => { answer = fn; }, text: () => feed.textContent, buttons: () => feed.all().filter(node => node.tagName === 'BUTTON').map(node => node.textContent) };
}
const settle = () => new Promise(resolve => setImmediate(resolve));

test('mientras carga no dice «Todo al día»; si falla muestra «Reintentar» y lo intenta solo a los 30 s y luego cada 2 min', async () => {
  const f = fixture();
  assert.match(f.text(), /Cargando tu día/);
  assert.doesNotMatch(f.text(), /Todo al día/);
  await settle();
  assert.match(f.text(), /No pude leer tus datos del día/);
  assert.doesNotMatch(f.text(), /Todo al día/);
  assert.ok(f.buttons().includes('Reintentar'));
  assert.equal(f.timers.at(-1).ms, 30_000);
  // La lectura es la misma que la de «Mi día»: con la cuenta en la dirección y en el encabezado.
  assert.match(f.requests[0].url, /^\/api\/coach\/mi-dia\?accountId=acct-1&zone=/);
  assert.equal(f.requests[0].options.headers['X-TEC-Account-ID'], 'acct-1');
  f.timers.at(-1).fn(); await settle();
  assert.equal(f.requests.length, 2);
  assert.equal(f.summaries.length, 2);
  assert.equal(f.timers.at(-1).ms, 120_000);
  f.setAnswer(async () => ({ citas: { agenda: [] } }));
  f.timers.at(-1).fn(); await settle();
  assert.match(f.text(), /Todo al día/);
  assert.doesNotMatch(f.text(), /No pude leer/);
});

test('las citas siempre salen (sin «Me sirve / No me sirve») aunque antes se hubieran escondido', async () => {
  const f = fixture({ hideMap: true });
  assert.ok(f.removed.includes('tec-muse-hidden') && f.removed.includes('tec-muse-liked'));
  f.setAnswer(async () => ({ citas: { agenda: [{ time: '10:00', client: 'Familia Prueba', address: 'Calle 1' }, { time: '18:00', client: 'Otra' }] } }));
  await settle(); f.api.refresh(); await settle();
  assert.equal((f.text().match(/Cita a las/g) || []).length, 2);
  assert.doesNotMatch(f.text(), /Me sirve|No me sirve/);
  assert.ok(f.buttons().every(label => !/sirve/.test(label)));
});

test('un 403 no se reintenta solo, pero «Reintentar» sigue a la mano', async () => {
  const f = fixture();
  f.setAnswer(() => Promise.reject(Object.assign(new Error('Mi día todavía no está activo en tu cuenta.'), { status: 403 })));
  const before = f.timers.length;
  await settle(); f.api.refresh(); await settle();
  assert.match(f.text(), /todavía no está activo/);
  assert.ok(f.buttons().includes('Reintentar'));
  assert.equal(f.timers.length, before + 1, 'solo el reintento del primer error (503), ninguno por el 403');
});

test('la hoja «Más» abre con showModal y no trae Inicio, la guía repetida ni el Chef para quien no ve la Torre', () => {
  for (const admin of [false, true]) {
    const f = fixture({ admin });
    let modal = 0; f.sheet.showModal = () => { modal++; f.sheet.open = true; };
    const more = f.html.all().find(node => node.dataset.museNav === 'mas');
    more.click();
    assert.equal(modal, 1);
    assert.equal(f.sheet.hasAttribute('open'), false, 'sin el atributo de respaldo cuando hay showModal');
    const labels = f.sheet.all().filter(node => /muse-more-item/.test(node.className)).map(node => node.ownText);
    assert.ok(labels.includes('Tutorial y ayuda'));
    assert.ok(!labels.includes('Inicio') && !labels.includes('Guía de bienvenida'));
    assert.equal(labels.includes('Chef'), admin);
    assert.equal(labels.includes('Torre'), admin);
  }
});

test('RoyalOne y Audio solo flotan en Cierre o al grabar una demo, con botones de 44 px', () => {
  const f = fixture();
  assert.equal(f.html.dataset.museWorkspace, 'tudia');
  for (const fn of f.events['coach:workspace-change']) fn({ detail: { workspace: 'cierre' } });
  assert.equal(f.html.dataset.museWorkspace, 'cierre');
  const css = read('public/coach/coach-muse.css');
  assert.match(css, /html\[data-tec-muse-style\]:not\(\[data-muse-workspace="cierre"\]\):not\(\[data-tec-demo-recording="true"\]\) :is\(\.royalone-dock,\.tec-audio-float\)\{display:none!important\}/);
  assert.match(css, /\.muse-feed-action\{[^}]*min-height:44px/);
  assert.doesNotMatch(css, /muse-feed-feedback|muse-feed-like/);
  const voice = read('public/coach/coach-direct-voice.css');
  assert.match(voice, /\.coach-live-hangup\{[^}]*min-height:44px/);
  assert.match(voice, /\.coach-live-voice select\{[^}]*min-height:44px[^}]*font-size:16px/);
});

test('los muñequitos de «Tu día» que ya se quitaron se olvidan y su video no se descarga hasta verse', () => {
  const observers = [];
  class IntersectionObserver { constructor(fn) { this.fn = fn; this.on = true; observers.push(this); } observe(node) { this.node = node; } disconnect() { this.on = false; } }
  const html = new Element('html'); html.root = true;
  const document = { hidden: false, createElement: tag => { const node = new Element(tag); node.load = () => {}; node.pause = () => { node.paused = true; }; node.play = () => Promise.resolve(); node.style = { setProperty() {} }; return node; }, addEventListener() {} };
  const window = { matchMedia: () => ({ matches: false }), addEventListener() {} };
  const context = vm.createContext({ window, document, IntersectionObserver });
  vm.runInContext(read('public/coach/coach-avatar.js'), context);
  const first = window.TecCoachAvatar.create({ size: 76 }); html.append(first);
  const video = first.children.find(node => node.tagName === 'VIDEO');
  assert.equal(video.preload, 'none');
  observers[0].fn([{ isIntersecting: true }]);
  assert.equal(video.preload, 'auto');
  // Se rearma «Tu día»: el anterior sale de la página y el nuevo entra.
  html.children = []; first.parentElement = null;
  const second = window.TecCoachAvatar.create({ size: 76 }); html.append(second);
  assert.equal(observers[0].on, false, 'el anterior deja de observarse');
  assert.equal(video.children.length, 0, 'y suelta su video');
  assert.equal(observers[1].on, true);
});

test('los campos no hacen zoom en el iPhone, el punto rojo respeta el movimiento reducido y no queda «Jorge»', () => {
  const css = read('public/coach/styles.css');
  assert.match(css, /@media \(max-width: 1024px\) and \(pointer: coarse\), \(max-width: 640px\) \{\n  input:not\(\[type="checkbox"\]\)[^{]*,\n  select,\n  textarea \{\n    font-size: 16px !important;/);
  assert.match(css, /@media \(prefers-reduced-motion: reduce\) \{\n  \.coach-demo-live-dot,\n  \.coach-demo-analysis-notice\[data-state="processing"\]::before \{\n    animation: none;/);
  assert.match(read('public/coach/coach-voice.js'), /Escríbele a tu Coach;/);
  assert.doesNotMatch(read('public/coach/app.js'), /Coach Jorge te lo pregunta/);
  const html = read('private/coach-app.html');
  assert.match(html, /<p>Hola, soy tu Coach de TEC\. Pregúntame lo que necesites: objeciones, cierres, precios, pagos o tu agenda\.<\/p>/);
  assert.match(html, /tu Coach te responde en voz alta\. Cada nota puede durar hasta 3 minutos\./);
  assert.doesNotMatch(html, />\s*(Cerrar sesion|Suscripcion|Iniciar demostracion|Grabando demostracion)\s*</);
  assert.doesNotMatch(html, /Jorge/);
});
