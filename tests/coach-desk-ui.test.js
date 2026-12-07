// El escritorio del vendedor en la pantalla (coach-desk.js): «Lo que hizo tu Coach», «Lo que aprobaste», avisos,
// metas, «Mis materiales» con su cronómetro, y la idea y las metas en «Tu día». Se prueba con una página de mentira.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { deskRequest } from '../src/coach-agent-seller.js';

const read = path => fs.readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const deskSource = read('public/coach/coach-desk.js');
const museSource = read('public/coach/coach-muse.js');
const NOW = new Date(2026, 11, 6, 12, 0, 0).getTime();
const HOUR = 60 * 60 * 1000;

class Element {
  constructor(tag) {
    this.tagName = String(tag).toUpperCase(); this.children = []; this.parentElement = null; this.attrs = {}; this.dataset = {}; this.style = {};
    this.listeners = {}; this.hidden = false; this.ownText = ''; this.className = ''; this.open = false; this.value = ''; this.checked = false; this.disabled = false; this.onclick = null;
    this.classList = { toggle: (name, on) => { const set = new Set(this.className.split(' ').filter(Boolean)); if (on ?? !set.has(name)) set.add(name); else set.delete(name); this.className = [...set].join(' '); },
      add: name => this.classList.toggle(name, true), contains: name => this.className.split(' ').includes(name) };
  }
  set textContent(value) { this.children = []; this.ownText = String(value); }
  get textContent() { return this.ownText + this.children.map(child => child.textContent).join(''); }
  get childElementCount() { return this.children.length; }
  append(...nodes) { for (const node of nodes) { node.parentElement = this; this.children.push(node); } }
  before(node) { const list = this.parentElement.children; node.parentElement = this.parentElement; list.splice(list.indexOf(this), 0, node); }
  insertBefore(node, ref) { if (!ref) return this.append(node); node.parentElement = this; this.children.splice(this.children.indexOf(ref), 0, node); }
  prepend(node) { node.parentElement = this; this.children.unshift(node); }
  replaceChildren(...nodes) { this.children = []; this.ownText = ''; this.append(...nodes); }
  replaceWith(node) { const list = this.parentElement.children; node.parentElement = this.parentElement; list.splice(list.indexOf(this), 1, node); }
  remove() { if (this.parentElement) this.parentElement.children = this.parentElement.children.filter(child => child !== this); this.parentElement = null; }
  setAttribute(name, value) { this.attrs[name] = String(value); if (name === 'open') this.open = true; }
  getAttribute(name) { return this.attrs[name] ?? null; }
  hasAttribute(name) { return name in this.attrs; }
  removeAttribute(name) { delete this.attrs[name]; if (name === 'open') this.open = false; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  fire(type, event = {}) { for (const fn of this.listeners[type] || []) fn({ target: this, preventDefault() {}, ...event }); }
  click() { if (this.disabled) return; if (this.onclick) this.onclick({ target: this }); this.fire('click'); }
  all() { return this.children.flatMap(child => [child, ...child.all()]); }
  querySelector(selector) { const cls = selector.startsWith('.') ? selector.slice(1).split(',')[0].trim() : ''; return this.all().find(node => node.classList.contains(cls)) || null; }
  matches() { return false; }
  showModal() { this.open = true; }
  close() { this.open = false; this.fire('close'); }
}

// Una página con solo el escritorio. «answer» decide qué contesta el servidor.
function fixture({ confirm = true } = {}) {
  let now = NOW;
  class FakeDate extends Date { constructor(...args) { if (args.length) super(...args); else super(now); } static now() { return now; } }
  const body = new Element('body');
  const intervals = [];
  const window = { confirm: () => confirm, setInterval: fn => { intervals.push(fn); return intervals.length; }, clearInterval: id => { intervals[id - 1] = null; } };
  const document = { body, createElement: tag => new Element(tag) };
  const context = { window, document, Date: FakeDate };
  vm.createContext(context);
  vm.runInContext(deskSource, context);
  const desk = window.TecCoachDesk;
  const requests = [], asked = [];
  let answer = async () => ({});
  const request = (url, options = {}) => { requests.push({ url, method: options.method || 'GET', headers: options.headers, body: options.body }); return Promise.resolve().then(() => answer(url, options)); };
  const start = () => desk.init({ request, ownerId: 'acct-1', talk: text => asked.push(text) });
  const sheet = () => body.children.find(node => node.tagName === 'DIALOG');
  const find = (label, tag = 'BUTTON') => sheet().all().find(node => node.tagName === tag && node.textContent === label);
  return { desk, body, requests, asked, intervals, start, sheet, find, setAnswer: fn => { answer = fn; }, text: () => sheet().textContent,
    advance: ms => { now += ms; }, tick: () => intervals.filter(Boolean).forEach(fn => fn()) };
}
const settle = () => new Promise(resolve => setImmediate(resolve));
// Lo que sale de la página de mentira viene de otro «mundo» de JavaScript: se copia para poder compararlo.
const plain = value => JSON.parse(JSON.stringify(value));
const pressable = (root, label) => root.all().find(node => node.tagName === 'BUTTON' && node.textContent === label);

test('el cronómetro lleva el tiempo real de cada paso contra su meta y dice por cuánto te pasaste', () => {
  const f = fixture();
  let now = 1000;
  const watch = f.desk.rehearsalClock([{ title: 'Saludo', script: 'Hola', seconds: 30 }, { title: 'Demostración', script: 'Mira', seconds: 60 }], () => now);
  assert.equal(watch.running, false);
  watch.start(); now += 40_000;
  assert.equal(Math.round(watch.elapsed), 40);
  watch.pause(); now += 500_000;
  assert.equal(Math.round(watch.elapsed), 40, 'en pausa no corre');
  watch.start(); now += 5_000;
  watch.next();
  assert.equal(watch.index, 1);
  assert.equal(watch.running, true, 'pasar de paso no para el reloj');
  now += 50_000;
  watch.next();
  assert.equal(watch.done, true);
  const result = watch.result();
  assert.deepEqual(result.rows.map(row => [row.title, row.seconds, row.target, row.over]), [['Saludo', 45, 30, 15], ['Demostración', 50, 60, -10]]);
  assert.deepEqual([result.total, result.target, result.over], [95, 90, 5]);
  watch.reset();
  assert.deepEqual([watch.index, watch.done, watch.running, watch.elapsed], [0, false, false, 0]);
});

test('sin iniciar no ofrece nada; al iniciar, «Más» trae los cinco renglones del escritorio', () => {
  const f = fixture();
  assert.equal(f.desk.moreItems().length, 0);
  assert.equal(f.desk.open('coach'), false);
  f.start();
  let closed = 0;
  const items = f.desk.moreItems(() => { closed++; });
  assert.deepEqual(plain(items.map(item => item.textContent)), ['Lo que hizo tu Coach', 'Lo que aprobaste', 'Avisos de tu Coach', 'Mis metas', 'Mis materiales']);
  items[4].click();
  assert.equal(closed, 1, 'cierra la hoja «Más» antes de abrir la ventana');
  assert.equal(f.sheet().open, true);
  assert.equal(f.desk.open('otra-cosa'), false);
});

test('«Lo que hizo tu Coach» y «Lo que aprobaste» muestran lo guardado, por día, con su estado y su comprobante', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async url => /tipo=aprobado/.test(url)
    ? { type: 'aprobado', items: [{ id: 'a1', at: NOW - HOUR, status: 'hecho', title: 'Nota guardada para Familia Prueba', summary: 'Quedó en su ficha.', folio: 'TEC-AB12CD' },
      { id: 'a2', at: NOW - 25 * HOUR, status: 'no', title: 'Cita con Otra Persona', summary: 'No se guardó: faltaba la hora.' }] }
    : { type: 'coach', items: [{ id: 'c1', at: NOW - 3 * 24 * HOUR, status: 'pendiente', title: 'Te preparé un mensaje', summary: 'Falta tu botón.' }] });
  f.desk.open('coach');
  assert.match(f.text(), /Revisando/);
  await settle();
  assert.match(f.requests[0].url, /^\/api\/coach\/escritorio\/actividad\?tipo=coach$/);
  assert.equal(f.requests[0].headers['X-TEC-Account-ID'], 'acct-1');
  assert.match(f.text(), /Pendiente/);
  assert.match(f.text(), /Te preparé un mensaje/);
  assert.match(f.text(), /jueves, 3 de diciembre/i);
  assert.match(f.text(), /no de un resumen/);
  f.find('Lo que aprobaste').click();
  await settle();
  assert.match(f.requests[1].url, /tipo=aprobado$/);
  assert.match(f.text(), /Hoy/);
  assert.match(f.text(), /Ayer/);
  assert.match(f.text(), /Comprobante TEC-AB12CD/);
  assert.match(f.text(), /No se hizo/);
  assert.equal((f.text().match(/Comprobante TEC/g) || []).length, 1, 'lo que no se guardó no trae comprobante');
});

test('el registro vacío lo dice claro, y si no se puede leer ofrece «Reintentar»', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async () => ({ items: [] }));
  f.desk.open('aprobado'); await settle();
  assert.match(f.text(), /Todavía no has confirmado nada con tu botón/);
  f.setAnswer(() => Promise.reject(new Error('sin red')));
  f.desk.open('coach'); await settle();
  assert.match(f.text(), /No pude leer el registro/);
  f.setAnswer(async () => ({ items: [] }));
  f.find('Reintentar').click(); await settle();
  assert.match(f.text(), /Todavía no hay nada/);
});

const noticeState = (extra = {}) => ({ kinds: [{ id: 'cita_sin_resultado', label: 'Citas sin resultado', on: true }, { id: 'exhibidor', label: 'Exhibidores', on: true }],
  never: [{ id: 'aaaaaaaaaa', text: 'rifas' }], checks: [{ id: 'bbbbbbbbbb', text: 'si alguien de la feria sigue sin cita' }], phone: true, from: '07:00', to: '21:00', ...extra });

test('avisos: se apaga un tipo, se cambia el horario del teléfono y se agregan o borran revisiones propias', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async (url, options) => {
    if (url.endsWith('/avisos/agregar') && !options.body.texto.trim()) throw Object.assign(new Error('Escribe qué quieres que revise.'), { status: 422 });
    return noticeState();
  });
  f.desk.open('avisos'); await settle();
  assert.match(f.text(), /todavía no está activada en tu cuenta/, 'sin el piloto de la mañana se avisa con honestidad');
  const checks = f.sheet().all().filter(node => node.tagName === 'INPUT' && node.type === 'checkbox');
  assert.equal(checks.length, 3, 'dos tipos de aviso y el teléfono');
  assert.ok(checks.every(node => node.checked));
  checks[1].checked = false; checks[1].fire('change'); await settle();
  assert.deepEqual(plain(f.requests.at(-1).body), { off: ['exhibidor'] });
  assert.equal(f.requests.at(-1).url, '/api/coach/escritorio/avisos');
  const [from, to] = f.sheet().all().filter(node => node.tagName === 'INPUT' && node.type === 'time');
  assert.deepEqual([from.value, to.value], ['07:00', '21:00']);
  from.value = '09:00'; from.fire('change'); await settle();
  assert.deepEqual(plain(f.requests.at(-1).body), { from: '09:00', to: '21:00' });
  // Agregar una revisión propia y una cosa que nunca quiere.
  const forms = () => f.sheet().all().filter(node => node.tagName === 'FORM');
  const type = (form, text) => { form.all().find(node => node.tagName === 'INPUT').value = text; form.fire('submit'); };
  type(forms()[0], 'Avísame si hay citas sin dirección'); await settle();
  assert.deepEqual(plain(f.requests.at(-1).body), { tipo: 'avisame', texto: 'Avísame si hay citas sin dirección' });
  type(forms()[1], 'sorteos'); await settle();
  assert.deepEqual(plain(f.requests.at(-1).body), { tipo: 'nunca', texto: 'sorteos' });
  const before = f.requests.length;
  type(forms()[0], '   '); await settle();
  assert.equal(f.requests.length, before, 'vacío no se manda');
  // Borrar.
  f.sheet().all().find(node => node.tagName === 'BUTTON' && node.attrs['aria-label'] === 'Borrar: rifas').click(); await settle();
  assert.equal(f.requests.at(-1).url, '/api/coach/escritorio/avisos/borrar');
  assert.deepEqual(plain(f.requests.at(-1).body), { id: 'aaaaaaaaaa' });
});

test('avisos: si el servidor no guarda, se dice su motivo y no se pierde lo escrito', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async url => { if (url.endsWith('/agregar')) throw Object.assign(new Error('Ya tienes 10. Borra una para agregar otra.'), { status: 422 }); return noticeState(); });
  f.desk.open('avisos'); await settle();
  const form = f.sheet().all().find(node => node.tagName === 'FORM');
  const input = form.all().find(node => node.tagName === 'INPUT');
  input.value = 'otra revisión'; form.fire('submit'); await settle();
  assert.match(f.text(), /Ya tienes 10/);
  assert.equal(input.value, 'otra revisión');
});

const goal = (extra = {}) => ({ id: 'cccccccccc', text: 'Hacer 20 demostraciones', target: 20, unit: 'demos', value: 5, due: '2026-12-31', percent: 0.25, reached: false, missing: [], ...extra });

test('metas: se ve el avance real, se anota uno nuevo con un número y se borra solo si confirmas', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async () => ({ idea: null, goals: [goal(), goal({ id: 'dddddddddd', text: 'Reclutar', target: 0, value: 0, due: '', percent: 0, missing: ['cuánto quieres lograr', 'para cuándo'] })], can: { assistant: true, proactive: true } }));
  f.desk.open('metas'); await settle();
  assert.match(f.text(), /Llevas 5 de 20 demos · para el 31 de diciembre/);
  assert.match(f.text(), /Me falta saber: cuánto quieres lograr; para cuándo\./);
  assert.match(f.text(), /ReclutarLlevas 0 demosMe falta/, 'aquí sí dijo que lleva 0');
  assert.match(f.text(), /Nunca inventa cuánto llevas/);
  const bar = f.sheet().all().find(node => node.attrs.role === 'progressbar');
  assert.equal(bar.attrs['aria-valuenow'], '25');
  const form = f.sheet().all().find(node => node.tagName === 'FORM');
  const input = form.all().find(node => node.tagName === 'INPUT');
  const before = f.requests.length;
  input.value = ''; form.fire('submit'); await settle();
  assert.equal(f.requests.length, before, 'sin número no se manda nada');
  assert.match(f.text(), /Escribe un número/);
  input.value = '8'; form.fire('submit'); await settle();
  const sent = f.requests.find(item => item.url.endsWith('/metas/avance'));
  assert.deepEqual({ ...sent.body }, { id: 'cccccccccc', valor: 8 });
  f.find('Completar con mi Coach').click();
  assert.match(f.asked[0], /completar mi meta «Reclutar»/);
  assert.equal(f.sheet().open, false, 'se cierra la ventana para ver el chat');
  f.desk.open('metas'); await settle();
  f.find('Borrar meta').click(); await settle();
  assert.deepEqual(plain(f.requests.find(item => item.url.endsWith('/metas/borrar')).body), { id: 'cccccccccc' });
});

test('metas: si nunca dijiste cuánto llevas, no se inventa un «Llevas 0»', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async () => ({ goals: [goal({ value: 0, percent: 0, missing: ['cuánto llevas hasta hoy'] }), goal({ id: '2222222222', text: 'Reclutar', target: 0, value: 0, due: '', percent: 0, missing: ['cuánto quieres lograr', 'para cuándo', 'cuánto llevas hasta hoy'] })], can: {} }));
  const cards = f.desk.cards(await f.desk.today());
  assert.match(cards[0].textContent, /Meta: 20 demos · para el 31 de diciembre/);
  assert.doesNotMatch(cards[0].textContent + cards[1].textContent, /Llevas/);
  f.desk.open('metas'); await settle();
  assert.doesNotMatch(f.text(), /Llevas \d/);
});

test('metas: si dices que no al confirmar, no se borra', async () => {
  const f = fixture({ confirm: false }); f.start();
  f.setAnswer(async () => ({ goals: [goal()], can: { assistant: false, proactive: false } }));
  f.desk.open('metas'); await settle();
  f.find('Borrar meta').click(); await settle();
  assert.equal(f.requests.some(item => item.url.endsWith('/metas/borrar')), false);
  assert.equal(f.find('Poner una meta nueva'), undefined, 'sin el asistente no se ofrece pedírsela al Coach');
});

const rehearsal = { id: 'eeeeeeeeee', kind: 'ensayo', name: 'Ensayo · demostración', steps: [{ title: 'Saludo', script: 'Buenas tardes, gracias por recibirme.', seconds: 30 }, { title: 'Cierre', script: '¿Con cuál se queda?', seconds: 20 }], total: 50 };

test('materiales: la lista abre el ensayo y el cronómetro corre, se pausa y enseña tu tiempo contra la meta', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async url => url.endsWith('/materiales') ? { kinds: {}, items: [{ id: 'eeeeeeeeee', kind: 'ensayo', name: rehearsal.name, at: NOW - HOUR }] } : rehearsal);
  f.desk.open('materiales'); await settle();
  assert.match(f.text(), /Ensayo · demostración/);
  assert.match(f.text(), /Ensayo con cronómetro · hoy/);
  f.sheet().all().find(node => node.classList.contains('muse-desk-material')).click(); await settle();
  assert.equal(f.requests.at(-1).url, '/api/coach/escritorio/materiales/eeeeeeeeee');
  assert.match(f.text(), /Paso 1 de 2/);
  assert.match(f.text(), /Buenas tardes, gracias por recibirme\./);
  assert.match(f.text(), /Meta de este paso: 0:30/);
  const timer = f.sheet().all().find(node => node.attrs.role === 'timer');
  f.find('Empezar').click();
  f.advance(42_000); f.tick();
  assert.equal(timer.textContent, '0:42');
  assert.ok(timer.classList.contains('is-over'), 'pasado de la meta se pinta de rojo');
  f.find('Pausa').click();
  assert.equal(f.intervals.filter(Boolean).length, 0, 'en pausa no queda ningún reloj corriendo');
  f.advance(600_000);
  f.find('Seguir').click();
  f.find('Siguiente paso').click();
  assert.match(f.text(), /Paso 2 de 2/);
  f.advance(15_000); f.tick();
  assert.equal(timer.textContent, '0:15');
  f.find('Terminar').click();
  assert.match(f.text(), /Ensayo terminado/);
  assert.equal(timer.textContent, '0:57');
  assert.match(f.text(), /Meta 0:50 · te pasaste 0:07/);
  assert.match(f.text(), /Saludo0:42 de 0:30/);
  assert.match(f.text(), /Cierre0:15 de 0:20/);
  assert.equal(f.intervals.filter(Boolean).length, 0);
  f.find('Volver a empezar').click();
  assert.match(f.text(), /Paso 1 de 2/);
  // Al cerrar la ventana con el reloj corriendo, el reloj se apaga.
  f.find('Empezar').click();
  assert.equal(f.intervals.filter(Boolean).length, 1);
  f.find('Cerrar').click();
  assert.equal(f.intervals.filter(Boolean).length, 0);
});

test('ficha de garantía: texto oficial, fecha en que TEC lo leyó, enlace seguro y aviso si la página cambió', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async () => ({ can: { assistant: true, proactive: false }, goals: [] }));
  await f.desk.today();
  const card = { id: 'ffffffffff', kind: 'garantia', name: 'Garantía · Sistema de cocina', product: 'sistema de cocina', sections: [{ title: 'Qué cubre', text: 'Texto oficial de la garantía.' }, { title: 'Qué no cubre', text: 'Daños por mal uso.' }],
    link: 'https://www.royalprestige.com/garantia', readAt: '2026-11-20T12:00:00.000Z', changed: true };
  f.setAnswer(async () => card);
  f.desk.open('material', 'ffffffffff'); await settle();
  assert.match(f.text(), /Qué cubreTexto oficial de la garantía\./);
  assert.match(f.text(), /leído por TEC el 20 de noviembre de 2026/);
  assert.match(f.text(), /TEC no le agrega ni le quita nada/);
  assert.match(f.text(), /La página oficial cambió/);
  const link = f.sheet().all().find(node => node.tagName === 'A');
  assert.equal(link.href, 'https://www.royalprestige.com/garantia');
  assert.equal(link.rel, 'noopener noreferrer');
  f.find('Hacer una ficha nueva').click();
  assert.match(f.asked[0], /Actualiza mi ficha de garantía de sistema de cocina/);
  assert.ok(deskRequest(f.asked[0]), 'el servidor reconoce la frase como trabajo del escritorio');
  // Un enlace que no es https no se pinta.
  f.setAnswer(async () => ({ ...card, changed: false, link: 'javascript:alert(1)' }));
  f.desk.open('material', 'ffffffffff'); await settle();
  assert.equal(f.sheet().all().some(node => node.tagName === 'A'), false);
  assert.doesNotMatch(f.text(), /La página oficial cambió/);
});

test('tarjeta de cierre: la frase, quién la enseña, el enlace al minuto y el «ojo»; y borrar regresa a la lista', async () => {
  const f = fixture(); f.start();
  f.setAnswer(async url => url.endsWith('/materiales') ? { items: [] } : url.endsWith('/borrar') ? {} : { id: 'abcdefabcd', kind: 'cierre', name: 'Cierre · está caro', topic: 'está caro',
    lines: [{ title: 'Reduce el precio al día', how: 'Divide el pago entre los días del mes.', phrase: '¿Le parece mucho un café al día?', author: 'Líder Prueba', link: 'https://youtu.be/abc?t=120', warn: 'No prometas ahorros exactos.' }],
    note: 'Son experiencias de líderes de Royal Prestige, no reglas oficiales ni promesas de resultados.' });
  f.desk.open('material', 'abcdefabcd'); await settle();
  assert.match(f.text(), /«¿Le parece mucho un café al día\?»/);
  assert.match(f.text(), /Lo enseña Líder Prueba/);
  assert.match(f.text(), /Ojo: No prometas ahorros exactos\./);
  assert.match(f.text(), /no reglas oficiales ni promesas de resultados/);
  assert.equal(f.find('Ver el minuto', 'A').href, 'https://youtu.be/abc?t=120');
  f.find('Borrar este material').click(); await settle();
  assert.deepEqual(plain(f.requests.find(item => item.url.endsWith('/materiales/borrar')).body), { id: 'abcdefabcd' });
  assert.match(f.text(), /Todavía no tienes materiales/);
});

test('un material que ya no existe o con un identificador raro no rompe nada', async () => {
  const f = fixture(); f.start();
  f.desk.open('material', '../../otra-cuenta');
  assert.match(f.text(), /Ese material ya no está/);
  assert.equal(f.requests.length, 0, 'ni siquiera se pide');
  f.setAnswer(() => Promise.reject(Object.assign(new Error('Ese material ya no está.'), { status: 404 })));
  f.desk.open('material', 'eeeeeeeeee'); await settle();
  assert.match(f.text(), /Ese material ya no está/);
  assert.equal(f.find('Reintentar'), undefined);
  f.find('‹ Atrás').click();
  assert.equal(f.requests.at(-1).url, '/api/coach/escritorio/materiales', '«Atrás» regresa a la lista');
});

test('«Tu día»: la idea del Coach solo sale con el asistente; «Sí, házmelo» la marca y se la pide al chat', async () => {
  const idea = { id: 'garantias', kind: 'garantia', title: 'Me has preguntado 3 veces por garantías', why: '¿Te hago una ficha de garantía?', ask: 'Hazme una ficha de garantía y guárdala en mis materiales.' };
  const off = fixture(); off.start();
  off.setAnswer(async () => ({ idea, goals: [goal()], can: { assistant: false, proactive: false } }));
  const without = off.desk.cards(await off.desk.today());
  assert.deepEqual(plain(without.map(card => card.dataset.kind)), ['meta-propia']);

  const f = fixture(); f.start();
  f.setAnswer(async () => ({ idea, goals: [goal(), goal({ id: '1111111111', text: 'Meta lista', value: 20, percent: 1, reached: true })], can: { assistant: true, proactive: true } }));
  const data = await f.desk.today();
  assert.deepEqual({ ...f.desk.can }, { assistant: true, proactive: true });
  const cards = f.desk.cards(data);
  assert.deepEqual(plain(cards.map(card => card.dataset.kind)), ['idea-del-coach', 'meta-propia', 'meta-propia']);
  assert.match(cards[0].textContent, /Una idea de tu Coach/);
  assert.match(cards[1].textContent, /Tu meta.*Llevas 5 de 20 demos/);
  assert.match(cards[2].textContent, /Meta cumplida/);
  const holder = new Element('section'); holder.append(...cards);
  pressable(cards[0], 'Sí, házmelo').click(); await settle();
  assert.deepEqual(plain(f.requests.at(-1).body), { id: 'garantias' });
  assert.equal(f.requests.at(-1).url, '/api/coach/escritorio/ideas/marcar');
  assert.deepEqual(f.asked, [idea.ask]);
  assert.equal(holder.children.length, 2, 'la tarjeta de la idea se quita');
  assert.equal(data.idea, null, 'y no vuelve a salir al redibujar');
  pressable(cards[1], 'Anotar avance').click();
  assert.equal(f.sheet().open, true);
});

// «Tu día» completo: coach-desk.js y coach-muse.js en la misma página.
function museFixture({ assistant, preview = true, agenda = [{ time: '10:00', client: 'Familia Prueba', address: 'Calle 1' }] }) {
  const html = new Element('html'), body = new Element('body'), feed = new Element('section'); html.append(body); body.append(feed);
  const lists = { '[data-muse-feed]': [feed] };
  const document = { hidden: false, documentElement: html, body, createElement: tag => new Element(tag), createElementNS: (ns, tag) => new Element(tag),
    querySelector: selector => (lists[selector] || [])[0] || null, querySelectorAll: selector => lists[selector] || [], addEventListener() {} };
  const window = { location: { search: '', href: 'https://tec.invalid/coach/app/' }, history: { replaceState() {} },
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} }, localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    setTimeout: () => 1, clearTimeout() {}, addEventListener() {}, confirm: () => true, setInterval: () => 1, clearInterval() {} };
  const context = { window, document, URL, URLSearchParams, Intl };
  vm.createContext(context);
  vm.runInContext(deskSource, context);
  vm.runInContext(museSource, context);
  window.TecCoachMuse.prepare();
  const asked = [], urls = [];
  window.TecCoachMuse.init({ me: { user: { id: 'acct-1', name: 'Ana Prueba' }, previewPilot: preview }, ask: text => asked.push(text), openChat() {}, addMessage: () => [], setWorkspace() {}, call: null,
    request: async url => {
      urls.push(url);
      if (url === '/api/coach/conexiones/resumen') throw Object.assign(new Error('sin red'), { status: 503 });
      if (url === '/api/coach/escritorio/hoy') return { idea: null, goals: [goal()], can: { assistant, proactive: false } };
      if (url.startsWith('/api/coach/mi-dia')) return { citas: { agenda } };
      return {};
    } });
  const buttons = () => feed.all().filter(node => node.tagName === 'BUTTON');
  return { feed, html, body, asked, buttons, urls, desk: window.TecCoachDesk };
}

test('en «Tu día» salen tus metas, y «Antes de salir» aparece en la cita solo si tienes el asistente', async () => {
  const f = museFixture({ assistant: true });
  await settle(); await settle();
  assert.match(f.feed.textContent, /Tu meta/);
  assert.match(f.feed.textContent, /Llevas 5 de 20 demos/);
  const leave = f.buttons().find(node => node.textContent === 'Antes de salir');
  assert.ok(leave);
  leave.click();
  assert.match(f.asked[0], /^Antes de salir a mi cita de hoy con Familia Prueba/);
  assert.ok(deskRequest(f.asked[0]), 'el servidor manda esa frase al asistente con herramientas');
  // «Más» trae el escritorio.
  f.html.all().find(node => node.dataset.museNav === 'mas').click();
  const more = f.body.children.find(node => node.classList.contains('muse-more'));
  const labels = more.all().filter(node => /muse-more-item/.test(node.className)).map(node => node.textContent);
  for (const label of ['Lo que hizo tu Coach', 'Lo que aprobaste', 'Avisos de tu Coach', 'Mis metas', 'Mis materiales']) assert.ok(labels.includes(label), label);

  const off = museFixture({ assistant: false });
  await settle(); await settle();
  assert.match(off.feed.textContent, /Cita a las 10:00/);
  assert.equal(off.buttons().some(node => node.textContent === 'Antes de salir'), false);
});

test('sin citas pero con una meta a la vista, «Tu día» no dice «Todo al día»', async () => {
  const f = museFixture({ assistant: false, agenda: [] });
  await settle(); await settle();
  assert.match(f.feed.textContent, /Tu meta/);
  assert.doesNotMatch(f.feed.textContent, /Todo al día/);
});

test('vista previa: una cuenta que no la tiene no ve el escritorio, ni lo pide al servidor', async () => {
  const f = museFixture({ assistant: true, preview: false });
  await settle(); await settle();
  assert.match(f.feed.textContent, /Cita a las 10:00/, '«Tu día» sigue igual');
  assert.doesNotMatch(f.feed.textContent, /Tu meta|Una idea de tu Coach/);
  assert.equal(f.buttons().some(node => node.textContent === 'Antes de salir'), false);
  assert.equal(f.urls.some(url => url.startsWith('/api/coach/escritorio')), false);
  f.html.all().find(node => node.dataset.museNav === 'mas').click();
  const more = f.body.children.find(node => node.classList.contains('muse-more'));
  const labels = more.all().filter(node => /muse-more-item/.test(node.className)).map(node => node.textContent);
  for (const label of ['Lo que hizo tu Coach', 'Lo que aprobaste', 'Avisos de tu Coach', 'Mis metas', 'Mis materiales']) assert.ok(!labels.includes(label), label);
  assert.equal(f.desk.ready, false);
  assert.equal(f.desk.open('materiales'), false);
  const app = read('public/coach/app.js');
  assert.match(app, /action\?\.type === "deskOpen" && globalThis\.window\?\.TecCoachDesk\?\.ready &&/);
  assert.match(app, /const coachStopButtons = me\.previewPilot \? /);
});

test('el chat pinta el botón «Abrir» de lo que el Coach guardó, y la app carga el escritorio antes que «Tu día»', () => {
  const app = read('public/coach/app.js');
  const branch = app.slice(app.indexOf('action?.type === "deskOpen"'), app.indexOf('action?.type === "connections" && globalThis.window?.TecCoachMuse?.enabled'));
  assert.match(branch, /\["avisos", "metas", "materiales", "material"\]\.includes\(action\.view\)/);
  assert.match(branch, /\^\[a-f0-9\]\{10\}\$/, 'un material solo se abre con un identificador válido');
  assert.match(branch, /TecCoachDesk\.open\(action\.view, action\.id\)/);
  const page = read('private/coach-app.html');
  const desk = page.indexOf('/coach/coach-desk.js?v='), muse = page.indexOf('/coach/coach-muse.js?v=');
  assert.ok(desk > 0 && desk < muse);
  const version = /coach-desk\.js\?v=([\w-]+)/.exec(page)[1];
  assert.ok(read('public/coach/sw.js').includes('/coach/coach-desk.js?v=' + version), 'la copia sin conexión trae el archivo nuevo');
  const css = read('public/coach/coach-muse.css');
  for (const rule of ['.muse-desk{', '.muse-desk-clock{', '.muse-desk-entry{', '.muse-desk-switch{']) assert.ok(css.includes(rule), rule);
});
