// Arranque más ligero: Marketing se carga al abrirlo, «Mi día» y «Tu día» comparten su lectura, el CRM no se pide dos
// veces y el teléfono no vuelve a descargar los archivos con versión en cada arranque.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const read = path => fs.readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const app = read('public/coach/app.js');
const extract = name => { const start = app.indexOf('function ' + name + '('); assert.ok(start >= 0, name); const re = /\n(?:async )?function \w+\(/g; re.lastIndex = start + 10; return app.slice(start, re.exec(app)?.index || app.length); };

test('«Mi día» y «Tu día» comparten la lectura que va en camino, cada uno con su copia, y un cambio la olvida', async () => {
  const context = vm.createContext({ JSON, Set, Date });
  vm.runInContext(extract('shareCoachGet'), context);
  const calls = [];
  let release;
  const request = (url, options = {}) => { calls.push([url, options.method || 'GET']); return options.method ? Promise.resolve({ ok: true }) : new Promise(resolve => { release = () => resolve({ citas: { agenda: [1] } }); }); };
  const shared = context.shareCoachGet(request);
  const myDay = shared('mi-actividad'), tuDia = shared('tu-dia');
  const url = '/api/coach/mi-dia?accountId=a&zone=America%2FChicago', headers = { 'X-TEC-Account-ID': 'a' };
  const first = myDay(url, { headers }), second = tuDia(url, { headers });
  release();
  const [a, b] = await Promise.all([first, second]);
  assert.equal(calls.length, 1, 'una sola lectura al abrir');
  assert.deepEqual(a, b);
  a.citas.agenda.push(2);
  assert.equal(b.citas.agenda.length, 1, 'cada quien recibe su propia copia');
  // La misma parte no reusa su propia lectura: sus recargas piden datos nuevos.
  const again = myDay(url, { headers }); release(); await again;
  assert.equal(calls.length, 2);
  // Un cambio (POST) olvida la lectura guardada.
  await myDay('/api/coach/mi-dia/meta', { method: 'POST', body: { leads: 5 } });
  const after = tuDia(url, { headers }); release(); await after;
  assert.equal(calls.filter(([, method]) => method === 'GET').length, 3);
});

test('Marketing pide sus datos la primera vez que se abre y no al arrancar', () => {
  const marketing = extract('initCoachMarketingWorkspace');
  const tail = marketing.slice(marketing.lastIndexOf('renderAll();'));
  assert.match(tail, /window\.addEventListener\("coach:workspace-change", event => \{ if \(event\.detail\?\.workspace === "marketing"\) loadMarketingOnce\(\); \}\);/);
  assert.match(tail, /if \(document\.querySelector\('\[data-coach-workspace-tab="marketing"\]\.is-active'\)\) loadMarketingOnce\(\);/);
  assert.doesNotMatch(tail, /\n  loadWorkspace\(\)\.catch/);
});

test('el aviso de la cola sin conexión no vuelve a pedir el CRM si no subió nada y el CRM ya se está cargando', () => {
  assert.match(app, /new CustomEvent\("coach-crm-refresh-request", \{ detail: \{ synced \} \}\)/);
  const crm = extract('initCoachCrmWorkspace');
  assert.match(crm, /if \(event\.detail\?\.synced === 0 && \(workspaceLoading \|\| Date\.now\(\) - workspaceLoadedAt < 5000\)\) return;/);
});

test('los archivos con versión salen del caché sin descargarse otra vez; los demás se siguen actualizando', async () => {
  const worker = read('public/coach/sw.js');
  const fetched = [];
  const cached = { body: 'guardado' };
  const context = vm.createContext({ self: { addEventListener() {} }, URL,
    caches: { open: async () => ({ match: async () => cached, put: async () => {} }), match: async () => null },
    fetch: async url => { fetched.push(url); return { ok: true, redirected: false, clone() { return this; } }; } });
  vm.runInContext(worker, context);
  assert.equal(await vm.runInContext('cacheFirst("/coach/app.js?v=20261206-nativa3", TEC_CACHE_VERSION)', context), cached);
  assert.deepEqual(fetched, []);
  assert.equal(await vm.runInContext('cacheFirst("/coach/vendor/leaflet/leaflet.js", TEC_CACHE_VERSION)', context), cached);
  assert.deepEqual(fetched, ['/coach/vendor/leaflet/leaflet.js']);
  // Las páginas públicas usan la misma versión de app.js y styles.css que la app: una sola copia en el teléfono.
  const assets = JSON.parse(/const TEC_CORE_ASSETS = (\[[\s\S]*?\]);/.exec(worker)[1]);
  assert.equal(assets.filter(url => url.startsWith('/coach/app.js')).length, 1);
  assert.equal(assets.filter(url => url.startsWith('/coach/styles.css')).length, 1);
  const version = file => /\/coach\/app\.js\?v=([^"]+)"/.exec(read(file))?.[1];
  for (const page of ['public/coach/index.html', 'public/coach/login/index.html', 'public/coach/planes/index.html', 'public/coach/success/index.html', 'public/coach/cancel/index.html']) {
    assert.equal(version(page), version('private/coach-app.html'), page);
  }
});
