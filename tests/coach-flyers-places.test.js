// Flyers, publicaciones y lugares de Google Maps (piloto COACH_MARKETING_EMAILS).
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createFlyers, flyerPrompt, marketingPilot, FLYER_PATH } from '../src/coach-flyers.js';
import { createPlaceSearch, placeDirections } from '../src/coach-places-google.js';
import { createRouteAllowance } from '../src/coach-route-allowance.js';
import { createAgentTools, agentTools } from '../src/coach-agent-tools.js';

const NOW = Date.parse('2026-12-06T18:00:00Z');
const tick = () => new Promise(resolve => setImmediate(resolve));

function memoryStore() {
  const docs = new Map();
  const match = (doc, filter) => Object.entries(filter).every(([key, value]) => value?.$gte ? doc[key] >= value.$gte : doc[key] === value);
  return {
    docs,
    async create(doc) { docs.set(doc._id, structuredClone(doc)); },
    async countDocuments(filter) { return [...docs.values()].filter(doc => match(doc, filter)).length; },
    async updateOne(filter, update) { const doc = docs.get(filter._id); if (doc) Object.assign(doc, update.$set); return { acknowledged: true }; },
    findOne(filter) { return { lean: async () => { const doc = [...docs.values()].find(item => match(item, filter)); return doc ? structuredClone(doc) : null; } }; }
  };
}
const jpeg = Buffer.alloc(4000, 7).toString('base64');

test('el flyer se crea aparte: la foto sin letras de la IA se guarda y solo su dueño la ve', async () => {
  const store = memoryStore(), calls = [];
  const flyers = createFlyers({ apiKey: 'k', store, now: () => NOW, log: () => {},
    fetcher: async (url, options) => { calls.push({ url, body: JSON.parse(options.body) }); return { ok: true, status: 200, json: async () => ({ data: [{ b64_json: jpeg }] }) }; } });
  const made = await flyers.create({ owner: 'u1', kind: 'exhibidor', scene: 'a fair booth', caption: 'Te esperamos #cocina\u0007',
    fields: { titulo: '¡Ven a cocinar sano!', fecha: 'Sábado 10 am', lugar: 'Blue Island, IL', detalles: '', contacto: '', vendedor: 'Agustín' } });
  assert.match(made.id, /^[a-f0-9]{24}$/);
  await tick(); await tick();
  assert.equal(calls[0].url, 'https://api.openai.com/v1/images/generations');
  assert.equal(calls[0].body.size, '1024x1536');
  assert.equal(calls[0].body.model, 'gpt-image-2', 'gpt-image-1 ya no existe');
  assert.match(calls[0].body.prompt, /a fair booth/);
  assert.match(calls[0].body.prompt, /no text, letters, numbers/);
  assert.doesNotMatch(calls[0].body.prompt, /Agustín|Blue Island/, 'los datos del flyer no van a la IA de imágenes');
  assert.deepEqual(await flyers.read('u1', made.id), { status: 'ready', kind: 'exhibidor', caption: 'Te esperamos #cocina',
    fields: { titulo: '¡Ven a cocinar sano!', fecha: 'Sábado 10 am', lugar: 'Blue Island, IL', detalles: '', contacto: '', vendedor: 'Agustín' } });
  assert.equal(await flyers.read('otro', made.id), null);
  assert.equal(await flyers.image('otro', made.id), null);
  assert.equal((await flyers.image('u1', made.id)).image.length, 4000);
  assert.equal(await flyers.read('u1', '../x'), null);
});

test('si la IA falla o el servidor se reinició, la tarjeta no se queda esperando; y hay un máximo al día', async () => {
  const store = memoryStore(); let time = NOW;
  const failing = createFlyers({ apiKey: 'k', store, now: () => time, log: () => {}, dailyLimit: 2,
    fetcher: async () => ({ ok: false, status: 400, json: async () => ({ error: { code: 'moderation_blocked', message: 'texto privado' } }) }) });
  const first = await failing.create({ owner: 'u1', kind: 'demo', fields: { titulo: 'Hola' } });
  await tick(); await tick();
  assert.equal((await failing.read('u1', first.id)).status, 'failed');
  const stuck = createFlyers({ apiKey: 'k', store, now: () => time, log: () => {}, dailyLimit: 2, fetcher: () => new Promise(() => {}) });
  const second = await stuck.create({ owner: 'u1', kind: 'nada', fields: { titulo: 'Hola' } });
  assert.equal((await stuck.read('u1', second.id)).kind, 'demo');
  assert.equal((await stuck.read('u1', second.id)).status, 'pending');
  time += 5 * 60 * 1000;
  assert.equal((await stuck.read('u1', second.id)).status, 'failed');
  assert.deepEqual(await stuck.create({ owner: 'u1', kind: 'demo', fields: { titulo: 'Otra' } }), { limit: true });
  assert.deepEqual(await createFlyers({ apiKey: '', store }).create({ owner: 'u1', fields: {} }), { unavailable: true });
});

test('las rutas del flyer piden la sesión del dueño y el piloto de marketing', async () => {
  const routes = new Map();
  const flyers = createFlyers({ apiKey: 'k', store: memoryStore(), now: () => NOW, log: () => {},
    fetcher: async () => ({ ok: true, status: 200, json: async () => ({ data: [{ b64_json: jpeg }] }) }) });
  const own = handler => (req, res) => handler(req, res, { id: req.owner, email: req.email });
  flyers.register({ get: (path, handler) => routes.set(path, handler) }, own, email => email === 'a@example.invalid');
  const { id } = await flyers.create({ owner: 'u1', kind: 'demo', fields: { titulo: 'Hola' } });
  await tick(); await tick();
  const call = async (path, req) => { const res = { code: 200, status(n) { this.code = n; return this; }, json(v) { this.body = v; }, sendStatus(n) { this.code = n; },
    type(t) { this.mime = t; return this; }, send(v) { this.body = v; } }; await routes.get(path)({ params: { flyer: id }, ...req }, res); return res; };
  assert.equal((await call(FLYER_PATH + ':flyer', { owner: 'u1', email: 'a@example.invalid' })).body.status, 'ready');
  assert.equal((await call(FLYER_PATH + ':flyer', { owner: 'u1', email: 'b@example.invalid' })).code, 403);
  assert.equal((await call(FLYER_PATH + ':flyer', { owner: 'u2', email: 'a@example.invalid' })).code, 404);
  const image = await call(FLYER_PATH + ':flyer/imagen', { owner: 'u1', email: 'a@example.invalid' });
  assert.equal(image.mime, 'image/jpeg');
  assert.deepEqual(marketingPilot({ COACH_MARKETING_EMAILS: ' A@example.invalid, ' }), ['a@example.invalid']);
  assert.match(flyerPrompt('reclutamiento', ''), /young professional team/);
});

test('Google Maps: el cupo gratis puede seguir el mes solo, y cada servicio cuenta aparte', async () => {
  const counters = new Map();
  const store = { async updateOne(filter, update) {
    const count = counters.get(filter._id) || 0;
    if (count >= filter.requests.$lt) { const error = new Error('dup'); error.code = 11000; throw error; }
    counters.set(filter._id, count + update.$inc.requests); return { acknowledged: true, modifiedCount: count ? 1 : 0, upsertedCount: count ? 0 : 1 };
  } };
  const routes = createRouteAllowance({ mapsFreeMonth: 'auto', mapsFreeRequests: '1' }, { store, now: () => NOW });
  const places = createRouteAllowance({ mapsFreeMonth: 'auto', mapsFreeRequests: '1' }, { store, now: () => NOW, sku: 'places-text-pro' });
  assert.equal(routes.configured(), true);
  assert.equal(await routes.reserve(), true);
  assert.equal(await routes.reserve(), false);
  assert.equal(await places.reserve(), true);
  assert.deepEqual([...counters.keys()], ['compute-routes-pro:2026-12', 'places-text-pro:2026-12']);
  assert.equal(createRouteAllowance({ mapsFreeMonth: '2026-11', mapsFreeRequests: '5' }, { store, now: () => NOW }).configured(), false);
});

test('buscar lugares manda solo qué y dónde, y devuelve nombre, dirección y tipo de negocios abiertos', async () => {
  let sent;
  const search = createPlaceSearch({ mapsRoutesKey: 'key' }, { allowance: { configured: () => true, reserve: async () => true },
    fetcher: async (url, options) => { sent = { url, options }; return { ok: true, json: async () => ({ places: [
      { displayName: { text: 'Swap-O-Rama' }, formattedAddress: '4600 W Lake St, Melrose Park, IL', primaryTypeDisplayName: { text: 'Mercado' }, businessStatus: 'OPERATIONAL' },
      { displayName: { text: 'Cerrado' }, formattedAddress: '1 Main St', businessStatus: 'CLOSED_PERMANENTLY' },
      { displayName: { text: 'Sin dirección' } }] }) }; } });
  assert.equal(search.enabled, true);
  const found = await search.search('mercado de pulgas', 'Melrose Park, IL');
  assert.deepEqual(found, [{ name: 'Swap-O-Rama', address: '4600 W Lake St, Melrose Park, IL', kind: 'Mercado' }]);
  assert.equal(sent.url, 'https://places.googleapis.com/v1/places:searchText');
  assert.deepEqual(JSON.parse(sent.options.body), { textQuery: 'mercado de pulgas en Melrose Park, IL', languageCode: 'es', regionCode: 'US', pageSize: 8 });
  assert.doesNotMatch(sent.options.headers['X-Goog-FieldMask'], /rating|Hours|phone/i);
  await assert.rejects(createPlaceSearch({ mapsRoutesKey: '' }).search('x', ''), error => error.freeAllowance);
  // El botón «Cómo llegar» usa el formato que el chat ya acepta.
  const url = new URL(placeDirections('Swap-O-Rama', '4600 W Lake St'));
  assert.equal(url.origin + url.pathname, 'https://www.google.com/maps/dir/');
  assert.equal(url.searchParams.get('api'), '1');
});

test('las herramientas del Coach: solo el piloto de marketing busca lugares y hace flyers', async () => {
  assert.ok(agentTools.some(tool => tool.name === 'crear_flyer' && tool.source === 'flyer'));
  assert.ok(agentTools.some(tool => tool.name === 'buscar_lugares' && tool.source === 'places'));
  const created = [];
  const flyers = { ready: true, create: async args => { created.push(args); return { id: 'a'.repeat(24) }; } };
  const places = { enabled: true, search: async () => [{ name: 'Iglesia San Juan', address: '1 Main St, Cicero, IL', kind: 'Iglesia' }] };
  const bind = createAgentTools({ config: { marketingPilot: ['a@example.invalid'] }, flyers, places });
  const actor = email => ({ owner: 'u1', email, name: 'Agustín', zone: 'America/Chicago', current: async () => true, now: () => NOW });
  const turn = {};
  const run = bind(actor('A@example.invalid'), {}, turn);
  const flyer = await run('crear_flyer', { tipo: 'exhibidor', titulo: '¡Ven!', fecha: '', lugar: '', detalles: '', contacto: '', escena: '', publicacion: 'Hola' });
  assert.equal(flyer.estado, 'preparado');
  assert.equal(created[0].fields.vendedor, 'Agustín');
  assert.deepEqual(turn.flyers, [{ id: 'a'.repeat(24) }]);
  assert.equal((await run('crear_flyer', { tipo: 'demo', titulo: 'Otro' })).estado, 'peticion_invalida', 'uno por respuesta');
  const found = await run('buscar_lugares', { busqueda: 'iglesia', cerca: 'Cicero, IL' });
  assert.equal(found.lugares[0].nombre, 'Iglesia San Juan');
  assert.equal(turn.places.length, 1);
  const other = bind(actor('b@example.invalid'), {}, {});
  assert.equal((await other('crear_flyer', { tipo: 'demo', titulo: 'x' })).estado, 'no_disponible');
  assert.equal((await other('buscar_lugares', { busqueda: 'x', cerca: '' })).estado, 'no_disponible');
});

test('la tarjeta del flyer se carga en la app y no usa emojis ni logos de otras marcas', () => {
  const html = fs.readFileSync(new URL('../private/coach-app.html', import.meta.url), 'utf8');
  const card = fs.readFileSync(new URL('../public/coach/coach-flyer.js', import.meta.url), 'utf8');
  assert.ok(html.indexOf('coach-flyer.js') < html.indexOf('/coach/app.js'));
  assert.match(card, /Distribuidor independiente/);
  assert.doesNotMatch(card, /Royal Prestige|\p{Extended_Pictographic}/u);
});

test('Zapier: solo un servidor de Zapier por https, solo para las cuentas listadas, y su clave no sale en el texto', async () => {
  const { zapierConfig, zapierAllowed, zapierTool } = await import('../src/coach-zapier.js');
  const config = zapierConfig({ COACH_ZAPIER_MCP_URL: 'https://mcp.zapier.com/api/mcp/s/secreto/mcp', COACH_ZAPIER_MCP_TOKEN: 'tok', COACH_ZAPIER_EMAILS: 'A@example.invalid' });
  assert.equal(zapierAllowed(config, 'a@example.invalid'), true);
  assert.equal(zapierAllowed(config, 'b@example.invalid'), false);
  assert.deepEqual(zapierTool(config), { type: 'mcp', server_label: 'zapier', server_description: 'Acciones de Zapier que el vendedor activó en su cuenta.',
    server_url: 'https://mcp.zapier.com/api/mcp/s/secreto/mcp', require_approval: 'never', headers: { Authorization: 'Bearer tok' } });
  for (const url of ['http://mcp.zapier.com/x', 'https://zapier.com.evil.test/x', 'https://user:pw@mcp.zapier.com/x', 'no es url'])
    assert.equal(zapierConfig({ COACH_ZAPIER_MCP_URL: url, COACH_ZAPIER_EMAILS: 'a@example.invalid' }).url, '', url);
  assert.equal('headers' in zapierTool(zapierConfig({ COACH_ZAPIER_MCP_URL: 'https://mcp.zapier.com/x' })), false);
});

test('el ciclo anota cada acción de Zapier como hecha o fallida', async () => {
  const { runAgentLoop } = await import('../src/coach-agent-loop.js');
  const fetchImpl = async () => ({ ok: true, json: async () => ({ status: 'completed', output: [
    { type: 'mcp_list_tools', server_label: 'zapier', tools: [] },
    { type: 'mcp_call', server_label: 'zapier', name: 'slack_send', arguments: '{}', output: 'ok' },
    { type: 'mcp_call', server_label: 'zapier', name: 'gmail_send', arguments: '{}', error: 'sin permiso' },
    { type: 'message', content: [{ type: 'output_text', text: 'Hecho.' }] }] }) });
  const result = await runAgentLoop({ apiKey: 'k', fetchImpl, input: [], instructions: '', tools: [], execute: async () => ({}), hosted: [{ type: 'mcp' }] });
  assert.equal(result.text, 'Hecho.');
  assert.deepEqual(result.trace.map(step => [step.name, step.estado]), [['zapier', 'ok'], ['zapier', 'fallo']]);
});

test('la imagen guardada sale con su tamaño real aunque la memoria de fondo sea más grande', async () => {
  const pooled = Buffer.from(Buffer.alloc(4000, 7).toString('base64'), 'base64');
  const big = new Uint8Array(65536); big.set(pooled, 100);
  const views = [pooled, big.subarray(100, 4100), { _bsontype: 'Binary', buffer: big.subarray(100, 4100), position: 4000 }];
  for (const image of views) {
    const flyers = createFlyers({ apiKey: 'k', store: { findOne: () => ({ lean: async () => ({ image, mime: 'image/jpeg' }) }) } });
    const found = await flyers.image('u1', 'c'.repeat(24));
    assert.equal(found.image.length, 4000);
    assert.equal(found.image[0], 7);
  }
});

test('a Google Maps solo va la dirección, sin las notas de la hoja, y sus fallas quedan en el registro sin direcciones', async () => {
  const { routableAddress, createTrafficRoutes } = await import('../src/coach-route-google.js');
  assert.equal(routableAddress('5036 S Damen Ave, Chicago, IL 60609 / 1er piso.'), '5036 S Damen Ave, Chicago, IL 60609');
  assert.equal(routableAddress('5039 S Rockwell St, Chicago, IL 60632 / casa'), '5039 S Rockwell St, Chicago, IL 60632');
  assert.equal(routableAddress('Blue Island, IL'), 'Blue Island, IL');
  assert.equal(routableAddress('123 Main St # casa azul'), '123 Main St');
  assert.equal(routableAddress('123 Main St #4, Chicago'), '123 Main St #4, Chicago');
  const logs = [], sent = [];
  const allowance = { configured: () => true, reserve: async () => true };
  const failing = createTrafficRoutes({ mapsRoutesKey: 'k' }, { allowance, now: () => NOW, log: (...args) => logs.push(args),
    fetcher: async (url, options) => { sent.push(JSON.parse(options.body)); return { ok: false, status: 403, json: async () => ({ error: { status: 'PERMISSION_DENIED', details: [{ reason: 'API_KEY_SERVICE_BLOCKED' }] } }) }; } });
  await assert.rejects(failing.minutes('Blue Island, IL', '5036 S Damen Ave, Chicago, IL 60609 / 1er piso.', NOW));
  assert.equal(sent[0].destination.address, '5036 S Damen Ave, Chicago, IL 60609');
  assert.deepEqual(logs[0], ['[maps] Google no calculó el trayecto:', 403, 'PERMISSION_DENIED', 'API_KEY_SERVICE_BLOCKED']);
  assert.doesNotMatch(JSON.stringify(logs), /Damen|Blue Island/);
});

test('la ubicación del teléfono: se valida, se redondea, va a Google como coordenadas y los lugares se buscan cerca', async () => {
  const { coachLocation, meansHere } = await import('../src/coach-location.js');
  assert.equal(coachLocation({ coachLocation: { lat: 41.65731, lon: -87.68012, accuracy: 25 } }), '41.657,-87.680');
  for (const bad of [{}, { lat: 0, lon: 0 }, { lat: 'x', lon: 1 }, { lat: 95, lon: 1 }, { lat: 41.6, lon: -87.6, accuracy: 5000 }])
    assert.equal(coachLocation({ coachLocation: bad }), '', JSON.stringify(bad));
  assert.equal(coachLocation({}), '');
  for (const phrase of ['', 'mi ubicación', 'Aquí', 'donde estoy', 'Mi ubicación actual.']) assert.equal(meansHere(phrase), true, phrase);
  assert.equal(meansHere('Blue Island, IL'), false);
  const { createTrafficRoutes } = await import('../src/coach-route-google.js');
  const sent = [];
  const routes = createTrafficRoutes({ mapsRoutesKey: 'k' }, { allowance: { configured: () => true, reserve: async () => true }, now: () => NOW,
    fetcher: async (url, options) => { sent.push(JSON.parse(options.body)); return { ok: true, json: async () => ({ routes: [{ duration: '600s' }] }) }; } });
  assert.equal(await routes.minutes('41.657,-87.680', '5036 S Damen Ave, Chicago, IL', NOW), 10);
  assert.deepEqual(sent[0].origin, { location: { latLng: { latitude: 41.657, longitude: -87.68 } } });
  let body;
  const search = createPlaceSearch({ mapsRoutesKey: 'k' }, { allowance: { configured: () => true, reserve: async () => true },
    fetcher: async (url, options) => { body = JSON.parse(options.body); return { ok: true, json: async () => ({ places: [] }) }; } });
  await search.search('mercado de pulgas', '', '41.657,-87.680');
  assert.deepEqual(body.locationBias, { circle: { center: { latitude: 41.657, longitude: -87.68 }, radius: 20000 } });
  await search.search('mercado de pulgas', 'Cicero, IL', '41.657,-87.680');
  assert.equal(body.locationBias, undefined, 'si dijo dónde, se busca ahí');
});

test('la app manda la ubicación solo en mensajes de trayectos o de cosas cercanas, y solo con el piloto', () => {
  const app = fs.readFileSync(new URL('../public/coach/app.js', import.meta.url), 'utf8');
  assert.match(app, /if \(me\.locationPilot\) \{\n\s+const here = await coachPhoneLocation\(text\);/);
  const words = new RegExp(/const COACH_LOCATION_WORDS = (\/.*\/);/.exec(app)[1].slice(1, -1));
  const fold = text => text.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
  for (const text of ['Dame los dos clientes más cercanos a mí', '¿A qué hora salgo para la demo?', 'Búscame mercados de pulgas cerca']) assert.ok(words.test(fold(text)), text);
  for (const text of ['¿Cuánto cuesta la olla de 5 cuartos?', 'Hazme un flyer para el sábado']) assert.ok(!words.test(fold(text)), text);
});
