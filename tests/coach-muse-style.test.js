// Coach con pocos botones (piloto): letreros de lo que hace el Coach, tarjetas «Conectar» que regresan al chat,
// «Tu día» como primera pantalla y la barra de abajo.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { runAgentLoop } from '../src/coach-agent-loop.js';
import { workingStatus, missingConnections, connectRequest, connectReply } from '../src/coach-agent-seller.js';
import { CHAT_CONNECT_COOKIE, chatConnectRequest, chatConnectReturn, museStyleAllowed, sendChatConnectPage } from '../src/coach-chat-connect.js';

const read = path => fs.readFileSync(new URL('../' + path, import.meta.url), 'utf8');

test('el piloto es solo para las cuentas listadas', () => {
  const env = { COACH_MUSE_STYLE_EMAILS: ' A@example.invalid ,b@example.invalid' };
  assert.equal(museStyleAllowed(env, 'a@example.invalid'), true);
  assert.equal(museStyleAllowed(env, 'B@EXAMPLE.INVALID'), true);
  assert.equal(museStyleAllowed(env, 'c@example.invalid'), false);
  assert.equal(museStyleAllowed({}, 'a@example.invalid'), false);
});

test('cada herramienta tiene su letrero en español y nunca lleva datos personales', () => {
  assert.equal(workingStatus(['consultar_agenda']), 'Revisando tu calendario…');
  assert.equal(workingStatus(['buscar_referidos', 'consultar_agenda']), 'Buscando en tu hoja del 4 en 14 y revisando tu calendario…');
  assert.equal(workingStatus(['leer_bandeja', 'leer_hilo', 'consultar_agenda']), 'Leyendo tu correo y leyendo el correo…');
  assert.equal(workingStatus(['desconocida']), '');
  assert.equal(workingStatus([]), '');
});

test('el ciclo avisa qué herramientas va a usar antes de usarlas, y un aviso que falla no detiene el turno', async () => {
  const replies = [
    { status: 'completed', output: [{ type: 'function_call', name: 'consultar_agenda', call_id: 'c1', arguments: '{"desde":"2026-12-05","hasta":"2026-12-05"}' }] },
    { status: 'completed', output: [{ type: 'message', content: [{ type: 'output_text', text: 'Mañana estás libre.' }] }] }
  ];
  const fetchImpl = async () => ({ ok: true, json: async () => replies.shift() });
  const seen = [];
  const tools = [{ name: 'consultar_agenda', description: 'x', parameters: { type: 'object', properties: { desde: { type: 'string' }, hasta: { type: 'string' } }, required: ['desde', 'hasta'], additionalProperties: false } }];
  const result = await runAgentLoop({ apiKey: 'k', fetchImpl, input: [], instructions: '', tools,
    execute: async () => { seen.push('ran'); return { estado: 'ok' }; },
    onTools: names => { seen.push(names.join(',')); throw new Error('el aviso falló'); } });
  assert.equal(result.text, 'Mañana estás libre.');
  assert.deepEqual(seen, ['consultar_agenda', 'ran']);
});

test('la conexión que falta sale de la herramienta que no pudo leer', () => {
  assert.deepEqual(missingConnections([{ name: 'leer_bandeja', estado: 'sin_conexion' }, { name: 'consultar_agenda', estado: 'ok' }]), { services: ['gmail'], reconnect: false });
  assert.deepEqual(missingConnections([{ name: 'buscar_contactos', estado: 'renovar_permiso' }]), { services: ['contacts'], reconnect: true });
  assert.deepEqual(missingConnections([]), { services: [], reconnect: false });
});

test('pedir conectar una cuenta saca la tarjeta en el chat, también con «mándamelo aquí»', () => {
  assert.deepEqual(connectRequest('¿Qué debo hacer para conectar Google Sheets?'), { services: ['sheets'], reconnect: false });
  assert.deepEqual(connectRequest('Mándamelo aquí', 'Cómo reconecto mi hoja de google sheets'), { services: ['sheets'], reconnect: true });
  assert.deepEqual(connectRequest('renueva el permiso del calendario'), { services: ['calendar'], reconnect: true });
  assert.deepEqual(connectRequest('conecta mi calendario y mi correo'), { services: ['calendar', 'gmail'], reconnect: false });
  assert.deepEqual(connectRequest('¿Cómo conecto mi WhatsApp?'), { services: ['whatsapp'], reconnect: false });
  // No es pedir conexión: preguntar el estado, mandar el enlace de la hoja o consejos de venta.
  assert.equal(connectRequest('¿Está conectada mi hoja?'), null);
  assert.equal(connectRequest('Mándame el enlace de la hoja'), null);
  assert.equal(connectRequest('¿Cómo conecto con el cliente por correo?'), null);
  assert.equal(connectRequest('Mándamelo aquí', '¿Qué citas tengo mañana?'), null);
  assert.equal(connectRequest('Mándamelo aquí por favor, con todos los detalles de la cita de mañana y la dirección', 'conecta mi hoja'), null);
  // La lista completa: «¿qué puedo conectar?», «¿qué tengo conectado?», «conecta mis cuentas».
  for (const ask of ['¿Qué puedo conectar?', 'Qué tengo conectado', '¿Qué conexiones hay disponibles?', 'muéstrame mis conexiones', 'conecta mis cuentas'])
    assert.deepEqual(connectRequest(ask), { overview: true, services: [], reconnect: false }, ask);
  assert.match(connectReply({ overview: true }), /^Estas son las cuentas que puedes conectar/);
  assert.match(connectReply({ services: ['sheets'], reconnect: true }), /^Aquí lo tienes para volver a conectar tu hoja de Google\. .*Hoja TEC/);
  assert.match(connectReply({ services: ['calendar', 'gmail'], reconnect: false }), /conectar tu calendario de Google y tu correo de Gmail\./);
});

test('conectar desde el chat solo abre servicios válidos y disponibles para la cuenta', () => {
  const all = { gmail: true, calendar: true, sheets: true, contacts: true };
  assert.equal(chatConnectRequest({ conectar: 'calendar', desde: 'chat' }, all), 'calendar');
  assert.equal(chatConnectRequest({ conectar: 'calendar' }, all), '');
  assert.equal(chatConnectRequest({ conectar: 'calendar', desde: 'chat' }, { ...all, calendar: false }), '');
  assert.equal(chatConnectRequest({ conectar: 'toString', desde: 'chat' }, all), '');
  assert.equal(chatConnectRequest({ conectar: ['gmail'], desde: 'chat' }, all), '');
});

test('la página de conexión envía sola el formulario a Google con su protección y marca el regreso al chat', async () => {
  const app = express();
  app.get('/x', (req, res) => sendChatConnectPage(res, { service: 'calendar', csrf: 'abc"<' }));
  const server = app.listen(0);
  try {
    await new Promise(resolve => server.once('listening', resolve));
    const response = await fetch(`http://127.0.0.1:${server.address().port}/x`);
    const html = await response.text();
    assert.match(html, /action="\/api\/coach\/conexiones\/calendar\/start"/);
    assert.match(html, /name="csrf" value="abc&quot;&lt;"/);
    assert.match(html, /name="availability" value="yes"/);
    const policy = response.headers.get('content-security-policy');
    const nonce = /script-src 'nonce-([^']+)'/.exec(policy)[1];
    assert.match(html, new RegExp(`<script nonce="${nonce.replace(/[+/=]/g, '\\$&')}">document\\.forms\\[0\\]\\.submit\\(\\);</script>`));
    assert.match(policy, /form-action 'self' https:\/\/accounts\.google\.com/);
    assert.match(response.headers.get('set-cookie'), new RegExp(`^${CHAT_CONNECT_COOKIE}=1; Path=/; Max-Age=900; HttpOnly; Secure; SameSite=Lax`));
  } finally { server.close(); }
});

test('al terminar se regresa al chat solo si empezó desde el chat y el resultado es final', () => {
  const response = cookie => { const headers = []; return { headers, req: { headers: { cookie } }, append: (name, value) => headers.push([name, value]) }; };
  const fromChat = response(`otra=1; ${CHAT_CONNECT_COOKIE}=1`);
  assert.equal(chatConnectReturn(fromChat, 'calendarConnected'), '/coach/app/?conexion=calendarConnected');
  assert.match(fromChat.headers[0][1], /Max-Age=0/);
  assert.equal(chatConnectReturn(response(`${CHAT_CONNECT_COOKIE}=1`), 'sheetsPickFile'), '', 'falta elegir la hoja en Mis conexiones');
  assert.equal(chatConnectReturn(response('otra=1'), 'connected'), '');
  assert.equal(chatConnectReturn(response(`${CHAT_CONNECT_COOKIE}=1`), 'denied'), '/coach/app/?conexion=denied');
});

test('la app carga Tu día, las tarjetas en el chat y la barra solo para el piloto', () => {
  const html = read('private/coach-app.html');
  const app = read('public/coach/app.js');
  const muse = read('public/coach/coach-muse.js');
  const connections = read('src/coach-connections.js');
  assert.match(html, /data-coach-workspace-tab="tudia"[^>]*data-muse-only hidden/);
  assert.match(html, /data-coach-workspace-section="tudia" data-muse-feed hidden/);
  assert.ok(html.indexOf('coach-muse.js') < html.indexOf('/coach/app.js'));
  assert.match(app, /if \(me\.museStylePilot && !isTelemarketingPortal\) window\.TecCoachMuse\?\.prepare\(\);\n  initCoachWorkspaceTabs\(\);/);
  assert.match(app, /action\?\.type === "connections" && globalThis\.window\?\.TecCoachMuse\?\.enabled/);
  assert.match(app, /if \(me\.museStylePilot\) \{ showCoachWorking\(assistantMessageHandles, "Pensando…"\); coachAvatar\("pensando"\); \}/);
  // El androide: fotos fijas por estado hasta que lleguen los videos, y la llamada lo mueve.
  const avatar = read('public/coach/coach-avatar.js');
  const voice = read('public/coach/coach-direct-voice.js');
  assert.match(avatar, /const STATES = \['escuchando', 'pensando', 'hablando'\];/);
  assert.match(avatar, /const VIDEOS = true;/);
  for (const state of ['escuchando', 'pensando', 'hablando']) for (const ext of ['jpg', 'mp4', 'webm']) {
    const file = new URL('../public/coach/assets/avatar/' + state + '.' + ext, import.meta.url);
    assert.ok(fs.existsSync(file), state + '.' + ext);
    // Ligeros para cargar rápido con poca señal.
    assert.ok(fs.statSync(file).size < 250_000, state + '.' + ext + ' pesa demasiado');
  }
  assert.match(voice, /avatar\(\/\^Te escucho\/\.test\(text\) \? 'escuchando' : \/hablando\/\.test\(text\) \? 'hablando' : 'pensando'\)/);
  assert.ok(html.indexOf('coach-avatar.js') < html.indexOf('/coach/app.js'));
  assert.match(muse, /'\/mis-conexiones\/\?conectar=' \+ encodeURIComponent\(id\) \+ '&desde=chat'/);
  // «Tu día» y «Mi día» leen /api/coach/mi-dia una sola vez al abrir: app.js les da la misma lectura compartida.
  assert.match(muse, /'\/api\/coach\/mi-dia\?accountId=' \+ encodeURIComponent\(accountId\)/);
  assert.match(app, /userId: me\.user\.id, request: myDayRequest\("mi-actividad"\)/);
  assert.match(app, /me, request: myDayRequest\("tu-dia"\), setWorkspace/);
  assert.match(connections, /chatConnectReturn\(res, result\) \|\| page \+ '\?estado=' \+ result/);
  // Nada del flujo real que los vendedores no hacen: confirmar citas o escribir a clientes por WhatsApp.
  // El único WhatsApp es el del vendedor con su Coach.
  assert.doesNotMatch(muse, /[Cc]onfirmar (la )?cita|WhatsApp (?:al|a tu|a los|con (?:el|tu|los)) client/);
  assert.match(muse, /whatsapp: \{ logo: 'whatsapp', name: 'Tu Coach en WhatsApp'/);
  for (const logo of ['gmail', 'calendar', 'sheets', 'contacts', 'whatsapp'])
    assert.ok(fs.statSync(new URL('../public/coach/assets/conexiones/' + logo + '.png', import.meta.url)).size < 10_000, logo);
});

test('«Nuevo cliente» está a la mano en Cierre, su aviso se ve y en «Más» se puede recargar TEC', () => {
  const muse = read('public/coach/coach-muse.js');
  assert.match(muse, /const toolbar = document\.querySelector\('\[data-coach-order-toolbar\]'\);/);
  assert.match(muse, /button\.addEventListener\('click', \(\) => real\.click\(\)\);/);
  assert.match(muse, /window\.addEventListener\('coach:new-client', \(\) => \{/);
  assert.match(muse, /'Recargar TEC'/);
  assert.match(muse, /reload\.addEventListener\('click', \(\) => \{ sheet\.close\(\); window\.location\.reload\(\); \}\);/);
  const html = read('private/coach-app.html');
  assert.match(html, /data-coach-order-toolbar data-coach-workspace-section="cierre"/);
});

test('en el teléfono el chat ocupa la pantalla y al escribir se esconde lo que no se usa', () => {
  const css = read('public/coach/coach-muse.css');
  assert.match(css, /@media \(max-width:640px\)\{\n\s+html\[data-tec-muse-style="true"\] \.coach-app-body\.tec-compact-page \.coach-float-panel\{\n\s+top:var\(--tec-chat-viewport-top,0px\);left:0;right:0;width:100%;height:var\(--tec-chat-viewport-height,100dvh\);/);
  assert.match(css, /\.coach-float-panel\.is-typing\{padding-bottom:6px;grid-template-rows:auto minmax\(0,1fr\) auto\}/);
  assert.match(css, /\.is-typing \.coach-voice-hint/);
  const muse = read('public/coach/coach-muse.js');
  assert.match(muse, /input\.addEventListener\('focus', \(\) => panel\.classList\.add\('is-typing'\)\);/);
});
