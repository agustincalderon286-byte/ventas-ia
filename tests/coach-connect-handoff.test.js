// Conectar Google desde la app de iPhone con un pase de un solo uso para la ventana de Safari.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import express from 'express';
import { registerConnectHandoff, handoffOrigin, HANDOFF_START, HANDOFF_ENTER, HANDOFF_DONE, HANDOFF_COOKIE } from '../src/coach-connect-handoff.js';
import { chatConnectReturn, CHAT_CONNECT_COOKIE } from '../src/coach-chat-connect.js';

function memoryStore() {
  const docs = new Map();
  return {
    docs,
    async create(doc) { docs.set(doc._id, { ...doc }); },
    findOneAndDelete(filter) { return { lean: async () => {
      const doc = docs.get(filter._id);
      if (!doc || !(doc.expiresAt > filter.expiresAt.$gt)) return null;
      docs.delete(filter._id); return doc;
    } }; }
  };
}

async function harness({ session = { accessMode: 'direct', tokenHash: 'h' }, active = true } = {}) {
  let time = Date.parse('2026-12-06T18:00:00Z');
  const store = memoryStore(), sessions = [];
  const app = express(); app.use(express.json());
  registerConnectHandoff(app, {
    requireActive: async (req, res) => { if (!req.get('cookie')?.includes('sesion=1')) { res.status(401).json({}); return null; } return { user: { _id: 'u1', accountType: 'owner' }, session }; },
    switched: req => Boolean(req.get('cookie')?.includes('regreso=1')),
    createSession: async (req, res, userId) => { if (!active) return false; sessions.push(userId); res.cookie('sesion', 'nueva'); return true; },
    origin: 'https://example.com', store, now: () => time
  });
  const server = app.listen(0);
  await new Promise(resolve => server.once('listening', resolve));
  const base = `http://127.0.0.1:${server.address().port}`;
  const start = (body, headers = {}) => fetch(base + HANDOFF_START, { method: 'POST', headers: { 'Content-Type': 'application/json', cookie: 'sesion=1', 'X-TEC-Account-ID': 'u1', 'Sec-Fetch-Site': 'same-origin', ...headers }, body: JSON.stringify(body) });
  const enter = url => { const u = new URL(url); return fetch(base + u.pathname + u.search, { redirect: 'manual' }); };
  return { start, enter, base, store, sessions, close: () => server.close(), later: ms => { time += ms; } };
}

test('el pase sale por «www» para que la app lo abra en Safari, y solo sirve una vez', async () => {
  const h = await harness();
  try {
    const response = await h.start({ service: 'sheets' });
    assert.equal(response.headers.get('cache-control'), 'no-store');
    const { url } = await response.json();
    const parsed = new URL(url);
    assert.equal(parsed.origin + parsed.pathname, 'https://www.example.com' + HANDOFF_ENTER);
    assert.equal(parsed.searchParams.get('conectar'), 'sheets');
    assert.equal([...h.store.docs.keys()][0].includes(parsed.searchParams.get('t')), false, 'solo se guarda la huella del pase');
    const first = await h.enter(url);
    assert.equal(first.status, 303);
    assert.equal(first.headers.get('location'), '/mis-conexiones/?conectar=sheets&desde=chat');
    assert.match(first.headers.get('set-cookie'), new RegExp(HANDOFF_COOKIE + '=1'));
    assert.deepEqual(h.sessions, ['u1']);
    assert.equal((await h.enter(url)).status, 410, 'segundo uso');
    assert.deepEqual(h.sessions, ['u1']);
  } finally { h.close(); }
});

test('el pase vence a los 2 minutos y no se da para Gmail, desde otra página, otra cuenta o una sesión de visita', async () => {
  const h = await harness();
  try {
    const { url } = await (await h.start({ service: 'calendar' })).json();
    h.later(2 * 60 * 1000 + 1);
    assert.equal((await h.enter(url)).status, 410);
    assert.equal((await h.start({ service: 'gmail' })).status, 400, 'Gmail no revisa que la cuenta de Google sea la misma');
    assert.equal((await h.start({ service: 'sheets' }, { 'Sec-Fetch-Site': 'cross-site' })).status, 403);
    assert.equal((await h.start({ service: 'sheets' }, { 'X-TEC-Account-ID': 'otra' })).status, 403);
    assert.equal((await h.start({ service: 'sheets' }, { cookie: 'sesion=1; regreso=1' })).status, 403);
    assert.equal((await fetch(h.base + HANDOFF_ENTER + '?t=corto')).status, 400);
  } finally { h.close(); }
  const visit = await harness({ session: { accessMode: 'team_visit', tokenHash: 'h' } });
  try { assert.equal((await visit.start({ service: 'sheets' })).status, 403); } finally { visit.close(); }
  const inactive = await harness({ active: false });
  try {
    const { url } = await (await inactive.start({ service: 'sheets' })).json();
    assert.equal((await inactive.enter(url)).status, 403);
  } finally { inactive.close(); }
});

test('al terminar en la ventana de Safari se dice «vuelve a TEC», no se abre la app web ahí', async () => {
  const response = cookie => { const headers = []; return { headers, req: { headers: { cookie } }, append: (name, value) => headers.push([name, value]) }; };
  assert.equal(chatConnectReturn(response(`${CHAT_CONNECT_COOKIE}=1; ${HANDOFF_COOKIE}=1`), 'sheetsMapped'), HANDOFF_DONE + '?conexion=sheetsMapped');
  assert.equal(chatConnectReturn(response(`${CHAT_CONNECT_COOKIE}=1`), 'sheetsMapped'), '/coach/app/?conexion=sheetsMapped');
  const h = await harness();
  try {
    const ok = await (await fetch(h.base + HANDOFF_DONE + '?conexion=calendarConnected')).text();
    assert.match(ok, /Listo, ya quedó conectado/);
    const bad = await (await fetch(h.base + HANDOFF_DONE + '?conexion=sheetsWrongAccount')).text();
    assert.match(bad, /misma cuenta que usas en TEC/);
    assert.doesNotMatch(await (await fetch(h.base + HANDOFF_DONE + '?conexion=%3Cscript%3E')).text(), /<script>/);
  } finally { h.close(); }
  assert.equal(handoffOrigin('https://totalelitecoaching.com'), 'https://www.totalelitecoaching.com');
  assert.equal(handoffOrigin('http://localhost:3000'), 'http://localhost:3000');
});

test('en la app de iPhone el botón Conectar pide el pase y la app revisa sola cuando quedó conectado', () => {
  const muse = fs.readFileSync(new URL('../public/coach/coach-muse.js', import.meta.url), 'utf8');
  assert.match(muse, /if \(nativeApp\(\) && HANDOFF_SERVICES\.includes\(id\) && summaryRequest\)/);
  assert.match(muse, /HANDOFF_PATH = '\/api\/coach\/conexiones\/pase', HANDOFF_SERVICES = \['sheets', 'calendar', 'contacts'\]/);
  assert.match(muse, /watchConnection\(id\);\n\s+window\.location\.href = pass\.url;/);
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /expiresAt: new Date\(Date\.now\(\) \+ HANDOFF_SESSION_MS\)/);
  assert.doesNotMatch(server.slice(server.indexOf('registerConnectHandoff(app'), server.indexOf('registerConnectHandoff(app') + 1500), /crearCoachSesion/, 'no cierra sesiones de otros aparatos');
});
