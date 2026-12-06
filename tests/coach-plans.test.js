// Planes Básico $30 / Equipo $50 / Distribuidor $100 y la bolsa del mes compartida con las subcuentas.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { PLANS, planForPrice, monthKey, createPlanMeter, planSummary, voiceLimitMessage, seatLimitMessage, CALL_RESERVE_SECONDS } from '../src/coach-plans.js';

const NOW = Date.parse('2026-12-15T18:00:00Z');
const ok = (doc, filter) => Object.entries(filter).every(([key, value]) => {
  if (value && typeof value === 'object' && !(value instanceof Date)) {
    if ('$lte' in value) return (doc[key] ?? 0) <= value.$lte;
    if ('$lt' in value) return (doc[key] ?? 0) < value.$lt;
    if ('$gt' in value) return (doc[key] ?? 0) > value.$gt;
    if ('$gte' in value) return doc[key] >= value.$gte;
  }
  return doc[key] === value;
});
function stores() {
  const rows = new Map(), calls = new Map();
  const apply = (doc, update) => { for (const [k, v] of Object.entries(update.$inc || {})) doc[k] = (doc[k] || 0) + v; Object.assign(doc, update.$set || {}); };
  const usage = {
    rows,
    async updateOne(filter, update, options = {}) {
      let doc = rows.get(filter._id);
      if (!doc && options.upsert) { doc = { _id: filter._id, ...(update.$setOnInsert || {}) }; rows.set(filter._id, doc); return {}; }
      if (doc && ok(doc, filter)) apply(doc, update);
      return {};
    },
    findOneAndUpdate(filter, update) { return { lean: async () => { const doc = rows.get(filter._id); if (!doc || !ok(doc, filter)) return null; apply(doc, update); return { ...doc }; } }; },
    findById(id) { return { lean: async () => rows.get(id) ? { ...rows.get(id) } : null }; }
  };
  const callStore = {
    calls,
    async create(doc) { calls.set(doc._id, { ...doc }); },
    findOneAndDelete(filter, options = {}) { return { lean: async () => {
      let found = [...calls.values()].filter(doc => ok(doc, filter));
      if (options.sort?.startedAt === -1) found.sort((a, b) => b.startedAt - a.startedAt);
      const doc = found[0]; if (doc) calls.delete(doc._id); return doc || null;
    } }; }
  };
  return { usage, calls: callStore };
}

test('el plan sale del precio de Stripe: $50 y $500 son Equipo, y sin precio conocido se da el más amplio', () => {
  const env = { STRIPE_PRICE_ID_BASIC: 'p30', STRIPE_PRICE_ID_MONTHLY: 'p50', STRIPE_PRICE_ID_ANNUAL: 'p500', STRIPE_PRICE_ID_DISTRIBUTOR: 'p100' };
  assert.equal(planForPrice('p30', env), PLANS.basico);
  assert.equal(planForPrice('p50', env), PLANS.equipo);
  assert.equal(planForPrice('p500', env), PLANS.equipo);
  assert.equal(planForPrice('p100', env), PLANS.distribuidor);
  assert.equal(planForPrice('', env), PLANS.distribuidor);
  assert.equal(planForPrice('p30', { STRIPE_PRICE_ID_MONTHLY: 'p50' }), PLANS.distribuidor, 'sin precio Básico configurado no se confunde');
  assert.deepEqual([PLANS.basico, PLANS.equipo, PLANS.distribuidor].map(p => [p.priceUsd, p.seats, p.voiceMinutes, p.cloudDemos]),
    [[30, 0, 40, 5], [50, 2, 150, 15], [100, 5, 350, 40]]);
  assert.equal(monthKey(Date.parse('2026-12-01T05:30:00Z')), '2026-11', 'el mes cambia a medianoche de Chicago');
});

test('cada llamada aparta 15 minutos y al colgar cobra solo lo que duró; sin minutos no hay llamada', async () => {
  const { usage, calls } = stores();
  const meter = createPlanMeter({ usage, calls, now: () => NOW });
  const plan = { ...PLANS.basico, voiceMinutes: 19 };
  const first = await meter.startCall('dueno', plan, 'subcuenta');
  assert.equal(first.ok, true);
  assert.equal((await meter.read('dueno')).voiceSeconds, CALL_RESERVE_SECONDS);
  // Otra persona no puede cerrar la llamada.
  assert.equal(await meter.finishCall(first.callId, 60, 'dueno', 'otra'), false);
  assert.equal(await meter.finishCall(first.callId, 240, 'dueno', 'subcuenta'), true);
  assert.equal((await meter.read('dueno')).voiceSeconds, 240);
  assert.equal(await meter.finishCall(first.callId, 240, 'dueno', 'subcuenta'), false, 'una sola vez');
  // Quedan 15 minutos: se puede llamar (aparta 15); después ya no queda ni 1 minuto.
  const second = await meter.startCall('dueno', plan, 'dueno');
  assert.equal(second.ok, true);
  assert.equal((await meter.startCall('dueno', plan, 'dueno')).ok, false);
  // La app de iPhone cierra «mi llamada más reciente» sin id.
  assert.equal(await meter.finishCall('', 30, 'dueno', 'dueno'), true);
  assert.equal((await meter.read('dueno')).voiceSeconds, 270);
  // Una llamada que nunca avisa se queda con sus 15 minutos y una muy larga cobra máximo 35.
  const third = await meter.startCall('dueno', plan, 'dueno');
  assert.equal(third.ok, true);
  await meter.finishCall(third.callId, 99999, 'dueno', 'dueno');
  assert.equal((await meter.read('dueno')).voiceSeconds, 270 + 35 * 60);
  assert.equal(await meter.finishCall('../malo', 10, 'dueno', 'dueno'), false);
});

test('las demos en la nube se cuentan por cuenta al mes y se devuelven si la grabación no arrancó', async () => {
  const { usage, calls } = stores();
  const meter = createPlanMeter({ usage, calls, now: () => NOW });
  const plan = { ...PLANS.basico, cloudDemos: 2 };
  assert.equal(await meter.takeCloudDemo('dueno', plan), true);
  assert.equal(await meter.takeCloudDemo('dueno', plan), true);
  assert.equal(await meter.takeCloudDemo('dueno', plan), false);
  await meter.returnCloudDemo('dueno');
  assert.equal(await meter.takeCloudDemo('dueno', plan), true);
  // El mes siguiente empieza en cero.
  const next = createPlanMeter({ usage, calls, now: () => Date.parse('2027-01-02T18:00:00Z') });
  assert.equal(await next.takeCloudDemo('dueno', plan), true);
});

test('lo que ve el vendedor en «Más» y los avisos cuando se acaba la bolsa', () => {
  const summary = planSummary(PLANS.equipo, { month: '2026-12', voiceSeconds: 61 * 60 + 5, cloudDemos: 3 }, 1);
  assert.deepEqual(summary, { plan: 'equipo', name: 'Equipo', priceUsd: 50, month: '2026-12', seats: { used: 1, limit: 2 },
    voice: { used: 62, limit: 150, left: 88 }, cloudDemos: { used: 3, limit: 15, left: 12 } });
  assert.match(voiceLimitMessage(PLANS.basico), /40 minutos de voz de este mes de tu plan Básico.*el día 1/);
  assert.match(seatLimitMessage(PLANS.basico), /un solo vendedor/);
  assert.match(seatLimitMessage(PLANS.equipo), /hasta 2 subcuentas/);
});

test('el servidor usa la bolsa en la llamada, el teléfono, las demos en la nube y las subcuentas', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /meter: coachVoiceMeter/);
  assert.match(server, /if \(!await coachPlanMeter\.takeCloudDemo\(demoOwnerId, demoPlan\)\) return responderCoachError\(res, 429, demoLimitMessage\(demoPlan\)\);/);
  assert.equal((server.match(/seatLimitMessage\(seatPlan\)/g) || []).length, 2, 'al crear y al reactivar una subcuenta');
  assert.match(server, /priceIds: \[STRIPE_PRICE_ID_MONTHLY, STRIPE_PRICE_ID_ANNUAL, STRIPE_PRICE_ID_BASIC, STRIPE_PRICE_ID_DISTRIBUTOR\]/);
  const voice = fs.readFileSync(new URL('../public/coach/coach-direct-voice.js', import.meta.url), 'utf8');
  assert.match(voice, /callId = response\.headers\.get\('X-TEC-Call-ID'\) \|\| '';/);
  assert.match(voice, /if \(phase !== 'idle' \|\| callId\) reportEnd\(\);/);
});

test('el plan solo se muestra a quien paga membresía; la Torre no tiene tope y las cuentas de prueba conservan el de seguridad', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /if \(!paid\) return res\.json\(\{ plan: null \}\);/);
  assert.match(server, /const unlimited = usuarioPuedeVerTorreControl\(ownerDoc\) \|\| usuarioPuedeVerTorreControl\(userDoc\);/);
  assert.equal((server.match(/if \(unlimited\) return \{ ok: true, callId: "" \};/g) || []).length, 2, 'llamada en la app/web y por teléfono');
  assert.match(server, /if \(!demoUnlimited\) \{/);
  const muse = fs.readFileSync(new URL('../public/coach/coach-muse.js', import.meta.url), 'utf8');
  assert.match(muse, /box\.hidden = true;\n\s+if \(!summaryRequest\) return box;/);
});
