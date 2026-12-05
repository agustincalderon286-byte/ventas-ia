// Planes de TEC Coach (decisión de Agustín, 6-dic-2026): Básico $30, Equipo $50 y Distribuidor $100 al mes.
// Cada cuenta tiene una bolsa al mes que comparten el dueño y sus subcuentas: minutos de voz en vivo y demos
// transcritas en la nube. Las demos con la Mac no gastan bolsa. La bolsa evita que un mes de mucho uso cueste más
// de lo que paga el plan (ver docs/auditoria-costos-2026-12-05.md).
import mongoose from 'mongoose';
import { randomBytes } from 'node:crypto';

export const PLANS = Object.freeze({
  basico: Object.freeze({ code: 'basico', name: 'Básico', priceUsd: 30, seats: 0, voiceMinutes: 40, cloudDemos: 5 }),
  equipo: Object.freeze({ code: 'equipo', name: 'Equipo', priceUsd: 50, seats: 2, voiceMinutes: 150, cloudDemos: 15 }),
  distribuidor: Object.freeze({ code: 'distribuidor', name: 'Distribuidor', priceUsd: 100, seats: 5, voiceMinutes: 350, cloudDemos: 40 })
});
// Cada llamada aparta 15 minutos al empezar y devuelve lo que no usó al colgar. Si la llamada nunca avisa que
// terminó (se cerró la app), se quedan los 15: así nunca se gasta más de lo que hay en la bolsa.
export const CALL_RESERVE_SECONDS = 15 * 60;
const CALL_MAX_SECONDS = 35 * 60;
const MONTH_ZONE = 'America/Chicago';

// Qué plan tiene la cuenta según el precio de Stripe que paga. Los $50 mensuales y $500 anuales de siempre son
// «Equipo». Sin precio conocido (administradores, accesos de prueba, cuentas antiguas) se da el plan más amplio.
export function planForPrice(priceId, env = process.env) {
  const id = String(priceId || '');
  if (id && id === String(env.STRIPE_PRICE_ID_BASIC || '')) return PLANS.basico;
  if (id && id === String(env.STRIPE_PRICE_ID_DISTRIBUTOR || '')) return PLANS.distribuidor;
  const team = [env.STRIPE_PRICE_ID_MONTHLY || env.STRIPE_PRICE_ID, env.STRIPE_PRICE_ID_ANNUAL].map(value => String(value || '')).filter(Boolean);
  if (id && team.includes(id)) return PLANS.equipo;
  return PLANS.distribuidor;
}

export function monthKey(at = Date.now()) {
  const parts = new Intl.DateTimeFormat('en-CA', { timeZone: MONTH_ZONE, year: 'numeric', month: '2-digit' }).formatToParts(new Date(at));
  return parts.find(p => p.type === 'year').value + '-' + parts.find(p => p.type === 'month').value;
}

const usageSchema = new mongoose.Schema({ _id: String, voiceSeconds: { type: Number, default: 0 }, cloudDemos: { type: Number, default: 0 },
  updatedAt: Date, expireAt: { type: Date, index: { expires: 0 } } }, { versionKey: false });
const callSchema = new mongoose.Schema({ _id: String, owner: String, caller: String, startedAt: Date, usageId: String, reserved: Number, expireAt: { type: Date, index: { expires: 0 } } }, { versionKey: false });
const UsageStore = mongoose.models.CoachPlanUsage || mongoose.model('CoachPlanUsage', usageSchema);
const CallStore = mongoose.models.CoachPlanCall || mongoose.model('CoachPlanCall', callSchema);

// owner: el dueño que paga (las subcuentas gastan de su bolsa). plan: el de ese dueño.
export function createPlanMeter({ usage = UsageStore, calls = CallStore, now = Date.now } = {}) {
  const idFor = owner => String(owner) + ':' + monthKey(now());
  const keep = () => new Date(now() + 400 * 24 * 3600 * 1000);
  async function read(owner) {
    const doc = await usage.findById(idFor(owner)).lean();
    return { month: monthKey(now()), voiceSeconds: Math.max(0, doc?.voiceSeconds || 0), cloudDemos: Math.max(0, doc?.cloudDemos || 0) };
  }
  // Aparta minutos solo si queda al menos 1 minuto en la bolsa. Devuelve el id de la llamada para cerrarla después.
  // caller: quien llama (el dueño o una subcuenta); owner: la cuenta que paga y cuya bolsa se usa.
  async function startCall(owner, plan, caller = owner) {
    const _id = idFor(owner), limit = plan.voiceMinutes * 60;
    await usage.updateOne({ _id }, { $setOnInsert: { voiceSeconds: 0, cloudDemos: 0, expireAt: keep() } }, { upsert: true });
    const taken = await usage.findOneAndUpdate({ _id, voiceSeconds: { $lte: limit - 60 } },
      { $inc: { voiceSeconds: CALL_RESERVE_SECONDS }, $set: { updatedAt: new Date(now()) } }, { new: true }).lean();
    if (!taken) return { ok: false, remainingMinutes: 0 };
    const callId = randomBytes(12).toString('hex');
    await calls.create({ _id: callId, owner: String(owner), caller: String(caller), startedAt: new Date(now()), usageId: _id, reserved: CALL_RESERVE_SECONDS, expireAt: new Date(now() + 6 * 3600 * 1000) });
    return { ok: true, callId };
  }
  // Al colgar: se cobra lo que duró (máximo 35 min) y se devuelve el resto de lo apartado. Una sola vez por llamada.
  // Solo quien abrió la llamada la cierra. Sin callId (la llamada de la app de iPhone la abre la app, no la página)
  // se cierra su llamada abierta más reciente de las últimas 2 horas.
  async function finishCall(callId, seconds, owner, caller = owner) {
    const id = String(callId || '');
    if (id && !/^[a-f0-9]{24}$/.test(id)) return false;
    const call = id ? await calls.findOneAndDelete({ _id: id, owner: String(owner), caller: String(caller) }).lean()
      : await calls.findOneAndDelete({ owner: String(owner), caller: String(caller), startedAt: { $gte: new Date(now() - 2 * 3600 * 1000) } },
        { sort: { startedAt: -1 } }).lean();
    if (!call) return false;
    const used = Math.min(CALL_MAX_SECONDS, Math.max(0, Math.round(Number(seconds) || 0)));
    const change = used - call.reserved;
    if (change) await usage.updateOne({ _id: call.usageId }, { $inc: { voiceSeconds: change }, $set: { updatedAt: new Date(now()) } });
    return true;
  }
  // Una demo transcrita en la nube. Devuelve false si ya no quedan en la bolsa del mes.
  async function takeCloudDemo(owner, plan) {
    const _id = idFor(owner);
    await usage.updateOne({ _id }, { $setOnInsert: { voiceSeconds: 0, cloudDemos: 0, expireAt: keep() } }, { upsert: true });
    const taken = await usage.findOneAndUpdate({ _id, cloudDemos: { $lt: plan.cloudDemos } },
      { $inc: { cloudDemos: 1 }, $set: { updatedAt: new Date(now()) } }, { new: true }).lean();
    return Boolean(taken);
  }
  async function returnCloudDemo(owner) {
    await usage.updateOne({ _id: idFor(owner), cloudDemos: { $gt: 0 } }, { $inc: { cloudDemos: -1 } });
  }
  return { read, startCall, finishCall, takeCloudDemo, returnCloudDemo };
}

// Lo que ve el vendedor en «Más»: su plan y cuánto queda de la bolsa del mes.
export function planSummary(plan, used, seatsUsed) {
  const voiceUsed = Math.min(plan.voiceMinutes, Math.ceil(used.voiceSeconds / 60));
  return {
    plan: plan.code, name: plan.name, priceUsd: plan.priceUsd, month: used.month,
    seats: { used: seatsUsed, limit: plan.seats },
    voice: { used: voiceUsed, limit: plan.voiceMinutes, left: plan.voiceMinutes - voiceUsed },
    cloudDemos: { used: Math.min(plan.cloudDemos, used.cloudDemos), limit: plan.cloudDemos, left: Math.max(0, plan.cloudDemos - used.cloudDemos) }
  };
}

export const voiceLimitMessage = plan => 'Ya usaste los ' + plan.voiceMinutes + ' minutos de voz de este mes de tu plan ' + plan.name +
  '. Puedes seguir escribiéndole o mandándole audios a tu Coach; los minutos se renuevan el día 1.';
export const demoLimitMessage = plan => 'Ya se usaron las ' + plan.cloudDemos + ' demos en la nube de este mes del plan ' + plan.name +
  '. Las demos grabadas con la Mac siguen sin límite; las de la nube se renuevan el día 1.';
export const seatLimitMessage = plan => plan.seats ? 'Tu plan ' + plan.name + ' incluye hasta ' + plan.seats +
  ' subcuentas activas. Pausa una o cambia al plan Distribuidor para agregar más.' : 'El plan Básico es para un solo vendedor. Cambia al plan Equipo para crear subcuentas.';
