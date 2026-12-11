import assert from "node:assert/strict";
import test from "node:test";

import { createMetalworksIntentParser, createMetalworksMessageAssistant } from "../src/metalworks-crm/message-assistant.js";
import { createMetalworksMessageStore } from "../src/metalworks-crm/message-store.js";
import { metalworksMessagingConfig, registerMetalworksMessaging } from "../src/metalworks-crm/messaging.js";

const key = Buffer.alloc(32, 7);
const owner = "staff@example.test";
const actorPhone = "+13125550123";
const officePhone = "+13125550100";
const env = {
  CMWF_MESSAGES_ENABLED: "1",
  CMWF_MESSAGES_PHONE: officePhone,
  CMWF_MESSAGES_TWILIO_ACCOUNT_SID: "AC" + "0".repeat(32),
  CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "fake-token-used-by-the-test",
  CMWF_MESSAGES_ENCRYPTION_KEY: key.toString("base64url"),
  CMWF_MESSAGES_USERS_JSON: JSON.stringify({ [actorPhone]: owner }),
};
const lead = {
  _id: "674800000000000000000001",
  fullName: "Cliente de prueba", projectType: "Portón", location: "Chicago", phone: "3125550161",
  status: "new", updatedAt: new Date("2026-12-10T15:00:00Z"),
};
const time = new Date("2026-12-10T15:05:00Z");
const normalizePhone = (value) => String(value || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
const labelStatus = (value) => ({ new: "Nuevo", contacted: "Contactado", won: "Ganado" })[value] || "";
const msg = (body) => ({ owner, grant: "authorized-binding", from: actorPhone, text: body });

test("el canal de Chicago queda inactivo sin número y rechaza reutilizar la línea del Coach", () => {
  assert.equal(metalworksMessagingConfig({}), null);
  assert.equal(metalworksMessagingConfig({ ...env, CMWF_MESSAGES_ENABLED: "0" }), null);
  assert.equal(metalworksMessagingConfig({ ...env, COACH_WA_INBOX_PHONE: officePhone.slice(1) }), null);
  assert.equal(metalworksMessagingConfig({ ...env, CMWF_MESSAGES_ENCRYPTION_KEY: "bad-key" }), null);
  assert.equal(metalworksMessagingConfig({ ...env, CMWF_MESSAGES_USERS_JSON: '{"*":"staff@example.test"}' }), null);
  assert.equal(metalworksMessagingConfig(env).people.get(actorPhone.slice(1)).user._id, owner);
  assert.equal(registerMetalworksMessaging({}, { env: { ...env, OPENAI_API_KEY: "" } }), null);
});

test("el intérprete separa la intención del acceso a datos y mantiene el esquema estructurado", async () => {
  const seen = [];
  const intent = { action: "list", target: "", period: "today", statusFilter: null, changes: null };
  const parser = createMetalworksIntentParser({
    apiKey: "test",
    async request(payload) {
      seen.push(payload);
      return { response: { ok: true }, data: { output_text: JSON.stringify(intent) } };
    },
  });
  assert.deepEqual(await parser("¿Qué leads entraron hoy?", false), intent);
  assert.equal(seen[0].store, false);
  assert.equal(seen[0].text.format.type, "json_schema");
  assert.equal(seen[0].input[1].content, "¿Qué leads entraron hoy?");
});

test("el asistente consulta los leads, excluye remitentes ajenos y pide confirmación antes de escribir", async () => {
  const calls = [];
  const answer = createMetalworksMessageAssistant({
    key, labelStatus, normalizePhone, now: () => time,
    activeActor: (digits, email, grant) => digits === actorPhone.slice(1) && email === owner && grant === "authorized-binding",
    async parseIntent(message) {
      calls.push(["interpret", message]);
      if (message === "hoy") return { action: "list", period: "today", statusFilter: null };
      if (message === "ficha") return { action: "find", target: lead.fullName };
      return { action: "update", target: lead.fullName, changes: { status: "contacted", note: "Quiere un barandal" } };
    },
    store: {
      selection: async () => null,
      recent: async (filters) => { calls.push(["recent", filters]); return [lead]; },
      find: async (target) => { calls.push(["find", target]); return [lead]; },
      latestNote: async () => "Pendiente de visita",
      select: async () => {},
      propose: async (proposal) => { calls.push(["propose", proposal]); },
      resolve: async (command) => { calls.push(["resolve", command]); return "Guardado"; },
    },
  });
  assert.equal(await answer({ ...msg("hoy"), from: "+13125550900" }, "message-1"), null);
  assert.equal(calls.length, 0);
  assert.match(await answer(msg("hoy"), "message-2"), /Cliente de prueba/);
  assert.equal(calls.find(([name]) => name === "recent")[1].today, true);
  assert.match(await answer(msg("ficha"), "message-3"), /Portón[\s\S]+Pendiente de visita/);
  const proposal = await answer(msg("actualízalo"), "message-4");
  const code = proposal.match(/CONFIRMAR ([A-F0-9]{6})/)[1];
  assert.match(proposal, /Contactado/);
  assert.match(proposal, /Quiere un barandal/);
  assert.equal(calls.some(([name]) => name === "resolve"), false);
  assert.match(await answer(msg("sí"), "message-5"), /CONFIRMAR/);
  assert.equal(await answer(msg("CONFIRMAR " + code), "message-6"), "Guardado");
  const [, command] = calls.find(([name]) => name === "resolve");
  assert.equal(command.channel, "SMS");
  assert.equal(command.actorEmail, owner);
  assert.equal(command.code, code);
});

test("un nombre ambiguo pierde la selección previa y no crea una propuesta", async () => {
  let selected;
  const answer = createMetalworksMessageAssistant({
    key, labelStatus, normalizePhone, activeActor: () => true, now: () => time,
    parseIntent: async () => ({ action: "update", target: "Cliente", changes: { status: "contacted" } }),
    store: {
      selection: async () => lead._id, find: async () => [lead, { ...lead, location: "Cicero" }],
      select: async (_id, next) => { selected = next; },
      propose: async () => { throw new Error("must not create a proposal"); },
    },
  });
  assert.match(await answer(msg("Marca a Cliente como contactado"), "message-1"), /Encontré varios/);
  assert.equal(selected, null);
});

test("una propuesta larga se rechaza si el SMS no puede mostrar todos los cambios", async () => {
  let proposed = 0;
  const answer = createMetalworksMessageAssistant({
    key, labelStatus, normalizePhone, activeActor: () => true, now: () => time,
    parseIntent: async () => ({
      action: "update", target: lead.fullName,
      changes: { location: "a".repeat(160), nextAction: "b".repeat(160), projectType: "c".repeat(120), note: "d".repeat(450) },
    }),
    store: {
      selection: async () => null, find: async () => [lead], select: async () => {},
      propose: async () => { proposed++; },
    },
  });
  assert.match(await answer(msg("aplica los cambios"), "message-1"), /demasiado larga/);
  assert.equal(proposed, 0);
  const wa = await answer({ ...msg("aplica los cambios"), from: "whatsapp:" + actorPhone }, "message-2");
  assert.match(wa, /CONFIRMAR [A-F0-9]{6}/);
  assert.equal(proposed, 1);
});

test("la confirmación consume la propuesta una vez, usa la versión real del lead y registra al actor", async () => {
  let state = {};
  let current = { ...lead };
  const events = [];
  const session = { transaction: true };
  const cursor = (result) => ({ select: () => cursor(result), session: () => cursor(result), lean: async () => result });
  const store = createMetalworksMessageStore({
    key, normalizePhone, getTodayRange: () => ({}),
    transaction: (action) => action(session),
    leads: {
      findOneAndUpdate(filter, update, options) {
        assert.equal(options.session, session);
        if (filter._id !== current._id || +filter.updatedAt !== +current.updatedAt) return cursor(null);
        current = { ...current, ...update.$set };
        return cursor(current);
      },
    },
    activities: {
      create: async (items, options) => { assert.equal(options.session, session); events.push(...items); },
    },
    states: {
      async updateOne(filter, { $set }) {
        state = { ...state, _id: filter._id, ...$set };
      },
      findOne(filter) {
        return cursor(filter._id === state._id && filter.lastConfirmation === state.lastConfirmation ? state : null);
      },
      findOneAndUpdate(filter, { $set, $unset }, options) {
        assert.equal(options.session, session);
        const matches = filter.channel === "Voice" ? state.confirmationTurn === filter.confirmationTurn : state.code === filter.code;
        if (state._id !== filter._id || !matches || state.channel !== filter.channel ||
          state.until <= filter.until.$gt) return cursor(null);
        const before = state;
        state = { ...state, ...$set };
        for (const field of Object.keys($unset)) delete state[field];
        return cursor(before);
      },
    },
  });
  const propose = (snapshot = current, code = "0A2B3C", overrides = {}) => store.propose({
    stateId: "fixture", code, lead: snapshot,
    edit: { fields: { status: "contacted" }, note: "Nota de prueba", summary: ["Estado: Contactado", "Nota interna: Nota de prueba"] },
    channel: "WhatsApp", now: time, ...overrides,
  });
  const confirm = (overrides = {}) => store.resolve({
    stateId: "fixture", code: "0A2B3C", cancel: false, channel: "WhatsApp", actorEmail: owner,
    messageId: "message-1", now: time, authorized: () => true, ...overrides,
  });

  await propose();
  assert.doesNotMatch(state.proposal, /Nota de prueba/);
  assert.equal(await confirm({ authorized: () => false }), null);
  assert.match(await confirm({ channel: "SMS" }), /no corresponde/);
  assert.equal(current.status, "new");
  assert.match(await confirm(), /Guardado en el CRM/);
  assert.equal(current.status, "contacted");
  assert.deepEqual(events.map((item) => item.activityType), ["lead_updated", "note_added"]);
  assert.equal(events[0].meta.adminEmail, owner);
  assert.match(await confirm(), /ya quedó guardado/);
  assert.match(await confirm({ messageId: "message-2" }), /no corresponde/);
  assert.equal(events.length, 2);

  await propose();
  current.updatedAt = new Date(time.getTime() + 1000);
  assert.match(await confirm({ messageId: "message-3" }), /lead cambió/);
  assert.equal(events.length, 2);

  await propose(current, "7A2F40", { channel: "Voice", confirmationTurn: 4 });
  const voiceConfirm = { channel: "Voice", code: undefined, voiceTurn: 4, messageId: "call:4" };
  assert.match(await confirm({ ...voiceConfirm, voiceTurn: 5, messageId: "call:5" }), /No hay un cambio pendiente/);
  assert.match(await confirm({ ...voiceConfirm, stateId: "otra llamada" }), /No hay un cambio pendiente/);
  assert.equal(events.length, 2);
  assert.match(await confirm(voiceConfirm), /Guardado/);
  assert.match(await confirm(voiceConfirm), /ya quedó guardado/);
  assert.equal(events.length, 4);
  assert.equal(events[2].meta.channel, "Voice");
});
