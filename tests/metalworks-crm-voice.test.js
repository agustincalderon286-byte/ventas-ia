import assert from "node:assert/strict";
import test from "node:test";
import express from "express";
import { registerMetalworksVoice, METALWORKS_VOICE_WEBHOOK as webhook } from "../src/metalworks-crm/voice.js";
import { createMetalworksMessageAssistant } from "../src/metalworks-crm/message-assistant.js";
import { createMetalworksVoiceOutput } from "../src/metalworks-crm/voice-output.js";
import { pcmToWav } from "../src/coach-voice.js";

test("voice only opens a session for a signed Chicago call from an attested staff number", async (t) => {
  const app = express();
  const callerNumber = "+13125550121";
  const config = { phone: "13125550122", accountSid: `AC${"1".repeat(32)}` };
  const grant = "test-grant";
  const CallSid = `CA${"2".repeat(32)}`;
  const payload = { CallSid, From: callerNumber, To: `+${config.phone}`, AccountSid: config.accountSid };
  let verifiedCall;
  let nextStep = 0;
  let replies = 0;
  const speech = [];
  registerMetalworksVoice(app, {
    config,
    voiceOutput: {
      async speak(text, owner, signal) {
        assert.equal(owner, "staff@example.test");
        assert.equal(signal.aborted, false);
        speech.push(text);
        if (speech.length > 1) throw new Error("synthesis offline");
        return "https://example.test/play.wav";
      },
    },
    validate: (req) => req.get("x-twilio-signature") === "test-only",
    caller: (number) => number === callerNumber.slice(1) ? { grant, user: { _id: "staff@example.test" } } : null,
    access: {
      async openCall(actor, callId) { verifiedCall = [actor, callId]; },
      async nextTurn(actor, callId, step) {
        if (verifiedCall?.join() !== [actor, callId].join() || step !== nextStep) return false;
        nextStep += 1;
        return true;
      },
    },
    async answer(event, messageId) {
      replies += 1;
      assert.equal(event.callId, CallSid);
      assert.equal(event.voiceTurn, 0);
      assert.equal(messageId, CallSid + ":0");
      assert.equal(event.text, "¿Qué leads entraron hoy?");
      return "Prueba & prueba <cliente>";
    },
  });
  const server = app.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await new Promise((resolve, reject) => server.once("listening", resolve).once("error", reject));
  const request = (path = "", extra = {}, signature = "test-only") => fetch(
    `http://127.0.0.1:${server.address().port}${webhook}${path}`,
    { method: "POST", headers: { "x-twilio-signature": signature }, body: new URLSearchParams({ ...payload, ...extra }) },
  );
  const verified = { StirVerstat: "TN-Validation-Passed-A" };
  assert.equal((await request("", verified, "invalid")).status, 403);
  assert.equal((await request("", { ...verified, To: "+13125550199" })).status, 403);
  assert.match(await (await request("", { ...verified, From: "+13125550198" })).text(), /<Reject/);
  for (const level of ["", "TN-Validation-Passed-B", "TN-Validation-Passed-C", "TN-Validation-Failed-A"]) {
    assert.match(await (await request("", { StirVerstat: level })).text(), /No pude verificar tu número/);
  }
  assert.match(await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text(), /Terminó la sesión/);
  assert.equal(replies, 0);
  assert.equal(speech.length, 0);
  assert.match(await (await request("", verified)).text(), /input="speech"[\s\S]+<Play>https:\/\/example\.test\/play\.wav<\/Play>/);
  assert.match(await (await request("/turn/0", { CallSid: `CA${"3".repeat(32)}`, SpeechResult: "¿Qué leads entraron hoy?" })).text(), /Terminó la sesión/);
  assert.match(await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text(), /Prueba &amp; prueba &lt;cliente&gt;/);
  await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text();
  assert.equal(replies, 1);
  assert.equal(speech.length, 2);
});

test("Chicago playback uses bilingual synthesis and short-lived encrypted media", async () => {
  const app = express();
  const wav = pcmToWav([Buffer.alloc(8)]);
  let now = Date.now();
  let record;
  const model = {
    create: async (entry) => { record = entry; },
    findOne: (query) => ({ lean: async () => record?._id === query._id && record.expiresAt > query.expiresAt.$gt ? record : null }),
  };
  class Schema { index() {} }
  const output = createMetalworksVoiceOutput({
    app, key: Buffer.alloc(32, 1), mongoose: { Schema, models: { MetalworksVoiceAudio: model } }, now: () => now,
    provider: {
      async speak(text, owner, { speechStyle }) {
        assert.equal(text, "La visita en West North Avenue es hoy.");
        assert.equal(owner, "staff@example.test");
        assert.match(speechStyle, /español mexicano.*inglés estadounidense/);
        return wav;
      },
    },
  });
  const server = app.listen(0, "127.0.0.1");
  await new Promise((resolve, reject) => server.once("listening", resolve).once("error", reject));
  try {
    const url = new URL(await output.speak("La visita en West North Avenue es hoy.", "staff@example.test"));
    assert.equal(url.origin, "https://cmwf-crm-api.onrender.com");
    assert.notEqual(record.encrypted, wav.toString("base64"));
    const get = (pathname) => fetch("http://127.0.0.1:" + server.address().port + pathname);
    const valid = await get(url.pathname);
    assert.equal(valid.headers.get("content-type"), "audio/wav");
    assert.equal(valid.headers.get("cache-control"), "private, no-store");
    assert.deepEqual(Buffer.from(await valid.arrayBuffer()), wav);
    assert.equal((await get(url.pathname.replace(record._id, "0".repeat(64)))).status, 404);
    now += 120000;
    assert.equal((await get(url.pathname)).status, 404);
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test("voice lookups are isolated per call and cannot write CRM changes", async () => {
  let proposed = false;
  const selected = [];
  const opts = {
    key: Buffer.alloc(32, 4), labelStatus: () => "Nuevo", normalizePhone: () => "",
    activeActor: () => true, readOnly: true,
    parseIntent: async (message) => ({ action: message === "cambia" ? "update" : "find", target: "Jamie" }),
    store: {
      voiceContext: async () => ({ selected: null, listed: [] }),
      find: async () => [{ _id: "lead-1", fullName: "Jamie", status: "new", phone: "555-0199" }],
      select: async (stateId) => selected.push(stateId),
      propose: async () => { proposed = true; },
    },
  };
  const answer = createMetalworksMessageAssistant(opts);
  const call = { owner: "staff@example.test", grant: "test-grant", from: "+13125550121", callId: "CA1" };
  assert.match(await answer({ ...call, text: "cambia" }), /por SMS/);
  assert.equal(proposed, false);
  assert.equal(await answer({ ...call, text: "busca" }), "Jamie. Está como nuevo.");
  await answer({ ...call, callId: "CA2", text: "busca" });
  assert.notEqual(selected[0], selected[1]);
});

test("voice remembers the lead from today's results and previews edits for spoken confirmation", async () => {
  const fixture = {
    _id: "lead-1", fullName: "Noemí Rivera", projectType: "Reparación de escalera", location: "Chicago",
    phone: "3125550100", email: "fixture@example.test", status: "new", details: "Se aflojó un escalón.",
  };
  const other = { ...fixture, _id: "lead-2", fullName: "Marta Ortiz", projectType: "Barandal" };
  const states = new Map();
  const calls = [];
  let today = [fixture];
  const answer = createMetalworksMessageAssistant({
    key: Buffer.alloc(32, 3), labelStatus: (status) => status === "new" ? "Nuevo" : "Contactado",
    activeActor: () => true, normalizePhone: String,
    parseIntent: async (message, selected, listed) => {
      calls.push({ message, selected, listed });
      if (message.includes("entraron hoy")) return { action: "list", period: "today" };
      return { action: "update", target: "@selected", changes: { status: "contacted", note: "Pidió visita el viernes" } };
    },
    store: {
      voiceContext: async (id) => states.get(id) || { selected: null, listed: [] },
      recent: async ({ today: todayOnly, limit }) => { assert.equal(todayOnly, true); assert.equal(limit, 5); return today; },
      select: async (id, target, _now, listed) => states.set(id, {
        selected: target, listed: listed || states.get(id)?.listed || [],
      }),
      find: async (target) => [fixture, other].filter((lead) => lead._id === target),
      propose: async (proposal) => { calls.push({ proposal }); },
      resolve: async (confirmation) => { calls.push({ confirmation }); return "Guardado en el CRM."; },
    },
  });
  const call = { owner: "staff@example.test", grant: "test-grant", from: "+13125550121", callId: "test-call-1" };
  const say = (text, voiceTurn, extra = {}) => answer({ ...call, text, voiceTurn, ...extra }, "turn-" + voiceTurn);
  assert.match(await say("¿Qué leads entraron hoy?", 0), /Hoy entró un lead.*Noemí Rivera/);
  const summary = await say("OK, dame la información de él", 1);
  assert.match(summary, /Noemí Rivera.*Reparación de escalera.*escalón/);
  assert.doesNotMatch(summary, /·|fixture@example|3125550100|lead-1/);
  assert.match(await say("Del lead que llegó hoy", 2), /Noemí Rivera/);
  assert.match(await say("Dame su teléfono", 3), /3 1 2, 5 5 5/);
  assert.equal(calls.filter((entry) => entry.message).length, 0);

  const preview = await say("Márcala como contactada y anota que pidió visita el viernes", 4);
  assert.match(preview, /Noemí Rivera.*Contactado.*viernes.*Di confirmar o cancelar/);
  assert.doesNotMatch(preview, /\b[A-F\d]{6}\b/);
  assert.equal(calls.find((entry) => entry.proposal).proposal.confirmationTurn, 5);
  assert.equal(calls.some((entry) => entry.confirmation), false);
  assert.match(await say("Sí, confirma.", 5), /Guardado/);
  const { confirmation } = calls.find((entry) => entry.confirmation);
  assert.equal(confirmation.voiceTurn, 5);
  assert.equal(confirmation.messageId, "turn-5");
  assert.equal(confirmation.cancel, false);

  today = [fixture, other];
  assert.match(await say("¿Qué leads entraron hoy?", 6), /Primero, Noemí Rivera.*Segundo, Marta Ortiz.*Cuál/);
  assert.match(await say("Dame la información de él", 7), /Mencioné varios leads/);
  assert.match(await say("La segunda", 8), /Marta Ortiz.*Barandal/);
  assert.match(await say("Dame la información de ella", 0, { callId: "another-call" }), /A qué cliente/);
  assert.match(await say("Márcala como contactada", 11, { lastTurn: true }), /Vuelve a llamar/);
  assert.equal(calls.filter((entry) => entry.proposal).length, 1);
});

test("voice handles link as a named lead, continues on 'sí, dime', and proposes a status for that lead", async () => {
  const lead = { _id: "fixture-1", fullName: "Alex Ramos", status: "new", projectType: "Barandal" };
  const other = { ...lead, _id: "fixture-2", fullName: "Sam Vega" };
  let selected = null;
  let listed = [];
  let proposed;
  const confirmations = [];
  const assistant = createMetalworksMessageAssistant({
    key: Buffer.alloc(32, 2), labelStatus: (status) => status === "new" ? "Nuevo" : "Contactado",
    normalizePhone: String, activeActor: () => true,
    parseIntent: async () => { throw new Error("These phrases have a deterministic route."); },
    store: {
      voiceContext: async () => ({ selected, listed }),
      find: async (target) => [lead, other].filter((item) => item._id === target || item.fullName === target),
      select: async (_id, leadId, _now, list) => { selected = leadId; if (list) listed = list; },
      propose: async (proposal) => { proposed = proposal; },
      resolve: async (confirmation) => {
        confirmations.push(confirmation);
        lead.status = "contacted";
        return "Guardado en el CRM.";
      },
    },
  });
  const call = { owner: "staff@example.test", grant: "example-grant", from: "+13125550121", callId: "test-call" };
  const say = (text, voiceTurn) => assistant({ ...call, text, voiceTurn }, "turn-" + voiceTurn);
  assert.match(await say("¿Puedes marcarlo como contactado?", 0), /A qué cliente/);
  assert.equal(proposed, undefined);
  assert.match(await say("Puedes a revisar el link Alex Ramos", 1), /Alex Ramos.*Barandal/);
  assert.match(await say("Sí, dime.", 2), /Alex Ramos.*Barandal/);
  assert.match(await say("Dime.", 3), /Alex Ramos/);
  assert.match(await say("Quiero ver la información de Alex Ramos", 4), /Alex Ramos/);
  assert.match(await say("¿Puedes marcarlo como contactado?", 5), /Alex Ramos.*Contactado.*confirmar/);
  assert.equal(proposed.lead._id, lead._id);
  assert.deepEqual(proposed.edit.fields, { status: "contacted" });
  assert.equal(proposed.confirmationTurn, 6);
  assert.equal(confirmations.length, 0);
  assert.match(await say("Confirma.", 6), /Guardado/);
  assert.equal(confirmations[0].voiceTurn, 6);
  assert.match(await say("¿Puedes marcarlo como contactado?", 7), /Alex Ramos ya está en estado contactado/);
  assert.match(await say("Quiero ver la información de Sam Vega", 8), /Sam Vega/);
  assert.match(await say("Márcalo como contactado", 9), /Sam Vega.*Contactado/);
  assert.equal(proposed.lead._id, other._id);
  assert.equal(confirmations.length, 1);
});
