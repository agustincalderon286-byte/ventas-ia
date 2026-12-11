import assert from "node:assert/strict";
import test from "node:test";
import express from "express";
import { registerMetalworksVoice, METALWORKS_VOICE_WEBHOOK as webhook } from "../src/metalworks-crm/voice.js";
import { createMetalworksMessageAssistant } from "../src/metalworks-crm/message-assistant.js";

test("voice requires a signed Chicago call and a single-use code before speaking CRM data", async (t) => {
  const app = express();
  const callerNumber = "+13125550121";
  const config = { phone: "13125550122", accountSid: `AC${"1".repeat(32)}` };
  const grant = "test-grant";
  const CallSid = `CA${"2".repeat(32)}`;
  const payload = { CallSid, From: callerNumber, To: `+${config.phone}`, AccountSid: config.accountSid };
  let verifiedCall;
  let nextStep = 0;
  let attempts = 0;
  let replies = 0;
  registerMetalworksVoice(app, {
    config,
    validate: (req) => req.get("x-twilio-signature") === "test-only",
    caller: (number) => number === callerNumber.slice(1) ? { grant, user: { _id: "staff@example.test" } } : null,
    access: {
      async consume(kind, actor, code) {
        assert.equal(kind, "call");
        assert.equal(actor, grant);
        attempts += 1;
        return code === "01234567" && attempts === 2 ? true : "retry";
      },
      async openCall(actor, callId) { verifiedCall = [actor, callId]; },
      async nextTurn(actor, callId, step) {
        if (verifiedCall?.join() !== [actor, callId].join() || step !== nextStep) return false;
        nextStep += 1;
        return true;
      },
    },
    async answer(event) {
      replies += 1;
      assert.equal(event.callId, CallSid);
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
  assert.equal((await request("", {}, "invalid")).status, 403);
  assert.match(await (await request("", { From: "+13125550198" })).text(), /<Reject/);
  assert.match(await (await request()).text(), /input="dtmf"/);
  assert.match(await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text(), /Terminó la sesión/);
  assert.equal(replies, 0);
  assert.match(await (await request("/verify", { Digits: "12345678" })).text(), /no coincide/);
  assert.match(await (await request("/verify", { Digits: "01234567" })).text(), /input="speech"/);
  assert.match(await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text(), /Prueba &amp; prueba &lt;cliente&gt;/);
  await (await request("/turn/0", { SpeechResult: "¿Qué leads entraron hoy?" })).text();
  assert.equal(replies, 1);
});

test("voice lookups are isolated per call and cannot write CRM changes", async () => {
  let proposed = false;
  const selected = [];
  const opts = {
    key: Buffer.alloc(32, 4), labelStatus: () => "Nuevo", normalizePhone: () => "",
    activeActor: () => true, readOnly: true,
    parseIntent: async (message) => ({ action: message === "cambia" ? "update" : "find", target: "Jamie" }),
    store: {
      selection: async () => null,
      find: async () => [{ _id: "lead-1", fullName: "Jamie", status: "new", phone: "555-0199" }],
      select: async (stateId) => selected.push(stateId),
      propose: async () => { proposed = true; },
    },
  };
  const answer = createMetalworksMessageAssistant(opts);
  const call = { owner: "staff@example.test", grant: "test-grant", from: "+13125550121", callId: "CA1" };
  assert.match(await answer({ ...call, text: "cambia" }), /por SMS/);
  assert.equal(proposed, false);
  assert.equal(await answer({ ...call, text: "busca" }), "Jamie · Nuevo");
  await answer({ ...call, callId: "CA2", text: "busca" });
  assert.notEqual(selected[0], selected[1]);
});
