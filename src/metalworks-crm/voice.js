import express from "express";
import { attested } from "../coach-wa-call.js";

export const METALWORKS_VOICE_WEBHOOK = "/webhooks/metalworks-crm/voice";
const MAX_TURNS = 12;
const phone = /^\+[1-9]\d{6,14}$/;
const callSid = /^CA[a-f0-9]{32}$/i;
const xmlText = (value) => value.replace(/[<>&]/g, (character) => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;" })[character]);
const say = (value) => `<Say voice="woman" language="es-MX">${xmlText(value.replace(/\n/g, ". ").slice(0, 550))}</Say>`;
const end = (message) => say(message) + "<Hangup/>";
const unavailable = "El asistente no está disponible en este momento. Puedes consultar el CRM directamente.";

function voicePrompt(step, speech) {
  return `<Gather input="speech" language="es-MX" hints="lead, leads, cotizado, contactado, marcar como contactado" speechTimeout="auto" timeout="5" action="${METALWORKS_VOICE_WEBHOOK}/turn/${step}" method="POST">
    ${speech}</Gather>${end("No escuché otra consulta. Hasta luego.")}`;
}

export function registerMetalworksVoice(app, { config, validate, caller, access, answer, voiceOutput }) {
  const parseForm = express.urlencoded({ extended: false, limit: "16kb" });
  const sendXml = (res, content) => res.type("text/xml").send(`<Response>${content}</Response>`);
  async function speak(message, who, startedAt) {
    const remaining = 12000 - (Date.now() - startedAt);
    if (voiceOutput && remaining > 1000) {
      try {
        const voiceText = message.replace(/\n/g, ". ").slice(0, 550);
        const url = await voiceOutput.speak(voiceText, who.user._id, AbortSignal.timeout(remaining));
        if (url) return "<Play>" + xmlText(url) + "</Play>";
      } catch (error) {
        console.warn("[cmwf-voice] Synthesis unavailable:", error?.name || "Error");
      }
    }
    return say(message);
  }
  function register(path, handle) {
    app.post(path, parseForm, async (req, res) => {
      const body = req.body || {};
      if (body.To !== `+${config.phone}` || body.AccountSid !== config.accountSid ||
          !callSid.test(body.CallSid || "") || !validate(req)) return res.sendStatus(403);
      const from = typeof body.From === "string" ? body.From : "";
      const authorized = () => phone.test(from) ? caller(from.slice(1)) : null;
      const who = authorized();
      if (!who) return sendXml(res, '<Reject reason="rejected"/>');
      try {
        return sendXml(res, await handle(body, who, authorized, req.params, Date.now()));
      } catch {
        return sendXml(res, end(unavailable));
      }
    });
  }

  register(METALWORKS_VOICE_WEBHOOK, async (body, who, _authorized, _params, startedAt) => {
    if (!attested(body.StirVerstat)) {
      return end("No pude verificar tu número con el operador. Vuelve a llamar desde tu celular autorizado.");
    }
    await access.openCall(who.grant, body.CallSid);
    const speech = await speak("Hola, soy el asistente virtual de Chicago Metal Works. ¿En qué te ayudo?", who, startedAt);
    return voicePrompt(0, speech);
  });
  register(`${METALWORKS_VOICE_WEBHOOK}/turn/:step`, async (body, who, authorized, params, startedAt) => {
    const step = Number(params.step);
    if (!/^(?:0|[1-9]\d?)$/.test(params.step) || step >= MAX_TURNS ||
        !await access.nextTurn(who.grant, body.CallSid, step)) {
      return end("Terminó la sesión. Si quieres hacer otra consulta, vuelve a llamar.");
    }
    const message = typeof body.SpeechResult === "string" ? body.SpeechResult.trim().slice(0, 500) : "";
    if (!message || /^(?:adi[oó]s|hasta luego|colgar|terminar)[.!]?$/i.test(message)) return end("Hasta luego.");
    const lastTurn = step + 1 === MAX_TURNS;
    const reply = await answer({
      owner: who.user._id, grant: who.grant, from: body.From, text: message, callId: body.CallSid, voiceTurn: step, lastTurn,
    }, body.CallSid + ":" + step);
    if (authorized()?.grant !== who.grant) return end("Tu sesión de voz terminó.");
    const response = reply || unavailable;
    const followup = /\?$/.test(response.trim()) ? response : response.replace(/[. !]+$/, "") + ". ¿Qué más quieres consultar?";
    const speech = await speak(lastTurn ? response + " Terminó esta llamada." : followup, who, startedAt);
    if (authorized()?.grant !== who.grant) return end("Tu sesión de voz terminó.");
    return lastTurn ? speech + "<Hangup/>" : voicePrompt(step + 1, speech);
  });
}
