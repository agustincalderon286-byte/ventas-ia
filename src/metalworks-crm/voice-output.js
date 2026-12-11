import { randomBytes } from "node:crypto";
import { createCoachVoiceProvider } from "../coach-voice.js";
import { openToken, sealToken } from "../coach-hycite-gmail.js";

const AUDIO_PATH = "/webhooks/metalworks-crm/voice/audio/";
const AUDIO_ORIGIN = "https://cmwf-crm-api.onrender.com";
const AUDIO_LIFETIME_MS = 2 * 60_000;
const MAX_AUDIO_BYTES = 3 * 1024 * 1024;
const CHICAGO_SPEECH = [
  "Usa una voz natural y conversacional de español mexicano.",
  "En una misma frase, conserva y pronuncia en inglés estadounidense los nombres, calles y términos escritos en inglés.",
  "Conserva los nombres, direcciones, cifras y términos de trabajo. Mantén las pausas entre grupos de dígitos.",
].join(" ");

export function createMetalworksVoiceOutput({ app, mongoose, key, apiKey, now = Date.now,
  provider = createCoachVoiceProvider({
    env: { OPENAI_API_KEY: apiKey, COACH_VOICE_NAME: "marin", COACH_VOICE_SPEECH_MODEL: "gpt-realtime-2.1-mini" },
    timeoutMs: 5500,
  }),
}) {
  const schema = new mongoose.Schema({ _id: String, encrypted: String, expiresAt: Date }, { versionKey: false });
  schema.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  const model = mongoose.models.MetalworksVoiceAudio || mongoose.model("MetalworksVoiceAudio", schema);

  app.get(AUDIO_PATH + ":file", async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    const id = /^([a-f0-9]{64})\.wav$/.exec(req.params.file)?.[1];
    if (!id) return res.sendStatus(404);
    try {
      const entry = await model.findOne({ _id: id, expiresAt: { $gt: new Date(now()) } }).lean();
      if (!entry) return res.sendStatus(404);
      const bytes = Buffer.from(openToken(entry.encrypted, key, "chicago-voice:" + id), "base64");
      return res.type("audio/wav").send(bytes);
    } catch {
      return res.sendStatus(404);
    }
  });

  return {
    init: () => model.init(),
    async speak(text, owner, signal) {
      const bytes = await provider.speak(text, owner, { signal, speechStyle: CHICAGO_SPEECH });
      if (signal?.aborted || !bytes?.length || bytes.length > MAX_AUDIO_BYTES) return null;
      const id = randomBytes(32).toString("hex");
      await model.create({
        _id: id, encrypted: sealToken(bytes.toString("base64"), key, "chicago-voice:" + id),
        expiresAt: new Date(now() + AUDIO_LIFETIME_MS),
      });
      return AUDIO_ORIGIN + AUDIO_PATH + id + ".wav";
    },
  };
}
