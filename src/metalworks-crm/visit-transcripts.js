import { randomUUID } from "node:crypto";

const extensions = {
  "audio/mp4": "m4a", "audio/webm": "webm", "audio/ogg": "ogg",
  "audio/mpeg": "mp3", "audio/wav": "wav", "audio/flac": "flac",
};
const transcriptLimit = 100_000;

export async function transcribeVisitAudio(audio, mimeType, { apiKey, fetchImpl = fetch } = {}) {
  const extension = extensions[mimeType];
  if (!extension || !audio?.length) throw Object.assign(new Error("invalid_audio"), { retryable: false });
  const form = new FormData();
  form.set("file", new Blob([audio], { type: mimeType }), `visit.${extension}`);
  form.set("model", "gpt-transcribe");
  form.set("response_format", "json");
  const response = await fetchImpl("https://api.openai.com/v1/audio/transcriptions", {
    method: "POST", body: form, redirect: "error",
    headers: { Authorization: `Bearer ${apiKey}` },
    signal: AbortSignal.timeout(175000),
  });
  if (!response.ok) {
    throw Object.assign(new Error("visit_transcription_failed"), { retryable: response.status === 429 || response.status >= 500 });
  }
  const result = await response.json();
  if (typeof result.text !== "string") throw new Error("invalid_transcription");
  return { transcript: result.text.trim().slice(0, transcriptLimit), truncated: result.text.trim().length > transcriptLimit };
}

export function startVisitTranscripts({ assets, mongoose, env = process.env, fetchImpl = fetch }) {
  const apiKey = env.OPENAI_API_KEY?.trim();
  let working = false;
  async function processNext() {
    if (!apiKey || working) return;
    working = true;
    const worker = randomUUID();
    let asset;
    try {
      const now = new Date();
      asset = await assets.findOneAndUpdate({
        transcriptStatus: "pending", transcriptRetryAt: { $lte: now },
        visitTranscriptionApprovedAt: { $type: "date" },
      }, {
        $set: { transcriptWorker: worker, transcriptRetryAt: new Date(now.getTime() + 5 * 60_000) },
        $inc: { transcriptAttempts: 1 },
      }, { new: true, sort: { transcriptRetryAt: 1 } }).select("mimeType fileData transcriptAttempts");
      if (!asset) return;
      const result = await transcribeVisitAudio(asset.fileData, asset.mimeType, { apiKey, fetchImpl });
      await assets.updateOne({ _id: asset._id, transcriptWorker: worker }, {
        $set: {
          transcriptStatus: result.transcript ? "ready" : "empty",
          visitTranscript: result.transcript,
          visitTranscriptTruncated: result.truncated,
        },
        $unset: { transcriptWorker: 1, transcriptRetryAt: 1 },
      });
    } catch (error) {
      if (asset) {
        const retry = error.retryable !== false && asset.transcriptAttempts < 5;
        await assets.updateOne({ _id: asset._id, transcriptWorker: worker }, {
          $set: retry
            ? { transcriptRetryAt: new Date(Date.now() + 60_000 * 2 ** asset.transcriptAttempts) }
            : { transcriptStatus: "failed" },
          $unset: { transcriptWorker: 1 },
        }).catch(() => {}); // The lease expires if the database update failed.
      }
      console.warn("[metalworks-visit] Transcription could not be completed");
    } finally {
      working = false;
    }
  }

  if (env.NODE_ENV !== "test" && apiKey) {
    const poll = setInterval(() => {
      if (mongoose.connection.readyState === 1) void processNext();
    }, 10000);
    poll.unref();
  }
  return {
    available: Boolean(apiKey),
    kick: () => { if (env.NODE_ENV !== "test") void processNext(); },
    processNext,
  };
}

export function registerVisitTranscriptionApproval(app, { assets, mongoose, requireAuth, worker, actions, leads }) {
  async function submit(req, res, approved = false) {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    res.set("Cache-Control", "private, no-store");
    const fetchSite = req.headers?.["sec-fetch-site"];
    if (!approved && (!auth.session || (fetchSite && fetchSite !== "same-origin"))) {
      return res.status(403).json({ error: "Confirma este envío desde la ficha del CRM." });
    }
    if (!approved && req.body?.confirm !== "send_full_audio_to_openai") {
      return res.status(428).json({ error: "Confirma que quieres enviar este audio completo a OpenAI para transcribirlo." });
    }
    const { assetId } = req.params;
    const { leadId } = req.body;
    if (!mongoose.Types.ObjectId.isValid(assetId) || !mongoose.Types.ObjectId.isValid(leadId)) {
      return res.status(400).json({ error: "La ficha o el audio no son válidos." });
    }
    if (!worker.available) return res.status(503).json({ error: "La transcripción no está disponible en este momento. El audio sigue guardado." });
    const match = { _id: assetId, leadId, mimeType: /^audio\// };
    try {
      const now = new Date();
      const updated = await assets.updateOne({
        ...match, transcriptStatus: { $in: ["awaiting_approval", "failed", "unavailable"] },
      }, {
        $set: {
          transcriptStatus: "pending", transcriptAttempts: 0, transcriptRetryAt: now,
          visitTranscriptionApprovedAt: now, visitTranscriptionApprovedBy: auth.email,
        },
      });
      if (updated.modifiedCount) {
        worker.kick();
        return res.status(202).json({ status: "pending" });
      }
      const existing = await assets.findOne(match).select("transcriptStatus").lean();
      if (!existing) return res.status(404).json({ error: "No encontré ese audio en esta ficha." });
      return res.json({ status: existing.transcriptStatus || "unavailable" });
    } catch {
      return res.status(503).json({ error: "No pude solicitar la transcripción. El audio sigue en la ficha." });
    }
  }

  app.post("/api/metalworks-crm/assets/:assetId/request-transcript", (req, res) => submit(req, res));
  actions?.post("/assets/:assetId/request-transcript", async ({ assetId }, { leadId }) => {
    if (!worker.available) actions.reject(409, "La transcripción no está disponible.");
    if (typeof leadId !== "string" || !mongoose.Types.ObjectId.isValid(leadId) || !mongoose.Types.ObjectId.isValid(assetId))
      actions.reject(400, "Revisa la ficha y la grabación.");
    const audio = await assets.findOne({ _id: assetId, leadId, mimeType: /^audio\// })
      .select("transcriptStatus fileName uploadedAt sizeBytes").lean();
    const lead = await leads.findById(leadId).select("fullName projectType").lean();
    if (!audio || !lead) actions.reject(404, "El audio no pertenece a esa ficha.");
    if (!["awaiting_approval","failed","unavailable"].includes(audio.transcriptStatus))
      actions.reject(409, "Consulta el estado de la transcripción antes de volver a solicitarla.");
    return { action: "Enviar el audio completo a OpenAI para transcribirlo y guardar el texto en el CRM",
      customer: lead.fullName, project: lead.projectType, assetId, leadId, fileName: audio.fileName,
      uploadedAt: audio.uploadedAt, sizeBytes: audio.sizeBytes, status: audio.transcriptStatus };
  }, (req, res) => submit(req, res, true));
}
