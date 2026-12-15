import { createHash, timingSafeEqual } from "node:crypto";

const recipientMatchMs = 90_000;
const estimatedMatchMs = 4 * 60_000;
const maxTranscriptBytes = 256 * 1024;
const route = "/webhooks/metalworks-crm/sofia-transcripts";

function hash(value) {
  return createHash("sha256").update(value).digest();
}

function text(value) {
  if (typeof value !== "string") return "";
  const result = value.replace(/\r\n?/g, "\n").replace(/\u0000/g, "").trim();
  return /^\{\{[^{}]+\}\}$/.test(result) ? "" : result;
}

function timestamp(value) {
  if (typeof value === "number" || /^\d{10}(?:\d{3})?$/.test(text(value))) {
    const stamp = Number(value);
    return Number.isFinite(stamp) ? stamp * (stamp < 10 ** 12 ? 1_000 : 1) : null;
  }
  const input = text(value);
  // A date without an offset isn't safe to compare with the Twilio timestamps.
  if (!/^\d{4}-\d{2}-\d{2}T.+(?:Z|[+-]\d{2}:?\d{2})$/i.test(input)) return null;
  const stamp = Date.parse(input);
  return Number.isFinite(stamp) ? stamp : null;
}

function durationSeconds(value) {
  const raw = String(value ?? "").trim();
  const clock = raw.match(/^(?:(\d{1,2}):)?(\d{1,2}):(\d{2})$/);
  const seconds = clock
    ? Number(clock[1] || 0) * 3600 + Number(clock[2]) * 60 + Number(clock[3])
    : Number(raw.match(/^(\d{1,5})(?:\.\d+)?(?:\s*(?:s|sec|seconds?))?$/i)?.[1]);
  return seconds > 0 && seconds <= 7_200 ? seconds : null;
}

function parseRecap(body, normalizePhone, now) {
  // HighLevel adds custom fields to its normal contact payload.
  const values = body?.customData && typeof body.customData === "object" ? body.customData : body;
  const phone = normalizePhone(text(values?.from) || text(body?.phone) || text(body?.contact?.phone));
  const transcript = text(values?.transcript);
  if (!phone || !transcript || Buffer.byteLength(transcript) > maxTranscriptBytes) return null;
  const summary = text(values.summary).slice(0, 12_000);
  const startedAt = timestamp(values.startedAt);
  const endedAt = timestamp(values.endedAt);
  const duration = durationSeconds(values.duration);
  const approximate = startedAt === null;
  if (approximate && duration === null) return null;

  const start = startedAt ?? ((endedAt ?? now) - duration * 1_000);
  if (start > now + 60_000) return null;
  const key = hash(JSON.stringify([phone, startedAt, endedAt, duration, transcript])).toString("hex");
  return { phone, transcript, summary, start, approximate, duration, key, to: text(values.to) };
}

function matchCall(candidates, recap) {
  // For calls made before we recorded the transfer time, allow for the first ring to Rigo.
  const ranked = candidates.map((call) => ({
    call,
    delta: Math.abs(new Date(call.receptionistRoutedAt ?? call.createdAt).getTime()
      + (call.receptionistRoutedAt ? 0 : 25_000) - recap.start),
  })).filter(({ delta }) => delta <= (recap.approximate ? estimatedMatchMs : recipientMatchMs))
    .sort((a, b) => a.delta - b.delta);
  const [best, second] = ranked;
  if (!best || (second && (recap.approximate || second.delta - best.delta < 10_000))) return null;
  return best.call;
}

export function registerSofiaTranscriptWebhook(app, {
  calls, appendActivity, normalizePhone, receptionistPhone, token, clock = Date.now, onTranscript,
}) {
  const secret = typeof token === "string" && token.length >= 32 ? hash(token) : null;

  app.post(route, async (req, res) => {
    if (!secret || !receptionistPhone) return res.sendStatus(503);
    const supplied = req.get("x-cmw-sofia-key");
    if (!supplied || !timingSafeEqual(secret, hash(supplied))) return res.sendStatus(403);

    const recap = parseRecap(req.body, normalizePhone, clock());
    if (!recap || (recap.to && normalizePhone(recap.to) !== receptionistPhone)) {
      return res.status(422).json({ ok: false, error: "invalid_receptionist_recap" });
    }

    try {
      let call = await calls.findOne({ receptionistTranscriptKey: recap.key }).lean();
      const duplicate = Boolean(call);
      if (!call) {
        const window = recap.approximate ? estimatedMatchMs : recipientMatchMs;
        const candidates = await calls.find({
          phone: recap.phone,
          receptionist: { $in: ["transferred", "answered"] },
          leadId: { $exists: true, $ne: null },
          createdAt: { $gte: new Date(recap.start - window - 30_000), $lte: new Date(recap.start + 60_000) },
        }).sort({ createdAt: -1 }).limit(12).lean();
        const target = matchCall(candidates, recap);
        if (!target) return res.status(409).json({ ok: false, error: "receptionist_call_not_matched" });

        call = await calls.findOneAndUpdate({
          _id: target._id,
          receptionistTranscriptKey: { $exists: false },
          transcript: { $in: [null, ""] },
        }, { $set: {
          receptionistTranscriptKey: recap.key,
          transcript: recap.transcript,
          summary: recap.summary,
          ...(recap.duration ? { receptionistDuration: recap.duration } : {}),
        } }, { new: true }).lean();
        call ||= await calls.findOne({ receptionistTranscriptKey: recap.key }).lean();
        if (!call) return res.status(409).json({ ok: false, error: "receptionist_call_already_has_transcript" });
      }

      await appendActivity({
        leadId: call.leadId,
        activityType: "customer_call",
        externalEventKey: `highlevel:sofia-transcript:${call._id}`,
        title: "Llamada atendida por Sofía",
        body: recap.summary || "La transcripción completa está en la conversación del lead.",
        meta: { provider: "highlevel", callId: call._id, transcriptAvailable: true },
      });
      // Alert the team once, when Sofia's summary first arrives; a repeated recap stays quiet.
      if (!duplicate) onTranscript?.({ leadId: String(call.leadId), callId: call._id, summary: recap.summary });
      return res.json({ ok: true, duplicate, leadId: String(call.leadId), callId: call._id });
    } catch {
      console.warn("[metalworks-customer-calls] Could not save Sofia's transcript");
      return res.status(503).json({ ok: false, error: "receptionist_recap_unavailable" });
    }
  });
}
