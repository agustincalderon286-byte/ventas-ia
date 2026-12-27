import { METALWORKS_API_V1_PATH } from "./api-keys.js";
import { getMediaKind } from "./media.js";

const sessionPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const legacyAudioPattern = /^Visita-(\d{4}-\d\d-\d\dT\d\d)-(\d\d)-(\d\d)-(\d{3})Z\.(?:m4a|webm|ogg)$/i;
const legacyPhotoPattern = /^Visita-foto-(\d{4}-\d\d-\d\dT\d\d)-(\d\d)-(\d\d)-(\d{3})Z-[0-9a-f]{8}\.jpg$/i;
const maxLegacyOffsetMs = 45 * 60 * 1000;

export function parseVisitCaptureHeaders(headers = {}, kind) {
  const sessionId = headers["x-visit-session-id"];
  const offset = headers["x-visit-offset-ms"];
  if (sessionId === undefined && offset === undefined) return {};
  if (typeof sessionId !== "string" || !sessionPattern.test(sessionId)) return null;

  const visitSessionId = sessionId.toLowerCase();
  if (kind === "audio" && offset === undefined) return { visitSessionId };
  if (kind !== "image" || typeof offset !== "string" || !/^\d+$/.test(offset)) return null;
  const visitOffsetMs = Number(offset);
  return Number.isSafeInteger(visitOffsetMs) ? { visitSessionId, visitOffsetMs } : null;
}

export function visitAssetCapture(doc) {
  return {
    ...(doc.visitSessionId && { visitSessionId: doc.visitSessionId }),
    ...(Number.isSafeInteger(doc.visitOffsetMs) && { visitOffsetMs: doc.visitOffsetMs }),
    ...(doc.audioMoment && { audioMoment: doc.audioMoment }),
  };
}

function filenameTime(pattern, name) {
  const match = pattern.exec(name || "");
  return match ? Date.parse(`${match[1]}:${match[2]}:${match[3]}.${match[4]}Z`) : NaN;
}

function audioMoment(audio, offsetMs, approximate) {
  const audioAssetId = String(audio._id);
  return {
    status: "ready", audioAssetId, offsetMs, approximate,
    audioUrl: `${METALWORKS_API_V1_PATH}assets/${audioAssetId}/content`,
    transcriptUrl: `${METALWORKS_API_V1_PATH}assets/${audioAssetId}/transcript`,
  };
}

export async function resolveVisitAudioMoments(assets, leadId, rows) {
  const photos = rows.filter(row => getMediaKind(row.mimeType) === "image");
  const sessions = [...new Set(photos.filter(row => Number.isSafeInteger(row.visitOffsetMs)).map(row => row.visitSessionId).filter(Boolean))];
  const hasLegacyPhotos = photos.some(row => !row.visitSessionId && legacyPhotoPattern.test(row.fileName));
  const alternatives = [];
  if (sessions.length) alternatives.push({ visitSessionId: { $in: sessions } });
  if (hasLegacyPhotos) alternatives.push({ visitSessionId: { $exists: false }, fileName: legacyAudioPattern });
  if (!alternatives.length) return rows;

  // Look up audio across the lead, including recordings outside the current media page.
  const recordings = await assets.find({ leadId, sourceType: "field_visit_audio", $or: alternatives })
    .select("_id visitSessionId fileName uploadedAt mimeType").lean();
  const audio = recordings.filter(row => getMediaKind(row.mimeType) === "audio");
  const legacy = audio.filter(row => !row.visitSessionId).map(row => ({
    audio: row, start: filenameTime(legacyAudioPattern, row.fileName), end: new Date(row.uploadedAt).getTime(),
  }));

  return rows.map(row => {
    if (!photos.includes(row)) return row;
    if (row.visitSessionId && Number.isSafeInteger(row.visitOffsetMs)) {
      const matches = audio.filter(item => item.visitSessionId === row.visitSessionId);
      return { ...row, audioMoment: matches.length === 1
        ? audioMoment(matches[0], row.visitOffsetMs, false)
        : { status: "pending", offsetMs: row.visitOffsetMs, approximate: false } };
    }
    if (row.visitSessionId) return row;
    const photoTime = filenameTime(legacyPhotoPattern, row.fileName);
    const matches = legacy.filter(item => photoTime >= item.start && photoTime <= item.end
      && photoTime - item.start <= maxLegacyOffsetMs);
    if (matches.length !== 1) return row;
    const [match] = matches;
    return { ...row, audioMoment: audioMoment(match.audio, photoTime - match.start, true) };
  });
}
