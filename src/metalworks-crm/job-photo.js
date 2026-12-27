import { createHash } from "node:crypto";
import sharp from "sharp";
import { METALWORKS_API_V1_PATH } from "./api-keys.js";
import { classifyMediaType, METALWORKS_MEDIA_IMAGE_MAX_BYTES } from "./media.js";

export function jobPhotoInfo(lead) {
  const id = lead.jobPhotoId;
  if (!id) return null;
  return {
    id,
    assetId: id.startsWith("sms-") ? null : id,
    thumbnailUrl: `${METALWORKS_API_V1_PATH}leads/${lead._id}/job-photo/${id}`,
  };
}

// Imported SMS links predate the persistent asset IDs used by Twilio.
function smsPhotoUrl(value) {
  if (typeof value !== "string" || !URL.canParse(value)) return "";
  const url = new URL(value);
  if (url.origin !== "https://media.plivo.com" || url.username || url.password) return "";
  return url.href;
}

async function hasSmsPhoto(lead, activities, url) {
  for (const match of String(lead.details || "").matchAll(/^Media:\s*(https:\/\/[^\s]+)/gim)) {
    if (smsPhotoUrl(match[1]) === url) return true;
  }
  return activities.exists({ leadId: lead._id, activityType: "searchkings_sms", "meta.mediaUrls": url });
}

async function readSmsPhoto(url, fetchImpl) {
  const response = await fetchImpl(url, { redirect: "error", signal: AbortSignal.timeout(12000) });
  const type = classifyMediaType(response.headers.get("content-type"));
  if (!response.ok || type?.kind !== "image") {
    await response.body?.cancel();
    throw new Error("Invalid SMS photo");
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of response.body) {
    size += chunk.length;
    if (size > METALWORKS_MEDIA_IMAGE_MAX_BYTES) throw new Error("SMS photo too large");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

async function makeThumbnail(bytes) {
  const input = sharp(bytes, { limitInputPixels: 60_000_000 });
  const { format } = await input.metadata();
  if (!["jpeg", "png", "webp", "gif", "heif"].includes(format)) throw new Error("Invalid image");
  return input.rotate().resize(200, 200, { fit: "cover" }).jpeg({ quality: 84 }).toBuffer();
}

// Both merge paths keep the destination's choice first. Thumbnail bytes aren't selected on normal reads.
export async function inheritJobPhoto(leads, destination, sources) {
  if (destination.jobPhotoId) return;
  const donor = sources.find(lead => lead.jobPhotoId);
  if (!donor) return;
  const photo = await leads.findById(donor._id).select("jobPhotoId +jobPhotoThumbnail");
  if (photo?.jobPhotoId && photo.jobPhotoThumbnail?.length) {
    destination.jobPhotoId = photo.jobPhotoId;
    destination.jobPhotoThumbnail = photo.jobPhotoThumbnail;
  }
}

export function registerJobPhotoRoutes(app, {
  requireAuth, loadLeadOr404, isValidId, apiError, appendActivity, onJobPhotoChanged,
  MetalworksLead, MetalworksLeadAsset, MetalworksLeadActivity, fetchImpl = fetch,
}) {
  const path = METALWORKS_API_V1_PATH + "leads/:leadId/job-photo";

  app.get(path + "/:photoId", async (req, res) => {
    if (!await requireAuth(req, res)) return;
    res.set("Cache-Control", "private, no-store");
    const { leadId, photoId } = req.params;
    if (!isValidId(leadId)) return apiError(res, 400, "invalid_lead_id", "ID de lead inválido.");
    const lead = await MetalworksLead.findOne({ _id: leadId, jobPhotoId: photoId })
      .select("_id +jobPhotoThumbnail");
    if (!lead?.jobPhotoThumbnail?.length) return apiError(res, 404, "photo_missing", "Foto no disponible.");
    return res.type("image/jpeg").send(lead.jobPhotoThumbnail);
  });

  app.post(path, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    const lead = await loadLeadOr404(req, res);
    if (!lead) return;
    const { assetId, smsUrl, clear, previousId } = req.body || {};
    const url = smsPhotoUrl(smsUrl);
    const validAsset = typeof assetId === "string" && isValidId(assetId);
    const choices = [assetId, smsUrl, clear].filter(value => value !== undefined);
    if (choices.length !== 1 || (!validAsset && !url && clear !== true)) {
      return apiError(res, 422, "invalid_photo", "Elige una foto de la ficha o usa clear para volver a las iniciales.");
    }
    const current = lead.jobPhotoId || null;
    let next = null;
    if (validAsset) next = assetId.toLowerCase();
    if (url) next = "sms-" + createHash("sha256").update(url).digest("hex");
    if (next === current) return res.json({ ok: true, jobPhoto: jobPhotoInfo(lead) });
    const conflict = () => apiError(res, 409, "photo_changed", "Ya cambió la foto. Actualiza la ficha antes de elegir otra.");
    if (previousId !== undefined && current !== previousId) return conflict();

    let thumbnail;
    if (next) {
      let asset;
      if (validAsset) {
        asset = await MetalworksLeadAsset.findOne({ _id: next, leadId: lead._id }).select("fileData mimeType");
        if (!asset || classifyMediaType(asset.mimeType)?.kind !== "image") {
          return apiError(res, 422, "invalid_photo", "Elige una imagen que pertenezca a esta ficha.");
        }
      } else if (!await hasSmsPhoto(lead, MetalworksLeadActivity, url)) {
        return apiError(res, 422, "invalid_photo", "La foto de SMS debe pertenecer a esta ficha.");
      }
      try {
        thumbnail = await makeThumbnail(asset ? asset.fileData : await readSmsPhoto(url, fetchImpl));
      } catch {
        return apiError(res, 422, "photo_unavailable", "No pude abrir esa imagen. Prueba con otra foto del trabajo.");
      }
    }

    const change = next
      ? { $set: { jobPhotoId: next, jobPhotoThumbnail: thumbnail } }
      : { $unset: { jobPhotoId: 1, jobPhotoThumbnail: 1 } };
    const result = await MetalworksLead.updateOne({ _id: lead._id, jobPhotoId: current }, change);
    if (!result.matchedCount) return conflict();
    const jobPhoto = jobPhotoInfo({ _id: lead._id, jobPhotoId: next });
    if (auth.apiKeyId) onJobPhotoChanged?.();
    await appendActivity({
      leadId: lead._id, activityType: "job_photo_changed",
      title: next ? "Foto del trabajo elegida para la ficha" : "Se restauraron las iniciales",
      meta: { adminEmail: auth.email, jobPhotoId: next, previousId: current }, req,
    });
    return res.json({ ok: true, jobPhoto });
  });
}
