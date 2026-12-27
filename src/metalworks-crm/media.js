import { randomBytes } from "node:crypto";

import { DeleteObjectCommand, GetObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";

// Photos stay in MongoDB like the ones uploaded from the CRM screen. Videos are too big
// for a database document, so they go to Cloudflare R2 and the CRM hands out short links.
export const METALWORKS_MEDIA_IMAGE_MAX_BYTES = 8 * 1024 * 1024;
export const METALWORKS_MEDIA_AUDIO_MAX_BYTES = 12 * 1024 * 1024;
export const METALWORKS_MEDIA_VIDEO_MAX_BYTES = 100 * 1024 * 1024;
export const METALWORKS_MEDIA_LINK_SECONDS = 300;
export const METALWORKS_MEDIA_DEFAULT_BUCKET = "metalworks-crm-media";

const IMAGE_TYPES = new Map([
  ["image/jpeg", "image/jpeg"],
  ["image/jpg", "image/jpeg"],
  ["image/png", "image/png"],
  ["image/webp", "image/webp"],
  ["image/gif", "image/gif"],
  ["image/heic", "image/heic"],
  ["image/heif", "image/heif"],
]);

const VIDEO_TYPES = new Map([
  ["video/mp4", "video/mp4"],
  ["video/quicktime", "video/quicktime"],
  ["video/webm", "video/webm"],
  ["video/3gpp", "video/3gpp"],
  ["video/x-m4v", "video/x-m4v"],
]);

const AUDIO_TYPES = new Map([
  ["audio/mp4", "audio/mp4"],
  ["audio/m4a", "audio/mp4"],
  ["audio/x-m4a", "audio/mp4"],
  ["audio/webm", "audio/webm"],
  ["audio/ogg", "audio/ogg"],
  ["audio/mpeg", "audio/mpeg"],
  ["audio/wav", "audio/wav"],
  ["audio/x-wav", "audio/wav"],
  ["audio/flac", "audio/flac"],
]);

export const METALWORKS_MEDIA_ACCEPTED_TYPES = [...new Set([...IMAGE_TYPES.values(), ...VIDEO_TYPES.values(), ...AUDIO_TYPES.values()])];

export function classifyMediaType(value = "") {
  const type = String(value || "").split(";")[0].trim().toLowerCase();

  if (IMAGE_TYPES.has(type)) {
    return { mimeType: IMAGE_TYPES.get(type), kind: "image", maxBytes: METALWORKS_MEDIA_IMAGE_MAX_BYTES };
  }

  if (VIDEO_TYPES.has(type)) {
    return { mimeType: VIDEO_TYPES.get(type), kind: "video", maxBytes: METALWORKS_MEDIA_VIDEO_MAX_BYTES };
  }

  if (AUDIO_TYPES.has(type)) {
    return { mimeType: AUDIO_TYPES.get(type), kind: "audio", maxBytes: METALWORKS_MEDIA_AUDIO_MAX_BYTES };
  }

  return null;
}

export function getMediaKind(mimeType = "") {
  return classifyMediaType(mimeType)?.kind || "image";
}

export function cleanMediaFileName(value = "", fallback = "archivo") {
  const name = String(value || "")
    .replace(/[\u0000-\u001f\u007f]/g, "")
    .replace(/[/\\?%*:|"<>]/g, "-")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 120);
  return name || fallback;
}

export function decodeFileNameHeader(value = "") {
  const raw = String(value || "");

  try {
    return decodeURIComponent(raw);
  } catch {
    return raw;
  }
}

export function parseMediaDataUrl(dataUrl = "") {
  const match = String(dataUrl || "").trim().match(/^data:([^;,]+);base64,([A-Za-z0-9+/=\s]+)$/i);

  if (!match) {
    return null;
  }

  const type = classifyMediaType(match[1]);

  if (!type) {
    return { unsupportedType: match[1] };
  }

  return { ...type, buffer: Buffer.from(match[2].replace(/\s+/g, ""), "base64") };
}

export function buildMediaKey(leadId = "", fileName = "", now = new Date()) {
  const safeName = cleanMediaFileName(fileName, "video")
    .replace(/[^A-Za-z0-9._-]+/g, "-")
    .replace(/-+/g, "-")
    .slice(-80);
  return `leads/${String(leadId)}/${now.getTime()}-${randomBytes(6).toString("hex")}-${safeName}`;
}

// Reads a raw request body into memory, refusing anything over the limit.
export function readRequestBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let failed = false;

    req.on("data", (chunk) => {
      if (failed) return;
      size += chunk.length;

      if (size > limit) {
        failed = true;
        const error = new Error("too_large");
        error.code = "too_large";
        reject(error);
        return;
      }

      chunks.push(chunk);
    });
    req.on("end", () => {
      if (!failed) resolve(Buffer.concat(chunks));
    });
    req.on("error", (error) => {
      if (!failed) {
        failed = true;
        reject(error);
      }
    });
  });
}

export function createMetalworksMediaStore(env = process.env, { client: injectedClient = null } = {}) {
  const accountId = String(env.METALWORKS_MEDIA_R2_ACCOUNT_ID || env.TEC_AUDIO_R2_ACCOUNT_ID || "").trim();
  const accessKeyId = String(env.METALWORKS_MEDIA_R2_ACCESS_KEY_ID || "").trim();
  const secretAccessKey = String(env.METALWORKS_MEDIA_R2_SECRET_ACCESS_KEY || "").trim();
  const bucket = String(env.METALWORKS_MEDIA_R2_BUCKET || METALWORKS_MEDIA_DEFAULT_BUCKET).trim();

  if (!injectedClient && (!/^[a-f0-9]{32}$/.test(accountId) || !accessKeyId || !secretAccessKey)) {
    return null;
  }

  const client =
    injectedClient ||
    new S3Client({
      endpoint: `https://${accountId}.r2.cloudflarestorage.com`,
      region: "auto",
      credentials: { accessKeyId, secretAccessKey },
      forcePathStyle: true,
      requestChecksumCalculation: "WHEN_REQUIRED",
      responseChecksumValidation: "WHEN_REQUIRED",
    });

  return {
    bucket,
    async put({ key, body, contentLength, contentType }) {
      await client.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ContentLength: contentLength, ContentType: contentType }),
      );
    },
    async signedUrl(key, { fileName = "", contentType = "" } = {}) {
      return getSignedUrl(
        client,
        new GetObjectCommand({
          Bucket: bucket,
          Key: key,
          ResponseContentType: contentType || undefined,
          ResponseContentDisposition: `inline; filename="${cleanMediaFileName(fileName, "video").replace(/[^\x20-\x7e]/g, "_")}"`,
        }),
        { expiresIn: METALWORKS_MEDIA_LINK_SECONDS },
      );
    },
    async remove(key) {
      await client.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
    },
  };
}
