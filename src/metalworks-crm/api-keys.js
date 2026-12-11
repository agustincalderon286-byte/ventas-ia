import crypto from "node:crypto";

// Personal API keys for the Chicago Metal Works CRM. Each CRM user creates their own keys
// for their digital assistant. A key acts as its owner: every change it makes is logged
// with the owner's account and the key's name. Only a hash of the key is stored.

export const METALWORKS_API_KEY_PREFIX = "cmw_";
export const METALWORKS_API_V1_PATH = "/api/metalworks-crm/v1/";
export const METALWORKS_API_MAX_ACTIVE_KEYS_PER_USER = 5;
export const METALWORKS_API_REQUESTS_PER_MINUTE = 120;

const LAST_USED_WRITE_INTERVAL_MS = 60 * 1000;

export function createMetalworksApiKeyToken() {
  return `${METALWORKS_API_KEY_PREFIX}${crypto.randomBytes(32).toString("base64url")}`;
}

export function hashMetalworksApiKey(token = "") {
  return crypto.createHash("sha256").update(String(token || "")).digest("hex");
}

// What the CRM shows so a person can tell their keys apart without exposing them.
export function displayMetalworksApiKeyPrefix(token = "") {
  return `${String(token || "").slice(0, METALWORKS_API_KEY_PREFIX.length + 6)}…`;
}

export function readBearerToken(header = "") {
  const match = /^Bearer\s+(\S+)\s*$/i.exec(String(header || "").trim());
  return match ? match[1] : "";
}

export function requestUsesBearerToken(req) {
  return /^Bearer\s/i.test(String(req?.headers?.authorization || "").trim());
}

export function isMetalworksApiV1Path(req) {
  const path = String(req?.originalUrl || req?.url || "").split("?")[0];
  return path.startsWith(METALWORKS_API_V1_PATH);
}

export function getMetalworksApiKeyModel(mongoose) {
  if (mongoose.models.MetalworksCrmApiKey) {
    return mongoose.models.MetalworksCrmApiKey;
  }

  const schema = new mongoose.Schema(
    {
      ownerEmail: { type: String, required: true, index: true },
      label: { type: String, required: true },
      displayPrefix: String,
      keyHash: { type: String, required: true, unique: true },
      // The owner's password version when the key was made: changing the password ends it.
      credentialVersion: { type: String, default: "" },
      createdAt: { type: Date, default: Date.now },
      lastUsedAt: Date,
      revokedAt: Date,
      revokedByEmail: String,
    },
    { versionKey: false },
  );

  return mongoose.model("MetalworksCrmApiKey", schema);
}

export function cleanMetalworksApiKey(doc) {
  if (!doc) {
    return null;
  }

  return {
    id: String(doc._id),
    label: doc.label || "",
    displayPrefix: doc.displayPrefix || "",
    ownerEmail: doc.ownerEmail || "",
    createdAt: doc.createdAt ? new Date(doc.createdAt).toISOString() : "",
    lastUsedAt: doc.lastUsedAt ? new Date(doc.lastUsedAt).toISOString() : "",
    revokedAt: doc.revokedAt ? new Date(doc.revokedAt).toISOString() : "",
    active: !doc.revokedAt,
  };
}

// Requests per key per minute, kept in memory (one server instance).
export function createMetalworksApiRateLimiter({ limit = METALWORKS_API_REQUESTS_PER_MINUTE } = {}) {
  const windows = new Map();

  return function consume(keyId, now = Date.now()) {
    const minute = Math.floor(now / 60000);
    const previous = windows.get(keyId);
    const entry = previous && previous.minute === minute ? previous : { minute, count: 0 };

    if (entry.count >= limit) {
      return { allowed: false, retryAfterSeconds: 60 - Math.floor((now % 60000) / 1000) };
    }

    entry.count += 1;
    windows.set(keyId, entry);

    if (windows.size > 1000) {
      for (const [id, value] of windows.entries()) {
        if (value.minute !== minute) {
          windows.delete(id);
        }
      }
    }

    return { allowed: true };
  };
}

// Checks a Bearer key. Returns { ok: true, auth } or { ok: false, status, code, error }.
export async function authenticateMetalworksApiKey({
  req,
  ApiKey,
  getAllowedEmails,
  normalizeEmail,
  getCredentialVersion = async () => "",
  rateLimiter,
  now = new Date(),
}) {
  if (!isMetalworksApiV1Path(req)) {
    return {
      ok: false,
      status: 403,
      code: "api_key_wrong_path",
      error: `Las claves API solo funcionan en ${METALWORKS_API_V1_PATH}.`,
    };
  }

  const token = readBearerToken(req.headers?.authorization);

  if (!token || !token.startsWith(METALWORKS_API_KEY_PREFIX)) {
    return { ok: false, status: 401, code: "api_key_invalid", error: "Clave API invalida." };
  }

  const keyDoc = await ApiKey.findOne({ keyHash: hashMetalworksApiKey(token) });

  if (!keyDoc || keyDoc.revokedAt) {
    return { ok: false, status: 401, code: "api_key_invalid", error: "Clave API invalida o revocada." };
  }

  const ownerEmail = normalizeEmail(keyDoc.ownerEmail || "");

  // A key stops working as soon as its owner loses access to the CRM.
  const allowedEmails = new Set(getAllowedEmails().map((email) => normalizeEmail(email)));

  if (!ownerEmail || !allowedEmails.has(ownerEmail)) {
    return { ok: false, status: 401, code: "api_key_owner_disabled", error: "El dueno de esta clave ya no tiene acceso al CRM." };
  }

  // Like a session, a key stops working when its owner changes or recovers the password.
  if ((keyDoc.credentialVersion || "") !== ((await getCredentialVersion(ownerEmail)) || "")) {
    return { ok: false, status: 401, code: "api_key_password_changed", error: "El dueno cambio su contrasena. Hay que crear una clave nueva." };
  }

  const rate = rateLimiter ? rateLimiter(String(keyDoc._id), now.getTime()) : { allowed: true };

  if (!rate.allowed) {
    return {
      ok: false,
      status: 429,
      code: "rate_limited",
      error: "Demasiadas peticiones con esta clave. Espera un minuto.",
      retryAfterSeconds: rate.retryAfterSeconds,
    };
  }

  if (!keyDoc.lastUsedAt || now.getTime() - new Date(keyDoc.lastUsedAt).getTime() > LAST_USED_WRITE_INTERVAL_MS) {
    keyDoc.lastUsedAt = now;
    keyDoc.save().catch((error) => {
      console.error("Error saving Metal Works API key use:", error.message);
    });
  }

  return {
    ok: true,
    auth: {
      email: ownerEmail,
      via: "api_key",
      apiKeyId: String(keyDoc._id),
      apiKeyLabel: keyDoc.label || "",
    },
  };
}
