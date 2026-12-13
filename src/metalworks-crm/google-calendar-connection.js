// Reconnect the Metal Works CRM to Google Calendar from the CRM itself.
// The refresh token is kept encrypted in Mongo, so a revoked token can be replaced
// by signing in again instead of editing Render environment variables.
import { createCipheriv, createDecipheriv, createHash, randomBytes } from "node:crypto";
import { METALWORKS_CRM_HOST, METALWORKS_CRM_ORIGIN } from "./origin.js";

export const METALWORKS_CALENDAR_SCOPE = "https://www.googleapis.com/auth/calendar.events";
const GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token";
const STATE_TTL_MS = 10 * 60 * 1000;
export const CALLBACK_PATH = "/api/metalworks-crm/google-calendar/callback";
export const CONNECT_PATH = "/api/metalworks-crm/google-calendar/connect";

export function resolveConnectionKey(env = process.env) {
  const raw = env.METALWORKS_GOOGLE_CALENDAR_ENCRYPTION_KEY || env.COACH_GMAIL_ENCRYPTION_KEY || "";
  const key = Buffer.from(String(raw), "base64");
  return key.length === 32 ? key : null;
}

export function resolveRedirectUri(env = process.env) {
  const base = env.METALWORKS_GOOGLE_CALENDAR_REDIRECT_ORIGIN || env.APP_BASE_URL || "https://totalelitecoaching.com";
  return new URL(CALLBACK_PATH, new URL(base).origin).toString();
}

export function encryptSecret(key, text) {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  const data = Buffer.concat([cipher.update(String(text), "utf8"), cipher.final()]);
  return [iv, cipher.getAuthTag(), data].map((part) => part.toString("base64")).join(".");
}

export function decryptSecret(key, payload) {
  const [iv, tag, data] = String(payload || "").split(".").map((part) => Buffer.from(part, "base64"));
  const decipher = createDecipheriv("aes-256-gcm", key, iv);
  decipher.setAuthTag(tag);
  return Buffer.concat([decipher.update(data), decipher.final()]).toString("utf8");
}

const base64Url = (buffer) => buffer.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");

export function createConnectionStateStore({ now = Date.now } = {}) {
  const pending = new Map();
  const sweep = () => {
    const limit = now() - STATE_TTL_MS;
    for (const [state, entry] of pending) {
      if (entry.createdAt < limit) pending.delete(state);
    }
  };
  return {
    create(startedBy = "", returnToChicago = false) {
      sweep();
      const state = base64Url(randomBytes(24));
      const verifier = base64Url(randomBytes(48));
      pending.set(state, { verifier, startedBy, returnToChicago, createdAt: now() });
      return { state, verifier, challenge: base64Url(createHash("sha256").update(verifier).digest()) };
    },
    take(state = "") {
      sweep();
      const entry = pending.get(String(state));
      pending.delete(String(state));
      return entry || null;
    },
  };
}

export function buildGoogleCalendarAuthUrl({ clientId, redirectUri, state, challenge }) {
  const url = new URL(GOOGLE_AUTH_URL);
  url.search = new URLSearchParams({
    client_id: clientId,
    redirect_uri: redirectUri,
    response_type: "code",
    scope: ["openid", "email", METALWORKS_CALENDAR_SCOPE].join(" "),
    access_type: "offline",
    prompt: "consent",
    include_granted_scopes: "false",
    state,
    code_challenge: challenge,
    code_challenge_method: "S256",
  }).toString();
  return url.toString();
}

function readGoogleEmail(idToken = "") {
  try {
    const payload = JSON.parse(Buffer.from(String(idToken).split(".")[1] || "", "base64url").toString("utf8"));
    return typeof payload.email === "string" ? payload.email.slice(0, 160) : "";
  } catch {
    return "";
  }
}

export async function exchangeGoogleCalendarCode({ clientId, clientSecret, redirectUri, code, verifier }, fetcher = fetch) {
  const response = await fetcher(GOOGLE_TOKEN_URL, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      client_id: clientId,
      client_secret: clientSecret,
      code,
      code_verifier: verifier,
      redirect_uri: redirectUri,
      grant_type: "authorization_code",
    }),
  });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok || !payload.refresh_token) {
    const reason = payload.error_description || payload.error || "Google no devolvió el permiso.";
    throw new Error(payload.refresh_token ? reason : `${reason} (sin permiso de larga duración)`);
  }
  const scopes = String(payload.scope || "").split(" ");
  if (!scopes.includes(METALWORKS_CALENDAR_SCOPE)) {
    throw new Error("Falta marcar el permiso de Google Calendar.");
  }
  return { refreshToken: payload.refresh_token, email: readGoogleEmail(payload.id_token) };
}

// Holds the stored connection in memory so the sync code can stay synchronous.
export function createGoogleCalendarConnectionStore({ Model = null, key = resolveConnectionKey() } = {}) {
  let cached = null;
  let loading = null;

  async function load() {
    if (!Model?.findById || !key) return null;
    const query = Model.findById("default");
    const doc = typeof query?.lean === "function" ? await query.lean() : await query;
    if (!doc?.refreshTokenEncrypted) {
      cached = null;
      return null;
    }
    try {
      cached = {
        refreshToken: decryptSecret(key, doc.refreshTokenEncrypted),
        email: doc.email || "",
        connectedAt: doc.connectedAt || null,
        connectedBy: doc.connectedBy || "",
      };
    } catch {
      cached = null;
    }
    return cached;
  }

  return {
    get ready() {
      return Boolean(Model && key);
    },
    current() {
      return cached;
    },
    async ensureLoaded() {
      if (cached || !Model || !key) return cached;
      loading ||= load().catch(() => null).finally(() => {
        loading = null;
      });
      return loading;
    },
    async save({ refreshToken, email = "", connectedBy = "" }) {
      if (!Model || !key) throw new Error("No hay dónde guardar la conexión de Google.");
      const connectedAt = new Date();
      await Model.findByIdAndUpdate(
        "default",
        { refreshTokenEncrypted: encryptSecret(key, refreshToken), email, connectedBy, connectedAt },
        { upsert: true, new: true, setDefaultsOnInsert: true },
      );
      cached = { refreshToken, email, connectedAt, connectedBy };
      return cached;
    },
  };
}

function escapeHtml(value = "") {
  return String(value).replace(/[&<>"']/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
}

function resultPage(res, status, title, body, returnToChicago = false) {
  const returnPath = returnToChicago ? `${METALWORKS_CRM_ORIGIN}/metalworks-crm/` : "/metalworks-crm/";
  res.status(status).type("html").send(`<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" /><title>${escapeHtml(title)}</title>
<style>body{font-family:-apple-system,Segoe UI,sans-serif;background:#eef3f8;color:#182433;display:grid;place-items:center;min-height:100vh;margin:0;padding:24px}
main{max-width:460px;background:#fff;border-radius:20px;padding:28px;box-shadow:0 20px 50px rgba(20,38,61,.12)}
h1{font-size:1.4rem;margin:0 0 10px}p{line-height:1.5;color:#4b5d70}a{display:inline-block;margin-top:14px;padding:12px 18px;border-radius:12px;background:#274c77;color:#fff;text-decoration:none;font-weight:700}</style>
</head><body><main><h1>${escapeHtml(title)}</h1><p>${escapeHtml(body)}</p><a href="${returnPath}">Volver al CRM</a></main></body></html>`);
}

export function registerMetalworksGoogleCalendarConnectionRoutes(
  app,
  {
    requireAuth,
    connectionStore,
    getClientConfig = () => ({
      clientId: String(process.env.GOOGLE_CALENDAR_CLIENT_ID || "").trim(),
      clientSecret: String(process.env.GOOGLE_CALENDAR_CLIENT_SECRET || "").trim(),
    }),
    redirectUri = resolveRedirectUri(),
    states = createConnectionStateStore(),
    exchange = exchangeGoogleCalendarCode,
    onConnected = async () => {},
  },
) {
  app.get(CONNECT_PATH, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const { clientId, clientSecret } = getClientConfig();
    if (!clientId || !clientSecret) {
      return resultPage(res, 503, "Falta la app de Google", "El servidor no tiene GOOGLE_CALENDAR_CLIENT_ID y GOOGLE_CALENDAR_CLIENT_SECRET.");
    }
    if (!connectionStore?.ready) {
      return resultPage(res, 503, "Falta la llave para guardar", "El servidor no tiene la llave para guardar el permiso de Google cifrado.");
    }

    const startedBy = String(auth.email || auth.profile?.email || auth.displayName || "").slice(0, 160);
    const { state, challenge } = states.create(startedBy, req.hostname === METALWORKS_CRM_HOST);
    res.redirect(buildGoogleCalendarAuthUrl({ clientId, redirectUri, state, challenge }));
  });

  app.get(CALLBACK_PATH, async (req, res) => {
    const entry = states.take(req.query?.state);
    if (!entry) {
      return resultPage(res, 400, "El enlace ya venció", "Vuelve al CRM y toca otra vez «Conectar Google Calendar».");
    }
    if (req.query?.error) {
      return resultPage(res, 400, "Google no dio el permiso", `Google respondió: ${String(req.query.error).slice(0, 80)}.`, entry.returnToChicago);
    }

    const { clientId, clientSecret } = getClientConfig();
    try {
      const { refreshToken, email } = await exchange({
        clientId,
        clientSecret,
        redirectUri,
        code: String(req.query?.code || ""),
        verifier: entry.verifier,
      });
      await connectionStore.save({ refreshToken, email, connectedBy: entry.startedBy });
      await onConnected({ email, connectedBy: entry.startedBy });
      return resultPage(
        res,
        200,
        "Google Calendar conectado",
        email ? `Las citas del CRM se copian otra vez al calendario usando la cuenta ${email}.` : "Las citas del CRM se copian otra vez a Google Calendar.",
        entry.returnToChicago,
      );
    } catch (error) {
      return resultPage(res, 502, "No se pudo conectar", String(error?.message || "Error de Google.").slice(0, 200), entry.returnToChicago);
    }
  });
}
