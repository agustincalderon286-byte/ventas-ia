import { randomBytes, createHash } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import {
  generateAuthenticationOptions, generateRegistrationOptions,
  verifyAuthenticationResponse, verifyRegistrationResponse,
} from "@simplewebauthn/server";
import { METALWORKS_CRM_HOST as rpID, METALWORKS_CRM_ORIGIN as origin } from "./origin.js";

const base = "/api/metalworks-crm/passkeys";
const cookie = "__Host-cmw-proof";
const life = 120000;
const hash = value => createHash("sha256").update(value).digest("hex");
const handle = email => createHash("sha256").update("cmw:" + email).digest();
const bundle = path.resolve(path.dirname(createRequire(import.meta.url).resolve("@simplewebauthn/browser")),
  "../dist/bundle/index.umd.min.js");

export function registerMobileAccess(app, deps) {
  const { mongoose, getAuth, getAllowedEmails, metalworksCrmConfigured, getManagedCredentials,
    createSession, verifyPassword, parseCookies } = deps;
  const Key = mongoose.models.CmwPasskey || mongoose.model("CmwPasskey", new mongoose.Schema({
    _id: String, email: String, version: String, publicKey: String, counter: Number,
    transports: [String], created: Date,
  }));
  const Proof = mongoose.models.CmwProof || mongoose.model("CmwProof", new mongoose.Schema({
    _id: String, challenge: String, kind: String, session: String, expires: { type: Date, expires: 0 },
  }));
  app.get("/metalworks-crm/webauthn.js", (_, res) => res.sendFile(bundle));

  // Bound anonymous challenge creation, independently of the password lockout.
  const limits = new Map();
  function route(name, handler) {
    app.post(base + "/" + name, async (req, res) => {
      res.set("Cache-Control", "no-store");
      const deny = () => res.status(403).json({ error: "No se pudo verificar el acceso. Usa tu contraseña." });
      if (req.hostname !== rpID || req.headers.origin !== origin || req.headers.authorization ||
          !metalworksCrmConfigured() || !req.is("application/json")) return deny();
      if (name === "login") {
        const now = Date.now();
        if (limits.size > 1000) for (const [ip, state] of limits) if (state.until <= now) limits.delete(ip);
        const ip = req.ip;
        let window = limits.get(ip);
        if (!window || window.until <= now) {
          window = { until: now + 60000, count: 0 };
          limits.set(ip, window);
        }
        if (++window.count > 30) return res.status(429).json({ error: "Vuelve a intentar en un minuto." });
      }
      try {
        return await handler(req, res, deny);
      } catch {
        return deny();
      }
    });
  }
  async function issue(res, options, kind, session = "") {
    const nonce = randomBytes(32).toString("hex");
    await Proof.create({ _id: hash(nonce), kind, session, challenge: options.challenge,
      expires: new Date(Date.now() + life) });
    res.cookie(cookie, nonce, { secure: true, sameSite: "strict", httpOnly: true, path: "/", maxAge: life });
    return res.json(options);
  }
  async function consume(req, kind, session = "") {
    const nonce = parseCookies(req.headers.cookie || "")[cookie];
    if (!nonce) return null;
    return Proof.findOneAndDelete({ _id: hash(nonce), kind, session, expires: { $gt: new Date() } });
  }
  async function confirmedUser(req) {
    const auth = await getAuth(req);
    if (!auth?.session || !auth.email) return null;
    const proof = await verifyPassword(req, auth.email, String(req.body?.password || ""));
    return proof && !proof.blocked ? auth : null;
  }
  route("register", async (req, res, deny) => {
    const auth = await confirmedUser(req);
    if (!auth) return deny();
    const existing = await Key.find({ email: auth.email }).lean();
    const options = await generateRegistrationOptions({
      rpName: "Chicago Metal Works & Fencing", rpID, userID: handle(auth.email), userName: auth.email,
      excludeCredentials: existing.filter(k => k.version === (auth.session.credentialVersion || ""))
        .map(k => ({ id: k._id, transports: k.transports })),
      authenticatorSelection: { residentKey: "required", authenticatorAttachment: "platform", userVerification: "required" },
    });
    return issue(res, options, "register", String(auth.session._id));
  });
  route("save", async (req, res, deny) => {
    const auth = await getAuth(req);
    if (!auth?.session || !auth.email) return deny();
    const proof = await consume(req, "register", String(auth.session._id));
    if (!proof) return deny();
    const result = await verifyRegistrationResponse({
      response: req.body, expectedChallenge: proof.challenge, expectedOrigin: origin, expectedRPID: rpID,
      requireUserVerification: true,
    });
    if (!result.verified) return deny();
    const key = result.registrationInfo.credential;
    await Key.create({ _id: key.id, email: auth.email, version: auth.session.credentialVersion || "",
      publicKey: Buffer.from(key.publicKey).toString("base64url"), counter: key.counter,
      transports: key.transports, created: new Date() });
    return res.json({ ok: true });
  });
  route("revoke", async (req, res, deny) => {
    const auth = await confirmedUser(req);
    if (!auth) return deny();
    await Key.deleteMany({ email: auth.email });
    return res.json({ ok: true });
  });
  route("login", async (req, res) => issue(res, await generateAuthenticationOptions({
    rpID, userVerification: "required",
  }), "login"));
  route("verify", async (req, res, deny) => {
    const proof = await consume(req, "login");
    if (!proof || typeof req.body?.id !== "string") return deny();
    const key = await Key.findById(req.body.id).lean();
    if (!key || !getAllowedEmails().includes(key.email) ||
        req.body.response?.userHandle !== handle(key.email).toString("base64url")) return deny();
    const version = (await getManagedCredentials(key.email))?.credentialVersion || "";
    if (version !== key.version) return deny();
    const result = await verifyAuthenticationResponse({
      response: req.body, expectedChallenge: proof.challenge, expectedOrigin: origin, expectedRPID: rpID,
      requireUserVerification: true, credential: { id: key._id, publicKey: Buffer.from(key.publicKey, "base64url"),
        counter: key.counter, transports: key.transports },
    });
    if (!result.verified) return deny();
    const changed = await Key.updateOne({ _id: key._id, counter: key.counter },
      { $set: { counter: result.authenticationInfo.newCounter } });
    if (!changed.matchedCount) return deny();
    await createSession(req, res, key.email, version);
    return res.json({ ok: true });
  });
}

// Only invalidate browser views. The browser still reads every message via the authenticated API.
export function registerSmsStream(app, getAuth) {
  const clients = new Set();
  app.get("/api/metalworks-crm/events", async (req, res) => {
    const auth = await getAuth(req, { touch: false }).catch(() => null);
    if (!auth?.email || req.headers.authorization) return res.sendStatus(401);
    if (res.destroyed) return;
    res.set({ "Content-Type": "text/event-stream", "Cache-Control": "private, no-store, no-transform",
      "X-Accel-Buffering": "no" });
    res.write("retry: 3000\n: ready\n\n");
    clients.add(res);
    const heartbeat = setInterval(() => res.write(": ping\n\n"), 20000);
    const expiry = setTimeout(() => res.end(), Math.min(240000, +auth.session.expiresAt - Date.now()));
    res.once("close", () => {
      clearInterval(heartbeat);
      clearTimeout(expiry);
      clients.delete(res);
    });
  });
  return (change = "sms") => {
    for (const client of clients) {
      if (!client.destroyed && !client.writableEnded) client.write(`data: ${change}\n\n`);
    }
  };
}
