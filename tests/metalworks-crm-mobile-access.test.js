import test from "node:test";
import assert from "node:assert/strict";
import { createHash, generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { EventEmitter } from "node:events";
import { isoCBOR } from "@simplewebauthn/server/helpers";
import { registerMobileAccess, registerSmsStream } from "../src/metalworks-crm/mobile-access.js";
import { METALWORKS_CRM_HOST as hostname, METALWORKS_CRM_ORIGIN as origin } from "../src/metalworks-crm/origin.js";

const email = "demo@example.invalid";
const hash = data => createHash("sha256").update(data).digest();
const encode = data => Buffer.from(data).toString("base64url");

// Simulate a local ES256 platform authenticator with a new key per test, never a real CRM account.
function authenticator() {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const { x,y } = publicKey.export({ format: "jwk" });
  const cose = isoCBOR.encode(new Map([[1, 2], [3, -7], [-1, 1],
    [-2, Buffer.from(x, "base64url")], [-3, Buffer.from(y, "base64url")]]));
  const raw = randomBytes(32);
  const id = encode(raw);
  const credential = { id, rawId: id, type: "public-key", clientExtensionResults: {} };
  const data = (challenge, verb) => Buffer.from(JSON.stringify({ challenge, type: "webauthn." + verb, origin }));
  const auth = (flags, n) => Buffer.concat([hash(hostname), Buffer.from([flags, 0,0,0,n])]);
  return {
    register({ challenge }) {
      const authData = Buffer.concat([auth(69, 0), Buffer.alloc(16), Buffer.from([0,32]), raw, cose]);
      const attestation = new Map([["fmt","none"], ["authData",authData], ["attStmt",new Map()]]);
      return { ...credential, response: { clientDataJSON: encode(data(challenge, "create")), attestationObject: encode(isoCBOR.encode(attestation)) } };
    },
    login({ challenge }, flags = 5, n = 1) {
      const client = data(challenge, "get");
      const bytes = auth(flags, n);
      return { ...credential, response: { clientDataJSON: encode(client), authenticatorData: encode(bytes),
        userHandle: encode(hash("cmw:" + email)), signature: encode(sign("sha256", Buffer.concat([bytes, hash(client)]), privateKey)) } };
    },
  };
}

test("CRM passkeys require password, same origin, verification, current staff version and single-use challenges", async () => {
  const handlers = {};
  let proof, key, cookie, sessions = 0, version = "v1", session = "signed-in";
  const app = { post(path, fn) { handlers[path.split("/").pop()] = fn; }, get() {} };
  const CmwPasskey = {
    find: () => ({ lean: () => [] }), create(doc) { key = doc; },
    findById: id => ({ lean: () => key?._id === id ? key : null }),
    updateOne(query, change) {
      assert.equal(query.counter, key.counter);
      Object.assign(key, change.$set);
      return { matchedCount: 1 };
    },
    deleteMany() { key = null; },
  };
  const CmwProof = {
    create(doc) { proof = doc; },
    findOneAndDelete(q) {
      if (!proof || q._id !== proof._id || q.session !== proof.session || q.kind !== proof.kind ||
          proof.expires <= q.expires.$gt) return null;
      const doc = proof;
      proof = null;
      return doc;
    },
  };
  registerMobileAccess(app, {
    mongoose: { models: { CmwPasskey, CmwProof } },
    getAuth: () => ({ email, session: session && { _id: session, credentialVersion: version } }),
    metalworksCrmConfigured: () => true, getAllowedEmails: () => [email],
    getManagedCredentials: () => ({ credentialVersion: version }),
    verifyPassword: (_, who, value) => who === email && value === "fixture" && {},
    createSession: (_, __, who) => { assert.equal(who, email); sessions++; },
    parseCookies: () => cookie,
  });
  async function request(action, body = {}, headers = {}) {
    const res = { code: 200, set() {}, cookie(name, value, opts) {
      assert.ok(opts.httpOnly && opts.secure && opts.sameSite === "strict");
      cookie = { [name]: value };
    }, status(code) { this.code = code; return this; }, json(value) { return this.code === 200 ? value : this.code; } };
    return handlers[action]({ hostname, headers: { origin, ...headers }, body, is: () => true }, res);
  }
  const device = authenticator();
  const password = { password: "fixture" };
  assert.equal(await request("register", {}), 403);
  assert.equal(await request("register", password, { origin: "https://other.invalid" }), 403);
  assert.equal(await request("register", password, { authorization: "Bearer test" }), 403);
  const options = await request("register", password);
  assert.equal(options.authenticatorSelection.userVerification, "required");
  const registration = device.register(options);
  session = "other";
  assert.equal(await request("save", registration), 403);
  session = "signed-in";
  assert.deepEqual(await request("save", registration), { ok: true });
  session = "";
  assert.equal(await request("verify", device.login(await request("login"), 1)), 403);
  const answer = device.login(await request("login"));
  assert.deepEqual(await request("verify", answer), { ok: true });
  assert.equal(await request("verify", answer), 403);
  version = "v2";
  assert.equal(await request("verify", device.login(await request("login"), 5, 2)), 403);
  assert.equal(sessions, 1);
});

test("live updates require a CRM session, contain no customer data and stop on disconnect", async () => {
  let route;
  const signal = registerSmsStream({ get(_, handler) { route = handler; } }, async req => req.auth);
  const messages = [];
  const res = Object.assign(new EventEmitter(), { sendStatus: n => n, set() {}, write: data => messages.push(data) });
  assert.equal(await route({ headers: {} }, res), 401);
  await route({ headers: {}, auth: { email, session: { expiresAt: Date.now() + 10000 } } }, res);
  signal();
  res.emit("close");
  signal();
  assert.deepEqual(messages.slice(1), ["data: sms\n\n"]);
});
