import test from "node:test";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { METALWORKS_CRM_HOST, METALWORKS_CRM_ORIGIN } from "../src/metalworks-crm/origin.js";

import {
  CALLBACK_PATH,
  CONNECT_PATH,
  METALWORKS_CALENDAR_SCOPE,
  buildGoogleCalendarAuthUrl,
  createConnectionStateStore,
  createGoogleCalendarConnectionStore,
  decryptSecret,
  encryptSecret,
  exchangeGoogleCalendarCode,
  registerMetalworksGoogleCalendarConnectionRoutes,
  resolveRedirectUri,
} from "../src/metalworks-crm/google-calendar-connection.js";

function fakeModel() {
  const docs = new Map();
  return {
    docs,
    findById(id) {
      return { lean: async () => docs.get(id) || null };
    },
    async findByIdAndUpdate(id, update) {
      docs.set(id, { _id: id, ...(docs.get(id) || {}), ...update });
      return docs.get(id);
    },
  };
}

function fakeApp() {
  const routes = {};
  return {
    routes,
    get(path, handler) {
      routes[path] = handler;
    },
  };
}

function fakeResponse() {
  return {
    statusCode: 200,
    body: "",
    location: "",
    status(code) {
      this.statusCode = code;
      return this;
    },
    type() {
      return this;
    },
    send(body) {
      this.body = body;
      return this;
    },
    redirect(url) {
      this.statusCode = 302;
      this.location = url;
    },
  };
}

test("encrypts the refresh token and reads it back", () => {
  const key = randomBytes(32);
  const sealed = encryptSecret(key, "refresh-123");
  assert.notEqual(sealed.includes("refresh-123"), true);
  assert.equal(decryptSecret(key, sealed), "refresh-123");
});

test("the consent link asks only for calendar events, offline, with PKCE", () => {
  const url = new URL(
    buildGoogleCalendarAuthUrl({ clientId: "abc.apps", redirectUri: "https://example.com/cb", state: "s1", challenge: "c1" }),
  );
  assert.equal(url.searchParams.get("scope"), `openid email ${METALWORKS_CALENDAR_SCOPE}`);
  assert.equal(url.searchParams.get("access_type"), "offline");
  assert.equal(url.searchParams.get("prompt"), "consent");
  assert.equal(url.searchParams.get("code_challenge_method"), "S256");
  assert.equal(url.searchParams.get("redirect_uri"), "https://example.com/cb");
});

test("the callback address uses the site origin", () => {
  assert.equal(resolveRedirectUri({ APP_BASE_URL: "https://example.com/app" }), `https://example.com${CALLBACK_PATH}`);
});

test("a state can be used once and expires after ten minutes", () => {
  let clock = 0;
  const states = createConnectionStateStore({ now: () => clock });
  const first = states.create("owner");
  assert.equal(states.take(first.state).startedBy, "owner");
  assert.equal(states.take(first.state), null);
  const second = states.create("owner");
  clock = 11 * 60 * 1000;
  assert.equal(states.take(second.state), null);
});

test("exchanging the code refuses a grant without calendar access", async () => {
  const fetcher = async () => ({
    ok: true,
    json: async () => ({ refresh_token: "r", scope: "openid email" }),
  });
  await assert.rejects(
    exchangeGoogleCalendarCode({ clientId: "a", clientSecret: "b", redirectUri: "c", code: "d", verifier: "e" }, fetcher),
    /permiso de Google Calendar/,
  );
});

test("connect then callback saves the new token encrypted and runs the resync", async () => {
  const key = randomBytes(32);
  const Model = fakeModel();
  const connectionStore = createGoogleCalendarConnectionStore({ Model, key });
  const app = fakeApp();
  const connected = [];
  registerMetalworksGoogleCalendarConnectionRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.com" }),
    connectionStore,
    getClientConfig: () => ({ clientId: "client.apps", clientSecret: "secret" }),
    redirectUri: "https://example.com/cb",
    exchange: async ({ code, verifier }) => {
      assert.equal(code, "code-1");
      assert.ok(verifier.length > 40);
      return { refreshToken: "new-refresh", email: "calendar@example.com" };
    },
    onConnected: async (info) => connected.push(info),
  });

  const start = fakeResponse();
  await app.routes[CONNECT_PATH]({ hostname: METALWORKS_CRM_HOST, query: {} }, start);
  assert.equal(start.statusCode, 302);
  const consentUrl = new URL(start.location);
  assert.equal(consentUrl.searchParams.get("redirect_uri"), "https://example.com/cb");
  const state = consentUrl.searchParams.get("state");

  const done = fakeResponse();
  await app.routes[CALLBACK_PATH]({ query: { state, code: "code-1" } }, done);
  assert.equal(done.statusCode, 200);
  assert.match(done.body, /Google Calendar conectado/);
  assert.ok(done.body.includes(`href="${METALWORKS_CRM_ORIGIN}/metalworks-crm/"`));

  const stored = Model.docs.get("default");
  assert.equal(stored.refreshTokenEncrypted.includes("new-refresh"), false);
  assert.equal(connectionStore.current().refreshToken, "new-refresh");
  assert.deepEqual(connected, [{ email: "calendar@example.com", connectedBy: "owner@example.com" }]);

  const fresh = createGoogleCalendarConnectionStore({ Model, key });
  await fresh.ensureLoaded();
  assert.equal(fresh.current().refreshToken, "new-refresh");

  const replay = fakeResponse();
  await app.routes[CALLBACK_PATH]({ query: { state, code: "code-1" } }, replay);
  assert.equal(replay.statusCode, 400);
});

test("connect needs a CRM login", async () => {
  const app = fakeApp();
  registerMetalworksGoogleCalendarConnectionRoutes(app, {
    requireAuth: async (req, res) => {
      res.status(401).send("no");
      return null;
    },
    connectionStore: createGoogleCalendarConnectionStore({ Model: fakeModel(), key: randomBytes(32) }),
    getClientConfig: () => ({ clientId: "client.apps", clientSecret: "secret" }),
  });
  const res = fakeResponse();
  await app.routes[CONNECT_PATH]({ query: {} }, res);
  assert.equal(res.statusCode, 401);
  assert.equal(res.location, "");
});
