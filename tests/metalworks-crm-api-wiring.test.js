import test from "node:test";
import assert from "node:assert/strict";
import os from "node:os";

import mongoose from "mongoose";

// Registers the whole CRM on a fake app (no database) to check how the API is wired in.

function fakeApp() {
  const routes = [];
  const app = { locals: {}, set() {}, use() {} };
  for (const method of ["get", "post", "patch", "put", "delete", "all"]) {
    app[method] = (path, ...handlers) => {
      for (const item of [].concat(path)) {
        routes.push({ method, path: item, handler: handlers[handlers.length - 1] });
      }
    };
  }
  return { app, routes };
}

function fakeResponse() {
  return {
    statusCode: 200,
    headers: {},
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    set(name, value) {
      this.headers[name] = value;
      return this;
    },
    json(body) {
      this.body = body;
      return this;
    },
    type() {
      return this;
    },
    send(body) {
      this.body = body;
      return this;
    },
  };
}

test("the CRM registers the API and keeps keys away from the screen routes", async (t) => {
  const previousPassword = process.env.METALWORKS_CRM_PASSWORD;
  process.env.METALWORKS_CRM_PASSWORD = "test-only-password";
  mongoose.set("bufferCommands", false);
  t.after(() => {
    if (previousPassword === undefined) delete process.env.METALWORKS_CRM_PASSWORD;
    else process.env.METALWORKS_CRM_PASSWORD = previousPassword;
    mongoose.set("bufferCommands", true);
  });

  const { registerMetalworksCrm } = await import("../src/metalworks-crm.js");
  const { app, routes } = fakeApp();
  registerMetalworksCrm(app, { mongoose, publicDir: os.tmpdir(), privateDir: os.tmpdir() });

  const find = (method, path) => routes.find((route) => route.method === method && route.path === path);

  for (const [method, path] of [
    ["get", "/api/metalworks-crm/v1/leads"],
    ["get", "/api/metalworks-crm/v1/leads/:leadId"],
    ["post", "/api/metalworks-crm/v1/leads"],
    ["patch", "/api/metalworks-crm/v1/leads/:leadId"],
    ["post", "/api/metalworks-crm/v1/leads/:leadId/notes"],
    ["get", "/api/metalworks-crm/v1/leads/:leadId/document"],
    ["post", "/api/metalworks-crm/v1/leads/:leadId/document/send"],
    ["get", "/api/metalworks-crm/v1/agenda"],
    ["get", "/api/metalworks-crm/v1/metrics"],
    ["get", "/api/metalworks-crm/v1/guide"],
    ["post", "/api/metalworks-crm/api-keys"],
  ]) {
    assert.ok(find(method, path), `${method.toUpperCase()} ${path} is registered`);
  }

  assert.equal(routes.some((route) => route.method === "delete" && route.path.includes("/v1/")), false);

  // A key on a screen route (the dashboard, delete, key creation) is refused before any lookup.
  for (const [method, path] of [
    ["get", "/api/metalworks-crm/dashboard"],
    ["delete", "/api/metalworks-crm/leads/:leadId"],
    ["post", "/api/metalworks-crm/api-keys"],
  ]) {
    const res = fakeResponse();
    await find(method, path).handler(
      {
        headers: { authorization: "Bearer cmw_example" },
        originalUrl: path.replace(":leadId", "64b000000000000000000001"),
        params: { leadId: "64b000000000000000000001" },
        query: {},
        body: {},
        cookies: {},
      },
      res,
    );
    assert.equal(res.statusCode, 403, `${method.toUpperCase()} ${path} refuses API keys`);
    assert.equal(res.body.code, "api_key_wrong_path");
  }

  const guide = fakeResponse();
  await find("get", "/api/metalworks-crm/v1/guide").handler({ headers: {} }, guide);
  assert.match(guide.body, /Dirección base/);
});
