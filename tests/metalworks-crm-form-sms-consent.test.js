import test from "node:test";
import assert from "node:assert/strict";
import os from "node:os";

import mongoose from "mongoose";

// Runs the real public quote-form route with fake models (no database) and fake data.

const FORM_TEXT_ES = "Sí, acepto recibir mensajes de texto de Chicago Metal Works & Fencing sobre mi cotización, estimado, citas y proyecto al teléfono de arriba. Responde STOP para cancelar o HELP para ayuda.";

function fakeApp() {
  const routes = [];
  const app = { locals: {}, set() {}, use() {} };
  for (const method of ["get", "post", "patch", "put", "delete", "all"]) {
    app[method] = (path, ...handlers) => {
      for (const item of [].concat(path)) routes.push({ method, path: item, handler: handlers[handlers.length - 1] });
    };
  }
  return { app, routes };
}

function fakeResponse() {
  return {
    statusCode: 200,
    body: null,
    status(code) { this.statusCode = code; return this; },
    set() { return this; },
    json(body) { this.body = body; return this; },
    type() { return this; },
    send(body) { this.body = body; return this; },
  };
}

function fakeLead(fields) {
  return {
    _id: new mongoose.Types.ObjectId(), status: "new", details: "", photoFileNames: [], ...fields,
    async save() { return this; },
    toObject() { return { ...this }; },
  };
}

async function setup(t, { existingLead = null, contact = null } = {}) {
  const saved = { leads: [], activity: [], contactWrites: [] };
  const env = {
    METALWORKS_CRM_PASSWORD: "test-only-password",
    CMWF_CUSTOMER_SMS_PHONE: "+17085550100",
    CMWF_MESSAGES_TWILIO_ACCOUNT_SID: "AC" + "1".repeat(32),
    CMWF_MESSAGES_TWILIO_AUTH_TOKEN: "a".repeat(32),
  };
  const previous = Object.fromEntries(Object.keys(env).map((key) => [key, process.env[key]]));
  Object.assign(process.env, env);
  mongoose.set("bufferCommands", false);
  t.after(() => {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    mongoose.set("bufferCommands", true);
  });

  const { registerMetalworksCrm } = await import("../src/metalworks-crm.js");
  const { app, routes } = fakeApp();
  registerMetalworksCrm(app, { mongoose, publicDir: os.tmpdir(), privateDir: os.tmpdir() });

  const { models } = mongoose;
  t.mock.method(models.MetalworksLead, "findOne", () => ({ sort: async () => existingLead }));
  t.mock.method(models.MetalworksLead, "create", async (doc) => {
    const lead = fakeLead(doc);
    saved.leads.push(lead);
    return lead;
  });
  t.mock.method(models.MetalworksLeadActivity, "create", async (doc) => {
    saved.activity.push(doc);
    return { ...doc, _id: new mongoose.Types.ObjectId() };
  });
  t.mock.method(models.MetalworksLeadActivity, "findOne", () => ({ lean: async () => null }));
  t.mock.method(models.MetalworksCustomerSmsContact, "findById", () => ({ select() { return this; }, lean: async () => contact }));
  t.mock.method(models.MetalworksCustomerSmsContact, "updateOne", async (filter, update) => {
    saved.contactWrites.push({ filter, update });
    return { matchedCount: 1 };
  });

  const route = routes.find((item) => item.method === "post" && item.path === "/api/public/metalworks/leads");
  async function submit(body) {
    const res = fakeResponse();
    await route.handler({ body, headers: {}, ip: "203.0.113.7", socket: {} }, res);
    return res;
  }
  return { submit, saved };
}

const form = {
  name: "Prueba Claude", phone: "(312) 555-0199", details: "Prueba de formulario: cerca de 20 pies.",
  zipCode: "60632", pageUrl: "https://www.chicagometalworksandfencing.com/es/cotizacion", pagePath: "/es/cotizacion",
};

test("a new lead with the box checked keeps the exact consent wording, date, page and lead", async (t) => {
  const { submit, saved } = await setup(t);
  const res = await submit({ ...form, smsConsent: true, smsConsentText: FORM_TEXT_ES });
  assert.equal(res.statusCode, 200, JSON.stringify(res.body));
  assert.equal(saved.leads.length, 1);
  const write = saved.contactWrites.at(-1);
  assert.equal(write.filter._id, "+13125550199");
  assert.equal(write.update.$set.formConsentText, FORM_TEXT_ES);
  assert.equal(write.update.$push.history.source, "website_form");
  assert.equal(write.update.$push.history.pageUrl, form.pageUrl);
  assert.equal(write.update.$push.history.leadId, String(saved.leads[0]._id));
  assert.ok(write.update.$push.history.at instanceof Date);
  assert.ok(saved.activity.some((item) => item.activityType === "sms_consent" && item.body.includes(FORM_TEXT_ES)));
});

test("a request added to an existing lead also keeps the consent", async (t) => {
  const existingLead = fakeLead({ fullName: "Prueba Claude", phone: "3125550199", details: "Pedido anterior." });
  const { submit, saved } = await setup(t, { existingLead });
  const res = await submit({ ...form, details: "Segundo pedido de prueba.", smsConsent: true, smsConsentText: FORM_TEXT_ES });
  assert.equal(res.statusCode, 200, JSON.stringify(res.body));
  assert.equal(saved.leads.length, 0);
  const write = saved.contactWrites.at(-1);
  assert.equal(write.update.$push.history.leadId, String(existingLead._id));
  assert.equal(write.update.$set.formConsentText, FORM_TEXT_ES);
});

test("without the box, or after STOP, the consent record is not changed", async (t) => {
  const plain = await setup(t);
  assert.equal((await plain.submit(form)).statusCode, 200);
  assert.equal((await plain.submit({ ...form, smsConsent: "true", smsConsentText: FORM_TEXT_ES })).statusCode, 200);
  assert.equal(plain.saved.contactWrites.length, 0);
  assert.ok(!plain.saved.activity.some((item) => item.activityType === "sms_consent"));

  const stopped = await setup(t, { contact: { optedOut: true } });
  await stopped.submit({ ...form, smsConsent: true, smsConsentText: FORM_TEXT_ES });
  const write = stopped.saved.contactWrites.at(-1);
  assert.equal(write.update.$set, undefined);
  assert.equal(write.update.$push.history.event, "form_consent_after_stop");
});
