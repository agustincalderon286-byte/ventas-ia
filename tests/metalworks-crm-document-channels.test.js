import assert from "node:assert/strict";
import test from "node:test";
import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";
import { buildMetalworksDocumentText } from "../src/metalworks-crm.js";

const LEAD_ID = "cccccccccccccccccc000001";

function setup({ lead: fields = {}, result }) {
  const lead = {
    _id: LEAD_ID, fullName: "Ana Prueba", status: "contacted", email: "client@example.test", phoneDisplay: "(312) 555-0100",
    projectType: "Steel gate", clientDocumentDescription: "Repair the gate.", estimateAmount: 625,
    updatedAt: new Date("2026-12-13T15:00:00Z"),
    ...fields,
    async save() { return this; },
  };
  const activities = [];
  const sends = [];
  const routes = new Map();
  const app = {};
  for (const method of ["get", "post", "patch", "delete"]) app[method] = (path, handler) => routes.set(`${method} ${path}`, handler);
  registerMetalworksCrmLeadOperationRoutes(app, {
    requireAuth: async () => ({ email: "owner@example.test" }),
    mongoose: { Types: { ObjectId: { isValid: (value) => /^[a-f0-9]{24}$/.test(String(value)) } } },
    respondError: (res, status, error) => res.status(status).json({ ok: false, error }),
    MetalworksLead: {
      findById: () => ({ lean: async () => lead, then: (resolve, reject) => Promise.resolve(lead).then(resolve, reject) }),
    },
    MetalworksLeadActivity: { find: () => ({ sort: () => ({ limit: () => ({ lean: async () => [] }) }) }) },
    normalizeEmail: (value) => String(value || "").trim().toLowerCase(),
    normalizeStatus: (value) => String(value || "new").toLowerCase(),
    buildMetalworksClientDocumentSnapshot: (doc) => ({
      email: doc.email || "", phone: doc.phoneDisplay || "", documentType: "estimate", documentLabel: "Estimate", totalAmount: 625,
    }),
    sendMetalworksClientDocument: async (doc, snapshot, options) => { sends.push({ snapshot, options }); return result; },
    appendActivity: async (activity) => { activities.push(activity); },
    listLeadAssets: async () => [],
    cleanLead: (doc) => ({ id: doc._id, status: doc.status, estimateSentTo: doc.estimateSentTo }),
    cleanActivity: (doc) => doc,
  });
  async function send(body = {}) {
    const res = {
      statusCode: 200, body: null,
      status(code) { this.statusCode = code; return this; },
      json(payload) { this.body = payload; return this; },
    };
    await routes.get("post /api/metalworks-crm/leads/:leadId/send-estimate")({ params: { leadId: LEAD_ID }, body }, res);
    return res;
  }
  return { send, lead, activities, sends };
}

const ok = { attempted: true, delivered: true };

test("one tap sends the estimate by email and by text, and the history says both", async () => {
  const { send, lead, activities, sends } = setup({ result: { email: ok, text: ok, phone: "+13125550100" } });
  const res = await send();
  assert.equal(res.body.delivered, true);
  assert.equal(res.body.message, "Enviado por correo a client@example.test y por texto al (312) 555-0100.");
  assert.equal(res.body.channels.text.to, "(312) 555-0100");
  assert.equal(lead.status, "quoted");
  assert.equal(lead.estimateSentTo, "client@example.test · (312) 555-0100");
  assert.equal(activities[0].body, "Estimate sent by email to client@example.test and by text to (312) 555-0100. Status changed to Quoted.");
  assert.deepEqual(activities[0].meta.channels, ["email", "text"]);
  assert.equal(sends[0].options.actor, "owner@example.test");
});

test("without permission for texts it still goes by email and says why the text did not go", async () => {
  const { send, activities } = setup({
    result: { email: ok, text: { attempted: false, delivered: false, reason: "no_consent" }, phone: "+13125550100" },
  });
  const res = await send();
  assert.equal(res.body.delivered, true);
  assert.match(res.body.message, /^Enviado por correo a client@example\.test\. No salió por texto: el cliente todavía no ha dado permiso/);
  assert.deepEqual(activities[0].meta.channels, ["email"]);
});

test("a customer with only a phone gets the estimate by text", async () => {
  const { send, lead } = setup({
    lead: { email: "" },
    result: { email: { attempted: false, delivered: false }, text: ok, phone: "+13125550100" },
  });
  const res = await send();
  assert.equal(res.body.delivered, true);
  assert.equal(res.body.message, "Enviado por texto al (312) 555-0100.");
  assert.equal(lead.estimateSentTo, "(312) 555-0100");
});

test("with no email and no permission for texts nothing is sent and the screen says why", async () => {
  const { send, lead, activities } = setup({
    lead: { email: "" },
    result: { email: { attempted: false, delivered: false }, text: { attempted: false, delivered: false, reason: "no_consent" } },
  });
  const res = await send();
  assert.equal(res.body.delivered, false);
  assert.match(res.body.message, /^No salió por texto: el cliente todavía no ha dado permiso/);
  assert.equal(lead.status, "contacted");
  assert.equal(activities.length, 0);
});

test("a repeat send of the same document adds nothing, and a new text for it is the only new line", async () => {
  const repeat = setup({ result: { email: { ...ok, alreadySent: true }, text: { ...ok, alreadySent: true } } });
  const again = await repeat.send();
  assert.equal(again.body.message, "Este mismo documento ya se envió al cliente.");
  assert.equal(repeat.activities.length, 0);

  const textNow = setup({ lead: { status: "quoted" }, result: { email: { ...ok, alreadySent: true }, text: ok, phone: "+13125550100" } });
  const res = await textNow.send();
  assert.equal(res.body.message, "Enviado por texto al (312) 555-0100.");
  assert.equal(textNow.activities[0].body, "Estimate sent by text to (312) 555-0100.");
});

test("a changed phone between the review and the send is refused", async () => {
  const { send, sends } = setup({ result: { email: ok, text: ok } });
  const res = await send({ expected: {
    email: "client@example.test", phone: "(312) 555-0199", documentType: "estimate", totalAmount: 625,
    updatedAt: "2026-12-13T15:00:00.000Z",
  } });
  assert.equal(res.statusCode, 409);
  assert.equal(sends.length, 0);
});

test("the text names the document, the project, the amount and the link", () => {
  const url = "https://totalelitecoaching.com/chicago-metalworks/estimate/abc";
  assert.equal(
    buildMetalworksDocumentText({ firstName: "Ana", documentType: "estimate", reference: "CMW-000001", projectLabel: "Steel gate", total: "$625.00" }, url),
    `Hi Ana, your estimate CMW-000001 for Steel gate ($625.00) is ready. Review and approve it here: ${url}`,
  );
  assert.equal(
    buildMetalworksDocumentText({ firstName: "there", documentType: "invoice", reference: "CMW-000001", projectLabel: "Steel gate", total: "$625.00", balanceDue: "$500.00" }, url),
    `Your invoice CMW-000001 for Steel gate is ready. Balance due: $500.00. View or download it here: ${url}`,
  );
});
