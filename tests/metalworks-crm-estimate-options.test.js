import assert from "node:assert/strict";
import test from "node:test";
import { PDFDocument, PDFName } from "pdf-lib";
import { normalizeEstimateOptions, registerMetalworksEstimateOptions } from "../src/metalworks-crm/estimate-options.js";

const leadId = "507f1f77bcf86cd799439001";
const proposalId = "507f1f77bcf86cd799439002";
const api = "/api/metalworks-crm/leads/:leadId/estimate-options";
const portal = "/chicago-metalworks/estimate-options/:token";

const draft = {
  hideWorkDate: true,
  validUntil: "2027-01-31",
  options: [
    {
      title: "With galvanized sheets",
      visualUrl: "https://example.test/view?building=1&level=2#designs=1234",
      description: "Install galvanized steel sheets over the existing fence frame.",
      exclusions: "Existing posts remain.",
      warranty: "12 months on workmanship.",
      items: Array.from({ length: 48 }, (_, index) => ({
        description: "Galvanized steel sheet " + (index + 1), quantity: "1.250", unitPrice: "34.99",
      })),
    },
    {
      title: "Without galvanized sheets",
      description: "Repair the existing fence frame.",
      warranty: "6 months on weld repairs.",
      items: [{ description: "Weld and grind the existing frame", quantity: "2", unitPrice: "150.00" }],
    },
  ],
};

test("each option has its own total and rounds each priced line to cents", () => {
  const saved = normalizeEstimateOptions(draft);
  assert.equal(saved.options[0].items[0].amountCents, 4374);
  assert.equal(saved.options[0].totalCents, 48 * 4374);
  assert.equal(saved.options[1].totalCents, 30000);
  assert.throws(() => normalizeEstimateOptions({ ...draft, validUntil: "2027-02-31" }), /vigencia/);
  assert.throws(() => normalizeEstimateOptions({
    ...draft, options: [draft.options[0], { ...draft.options[1], title: " with GALVANIZED sheets " }],
  }), /nombre distinto/);
});

test("3D views are optional and use public HTTPS links without credentials", () => {
  for (const visualUrl of ["javascript:alert(1)", "http://example.test", "https://staff:pass@example.test"]) {
    assert.throws(() => normalizeEstimateOptions({ options: [{ ...draft.options[0], visualUrl }] }), /HTTPS/);
  }
  assert.equal(normalizeEstimateOptions(draft).options[1].visualUrl, "");
});

test("the client gets both reviewed PDFs and can accept only one option", async () => {
  const handlers = {};
  const app = {
    get: (path, ...chain) => { handlers["GET " + path] = chain.at(-1); },
    post: (path, ...chain) => { handlers["POST " + path] = chain.at(-1); },
  };
  let proposal;
  function matches(record, filter) {
    return record && Object.entries(filter).every(([key, value]) => {
      if (value === null) return record[key] == null;
      if (value?.$ne === null) return record[key] != null;
      return record[key] === value;
    });
  }
  const update = (record, filter, changes) => {
    const found = matches(record, filter);
    if (found) Object.assign(record, changes.$set);
    return { modifiedCount: Number(Boolean(found)), matchedCount: Number(Boolean(found)) };
  };
  class Proposal {
    constructor(fields) { Object.assign(this, fields, { _id: proposalId }); }
    async save() { proposal = this; }
    static findOne(filter) {
      return { select() { return this; }, lean: async () => matches(proposal, filter) ? { ...proposal } : null };
    }
    static async updateOne(filter, changes) { return update(proposal, filter, changes); }
  }
  const outbox = [];
  const activities = [];
  const lead = { _id: leadId, fullName: "Test Customer", firstName: "Test", email: "client@example.test", phone: "+13125550100" };
  registerMetalworksEstimateOptions(app, {
    mongoose: { connection: { transaction: async (work) => work({}) } }, model: Proposal,
    leads: {
      findById: (id) => ({ lean: async () => id === leadId ? { ...lead } : null }),
      updateOne: async (filter, changes) => update(lead, filter, changes),
    },
    requireAuth: async (req, res) => req.staff ? { email: "staff@example.test" } : (res.status(401).send("Sign in"), null),
    buildSnapshot: (client) => ({ workDate: "Jan 2, 2027", fullName: client.fullName, firstName: client.firstName,
      email: client.email, phone: client.phone, jobAddress: "Chicago, IL", projectLabel: "Steel fence" }),
    delivery: {
      send: async ({ attachPdf, message }) => { assert.equal(attachPdf, false); outbox.push(message.text); assert.match(message.html, /Explore in 3D/); return { delivered: true }; },
      sendText: async () => { assert.fail("Do not send text without eligibility"); },
    },
    smsStatus: async () => ({ canText: false }),
    now: () => new Date("2027-01-10T12:00:00Z"),
    appendActivity: async (event) => activities.push(event),
    notifyTeam: async () => {},
  });

  async function call(method, path, args = {}) {
    const res = {
      statusCode: 200,
      status(code) { this.statusCode = code; return this; },
      set() { return this; },
      type(type) { this.contentType = type; return this; },
      send(body) { this.body = body; return this; },
      json(body) { return this.send(body); },
      redirect(code, location) { this.location = location; return this.status(code); },
    };
    const { staff = false, params = {}, body, query = {} } = args;
    await handlers[method + " " + path](
      { method, staff, params: { leadId, id: proposalId, ...params }, body, query, is: () => true },
      res, (error) => { throw error; },
    );
    return res;
  }

  const saved = await call("POST", api, { staff: true, body: draft });
  assert.equal(saved.statusCode, 201);
  const revision = saved.body.revision;
  const previewArgs = { staff: true, params: { index: "0" }, query: { revision } };
  const preview = await call("GET", api + "/:id/pdf/:index", previewArgs);
  assert.ok((await PDFDocument.load(preview.body)).getPageCount() > 2);
  assert.equal((await call("GET", api + "/:id/pdf/:index", { ...previewArgs, staff: false })).statusCode, 401);
  assert.equal((await call("GET", api + "/:id/pdf/:index", { ...previewArgs, query: { revision: "stale" } })).statusCode, 409);
  assert.equal(proposal.documents[0].workDate, "");
  const pdf = await PDFDocument.load(preview.body);
  const link = pdf.context.lookup(pdf.getPage(0).node.Annots().get(0));
  assert.equal(link.get(PDFName.of("A")).get(PDFName.of("URI")).decodeText(), draft.options[0].visualUrl);
  const review = api + "/:id/preview";
  assert.equal((await call("GET", review, { ...previewArgs, staff: false })).statusCode, 401);
  assert.equal((await call("GET", review, { ...previewArgs, query: {} })).statusCode, 409);
  const staff = await call("GET", review, previewArgs);
  assert.match(staff.body, /Vista previa interna/);
  assert.match(staff.body, /fieldset disabled/);
  assert.match(staff.body, new RegExp(proposalId + "/pdf/1[?]revision=" + revision));
  assert.doesNotMatch(staff.body, /<form|[/]choose[/]/);
  assert.equal(proposal.publishedAt, undefined);
  assert.equal(outbox.length, 0);

  const sent = await call("POST", api + "/:id/send", { staff: true, body: { revision } });
  assert.equal(sent.body.email.delivered, true);
  assert.ok(outbox[0].includes(draft.options[0].visualUrl));
  const token = outbox[0].match(/estimate-options\/([A-Za-z0-9_-]{43})/)[1];
  const page = await call("GET", portal, { params: { token } });
  assert.match(page.body, /Compare options/);
  assert.match(page.body, /building=1&amp;level=2#designs=1234/);
  assert.doesNotMatch(page.body, /Vista previa interna/);
  assert.match(page.body, /With galvanized sheets/);
  assert.match(page.body, /Without galvanized sheets/);
  assert.match(page.body, /\$2,099\.52/);
  assert.match(page.body, /\$300\.00/);
  const publicPdf = await call("GET", portal + "/pdf/:index", { params: { token, index: "0" } });
  assert.deepEqual(publicPdf.body, preview.body);
  assert.equal(lead.estimateApprovedAt, undefined);

  const choose = (index, acceptTerms) => call("POST", portal + "/choose/:index", {
    params: { token, index }, body: { acceptTerms },
  });
  assert.equal((await choose("1", "")).statusCode, 400);
  const [preferred, competing] = await Promise.all([choose("1", "yes"), choose("0", "yes")]);
  assert.equal(preferred.statusCode, 303);
  assert.equal(competing.statusCode, 303);
  assert.equal(proposal.chosenIndex, 1);
  assert.equal(lead.estimateAmount, 300);
  assert.equal(lead.clientDocumentWarranty, "6 months on weld repairs.");
  assert.equal(activities.filter(item => item.activityType === "estimate_approved").length, 1);
  const confirmed = await call("GET", portal, { params: { token } });
  assert.match(confirmed.body, /Your selection is confirmed/);
  assert.doesNotMatch(confirmed.body, /Accept this option/);
});
