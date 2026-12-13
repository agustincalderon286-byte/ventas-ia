import assert from "node:assert/strict";
import test from "node:test";
import { registerMetalworksEstimateApproval } from "../src/metalworks-crm/estimate-approval.js";

const matches = (doc, filter) => Object.entries(filter).every(([key, value]) => {
  if (value && typeof value === "object" && "$gt" in value) return doc[key] && doc[key] > value.$gt;
  if (value && typeof value === "object" && "$ne" in value) {
    return value.$ne === null ? doc[key] != null : String(doc[key]) !== String(value.$ne);
  }
  if (value === null) return doc[key] == null;
  return String(doc[key]) === String(value);
});

function setup({ clock = new Date("2026-12-11T18:00:00Z"), createPdf } = {}) {
  const records = new Map();
  const model = {
    async create(doc) { records.set(doc._id, { ...doc, createdAt: clock }); return doc; },
    findById: (id) => ({ lean: async () => records.get(id) || null }),
    findOne: (filter) => ({ select() { return this; }, lean: async () => [...records.values()].find((doc) => matches(doc, filter)) || null }),
    async updateOne(filter, update) {
      const doc = [...records.values()].find((item) => matches(item, filter));
      if (!doc) return { modifiedCount: 0 };
      Object.assign(doc, update.$set);
      return { modifiedCount: 1 };
    },
  };
  const leadUpdates = [];
  const activities = [];
  const alerts = [];
  const routes = {};
  const app = {
    get: (paths, ...handlers) => { for (const path of [paths].flat()) routes["get " + path] = handlers.at(-1); },
    post: (paths, ...handlers) => { for (const path of [paths].flat()) routes["post " + path] = handlers.at(-1); },
  };
  const time = { now: clock };
  const approval = registerMetalworksEstimateApproval(app, {
    mongoose: {}, model, now: () => time.now,
    leads: { updateOne: async (...args) => { leadUpdates.push(args); } },
    appendActivity: async (entry) => { activities.push(entry); },
    notifyTeam: async (alert) => { alerts.push(alert); },
    ...(createPdf ? { createPdf } : {}),
  });
  async function call(method, token, path = "/chicago-metalworks/estimate/:token") {
    const res = { statusCode: 200, headers: {}, body: "", contentType: "",
      status(code) { this.statusCode = code; return this; }, set(h) { Object.assign(this.headers, h); return this; },
      type(value) { this.contentType = value; return this; }, send(body) { this.body = body; return this; } };
    await routes[method + " " + path]({ params: { token }, headers: { "user-agent": "Test phone", "x-forwarded-for": "203.0.113.9" }, ip: "" }, res);
    return res;
  }
  return { approval, call, records, leadUpdates, activities, alerts, time };
}

const snapshot = {
  reference: "CMW-ABC123", fullName: "Cliente de Prueba", email: "client@example.test", phone: "(312) 555-0100",
  jobAddress: "1 Sample Ave, Chicago", projectLabel: "Steel handrail", description: "New handrail.",
  warranty: "12-month workmanship warranty", total: "$1,200.00", totalAmount: 1200, validUntil: "Jan 10, 2027",
};
const tokenOf = (url) => url.split("/").pop();

test("opening the link shows the estimate and terms but approves nothing", async () => {
  const { approval, call, activities, alerts } = setup();
  const link = await approval.createLink({ leadId: "lead1", snapshot });
  assert.match(link.url, /^https:\/\/totalelitecoaching\.com\/chicago-metalworks\/estimate\/[A-Za-z0-9_-]{43}$/);
  const res = await call("get", tokenOf(link.url));
  assert.equal(res.statusCode, 200);
  assert.match(res.body, /Approve Estimate/);
  assert.match(res.body, /Project Terms &amp; Customer Agreement/);
  assert.match(res.body, /\$1,200\.00/);
  assert.match(res.headers["Content-Security-Policy"], /form-action 'self'/);
  assert.equal(activities.length, 0);
  assert.equal(alerts.length, 0);
});

test("pressing Approve records it once, turns the estimate into the invoice and alerts the team", async () => {
  const { approval, call, records, leadUpdates, activities, alerts } = setup();
  const link = await approval.createLink({ leadId: "lead1", snapshot });
  await approval.markSent(link.id);
  const res = await call("post", tokenOf(link.url));
  assert.match(res.body, /Thank you, Cliente!/);
  const saved = records.get(link.id);
  assert.ok(saved.approvedAt instanceof Date);
  assert.equal(saved.approvedIp, "203.0.113.9");
  assert.equal(saved.approvedUserAgent, "Test phone");
  assert.equal(leadUpdates.length, 2);
  assert.equal(leadUpdates[0][1].$set.clientDocumentType, "invoice");
  assert.equal(leadUpdates[0][1].$set.status, "won");
  assert.deepEqual(leadUpdates[1][0], { _id: "lead1", soldAt: null }, "the sale date is kept if it was already set");
  assert.ok(leadUpdates[0][1].$set.estimateApprovedAt instanceof Date);
  assert.equal(activities[0].activityType, "estimate_approved");
  assert.match(activities[0].body, /CMW-ABC123 por \$1,200\.00/);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(alerts.length, 1);

  const again = await call("post", tokenOf(link.url));
  assert.match(again.body, /was approved on/);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(alerts.length, 1);
  assert.equal(leadUpdates.length, 2);
});

test("an older emailed estimate cannot be approved once a newer one was sent, nor an expired one", async () => {
  const { approval, call, time, leadUpdates } = setup();
  const old = await approval.createLink({ leadId: "lead1", snapshot });
  await approval.markSent(old.id);
  time.now = new Date("2026-12-12T18:00:00Z");
  const unsent = await approval.createLink({ leadId: "lead1", snapshot });
  assert.equal((await call("get", tokenOf(old.url))).statusCode, 200, "a link that never went out does not replace it");
  const newer = await approval.createLink({ leadId: "lead1", snapshot: { ...snapshot, total: "$1,300.00" } });
  await approval.markSent(newer.id);
  const replaced = await call("post", tokenOf(old.url));
  assert.equal(replaced.statusCode, 409);
  assert.match(replaced.body, /newer version/);
  assert.ok(unsent);

  const dated = await approval.createLink({ leadId: "lead2", snapshot, validUntilDay: "2026-12-11" });
  const expired = await call("post", tokenOf(dated.url));
  assert.equal(expired.statusCode, 409);
  assert.match(expired.body, /expired/);
  assert.equal(leadUpdates.length, 0);

  assert.equal((await call("get", "not-a-real-token")).statusCode, 404);
  assert.equal((await call("get", "A".repeat(43))).statusCode, 404);
});

test("the estimate email carries the green Approve Estimate button and every customer detail the lead has", async () => {
  const { buildMetalworksEstimateEmail } = await import("../src/metalworks-crm.js");
  const lead = {
    _id: "64b0000000000000000abc12", fullName: "Cliente de Prueba", email: "client@example.test", phone: "+13125550100",
    addressLine: "1 Sample Ave", city: "Chicago", zipCode: "60632", projectType: "Steel handrail",
    clientDocumentType: "estimate", clientDocumentDescription: "New handrail.", estimateAmount: 1200,
  };
  const url = "https://totalelitecoaching.com/chicago-metalworks/estimate/" + "x".repeat(43);
  const email = buildMetalworksEstimateEmail(lead, "", { approvalUrl: url });
  assert.match(email.html, /Approve Estimate/);
  assert.match(email.html, /#15803d/);
  assert.ok(email.html.includes(url));
  assert.match(email.text, /Approve this estimate here: https:/);
  assert.match(email.html, /1 Sample Ave, Chicago, 60632/);
  assert.match(email.html, /\+13125550100|312/);
  const invoice = buildMetalworksEstimateEmail({ ...lead, clientDocumentType: "invoice" });
  assert.doesNotMatch(invoice.html, /Approve Estimate/);
  assert.match(invoice.text, /To move forward, reply/);
});

test("the email link and the text link of the same estimate are one estimate: neither replaces the other, approving one approves both", async () => {
  const { approval, call, leadUpdates, alerts, time } = setup();
  const byEmail = await approval.createLink({ leadId: "lead1", snapshot, docKey: "v1" });
  await approval.markSent(byEmail.id);
  time.now = new Date("2026-12-11T18:30:00Z");
  const byText = await approval.createLink({ leadId: "lead1", snapshot, docKey: "v1" });
  await approval.markSent(byText.id);
  assert.match((await call("get", tokenOf(byEmail.url))).body, /Approve Estimate/, "the email link still works after the text went out");
  assert.match((await call("post", tokenOf(byText.url))).body, /Thank you, Cliente!/);
  const fromEmail = await call("post", tokenOf(byEmail.url));
  assert.match(fromEmail.body, /was approved on/);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(leadUpdates.length, 2, "approved once");
  assert.equal(alerts.length, 1);
  // A changed estimate (another key) still replaces both.
  const changed = await approval.createLink({ leadId: "lead2", snapshot, docKey: "a" });
  await approval.markSent(changed.id);
  time.now = new Date("2026-12-11T19:00:00Z");
  const newer = await approval.createLink({ leadId: "lead2", snapshot: { ...snapshot, total: "$1,300.00" }, docKey: "b" });
  await approval.markSent(newer.id);
  assert.equal((await call("get", tokenOf(changed.url))).statusCode, 409);
});

test("an invoice link shows the balance and the PDF, with nothing to approve", async () => {
  const pdfs = [];
  const { approval, call, leadUpdates } = setup({ createPdf: async (doc, date) => { pdfs.push({ doc, date }); return Buffer.from("%PDF-1.7 test"); } });
  const invoice = { ...snapshot, documentType: "invoice", documentLabel: "Invoice", total: "$1,200.00", deposit: "$200.00", balanceDue: "$1,000.00" };
  const link = await approval.createLink({ leadId: "lead1", snapshot: invoice, docKey: "inv" });
  await approval.markSent(link.id);
  assert.match(link.url, /\/chicago-metalworks\/invoice\/[A-Za-z0-9_-]{43}$/);
  const pathInvoice = "/chicago-metalworks/invoice/:token";
  const page = await call("get", tokenOf(link.url), pathInvoice);
  assert.equal(page.statusCode, 200);
  assert.match(page.body, /Invoice CMW-ABC123/);
  assert.match(page.body, /Balance due/);
  assert.match(page.body, /\$1,000\.00/);
  assert.match(page.body, /Download PDF/);
  assert.doesNotMatch(page.body, /Approve Estimate/);
  await call("post", tokenOf(link.url));
  assert.equal(leadUpdates.length, 0, "an invoice is never approved");
  const pdf = await call("get", tokenOf(link.url), pathInvoice + "/pdf");
  assert.equal(pdf.contentType, "application/pdf");
  assert.equal(pdfs[0].doc.balanceDue, "$1,000.00");
  // A newer estimate does not replace the invoice.
  const estimate = await approval.createLink({ leadId: "lead1", snapshot, docKey: "est" });
  await approval.markSent(estimate.id);
  assert.equal((await call("get", tokenOf(link.url), pathInvoice)).statusCode, 200);
});

test("the estimate page offers the same PDF while the link is current, and never for a replaced one", async () => {
  const { approval, call, time } = setup({ createPdf: async () => Buffer.from("%PDF-1.7 test") });
  const link = await approval.createLink({ leadId: "lead1", snapshot: { ...snapshot, documentType: "estimate" }, docKey: "v1" });
  await approval.markSent(link.id);
  assert.match((await call("get", tokenOf(link.url))).body, /Download PDF/);
  const pdfPath = "/chicago-metalworks/estimate/:token/pdf";
  assert.equal((await call("get", tokenOf(link.url), pdfPath)).contentType, "application/pdf");
  time.now = new Date("2026-12-12T18:00:00Z");
  const newer = await approval.createLink({ leadId: "lead1", snapshot: { ...snapshot, total: "$1,300.00" }, docKey: "v2" });
  await approval.markSent(newer.id);
  const old = await call("get", tokenOf(link.url), pdfPath);
  assert.equal(old.statusCode, 409);
  assert.notEqual(old.contentType, "application/pdf");
  assert.equal((await call("get", "A".repeat(43), pdfPath)).statusCode, 404);
});
