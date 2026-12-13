import assert from "node:assert/strict";
import test from "node:test";
import { PDFDocument } from "pdf-lib";
import { CHICAGO_DOCUMENT_EMAIL, prepareChicagoDocument, validateChicagoDocument } from "../src/metalworks-crm/client-document.js";
import { buildChicagoDocumentPdf } from "../src/metalworks-crm/client-document-pdf.js";
import { chicagoDocumentKey, createChicagoDocumentDelivery } from "../src/metalworks-crm/client-document-mail.js";

const customer = {
  fullName: "María López", phoneDisplay: "(312) 555-0100", email: "client@example.test", location: "123 Sample Avenue, Chicago",
  projectType: "Steel gate repair", clientDocumentDescription: "Repair the frame and reweld the hinges.",
  estimateAmount: 625, invoiceDepositAmount: 125,
};
const estimate = {
  fullName: customer.fullName, email: customer.email, location: customer.location, documentType: "invoice",
  documentLabel: "Invoice", projectLabel: customer.projectType, description: customer.clientDocumentDescription,
  totalAmount: 625, depositAmount: 125, total: "$625.00", deposit: "$125.00", balanceDue: "$500.00",
};

test("dictation completes the client document without replacing unrelated or private fields", async () => {
  const first = await prepareChicagoDocument({
    transcript: "Se repara el portón de acero por 625 dólares", current: { fullName: customer.fullName },
    apiKey: "fixture",
    request: async (payload) => {
      assert.equal(payload.store, false);
      assert.match(payload.input[0].content, /Nunca inventes datos/);
      return { response: { ok: true }, data: { output_text: JSON.stringify({
        projectType: customer.projectType, clientDocumentDescription: customer.clientDocumentDescription,
        estimateAmount: 625, clientDocumentWarranty: null, privateNotes: "never return this field",
      }) } };
    },
  });
  assert.deepEqual(first.missing, ["correo o celular del cliente"]);
  assert.equal(first.ready, false);
  assert.equal(first.updates.estimateAmount, 625);
  assert.equal(first.updates.privateNotes, undefined);
  assert.equal(first.updates.clientDocumentWarranty, undefined);
  const resolved = { ...customer, ...first.updates };
  assert.equal(validateChicagoDocument({ toObject: () => resolved }).ready, true);
  assert.match(validateChicagoDocument({ ...resolved, invoiceDepositAmount: 900 }).issues[0], /superar/);
  // A document can go out without the customer's name or address. It needs an email, a US cell for
  // the text, or both.
  const work = { projectType: "Gate", clientDocumentDescription: "Repair.", estimateAmount: 100 };
  assert.equal(validateChicagoDocument({ email: customer.email, ...work }).ready, true);
  assert.equal(validateChicagoDocument({ phoneDisplay: "(312) 555-0100", ...work }).ready, true, "a phone alone is enough");
  assert.equal(validateChicagoDocument({ phone: "+13125550100", ...work }).ready, true);
  assert.equal(validateChicagoDocument({ ...resolved, email: "" }).ready, true, "the lead still has its phone");
  assert.deepEqual(validateChicagoDocument({ ...resolved, email: "", phoneDisplay: "" }).missing, ["correo o celular del cliente"]);
  assert.deepEqual(validateChicagoDocument({ ...work, phoneDisplay: "555-0100" }).missing, ["correo o celular del cliente"]);
  assert.deepEqual(validateChicagoDocument({ ...work, email: "client@example" }).missing, ["correo del cliente"]);
  const typo = validateChicagoDocument({ ...work, email: "client@example", phoneDisplay: "(312) 555-0100" });
  assert.equal(typo.ready, false, "a mistyped email is never skipped silently");
  assert.match(typo.issues[0], /no es válido/);
});

test("PDF attachment can be reopened and long customer scopes fit across pages", async () => {
  // An estimate is the price page plus the one-page project terms; an invoice has no terms page.
  const short = await PDFDocument.load(await buildChicagoDocumentPdf(estimate));
  assert.equal(short.getPageCount(), 1);
  const quote = await PDFDocument.load(await buildChicagoDocumentPdf({ ...estimate, documentType: "estimate", documentLabel: "Estimate" }));
  assert.equal(quote.getPageCount(), 2);
  const long = await PDFDocument.load(await buildChicagoDocumentPdf({
    ...estimate, description: Array(64).fill("Repair the existing handrail and inspect its fasteners.").join("\n"),
  }));
  assert.ok(long.getPageCount() > 1);
});

test("an explicitly supplied email survives an AI spelling change and ambiguous addresses require review", async () => {
  const args = {
    current: customer,
    apiKey: "fixture",
    request: async () => ({ response: { ok: true }, data: { output_text: JSON.stringify({ email: "mistyped@example.com" }) } }),
  };
  const exact = await prepareChicagoDocument({ ...args, transcript: "El correo correcto es quotes@example.com." });
  assert.equal(exact.updates.email, "quotes@example.com");
  const ambiguous = await prepareChicagoDocument({ ...args, transcript: "Correo: quotes@example.com o client@example.com." });
  assert.equal(ambiguous.updates.email, undefined);
  assert.equal(ambiguous.ready, false);
  assert.match(ambiguous.issues[0], /más de un correo/);
  assert.equal(validateChicagoDocument({ ...customer, email: "quotes@example.com." }).ready, false);
});

test("the official mailbox sends the PDF once and repeated sends reuse the delivery result", async () => {
  const events = new Map();
  const outgoing = [];
  const model = {
    findById: (id) => ({ lean: async () => events.get(id) }),
    create: async (event) => { if (events.has(event._id)) throw Object.assign(new Error(), { code: 11000 }); events.set(event._id, event); },
    updateOne: async (filter, { $set }) => Object.assign(events.get(filter._id), $set),
    deleteOne: async (filter) => events.delete(filter._id),
  };
  const service = createChicagoDocumentDelivery({
    mongoose: { Schema: class {}, models: { MetalworksDocumentDelivery: model } },
    env: { CMWF_DOCUMENT_MAIL_TOKEN: "fixture-mail-token" },
    createPdf: async () => Buffer.from("%PDF-fixture"),
    fetchImpl: async (url, request) => {
      if (url.endsWith("/me")) return new Response(JSON.stringify({ data: { mailboxes: [
        { address: "other@example.test", resourceId: "different-mailbox" },
        { address: CHICAGO_DOCUMENT_EMAIL, resourceId: "official-mailbox" },
      ] } }));
      assert.ok(url.endsWith("/official-mailbox/send"));
      outgoing.push(JSON.parse(request.body));
      return new Response(null, { status: 204 });
    },
  });
  const args = { leadId: "test-lead", snapshot: estimate, message: { subject: "Invoice", text: "Hello" } };
  assert.deepEqual(await service.send(args), { delivered: true });
  assert.deepEqual(await service.send(args), { delivered: true, alreadySent: true });
  assert.equal(outgoing.length, 1);
  assert.deepEqual(outgoing[0].to, [customer.email]);
  assert.equal(outgoing[0].attachments[0].contentType, "application/pdf");
  assert.equal(Buffer.from(outgoing[0].attachments[0].content, "base64").toString(), "%PDF-fixture");
});

test("the text with the document link goes out once per version, and a text that did not go out can be tried again", async () => {
  const events = new Map();
  const model = {
    findById: (id) => ({ lean: async () => events.get(id) }),
    create: async (event) => { if (events.has(event._id)) throw Object.assign(new Error(), { code: 11000 }); events.set(event._id, event); },
    updateOne: async (filter, { $set }) => Object.assign(events.get(filter._id), $set),
    deleteOne: async (filter) => events.delete(filter._id),
  };
  const service = createChicagoDocumentDelivery({
    mongoose: { Schema: class {}, models: { MetalworksDocumentDelivery: model } }, env: {},
  });
  let tries = 0;
  const refused = await service.sendText({ leadId: "lead", snapshot: estimate, deliver: async () => { tries += 1; return { ok: false, reason: "no_consent" }; } });
  assert.deepEqual(refused, { delivered: false, reason: "no_consent" });
  const sent = await service.sendText({ leadId: "lead", snapshot: estimate, deliver: async () => { tries += 1; return { ok: true }; } });
  assert.deepEqual(sent, { delivered: true });
  const again = await service.sendText({ leadId: "lead", snapshot: estimate, deliver: async () => { tries += 1; return { ok: true }; } });
  assert.deepEqual(again, { delivered: true, alreadySent: true });
  assert.equal(tries, 2);
  const changed = await service.sendText({ leadId: "lead", snapshot: { ...estimate, totalAmount: 700 }, deliver: async () => { tries += 1; return { ok: true }; } });
  assert.deepEqual(changed, { delivered: true }, "a changed document is a new text");
  assert.equal(events.has(chicagoDocumentKey("lead", estimate) + ":sms"), true);
  assert.equal(events.has(chicagoDocumentKey("lead", estimate)), false, "the text does not count as the email");
});
