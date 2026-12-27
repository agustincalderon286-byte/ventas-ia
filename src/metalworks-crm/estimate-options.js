import { randomBytes, randomUUID } from "node:crypto";
import path from "node:path";
import express from "express";
import { CHICAGO_DOCUMENT_COMPANY, documentTextPhone } from "./client-document.js";
import { buildChicagoDocumentPdf } from "./client-document-pdf.js";

const portal = "/metalworks-crm/estimate-options/";
const api = "/api/metalworks-crm/leads/:leadId/estimate-options";
const customerPortal = "/chicago-metalworks/estimate-options";
const customerOrigin = "https://totalelitecoaching.com";
const objectId = /^[a-f0-9]{24}$/i;
const tokenPattern = /^[A-Za-z0-9_-]{43}$/;
const emailPattern = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const currency = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const dateLabel = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", dateStyle: "medium" });
const chicagoDay = (date) => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Chicago" }).format(date);
const money = (cents) => currency.format(cents / 100);
const clean = (value) => typeof value === "string" ? value.trim() : "";
const escapeHtml = (value) => String(value ?? "").replace(/[&<>"']/g, (char) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);

function fail(status, message) {
  throw Object.assign(new Error(message), { status });
}

function field(value, limit, label, required = false) {
  const result = clean(value);
  if ((required && !result) || result.length > limit) fail(400, `Revisa ${label}.`);
  return result;
}

function visualLink(value) {
  const raw = field(value, 2048, "el enlace de la vista 3D");
  if (!raw) return "";
  const url = URL.canParse(raw) ? new URL(raw) : null;
  if (!url || url.protocol !== "https:" || url.username || url.password || url.href.length > 2048) {
    fail(400, "Usa un enlace público HTTPS para la vista 3D.");
  }
  return url.href;
}

function validateDate(value) {
  if (!value) return "";
  const time = Date.parse(value + "T00:00:00Z");
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value) || !Number.isFinite(time) || new Date(time).toISOString().slice(0, 10) !== value) {
    fail(400, "Revisa la fecha de vigencia.");
  }
  return value;
}

export function normalizeEstimateOptions(input) {
  if (!Array.isArray(input?.options) || !input.options.length || input.options.length > 8) {
    fail(400, "Incluye de 1 a 8 alternativas.");
  }
  const names = new Set();
  const options = input.options.map((option, index) => {
    const label = `la opción ${index + 1}`;
    const title = field(option?.title, 100, `el nombre de ${label}`, true);
    const key = title.normalize("NFKC").replace(/\s+/g, " ").toLowerCase();
    if (names.has(key)) fail(400, "Usa un nombre distinto para cada opción.");
    names.add(key);
    const description = field(option.description, 12000, `el alcance de ${label}`, true);
    const exclusions = field(option.exclusions, 8000, `las exclusiones de ${label}`);
    const warranty = field(option.warranty, 4000, `la garantía de ${label}`);
    if (!Array.isArray(option.items) || !option.items.length || option.items.length > 50) {
      fail(400, `Incluye de 1 a 50 partidas en ${label}.`);
    }
    const items = option.items.map((item, itemIndex) => {
      const itemLabel = `la partida ${itemIndex + 1} de ${label}`;
      const itemDescription = field(item?.description, 1600, `la descripción de ${itemLabel}`, true);
      const quantity = Number.isFinite(item.quantity) ? String(item.quantity) : clean(item.quantity);
      const price = Number.isFinite(item.unitPrice) ? String(item.unitPrice) : clean(item.unitPrice);
      if (!/^\d{1,5}(?:\.\d{1,3})?$/.test(quantity) || Number(quantity) <= 0 ||
          !/^\d{1,7}(?:\.\d{1,2})?$/.test(price)) {
        fail(400, `Revisa la cantidad y el precio de ${itemLabel}.`);
      }
      const unitCents = Math.round(Number(price) * 100);
      const quantityMillis = Math.round(Number(quantity) * 1000);
      return {
        description: itemDescription, quantity: quantityMillis / 1000, unitCents,
        amountCents: Math.round(quantityMillis * unitCents / 1000),
      };
    });
    const totalCents = items.reduce((sum, item) => sum + item.amountCents, 0);
    if (totalCents <= 0 || totalCents > 1_000_000_000) fail(400, `Revisa el total de ${label}.`);
    return { title, description, exclusions, warranty, items, totalCents, visualUrl: visualLink(option.visualUrl) };
  });
  return { validUntil: validateDate(clean(input.validUntil)), hideWorkDate: input.hideWorkDate === true, options };
}

function estimateSnapshots(proposalId, base, draft) {
  const validUntil = draft.validUntil ? dateLabel.format(new Date(draft.validUntil + "T00:00:00Z")) : "";
  return draft.options.map((option, index) => ({
    ...base, optionLayout: 2, visualUrl: option.visualUrl, workDate: draft.hideWorkDate ? "" : base.workDate,
    reference: `CMW-${String(proposalId).slice(-8).toUpperCase()}-${String.fromCharCode(65 + index)}`,
    documentType: "estimate", documentLabel: "Estimate", optionTitle: option.title,
    description: option.description, exclusions: option.exclusions, warranty: option.warranty, items: option.items,
    totalAmount: option.totalCents / 100, total: money(option.totalCents), validUntil,
  }));
}

function defineModel(mongoose) {
  if (mongoose.models.MetalworksEstimateOptions) return mongoose.models.MetalworksEstimateOptions;
  const schema = new mongoose.Schema({
    leadId: { type: mongoose.Schema.Types.ObjectId, index: true, required: true },
    revision: { type: String, required: true },
    draft: mongoose.Schema.Types.Mixed,
    documents: mongoose.Schema.Types.Mixed,
    issueAt: Date,
    token: { type: String, index: true, select: false },
    publishedAt: Date, deliveredAt: Date, chosenAt: Date, chosenIndex: Number,
  }, { timestamps: true });
  return mongoose.model("MetalworksEstimateOptions", schema);
}

function candidatePage(record, token, status, previewBase = "") {
  const s = record?.documents?.[0] || {};
  const isApproved = record?.chosenIndex != null;
  const url = previewBase || customerPortal + "/" + token;
  const pdfUrl = index => escapeHtml(url + "/pdf/" + index +
    (previewBase ? "?revision=" + encodeURIComponent(record.revision) : ""));
  const docs = record?.documents || [];
  const summary = docs.map((doc, index) => `<a class="choice" href="#option-${index}">
    <b>${String.fromCharCode(65 + index)}</b><span>${escapeHtml(doc.optionTitle)}</span>
    <strong>${escapeHtml(doc.total)}</strong></a>`).join("");
  const renderItem = (item) => `<tr><td>${escapeHtml(item.description)}</td><td>${item.quantity}</td><td>${money(item.unitCents)}</td><td>${money(item.amountCents)}</td></tr>`;
  const options = docs.map((doc, index) => `<article id="option-${index}">
<h2>${escapeHtml(doc.optionTitle)} <small>${escapeHtml(doc.reference)}</small></h2>
${isApproved && index === record.chosenIndex ? '<p class="confirmed">Accepted</p>' : ""}
<p>${escapeHtml(doc.description)}</p>
<div class="scroll"><table><thead><tr><th>Item</th><th>Qty</th><th>Unit price</th><th>Amount</th></tr></thead>
<tbody>${doc.items.map(renderItem).join("")}</tbody></table></div>
<p class="total">${escapeHtml(doc.total)}</p>
${doc.exclusions ? `<h3>Exclusions and assumptions</h3><p>${escapeHtml(doc.exclusions)}</p>` : ""}
${doc.warranty ? `<h3>Warranty</h3><p>${escapeHtml(doc.warranty)}</p>` : ""}
<div class="links"><a href="${pdfUrl(index)}" target="_blank" rel="noopener">View full estimate PDF</a>
${doc.visualUrl ? `<a href="${escapeHtml(doc.visualUrl)}" target="_blank" rel="noopener noreferrer">Explore this option in 3D ↗</a>` : ""}</div>
${previewBase && status === "open" ? '<fieldset disabled><label><input type="checkbox"> I accept the scope, pricing, and project terms in this option’s PDF.</label><br><button type="button" disabled>Accept this option</button></fieldset>' : ""}
${!previewBase && status === "open" ? `<form method="post" action="${url}/choose/${index}">
<label><input type="checkbox" name="acceptTerms" value="yes" required> I accept the scope, pricing, and project terms in this option’s PDF.</label>
<button type="submit">Accept this option</button></form>` : ""}</article>`).join("");
  const titles = {
    open: "Review your estimate options", approved: "Your selection is confirmed",
    expired: "These estimates have expired", unavailable: "This proposal is unavailable",
  };
  const detail = status === "open" ? "Compare the options and accept the one you prefer." :
    status === "approved" ? "We will contact you to confirm the next steps." :
      status === "expired" ? "Get in touch if you would like updated estimates." : "Please use the link from our latest message.";
  return `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>${titles[status]} | Chicago Metal Works &amp; Fencing</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f6f3ee;color:#1f2a35;font:16px/1.5 system-ui,sans-serif}
main{max-width:900px;margin:auto;padding:24px}header{border-bottom:2px solid #9e1c24;padding-bottom:12px}header p{color:#52606a}
article{margin-top:18px;border:1px solid #ddd4c8;background:white;padding:22px;border-radius:12px}h1,h2,h3,p{margin:0 0 8px}p{white-space:pre-line;overflow-wrap:anywhere}
h2 small{color:#52606a;font-size:14px}.scroll{overflow:auto}table{width:100%;border-collapse:collapse}td,th{padding:8px;text-align:left;border-bottom:1px solid #eee}
td:first-child{white-space:pre-line;min-width:140px}td:not(:first-child),th:not(:first-child){text-align:right;white-space:nowrap}.total{margin:10px 0;text-align:right;font-weight:750;font-size:20px}
form{margin-top:14px}form label{display:block}button{margin-top:10px;border:0;border-radius:7px;padding:11px 16px;background:#17643d;color:white;font:inherit;font-weight:700;cursor:pointer}
.choice{display:grid;grid-template-columns:auto 1fr auto;align-items:center;gap:12px;color:inherit;text-decoration:none;background:white;padding:14px;border-bottom:1px solid #e1d9cf}
.choice span,h2,header,p{overflow-wrap:anywhere;min-width:0}.choice b{color:#9e1c24}.choice:hover{background:#fbf6ef}
nav{margin:18px 0;border-radius:10px;overflow:hidden;border:1px solid #ddd4c8}
.links{display:flex;flex-wrap:wrap;gap:10px}.links a{font-weight:650;border:1px solid #bbcbd8;padding:9px 13px;border-radius:7px;text-decoration:none}
.links a+a{background:#234e78;color:white}
fieldset{border:0;margin:14px 0 0;padding:0}button:disabled{opacity:.65;cursor:default}
aside{background:#fff2ce;padding:12px 16px;margin-bottom:18px;border-radius:8px}
@media(max-width:620px){main{padding:14px}article{padding:14px}h1{font-size:1.6rem}h2{font-size:1.2rem}h2 small{display:block}.choice{padding:12px;gap:8px}.scroll{font-size:.92rem}}
a{color:#234e78}.confirmed{color:#145b34;font-weight:700}</style><body><main>
${previewBase ? '<aside><strong>Vista previa interna</strong> · La aceptación está desactivada. Este enlace requiere acceso al CRM.</aside>' : ""}
<header><strong>${escapeHtml(CHICAGO_DOCUMENT_COMPANY.name)}</strong><p>${escapeHtml(CHICAGO_DOCUMENT_COMPANY.phone)} · ${escapeHtml(CHICAGO_DOCUMENT_COMPANY.email)}</p></header>
<h1>${titles[status]}</h1><p>${detail}</p>
${s.fullName ? `<p>Prepared for ${escapeHtml(s.fullName)}</p>` : ""}
${s.jobAddress ? `<p>Job address: ${escapeHtml(s.jobAddress)}</p>` : ""}
${s.validUntil ? `<p>Valid until ${escapeHtml(s.validUntil)}</p>` : ""}
${summary ? `<nav aria-label="Compare options">${summary}</nav>` : ""}
${options}</main></body></html>`;
}

export function registerMetalworksEstimateOptions(app, {
  actions, mongoose, leads, getAuth, requireAuth, privateDir, buildSnapshot, delivery, sendSms, smsStatus,
  appendActivity, notifyTeam, now = () => new Date(), createPdf = buildChicagoDocumentPdf, model = null,
}) {
  const proposals = model || defineModel(mongoose);
  const form = express.urlencoded({ extended: false, limit: "2kb" });
  const privateHeaders = (res) => res.set({ "Cache-Control": "no-store", "Referrer-Policy": "no-referrer" });
  const publicHeaders = (res) => privateHeaders(res).set("Content-Security-Policy",
    "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'");

  function route(handler) {
    return async (req, res) => {
      privateHeaders(res);
      try {
        const auth = await requireAuth(req, res);
        if (!auth) return;
        if (!objectId.test(req.params.leadId || "")) fail(404, "No encontré el cliente.");
        if (req.method === "POST" && !req.is("application/json")) fail(415, "Usa JSON para guardar el estimado.");
        const lead = await leads.findById(req.params.leadId).lean();
        if (!lead) fail(404, "No encontré el cliente.");
        return await handler(req, res, lead, auth);
      } catch (error) {
        if (!error.status) console.error("[estimate-options]", error.name);
        res.status(error.status || 500).json({ error: error.status ? error.message : "No pude completar la operación del estimado." });
      }
    };
  }

  async function findOwned(lead, id) {
    if (!objectId.test(id || "")) fail(404, "No encontré la propuesta.");
    const record = await proposals.findOne({ _id: id, leadId: lead._id }).select("+token").lean();
    if (!record) fail(404, "No encontré la propuesta.");
    return record;
  }

  const statusOf = (record) => !record ? "unavailable" :
    record.chosenAt ? "approved" : record.draft.validUntil && chicagoDay(now()) > record.draft.validUntil ? "expired" : "open";

  const staffRecord = (record) => ({
    id: String(record._id), revision: record.revision, draft: record.draft, issueAt: record.issueAt,
    publishedAt: record.publishedAt, deliveredAt: record.deliveredAt, chosenIndex: record.chosenIndex,
    chosenAt: record.chosenAt,
  });

  app.get(portal, async (req, res) => {
    privateHeaders(res);
    const auth = await getAuth(req, { touch: false });
    if (!auth?.email) return res.redirect("/metalworks-crm/login/?next=" + encodeURIComponent(req.originalUrl));
    return res.sendFile(path.join(privateDir, "metalworks-estimate-options.html"), { cacheControl: false });
  });

  const listProposals = route(async (_req, res, lead) => {
    const base = buildSnapshot(lead);
    const records = await proposals.find({ leadId: lead._id }).sort({ updatedAt: -1 }).limit(30).lean();
    res.json({
      customer: { name: base.fullName, email: base.email, phone: base.phone, address: base.jobAddress, scope: base.description },
      proposals: records.map(staffRecord),
    });
  });
  app.get(api, listProposals);

  const saveProposal = route(async (req, res, lead) => {
    const draft = normalizeEstimateOptions(req.body);
    const issueAt = now();
    const revision = randomUUID();
    const base = buildSnapshot(lead);
    if (req.body.id) {
      const previous = await findOwned(lead, req.body.id);
      const saved = await proposals.findOneAndUpdate(
        { _id: previous._id, leadId: lead._id, revision: req.body.revision, publishedAt: null },
        { $set: { draft, issueAt, revision, documents: estimateSnapshots(previous._id, base, draft) } },
        { new: true },
      ).lean();
      if (!saved) fail(409, "La propuesta cambió o ya está publicada. Vuelve a abrirla.");
      return res.json(staffRecord(saved));
    }
    const record = new proposals({ leadId: lead._id, draft, issueAt, revision });
    record.documents = estimateSnapshots(record._id, base, draft);
    await record.save();
    return res.status(201).json(staffRecord(record));
  });
  app.post(api, saveProposal);

  async function pdf(res, record, index) {
    const doc = /^\d+$/.test(index) ? record.documents[Number(index)] : null;
    if (!doc) return res.status(404).send("Estimate not found.");
    const bytes = await createPdf(doc, new Date(record.issueAt));
    res.set("Content-Disposition", `inline; filename="${doc.reference}.pdf"`);
    return res.type("application/pdf").send(Buffer.from(bytes));
  }

  const readPdf = route(async (req, res, lead) => {
    const record = await findOwned(lead, req.params.id);
    if (req.query.revision !== record.revision) fail(409, "Actualiza la vista previa de la propuesta.");
    return pdf(res, record, req.params.index);
  });
  app.get(api + "/:id/pdf/:index", readPdf);

  app.get(api + "/:id/preview", route(async (req, res, lead) => {
    const record = await findOwned(lead, req.params.id);
    if (req.query.revision !== record.revision) fail(409, "Actualiza la vista previa de la propuesta.");
    const staffPath = api.replace(":leadId", req.params.leadId) + "/" + req.params.id;
    publicHeaders(res);
    res.type("html").send(candidatePage(record, "", statusOf(record), staffPath));
  }));

  const deliverProposal = route(async (req, res, lead, auth) => {
    let record = await findOwned(lead, req.params.id);
    if (record.revision !== req.body?.revision || record.chosenAt) fail(409, "La propuesta cambió. Vuelve a abrirla.");
    if (lead.estimateApprovedAt) fail(409, "Este proyecto ya tiene un estimado aprobado.");
    if (statusOf(record) === "expired") fail(409, "Actualiza la fecha de una propuesta vencida antes de enviarla.");
    const s = record.documents[0];
    const current = buildSnapshot(lead);
    if (s.email !== current.email || s.phone !== current.phone || s.fullName !== current.fullName || s.jobAddress !== current.jobAddress) {
      fail(409, "Los datos del cliente cambiaron. Guarda y revisa un borrador actualizado.");
    }
    const emailOk = emailPattern.test(s.email || "");
    const phone = documentTextPhone(s.phone);
    const canText = phone && (await smsStatus(phone)).canText;
    if (!emailOk && !canText) fail(400, "Agrega un correo válido o confirma que el cliente puede recibir textos.");
    if (auth.apiKeyId && (record.deliveredAt || req.body.email !== (emailOk ? s.email : "") ||
        req.body.sms !== (canText ? phone : ""))) fail(409, "Revisa la entrega o el destinatario antes de enviar.");
    if (!record.publishedAt) {
      await proposals.updateOne({ _id: record._id, publishedAt: null, revision: record.revision },
        { $set: { token: randomBytes(32).toString("base64url"), publishedAt: now() } });
      const published = await findOwned(lead, req.params.id);
      if (published.revision !== record.revision || !published.token) fail(409, "La propuesta cambió antes de publicarse.");
      record = published;
    }
    const url = customerOrigin + customerPortal + "/" + record.token;
    const summary = record.documents.map(doc => `${doc.optionTitle} — ${doc.total}`).join("\n");
    const subject = "Your estimate options from Chicago Metal Works & Fencing";
    const visuals = record.documents.filter(doc => doc.visualUrl);
    const modelText = visuals.map(doc => "\n\nExplore in 3D · " + doc.optionTitle + "\n" + doc.visualUrl).join("");
    const modelHtml = visuals.map(doc =>
      `<p><a href="${escapeHtml(doc.visualUrl)}">Explore in 3D · ${escapeHtml(doc.optionTitle)}</a></p>`).join("");
    const body = `Hi ${s.firstName || "there"},\n\nHere are your estimate options. View each full estimate and accept the option you prefer.\n\n${summary}\n\n${url}${modelText}\n\nChicago Metal Works & Fencing\n${CHICAGO_DOCUMENT_COMPANY.phone}`;
    const deliveryKey = "estimate-options:" + record._id + ":" + record.revision;
    const results = await Promise.allSettled([
      emailOk ? delivery.send({
        leadId: lead._id, snapshot: s, deliveryKey, attachPdf: false,
        message: { subject, text: body, html: `<p>${escapeHtml(s.firstName || "Hello")},</p><p>Review your estimate options and accept the option you prefer.</p><p>${escapeHtml(summary).replace(/\n/g, "<br>")}</p><p><a href="${escapeHtml(url)}">View estimate options</a></p>${modelHtml}<p>Chicago Metal Works &amp; Fencing<br>${escapeHtml(CHICAGO_DOCUMENT_COMPANY.phone)}</p>` },
      }) : null,
      canText ? delivery.sendText({ leadId: lead._id, snapshot: s, deliveryKey,
        deliver: () => sendSms(phone, `Chicago Metal Works & Fencing: review your estimate options and accept the option you prefer: ${url}`,
          { leadId: lead._id, actor: auth.email, agent: auth.apiKeyLabel }),
      }) : null,
    ]);
    const [email, text] = results.map((result) => {
      if (result.status === "fulfilled") return result.value;
      console.error("[estimate-options] delivery", result.reason?.name);
      return { delivered: false, error: "No pude confirmar el envío por este canal." };
    });
    if (email?.delivered || text?.delivered) {
      const deliveredAt = now();
      const firstDelivery = await proposals.updateOne({ _id: record._id, deliveredAt: null }, { $set: { deliveredAt } });
      if (firstDelivery.modifiedCount) {
        await appendActivity({ leadId: lead._id, activityType: "estimate_options_sent", title: "Opciones de estimado enviadas",
          body: summary, meta: { proposalId: String(record._id) } }).catch(error => console.error("[estimate-options] activity", error.name));
      }
      record.deliveredAt ||= deliveredAt;
    }
    if (auth.apiKeyId) {
      return res.json({ proposal: staffRecord(record), delivered: !!(email?.delivered || text?.delivered),
        channels: { email: !!email?.delivered, sms: !!text?.delivered } });
    }
    res.json({ proposal: staffRecord(record), email, text });
  });
  app.post(api + "/:id/send", deliverProposal);

  const optionsPath = "/leads/:leadId/estimate-options";
  actions?.read(optionsPath, listProposals);
  actions?.read(optionsPath + "/:id/pdf/:index", readPdf);
  async function customer(leadId) {
    if (!objectId.test(leadId)) fail(400, "Ficha inválida.");
    const lead = await leads.findById(leadId).lean();
    if (!lead) fail(404, "No encontré el cliente.");
    if (lead.estimateApprovedAt) fail(409, "Ya hay una propuesta aprobada.");
    return lead;
  }
  actions?.post(optionsPath, async ({ leadId }, input) => {
    const lead = await customer(leadId);
    if (input.id) {
      const prior = await findOwned(lead, input.id);
      if (prior.revision !== input.revision || prior.publishedAt) fail(409, "La propuesta ya cambió o se envió.");
    }
    return { action: "Guardar borrador sin enviar", customer: buildSnapshot(lead), draft: normalizeEstimateOptions(input) };
  }, saveProposal);
  actions?.post(optionsPath + "/:id/send", async ({ leadId, id }, input) => {
    const lead = await customer(leadId);
    const record = await findOwned(lead, id);
    if (record.revision !== input.revision || record.deliveredAt || statusOf(record) !== "open")
      fail(409, "Revisa la versión, vigencia y envío de esta propuesta.");
    const s = record.documents[0], current = buildSnapshot(lead);
    if (["email","phone","fullName","jobAddress"].some(k => current[k] !== s[k])) fail(409, "Actualiza el borrador.");
    const phone = documentTextPhone(s.phone);
    const email = emailPattern.test(s.email || "") ? s.email : "";
    const sms = phone && (await smsStatus(phone)).canText ? phone : "";
    if (!email && !sms) fail(409, "Sin destinatario disponible.");
    return { action: "Enviar opciones por los canales indicados", customer: s.fullName, address: s.jobAddress,
      email, sms, proposal: staffRecord(record) };
  }, (req, res, auth, data) => {
    req.body = { revision: data.proposal.revision, email: data.email, sms: data.sms };
    return deliverProposal(req, res);
  });

  async function publicRecord(token) {
    if (!tokenPattern.test(token || "")) return null;
    return proposals.findOne({ token, publishedAt: { $ne: null } }).lean();
  }

  app.get(customerPortal + "/:token", async (req, res, next) => {
    try {
      publicHeaders(res);
      const record = await publicRecord(req.params.token);
      const status = statusOf(record);
      res.status(status === "unavailable" ? 404 : 200).type("html").send(candidatePage(record, req.params.token, status));
    } catch (error) { next(error); }
  });

  app.get(customerPortal + "/:token/pdf/:index", async (req, res, next) => {
    try {
      publicHeaders(res);
      const record = await publicRecord(req.params.token);
      if (!record) return res.status(404).send("Estimate not found.");
      return await pdf(res, record, req.params.index);
    } catch (error) { next(error); }
  });

  app.post(customerPortal + "/:token/choose/:index", form, async (req, res, next) => {
    try {
      publicHeaders(res);
      const record = await publicRecord(req.params.token);
      if (statusOf(record) !== "open") return res.redirect(303, customerPortal + "/" + (record ? req.params.token : "unavailable"));
      const index = /^\d+$/.test(req.params.index) ? Number(req.params.index) : -1;
      const doc = record.documents[index];
      if (!doc || req.body?.acceptTerms !== "yes") return res.status(400).send("Select an option and accept its project terms.");
      const chosenAt = now();
      if (record.draft.validUntil && chicagoDay(chosenAt) > record.draft.validUntil) {
        return res.redirect(303, customerPortal + "/" + req.params.token);
      }

      const chosen = await mongoose.connection.transaction(async (session) => {
        const result = await proposals.updateOne(
          { _id: record._id, chosenAt: null, token: req.params.token },
          { $set: { chosenAt, chosenIndex: index } }, { session },
        );
        if (!result.modifiedCount) return false;
        const lead = await leads.updateOne({ _id: record.leadId, estimateApprovedAt: null }, { $set: {
          estimateApprovedAt: chosenAt, status: "won", clientDocumentType: "invoice",
          estimateAmount: doc.totalAmount, clientDocumentDescription: doc.description,
          clientDocumentWarranty: doc.warranty, lastContactAt: chosenAt,
        } }, { session });
        if (!lead.matchedCount) fail(409, "An estimate has already been approved for this project. Please contact us to make changes.");
        await leads.updateOne({ _id: record.leadId, soldAt: null }, { $set: { soldAt: chosenAt } }, { session });
        return true;
      });
      if (chosen) {
        await appendActivity({ leadId: record.leadId, activityType: "estimate_approved", title: "El cliente eligió una opción",
          body: `${doc.optionTitle} · ${doc.reference} · ${doc.total}`,
          meta: { proposalId: String(record._id), reference: doc.reference, total: doc.totalAmount },
        }).catch(error => console.error("[estimate-options] activity", error.name));
        void Promise.resolve().then(() => notifyTeam(record.leadId)).catch(error => console.error("[estimate-options] alert", error.name));
      }
      return res.redirect(303, customerPortal + "/" + req.params.token);
    } catch (error) {
      if (error.status === 409) return res.status(409).send(error.message);
      return next(error);
    }
  });
}
