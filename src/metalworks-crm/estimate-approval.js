import { createHash, randomBytes } from "node:crypto";
import express from "express";
import { METALWORKS_CRM_ORIGIN } from "./origin.js";
import { CHICAGO_DOCUMENT_COMPANY } from "./client-document.js";
import { CHICAGO_ESTIMATE_TERMS } from "./client-document-terms.js";
import { buildChicagoDocumentPdf } from "./client-document-pdf.js";

// Customers approve an estimate from a green button in the estimate email. The link opens a page
// with the estimate and its terms; only pressing "Approve Estimate" on that page approves it
// (mail scanners that open links never approve anything). The team gets an alert right away.
// The same link goes out by text. Invoices get a page too, to view and download, with nothing to approve.
const publicPath = "/chicago-metalworks/estimate/:token";
const invoicePath = "/chicago-metalworks/invoice/:token";
const origin = "https://totalelitecoaching.com";
const logoPath = "/metalworks-crm/assets/brand/invoice-estimate-logo-trimmed.png";
const tokenPattern = /^[A-Za-z0-9_-]{40,60}$/;
const hashToken = (token) => createHash("sha256").update(token).digest("hex");
const escapeHtml = (value) => String(value ?? "").replace(/[&<>"']/g, (char) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
const chicagoDay = (date) => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Chicago" }).format(date);
const longDate = (date) => new Intl.DateTimeFormat("en-US", {
  timeZone: "America/Chicago", dateStyle: "long", timeStyle: "short",
}).format(date);

function defineModel(mongoose) {
  if (mongoose.models.MetalworksEstimateApproval) return mongoose.models.MetalworksEstimateApproval;
  const schema = new mongoose.Schema({
    _id: String,
    leadId: { type: mongoose.Schema.Types.ObjectId, index: true },
    reference: String,
    snapshot: {
      fullName: String, email: String, phone: String, jobAddress: String, projectLabel: String,
      description: String, warranty: String, total: String, totalAmount: Number,
      validUntil: String, validUntilDay: String,
      depositAmount: Number, deposit: String, balanceDue: String, workDate: String,
    },
    // "invoice" for invoices; estimates made before invoices had pages have no kind.
    kind: String,
    payment: Boolean,
    // The version of the document: every link sent for it (email, text) shares this key.
    docKey: { type: String, index: true },
    // Everything the PDF needs, so the customer can download the same document again.
    document: mongoose.Schema.Types.Mixed,
    createdAt: { type: Date, default: Date.now },
    sentAt: Date,
    approvedAt: Date,
    approvedIp: String,
    approvedUserAgent: String,
  }, { versionKey: false });
  return mongoose.model("MetalworksEstimateApproval", schema);
}

function page(title, body) {
  return `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex"><title>${escapeHtml(title)} | ${escapeHtml(CHICAGO_DOCUMENT_COMPANY.name)}</title>
<style>
body{margin:0;background:#f6f3ee;font-family:-apple-system,system-ui,Segoe UI,Arial,sans-serif;color:#1f2a35;line-height:1.5}
main{max-width:640px;margin:0 auto;padding:24px 18px 48px}
.card{background:#fff;border:1px solid #e3ddd2;border-radius:18px;padding:24px;margin-top:16px}
header{display:flex;align-items:center;gap:14px}header img{width:150px;height:auto}
header div{font-size:14px;color:#5b6770}header strong{display:block;color:#1f2a35;font-size:16px}
h1{font-size:28px;margin:0 0 4px}.muted{color:#5b6770;font-size:14px}
h2{font-size:15px;color:#9e1c24;margin:18px 0 4px}p{margin:0 0 8px;white-space:pre-line}
.total{display:flex;justify-content:space-between;font-size:20px;font-weight:700;border-top:1px solid #e3ddd2;margin-top:18px;padding-top:14px}
details{margin-top:18px;border:1px solid #e3ddd2;border-radius:12px;padding:12px 14px}summary{font-weight:700;cursor:pointer}
details h3{font-size:14px;margin:12px 0 2px}details p{font-size:14px}
button{display:block;width:100%;margin-top:20px;padding:16px;border:0;border-radius:12px;background:#15803d;color:#fff;font-size:18px;font-weight:700;cursor:pointer}
.note{font-size:13px;color:#5b6770;text-align:center;margin-top:10px}
.line{display:flex;justify-content:space-between;color:#5b6770;margin-top:8px}.due{border-top:0;margin-top:6px;padding-top:0}
a.pdf{display:block;margin-top:14px;padding:13px;border:1px solid #d6cfc2;border-radius:12px;text-align:center;font-weight:600;text-decoration:none;color:#1f2a35}
.ok{background:#ecfdf3;border-color:#a6e3bd}.warn{background:#fff7ed;border-color:#f5c99b}
a{color:#1d4ed8}
</style><body><main>
<header><img src="${logoPath}" alt="${escapeHtml(CHICAGO_DOCUMENT_COMPANY.name)}"><div><strong>${escapeHtml(CHICAGO_DOCUMENT_COMPANY.name)}</strong>
${escapeHtml(CHICAGO_DOCUMENT_COMPANY.phone)} · ${escapeHtml(CHICAGO_DOCUMENT_COMPANY.email)}</div></header>
${body}
</main></body></html>`;
}

const contactLine = () => `Questions? Call or text <a href="tel:+17083406162">${escapeHtml(CHICAGO_DOCUMENT_COMPANY.phone)}</a> or email <a href="mailto:${CHICAGO_DOCUMENT_COMPANY.email}">${CHICAGO_DOCUMENT_COMPANY.email}</a>.`;

function messagePage(title, text, tone = "") {
  return page(title, `<div class="card ${tone}"><h1>${escapeHtml(title)}</h1><p>${text}</p><p class="muted">${contactLine()}</p></div>`);
}

function estimatePage(record, token, paymentHtml) {
  const s = record.snapshot || {};
  const terms = CHICAGO_ESTIMATE_TERMS;
  return page("Estimate " + (record.reference || ""), `<div class="card">
<h1>Estimate ${escapeHtml(record.reference || "")}</h1>
<div class="muted">${s.fullName ? "Prepared for " + escapeHtml(s.fullName) : ""}${s.validUntil ? " · Valid until " + escapeHtml(s.validUntil) : ""}</div>
${s.jobAddress ? `<h2>Job address</h2><p>${escapeHtml(s.jobAddress)}</p>` : ""}
<h2>Project</h2><p>${escapeHtml(s.projectLabel || "")}</p>
${s.description ? `<h2>Scope of work</h2><p>${escapeHtml(s.description)}</p>` : ""}
${s.warranty ? `<h2>Warranty</h2><p>${escapeHtml(s.warranty)}</p>` : ""}
<div class="total"><span>Total</span><span>${escapeHtml(s.total || "")}</span></div>
<details><summary>${escapeHtml(terms.title)}</summary><p>${escapeHtml(terms.intro)}</p>
${terms.sections.map((entry) => `<h3>${escapeHtml(entry.title)}</h3><p>${escapeHtml(entry.body)}</p>`).join("")}</details>
${paymentHtml}
<form method="post" action="/chicago-metalworks/estimate/${escapeHtml(token)}">
<button type="submit">Approve Estimate</button></form>
<div class="note">By approving, you accept this estimate and the ${escapeHtml(terms.title)}.</div>
${pdfLink(record, "/chicago-metalworks/estimate/" + token)}
</div><p class="muted" style="margin-top:14px">${contactLine()}</p>`);
}

function pdfLink(record, base) {
  return record.document ? `<a class="pdf" href="${escapeHtml(base)}/pdf">Download PDF</a>` : "";
}

function invoicePage(record, token, paymentHtml) {
  const s = record.snapshot || {};
  return page("Invoice " + (record.reference || ""), `<div class="card">
<h1>Invoice ${escapeHtml(record.reference || "")}</h1>
<div class="muted">${s.fullName ? "Prepared for " + escapeHtml(s.fullName) : ""}${s.workDate ? " · Work date " + escapeHtml(s.workDate) : ""}</div>
${s.jobAddress ? `<h2>Job address</h2><p>${escapeHtml(s.jobAddress)}</p>` : ""}
<h2>Project</h2><p>${escapeHtml(s.projectLabel || "")}</p>
${s.description ? `<h2>Work performed</h2><p>${escapeHtml(s.description)}</p>` : ""}
${s.warranty ? `<h2>Warranty</h2><p>${escapeHtml(s.warranty)}</p>` : ""}
<div class="total"><span>Total</span><span>${escapeHtml(s.total || "")}</span></div>
${s.deposit ? `<div class="line"><span>Amount collected</span><span>${escapeHtml(s.deposit)}</span></div>` : ""}
${s.balanceDue ? `<div class="total due"><span>${record.payment ? "Balance at issue" : "Balance due"}</span><span>${escapeHtml(s.balanceDue)}</span></div>` : ""}
${paymentHtml}
${pdfLink(record, "/chicago-metalworks/invoice/" + token)}
</div><p class="muted" style="margin-top:14px">${contactLine()}</p>`);
}

export function registerMetalworksEstimateApproval(app, {
  mongoose, leads, appendActivity = null, notifyTeam = null, now = () => new Date(), model = null,
  createPdf = buildChicagoDocumentPdf, paymentView = async () => "",
}) {
  const approvals = model || defineModel(mongoose);
  const parseForm = express.urlencoded({ extended: false, limit: "2kb" });

  async function findState(token) {
    if (!tokenPattern.test(String(token || ""))) return { status: "missing" };
    const record = await approvals.findById(hashToken(token)).lean();
    if (!record) return { status: "missing" };
    if (record.approvedAt) return { status: "approved", record };
    // The email and the text carry different links to the same estimate: approving either counts.
    const twin = record.kind !== "invoice" && record.docKey && await approvals.findOne({
      leadId: record.leadId, docKey: record.docKey, approvedAt: { $ne: null },
    }).lean();
    if (twin) return { status: "approved", record: { ...record, approvedAt: twin.approvedAt } };
    // A newer version sent to the same customer replaces this one (estimates and invoices apart).
    const newer = record.sentAt && await approvals.findOne({
      leadId: record.leadId, sentAt: { $gt: record.sentAt },
      kind: record.kind === "invoice" ? "invoice" : { $ne: "invoice" },
      ...(record.docKey ? { docKey: { $ne: record.docKey } } : {}),
    }).select({ _id: 1 }).lean();
    if (newer) return { status: "replaced", record };
    const lastDay = record.snapshot?.validUntilDay;
    if (lastDay && chicagoDay(now()) > lastDay) return { status: "expired", record };
    return { status: "open", record };
  }

  async function answer(res, state, token) {
    res.set({
      "Cache-Control": "no-store",
      "Referrer-Policy": "no-referrer",
      "Content-Security-Policy": "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; form-action 'self' https://checkout.stripe.com; base-uri 'none'; frame-ancestors 'none'",
    });
    const first = String(state.record?.snapshot?.fullName || "").split(/\s+/)[0];
    if (state.record?.kind === "invoice") {
      if (state.status === "replaced") {
        return res.status(409).type("html").send(messagePage("This invoice was updated",
          "We sent you a newer version of this invoice. Please open the most recent message from us.", "warn"));
      }
      return res.type("html").send(invoicePage(state.record, token, await paymentView(state.record, token, true)));
    }
    if (state.status === "missing") {
      return res.status(404).type("html").send(messagePage("Estimate not found",
        "This link is not valid. Please use the link in our most recent email or text.", "warn"));
    }
    if (state.status === "approved") {
      if (state.record.payment) {
        const paymentHtml = await paymentView(state.record, token, true);
        return res.type("html").send(page("Estimate approved", `<div class="card"><h1>Estimate approved</h1>
<p>Thank you! You approved ${escapeHtml(state.record.reference)} for ${escapeHtml(state.record.snapshot?.total)}.</p>
${paymentHtml}${pdfLink(state.record, "/chicago-metalworks/estimate/" + token)}</div>`));
      }
      return res.type("html").send(messagePage(`Thank you${first ? ", " + first : ""}!`,
        `Your estimate ${escapeHtml(state.record.reference || "")} was approved on ${escapeHtml(longDate(new Date(state.record.approvedAt)))}. We will contact you shortly to schedule the work.`, "ok"));
    }
    if (state.status === "replaced") {
      return res.status(409).type("html").send(messagePage("This estimate was updated",
        "We sent you a newer version of this estimate. Please open the most recent email or text from us to approve it.", "warn"));
    }
    if (state.status === "expired") {
      return res.status(409).type("html").send(messagePage("This estimate has expired",
        `This estimate was valid until ${escapeHtml(state.record.snapshot.validUntil)}. Please contact us and we will gladly update it for you.`, "warn"));
    }
    return res.type("html").send(estimatePage(state.record, token, await paymentView(state.record, token, false)));
  }

  app.get([publicPath, invoicePath], async (req, res) => {
    try {
      await answer(res, await findState(req.params.token), req.params.token);
    } catch (error) {
      console.error("[metalworks-estimate-approval] Page failed", { message: error?.message });
      res.status(500).type("html").send(messagePage("Something went wrong", "Please try again in a moment.", "warn"));
    }
  });

  // The same PDF that went by email, for customers who got the text. Only while the link is current.
  app.get([publicPath + "/pdf", invoicePath + "/pdf"], async (req, res) => {
    try {
      const state = await findState(req.params.token);
      const record = state.status === "approved" ? await approvals.findById(hashToken(req.params.token)).lean() : state.record;
      if (!["open", "approved"].includes(state.status) || !record?.document) {
        return answer(res, state.status === "open" || state.status === "approved" ? { status: "missing" } : state, req.params.token);
      }
      const file = await createPdf(record.document, new Date(record.sentAt || record.createdAt || now()));
      const label = record.kind === "invoice" ? "Invoice" : "Estimate";
      res.set({
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "Content-Disposition": `inline; filename="Chicago-Metal-Works-${label}.pdf"`,
      });
      return res.type("application/pdf").send(Buffer.from(file));
    } catch (error) {
      console.error("[metalworks-estimate-approval] PDF failed", { message: error?.message });
      res.status(500).type("html").send(messagePage("Something went wrong", "Please try again in a moment.", "warn"));
    }
  });

  app.post(publicPath, parseForm, async (req, res) => {
    try {
      const token = req.params.token;
      const state = await findState(token);
      if (state.status !== "open" || state.record?.kind === "invoice") return await answer(res, state, token);
      const approvedAt = now();
      const ip = String(req.headers["x-forwarded-for"] || req.ip || "").split(",")[0].trim().slice(0, 64);
      const userAgent = String(req.headers["user-agent"] || "").slice(0, 300);
      const result = await approvals.updateOne(
        { _id: state.record._id, approvedAt: null },
        { $set: { approvedAt, approvedIp: ip, approvedUserAgent: userAgent } },
      );
      if (result.modifiedCount === 1) {
        const record = state.record;
        // The approved estimate closes the deal: the lead is Won and the document becomes the
        // invoice draft, which the team sends when payment is due.
        await leads.updateOne({ _id: record.leadId }, {
          $set: {
            estimateApprovedAt: approvedAt, clientDocumentType: "invoice", status: "won",
            updatedAt: approvedAt, lastContactAt: approvedAt,
          },
        });
        await leads.updateOne({ _id: record.leadId, soldAt: null }, { $set: { soldAt: approvedAt } });
        if (appendActivity) {
          await appendActivity({
            leadId: record.leadId,
            activityType: "estimate_approved",
            title: "El cliente aprobó el estimado",
            body: [
              `Aprobó el estimado ${record.reference || ""} por ${record.snapshot?.total || ""} con el botón del enlace que le mandamos.`,
              `Fecha: ${longDate(approvedAt)} (Chicago).`,
              "Aceptó también los términos del proyecto. Estado cambiado a Ganado. El documento quedó listo como invoice para cuando toque cobrar.",
            ].join("\n"),
            meta: { reference: record.reference, total: record.snapshot?.totalAmount, approvedIp: ip, approvedUserAgent: userAgent, via: "estimate_email" },
          }).catch((error) => console.error("[metalworks-estimate-approval] Activity failed", { message: error?.message }));
        }
        if (notifyTeam) {
          void Promise.resolve().then(() => notifyTeam({ leadId: record.leadId, record }))
            .catch((error) => console.error("[metalworks-estimate-approval] Alert failed", { message: error?.message }));
        }
      }
      return await answer(res, await findState(token), token);
    } catch (error) {
      console.error("[metalworks-estimate-approval] Approval failed", { message: error?.message });
      res.status(500).type("html").send(messagePage("Something went wrong", "Your approval was not saved. Please try again in a moment.", "warn"));
    }
  });

  return {
    // Makes the link for an estimate or invoice about to be emailed or texted.
    findState,
    async createLink({ leadId, snapshot, validUntilDay = "", docKey = "", payment = false }) {
      const token = randomBytes(32).toString("base64url");
      const invoice = snapshot.documentType === "invoice";
      const record = await approvals.create({
        _id: hashToken(token),
        ...(payment ? { payment: true } : {}),
        leadId,
        reference: snapshot.reference || "",
        ...(invoice ? { kind: "invoice" } : {}),
        ...(docKey ? { docKey } : {}),
        document: snapshot,
        snapshot: {
          fullName: snapshot.fullName, email: snapshot.email, phone: snapshot.phone,
          jobAddress: snapshot.jobAddress || snapshot.location, projectLabel: snapshot.projectLabel,
          description: snapshot.description, warranty: snapshot.warranty, total: snapshot.total,
          totalAmount: snapshot.totalAmount, validUntil: invoice ? "" : snapshot.validUntil, validUntilDay: invoice ? "" : validUntilDay,
          depositAmount: snapshot.depositAmount, deposit: snapshot.deposit, balanceDue: snapshot.balanceDue, workDate: snapshot.workDate,
        },
      });
      return { id: record._id, url: (payment ? METALWORKS_CRM_ORIGIN : origin) + (invoice ? invoicePath : publicPath).replace(":token", token) };
    },
    // Only links in emails that actually went out count when deciding which estimate is newest.
    async markSent(id) {
      await approvals.updateOne({ _id: id }, { $set: { sentAt: now() } });
    },
  };
}
