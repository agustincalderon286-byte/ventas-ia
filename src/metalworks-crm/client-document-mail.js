import { createHash } from "node:crypto";
import { CHICAGO_DOCUMENT_EMAIL } from "./client-document.js";
import { buildChicagoDocumentPdf } from "./client-document-pdf.js";

const api = "https://api.mail.hostinger.com/api/v1";
const displayName = "Chicago Metal Works & Fencing";
const notConfigured = "El correo oficial del negocio todavía no está conectado al CRM.";
const pending = "Este documento ya tiene un envío en curso o por verificar. Revisa Enviados en el correo oficial.";

// One key per version of a document: the same estimate is never emailed or texted twice, and the
// links sent for it by email and by text count as the same estimate.
export function chicagoDocumentKey(leadId, snapshot) {
  return createHash("sha256").update(JSON.stringify([
    String(leadId), snapshot.documentType, snapshot.fullName, snapshot.projectLabel, snapshot.description,
    snapshot.workDate, snapshot.validUntil, snapshot.warranty, snapshot.totalAmount, snapshot.depositAmount,
    snapshot.location, snapshot.phone, snapshot.email,
  ])).digest("hex");
}

export function createChicagoDocumentDelivery({ mongoose, env = process.env, fetchImpl = fetch, createPdf = buildChicagoDocumentPdf }) {
  const schema = new mongoose.Schema({ _id: String, status: String, createdAt: Date, acceptedAt: Date }, { versionKey: false });
  const sends = mongoose.models.MetalworksDocumentDelivery || mongoose.model("MetalworksDocumentDelivery", schema);
  const token = String(env.CMWF_DOCUMENT_MAIL_TOKEN || "").trim();

  async function call(path, options) {
    return fetchImpl(api + path, {
      ...options, redirect: "error", signal: AbortSignal.timeout(12000),
      headers: { Authorization: "Bearer " + token, ...(options?.body && { "Content-Type": "application/json" }) },
    });
  }

  async function mailbox() {
    const response = await call("/me");
    if (!response.ok) return null;
    const account = await response.json();
    return account?.data?.mailboxes?.find((item) =>
      String(item.address || "").trim().toLowerCase() === CHICAGO_DOCUMENT_EMAIL && /^[A-Za-z0-9_-]{8,100}$/.test(item.resourceId),
    )?.resourceId || null;
  }

  return {
    async send({ leadId, snapshot, message, deliveryKey, attachPdf = true }) {
      if (!token) return { delivered: false, error: notConfigured };
      const id = deliveryKey || chicagoDocumentKey(leadId, snapshot);
      const existing = await sends.findById(id).lean();
      if (existing) return existing.status === "accepted"
        ? { delivered: true, alreadySent: true } : { delivered: false, error: pending };

      let mailboxId;
      let attachment;
      try {
        mailboxId = await mailbox();
        if (!mailboxId) return { delivered: false, error: notConfigured };
        if (attachPdf) attachment = await createPdf(snapshot);
      } catch {
        return { delivered: false, error: "No pude preparar el PDF o conectar el correo oficial. Inténtalo de nuevo." };
      }

      try {
        await sends.create({ _id: id, status: "pending", createdAt: new Date() });
      } catch (error) {
        if (error?.code === 11000) return { delivered: false, error: pending };
        throw error;
      }

      let response;
      try {
        response = await call("/mailboxes/" + encodeURIComponent(mailboxId) + "/send", {
          method: "POST",
          body: JSON.stringify({
            to: [snapshot.email], displayName, subject: message.subject, text: message.text, html: message.html,
            ...(attachment && { attachments: [{
              filename: "Chicago-Metal-Works-" + snapshot.documentLabel + ".pdf",
              contentType: "application/pdf", encoding: "base64", content: attachment.toString("base64"),
            }] }),
          }),
        });
      } catch {
        return { delivered: false, error: pending };
      }

      if (response.status === 204) {
        await sends.updateOne({ _id: id }, { $set: { status: "accepted", acceptedAt: new Date() } });
        return { delivered: true };
      }
      await response.body?.cancel().catch(() => {});
      if (response.status >= 400 && response.status < 500) {
        await sends.deleteOne({ _id: id, status: "pending" });
        return { delivered: false, error: "Hostinger rechazó el envío. Revisa el buzón oficial y el correo del cliente." };
      }
      return { delivered: false, error: pending };
    },

    // The text with the document's link, sent once per version like the email. `deliver` returns
    // { ok, reason }; a text that did not go out can be tried again.
    async sendText({ leadId, snapshot, deliver, deliveryKey }) {
      const id = (deliveryKey || chicagoDocumentKey(leadId, snapshot)) + ":sms";
      const existing = await sends.findById(id).lean();
      if (existing) return existing.status === "accepted"
        ? { delivered: true, alreadySent: true } : { delivered: false, reason: "pending" };
      try {
        await sends.create({ _id: id, status: "pending", createdAt: new Date() });
      } catch (error) {
        if (error?.code === 11000) return { delivered: false, reason: "pending" };
        throw error;
      }
      let result;
      try {
        result = await deliver();
      } catch {
        result = { ok: false, reason: "failed" };
      }
      if (result?.ok) {
        await sends.updateOne({ _id: id }, { $set: { status: "accepted", acceptedAt: new Date() } });
        return { delivered: true };
      }
      await sends.deleteOne({ _id: id, status: "pending" });
      return { delivered: false, reason: result?.reason || "failed" };
    },
  };
}
