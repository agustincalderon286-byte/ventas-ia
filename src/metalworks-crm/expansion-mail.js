import { createHash, randomBytes } from "node:crypto";
import { CHICAGO_DOCUMENT_EMAIL } from "./client-document.js";
import { METALWORKS_CRM_ORIGIN } from "./origin.js";

const base = "https://api.mail.hostinger.com/api/v1";
const marker = /\[CMW-([a-f0-9]{24})\]/i;
export const campaignEmail = value => String(value || "").trim().toLowerCase();
export const validCampaignEmail = value => value.length <= 254 && /^[^\s@<>]+@[^\s@<>]+\.[^\s@<>]+$/.test(value);
const preferenceId = email => createHash("sha256").update(email).digest("hex");
const escapeHtml = value => String(value).replace(/[&<>"']/g, char =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);

export function emailPreferenceModel(mongoose) {
  if (mongoose.models.MetalworksEmailPreference) return mongoose.models.MetalworksEmailPreference;
  const schema = new mongoose.Schema({ _id: String, token: String, optedOutAt: Date }, { versionKey: false });
  schema.index({ token: 1 }, { unique: true });
  return mongoose.model("MetalworksEmailPreference", schema);
}

export function readCampaignMailEvent(summary, raw = "") {
  const { subject, from } = summary;
  const text = String(raw).slice(0, 300_000).replace(/\r?\n[ \t]+/g, " ");
  const headers = text.split(/\r?\n\r?\n/, 1)[0];
  const sender = campaignEmail(from?.address ?? from?.email ?? from);
  const hardFailure = /(?:^|\n)Content-Type:\s*multipart\/report\b[^\n]*report-type="?delivery-status\b/i.test(headers) &&
    /(?:^|\n)Content-Type:\s*message\/delivery-status\b/i.test(text) &&
    /(?:^|\n)Action:\s*failed\b/i.test(text) &&
    /(?:^|\n)Status:\s*5\.\d+\.\d+/i.test(text);
  if (hardFailure) {
    const primary = String(subject || "").match(marker) || text.match(marker);
    const failed = [...text.matchAll(/(?:^|\n)(?:Final|Original)-Recipient:\s*rfc822;\s*<?([^\s<>;]+)/gi)]
      .map(match => campaignEmail(match[1]));
    return failed.length ? { kind: "bounced", attemptId: primary?.[1].toLowerCase(), emails: failed } : null;
  }
  const reference = String(subject || "").match(marker);
  if (!reference || !validCampaignEmail(sender) || sender === CHICAGO_DOCUMENT_EMAIL ||
      /(?:^|\n)Auto-Submitted:\s*(?!no\b)\S|(?:^|\n)Precedence:\s*(?:bulk|auto_reply)/i.test(headers) ||
      /^(?:mailer-daemon|postmaster)@/.test(sender)) return null;
  return { kind: "replied", attemptId: reference[1].toLowerCase(), emails: [sender] };
}

export function createExpansionMail({ mongoose, env, fetchImpl = fetch }) {
  const preferences = emailPreferenceModel(mongoose);
  const token = String(env.CMWF_DOCUMENT_MAIL_TOKEN || "").trim();
  const address = String(env.CMWF_FOLLOWUP_POSTAL_ADDRESS || "").trim();
  const enabled = Boolean(token && address && env.CMWF_FOLLOWUP_TEST_ONLY !== "true");
  let mailbox;
  async function call(path, body) {
    return fetchImpl(base + path, {
      method: body === undefined ? "GET" : "POST", redirect: "error", signal: AbortSignal.timeout(12_000),
      headers: { Authorization: "Bearer " + token, ...(body !== undefined && { "Content-Type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  }
  async function mailboxPath() {
    if (!mailbox) {
      const response = await call("/me");
      if (!response.ok) throw Error("No se pudo abrir el buzón oficial.");
      const { data } = await response.json();
      mailbox = data?.mailboxes?.find(row => campaignEmail(row.address) === CHICAGO_DOCUMENT_EMAIL &&
        /^[A-Za-z0-9_-]{8,100}$/.test(row.resourceId))?.resourceId;
      if (!mailbox) throw Error("No se encontró el buzón oficial.");
    }
    return "/mailboxes/" + encodeURIComponent(mailbox);
  }
  return {
    enabled,
    async send(batch, recipient) {
      try {
        const pref = await preferences.findOneAndUpdate({ _id: preferenceId(recipient.email) },
          { $setOnInsert: { token: randomBytes(32).toString("hex") } }, { upsert: true, new: true }).lean();
        if (pref.optedOutAt) return { kind: "skipped", reason: "El destinatario canceló la suscripción." };
        const optOut = METALWORKS_CRM_ORIGIN + "/metalworks-crm/email-preferences/" + pref.token;
        const mailbox = await mailboxPath();
        if (batch.replySource) {
          const response = await call(mailbox + "/folders/INBOX/messages/" + batch.replySource.uid);
          const { data } = response.ok ? await response.json() : {};
          if (data?.messageId !== batch.replySource.messageId || campaignEmail(data?.from?.address) !== recipient.email) {
            return { kind: "review", reason: "El mensaje original cambió o ya no está en el buzón. Revisa la conversación antes de enviar." };
          }
        }
        const response = await call(mailbox + "/send", {
          ...(batch.replySource && { inReplyTo: { uid: batch.replySource.uid, folder: "INBOX" } }),
          to: [recipient.email], displayName: "Chicago Metal Works & Fencing",
          subject: batch.subject + " [CMW-" + recipient._id + "]",
          text: batch.message + "\n\nChicago Metal Works & Fencing\n" + address + "\nCancelar suscripción: " + optOut,
          html: "<p>" + escapeHtml(batch.message).replace(/\n/g, "<br>") + "</p><p>Chicago Metal Works &amp; Fencing<br>" +
            escapeHtml(address) + '<br><a href="' + optOut + '">Cancelar suscripción</a></p>',
        });
        if (response.status === 204) return { kind: "accepted" };
        await response.body?.cancel().catch(() => {});
        return { kind: "review", reason: "El proveedor devolvió HTTP " + response.status + ". Comprueba el buzón antes de reintentar." };
      } catch {
        return { kind: "review", reason: "El proveedor no confirmó el envío. Comprueba el buzón antes de reintentar." };
      }
    },
    async inbox(lastUid) {
      const path = await mailboxPath() + "/folders/INBOX/messages";
      const response = lastUid == null ? await call(path + "?perPage=1&sort=-uid") :
        await call(path + "/search?perPage=50&sort=uid", { uid: (lastUid + 1) + ":*" });
      if (!response.ok) throw Error("No se pudo revisar el buzón oficial.");
      const result = await response.json();
      const messages = Array.isArray(result?.data) ? result.data : result?.data?.messages;
      if (!Array.isArray(messages)) throw Error("Respuesta inesperada del buzón.");
      return { path, messages: messages.filter(item => Number(item.uid) > (lastUid ?? 0)) };
    },
    async messageText(path, uid) {
      const response = await call(path + "/" + uid + "/text");
      if (!response.ok) return "";
      const { data } = await response.json();
      return typeof data?.text === "string" ? data.text : "";
    },
    async source(path, uid) {
      const response = await call(path + "/" + uid + "/source");
      if (!response.ok) throw Error("No se pudo leer el aviso del proveedor.");
      // Only headers and a small delivery-status or reply preview are needed.
      const reader = response.body?.getReader();
      if (!reader) return "";
      const decoder = new TextDecoder();
      let text = "";
      try {
        while (text.length < 300_000) {
          const { value, done } = await reader.read();
          if (done) break;
          text += decoder.decode(value, { stream: true });
        }
        return (text + decoder.decode()).slice(0, 300_000);
      } finally { await reader.cancel().catch(() => {}); }
    },
  };
}
