import Stripe from "stripe";
import { createHash, randomUUID } from "node:crypto";
import { chicagoDocumentKey } from "./client-document-mail.js";
import { documentTextPhone, validateChicagoDocument } from "./client-document.js";
import { METALWORKS_CRM_ORIGIN as origin } from "./origin.js";

// The server also hosts unrelated Stripe customers. Never inherit the global key.
const chicagoAccount = "acct_1Ur85P9zwn7TJ05g";
const asCents = n => Math.round(Number(n) * 100);
const usd = c => (c / 100).toLocaleString("en-US", { style: "currency", currency: "USD" });
const chicagoDay = d => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Chicago" }).format(d);
const digest = s => createHash("sha256").update(s).digest("hex");
const kindLabel = kind => kind === "deposit" ? "Deposit" : "Balance";
const paymentTitle = p => (p.kind === "deposit" ? "Anticipo" : "Saldo") + " · " + usd(p.cents);
const stop = (status, message) => { throw Object.assign(new Error(message), { publicStatus: status }); };
const stale = () => stop(409, "El documento o el cobro cambió. Revisa el saldo y prepara otra solicitud.");
const escape = s => String(s).replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[c]);

export function paymentTerms(snapshot, kind, amount, channel) {
  if (!["deposit", "balance"].includes(kind) || !["email", "sms"].includes(channel))
    stop(400, "Elige anticipo o saldo y un solo canal de envío.");
  const total = asCents(snapshot.totalAmount), collected = asCents(snapshot.depositAmount);
  const balance = total - collected;
  if (![total, collected, balance].every(Number.isSafeInteger) || collected < 0 || balance <= 0)
    stop(409, "No hay saldo pendiente para cobrar.");
  if (kind === "deposit" && !/^\d{1,6}(\.\d{1,2})?$/.test(String(amount ?? "")))
    stop(400, "Indica el anticipo en dólares, con hasta dos decimales.");
  const cents = kind === "balance" ? balance : asCents(amount);
  if (cents < 50 || cents > 99999999 || cents > balance || (kind === "balance" && amount != null && asCents(amount) !== balance))
    stop(400, "Comprueba el importe. Debe ser de al menos $0.50 y no superar el saldo.");
  const destination = channel === "email" ? snapshot.email : documentTextPhone(snapshot.phone);
  if (!destination) stop(400, "Falta el correo o celular para ese canal.");
  return { kind, channel, destination, total, collected, cents };
}

// On acceptance the CRM turns the estimate into an invoice. All other document fields stay bound.
function revision(snapshot) {
  const { documentType, documentLabel, approvedAt, soldAt, ...content } = snapshot;
  return digest(JSON.stringify(content));
}
function versionMatches(p, s) {
  return p.revision === revision(s) && (s.documentType === p.documentType ||
    (p.documentType === "estimate" && s.documentType === "invoice" && s.approvedAt));
}
function paymentModel(mongoose) {
  if (mongoose.models.MetalworksCardPayment) return mongoose.models.MetalworksCardPayment;
  const schema = new mongoose.Schema({
    _id: String, leadId: { type: String, index: true }, activeLead: { type: String, unique: true, sparse: true },
    status: String, kind: String, channel: String, destination: String, cents: Number, total: Number, collected: Number,
    revision: String, documentType: String, reference: String, project: String, customer: String,
    draftedBy: String, approvedBy: String, approvedAt: Date, expiresAt: Date, sentAt: Date,
    draftKeyId: String, previewHash: String, approvedVia: String, approvedKeyLabel: String,
    linkId: { type: String, unique: true, sparse: true }, sessionId: { type: String, unique: true, sparse: true },
    checkoutStarted: Date, paidAt: Date, intent: String, lastChecked: Date,
  }, { versionKey: false, timestamps: true });
  schema.index({ status: 1, lastChecked: 1 });
  return mongoose.model("MetalworksCardPayment", schema);
}
const openStatuses = ["sending", "open", "starting", "checkout", "review"];
function view(p) {
  return { id: p._id, kind: p.kind, channel: p.channel, destination: p.destination, total: p.total, collected: p.collected,
    cents: p.cents, customer: p.customer, project: p.project, reference: p.reference, documentType: p.documentType,
    status: p.status, draftedBy: p.draftedBy, approvedBy: p.approvedBy, approvedVia: p.approvedVia,
    approvedKeyLabel: p.approvedKeyLabel, createdAt: p.createdAt, paidAt: p.paidAt, expiresAt: p.expiresAt };
}
function confirmation(p) {
  const { cents, kind, channel, destination, collected, total, documentType, reference, customer, project } = p;
  return { id: p._id, cents, kind, channel, destination, collected, total, documentType, reference, customer, project };
}
function checkConfirmation(p, body) {
  if (body.approved !== true || !body.confirm) stop(428, "Muestra el cobro y espera un sí explícito antes de enviarlo.");
  if (Object.keys(body).some(k => !["approved", "confirm"].includes(k)) ||
      !Object.entries(confirmation(p)).every(([k,v]) => body.confirm[k] === v)) stale();
}
function question(p) {
  const doc = p.documentType === "invoice" ? "la factura" : "el estimado";
  return "¿Envío a " + p.customer + " por " + (p.channel === "sms" ? "SMS" : "correo") + " (" + p.destination + ") " +
    doc + " " + p.reference + " de " + p.project + " con enlace para cobrar " +
    (p.kind === "deposit" ? "un anticipo de " : "el saldo de ") + usd(p.cents) + " USD? Total " +
    usd(p.total) + ", ya cobrado " + usd(p.collected) + ". Después del pago quedarían " + usd(p.total - p.collected - p.cents) + ".";
}
function messageFor(p, url) {
  const title = p.documentType === "estimate" ? "Estimate" : "Invoice";
  const action = p.documentType === "estimate" ? "Review and approve your estimate, then pay by card" : "Review your invoice and pay by card";
  const subject = title + " " + p.reference + " · " + kindLabel(p.kind) + " " + usd(p.cents);
  const text = subject + ". " + action + ": " + url;
  const html = '<div style="font:16px/1.5 Arial;color:#182638;max-width:560px;padding:20px"><strong>Chicago Metal Works &amp; Fencing</strong><h2>' +
    escape(subject) + '</h2><p>' + escape(p.project) + '</p><p>' + action + '.</p><a style="display:inline-block;padding:14px 20px;border-radius:9px;background:#146348;color:white;text-decoration:none" href="' +
    escape(url) + '">Review ' + title.toLowerCase() + ' · ' + usd(p.cents) + '</a><p>The PDF is attached. Questions? Call or text (708) 340-6162.</p></div>';
  return { subject, text, html };
}

export function registerCardPayments(app, {
  mongoose, leads, requireAuth, verifyPassword, actions, buildSnapshot, delivery, sms, approvals, appendActivity,
  env = process.env, model, client, now = () => new Date(), background = true,
}) {
  const payments = model || paymentModel(mongoose);
  const key = String(env.CMWF_STRIPE_SECRET_KEY || "").trim();
  const live = key.startsWith("rk_live_");
  const account = live ? chicagoAccount : env.CMWF_STRIPE_TEST_ACCOUNT;
  // Scope every call to the expected account. A key belonging to a different
  // merchant must fail, even if it has exactly the same Checkout permissions.
  const stripe = client || (account && /^rk_(live|test)_/.test(key)
    ? new Stripe(key, { stripeAccount: account, timeout: 9000, maxNetworkRetries: 1 }) : null);
  let checkedUntil = 0;
  async function ready() {
    if (!stripe || !account) stop(503, "Falta conectar la clave de Stripe de Chicago.");
    if (checkedUntil > now().getTime()) return;
    // Check access without retrieving customer sessions, creating a payment or reading account settings.
    const probe = await stripe.checkout.sessions.list({ limit: 1, created: { lt: 1 } }, { stripeAccount: account });
    if (probe.object !== "list" || !Array.isArray(probe.data))
      stop(503, "Comprueba el permiso para iniciar sesiones de pago en Stripe.");
    checkedUntil = now().getTime() + 300000;
  }
  async function audit(p, title, body) {
    await appendActivity({ leadId: p.leadId, activityType: "card_payment", title, body,
      externalEventKey: "stripe:" + p._id + ":" + p.status,
      meta: { reference: p.reference, requestId: p._id, cents: p.cents, approvedBy: p.approvedBy, channel: p.channel,
        approvedVia: p.approvedVia, approvedKeyLabel: p.approvedKeyLabel } })
      .catch(() => console.error("[crm-payments] Activity unavailable", p._id));
  }
  const release = status => ({ $set: { status }, $unset: { activeLead: 1 } });
  const change = (p, update) => payments.findOneAndUpdate({
    _id: p._id, status: p.status,
    ...(update.$set?.status === "sending" && { expiresAt: { $gt: now() } }),
    ...(p.sessionId && { sessionId: p.sessionId }),
    ...(p.status === "starting" && { checkoutStarted: p.checkoutStarted }),
  }, update, { new: true }).lean();

  async function snapshotFor(leadId) {
    if (!/^[a-f0-9]{24}$/i.test(leadId)) stop(400, "Cliente inválido.");
    const lead = await leads.findById(leadId).lean();
    if (!lead || lead.mergedInto || lead.mergedIntoLeadId) stop(404, "Cliente no disponible.");
    return { lead, s: buildSnapshot(lead) };
  }
  async function checkChannel(s, channel) {
    if (channel === "sms" && !(await sms?.textStatus?.(documentTextPhone(s.phone)))?.canText)
      stop(409, "SMS no disponible. Verifica el consentimiento y el número del cliente.");
    if (channel === "email" && !env.CMWF_DOCUMENT_MAIL_TOKEN) stop(503, "El correo del negocio no está conectado.");
  }
  function checkDocument(lead, s) {
    const result = validateChicagoDocument(lead);
    if (!result.ready) stop(400, [...result.missing.map(v => "Falta " + v + "."), ...result.issues].join(" "));
    if (s.documentType === "estimate" && lead.estimateValidUntil &&
      new Date(lead.estimateValidUntil).toISOString().slice(0, 10) < chicagoDay(now())) stop(409, "El estimado venció.");
  }
  async function draft(leadId, body, auth) {
    if (Object.keys(body).some(k => !["kind", "channel", "amount"].includes(k)))
      stop(400, "Prepara solo el importe y el canal. La autorización se envía en otro paso.");
    const actor = auth.apiKeyLabel || auth.email;
    const previewToken = auth.apiKeyId ? randomUUID() : null;
    const { lead, s } = await snapshotFor(leadId);
    checkDocument(lead, s);
    const terms = paymentTerms(s, body.kind, body.amount, body.channel);
    await checkChannel(s, terms.channel);
    if (await payments.exists({ activeLead: leadId })) stop(409, "Ya existe una solicitud activa para este cliente.");
    const p = await payments.create({ _id: randomUUID(), leadId, ...terms, status: "draft", revision: revision(s),
      documentType: s.documentType, reference: s.reference, project: s.projectLabel, customer: s.fullName,
      ...(previewToken && { draftKeyId: auth.apiKeyId, previewHash: digest(previewToken) }),
      draftedBy: actor, expiresAt: new Date(+now() + (previewToken ? 15 * 60000 : 86400000)) });
    await audit(p, "Cobro pendiente de autorización", paymentTitle(p) + " · " + actor + ". Todavía no se ha enviado.");
    const result = { draft: view(p), sent: false };
    if (!previewToken) return result;
    return { ...result, question: question(p), confirm: { ...confirmation(p), previewToken },
      sendPath: "/api/metalworks-crm/v1/leads/" + leadId + "/card-payments/" + p._id + "/send",
      message: "Muestra question y espera un sí explícito de la persona responsable en esta conversación. Solo después haz POST a sendPath con approved: true y confirm sin cambios. Válido 15 minutos para esta clave." };
  }
  async function approve(p, auth) {
    if (p.status !== "draft" || p.expiresAt <= now()) stale();
    if (!live) stop(409, "En modo de prueba no se envían cobros a clientes.");
    await ready();
    const { lead, s } = await snapshotFor(p.leadId);
    checkDocument(lead, s);
    if (!versionMatches(p, s) || p.documentType !== s.documentType) stale();
    await checkChannel(s, p.channel);
    // Conditional state change + unique sparse index: one winner even across multiple workers.
    await payments.init();
    let claimed;
    try {
      claimed = await change(p, { $set: { status: "sending", activeLead: p.leadId, approvedAt: now(), approvedBy: auth.email,
        approvedVia: auth.apiKeyId ? "api_key" : "session", approvedKeyLabel: auth.apiKeyLabel || "",
        expiresAt: new Date(+now() + 7 * 86400000) }, $unset: { previewHash: 1 } });
    } catch (e) {
      if (e.code === 11000) stop(409, "Ya existe otro cobro abierto para este cliente.");
      throw e;
    }
    if (!claimed) stale();
    try {
      const link = await approvals.createLink({ leadId: p.leadId, snapshot: s, docKey: chicagoDocumentKey(p.leadId, s),
        payment: true, validUntilDay: lead.estimateValidUntil ? new Date(lead.estimateValidUntil).toISOString().slice(0, 10) : "" });
      const message = messageFor(p, link.url), deliveryKey = "payment:" + p._id;
      const options = { leadId: p.leadId, snapshot: s, deliveryKey };
      const result = p.channel === "email" ? await delivery.send({ ...options, message }) :
        await delivery.sendText({ ...options, deliver: () => sms.sendDocumentText(p.destination, message.text, { leadId: p.leadId, actor: auth.email, agent: auth.apiKeyLabel }) });
      if (!result.delivered) stop(502, "No se confirmó el envío. El enlace quedó desactivado. Revisa el historial antes de volver a solicitarlo.");
      await approvals.markSent(link.id);
      const opened = await change(claimed, { $set: { linkId: link.id, sentAt: now(), status: "open" } });
      if (!opened) stale();
      const source = auth.apiKeyId ? "Aprobación reportada por " + auth.apiKeyLabel + " · " : "Autorizó ";
      await audit(opened, "Solicitud de pago enviada", paymentTitle(p) + " · " + p.channel + " · " + source + auth.email);
      return view(opened);
    } catch (e) {
      await change(claimed, release("failed"));
      throw e;
    }
  }

  // Only Stripe's server-side session can post money. Never use query/body amounts or a redirect as proof.
  async function reconcile(p, session) {
    if (p.status !== "checkout") return p;
    if (session.id !== p.sessionId || session.mode !== "payment" || session.livemode !== live ||
        session.currency !== "usd" || session.amount_total !== p.cents || session.client_reference_id !== p._id ||
        session.metadata?.leadId !== p.leadId) stop(409, "Los datos de pago no coinciden.");
    if (session.status === "expired" && session.payment_status !== "paid") {
      if (p.expiresAt <= now()) return change(p, release("expired"));
      return change(p, { $set: { status: "open" }, $unset: { checkoutStarted: 1, sessionId: 1 } });
    }
    if (session.payment_status !== "paid" || session.status !== "complete" || !session.payment_intent) return p;
    // Atomic compare-and-set on the lead also survives a crash between the two writes.
    const id = p.sessionId;
    const result = await leads.updateOne({ _id: p.leadId, stripePaidSessions: { $ne: id },
      estimateAmount: p.total / 100, invoiceDepositAmount: p.collected ? p.collected / 100 : { $in: [null, 0] } },
      { $set: { invoiceDepositAmount: (p.collected + p.cents) / 100, updatedAt: now() },
        $inc: { stripeCollectedCents: p.cents }, $addToSet: { stripePaidSessions: id } });
    const applied = result.modifiedCount === 1 || await leads.exists({ _id: p.leadId, stripePaidSessions: id });
    const update = applied ? release("paid") : { $set: { status: "review" } };
    Object.assign(update.$set, { paidAt: now(), intent: session.payment_intent });
    const final = await change(p, update);
    if (final) await audit(final, applied ? "Pago recibido por Stripe" : "Pago recibido · revisar saldo",
      paymentTitle(p) + (applied ? " · Saldo " + usd(p.total - p.collected - p.cents) : " · El documento cambió. Verifica el importe recibido antes de volver a cobrar."));
    return final || payments.findById(p._id).lean();
  }

  async function startSession(p) {
    const returnUrl = origin + "/chicago-metalworks/card/return/" + p._id;
    const session = await stripe.checkout.sessions.create({
      mode: "payment", payment_method_types: ["card"], client_reference_id: p._id,
      metadata: { leadId: p.leadId, requestId: p._id, kind: p.kind },
      payment_intent_data: { metadata: { requestId: p._id, reference: p.reference } },
      line_items: [{ quantity: 1, price_data: { currency: "usd", unit_amount: p.cents,
        product_data: { name: kindLabel(p.kind) + " · " + p.reference, description: p.project } } }],
      success_url: returnUrl, cancel_url: returnUrl + "?cancelled=1",
      expires_at: Math.floor(Math.min(+p.expiresAt, +p.checkoutStarted + 3600000) / 1000),
    }, { idempotencyKey: "cmwf-" + p._id + "-" + (+p.checkoutStarted) });
    const saved = await change(p, { $set: { status: "checkout", sessionId: session.id, lastChecked: now() } });
    if (!saved) stale();
    return { saved, session };
  }

  async function sync(p) {
    if (p.status === "starting") {
      if (+now() - +p.checkoutStarted > 3700000) {
        // A timed out request might already have created a session. Never release its lock blindly.
        const held = await change(p, { $set: { status: "review" } });
        if (held) await audit(held, "Revisa la sesión de Stripe", paymentTitle(p) + " · Verifica el pago en Stripe.");
        return held;
      }
      await ready();
      return (await startSession(p)).saved;
    }
    if (p.status !== "checkout") return p;
    await payments.updateOne({ _id: p._id }, { $set: { lastChecked: now() } });
    return reconcile(p, await stripe.checkout.sessions.retrieve(p.sessionId));
  }

  async function cancel(p, actor) {
    if (p.status === "checkout") {
      const session = await stripe.checkout.sessions.retrieve(p.sessionId);
      if (session.status !== "open") {
        await reconcile(p, session);
        stale();
      }
      const expired = await stripe.checkout.sessions.expire(p.sessionId);
      if (expired.status !== "expired") stale();
    } else if (!["draft", "open"].includes(p.status)) stale();
    const voided = await change(p, release("cancelled"));
    if (!voided) stale();
    await audit(voided, "Solicitud cancelada", paymentTitle(p) + " · " + actor);
    return view(voided);
  }

  const root = "/api/metalworks-crm";
  function staff(handler, human = false) {
    return async (req, res) => {
      res.set("Cache-Control", "no-store");
      try {
        const auth = await requireAuth(req, res);
        if (!auth) return;
        if (human && (!auth.session || auth.apiKeyId || req.headers.authorization || req.headers.origin !== origin ||
            !req.is("application/json"))) stop(403, "Solo el equipo puede autorizar desde el CRM.");
        const leadId = String(req.params.leadId).toLowerCase();
        if (!/^[a-f\d]{24}$/.test(leadId)) stop(400, "Cliente inválido.");
        res.json(await handler({ req, auth, leadId, body: req.body || {} }));
      } catch (err) {
        res.status(err.publicStatus || 503).json({ error: err.publicStatus ? err.message :
          "No se pudo comprobar el cobro. Revisa su estado antes de reintentar." });
      }
    };
  }
  const base = "/leads/:leadId/card-payments";
  for (const path of [root + base, root + "/v1" + base]) {
    app.get(path, staff(async ({ leadId }) => {
      const { s } = await snapshotFor(leadId);
      const list = await payments.find({ leadId, $or: [{ status: { $in: openStatuses } }, { status: "draft", expiresAt: { $gt: now() } }] })
        .sort({ createdAt: -1 }).limit(20).lean();
      const paid = await payments.find({ leadId, status: "paid" }).sort({ paidAt: -1 }).limit(10).lean();
      const active = await payments.findOne({ activeLead: leadId }).lean();
      if (active && !list.some(p => p._id === active._id)) list.unshift(active);
      const configured = await ready().then(() => true, () => false);
      return { configured, live, document: { type: s.documentType, name: s.fullName, job: s.projectLabel, description: s.description, reference: s.reference,
        total: asCents(s.totalAmount), collected: asCents(s.depositAmount), email: s.email, phone: documentTextPhone(s.phone) },
        requests: [...list, ...paid].map(p => ({ ...view(p), outdated: p.status !== "paid" && !versionMatches(p, s) })) };
    }));
    app.post(path, staff(({ leadId, body, auth }) => draft(leadId, body, auth)));
  }
  app.post(root + "/v1" + base + "/:id/send", staff(async ({ req, leadId, auth, body }) => {
    if (auth.via !== "api_key" || !auth.apiKeyId || !req.is("application/json"))
      stop(403, "Usa la clave del asistente que preparó este cobro y envía JSON.");
    const p = await payments.findOne({ _id: req.params.id, leadId }).lean();
    if (!p) stop(404, "No se encontró la solicitud.");
    if (p.draftKeyId !== auth.apiKeyId) stop(403, "Usa la misma clave que preparó el cobro.");
    if (p.status !== "draft" || p.expiresAt <= now()) stale();
    checkConfirmation(p, body);
    const token = body.confirm.previewToken;
    if (typeof token !== "string" || digest(token) !== p.previewHash ||
        Object.keys(body.confirm).some(k => k !== "previewToken" && !Object.hasOwn(confirmation(p), k)))
      stop(428, "Necesitas la vista previa original de este cobro.");
    const request = await approve(p, auth);
    return { sent: true, delivered: true, request };
  }));
  app.post(root + base + "/:id/:action", staff(async ({ req, leadId, auth, body }) => {
    const p = await payments.findOne({ _id: req.params.id, leadId }).lean();
    if (!p) stop(404, "No se encontró la solicitud.");
    if (req.params.action === "cancel") return cancel(p, auth.email);
    if (req.params.action !== "approve" || !body.confirm || body.confirm.id !== p._id ||
      !["cents","kind","channel","destination","collected","total","documentType"].every(k => body.confirm[k] === p[k])) stale();
    const verified = typeof body.password === "string" && await verifyPassword(req, auth.email, body.password);
    if (!verified || verified.blocked) stop(403, "Comprueba tu contraseña del CRM o espera si hay demasiados intentos.");
    return approve(p, auth);
  }, true));

  actions?.post(base + "/:id/cancel", async ({ leadId, id }) => {
    const p = await payments.findOne({ _id: id, leadId }).lean();
    if (!p) stop(404, "No se encontró la solicitud en esa ficha.");
    if (!["draft","open","checkout"].includes(p.status)) stale();
    return { action: p.status === "draft" ? "Descartar el borrador sin enviar" : "Desactivar el enlace pendiente sin reembolsar ni enviar otro mensaje",
      request: view(p) };
  }, async (req, res, auth, preview) => {
    const { leadId, id } = req.params;
    const p = await payments.findOne({ _id: id, leadId, status: preview.request.status }).lean();
    if (!p) stale();
    return res.json({ request: await cancel(p, auth.apiKeyLabel + " · " + auth.email), sent: false });
  });

  const safeHeaders = { "Cache-Control": "no-store", "Referrer-Policy": "no-referrer", "X-Robots-Tag": "noindex" };
  const resultPage = (res, message) => res.set(safeHeaders).type("html").send(
    '<!doctype html><html lang="en"><meta name="viewport" content="width=device-width,initial-scale=1"><meta charset="utf-8"><title>Chicago Metal Works &amp; Fencing</title><main style="max-width:32rem;margin:10vh auto;padding:24px;font:18px/1.5 system-ui;color:#183042"><strong>Chicago Metal Works &amp; Fencing</strong><h1 style="font-size:26px">' +
    escape(message) + '</h1><p>Questions? Call or text <a href="tel:+17083406162">(708) 340-6162</a>.</p></main></html>');
  app.get("/chicago-metalworks/card/return/:id", async (req, res) => {
    try {
      let p = await payments.findById(req.params.id).lean();
      if (!p) return res.sendStatus(404);
      if (p.status === "checkout") p = await sync(p);
      resultPage(res, p?.paidAt ? "Thank you! Your payment was received." :
        req.query.cancelled ? "Checkout cancelled. Open your original document to try again." : "We’re checking your payment. Please wait before trying again.");
    } catch { resultPage(res, "We’re checking your payment. Please contact us before paying again."); }
  });

  // Optional signed notifications accelerate reconciliation. The worker also handles missed events.
  app.post(root + "/stripe/events", async (req, res) => {
    const secret = env.CMWF_STRIPE_WEBHOOK_SECRET;
    if (!stripe || !secret) return res.sendStatus(503);
    let event;
    try { event = stripe.webhooks.constructEvent(req.body, req.headers["stripe-signature"], secret); }
    catch { return res.sendStatus(400); }
    if (event.livemode !== live || !["checkout.session.completed", "checkout.session.expired", "checkout.session.async_payment_succeeded"].includes(event.type)) return res.sendStatus(200);
    try {
      const p = await payments.findOne({ sessionId: event.data.object.id, status: "checkout" }).lean();
      if (p) await sync(p);
      res.sendStatus(200);
    } catch { res.sendStatus(503); }
  });

  let checking = false;
  async function checkOutstanding() {
    if (checking) return;
    checking = true;
    try {
      const cutoff = new Date(+now() - 120000);
      await payments.updateMany({ status: "open", expiresAt: { $lte: now() } }, release("expired"));
      await payments.updateMany({ status: "sending", approvedAt: { $lt: cutoff } }, release("failed"));
      const work = await payments.find({ $or: [{ status: "checkout" }, { status: "starting", checkoutStarted: { $lt: cutoff } }] })
        .sort({ lastChecked: 1 }).limit(25).lean();
      for (const item of work) {
        try { await sync(item); } catch { console.warn("[crm-payments] Will retry session", item._id); }
      }
    } finally { checking = false; }
  }
  if (background && stripe) {
    void ready().then(() => console.info("[crm-payments] Checkout connection verified", live ? "live" : "test"))
      .catch(error => console.warn("[crm-payments] Checkout unavailable", Number(error.statusCode || 0),
        /^[a-z_]{1,64}$/.test(error.code || "") ? error.code : "configuration"));
    setInterval(() => checkOutstanding().catch(() => console.warn("[crm-payments] Reconciliation unavailable")), 60000).unref();
  }

  async function paymentFor(record) {
    if (!record?.payment || !record.sentAt) return null;
    return payments.findOne({ linkId: record._id, leadId: String(record.leadId) }).lean();
  }
  async function display(record, token, approved) {
    const p = await paymentFor(record);
    if (!record?.payment) return "";
    if (p?.paidAt) return '<p class="ok">Payment received · ' + usd(p.cents) +
      (p.status === "paid" ? '<br>Remaining after payment · ' + usd(p.total - p.collected - p.cents) : '') + '</p>';
    const inactive = '<p class="note">Payment unavailable. Contact us for an updated request.</p>';
    if (!p || !["open","checkout","starting"].includes(p.status) || p.expiresAt <= now() ||
      (p.status === "open" && +p.expiresAt - +now() < 1850000)) return inactive;
    const { s } = await snapshotFor(p.leadId);
    if (!versionMatches(p, s)) return inactive;
    const title = kindLabel(p.kind) + " · " + usd(p.cents);
    if (!approved && record.kind !== "invoice") return '<p class="note">' + title + ' can be paid by card after approval.</p>';
    return '<form method="post" action="/chicago-metalworks/card/' + encodeURIComponent(token) + '"><button type="submit">Pay ' +
      title + '</button></form><p class="note">Secure card checkout with Stripe</p>';
  }
  app.post("/chicago-metalworks/card/:token", async (req, res) => {
    res.set(safeHeaders);
    try {
      const state = await approvals.findState(req.params.token);
      if (!(state.status === "approved" || (state.status === "open" && state.record?.kind === "invoice"))) stale();
      let p = await paymentFor(state.record);
      if (!p || !["open","checkout"].includes(p.status) || p.expiresAt <= now()) stale();
      if (p.status === "open" && +p.expiresAt - +now() < 1850000) stale();
      await ready();
      const { s, lead } = await snapshotFor(p.leadId);
      if (!versionMatches(p, s) || (p.documentType === "estimate" && !lead.estimateApprovedAt)) stale();
      let session;
      if (p.status === "open") {
        const locked = await change(p, { $set: { status: "starting", checkoutStarted: now() } });
        if (!locked) stale();
        session = (await startSession(locked)).session;
      } else {
        session = await stripe.checkout.sessions.retrieve(p.sessionId);
        if (session.status !== "open") {
          await reconcile(p, session);
          return resultPage(res, session.payment_status === "paid" ? "Payment received. Thank you!" : "Session expired. Reopen the document.");
        }
      }
      if (session.livemode !== live || session.amount_total !== p.cents || session.currency !== "usd" ||
          session.client_reference_id !== p._id || !session.url?.startsWith("https://checkout.stripe.com/")) stale();
      return res.redirect(303, session.url);
    } catch { return resultPage(res.status(409), "Payment unavailable. Reopen your latest document or contact us."); }
  });
  return { display, checkOutstanding, reconcile, ready, isActive: leadId => payments.exists({ activeLead: String(leadId) }) };
}
