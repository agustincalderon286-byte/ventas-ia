import { METALWORKS_API_V1_PATH } from "./api-keys.js";
import { apiError, isAcceptedApiDatetime } from "./api-routes.js";

// Job applicants for the assistants: people who want to work for Chicago Metal Works
// (say, a welder who saw the Facebook ad and called). They live in the CRM's
// "Candidatos" list, apart from customer leads, so they never count as sales.
// Like the rest of /v1/, nothing here deletes.

const V1 = METALWORKS_API_V1_PATH.replace(/\/$/, "");
const NOTE_MAX_LENGTH = 1200;
const TEXT_FIELDS = {
  positionApplied: 120,
  languages: 160,
  yearsExperience: 80,
  experienceSummary: 2400,
  location: 160,
  bestInterviewDay: 80,
  bestInterviewTime: 80,
  nextAction: 160,
};
const YES_NO_FIELDS = ["hasTools", "hasTransportation", "fieldReady"];
const PATCH_FIELDS = new Set(["fullName", "phone", "email", "status", "nextActionAt", ...Object.keys(TEXT_FIELDS), ...YES_NO_FIELDS]);

function escapeRegex(value) {
  return String(value).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function registerMetalworksApplicantApiRoutes(app, dependencies) {
  const {
    requireAuth,
    mongoose,
    MetalworksApplicant,
    MetalworksLead,
    MetalworksLeadActivity,
    cleanApplicant,
    cleanActivity,
    appendActivity,
    cleanText,
    normalizePhone,
    normalizeEmail,
    normalizeYesNo = (value) => value,
    parseCrmDatetimeInput,
    statusOptions,
    closedLeadStatuses,
    findApplicantLeadId = async () => "",
    now = () => new Date(),
  } = dependencies;

  const isValidId = (value) => mongoose.Types.ObjectId.isValid(String(value || ""));

  function summarize(doc) {
    const applicant = cleanApplicant(doc);
    if (!applicant) return null;
    return {
      id: applicant.id,
      fullName: applicant.fullName,
      phone: applicant.phoneDisplay || applicant.phone || "",
      email: applicant.email || "",
      positionApplied: applicant.positionApplied,
      yearsExperience: applicant.yearsExperience,
      experienceSummary: applicant.experienceSummary,
      languages: applicant.languages,
      hasTools: applicant.hasTools,
      hasTransportation: applicant.hasTransportation,
      fieldReady: applicant.fieldReady,
      location: applicant.location,
      bestInterviewDay: applicant.bestInterviewDay,
      bestInterviewTime: applicant.bestInterviewTime,
      status: applicant.status,
      statusLabel: applicant.statusLabel,
      nextAction: applicant.nextAction,
      nextActionAt: applicant.nextActionAt,
      summary: applicant.detailsSummary,
      source: applicant.sourceLabel || applicant.sourceType,
      createdAt: applicant.createdAt,
      updatedAt: applicant.updatedAt,
    };
  }

  // The fields an assistant may write, cleaned; { error } when one is not acceptable.
  function readFields(body, { partial }) {
    const fields = {};
    const has = (name) => Object.prototype.hasOwnProperty.call(body, name);

    if (has("fullName")) fields.fullName = cleanText(body.fullName || "", 120);
    if (has("phone")) {
      const phoneDisplay = cleanText(body.phone || "", 40);
      const phone = normalizePhone(phoneDisplay);
      if (phoneDisplay && phone.length !== 10) {
        return { error: ["invalid_phone", "El telefono debe tener 10 digitos.", "phone"] };
      }
      fields.phone = phone;
      fields.phoneDisplay = phoneDisplay;
    }
    if (has("email")) {
      const email = normalizeEmail(body.email || "");
      if (body.email && !email) return { error: ["invalid_email", "El correo no es valido.", "email"] };
      fields.email = email;
    }
    for (const [name, limit] of Object.entries(TEXT_FIELDS)) {
      if (has(name)) fields[name] = cleanText(body[name] || "", limit);
    }
    for (const name of YES_NO_FIELDS) {
      if (has(name)) fields[name] = normalizeYesNo(String(body[name] ?? "")) || cleanText(body[name] || "", 40);
    }
    if (has("status")) {
      const status = String(body.status || "").trim().toLowerCase();
      if (!statusOptions.includes(status)) {
        return { error: ["invalid_status", "Estado de candidato desconocido.", "status", { allowed: statusOptions }] };
      }
      fields.status = status;
    }
    if (has("nextActionAt")) {
      const raw = String(body.nextActionAt || "").trim();
      if (raw && !isAcceptedApiDatetime(raw)) {
        return { error: ["invalid_datetime", "La fecha debe llevar hora, por ejemplo 2026-12-16T10:00.", "nextActionAt"] };
      }
      fields.nextActionAt = raw ? parseCrmDatetimeInput(raw) : null;
      if (raw && !(fields.nextActionAt instanceof Date && !Number.isNaN(fields.nextActionAt.getTime()))) {
        return { error: ["invalid_datetime", "No entendi esa fecha.", "nextActionAt"] };
      }
    }
    if (!partial && !fields.phone && !fields.email) {
      return { error: ["contact_required", "Hace falta telefono o correo.", "phone"] };
    }
    return { fields };
  }

  function sendFieldError(res, [code, message, field, extra = {}]) {
    return apiError(res, 422, code, message, { field, ...extra });
  }

  async function loadApplicantOr404(req, res) {
    const applicantId = String(req.params?.applicantId || "").trim();
    if (!isValidId(applicantId)) {
      apiError(res, 400, "invalid_applicant_id", "ID de candidato invalido.");
      return null;
    }
    const doc = await MetalworksApplicant.findById(applicantId);
    if (!doc) {
      apiError(res, 404, "applicant_not_found", "No existe un candidato con ese ID.");
      return null;
    }
    return doc;
  }

  app.get(`${V1}/applicants`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const status = String(req.query?.status || "").trim().toLowerCase();
    if (status && !statusOptions.includes(status)) {
      return apiError(res, 422, "invalid_status", "Estado de candidato desconocido.", { field: "status", allowed: statusOptions });
    }
    const q = cleanText(req.query?.q || "", 80);
    const limit = Math.min(Math.max(Number.parseInt(req.query?.limit, 10) || 50, 1), 120);
    const filter = status ? { status } : { status: { $ne: "archived" } };
    const digits = q.replace(/\D/g, "");
    if (digits.length >= 4) filter.phone = { $regex: `${escapeRegex(digits.slice(-10))}$` };
    else if (q) filter.fullName = { $regex: escapeRegex(q), $options: "i" };

    try {
      const docs = await MetalworksApplicant.find(filter).sort({ updatedAt: -1, createdAt: -1 }).limit(limit).lean();
      res.json({ ok: true, as_of: now().toISOString(), applicants: docs.map(summarize).filter(Boolean) });
    } catch (error) {
      console.error("Error listing Metal Works applicants over the API:", error.message);
      apiError(res, 500, "server_error", "No pude cargar los candidatos.");
    }
  });

  app.get(`${V1}/applicants/:applicantId`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    try {
      const doc = await loadApplicantOr404(req, res);
      if (!doc) return;
      const [activity, leadId] = await Promise.all([
        MetalworksLeadActivity.find({ applicantId: doc._id }).sort({ createdAt: -1 }).limit(50).lean(),
        findApplicantLeadId(doc).catch(() => ""),
      ]);
      res.json({
        ok: true,
        as_of: now().toISOString(),
        // Calls from before the move stay under the original lead: read them at callsUrl.
        applicant: {
          ...summarize(doc.toObject ? doc.toObject() : doc),
          ...(leadId ? { leadId, callsUrl: `${V1}/leads/${leadId}/calls` } : {}),
        },
        timeline: activity.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error loading a Metal Works applicant over the API:", error.message);
      apiError(res, 500, "server_error", "No pude cargar ese candidato.");
    }
  });

  app.post(`${V1}/applicants`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const body = req.body || {};
    const fromLeadId = String(body.fromLeadId || "").trim();
    if (fromLeadId && !isValidId(fromLeadId)) {
      return apiError(res, 422, "invalid_lead_id", "fromLeadId no es un ID de lead valido.", { field: "fromLeadId" });
    }

    try {
      // A job seeker who called the business line already has a "Caller +1..." lead:
      // the applicant takes that lead's phone, and the lead is archived below.
      const fromLead = fromLeadId ? await MetalworksLead.findById(fromLeadId).lean() : null;
      if (fromLeadId && !fromLead) {
        return apiError(res, 404, "lead_not_found", "No existe un lead con ese ID.", { field: "fromLeadId" });
      }
      const input = { ...body };
      if (fromLead && !input.phone && !input.email) input.phone = fromLead.phoneDisplay || fromLead.phone || "";

      const { fields, error } = readFields(input, { partial: false });
      if (error) return sendFieldError(res, error);
      const notes = cleanText(body.notes || "", NOTE_MAX_LENGTH);
      if (String(body.notes || "").trim().length > NOTE_MAX_LENGTH) {
        return apiError(res, 422, "note_too_long", `La nota puede tener hasta ${NOTE_MAX_LENGTH} caracteres.`, { field: "notes" });
      }

      const idempotencyKey = cleanText(req.headers?.["idempotency-key"] || "", 120);
      const eventKey = idempotencyKey ? `api:create-applicant:${auth.apiKeyId || auth.email}:${idempotencyKey}` : "";
      if (eventKey) {
        const previous = await MetalworksLeadActivity.findOne({ externalEventKey: eventKey }).lean();
        const previousApplicant = previous?.applicantId ? await MetalworksApplicant.findById(previous.applicantId).lean() : null;
        if (previousApplicant) {
          return res.json({ ok: true, as_of: now().toISOString(), idempotentReplay: true, applicant: summarize(previousApplicant) });
        }
      }

      if (body.allowDuplicate !== true) {
        const or = [];
        if (fields.phone) or.push({ phone: fields.phone });
        if (fields.email) or.push({ email: fields.email });
        const existing = await MetalworksApplicant.findOne({ $or: or, status: { $ne: "archived" } }).sort({ updatedAt: -1 }).lean();
        if (existing) {
          return apiError(res, 409, "possible_duplicate", "Ya hay un candidato con ese telefono o correo. Agregale una nota en vez de crear otro.", {
            duplicate: summarize(existing),
            hint: "Para crearlo de todos modos, manda allowDuplicate: true.",
          });
        }
      }

      const createdAt = now();
      const doc = await MetalworksApplicant.create({
        ...fields,
        fullName: fields.fullName || fields.phoneDisplay || fields.email,
        status: fields.status || "new",
        detailsSummary: cleanText(body.summary || "", 1200),
        ...(fromLead ? { fromLeadId: fromLead._id } : {}),
        sourceType: "assistant_api",
        sourceChannel: "api",
        sourceLabel: cleanText(body.source || "", 80) || "Asistente",
        lastContactAt: createdAt,
        createdAt,
        updatedAt: createdAt,
      });

      await appendActivity({
        applicantId: doc._id,
        activityType: "job_applicant_created",
        externalEventKey: eventKey,
        title: "Candidato agregado por asistente",
        body: [doc.fullName, fields.positionApplied].filter(Boolean).join(" · "),
        meta: { adminEmail: auth.email, fromLeadId: fromLead ? String(fromLead._id) : "" },
        req,
      });
      if (notes) {
        await appendActivity({ applicantId: doc._id, activityType: "note_added", title: "Nota privada", body: notes, meta: { adminEmail: auth.email }, req });
      }

      let archivedLeadId = "";
      if (fromLead) {
        const archived = await MetalworksLead.updateOne(
          { _id: fromLead._id, status: { $nin: closedLeadStatuses } },
          { $set: { status: "archived", updatedAt: createdAt } },
        );
        if (archived.modifiedCount) {
          archivedLeadId = String(fromLead._id);
          await appendActivity({
            leadId: fromLead._id,
            activityType: "lead_updated",
            title: "Pasó a Candidatos",
            body: `Era alguien buscando trabajo, no un cliente. Se guardó como candidato: ${doc.fullName}.`,
            meta: { adminEmail: auth.email, applicantId: String(doc._id) },
            req,
          });
        }
      }

      res.status(201).json({
        ok: true,
        as_of: now().toISOString(),
        applicant: summarize(doc.toObject()),
        ...(archivedLeadId ? { archivedLeadId } : {}),
      });
    } catch (error) {
      console.error("Error creating a Metal Works applicant over the API:", error.message);
      apiError(res, 500, "server_error", "No pude guardar el candidato.");
    }
  });

  app.patch(`${V1}/applicants/:applicantId`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const body = req.body || {};
    const unknown = Object.keys(body).filter((name) => !PATCH_FIELDS.has(name));
    if (unknown.length) {
      return apiError(res, 422, "unknown_fields", `No se pueden cambiar: ${unknown.join(", ")}.`, { fields: unknown, allowed: [...PATCH_FIELDS] });
    }
    const { fields, error } = readFields(body, { partial: true });
    if (error) return sendFieldError(res, error);
    if (!Object.keys(fields).length) return apiError(res, 422, "nothing_to_change", "No mandaste ningun cambio.");

    try {
      const doc = await loadApplicantOr404(req, res);
      if (!doc) return;
      const updatedAt = now();
      Object.assign(doc, fields, { updatedAt });
      await doc.save();
      await appendActivity({
        applicantId: doc._id,
        activityType: "job_applicant_updated",
        title: "Candidato actualizado",
        body: `Cambió: ${Object.keys(body).join(", ")}.`,
        meta: { adminEmail: auth.email },
        req,
      });
      res.json({ ok: true, as_of: now().toISOString(), applicant: summarize(doc.toObject()) });
    } catch (error) {
      console.error("Error updating a Metal Works applicant over the API:", error.message);
      apiError(res, 500, "server_error", "No pude guardar el cambio.");
    }
  });

  app.post(`${V1}/applicants/:applicantId/notes`, async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;

    const rawText = String(req.body?.text || req.body?.note || "").trim();
    if (!rawText) return apiError(res, 422, "text_required", "La nota esta vacia.", { field: "text" });
    if (rawText.length > NOTE_MAX_LENGTH) {
      return apiError(res, 422, "note_too_long", `La nota puede tener hasta ${NOTE_MAX_LENGTH} caracteres. Dividela en dos.`, { field: "text" });
    }

    try {
      const doc = await loadApplicantOr404(req, res);
      if (!doc) return;
      const idempotencyKey = cleanText(req.headers?.["idempotency-key"] || "", 120);
      const eventKey = idempotencyKey ? `api:applicant-note:${auth.apiKeyId || auth.email}:${doc._id}:${idempotencyKey}` : "";
      const existing = eventKey ? await MetalworksLeadActivity.findOne({ externalEventKey: eventKey }).lean() : null;
      const activity = existing || (await appendActivity({
        applicantId: doc._id,
        activityType: "note_added",
        externalEventKey: eventKey,
        title: "Nota privada",
        body: cleanText(rawText, NOTE_MAX_LENGTH),
        meta: { adminEmail: auth.email },
        req,
      }));
      if (!existing) {
        doc.lastContactAt = now();
        doc.updatedAt = now();
        await doc.save();
      }
      res.status(existing ? 200 : 201).json({
        ok: true,
        as_of: now().toISOString(),
        idempotentReplay: Boolean(existing),
        note: cleanActivity(activity?.toObject ? activity.toObject() : activity),
      });
    } catch (error) {
      console.error("Error adding a Metal Works applicant note over the API:", error.message);
      apiError(res, 500, "server_error", "No pude guardar la nota.");
    }
  });
}
