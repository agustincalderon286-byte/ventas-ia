import { randomUUID } from "node:crypto";
import { apiError } from "./api-routes.js";

const SCREEN_API = "/api/metalworks-crm/internal-costs";
const ASSISTANT_API = "/api/metalworks-crm/v1/internal-costs";
const materialId = /^[a-z0-9][a-z0-9-]{0,79}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const objectId = /^[a-fA-F0-9]{24}$/;
const day = /^\d{4}-\d{2}-\d{2}$/;

function issue(status, code, message) {
  throw Object.assign(new Error(message), { costError: true, status, code });
}

function readText(value, label, limit, required = false) {
  const text = typeof value === "string" ? value.trim().replace(/\s+/g, " ") : "";
  if ((value != null && typeof value !== "string") || text.length > limit || (required && !text)) {
    issue(422, "invalid_field", `Revisa el campo ${label} (máximo ${limit} caracteres).`);
  }
  return text;
}

function dateOnly(value, label) {
  const date = new Date(typeof value === "string" ? value + "T00:00:00Z" : NaN);
  if (!day.test(value || "") || Number.isNaN(date.valueOf()) || date.toISOString().slice(0, 10) !== value) {
    issue(422, "invalid_date", `Incluye ${label} como fecha AAAA-MM-DD.`);
  }
  return value;
}

function decimalUnits(value, places, label, max, allowZero = false) {
  const raw = typeof value === "number" || typeof value === "string" ? String(value) : "";
  const match = new RegExp(`^(\\d{1,8})(?:\\.(\\d{1,${places}}))?$`).exec(raw);
  const factor = 10 ** places;
  const amount = match ? Number(match[1]) * factor + Number((match[2] || "").padEnd(places, "0")) : NaN;
  if (!Number.isSafeInteger(amount) || amount > max * factor || (!allowZero && amount < 1)) {
    issue(422, "invalid_number", `Revisa ${label}. Usa hasta ${places} decimales.`);
  }
  return amount;
}

async function evidence(raw, assets) {
  if (raw == null) return null;
  if (!["receipt", "supplier_quote", "other"].includes(raw.type)) {
    issue(422, "invalid_evidence", "Usa receipt, supplier_quote u other como tipo de respaldo.");
  }
  const assetId = readText(raw.assetId, "archivo", 24);
  if (assetId && (!objectId.test(assetId) || !await assets.exists({ _id: assetId }))) {
    issue(422, "invalid_evidence", "No encontré el archivo indicado en el CRM.");
  }
  return {
    type: raw.type,
    reference: readText(raw.reference, "referencia del respaldo", 240, true),
    date: dateOnly(raw.date, "la fecha del respaldo"),
    assetId,
  };
}

export function getMetalworksInternalCostModels(mongoose) {
  const revision = new mongoose.Schema({
    revision: Number,
    previewId: String,
    at: Date,
    by: { email: String, apiKeyLabel: String },
    data: mongoose.Schema.Types.Mixed,
  }, { _id: false });
  const record = new mongoose.Schema({
    _id: String,
    scope: { type: String, required: true },
    leadId: String,
    revision: { type: Number, required: true },
    updatedAt: Date,
    data: { type: mongoose.Schema.Types.Mixed, required: true },
    history: [revision],
  }, { versionKey: false });
  record.index({ scope: 1, leadId: 1, updatedAt: -1 });
  record.index({ scope: 1, "data.name": 1, _id: 1 });
  const preview = new mongoose.Schema({
    _id: String,
    recordId: String,
    scope: String,
    leadId: String,
    revision: Number,
    actor: String,
    expiresAt: Date,
    data: mongoose.Schema.Types.Mixed,
  }, { versionKey: false });
  preview.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  return {
    Record: mongoose.models.MetalworksInternalCost || mongoose.model("MetalworksInternalCost", record),
    Preview: mongoose.models.MetalworksInternalCostPreview || mongoose.model("MetalworksInternalCostPreview", preview),
  };
}

function actorId(auth) {
  return `${auth.email}:${auth.apiKeyId}`;
}

function publicRecord(record) {
  return {
    id: record._id.split(":").at(-1),
    revision: record.revision,
    updatedAt: record.updatedAt,
    ...record.data,
  };
}

export function summarizeInternalJobCosts(rows) {
  const people = new Map();
  let plannedMaterialsCents = 0;
  let paidMaterialsCents = 0;
  let paidLaborCents = 0;
  for (const row of rows) {
    if (row.voided) continue;
    if (row.kind === "material") {
      plannedMaterialsCents += row.plannedCents || 0;
      paidMaterialsCents += row.paidCents || 0;
    } else if (row.kind === "labor") {
      paidLaborCents += row.paidCents;
      const key = row.person.normalize("NFKC").toLocaleLowerCase("es");
      const person = people.get(key) || { person: row.person, paidCents: 0, payments: 0 };
      person.paidCents += row.paidCents;
      person.payments += 1;
      people.set(key, person);
    }
  }
  return {
    plannedMaterialsCents, paidMaterialsCents, paidLaborCents,
    totalPaidCents: paidMaterialsCents + paidLaborCents,
    byPerson: [...people.values()].sort((a, b) => a.person.localeCompare(b.person, "es")),
  };
}

export function registerMetalworksInternalCosts(app, { Record, Preview, leads, assets, activity, requireAuth }) {
  function route(handler) {
    return async (req, res) => {
      res.set("Cache-Control", "private, no-store");
      const auth = await requireAuth(req, res);
      if (!auth) return;
      try {
        return await handler(req, res, auth);
      } catch (error) {
        if (error.costError) return apiError(res, error.status, error.code, error.message);
        console.error("Metal Works internal costs:", error.name, error.code);
        return apiError(res, 500, "internal_cost_error", "No pude completar la operación de costos internos.");
      }
    };
  }

  async function findLead(id) {
    const lead = objectId.test(id || "") && await leads.findById(id).select("fullName projectType status").lean();
    if (!lead) issue(404, "lead_not_found", "No encontré el trabajo indicado.");
    if (lead.status === "archived") {
      const merged = await activity.findOne({ leadId: lead._id, activityType: "lead_merged_into" }).select("meta.mergedIntoLeadId").lean();
      if (merged?.meta?.mergedIntoLeadId) {
        issue(409, "lead_merged", `Este trabajo se unió a otro lead. Consulta ${merged.meta.mergedIntoLeadId}.`);
      }
    }
    return { id: String(lead._id), name: lead.fullName || "", project: lead.projectType || "" };
  }

  function key(scope, id) {
    if (!(scope === "catalog" ? materialId : uuid).test(id || "")) {
      issue(422, "invalid_id", scope === "catalog" ? "Incluye un identificador de material en minúsculas." : "Incluye un UUID para el costo.");
    }
    return `${scope}:${id}`;
  }

  async function catalogData(input) {
    if (input.active != null && typeof input.active !== "boolean") {
      issue(422, "invalid_field", "Usa true o false para active.");
    }
    return {
      name: readText(input.name, "nombre", 120, true),
      specification: readText(input.specification, "medida o especificación", 160),
      supplier: readText(input.supplier, "proveedor", 120, true),
      sku: readText(input.sku, "SKU", 80),
      unit: readText(input.unit, "unidad de compra", 60, true),
      unitPrice: decimalUnits(input.unitPrice, 4, "el precio unitario", 1_000_000, true) / 10000,
      pricedOn: dateOnly(input.pricedOn, "la fecha del precio"),
      evidence: await evidence(input.evidence, assets),
      active: input.active !== false,
    };
  }

  async function jobData(input, existing) {
    if (input.void === true) {
      if (!existing || existing.voided) issue(409, "cannot_void", "No encontré un costo activo que anular.");
      return { ...existing, voided: true, voidReason: readText(input.reason, "motivo", 240, true) };
    }
    if (existing?.voided) issue(409, "cost_voided", "Este costo fue anulado. Usa otro UUID para registrar uno nuevo.");
    if (!["material", "labor"].includes(input.kind) || (existing && existing.kind !== input.kind)) {
      issue(422, "invalid_kind", "Usa material o labor. Conserva el tipo al corregir un registro.");
    }
    const paidCents = input.paidAmount == null ? null : decimalUnits(input.paidAmount, 2, "lo pagado", 10_000_000);
    const paidOn = paidCents === null ? null : dateOnly(input.paidOn, "la fecha del pago");
    if (input.paidOn && paidCents === null) issue(422, "missing_payment", "Incluye lo pagado si indicas una fecha de pago.");
    const description = readText(input.description, "descripción", 240);
    const proof = await evidence(input.evidence, assets);
    if (input.kind === "labor") {
      if (paidCents === null) issue(422, "missing_payment", "Registra el importe efectivamente pagado.");
      return { kind: "labor", person: readText(input.person, "persona pagada", 120, true), description, paidCents, paidOn, evidence: proof };
    }

    const id = readText(input.materialId, "material del catálogo", 80);
    if (!id && (paidCents === null || !description)) {
      issue(422, "missing_material", "Elige un material del catálogo o describe el material y registra el importe pagado.");
    }
    let material = existing?.material?.id === id && input.reprice !== true ? existing.material : null;
    if (id && !material) {
      const record = await Record.findById(key("catalog", id)).select("revision data").lean();
      if (!record || !record.data.active) issue(404, "material_not_found", "No encontré ese material activo en el catálogo.");
      const { name, specification, supplier, sku, unit, unitPrice, pricedOn } = record.data;
      material = { id, revision: record.revision, name, specification, supplier, sku, unit, unitPrice, pricedOn };
    }
    const quantity = material || input.quantity != null ? decimalUnits(input.quantity, 3, "la cantidad", 100_000) : null;
    // Prices allow four decimals (as on supplier invoices) and quantities allow three.
    const plannedCents = material
      ? Number((BigInt(Math.round(material.unitPrice * 10000)) * BigInt(quantity) + 50_000n) / 100_000n)
      : null;
    return {
      kind: "material", material, description, quantity: quantity === null ? null : quantity / 1000,
      plannedCents, paidCents, paidOn, evidence: proof,
    };
  }

  for (const base of [SCREEN_API, ASSISTANT_API]) {
    app.get(`${base}/catalog`, route(async (req, res) => {
      const search = readText(req.query?.q, "búsqueda", 120);
      const limit = Math.min(100, Math.max(1, Number.parseInt(req.query?.limit, 10) || 40));
      const offset = Math.max(0, Number.parseInt(req.query?.offset, 10) || 0);
      if (!Number.isSafeInteger(offset)) issue(422, "invalid_offset", "Revisa la página solicitada.");
      const filter = { scope: "catalog" };
      if (req.query?.includeInactive !== "true") filter["data.active"] = true;
      if (search) {
        const pattern = new RegExp(search.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"), "i");
        filter.$or = ["_id", "data.name", "data.specification", "data.supplier", "data.sku"].map(field => ({ [field]: pattern }));
      }
      const rows = await Record.find(filter).select("-history").sort({ "data.name": 1, _id: 1 })
        .skip(offset).limit(limit + 1).lean();
      res.json({ items: rows.slice(0, limit).map(publicRecord), nextOffset: rows.length > limit ? offset + limit : null });
    }));

    app.get(`${base}/catalog/:id`, route(async (req, res) => {
      const row = await Record.findById(key("catalog", req.params.id)).lean();
      if (!row) issue(404, "material_not_found", "No encontré ese material.");
      res.json({ item: publicRecord(row), history: row.history || [] });
    }));

    app.get(`${base}/jobs/:leadId`, route(async (req, res) => {
      const lead = await findLead(req.params.leadId);
      const rows = await Record.find({ scope: "job", leadId: lead.id }).select("-history")
        .sort({ updatedAt: -1, _id: -1 }).lean();
      const costs = rows.map(publicRecord);
      res.json({ lead, costs, totals: summarizeInternalJobCosts(costs) });
    }));

    app.get(`${base}/jobs/:leadId/:id`, route(async (req, res) => {
      const lead = await findLead(req.params.leadId);
      const row = await Record.findOne({ _id: key("job", req.params.id), leadId: lead.id }).lean();
      if (!row) issue(404, "cost_not_found", "No encontré ese costo para este trabajo.");
      res.json({ cost: publicRecord(row), history: row.history || [] });
    }));
  }

  function requireAssistant(auth) {
    if (!auth.apiKeyId) issue(403, "api_key_required", "Usa la clave personal del asistente para preparar o confirmar costos.");
  }

  function prepare(scope) {
    return route(async (req, res, auth) => {
      requireAssistant(auth);
      const lead = scope === "job" ? await findLead(req.params.leadId) : null;
      const leadId = lead?.id || "";
      const input = req.body || {};
      const recordId = key(scope, input.id);
      const row = await Record.findById(recordId).select("-history").lean();
      if (row && row.leadId !== leadId) issue(409, "id_in_use", "Ya existe un costo con ese UUID en otro trabajo.");
      if (input.revision !== (row?.revision || 0)) {
        issue(409, "revision_changed", "Consulta la versión actual antes de preparar el cambio. Usa 0 para crear.");
      }
      const data = scope === "catalog" ? await catalogData(input) : await jobData(input, row?.data);
      const expiresAt = new Date(Date.now() + 24 * 60 * 60 * 1000);
      const previewId = randomUUID();
      await Preview.create({ _id: previewId, recordId, scope, leadId, revision: input.revision, actor: actorId(auth), data, expiresAt });
      res.status(201).json({
        saved: false, lead, previous: row ? publicRecord(row) : null, next: { id: input.id, ...data },
        confirm: { previewId }, expiresAt,
      });
    });
  }

  app.post(`${ASSISTANT_API}/catalog/preview`, prepare("catalog"));
  app.post(`${ASSISTANT_API}/jobs/:leadId/preview`, prepare("job"));

  app.post(`${ASSISTANT_API}/confirm`, route(async (req, res, auth) => {
    requireAssistant(auth);
    const id = req.body?.confirm?.previewId;
    if (typeof id !== "string" || !uuid.test(id)) issue(428, "preview_required", "Incluye el bloque confirm de la vista previa que aprobó el usuario.");
    const draft = await Preview.findOne({ _id: id, actor: actorId(auth), expiresAt: { $gt: new Date() } }).lean();
    if (!draft) issue(409, "preview_expired", "No encontré una vista previa vigente de este asistente.");
    if (draft.scope === "job") await findLead(draft.leadId);
    const revision = {
      revision: draft.revision + 1,
      previewId: id,
      at: new Date(),
      by: { email: auth.email, apiKeyLabel: auth.apiKeyLabel || "" },
      data: draft.data,
    };
    // A version check and a write to one document make retries and concurrent approvals safe.
    let saved;
    if (draft.revision === 0) {
      try {
        saved = await Record.create({
          _id: draft.recordId, scope: draft.scope, leadId: draft.leadId,
          revision: 1, updatedAt: revision.at, data: draft.data, history: [revision],
        });
      } catch (error) {
        if (error.code !== 11000) throw error;
      }
    } else {
      saved = await Record.findOneAndUpdate({ _id: draft.recordId, leadId: draft.leadId, revision: draft.revision }, {
        $set: { revision: revision.revision, updatedAt: revision.at, data: draft.data },
        $push: { history: revision },
      }, { new: true }).lean();
    }
    if (saved) return res.status(201).json({ saved: true, record: publicRecord(saved) });

    // If the response was interrupted, return the original revision rather than applying it again.
    const row = await Record.findOne({ _id: draft.recordId, leadId: draft.leadId, "history.previewId": id })
      .select({ history: { $elemMatch: { previewId: id } } }).lean();
    const applied = row?.history?.[0];
    if (!applied) issue(409, "revision_changed", "El registro cambió mientras se revisaba. Prepara otra vista previa.");
    return res.json({ saved: true, reused: true, record: publicRecord({ _id: row._id, updatedAt: applied.at, ...applied }) });
  }));
}
