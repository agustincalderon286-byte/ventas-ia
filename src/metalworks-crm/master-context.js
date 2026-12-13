import { METALWORKS_API_V1_PATH, requestUsesBearerToken } from "./api-keys.js";
import { apiError } from "./api-routes.js";

const PATH = `${METALWORKS_API_V1_PATH}master-context`;
const LIMITS = { section: 160, text: 16_384, source: 512, content: 256 * 1024 };
const chicagoDate = new Intl.DateTimeFormat("es-US", {
  timeZone: "America/Chicago", dateStyle: "long", timeStyle: "long",
});

export function getMasterContextRevisionModel(mongoose) {
  const name = "MetalworksMasterContextRevision";
  if (mongoose.models[name]) return mongoose.models[name];
  return mongoose.model(name, new mongoose.Schema({
    _id: Number, // Resulting version, shared by the base and all entries.
    kind: { type: String, enum: ["base", "entry"], required: true },
    baseSeeded: { type: Boolean, required: true },
    author: {
      email: { type: String, required: true },
      apiKeyLabel: String,
      apiKeyId: { type: String, required: true },
    },
    createdAt: { type: Date, required: true },
    section: String,
    text: { type: String, required: true },
    source: String,
  }, { versionKey: false }));
}

function entryPayload(row) {
  return {
    version: row._id,
    author: row.author,
    createdAt: row.createdAt.toISOString(),
    createdAtChicago: chicagoDate.format(row.createdAt),
    section: row.section,
    text: row.text,
    source: row.source ?? null,
  };
}

function validField(body, field, res) {
  const value = body?.[field];
  if (typeof value === "string" && value.trim() && Buffer.byteLength(value) <= LIMITS[field]) return true;
  apiError(res, 422, "invalid_field", `Envía ${field} como texto no vacío de hasta ${LIMITS[field]} bytes UTF-8.`, { field });
  return false;
}

export function registerMasterContextRoutes(app, { Revision, requireAuth }) {
  function withKey(handler) {
    return async (req, res) => {
      if (!requestUsesBearerToken(req)) {
        return apiError(res, 401, "api_key_required", "Esta ruta requiere una clave API.");
      }
      const auth = await requireAuth(req, res);
      if (!auth) return;
      try {
        return await handler(req, res, auth);
      } catch (error) {
        console.error("Metal Works master context request failed:", error.name, error.code);
        return apiError(res, 500, "server_error", "No pude acceder al archivo maestro.");
      }
    };
  }

  async function appendRevision(res, auth, fields) {
    const isBase = fields.kind === "base";
    const author = { email: auth.email, apiKeyId: auth.apiKeyId, apiKeyLabel: auth.apiKeyLabel };
    // The unique _id serializes writers. On collision, reread the winning revision,
    // including whether it seeded the base, before attempting another insert.
    for (let attempt = 0; attempt < 10; attempt++) {
      const last = await Revision.findOne({}, "_id baseSeeded").sort({ _id: -1 }).lean();
      if (isBase && last?.baseSeeded) {
        return apiError(res, 409, "base_already_seeded", "El archivo maestro ya tiene un documento base.");
      }
      const row = {
        ...fields,
        _id: (last?._id ?? 0) + 1,
        baseSeeded: isBase || Boolean(last?.baseSeeded),
        author,
        createdAt: new Date(),
      };
      try {
        await Revision.create(row);
      } catch (error) {
        if (error.code === 11000) continue;
        throw error;
      }
      if (isBase) {
        return res.status(201).json({
          version: row._id, baseSeeded: true, updatedBy: author, updatedAt: row.createdAt.toISOString(),
        });
      }
      return res.status(201).json({ version: row._id, entry: entryPayload(row) });
    }
    return apiError(res, 503, "master_context_busy", "Hay varios cambios simultáneos. Reintenta la petición.");
  }

  app.get(PATH, withKey(async (req, res) => {
    const rows = await Revision.find({}).sort({ _id: 1 }).lean();
    const last = rows.at(-1);
    const base = rows.find((row) => row.kind === "base");
    const entries = rows.filter((row) => row.kind === "entry");
    const parts = entries.map((row) => `## ${row.section}\n\n${row.text}`);
    if (base) parts.unshift(base.text);
    return res.json({
      version: last?._id ?? 0,
      updatedAt: last?.createdAt.toISOString() ?? null,
      updatedBy: last?.author ?? null,
      content: parts.join("\n\n"),
      baseSeeded: Boolean(base),
      entriesCount: entries.length,
    });
  }));

  app.get(`${PATH}/history`, withKey(async (req, res) => {
    const rows = await Revision.find({ kind: "entry" }).sort({ _id: -1 }).lean();
    return res.json({ entries: rows.map(entryPayload) });
  }));

  app.put(`${PATH}/base`, withKey(async (req, res, auth) => {
    if (!validField(req.body, "content", res)) return;
    return appendRevision(res, auth, { kind: "base", text: req.body.content });
  }));

  app.post(`${PATH}/entries`, withKey(async (req, res, auth) => {
    if (!validField(req.body, "section", res) || !validField(req.body, "text", res)) return;
    const { section, text, source } = req.body;
    if (source !== undefined && !validField(req.body, "source", res)) return;
    return appendRevision(res, auth, { kind: "entry", section: section.trim(), text, source: source?.trim() });
  }));
}
