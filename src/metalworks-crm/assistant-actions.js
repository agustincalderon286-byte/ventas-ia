import { createHash, randomUUID } from "node:crypto";
import { METALWORKS_API_V1_PATH } from "./api-keys.js";

const digest = value => createHash("sha256").update(JSON.stringify(value, (_, v) =>
  v && typeof v === "object" && !Array.isArray(v)
    ? Object.fromEntries(Object.keys(v).sort().map(k => [k, v[k]])) : v)).digest("hex");
const object = value => value && typeof value === "object" && !Array.isArray(value);
function reject(status, message) {
  throw Object.assign(new Error(message), { assistantStatus: status });
}

function approvals(mongoose) {
  const name = "MetalworksAssistantApproval";
  if (mongoose.models[name]) return mongoose.models[name];
  const schema = new mongoose.Schema({
    _id: String, keyId: String, actor: String, label: String, operation: String, binding: String,
    expiresAt: Date, approvedAt: Date, createdAt: Date, deleteAt: { type: Date, expires: 0 },
  }, { versionKey: false });
  return mongoose.model(name, schema);
}

// The assistant attests to the operator's yes. The database enforces the same key,
// target and preview exactly once, even when the two requests hit different servers.
export function createAssistantActions(app, { mongoose, requireAuth, model, now = () => new Date() }) {
  const store = model || approvals(mongoose);
  const root = METALWORKS_API_V1_PATH.slice(0, -1);
  const routes = [];
  function secure(fn) {
    return async (req, res) => {
      res.set("Cache-Control","private, no-store");
      try {
        const auth = await requireAuth(req, res);
        if (!auth) return;
        if (auth.via !== "api_key" || !auth.apiKeyId) reject(403, "Usa la clave personal del asistente.");
        if (req.method === "POST" && (!req.is("application/json") || !object(req.body))) reject(415, "Usa un objeto JSON.");
        return await fn(req, res, auth);
      } catch (error) {
        if (res.headersSent) return;
        const status = error.assistantStatus || error.publicStatus || error.statusCode || error.status;
        if ([400,403,404,409,415,422,428,429].includes(status) && error.name !== "CastError")
          return res.status(status).json({ error: error.message });
        console.error("[crm-assistant-actions]", error.name);
        return res.status(503).json({ error: "No pude confirmar el resultado. Revisa el historial antes de repetir." });
      }
    };
  }
  function read(path, handler, method = "get") {
    routes.push(method.toUpperCase() + " " + path);
    app[method](root + path, secure(handler));
  }
  function post(path, inspect, execute) {
    const preview = async (req, auth, input) => {
      const data = await inspect(req.params, input, auth);
      if (!object(data)) reject(404, "No encontré el registro.");
      return data;
    };
    routes.push("POST " + path + "/preview", "POST " + path);
    app.post(root + path + "/preview", secure(async (req, res, auth) => {
      const input = req.body;
      if ("approved" in input || "confirm" in input) reject(400, "Primero prepara la vista previa sin aprobación.");
      const data = await preview(req, auth, input);
      const previewToken = randomUUID();
      const createdAt = now();
      const expiresAt = new Date(+createdAt + 900000);
      await store.create({ _id: digest(previewToken), keyId: auth.apiKeyId, actor: auth.email, label: auth.apiKeyLabel,
        operation: path, binding: digest([req.params, input, data]), createdAt, expiresAt, deleteAt: expiresAt });
      return res.json({ preview: data, executed: false, expiresAt, confirm: { previewToken, input },
        instruction: "Muestra la vista previa. Solo tras un sí explícito en esta conversación usa la misma ruta sin /preview con approved: true y confirm intacto." });
    }));
    app.post(root + path, secure(async (req, res, auth) => {
      const { approved, confirm } = req.body;
      if (approved !== true || !object(confirm) || typeof confirm.previewToken !== "string" ||
          !object(confirm.input) || Object.keys(req.body).length !== 2 || Object.keys(confirm).length !== 2)
        reject(428, "Falta la vista previa y el sí explícito de la persona.");
      const claim = { _id: digest(confirm.previewToken), keyId: auth.apiKeyId, actor: auth.email, operation: path,
        approvedAt: null, expiresAt: { $gt: now() } };
      if (!await store.exists(claim)) reject(409, "Vista previa de otra clave, vencida o ya utilizada.");
      const data = await preview(req, auth, confirm.input);
      const approvedAt = now();
      const result = await store.updateOne({ ...claim, binding: digest([req.params, confirm.input, data]),
        expiresAt: { $gt: approvedAt } }, { $set: { approvedAt, deleteAt: new Date(+approvedAt + 90 * 86400000) } });
      if (!result.modifiedCount) reject(409, "Cambió la propuesta, venció o ya se confirmó. Revisa el estado.");
      req.body = confirm.input;
      return execute(req, res, auth, data);
    }));
  }
  return { post, read, reject, routes };
}
