import { createHmac, randomBytes } from "node:crypto";

const LEAD_FIELDS = {
  fullName: { label: "Nombre", limit: 120 },
  phoneDisplay: { label: "Teléfono", limit: 40 },
  email: { label: "Correo", limit: 254 },
  projectType: { label: "Trabajo", limit: 120 },
  location: { label: "Ubicación", limit: 160 },
  status: { label: "Estado", limit: 24 },
  nextAction: { label: "Próximo paso", limit: 160 },
  note: { label: "Nota interna", limit: 450 },
};
const HELP = "Puedes pedir «qué leads entraron hoy», «busca a María López» o «marca a María como contactada y anota que quiere un barandal».";
const UNAVAILABLE = "En este momento no pude interpretar tu mensaje. Puedes volver a escribirlo o abrir el CRM.";
const allowedStatuses = ["new", "contacted", "quoted", "booked", "won", "lost"];
const text = (value, limit) => typeof value === "string" ? value.trim().replace(/\s+/g, " ").slice(0, limit) : "";
export const metalworksMessageReplyLimit = (channel) => ({ Voice: 550, WhatsApp: 1400 })[channel] || 850;

const intentSchema = {
  type: "object",
  additionalProperties: false,
  required: ["action", "target", "period", "statusFilter", "changes"],
  properties: {
    action: { type: "string", enum: ["list", "find", "update", "help"] },
    target: { type: "string", description: "Nombre, teléfono, correo, dirección o ID. Usa @selected solo si el usuario pide el lead recién consultado." },
    period: { type: "string", enum: ["today", "recent"] },
    statusFilter: { type: ["string", "null"], enum: [null, ...allowedStatuses] },
    changes: {
      type: ["object", "null"],
      additionalProperties: false,
      required: Object.keys(LEAD_FIELDS),
      properties: Object.fromEntries(Object.keys(LEAD_FIELDS).map((field) => [
        field, { type: ["string", "null"], ...(field === "status" ? { enum: [null, ...allowedStatuses] } : {}) },
      ])),
    },
  },
};

export function createMetalworksIntentParser({ request, apiKey, timeoutMs = 15000 }) {
  return async (message, hasSelectedLead) => {
    if (!apiKey) return null;
    const { response, data } = await request({
      store: false,
      max_output_tokens: 950,
      input: [
        {
          role: "developer",
          content: [
            "Clasifica el mensaje de un empleado de Chicago Metal Works en acciones para su CRM.",
            "list: mostrar leads recientes, los de hoy o por estado. find: buscar un cliente o lead.",
            "update: proponer una edición explícita a un solo lead. Conserva los valores escritos por el empleado.",
            "Una nota va en note. No inventes correo, teléfono, dirección, nombre, estado ni seguimiento.",
            "Para modificar el estado, usa new/contacted/quoted/booked/won/lost.",
            "Si pide borrar, mandar mensajes, cobrar, mover/agendar una cita con fecha, exportar o editar varios, elige help.",
            "No ejecutes cambios ni interpretes confirmaciones. Si falta el cliente, deja target vacío.",
            hasSelectedLead ? "Usa @selected si dice «ese lead» o se refiere claramente al último lead consultado." : "No hay un lead previo seleccionado.",
          ].join(" "),
        },
        { role: "user", content: message },
      ],
      text: { format: { type: "json_schema", name: "metalworks_crm_message", strict: true, schema: intentSchema } },
    }, { apiKey, signal: AbortSignal.timeout(timeoutMs) });
    if (!response.ok) return null;
    const parts = (data?.output || []).filter((item) => item.type === "message").flatMap((item) => item.content || []);
    const raw = data?.output_text || parts.find((item) => item.type === "output_text")?.text;
    try { return JSON.parse(raw); }
    catch { return null; }
  };
}

function describe(lead, labelStatus) {
  return [text(lead.fullName, 80), text(lead.location || lead.addressLine, 80), labelStatus(lead.status)].filter(Boolean).join(" · ");
}

function formatLead(lead, { labelStatus, formatDate, sourceLabel, note }) {
  return [
    describe(lead, labelStatus),
    text(lead.projectType, 100),
    [formatDate(lead.createdAt), sourceLabel(lead)].filter(Boolean).join(" · "),
    [text(lead.phoneDisplay || lead.phone, 35), text(lead.email, 80)].filter(Boolean).join(" · "),
    lead.nextAction && "Próximo paso: " + text(lead.nextAction, 130),
    lead.details && "Detalle: " + text(lead.details, 170),
    note && "Última nota: " + text(note, 150),
  ].filter(Boolean).join("\n");
}

function buildEdit(input, lead, labelStatus, normalizePhone) {
  const fields = {};
  const summary = [];
  const note = text(input?.note, LEAD_FIELDS.note.limit);
  for (const [field, spec] of Object.entries(LEAD_FIELDS)) {
    if (field === "note" || input?.[field] == null) continue;
    const value = text(input[field], spec.limit);
    if (!value ||
      (field === "email" && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(value)) ||
      (field === "status" && !allowedStatuses.includes(value))) return null;
    if (field === "phoneDisplay") {
      const number = normalizePhone(value);
      if (!/^[\d+() .-]+$/.test(value) || !/^\d{10,15}$/.test(number)) return null;
      if (lead.phone !== number) fields.phone = number;
    }
    if (value === lead[field] && !(field === "phoneDisplay" && fields.phone)) continue;
    fields[field] = field === "email" ? value.toLowerCase() : value;
    summary.push(spec.label + ": " + (field === "status" ? labelStatus(value) : value));
  }
  if (note) summary.push("Nota interna: " + note);
  return { fields, note, summary };
}

export function createMetalworksMessageAssistant({
  store, parseIntent, key, labelStatus, normalizePhone, activeActor,
  formatDate = () => "", sourceLabel = () => "", readOnly = false,
  now = () => new Date(),
}) {
  return async ({ owner, grant, from, text: message, callId }, messageId) => {
    const who = () => activeActor(from.replace(/^whatsapp:/, "").slice(1), owner, grant);
    if (!who()) return null;
    const stateId = createHmac("sha256", key).update(callId ? `${grant}\n${callId}` : grant).digest("hex");
    const channel = callId ? "Voice" : from.startsWith("whatsapp:") ? "WhatsApp" : "SMS";
    const confirmation = /^(CONFIRMAR|CANCELAR)\s+([0-9A-F]{6})[.!]?$/i.exec(message.trim());
    if (confirmation && !readOnly) {
      return store.resolve({
        stateId, code: confirmation[2].toUpperCase(), cancel: /^cancelar$/i.test(confirmation[1]),
        channel, actorEmail: owner, messageId, now: now(), authorized: who,
      });
    }
    if (!readOnly && /^s[ií][.!]?$/i.test(message.trim())) {
      return "Para guardar un cambio, responde CONFIRMAR seguido del código que aparece en la propuesta.";
    }
    const selected = await store.selection(stateId, now());
    const intent = await parseIntent(message, Boolean(selected)).catch(() => null);
    if (!who()) return null;
    if (!intent) return readOnly ? "No entendí la consulta. Intenta con el nombre del cliente." : UNAVAILABLE;
    if (readOnly && (confirmation || intent.action === "update")) {
      return "Puedes consultar por teléfono. Para cambiar una ficha, escribe al asistente por SMS.";
    }
    if (intent.action === "help") {
      return readOnly ? "Puedes preguntar qué leads entraron hoy o buscar a un cliente por nombre." : HELP;
    }

    if (intent.action === "list") {
      const leads = await store.recent({
        today: intent.period === "today",
        status: allowedStatuses.includes(intent.statusFilter) ? intent.statusFilter : null,
        now: now(),
      });
      await store.select(stateId, leads.length === 1 ? leads[0]._id : null, now());
      if (!leads.length) return "No encontré leads que coincidan.";
      return leads.map((lead) => [describe(lead, labelStatus), formatDate(lead.createdAt)]
        .filter(Boolean).join(" · ")).join("\n");
    }
    if (!["find", "update"].includes(intent.action)) return HELP;

    const target = text(intent.target, 120);
    const lookup = target === "@selected" ? (selected ? String(selected) : "") : target;
    if (!lookup) return "¿A qué cliente o lead te refieres? Pásame el nombre, teléfono o dirección.";
    const leads = await store.find(lookup);
    if (leads.length !== 1) await store.select(stateId, null, now());
    if (!leads.length) return "No encontré ese cliente o lead. Prueba con el teléfono o la dirección.";
    if (leads.length !== 1) {
      return "Encontré varios. Dime cuál usando el nombre completo, dirección o teléfono.\n" +
        leads.map((lead) => describe(lead, labelStatus)).join("\n");
    }
    const [lead] = leads;
    await store.select(stateId, lead._id, now());
    if (intent.action === "find") {
      if (readOnly) {
        return [describe(lead, labelStatus), text(lead.projectType, 100),
          lead.nextAction && "Próximo paso: " + text(lead.nextAction, 130)].filter(Boolean).join(". ");
      }
      const note = await store.latestNote(lead._id);
      return formatLead(lead, { labelStatus, formatDate, sourceLabel, note });
    }

    const edit = buildEdit(intent.changes, lead, labelStatus, normalizePhone);
    if (!edit?.summary.length) return "No encontré un cambio válido. Indica qué dato quieres actualizar.";
    const code = randomBytes(3).toString("hex").toUpperCase();
    const preview = "Para guardar en " + text(lead.fullName, 70) + ", responde CONFIRMAR " + code + ".\n" +
      edit.summary.join("\n");
    if (preview.length > metalworksMessageReplyLimit(channel)) {
      return "La propuesta es demasiado larga para revisar por este canal. Envía los cambios en mensajes más cortos.";
    }
    await store.propose({ stateId, code, lead, edit, channel, now: now() });
    return preview;
  };
}
