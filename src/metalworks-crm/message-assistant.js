import { createHmac, randomBytes } from "node:crypto";
import { foldSpeech, voiceEditSummary, voiceFollowup, voiceLeadDetails, voiceLeadFields, voiceLeadList } from "./voice-leads.js";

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

const voiceIntentSchema = {
  ...intentSchema,
  required: [...intentSchema.required, "field"],
  properties: {
    ...intentSchema.properties,
    target: { type: "string", description: "Nombre, teléfono, correo, dirección, @selected, @today o @1 a @4." },
    field: { type: "string", enum: voiceLeadFields },
  },
};

export function createMetalworksIntentParser({ request, apiKey, timeoutMs = 15000, voice = false }) {
  return async (message, hasSelectedLead, listedCount = 0) => {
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
            voice ? [
              "Es una conversación por teléfono. Interpreta «dame su información», «de él» y «anota que» como referencia al lead seleccionado si lo hay.",
              "Si dice «márcalo como contactado» o «ponlo como cotizado» y ya hay un lead seleccionado, usa update con @selected.",
              "En una búsqueda, «link» o «lid» delante de un nombre de cliente puede ser la transcripción de «lead».",
              "Si indica otro nombre o dirección, usa ese dato y no el lead seleccionado.",
              "Para una ficha singular identificada como «el lead que entró hoy», usa find con @today. Para «qué leads entraron hoy», usa list con period today.",
              "La última lista tiene " + listedCount + " opciones. Usa @1, @2, @3 o @4 si el usuario elige una por orden.",
              "Para consultas elige field summary, salvo cuando pida explícitamente un dato, como phone, email, address, project, status, next_action, notes, details, source o date.",
            ].join(" ") : "",
          ].join(" "),
        },
        { role: "user", content: message },
      ],
      text: { format: { type: "json_schema", name: "metalworks_crm_message", strict: true, schema: voice ? voiceIntentSchema : intentSchema } },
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
  store, parseIntent, key, labelStatus, normalizePhone, activeActor, nextTrip,
  formatDate = () => "", sourceLabel = () => "", readOnly = false,
  now = () => new Date(),
}) {
  return async ({ owner, grant, from, text: message, callId, voiceTurn, lastTurn }, messageId) => {
    const who = () => activeActor(from.replace(/^whatsapp:/, "").slice(1), owner, grant);
    if (!who()) return null;
    const stateId = createHmac("sha256", key).update(callId ? `${grant}\n${callId}` : grant).digest("hex");
    const channel = callId ? "Voice" : from.startsWith("whatsapp:") ? "WhatsApp" : "SMS";
    const voice = channel === "Voice";
    const confirmation = /^(CONFIRMAR|CANCELAR)\s+([0-9A-F]{6})[.!]?$/i.exec(message.trim());
    const spokenConfirmation = voice && /^(?:(?:si )?(?:confirmar?|confirmo|guarda(?:lo)?(?: el cambio)?)|si(?: por favor)?|no|(?:no )?cancelar?|cancela el cambio)$/.exec(foldSpeech(message));
    if (spokenConfirmation && !readOnly) {
      return store.resolve({
        stateId, cancel: /^(?:no|cancela)/.test(spokenConfirmation[0]), channel, actorEmail: owner,
        messageId, now: now(), authorized: who, voiceTurn,
      });
    }
    if (confirmation && !readOnly && !voice) {
      return store.resolve({
        stateId, code: confirmation[2].toUpperCase(), cancel: /^cancelar$/i.test(confirmation[1]),
        channel, actorEmail: owner, messageId, now: now(), authorized: who,
      });
    }
    if (!readOnly && !voice && /^s[ií][.!]?$/i.test(message.trim())) {
      return "Para guardar un cambio, responde CONFIRMAR seguido del código que aparece en la propuesta.";
    }
    if (nextTrip && !readOnly) {
      const answer = await nextTrip(foldSpeech(message),owner,now());
      if (answer) return who() ? answer : null;
    }
    const { selected, listed } = voice ? await store.voiceContext(stateId, now())
      : { selected: await store.selection(stateId, now()), listed: [] };
    const intent = (voice && voiceFollowup(message)) ||
      await parseIntent(message, Boolean(selected), listed.length).catch(() => null);
    if (!who()) return null;
    if (!intent) return voice ? "No entendí bien. ¿Me repites lo que quieres consultar o cambiar?" : UNAVAILABLE;
    if (readOnly && (confirmation || intent.action === "update")) {
      return "Puedes consultar por teléfono. Para cambiar una ficha, escribe al asistente por SMS.";
    }
    if (intent.action === "help") {
      if (voice && !readOnly) return "Puedes preguntar qué leads entraron hoy, pedir sus datos o decirme qué quieres cambiar.";
      return readOnly ? "Puedes preguntar qué leads entraron hoy o buscar a un cliente por nombre." : HELP;
    }

    const fromToday = voice && intent.target === "@today" && ["find", "update"].includes(intent.action);
    let leads;
    if (intent.action === "list" || fromToday) {
      const today = fromToday || intent.period === "today";
      leads = await store.recent({
        today,
        status: !fromToday && allowedStatuses.includes(intent.statusFilter) ? intent.statusFilter : null,
        now: now(),
        ...(voice && { limit: 5 }),
      });
      const visible = leads.slice(0, 4);
      await store.select(stateId, leads.length === 1 ? leads[0]._id : null, now(),
        voice ? visible.map((lead) => lead._id) : undefined);
      if (voice) {
        if (!fromToday || leads.length !== 1) return voiceLeadList(visible, { today, more: leads.length > visible.length });
      } else {
        if (!leads.length) return "No encontré leads que coincidan.";
        return leads.map((lead) => [describe(lead, labelStatus), formatDate(lead.createdAt)]
          .filter(Boolean).join(" · ")).join("\n");
      }
    }
    if (!["find", "update"].includes(intent.action)) return HELP;

    const target = text(intent.target, 120);
    if (!fromToday) {
      const ordinal = voice && /^@([1-4])$/.exec(target);
      const lookup = ordinal ? listed[Number(ordinal[1]) - 1] : target === "@selected" ? selected : target;
      if (!lookup) {
        if (voice && listed.length > 1) return "Mencioné varios leads. ¿Cuál de la lista quieres revisar?";
        return voice ? "¿A qué cliente o lead te refieres? Dime el nombre o cuándo entró."
          : "¿A qué cliente o lead te refieres? Pásame el nombre, teléfono o dirección.";
      }
      leads = await store.find(String(lookup));
    }
    if (leads.length !== 1) {
      await store.select(stateId, null, now(), voice ? leads.map((lead) => lead._id) : undefined);
    }
    if (!leads.length) return "No encontré ese cliente o lead. Prueba con el teléfono o la dirección.";
    if (leads.length !== 1) {
      if (voice) return voiceLeadList(leads, { choose: true });
      return "Encontré varios. Dime cuál usando el nombre completo, dirección o teléfono.\n" +
        leads.map((lead) => describe(lead, labelStatus)).join("\n");
    }
    const [lead] = leads;
    await store.select(stateId, lead._id, now());
    if (intent.action === "find") {
      if (voice) {
        const note = intent.field === "notes" ? await store.latestNote(lead._id) : "";
        return voiceLeadDetails(lead, intent.field, { labelStatus, formatDate, sourceLabel, note });
      }
      const note = await store.latestNote(lead._id);
      return formatLead(lead, { labelStatus, formatDate, sourceLabel, note });
    }

    const requested = Object.entries(intent.changes || {}).filter(([, value]) => value != null);
    if (voice && requested.length === 1 && requested[0][0] === "status" &&
        allowedStatuses.includes(intent.changes.status) && intent.changes.status === lead.status) {
      return text(lead.fullName, 70) + " ya está en estado " + labelStatus(lead.status).toLowerCase() + ".";
    }
    const edit = buildEdit(intent.changes, lead, labelStatus, normalizePhone);
    if (!edit?.summary.length) return "No encontré un cambio válido. Indica qué dato quieres actualizar.";
    if (voice && (lastTurn || !Number.isInteger(voiceTurn))) return "Vuelve a llamar para solicitar y confirmar ese cambio.";
    const code = randomBytes(3).toString("hex").toUpperCase();
    const preview = voice
      ? "Para " + text(lead.fullName, 70) + ", voy a guardar lo siguiente. " +
        voiceEditSummary(edit.summary) + ". Di confirmar o cancelar. ¿Qué prefieres?"
      : "Para guardar en " + text(lead.fullName, 70) + ", responde CONFIRMAR " + code + ".\n" + edit.summary.join("\n");
    if (preview.length > metalworksMessageReplyLimit(channel)) {
      return voice ? "Son demasiados datos para revisarlos en voz alta. Pídeme pocos cambios a la vez."
        : "La propuesta es demasiado larga para revisar por este canal. Envía los cambios en mensajes más cortos.";
    }
    await store.propose({ stateId, code, lead, edit, channel, now: now(), ...(voice && { confirmationTurn: voiceTurn + 1 }) });
    return preview;
  };
}
