import { openToken, sealToken } from "../coach-hycite-gmail.js";

const ONE_DAY = 24 * 60 * 60 * 1000;
const CONFIRMATION_WINDOW = 10 * 60 * 1000;
const LEAD_SELECT = "fullName phone phoneDisplay email projectType location addressLine status nextAction details updatedAt createdAt sourceType sourceExternalSystem tracking";
const NO_PROPOSAL = "Ese código venció o no corresponde a una propuesta de este chat. Pide el cambio otra vez.";
const ALREADY_SAVED = "El cambio ya quedó guardado en el CRM.";
const STALE = "El lead cambió desde que preparé la propuesta. Consulta la ficha y solicita el cambio otra vez.";
const expiresAt = (now) => new Date(now.getTime() + ONE_DAY);

export function createMetalworksMessageStateModel(mongoose) {
  const schema = new mongoose.Schema({
    _id: String,
    selectedLead: mongoose.Schema.Types.ObjectId,
    proposal: String,
    code: String,
    channel: String,
    until: Date,
    lastConfirmation: String,
    lastOutcome: String,
    expiresAt: Date,
  }, { versionKey: false });
  schema.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  return mongoose.models.MetalworksMessageState || mongoose.model("MetalworksMessageState", schema);
}

export function createMetalworksMessageStore({
  leads, activities, states, transaction, key, normalizePhone, getTodayRange,
}) {
  const queryLeads = (filters, limit) => leads.find(filters)
    .select(LEAD_SELECT).sort({ createdAt: -1, _id: -1 }).limit(limit).lean();

  return {
    recent({ today, status, now }) {
      const filters = { status: status || { $ne: "archived" } };
      if (today) {
        const { start, end } = getTodayRange(now);
        filters.createdAt = { $gte: start, $lte: end };
      }
      return queryLeads(filters, 4);
    },
    find(target) {
      if (/^[a-f\d]{24}$/i.test(target)) return queryLeads({ _id: target }, 1);
      if (/^[\d+() .-]+$/.test(target)) {
        const phone = normalizePhone(target);
        if (phone.length >= 10) return queryLeads({ phone }, 4);
      }
      if (target.includes("@")) return queryLeads({ email: target.toLowerCase() }, 4);
      const tokens = target.split(/\s+/).filter(Boolean);
      const plain = tokens.map((term) => term.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("\\s+");
      const match = new RegExp(plain, "i");
      return queryLeads({ $or: [{ fullName: match }, { location: match }, { addressLine: match }] }, 4);
    },
    async selection(stateId, now) {
      const state = await states.findOne({ _id: stateId, expiresAt: { $gt: now } }).select("selectedLead").lean();
      return state?.selectedLead || null;
    },
    async latestNote(leadId) {
      const note = await activities.findOne({ leadId, activityType: "note_added" })
        .sort({ createdAt: -1 }).select("body").lean();
      return note?.body || "";
    },
    select(stateId, leadId, now) {
      return states.updateOne({ _id: stateId }, { $set: {
        selectedLead: leadId, expiresAt: expiresAt(now),
      } }, { upsert: true });
    },
    propose({ stateId, code, lead, edit, channel, now }) {
      const proposal = sealToken(JSON.stringify({
        leadId: String(lead._id), updatedAt: lead.updatedAt || null, edit,
      }), key, stateId + ":" + code);
      return states.updateOne({ _id: stateId }, { $set: {
        proposal, code, channel, selectedLead: lead._id,
        until: new Date(now.getTime() + CONFIRMATION_WINDOW), expiresAt: expiresAt(now),
      } }, { upsert: true });
    },
    resolve({ stateId, code, cancel, channel, actorEmail, messageId, now, authorized }) {
      return transaction(async (session) => {
        if (!authorized()) return null;
        const filter = { _id: stateId, code, channel, until: { $gt: now } };
        const state = await states.findOneAndUpdate(filter, {
          $set: { lastConfirmation: messageId, expiresAt: expiresAt(now) },
          $unset: { proposal: 1, code: 1, channel: 1, until: 1 },
        }, { session, new: false }).lean();
        if (!state?.proposal) {
          const previous = await states.findOne({ _id: stateId, lastConfirmation: messageId })
            .session(session).select("lastOutcome").lean();
          return previous?.lastOutcome || NO_PROPOSAL;
        }
        let reply = "Cancelé la propuesta.";
        if (!cancel) {
          const { leadId, updatedAt, edit } = JSON.parse(openToken(state.proposal, key, stateId + ":" + code));
          const previousVersion = updatedAt ? new Date(updatedAt) : null;
          const updated = await leads.findOneAndUpdate({
            _id: leadId, updatedAt: previousVersion,
          }, { $set: {
            ...edit.fields,
            ...(edit.fields.status === "won" ? { soldAt: now } : {}),
            updatedAt: new Date(Math.max(now.getTime(), (previousVersion?.getTime() ?? 0) + 1)),
          } }, { new: true, runValidators: true, session }).select("fullName").lean();
          if (updated) {
            const metadata = { source: "internal_messaging", channel, adminEmail: actorEmail };
            const changed = edit.summary.filter((line) => !line.startsWith("Nota interna: "));
            const events = [];
            if (changed.length) events.push({
              leadId, activityType: "lead_updated", title: "Lead actualizado por mensaje",
              body: changed.join(" · "), meta: metadata, createdAt: now,
            });
            if (edit.note) events.push({
              leadId, activityType: "note_added", title: "Nota interna por mensaje",
              body: edit.note, meta: metadata, createdAt: now,
            });
            await activities.create(events, { session, ordered: true });
            reply = "Guardado en el CRM para " + updated.fullName + ".";
          } else {
            reply = STALE;
          }
        }
        await states.updateOne({ _id: stateId, lastConfirmation: messageId },
          { $set: { lastOutcome: reply === STALE ? STALE : cancel ? reply : ALREADY_SAVED } }, { session });
        return reply;
      });
    },
  };
}
