import { inheritJobPhoto } from "./job-photo.js";
import { prepareChicagoDocument, validateChicagoDocument } from "./client-document.js";
import { classifyMediaType, getMediaKind } from "./media.js";

const documentTextReasons = {
  no_consent: "el cliente todavía no ha dado permiso para recibir textos (debe mandar START o escribir primero a la línea del negocio)",
  opted_out: "el cliente pidió no recibir textos (mandó STOP)",
  sending_disabled: "el envío de textos está apagado en Twilio",
  not_configured: "la línea de textos del negocio no está conectada",
  no_phone: "el lead no tiene un celular de Estados Unidos",
  pending: "ya hay un texto de este documento en curso",
  failed: "Twilio rechazó el texto",
};

function formatDocumentPhone(value) {
  const digits = String(value || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
  return digits.length === 10 ? `(${digits.slice(0, 3)}) ${digits.slice(3, 6)}-${digits.slice(6)}` : String(value || "");
}

// One line for the team saying where the document went and why a channel did not go out.
function documentSendMessage({ email, text }, { emailTo, phoneTo }) {
  const fresh = [
    email.delivered && !email.alreadySent && `por correo a ${emailTo}`,
    text.delivered && !text.alreadySent && `por texto al ${phoneTo}`,
  ].filter(Boolean);
  const notes = [];
  if (email.attempted && !email.delivered) notes.push(`El correo no salió: ${email.error || "no pude enviarlo desde el correo oficial."}`);
  // Without a phone there is nothing to explain when the email went out.
  if (!text.delivered && text.reason && !(text.reason === "no_phone" && email.delivered)) {
    notes.push(`No salió por texto: ${documentTextReasons[text.reason] || "no se pudo mandar"}.`);
  }
  const head = fresh.length ? `Enviado ${fresh.join(" y ")}.`
    : email.delivered || text.delivered ? "Este mismo documento ya se envió al cliente." : "";
  return [head, ...notes].filter(Boolean).join(" ") || "No pude enviar el documento.";
}

export function registerMetalworksCrmLeadOperationRoutes(app, dependencies) {
  const {
    actions, METALWORKS_CALLBACK_TIME_ZONE,
    METALWORKS_ASSISTANT_PLACEHOLDER_NAME,
    METALWORKS_WEBSITE_CHAT_SOURCE_TYPE,
    METALWORKS_LEAD_ASSET_MAX_FILES,
    METALWORKS_LEAD_ASSET_MAX_TOTAL_BYTES,
    requireAuth,
    mongoose,
    respondError,
    MetalworksLead,
    MetalworksLeadActivity,
    MetalworksLeadAsset,
    MetalworksPublicChatWebPushDevice,
    cleanText,
    cleanMultilineText,
    normalizeEmail,
    normalizePhone,
    normalizeStatus,
    normalizeAppointmentType,
    normalizeAppointmentStatus,
    normalizeAppointmentDurationMinutes,
    inferLeadAppointmentType,
    inferLeadAppointmentStatus,
    inferAppointmentDurationMinutes,
    normalizeLeadSourceGroup,
    labelLeadSourceGroup,
    getSourceGroupOverrideFields,
    normalizeClientDocumentType,
    normalizeMoney,
    parseDateOnly,
    syncAndSaveLeadGoogleCalendarEvent,
    parseCrmDatetimeInput,
    formatMoneyLabel,
    formatDateTimeLabel,
    buildMetalworksClientDocumentSnapshot,
    requestMetalworksResponse,
    sendMetalworksClientDocument,
    hasActiveCardRequest = async () => false,
    documentTextStatus = async () => ({ canText: false, reason: "not_configured" }),
    labelStatus,
    labelAppointmentType,
    labelAppointmentStatus,
    mergeLeadTextImportIntoPrivateNotes,
    normalizeLeadReminderOffsets,
    formatLeadReminderOffsetLabel,
    resolveBookedReminderOffsets,
    pruneLeadReminderSentKeys,
    mergeAssistantUniqueValues,
    mergeConversationHistory,
    sanitizeAssistantStoredName,
    getLeadSourceGroup,
    isWebsiteLiveChatLead,
    sanitizeLeadAssetFileName,
    normalizeLeadAssetMimeType,
    parseAssistantLeadAssetUpload,
    cleanLead,
    cleanActivity,
    appendActivity,
    listLeadAssets,
    sendWebsiteLiveChatReplyPushAlert,
    mediaStore = null,
    moveInternalCosts,
  } = dependencies;

  const handleLeadDetail = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    try {
      const [leadDoc, activityDocs] = await Promise.all([
        MetalworksLead.findById(leadId).lean(),
        MetalworksLeadActivity.find({ leadId })
          .sort({ createdAt: -1 })
          .limit(80)
          .lean(),
      ]);

      if (!leadDoc || leadDoc.campaignDetachedAt) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      const assets = await listLeadAssets(leadId);

      res.json({
        lead: cleanLead(leadDoc, { includeConversation: true }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error loading Metal Works lead detail:", error.message);
      respondError(res, 500, "No pude cargar ese lead.");
    }
  };
  app.get("/api/metalworks-crm/leads/:leadId", handleLeadDetail);

  const handleLeadPatch = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    try {
      const leadDoc = await MetalworksLead.findById(leadId);

      if (!leadDoc || leadDoc.campaignDetachedAt) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      if (req.approvedLeadEdit) {
        if ((leadDoc.updatedAt?.toISOString() || "") !== req.approvedLeadEdit.revision) return respondError(res, 409, "Actualiza la ficha.");
        leadDoc.$where = { updatedAt: leadDoc.updatedAt || null };
      }
      const changes = [];
      const fullName = Object.prototype.hasOwnProperty.call(req.body || {}, "fullName")
        ? cleanText(req.body?.fullName || "", 120)
        : null;
      const phoneDisplayRaw = Object.prototype.hasOwnProperty.call(req.body || {}, "phoneDisplay")
        ? cleanText(req.body?.phoneDisplay || "", 40)
        : null;
      const phone = phoneDisplayRaw !== null ? normalizePhone(phoneDisplayRaw) : null;
      const email = Object.prototype.hasOwnProperty.call(req.body || {}, "email")
        ? normalizeEmail(req.body?.email || "")
        : null;
      const projectType = Object.prototype.hasOwnProperty.call(req.body || {}, "projectType")
        ? cleanText(req.body?.projectType || "", 120)
        : null;
      const location = Object.prototype.hasOwnProperty.call(req.body || {}, "location")
        ? cleanText(req.body?.location || "", 160)
        : null;
      const sourceGroupRaw = Object.prototype.hasOwnProperty.call(req.body || {}, "sourceGroup")
        ? cleanText(req.body?.sourceGroup || "", 40)
        : null;
      const sourceGroup = sourceGroupRaw ? normalizeLeadSourceGroup(sourceGroupRaw) : null;
      const details = Object.prototype.hasOwnProperty.call(req.body || {}, "details")
        ? cleanMultilineText(req.body?.details || "", 3000)
        : null;
      const bestContactDay = Object.prototype.hasOwnProperty.call(req.body || {}, "bestContactDay")
        ? cleanText(req.body?.bestContactDay || "", 80)
        : null;
      const bestContactTime = Object.prototype.hasOwnProperty.call(req.body || {}, "bestContactTime")
        ? cleanText(req.body?.bestContactTime || "", 80)
        : null;
      const nextStatus = Object.prototype.hasOwnProperty.call(req.body || {}, "status")
        ? normalizeStatus(req.body?.status || "new")
        : null;
      const nextAction = Object.prototype.hasOwnProperty.call(req.body || {}, "nextAction")
        ? cleanText(req.body?.nextAction || "", 160)
        : null;
      const nextActionAtRaw = Object.prototype.hasOwnProperty.call(req.body || {}, "nextActionAt")
        ? String(req.body?.nextActionAt || "").trim()
        : null;
      const nextActionAt = nextActionAtRaw
        ? parseCrmDatetimeInput(nextActionAtRaw)
        : nextActionAtRaw === ""
          ? null
          : undefined;
      const appointmentType = Object.prototype.hasOwnProperty.call(req.body || {}, "appointmentType")
        ? normalizeAppointmentType(req.body?.appointmentType || "")
        : null;
      const appointmentStatus = Object.prototype.hasOwnProperty.call(
        req.body || {},
        "appointmentStatus",
      )
        ? normalizeAppointmentStatus(req.body?.appointmentStatus || "")
        : null;
      const appointmentDurationMinutes = Object.prototype.hasOwnProperty.call(
        req.body || {},
        "appointmentDurationMinutes",
      )
        ? normalizeAppointmentDurationMinutes(req.body?.appointmentDurationMinutes || 0)
        : null;
      const appointmentAssignedTo = Object.prototype.hasOwnProperty.call(
        req.body || {},
        "appointmentAssignedTo",
      )
        ? cleanText(req.body?.appointmentAssignedTo || "", 80)
        : null;
      const nextActionReminderOffsetsProvided = Object.prototype.hasOwnProperty.call(
        req.body || {},
        "nextActionReminderOffsets",
      );
      const nextActionReminderOffsets = nextActionReminderOffsetsProvided
        ? normalizeLeadReminderOffsets(req.body?.nextActionReminderOffsets || [])
        : null;
      const privateNotes = Object.prototype.hasOwnProperty.call(req.body || {}, "privateNotes")
        ? cleanMultilineText(req.body?.privateNotes || "", 12000)
        : null;
      const textThreadImportSource = Object.prototype.hasOwnProperty.call(
        req.body || {},
        "textThreadImportSource",
      )
        ? cleanText(req.body?.textThreadImportSource || "", 60)
        : "";
      const textThreadImport = Object.prototype.hasOwnProperty.call(req.body || {}, "textThreadImport")
        ? cleanMultilineText(req.body?.textThreadImport || "", 8000)
        : null;
      const estimateAmount = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateAmount")
        ? normalizeMoney(req.body?.estimateAmount || 0)
        : null;
      const invoiceDepositAmount = Object.prototype.hasOwnProperty.call(req.body || {}, "invoiceDepositAmount")
        ? normalizeMoney(req.body?.invoiceDepositAmount || 0)
        : null;
      const estimateTitle = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateTitle")
        ? cleanText(req.body?.estimateTitle || "", 160)
        : null;
      const estimateScope = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateScope")
        ? cleanMultilineText(req.body?.estimateScope || "", 2400)
        : null;
      const estimateMaterialsCost = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateMaterialsCost")
        ? normalizeMoney(req.body?.estimateMaterialsCost || 0)
        : null;
      const estimateLaborCost = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateLaborCost")
        ? normalizeMoney(req.body?.estimateLaborCost || 0)
        : null;
      const estimateCoatingCost = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateCoatingCost")
        ? normalizeMoney(req.body?.estimateCoatingCost || 0)
        : null;
      const estimateMiscCost = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateMiscCost")
        ? normalizeMoney(req.body?.estimateMiscCost || 0)
        : null;
      const estimateDiscount = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateDiscount")
        ? normalizeMoney(req.body?.estimateDiscount || 0)
        : null;
      const estimateValidUntilRaw = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateValidUntil")
        ? String(req.body?.estimateValidUntil || "").trim()
        : null;
      const estimateValidUntil = estimateValidUntilRaw === null
        ? null
        : estimateValidUntilRaw
          ? parseDateOnly(estimateValidUntilRaw)
          : null;
      const estimateNotes = Object.prototype.hasOwnProperty.call(req.body || {}, "estimateNotes")
        ? cleanMultilineText(req.body?.estimateNotes || "", 2400)
        : null;
      const clientDocumentType = Object.prototype.hasOwnProperty.call(req.body || {}, "clientDocumentType")
        ? normalizeClientDocumentType(req.body?.clientDocumentType || "estimate")
        : null;
      const clientDocumentDescription = Object.prototype.hasOwnProperty.call(req.body || {}, "clientDocumentDescription")
        ? cleanMultilineText(req.body?.clientDocumentDescription || "", 3200)
        : null;
      const clientDocumentWorkDateRaw = Object.prototype.hasOwnProperty.call(req.body || {}, "clientDocumentWorkDate")
        ? String(req.body?.clientDocumentWorkDate || "").trim()
        : null;
      const clientDocumentWorkDate = clientDocumentWorkDateRaw === null
        ? null
        : clientDocumentWorkDateRaw
          ? parseDateOnly(clientDocumentWorkDateRaw)
          : null;
      const clientDocumentWarranty = Object.prototype.hasOwnProperty.call(req.body || {}, "clientDocumentWarranty")
        ? cleanMultilineText(req.body?.clientDocumentWarranty || "", 2400)
        : null;
      const note = cleanText(req.body?.note || "", 600);
      let estimateChanged = false;
      let estimateMoneyChanged = false;
      let clientDocumentChanged = false;
      let invoiceDepositChanged = false;
      let profileChanged = false;

      if (fullName !== null) {
        const nextFullName =
          fullName || sanitizeAssistantStoredName(leadDoc.fullName || "") || METALWORKS_ASSISTANT_PLACEHOLDER_NAME;

        if (leadDoc.fullName !== nextFullName) {
          leadDoc.fullName = nextFullName;
          profileChanged = true;
        }
      }

      if (phoneDisplayRaw !== null) {
        const nextPhoneDisplay = phoneDisplayRaw || "";

        if (leadDoc.phone !== phone || leadDoc.phoneDisplay !== nextPhoneDisplay) {
          leadDoc.phone = phone || "";
          leadDoc.phoneDisplay = nextPhoneDisplay;
          profileChanged = true;
        }
      }

      if (email !== null && leadDoc.email !== email) {
        leadDoc.email = email;
        profileChanged = true;
      }

      if (projectType !== null && leadDoc.projectType !== projectType) {
        leadDoc.projectType = projectType;
        profileChanged = true;
      }

      if (location !== null && leadDoc.location !== location) {
        leadDoc.location = location;
        profileChanged = true;
      }

      if (sourceGroupRaw && !sourceGroup) {
        return respondError(res, 400, "Fuente invalida.");
      }

      if (sourceGroup) {
        const currentLeadSnapshot = leadDoc.toObject ? leadDoc.toObject() : leadDoc;
        const currentSourceGroup = getLeadSourceGroup(currentLeadSnapshot);

        if (currentSourceGroup !== sourceGroup) {
          const sourceFields = getSourceGroupOverrideFields(sourceGroup, currentLeadSnapshot);

          if (sourceFields) {
            leadDoc.sourceType = sourceFields.sourceType;
            leadDoc.sourceExternalSystem = sourceFields.sourceExternalSystem;
            leadDoc.tracking = sourceFields.tracking;
            changes.push(
              `Fuente: ${labelLeadSourceGroup(currentSourceGroup)} -> ${labelLeadSourceGroup(sourceGroup)}`,
            );
            profileChanged = true;
          }
        }
      }

      if (details !== null && leadDoc.details !== details) {
        leadDoc.details = details;
        profileChanged = true;
      }

      if (bestContactDay !== null && leadDoc.bestContactDay !== bestContactDay) {
        leadDoc.bestContactDay = bestContactDay;
        profileChanged = true;
      }

      if (bestContactTime !== null && leadDoc.bestContactTime !== bestContactTime) {
        leadDoc.bestContactTime = bestContactTime;
        profileChanged = true;
      }

      if (nextStatus && leadDoc.status !== nextStatus) {
        changes.push(`Estado: ${labelStatus(leadDoc.status)} -> ${labelStatus(nextStatus)}`);
        leadDoc.status = nextStatus;

        if (nextStatus === "won") {
          leadDoc.soldAt = new Date();
        }
      }

      if (nextAction !== null && leadDoc.nextAction !== nextAction) {
        changes.push(`Proxima accion: ${nextAction || "Sin accion"}`);
        leadDoc.nextAction = nextAction;
      }

      if (nextActionAt !== undefined && String(leadDoc.nextActionAt || "") !== String(nextActionAt || "")) {
        changes.push(
          `Seguimiento: ${
            nextActionAt instanceof Date && !Number.isNaN(nextActionAt.getTime())
              ? formatDateTimeLabel(nextActionAt, METALWORKS_CALLBACK_TIME_ZONE)
              : "Sin fecha"
          }`,
        );
        leadDoc.nextActionAt =
          nextActionAt instanceof Date && !Number.isNaN(nextActionAt.getTime())
            ? nextActionAt
            : null;
      }

      if (appointmentType !== null) {
        const currentAppointmentType = normalizeAppointmentType(leadDoc.appointmentType || "");

        if (appointmentType && currentAppointmentType !== appointmentType) {
          leadDoc.appointmentType = appointmentType;
          changes.push(`Tipo de cita: ${labelAppointmentType(appointmentType) || "Sin tipo"}`);
        } else if (!appointmentType && !leadDoc.nextActionAt && currentAppointmentType) {
          leadDoc.appointmentType = "";
          changes.push("Tipo de cita: Sin tipo");
        }
      }

      if (appointmentStatus !== null) {
        const currentAppointmentStatus = normalizeAppointmentStatus(leadDoc.appointmentStatus || "");

        if (appointmentStatus && currentAppointmentStatus !== appointmentStatus) {
          leadDoc.appointmentStatus = appointmentStatus;
          changes.push(
            `Estado de cita: ${labelAppointmentStatus(appointmentStatus) || "Sin estado"}`,
          );
        } else if (!appointmentStatus && !leadDoc.nextActionAt && currentAppointmentStatus) {
          leadDoc.appointmentStatus = "";
          changes.push("Estado de cita: Sin estado");
        }
      }

      if (appointmentDurationMinutes !== null) {
        const currentAppointmentDuration = normalizeAppointmentDurationMinutes(
          leadDoc.appointmentDurationMinutes || 0,
        );

        if (appointmentDurationMinutes && currentAppointmentDuration !== appointmentDurationMinutes) {
          leadDoc.appointmentDurationMinutes = appointmentDurationMinutes;
          changes.push(`Duracion de cita: ${appointmentDurationMinutes} min`);
        } else if (!appointmentDurationMinutes && !leadDoc.nextActionAt && currentAppointmentDuration) {
          leadDoc.appointmentDurationMinutes = 0;
          changes.push("Duracion de cita: Sin duracion");
        }
      }

      if (
        appointmentAssignedTo !== null &&
        cleanText(leadDoc.appointmentAssignedTo || "", 80) !== appointmentAssignedTo
      ) {
        leadDoc.appointmentAssignedTo = appointmentAssignedTo;
        changes.push(`Asignado a: ${appointmentAssignedTo || "Sin asignar"}`);
      }

      if (leadDoc.nextActionAt) {
        const inferredAppointmentType =
          normalizeAppointmentType(leadDoc.appointmentType || "") || inferLeadAppointmentType(leadDoc);

        if (
          inferredAppointmentType &&
          normalizeAppointmentType(leadDoc.appointmentType || "") !== inferredAppointmentType
        ) {
          leadDoc.appointmentType = inferredAppointmentType;
        }

        const inferredAppointmentStatus =
          normalizeAppointmentStatus(leadDoc.appointmentStatus || "") ||
          inferLeadAppointmentStatus(leadDoc);

        if (
          inferredAppointmentStatus &&
          normalizeAppointmentStatus(leadDoc.appointmentStatus || "") !== inferredAppointmentStatus
        ) {
          leadDoc.appointmentStatus = inferredAppointmentStatus;
        }

        const resolvedDurationMinutes =
          normalizeAppointmentDurationMinutes(leadDoc.appointmentDurationMinutes || 0) ||
          inferAppointmentDurationMinutes(leadDoc.appointmentType || "");

        if (
          resolvedDurationMinutes &&
          normalizeAppointmentDurationMinutes(leadDoc.appointmentDurationMinutes || 0) !==
            resolvedDurationMinutes
        ) {
          leadDoc.appointmentDurationMinutes = resolvedDurationMinutes;
        }
      }

      if (
        !nextActionReminderOffsetsProvided &&
        nextActionAt !== undefined &&
        leadDoc.nextActionAt &&
        normalizeStatus(leadDoc.status || "new") === "booked"
      ) {
        const currentReminderOffsets = normalizeLeadReminderOffsets(
          leadDoc.nextActionReminderOffsets || [],
        );
        const autoReminderOffsets = resolveBookedReminderOffsets(
          currentReminderOffsets,
          leadDoc.nextActionAt,
          new Date(),
        );

        if (
          JSON.stringify(currentReminderOffsets) !== JSON.stringify(autoReminderOffsets) &&
          autoReminderOffsets.length
        ) {
          leadDoc.nextActionReminderOffsets = autoReminderOffsets;
          changes.push(
            `Reminders: ${autoReminderOffsets
              .map((value) => formatLeadReminderOffsetLabel(value))
              .filter(Boolean)
              .join(", ")}`,
          );
        }
      }

      if (nextActionReminderOffsets !== null) {
        const currentReminderOffsets = normalizeLeadReminderOffsets(
          leadDoc.nextActionReminderOffsets || [],
        );

        if (
          JSON.stringify(currentReminderOffsets) !== JSON.stringify(nextActionReminderOffsets)
        ) {
          changes.push(
            nextActionReminderOffsets.length
              ? `Reminders: ${nextActionReminderOffsets
                  .map((value) => formatLeadReminderOffsetLabel(value))
                  .filter(Boolean)
                  .join(", ")}`
              : "Reminders: Off",
          );
        }

        leadDoc.nextActionReminderOffsets = nextActionReminderOffsets;
      }

      if (privateNotes !== null || textThreadImport) {
        const nextPrivateNotesBase =
          privateNotes !== null
            ? privateNotes
            : cleanMultilineText(leadDoc.privateNotes || "", 12000);
        const nextPrivateNotes = textThreadImport
          ? mergeLeadTextImportIntoPrivateNotes(nextPrivateNotesBase, textThreadImport, {
              sourceLabel: textThreadImportSource || "Text thread",
            })
          : nextPrivateNotesBase;

        if (leadDoc.privateNotes !== nextPrivateNotes) {
          leadDoc.privateNotes = nextPrivateNotes;
          changes.push(
            textThreadImport ? "Text thread guardado en notas privadas" : "Notas privadas actualizadas",
          );
        }
      }

      if (estimateTitle !== null) {
        if (leadDoc.estimateTitle !== estimateTitle) {
          estimateChanged = true;
        }
        leadDoc.estimateTitle = estimateTitle;
      }

      if (estimateScope !== null) {
        if (leadDoc.estimateScope !== estimateScope) {
          estimateChanged = true;
        }
        leadDoc.estimateScope = estimateScope;
      }

      if (estimateMaterialsCost !== null) {
        if (normalizeMoney(leadDoc.estimateMaterialsCost || 0) !== estimateMaterialsCost) {
          estimateChanged = true;
          estimateMoneyChanged = true;
        }
        leadDoc.estimateMaterialsCost = estimateMaterialsCost;
      }

      if (estimateLaborCost !== null) {
        if (normalizeMoney(leadDoc.estimateLaborCost || 0) !== estimateLaborCost) {
          estimateChanged = true;
          estimateMoneyChanged = true;
        }
        leadDoc.estimateLaborCost = estimateLaborCost;
      }

      if (estimateCoatingCost !== null) {
        if (normalizeMoney(leadDoc.estimateCoatingCost || 0) !== estimateCoatingCost) {
          estimateChanged = true;
          estimateMoneyChanged = true;
        }
        leadDoc.estimateCoatingCost = estimateCoatingCost;
      }

      if (estimateMiscCost !== null) {
        if (normalizeMoney(leadDoc.estimateMiscCost || 0) !== estimateMiscCost) {
          estimateChanged = true;
          estimateMoneyChanged = true;
        }
        leadDoc.estimateMiscCost = estimateMiscCost;
      }

      if (estimateDiscount !== null) {
        if (normalizeMoney(leadDoc.estimateDiscount || 0) !== estimateDiscount) {
          estimateChanged = true;
          estimateMoneyChanged = true;
        }
        leadDoc.estimateDiscount = estimateDiscount;
      }

      if (estimateValidUntilRaw !== null) {
        if (String(leadDoc.estimateValidUntil || "") !== String(estimateValidUntil || "")) {
          estimateChanged = true;
        }
        leadDoc.estimateValidUntil = estimateValidUntil;
      }

      if (estimateNotes !== null) {
        if (leadDoc.estimateNotes !== estimateNotes) {
          estimateChanged = true;
        }
        leadDoc.estimateNotes = estimateNotes;
      }

      if (clientDocumentType !== null) {
        if (normalizeClientDocumentType(leadDoc.clientDocumentType || "") !== clientDocumentType) {
          clientDocumentChanged = true;
        }
        leadDoc.clientDocumentType = clientDocumentType;
      }

      if (clientDocumentDescription !== null) {
        if (leadDoc.clientDocumentDescription !== clientDocumentDescription) {
          clientDocumentChanged = true;
        }
        leadDoc.clientDocumentDescription = clientDocumentDescription;
      }

      if (clientDocumentWorkDateRaw !== null) {
        if (String(leadDoc.clientDocumentWorkDate || "") !== String(clientDocumentWorkDate || "")) {
          clientDocumentChanged = true;
        }
        leadDoc.clientDocumentWorkDate = clientDocumentWorkDate;
      }

      if (clientDocumentWarranty !== null) {
        if (leadDoc.clientDocumentWarranty !== clientDocumentWarranty) {
          clientDocumentChanged = true;
        }
        leadDoc.clientDocumentWarranty = clientDocumentWarranty;
      }

      if (estimateMoneyChanged || estimateAmount !== null) {
        const nextEstimateAmount = estimateMoneyChanged
          ? normalizeMoney(
              (estimateMaterialsCost !== null ? estimateMaterialsCost : leadDoc.estimateMaterialsCost || 0) +
                (estimateLaborCost !== null ? estimateLaborCost : leadDoc.estimateLaborCost || 0) +
                (estimateCoatingCost !== null ? estimateCoatingCost : leadDoc.estimateCoatingCost || 0) +
                (estimateMiscCost !== null ? estimateMiscCost : leadDoc.estimateMiscCost || 0) -
                (estimateDiscount !== null ? estimateDiscount : leadDoc.estimateDiscount || 0),
            )
          : normalizeMoney(estimateAmount || 0);

        if (normalizeMoney(leadDoc.estimateAmount || 0) !== nextEstimateAmount) {
          estimateChanged = true;
        }

        leadDoc.estimateAmount = nextEstimateAmount;
      }

      const nextInvoiceDepositAmount =
        invoiceDepositAmount !== null
          ? invoiceDepositAmount
          : normalizeMoney(leadDoc.invoiceDepositAmount || 0);

      if (nextInvoiceDepositAmount > 0 && normalizeMoney(leadDoc.estimateAmount || 0) <= 0) {
        return respondError(res, 400, "Add the total before recording the amount collected.");
      }

      if (nextInvoiceDepositAmount > normalizeMoney(leadDoc.estimateAmount || 0)) {
        return respondError(res, 400, "Amount collected can't be higher than the total.");
      }

      if (Math.round(nextInvoiceDepositAmount * 100) < (leadDoc.stripeCollectedCents || 0)) {
        return respondError(res, 409, "El cobrado no puede ser inferior a los pagos recibidos por Stripe. Actualiza la ficha.");
      }
      const changingCollection = invoiceDepositAmount !== null && normalizeMoney(leadDoc.invoiceDepositAmount || 0) !== invoiceDepositAmount;
      if (changingCollection || estimateChanged) {
        if (await hasActiveCardRequest(leadId)) {
          return respondError(res, 409, "Hay una solicitud de tarjeta activa. Cancélala o espera la confirmación antes de cambiar los importes.");
        }
        // Guard against a card settlement racing a manual edit.
        leadDoc.$where = { ...leadDoc.$where, stripeCollectedCents: leadDoc.stripeCollectedCents || { $in: [null, 0] } };
      }
      if (invoiceDepositAmount !== null) {
        if (normalizeMoney(leadDoc.invoiceDepositAmount || 0) !== invoiceDepositAmount) {
          clientDocumentChanged = true;
          invoiceDepositChanged = true;
        }

        leadDoc.invoiceDepositAmount = invoiceDepositAmount;
      }

      if (estimateChanged) {
        changes.push(`Estimate: ${formatMoneyLabel(leadDoc.estimateAmount || 0)}`);
      }

      if (invoiceDepositChanged) {
        changes.push(`Amount collected: ${formatMoneyLabel(leadDoc.invoiceDepositAmount || 0)}`);
      }

      if (clientDocumentChanged) {
        changes.push("Documento para cliente actualizado");
      }

      if (profileChanged) {
        changes.push("Perfil del cliente actualizado");
      }

      if (nextActionAt !== undefined || nextActionReminderOffsets !== null) {
        leadDoc.nextActionReminderSentKeys = pruneLeadReminderSentKeys(
          leadDoc.nextActionReminderSentKeys || [],
          leadDoc.nextActionAt,
          leadDoc.nextActionReminderOffsets || [],
        );
      }

      if (changes.length || note) {
        leadDoc.lastContactAt = new Date();
      }

      if (normalizeStatus(leadDoc.status || "new") === "won" && !leadDoc.soldAt) {
        leadDoc.soldAt = leadDoc.estimateSentAt || leadDoc.updatedAt || leadDoc.clientDocumentWorkDate || new Date();
      }

      leadDoc.updatedAt = new Date();
      await leadDoc.save();

      await syncAndSaveLeadGoogleCalendarEvent(leadDoc);

      if (changes.length) {
        await appendActivity({
          leadId: leadDoc._id,
          activityType: "lead_updated",
          title: "Lead actualizado",
          body: changes.join(". "),
          meta: {
            adminEmail: auth.email,
          },
          req,
        });
      }

      if (note) {
        await appendActivity({
          leadId: leadDoc._id,
          activityType: "note_added",
          title: "Nota privada",
          body: note,
          meta: {
            adminEmail: auth.email,
          },
          req,
        });
      }

      if (textThreadImport) {
        await appendActivity({
          leadId: leadDoc._id,
          activityType: "text_thread_imported",
          title: "Text thread imported",
          body: cleanText(
            `${textThreadImportSource || "Text thread"} saved to private notes.`,
            280,
          ),
          meta: {
            adminEmail: auth.email,
            source: textThreadImportSource || "Text thread",
            charCount: textThreadImport.length,
          },
          req,
        });
      }

      const [updatedLead, activityDocs] = await Promise.all([
        MetalworksLead.findById(leadId).lean(),
        MetalworksLeadActivity.find({ leadId })
          .sort({ createdAt: -1 })
          .limit(80)
          .lean(),
      ]);
      const assets = await listLeadAssets(leadId);

      res.json({
        lead: cleanLead(updatedLead, { includeConversation: true }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error updating Metal Works lead:", error.message);
      respondError(res, 500, "No pude guardar ese lead.");
    }
  };
  app.patch("/api/metalworks-crm/leads/:leadId", handleLeadPatch);

  app.delete("/api/metalworks-crm/leads/:leadId", async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    try {
      const leadDoc = await MetalworksLead.findById(leadId).select("fullName");

      if (!leadDoc) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      const now = new Date();
      const storedVideos = mediaStore
        ? await MetalworksLeadAsset.find({ leadId: leadDoc._id, storage: "r2" }).select("r2Key").lean()
        : [];

      await Promise.all([
        MetalworksLeadActivity.deleteMany({ leadId: leadDoc._id }),
        MetalworksLeadAsset.deleteMany({ leadId: leadDoc._id }),
        MetalworksPublicChatWebPushDevice.updateMany(
          { leadId: leadDoc._id },
          {
            $set: {
              leadId: null,
              updatedAt: now,
            },
          },
        ),
        MetalworksLead.deleteOne({ _id: leadDoc._id }),
      ]);

      if (mediaStore) {
        await Promise.all(
          storedVideos
            .filter((item) => item?.r2Key)
            .map((item) =>
              mediaStore.remove(item.r2Key).catch((error) => {
                console.error("Could not delete a Metal Works video from R2:", error.message);
              }),
            ),
        );
      }

      res.json({
        ok: true,
        deletedLeadId: leadId,
        deletedLeadName: cleanText(leadDoc.fullName || "", 120),
        deletedBy: auth.email,
      });
    } catch (error) {
      console.error("Error deleting Metal Works lead:", error.message);
      respondError(res, 500, "No pude borrar ese lead.");
    }
  });

  app.post("/api/metalworks-crm/leads/:leadId/assets", async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    const filePayloads = Array.isArray(req.body?.files) ? req.body.files : [];

    if (!filePayloads.length) {
      return respondError(res, 400, "Add at least one image.");
    }

    if (filePayloads.length > METALWORKS_LEAD_ASSET_MAX_FILES) {
      return respondError(
        res,
        400,
        `Upload up to ${METALWORKS_LEAD_ASSET_MAX_FILES} images at a time.`,
      );
    }

    try {
      const leadDoc = await MetalworksLead.findById(leadId);

      if (!leadDoc) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      const parsedFiles = filePayloads.map((item) => parseAssistantLeadAssetUpload(item));
      const totalBytes = parsedFiles.reduce((sum, item) => sum + (item.sizeBytes || 0), 0);

      if (totalBytes > METALWORKS_LEAD_ASSET_MAX_TOTAL_BYTES) {
        return respondError(res, 400, "Total image upload is too large.");
      }

      const now = new Date();
      const existingAssets = await MetalworksLeadAsset.find({ leadId: leadDoc._id })
        .select("fileName sizeBytes")
        .lean();
      const existingKeys = new Set(
        existingAssets.map(
          (item) =>
            `${sanitizeLeadAssetFileName(item?.fileName || "")}:${Number(item?.sizeBytes || 0)}`,
        ),
      );
      const newFiles = parsedFiles.filter((item) => {
        const key = `${sanitizeLeadAssetFileName(item.fileName || "")}:${Number(
          item.sizeBytes || 0,
        )}`;

        if (existingKeys.has(key)) {
          return false;
        }

        existingKeys.add(key);
        return true;
      });
      const assetDocs = await Promise.all(
        newFiles.map((item) =>
          MetalworksLeadAsset.create({
            leadId: leadDoc._id,
            sourceType: "crm_manual_photo",
            fileName: item.fileName,
            mimeType: item.mimeType,
            sizeBytes: item.sizeBytes,
            fileData: item.fileData,
            uploadedAt: now,
            updatedAt: now,
            createdAt: now,
          }),
        ),
      );

      if (assetDocs.length) {
        leadDoc.photoFileNames = mergeAssistantUniqueValues(
          leadDoc.photoFileNames || [],
          newFiles.map((item) => item.fileName),
        );
        leadDoc.updatedAt = now;
        await leadDoc.save();

        await appendActivity({
          leadId: leadDoc._id,
          activityType: "crm_photo_uploaded",
          title: "Fotos agregadas manualmente",
          body: `Se agregaron ${assetDocs.length} foto${assetDocs.length === 1 ? "" : "s"} desde el CRM.`,
          meta: {
            adminEmail: auth.email,
            fileNames: newFiles.map((item) => item.fileName),
          },
          req,
        });
      }

      const [updatedLead, activityDocs, assets] = await Promise.all([
        MetalworksLead.findById(leadId).lean(),
        MetalworksLeadActivity.find({ leadId })
          .sort({ createdAt: -1 })
          .limit(80)
          .lean(),
        listLeadAssets(leadId),
      ]);

      res.json({
        ok: true,
        uploadedCount: assetDocs.length,
        lead: cleanLead(updatedLead, { includeConversation: true }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error saving manual Metal Works photos:", error.message);
      respondError(res, 500, error?.message || "No pude guardar esas fotos.");
    }
  });

  const replyInChat = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    const message = cleanText(req.body?.message || "", 500);

    if (!message) {
      return respondError(res, 400, "El mensaje es requerido.");
    }

    try {
      const leadDoc = await MetalworksLead.findById(leadId);

      if (!leadDoc) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      if (req.approvedLeadEdit) {
        if ((leadDoc.updatedAt?.toISOString() || "") !== req.approvedLeadEdit.revision) return respondError(res, 409, "Revisa el chat actualizado.");
        leadDoc.$where = { updatedAt: leadDoc.updatedAt || null };
      }
      if (!isWebsiteLiveChatLead(leadDoc)) {
        return respondError(res, 400, "Este lead no usa el chat web conectado.");
      }

      const now = new Date();
      const currentStatus = normalizeStatus(leadDoc.status || "new");

      leadDoc.conversationHistory = mergeConversationHistory(leadDoc.conversationHistory || [], [
        {
          role: "assistant",
          content: message,
          createdAt: now,
        },
      ]);
      leadDoc.lastAssistantMessage = message;
      leadDoc.lastContactAt = now;
      leadDoc.updatedAt = now;

      if (currentStatus === "new") {
        leadDoc.status = "contacted";
      }

      await leadDoc.save();

      await appendActivity({
        leadId: leadDoc._id,
        activityType: "website_live_chat_reply",
        title: "Respuesta del CRM",
        body: message,
        meta: {
          adminEmail: auth.email,
          sourceType: leadDoc.sourceType || METALWORKS_WEBSITE_CHAT_SOURCE_TYPE,
        },
        req,
      });

      try {
        await sendWebsiteLiveChatReplyPushAlert({
          lead: leadDoc.toObject ? leadDoc.toObject() : leadDoc,
          message,
        });
      } catch (error) {
        console.error("Error sending website live chat reply push:", error.message);
      }

      const [activityDocs, assets] = await Promise.all([
        MetalworksLeadActivity.find({ leadId: leadDoc._id })
          .sort({ createdAt: -1 })
          .limit(80)
          .lean(),
        listLeadAssets(leadDoc._id),
      ]);

      res.json({
        ok: true,
        lead: cleanLead(leadDoc.toObject ? leadDoc.toObject() : leadDoc, {
          includeConversation: true,
        }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error replying to Metal Works website chat:", error.message);
      respondError(res, 500, "No pude mandar la respuesta al chat web.");
    }
  };
  app.post("/api/metalworks-crm/leads/:leadId/live-chat-reply", replyInChat);

  async function target(leadId) {
    if (!mongoose.Types.ObjectId.isValid(leadId)) actions.reject(400, "Ficha inválida.");
    const doc = await MetalworksLead.findById(leadId).lean();
    if (!doc || doc.campaignDetachedAt) actions.reject(404, "No encontré la ficha.");
    return doc;
  }
  actions?.post("/leads/:leadId/live-chat-reply", async ({ leadId }, { message }) => {
    const doc = await target(leadId);
    if (!isWebsiteLiveChatLead(doc)) actions.reject(409, "Esta ficha no usa el chat web.");
    if (typeof message !== "string" || !message.trim() || message.length > 500) actions.reject(400, "Usa de 1 a 500 caracteres.");
    return { action: "Responder en el chat web del cliente", customer: doc.fullName, leadId,
      revision: doc.updatedAt?.toISOString() || "", message: cleanText(message, 500) };
  }, (req, res, auth, preview) => {
    req.approvedLeadEdit = preview;
    req.body = { message: preview.message };
    return replyInChat(req, res);
  });
  actions?.post("/leads/:leadId/record", async ({ leadId }, input) => {
    const doc = await target(leadId);
    const allowed = { sourceGroup: 40, privateNotes: 12000, textThreadImport: 8000, textThreadImportSource: 60 };
    if (!Object.keys(input).length || Object.entries(input).some(([k,v]) =>
      !Object.hasOwn(allowed, k) || typeof v !== "string" || v.length > allowed[k] || !v.trim()) ||
      (input.textThreadImportSource && !input.textThreadImport) || (input.privateNotes && input.textThreadImport))
      actions.reject(400, "Indica fuente, notas privadas o importación. No combines reemplazo e importación de notas.");
    if (input.sourceGroup && !normalizeLeadSourceGroup(input.sourceGroup)) actions.reject(400, "Fuente inválida.");
    if (input.textThreadImport && (doc.privateNotes || "").length + input.textThreadImport.length + 160 > 12000)
      actions.reject(409, "El historial no cabe sin recortar las notas actuales.");
    return { action: "Actualizar la ficha interna", customer: doc.fullName, leadId, revision: doc.updatedAt?.toISOString() || "",
      ...(input.sourceGroup && { previousSource: getLeadSourceGroup(doc) }),
      ...(input.privateNotes && { replacesNotes: doc.privateNotes || "" }), changes: input };
  }, (req, res, auth, preview) => {
    req.approvedLeadEdit = preview;
    return handleLeadPatch(req, res);
  });

  const handleAssetContent = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const assetId = String(req.params?.assetId || "").trim();

    if (!assetId || !mongoose.Types.ObjectId.isValid(assetId)) {
      return respondError(res, 400, "Asset invalido.");
    }

    try {
      const assetDoc = await MetalworksLeadAsset.findById(assetId).select(
        "mimeType fileName fileData storage r2Key",
      );

      // Videos live in R2: hand out a short link so the player can request its own ranges.
      if (assetDoc?.storage === "r2" && assetDoc.r2Key) {
        if (!mediaStore) {
          return respondError(res, 503, "El almacen de videos no esta configurado.");
        }

        const url = await mediaStore.signedUrl(assetDoc.r2Key, {
          fileName: assetDoc.fileName || "",
          contentType: assetDoc.mimeType || "",
        });
        res.setHeader("Cache-Control", "no-store");
        return res.redirect(302, url);
      }

      if (!assetDoc?.fileData) {
        return respondError(res, 404, "No encontré ese archivo.");
      }

      res.setHeader(
        "Content-Type",
        classifyMediaType(assetDoc.mimeType)?.mimeType || normalizeLeadAssetMimeType(assetDoc.mimeType || "") || "application/octet-stream",
      );
      res.setHeader(
        "Content-Disposition",
        `inline; filename="${sanitizeLeadAssetFileName(assetDoc.fileName || "project-photo.jpg")}"`,
      );
      if (getMediaKind(assetDoc.mimeType) === "audio") {
        res.setHeader("Cache-Control", "private, no-store");
        res.setHeader("Accept-Ranges", "bytes");
        const data = assetDoc.fileData;
        const ranges = req.headers?.range ? req.range(data.length) : null;
        if (ranges && ranges.type === "bytes" && ranges.length === 1) {
          const { start, end } = ranges[0];
          res.setHeader("Content-Range", `bytes ${start}-${end}/${data.length}`);
          return res.status(206).send(data.subarray(start, end + 1));
        }
        if (ranges === -1) {
          res.setHeader("Content-Range", `bytes */${data.length}`);
          return res.status(416).end();
        }
      } else {
        res.setHeader("Cache-Control", "private, max-age=3600");
      }
      return res.send(assetDoc.fileData);
    } catch (error) {
      console.error("Error loading Metal Works asset:", error.message);
      respondError(res, 500, "No pude cargar esa foto.");
    }
  };
  app.get("/api/metalworks-crm/assets/:assetId/content", handleAssetContent);

  app.post("/api/metalworks-crm/leads/:leadId/prepare-document", async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    const leadId = String(req.params?.leadId || "").trim();
    if (!mongoose.Types.ObjectId.isValid(leadId)) return respondError(res, 400, "Lead inválido.");
    const transcript = cleanMultilineText(req.body?.transcript || "", 4000);
    const visitAudioId = req.body?.visitAudioId;
    if (!transcript && !visitAudioId) return respondError(res, 400, "Escribe o dicta los datos del documento.");
    if (visitAudioId && !mongoose.Types.ObjectId.isValid(visitAudioId)) return respondError(res, 400, "Audio inválido.");
    const apiKey = String(process.env.OPENAI_API_KEY || "").trim();
    if (!apiKey) return respondError(res, 503, "La IA del CRM no está disponible en este momento.");
    try {
      let visitTranscript = "";
      let truncated = false;
      if (visitAudioId) {
        const audio = await MetalworksLeadAsset.findOne({ _id: visitAudioId, leadId, transcriptStatus: "ready" })
          .select("mimeType visitTranscriptTruncated +visitTranscript").lean();
        if (!audio?.visitTranscript || getMediaKind(audio.mimeType) !== "audio") {
          return respondError(res, 404, "La transcripción aún no está disponible en esta ficha.");
        }
        visitTranscript = audio.visitTranscript;
        truncated = Boolean(audio.visitTranscriptTruncated);
      }
      const result = await prepareChicagoDocument({
        transcript, visitTranscript, current: req.body?.current, request: requestMetalworksResponse, apiKey,
      });
      if (truncated || visitTranscript.length > 48000) {
        result.issues.push("Se usó una transcripción parcial. Escucha el audio de la visita para revisar lo que falta.");
        result.ready = false;
      }
      return res.json(result);
    } catch {
      return respondError(res, 503, "No pude preparar el documento con IA. Inténtalo de nuevo.");
    }
  });

  const handleSendDocument = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const leadId = String(req.params?.leadId || "").trim();

    if (!leadId || !mongoose.Types.ObjectId.isValid(leadId)) {
      return respondError(res, 400, "Lead invalido.");
    }

    try {
      const leadDoc = await MetalworksLead.findById(leadId);

      if (!leadDoc) {
        return respondError(res, 404, "No encontre ese lead.");
      }

      const clientDocument = buildMetalworksClientDocumentSnapshot(leadDoc);
      const validation = validateChicagoDocument(leadDoc);
      if (!validation.ready) {
        return res.status(400).json({
          error: [
            validation.missing.length && "Falta: " + validation.missing.join(", ") + ".",
            ...validation.issues,
          ].filter(Boolean).join(" "),
          ...validation,
        });
      }

      const expected = req.body?.expected;
      if (expected && (
        expected.email !== clientDocument.email || expected.documentType !== clientDocument.documentType ||
        ("phone" in expected && expected.phone !== clientDocument.phone) ||
        Number(expected.totalAmount) !== clientDocument.totalAmount ||
        expected.updatedAt !== leadDoc.updatedAt?.toISOString()
      )) {
        return respondError(res, 409, "El documento cambió. Revísalo y vuelve a confirmar el envío.");
      }

      const sent = await sendMetalworksClientDocument(leadDoc, clientDocument, {
        actor: auth.email,
        agent: req.metalworksApiKey?.label || auth.apiKeyLabel || "",
      });
      const emailTo = normalizeEmail(leadDoc.email || "");
      const phoneTo = formatDocumentPhone(sent.phone || clientDocument.phone);
      const delivered = Boolean(sent.email.delivered || sent.text.delivered);
      const newChannels = [
        sent.email.delivered && !sent.email.alreadySent && { key: "email", to: emailTo, en: `by email to ${emailTo}` },
        sent.text.delivered && !sent.text.alreadySent && { key: "text", to: phoneTo, en: `by text to ${phoneTo}` },
      ].filter(Boolean);
      let activityDocs = [];

      if (newChannels.length) {
        const sentAt = new Date();
        const statusBefore = normalizeStatus(leadDoc.status || "new");
        let statusLine = "";
        const documentLabel = clientDocument.documentLabel;

        leadDoc.estimateSentAt = sentAt;
        leadDoc.estimateSentTo = [
          sent.email.delivered && emailTo,
          sent.text.delivered && phoneTo,
        ].filter(Boolean).join(" · ");
        leadDoc.lastContactAt = sentAt;
        leadDoc.updatedAt = sentAt;

        if (["new", "contacted"].includes(statusBefore)) {
          leadDoc.status = "quoted";
          statusLine = " Status changed to Quoted.";
        }

        await leadDoc.save();

        await appendActivity({
          leadId: leadDoc._id,
          activityType: "estimate_sent",
          title: `${documentLabel} sent`,
          body: `${documentLabel} sent ${newChannels.map((item) => item.en).join(" and ")}.${statusLine}`.trim(),
          meta: {
            adminEmail: auth.email,
            sentTo: leadDoc.estimateSentTo,
            channels: newChannels.map((item) => item.key),
            documentType: clientDocument.documentType,
          },
          req,
        });
      }

      const updatedLead = await MetalworksLead.findById(leadId).lean();
      activityDocs = await MetalworksLeadActivity.find({ leadId })
        .sort({ createdAt: -1 })
        .limit(80)
        .lean();
      const assets = await listLeadAssets(leadId);

      res.json({
        ok: true,
        delivered,
        fallbackUsed: !delivered,
        channels: {
          email: { to: emailTo, attempted: sent.email.attempted, delivered: Boolean(sent.email.delivered), alreadySent: Boolean(sent.email.alreadySent) },
          text: { to: phoneTo, attempted: sent.text.attempted, delivered: Boolean(sent.text.delivered), alreadySent: Boolean(sent.text.alreadySent), reason: sent.text.delivered ? "" : sent.text.reason || "" },
        },
        message: documentSendMessage(sent, { emailTo, phoneTo }),
        lead: cleanLead(updatedLead, { includeConversation: true }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error sending Metal Works estimate:", error.message);
      respondError(res, 500, "No pude enviar ese documento.");
    }
  };
  app.post("/api/metalworks-crm/leads/:leadId/send-estimate", handleSendDocument);

  // Merges a duplicate lead into the lead that stays. Nothing is deleted: photos move to the
  // lead that stays, empty contact fields are filled in, both histories get a note, and the
  // duplicate is archived. Without confirm:true it only answers with what it would do.
  const MERGE_FILL_FIELDS = ["email", "phone", "phoneDisplay", "location", "addressLine", "zip", "city", "projectType"];

  const isMergedAway = async (leadDoc) =>
    normalizeStatus(leadDoc?.status || "") === "archived" &&
    Boolean(await MetalworksLeadActivity.exists({ leadId: leadDoc._id, activityType: "lead_merged_into" }));

  const handleLeadMerge = async (req, res) => {
    const auth = await requireAuth(req, res);

    if (!auth) {
      return;
    }

    const duplicateId = String(req.params?.leadId || "").trim();
    const keepId = String(req.body?.into || "").trim();
    const confirm = req.body?.confirm === true;

    if (!mongoose.Types.ObjectId.isValid(duplicateId) || !mongoose.Types.ObjectId.isValid(keepId)) {
      return respondError(res, 400, "Falta el ID del lead duplicado o del lead que se queda (into).");
    }

    if (duplicateId === keepId) {
      return respondError(res, 400, "Un lead no se puede unir consigo mismo.");
    }

    try {
      const [duplicate, keep] = await Promise.all([
        MetalworksLead.findById(duplicateId),
        MetalworksLead.findById(keepId),
      ]);

      if (!duplicate || !keep) {
        return respondError(res, 404, "No encontre uno de los dos leads.");
      }

      if (await isMergedAway(duplicate)) {
        return respondError(res, 409, "Ese lead ya se unio a otro.");
      }

      if (await isMergedAway(keep)) {
        return respondError(res, 409, "El lead que se queda ya se unio a otro. Usa ese otro.");
      }

      if (duplicate.googleCalendarEventId) {
        return respondError(res, 409, "El duplicado tiene una cita en Google Calendar. Muevela al lead que se queda antes de unirlos.");
      }

      const assetIds = (await MetalworksLeadAsset.find({ leadId: duplicate._id }).select("_id").lean()).map((doc) =>
        String(doc._id),
      );
      const filled = MERGE_FILL_FIELDS.filter(
        (field) => !cleanText(keep[field] || "", 200) && cleanText(duplicate[field] || "", 200),
      );
      const shortOf = (doc) => String(doc._id).slice(-6);
      const plan = {
        duplicate: { id: String(duplicate._id), shortId: shortOf(duplicate), fullName: duplicate.fullName || "", status: duplicate.status },
        keep: { id: String(keep._id), shortId: shortOf(keep), fullName: keep.fullName || "", status: keep.status },
        photosToMove: assetIds.length,
        fieldsToFill: filled,
      };

      if (!confirm) {
        return res.json({ ok: true, executed: false, plan, confirm: { into: plan.keep.id, confirm: true } });
      }

      const now = new Date();

      if (assetIds.length) {
        await MetalworksLeadAsset.updateMany({ leadId: duplicate._id }, { $set: { leadId: keep._id, updatedAt: now } });
      }

      filled.forEach((field) => {
        keep[field] = duplicate[field];
      });
      await inheritJobPhoto(MetalworksLead, keep, [duplicate]);
      keep.photoFileNames = mergeAssistantUniqueValues(keep.photoFileNames || [], duplicate.photoFileNames || []);
      keep.updatedAt = now;
      await keep.save();

      if (moveInternalCosts) await moveInternalCosts([duplicate._id], keep._id);

      const previousStatus = duplicate.status;
      duplicate.jobPhotoId = undefined;
      duplicate.jobPhotoThumbnail = undefined;
      duplicate.status = "archived";
      duplicate.updatedAt = now;
      await duplicate.save();

      const sourceLabel = labelLeadSourceGroup(getLeadSourceGroup(duplicate));
      const createdLabel = duplicate.createdAt ? new Date(duplicate.createdAt).toISOString().slice(0, 10) : "";
      const details = cleanMultilineText(duplicate.details || "", 1500);
      const note = cleanText(req.body?.note || "", 300);

      await appendActivity({
        leadId: keep._id,
        activityType: "lead_merged",
        title: "Duplicado unido",
        body: [
          `Se unio el lead ${plan.duplicate.shortId} (${plan.duplicate.fullName || "sin nombre"}, ${sourceLabel}, creado ${createdLabel}).`,
          assetIds.length ? `Fotos que pasaron a este lead: ${assetIds.length}.` : "",
          filled.length ? `Datos completados: ${filled.join(", ")}.` : "",
          note,
          details ? `Texto del duplicado:\n${details}` : "",
        ].filter(Boolean).join("\n"),
        meta: { adminEmail: auth.email, mergedLeadId: plan.duplicate.id, movedAssetIds: assetIds, filledFields: filled },
        req,
      });
      await appendActivity({
        leadId: duplicate._id,
        activityType: "lead_merged_into",
        title: "Unido a otro lead",
        body: [
          `Este lead se unio a ${plan.keep.shortId} (${plan.keep.fullName || "sin nombre"}) y quedo archivado. Estado anterior: ${labelStatus(previousStatus)}.`,
          assetIds.length ? `Sus ${assetIds.length} fotos ahora estan en ${plan.keep.shortId}.` : "",
          note,
        ].filter(Boolean).join("\n"),
        meta: { adminEmail: auth.email, mergedIntoLeadId: plan.keep.id, previousStatus, movedAssetIds: assetIds },
        req,
      });

      const [updatedKeep, activityDocs, assets] = await Promise.all([
        MetalworksLead.findById(keep._id).lean(),
        MetalworksLeadActivity.find({ leadId: keep._id }).sort({ createdAt: -1 }).limit(80).lean(),
        listLeadAssets(keep._id),
      ]);

      res.json({
        ok: true,
        executed: true,
        plan,
        lead: cleanLead(updatedKeep, { includeConversation: true }),
        assets,
        activity: activityDocs.map(cleanActivity).filter(Boolean),
      });
    } catch (error) {
      console.error("Error merging Metal Works leads:", error.message);
      respondError(res, 500, "No pude unir esos leads.");
    }
  };
  app.post("/api/metalworks-crm/leads/:leadId/merge", handleLeadMerge);

  return { handleLeadDetail, handleLeadPatch, handleAssetContent, handleSendDocument, handleLeadMerge, documentTextStatus };
}
