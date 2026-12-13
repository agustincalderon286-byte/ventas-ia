import { registerCoachPasswordRecovery } from "../coach-password-recovery.js";
import { METALWORKS_CRM_ORIGIN } from "./origin.js";

export const METALWORKS_RECOVERY_PATH = "/metalworks-crm/recuperar/";
const METALWORKS_LOGIN_URL = `${METALWORKS_CRM_ORIGIN}/metalworks-crm/login/`;

export function createMetalworksAdminCredentialModel(mongoose) {
  const schema = new mongoose.Schema({
    _id: String,
    email: { type: String, required: true, index: true },
    passwordHash: { type: String, required: true },
    passwordSalt: { type: String, required: true },
    credentialVersion: String,
    passwordResetDigest: { type: String, select: false, index: true, sparse: true },
    passwordResetExpiresAt: { type: Date, select: false },
    passwordResetRequestedAt: { type: Date, select: false },
    passwordResetSalt: { type: String, select: false },
    passwordResetEmail: { type: String, select: false },
    updatedAt: Date,
  }, { versionKey: false });

  return mongoose.models.MetalworksAdminCredential ||
    mongoose.model("MetalworksAdminCredential", schema);
}

export function registerMetalworksAdminRecovery(app, {
  credentials, sessions, findManagedAdmin, createPassword, clearCookies,
  onPasswordChanged, sendMail, jobs, deliverySecret,
}) {
  return registerCoachPasswordRecovery(app, {
    users: credentials,
    sessions: {
      deleteMany: ({ userId, $or }) => sessions.deleteMany({ adminEmail: userId, $or }),
    },
    createPassword,
    clearCookies,
    onPasswordChanged,
    sendMail: sendMail ? async (message) => {
      const result = await sendMail(message);
      if (message.idempotencyKey && result?.accepted) {
        console.info("Chicago CRM: proveedor aceptó el enlace de recuperación.");
      }
      return result;
    } : null,
    jobs,
    deliverySecret,
    apiPath: "/api/metalworks-crm/password",
    recoveryPath: METALWORKS_RECOVERY_PATH,
    publicOrigin: METALWORKS_CRM_ORIGIN,
    deliveryNamespace: "cmwf-recovery-v1",
    minimumPasswordLength: 12,
    canRecover: (email) => Boolean(findManagedAdmin(email)),
    async prepareAccount(email) {
      const admin = findManagedAdmin(email);
      try {
        await credentials.updateOne({ _id: email }, {
          $setOnInsert: { email, passwordSalt: admin.salt, passwordHash: admin.hash },
        }, { upsert: true });
      } catch (error) {
        if (error.code !== 11000) throw error;
      }
    },
    mailCopy: {
      request: (link) => ({
        subject: "Elige tu contraseña del CRM de Chicago Metal Works & Fencing",
        text: `Abre este enlace para elegir tu contraseña del CRM de Chicago Metal Works & Fencing.\n\n${link}\n\nEl enlace es de un solo uso y caduca en 30 minutos. Si no lo solicitaste, puedes ignorar este correo.`,
      }),
      changed: {
        subject: "Se cambió tu contraseña del CRM de Chicago Metal Works & Fencing",
        text: `Tu contraseña se actualizó y las sesiones anteriores se cerraron.\n\nEntra al CRM con tu nueva contraseña en ${METALWORKS_LOGIN_URL}\n\nSi no reconoces el cambio, contacta a Agustín.`,
      },
    },
  });
}
