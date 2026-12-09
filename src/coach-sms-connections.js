import { createHmac, randomBytes } from 'node:crypto';
import { coachSmsLinkPage } from './coach-connections-page.js';

export const COACH_SMS_CONNECTION_PATH = '/api/coach/conexiones/mi-coach-sms/';
const PHONE = /^\+[1-9]\d{6,14}$/;
const LINK_CODE = /^VINCULAR SMS ([0-9a-f]{16})$/i;
const CHALLENGE_LIFETIME = 10 * 60 * 1000;

export function createCoachSmsBindingModel(mongoose) {
  const { Schema } = mongoose;
  const binding = new Schema({
    _id: Schema.Types.ObjectId,
    contact: String,
    grant: String,
    challenge: String,
    expectedContact: String,
    expiresAt: Date,
    fallbackDisabled: Boolean
  });
  binding.index({ contact: 1 }, { unique: true, sparse: true });
  binding.index({ challenge: 1 }, { unique: true, sparse: true });
  return mongoose.models.CoachSmsBinding || mongoose.model('CoachSmsBinding', binding);
}

export function createCoachSmsConnections({ config, bindings, legacyCaller, getUser, eligible, allowLinking = true, now = Date.now }) {
  const line = '+' + config.phone;
  const digest = (type, value) => createHmac('sha256', config.key)
    .update('coach-sms:' + line + ':' + type + ':' + value).digest('hex');
  const contactOf = number => digest('phone', number);
  const challengeFields = { challenge: 1, expectedContact: 1, expiresAt: 1 };

  function canBind(user) {
    return Boolean(user?.email) && eligible(user);
  }

  async function state(owner) {
    const binding = await bindings.findById(owner).select('contact expiresAt fallbackDisabled').lean();
    if (!allowLinking && !binding?.contact) return null;
    return {
      line, linked: Boolean(binding?.contact), fallbackDisabled: Boolean(binding?.fallbackDisabled),
      pending: Boolean(binding?.expiresAt > new Date(now()))
    };
  }

  function register(app, own, back) {
    app.post(COACH_SMS_CONNECTION_PATH + 'link', own(async (req, res, actor) => {
      if (!allowLinking || !actor.direct || !await canBind(await getUser(actor.id))) return res.sendStatus(403);
      const number = typeof req.body.phone === 'string' ? req.body.phone.trim().replace(/[\s()-]/g, '') : '';
      if (!PHONE.test(number) || number === line) return back(res, 'smsInvalidPhone');
      const code = randomBytes(8).toString('hex').toUpperCase();
      try {
        await bindings.updateOne({ _id: actor.id, contact: { $exists: false } }, { $set: {
          challenge: digest('code', code), expectedContact: contactOf(number),
          expiresAt: new Date(now() + CHALLENGE_LIFETIME)
        } }, { upsert: true });
      } catch (error) {
        if (error.code === 11000) return back(res, 'smsAlreadyLinked');
        throw error;
      }
      res.set('Content-Security-Policy', "default-src 'none'; style-src 'self'; base-uri 'none'; frame-ancestors 'none'");
      return res.send(coachSmsLinkPage({ line, instruction: 'VINCULAR SMS ' + code }));
    }));

    app.post(COACH_SMS_CONNECTION_PATH + 'cancel', own(async (_req, res, actor) => {
      if (!actor.direct) return res.sendStatus(403);
      await bindings.updateOne({ _id: actor.id }, { $unset: challengeFields });
      return back(res, 'smsLinkCancelled');
    }));

    app.post(COACH_SMS_CONNECTION_PATH + 'unlink', own(async (_req, res, actor) => {
      if (!actor.direct) return res.sendStatus(403);
      await bindings.updateOne({ _id: actor.id }, {
        $set: { fallbackDisabled: true },
        $unset: { ...challengeFields, contact: 1, grant: 1 }
      }, { upsert: true });
      return back(res, 'smsUnlinked');
    }));
  }

  // Invoked only after validating the Twilio account, signature, recipient and sender.
  async function handleLink(number, text, mediaCount) {
    if (!allowLinking) return;
    const code = LINK_CODE.exec(text)?.[1];
    if (!code || (mediaCount != null && mediaCount !== '0')) return;
    const contact = contactOf(number);
    const filter = {
      challenge: digest('code', code.toUpperCase()), expectedContact: contact,
      expiresAt: { $gt: new Date(now()) }, contact: { $exists: false }
    };
    const pending = await bindings.findOne(filter).select('_id').lean();
    if (!pending || !await canBind(await getUser(pending._id))) return;
    const legacy = await legacyCaller(number.slice(1));
    if (legacy && String(legacy.user._id) !== String(pending._id)) return;
    try {
      await bindings.updateOne({ ...filter, _id: pending._id }, {
        $set: { contact, grant: randomBytes(16).toString('hex') },
        $unset: { ...challengeFields, fallbackDisabled: 1 }
      });
    } catch (error) {
      // A verified number can belong to a single seller, including simultaneous attempts.
      if (error.code !== 11000) throw error;
    }
  }

  async function caller(number) {
    const legacy = await legacyCaller(number);
    const binding = await bindings.findOne({ contact: contactOf('+' + number) }).lean();
    if (binding) {
      if (legacy && String(legacy.user._id) !== String(binding._id)) return null;
      const user = await getUser(binding._id);
      return await canBind(user) ? { user, grant: binding.grant } : null;
    }
    if (!legacy) return null;
    // A direct SMS connection takes precedence over that seller's old WhatsApp number.
    const current = await bindings.findById(legacy.user._id).select('contact fallbackDisabled').lean();
    return current?.contact || current?.fallbackDisabled ? null : legacy;
  }

  return { state, register, handleLink, caller };
}
