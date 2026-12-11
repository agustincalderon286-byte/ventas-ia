import express from 'express';
import { openToken, sealToken } from './coach-hycite-gmail.js';

export const COACH_SMS_WEBHOOK = '/webhooks/coach/sms';
const phone = /^\+[1-9]\d{6,14}$/;
const retention = 7 * 24 * 60 * 60 * 1000;
const replyWindow = 15 * 60 * 1000;
const leaseTime = 5 * 60 * 1000;
const carrierKeyword = /^(?:stop(?:all)?|unsubscribe|cancel|end|quit|revoke|optout|start|unstop|yes|help|info|alto|baja|ayuda)$/i;
const unavailable = 'No pude consultar la biblioteca de TEC en este momento. Inténtalo otra vez.';

function incomingMedia(body, config) {
  if (!/^[1-9]\d?$/.test(body.NumMedia ?? '')) return null;
  if (Number(body.NumMedia) !== 1) return { kind: 'multiple' };
  const prefix = 'https://api.twilio.com/2010-04-01/Accounts/' + config.accountSid + '/Messages/' + body.MessageSid + '/Media/';
  const mediaId = typeof body.MediaUrl0 === 'string' && body.MediaUrl0.startsWith(prefix) ? body.MediaUrl0.slice(prefix.length) : '';
  if (!/^ME[a-f0-9]{32}$/i.test(mediaId)) return { kind: 'unsupported' };
  const mime = typeof body.MediaContentType0 === 'string' ? body.MediaContentType0.toLowerCase().split(';')[0].trim() : '';
  const kind = mime.startsWith('image/') ? 'image' : mime.startsWith('audio/') ? 'audio' : 'unsupported';
  return { kind, message: body.MessageSid, id: mediaId };
}

export function coachSmsEnabled(env, coachLine) {
  return coachLine.ready && env.COACH_SMS_ENABLED === '1';
}

export function createCoachSmsJobs(mongoose, modelName = 'CoachSmsJob') {
  const job = new mongoose.Schema({
    _id: String, encrypted: String, at: Date, lease: Date, expiresAt: Date, phase: String,
    outboundSid: String
  });
  job.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  job.index({ phase: 1, at: 1 });
  return mongoose.models[modelName] || mongoose.model(modelName, job);
}

export function createCoachSmsInbox({
  config, enabled, jobs, validate, caller, handleLink, handleOptOut, answer, send, speak, acceptMedia = false,
  webhookPath = COACH_SMS_WEBHOOK, acceptWhatsApp = false, fallbackReply = unavailable,
  logPrefix = '[mi-coach-sms]', now = Date.now,
}) {
  const line = '+' + config.phone;
  const senderPhone = address => address.replace(/^whatsapp:/, '');
  let timer;
  let running = false;

  function register(app) {
    if (!enabled) return;
    app.post(webhookPath, express.urlencoded({ extended: false, limit: '32kb' }), async (req, res) => {
      const body = req.body || {};
      const prefix = acceptWhatsApp && body.To === 'whatsapp:' + line ? 'whatsapp:' : '';
      if (body.To !== prefix + line || body.AccountSid !== config.accountSid || !validate(req)) return res.sendStatus(403);
      const from = body.From;
      const sid = body.MessageSid;
      const sender = typeof from === 'string' && from.startsWith(prefix) ? from.slice(prefix.length) : '';
      const text = typeof body.Body === 'string' ? body.Body.trim().slice(0, prefix ? 1200 : 600) : '';
      const media = acceptMedia ? incomingMedia(body, config) : null;
      if (handleOptOut && !prefix && phone.test(sender) &&
          (body.OptOutType === 'STOP' || /^(?:stop(?:all)?|unsubscribe|cancel|end|quit|revoke|optout|alto|baja)$/i.test(text))) {
        try { await handleOptOut(sender.slice(1)); }
        catch { return res.sendStatus(503); }
      }
      if (phone.test(sender) && sender !== line && /^(?:SM|MM)[a-f\d]{32}$/i.test(sid || '') &&
          !body.OptOutType && (text || media) && !carrierKeyword.test(text)) {
        try {
          if (!prefix && /^VINCULAR\s+SMS(?:\s|$)/i.test(text)) {
            await handleLink?.(from, text, body.NumMedia);
            return res.type('text/xml').send('<Response/>');
          }
          const who = await caller(sender.slice(1));
          if (who) {
            const at = now();
            const event = { from, owner: String(who.user._id), grant: who.grant || '', text, ...(media && { media }) };
            await jobs.updateOne({ _id: sid }, {
              $setOnInsert: { encrypted: sealToken(JSON.stringify(event), config.key, sid), phase: 'queued',
                at: new Date(at), expiresAt: new Date(at + retention) }
            }, { upsert: true });
          }
        } catch (error) {
          if (error?.code !== 11000) return res.sendStatus(503);
        }
      }
      return res.type('text/xml').send('<Response/>');
    });
  }

  async function runOne() {
    const at = now();
    const job = await jobs.findOneAndUpdate({
      expiresAt: { $gt: new Date(at) },
      $or: [{ phase: 'queued' }, { phase: 'working', lease: { $lte: new Date(at) } }]
    }, { $set: { phase: 'working', lease: new Date(at + leaseTime) } }, { new: true, sort: { at: 1 } }).lean();
    if (!job) return;
    const claim = { _id: job._id, phase: 'working', lease: job.lease };
    const finish = phase => jobs.updateOne(claim, { $set: { phase }, $unset: { lease: 1, encrypted: 1 } });
    try {
      if (now() - job.at.getTime() >= replyWindow) return await finish('expired');
      const event = JSON.parse(openToken(job.encrypted, config.key, job._id));
      const stillLinked = async () => {
        const who = await caller(senderPhone(event.from).slice(1));
        return who && String(who.user._id) === event.owner && (who.grant || '') === (event.grant || '');
      };
      if (!await stillLinked()) return await finish('unlinked');
      const reply = await Promise.resolve().then(() => answer(event, job._id)).catch(() => null);
      let text = (typeof reply === 'object' ? reply?.text : reply) || fallbackReply;
      let mediaUrl = reply?.mediaUrl || null;
      if (event.media?.kind === 'audio' && !mediaUrl && speak) {
        mediaUrl = await Promise.resolve().then(() => speak(text)).catch(() => null);
        if (mediaUrl) {
          const links = text.match(/https:\/\/[^\s<>()]+/g) || [];
          text = ['Te respondo por audio.', ...links].join(' ');
        }
      }
      if (now() - job.at.getTime() >= replyWindow) return await finish('expired');
      if (!await stillLinked()) return await finish('unlinked');
      // Commit before calling Twilio. An ambiguous timeout must not send the same SMS twice.
      const reserved = await finish('sending');
      if (!reserved.modifiedCount) return;
      let outboundSid;
      try {
        outboundSid = await send(event.from, text, mediaUrl);
      } catch (error) {
        await jobs.updateOne({ _id: job._id, phase: 'sending' }, { $set: { phase: 'send-failed' } });
        console.warn(logPrefix, 'Reply not confirmed:', Number.isInteger(error?.status) ? error.status : 'connection');
        return;
      }
      await jobs.updateOne({ _id: job._id, phase: 'sending' }, { $set: { phase: 'accepted', outboundSid } });
    } catch {
      await finish('failed');
      console.warn(logPrefix, 'Could not finish message processing.');
    }
  }

  async function tick() {
    if (!enabled || running) return;
    running = true;
    try { await runOne(); }
    finally { running = false; }
  }

  return {
    register, tick,
    start() {
      if (!enabled || timer) return;
      timer = setInterval(() => tick().catch(() => console.warn(logPrefix, 'Queue temporarily unavailable.')), 1000);
      timer.unref();
    },
    stop() { clearInterval(timer); timer = undefined; },
    busy: () => running
  };
}
