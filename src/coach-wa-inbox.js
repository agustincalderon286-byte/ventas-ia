import { createHash, createHmac, randomBytes } from 'node:crypto';
import express from 'express';
import { isSupportedCountry, parsePhoneNumberFromString } from 'libphonenumber-js';
import { openToken, sealToken } from './coach-hycite-gmail.js';
import { localClock, validZone } from './coach-my-day-push.js';
import { APPOINTMENT_REFUSAL, callReply, FIXED_HELP, inboxReply } from './coach-wa-inbox-actions.js';
import { splitMessage } from './coach-wa-agent.js';
import { isProductQuestion } from './coach-wa-knowledge.js';
import { coachWaResource } from './coach-wa-resources.js';
import { contactAttachmentFormat } from './coach-wa-contact-attachment.js';

export const COACH_WA_INBOX_WEBHOOK = '/webhooks/twilio/whatsapp';
const mediaPath = '/webhooks/coach/whatsapp-audio/';
const MINUTE = 60_000;
const DAY = 24 * 60 * MINUTE;
const LINE_REFRESH = 2 * MINUTE;
const LINE_GRACE = 10 * MINUTE;
export const COACH_WA_INBOX_PATH = '/api/coach/conexiones/mi-coach-whatsapp/';
const connectPage = 'https://totalelitecoaching.com/mis-conexiones/';
const phonePattern = /^[1-9]\d{6,14}$/;
const hash = value => createHash('sha256').update(value).digest('hex');
// Recordatorios de Mi día por WhatsApp: 8 am y 9 pm en la zona del vendedor. Uno que no salió a su hora
// (servidor reiniciado) se manda dentro de estas horas; después se omite.
export const REMINDER_SLOTS = Object.freeze([8, 21]);
const REMINDER_WINDOW_HOURS = 3;
// Meta deja escribir texto libre 24 h después del último mensaje del vendedor; se deja un margen.
const SERVICE_WINDOW = DAY - 10 * MINUTE;
const reminderOff = /^(?:(?:para|parar|apaga|apagar|desactiva|desactivar|quita|quitar|ya no (?:me )?mandes|no (?:me )?mandes|sin) (?:los |mas |los mas )?recordatorios|stop)$/;
const reminderOn = /^(?:(?:activa|activar|prende|prender|enciende|encender|reanuda|reanudar|manda|mandame|quiero) (?:los |de nuevo los |otra vez los )?recordatorios)$/;
const foldPhrase = value => String(value || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[¿?¡!.,]/g, ' ').replace(/\s+/g, ' ').trim();

export function dueReminder(at, zone) {
  const { day, hour } = localClock(at, zone);
  const slot = [...REMINDER_SLOTS].reverse().find(start => hour >= start && hour < start + REMINDER_WINDOW_HOURS);
  return slot == null ? null : { day, slot, key: day + ':' + slot };
}

export function createWaInboxModels(mongoose) {
  const { Schema } = mongoose;
  const binding = new Schema({
    _id: Schema.Types.ObjectId, contact: String, challenge: String, until: Date,
    expectedContact: String, nextCall: String, callDay: String, zone: String,
    // phone: el número del vendedor, cifrado, para mandarle recordatorios. agent: fichas pendientes del agente, cifradas.
    phone: String, agent: String, lastInbound: Date, reminders: [String], remindersOff: Boolean
  });
  binding.index({ contact: 1 }, { unique: true, sparse: true });
  binding.index({ challenge: 1 }, { unique: true, sparse: true });
  const job = new Schema({
    _id: String, encrypted: String, at: Date, expiresAt: Date, lease: Date, phase: String
  });
  job.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  job.index({ phase: 1, at: 1 });
  const audio = new Schema({ _id: String, encrypted: String, expiresAt: Date });
  audio.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  return {
    audio: mongoose.models.CoachWaInboxAudio || mongoose.model('CoachWaInboxAudio', audio),
    bindings: mongoose.models.CoachWaInboxBinding || mongoose.model('CoachWaInboxBinding', binding),
    jobs: mongoose.models.CoachWaInboxJob || mongoose.model('CoachWaInboxJob', job)
  };
}

export function waInboxConfig(env, key) {
  const read = name => String(env['COACH_WA_INBOX_' + name] || '').trim();
  const phone = read('PHONE').replace(/^\+/, '');
  const separate = read('TWILIO_ACCOUNT_SID') || read('TWILIO_AUTH_TOKEN');
  const accountSid = separate ? read('TWILIO_ACCOUNT_SID') : String(env.TWILIO_ACCOUNT_SID || '').trim();
  const authToken = separate ? read('TWILIO_AUTH_TOKEN') : String(env.TWILIO_AUTH_TOKEN || '').trim();
  const sellers = new Set(read('SELLERS').toLowerCase().split(',').map(email => email.trim())
    .filter(email => email === '*' || /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)));
  const ready = read('ENABLED') === '1' && phonePattern.test(phone)
    && /^AC[a-f0-9]{32}$/i.test(accountSid) && authToken.length >= 16 && key?.length === 32 && sellers.size > 0;
  // server.js also requires ?token= on this webhook when this variable is set; the sender check verifies it.
  const webhookToken = String(env.TWILIO_WHATSAPP_WEBHOOK_TOKEN || '').trim();
  // Plantilla de Twilio (Content API) aprobada por Meta para escribir fuera de la ventana de 24 h.
  const reminderTemplate = /^HX[a-f0-9]{32}$/i.test(read('REMINDER_TEMPLATE')) ? read('REMINDER_TEMPLATE') : '';
  return { ready, phone, accountSid, authToken, sellers, key, webhookToken, reminderTemplate };
}

export function waInboxMessage(body, config, at, mediaEnabled = false) {
  if (body?.To !== 'whatsapp:+' + config.phone || body.AccountSid !== config.accountSid) return null;
  const from = /^whatsapp:\+([1-9]\d{6,14})$/.exec(body.From || '')?.[1];
  const id = body.MessageSid;
  if (!from || from === config.phone || typeof id !== 'string' || !/^(?:SM|MM)[a-f0-9]{32}$/i.test(id)) return null;
  const message = typeof body.Body === 'string' ? body.Body.trim().slice(0, 2000) : '';
  const formattedCode = /^VINCULAR\s+([a-f0-9]{16})[\s\u00ad-]*([a-f0-9]{16})$/i.exec(message);
  const text = formattedCode ? 'VINCULAR ' + formattedCode[1] + formattedCode[2] : message;
  const path = '/2010-04-01/Accounts/' + config.accountSid + '/Messages/' + id + '/Media/';
  const media = typeof body.MediaUrl0 === 'string' && body.MediaUrl0.startsWith('https://api.twilio.com' + path)
    ? body.MediaUrl0.slice(('https://api.twilio.com' + path).length) : '';
  const audio = body.NumMedia === '1' && /^audio\//i.test(body.MediaContentType0 || '') && /^ME[a-f0-9]{32}$/i.test(media)
    ? { message: id, id: media } : null;
  const image = mediaEnabled && body.NumMedia === '1' && /^image\/(?:jpeg|png|webp)$/i.test(body.MediaContentType0 || '') && /^ME[a-f0-9]{32}$/i.test(media)
    ? { message: id, id: media } : null;
  return text || audio || image ? { id, from, at, text, audio, ...(image && { image }) } : null;
}

export function createWaInboxAudio({ model, key, now = Date.now }) {
  return {
    // ogg para notas de voz de WhatsApp; mp3 para la llamada (Twilio <Play> no reproduce Ogg).
    async store(buffer, type = 'ogg') {
      const id = randomBytes(32).toString('hex');
      const aad = type === 'mp3' ? id + ':mp3' : id;
      await model.create({ _id: id, encrypted: sealToken(buffer.toString('base64'), key, aad), expiresAt: new Date(now() + 15 * MINUTE) });
      return 'https://totalelitecoaching.com' + mediaPath + id + '.' + (type === 'mp3' ? 'mp3' : 'ogg');
    },
    register(app) {
      app.get(mediaPath + ':id', async (req, res) => {
        res.set('Cache-Control', 'private, no-store');
        const match = /^([a-f0-9]{64})\.(ogg|mp3)$/.exec(req.params.id);
        if (!match) return res.sendStatus(404);
        const [, id, type] = match;
        try {
          const entry = await model.findOne({ _id: id, expiresAt: { $gt: new Date(now()) } }).lean();
          if (!entry) return res.sendStatus(404);
          let audio;
          // The extension is part of the sealed data: asking for the other type cannot open the file.
          try { audio = Buffer.from(openToken(entry.encrypted, key, type === 'mp3' ? id + ':mp3' : id), 'base64'); }
          catch { return res.sendStatus(404); }
          if (type === 'mp3') res.set('Content-Disposition', 'inline; filename="TEC-respuesta.mp3"');
          return res.type(type === 'mp3' ? 'audio/mpeg' : 'audio/ogg').send(audio);
        } catch { return res.sendStatus(503); }
      });
    }
  };
}

// learn({ owner, message }): «Lo que tu Coach sabe de ti» también aprende de WhatsApp y del teléfono (src/coach-memory.js).
export function createCoachWaInbox({ config, bindings, jobs, transport, voice, validate, getUser, eligible, myDay, latestDemo, agent = null, coach = null, now = Date.now, learn = null, media = null }) {
  const available = config.ready && Boolean(bindings && jobs && transport);
  const contactOf = phone => createHmac('sha256', config.key).update('coach-wa-inbox:' + config.phone + ':' + phone).digest('hex');
  const waLink = 'https://wa.me/' + config.phone;
  // «*» = todos los vendedores con cuenta activa (6-dic-2026); cada uno solo tiene que vincular su número.
  const seller = email => available && Boolean(email) && (config.sellers.has('*') || config.sellers.has(String(email).toLowerCase()));
  const parser = express.urlencoded({ extended: false, limit: '128kb' });
  let worker, monitor, reminderTimer, checking, lastOnline = null, status = 'checking', running = false, reminding = false;
  const phoneAad = owner => 'coach-wa-inbox-phone:' + owner;
  const recent = duration => lastOnline !== null && now() - lastOnline < duration;
  const usable = new Set(['online', 'signed-webhook-required']);
  const lineOnline = () => usable.has(status) || (status === 'unavailable' && recent(LINE_GRACE));

  async function checkLine({ cached = false } = {}) {
    if (cached && recent(LINE_REFRESH)) return true;
    if (checking) return checking;
    checking = (async () => {
      const checked = await transport.lineStatus().catch(error => {
        const reason = typeof error?.status === 'number' ? String(error.status)
          : error?.name === 'TimeoutError' ? 'timeout' : 'connection';
        if (status !== 'unavailable') console.warn('[mi-coach-whatsapp] Twilio lookup failed:', reason);
        return 'unavailable';
      });
      if (usable.has(checked)) lastOnline = now();
      else if (checked !== 'unavailable') lastOnline = null;
      if (checked !== status) console.info('[mi-coach-whatsapp] Twilio sender status:', checked);
      status = checked;
      return lineOnline();
    })();
    try { return await checking; }
    finally { checking = undefined; }
  }

  function registerWebhook(app) {
    if (!available) return;
    app.post(COACH_WA_INBOX_WEBHOOK, parser, async (req, res, next) => {
      if (req.body?.To !== 'whatsapp:+' + config.phone) return next();
      if (!validate(req) || req.body.AccountSid !== config.accountSid) return res.sendStatus(403);
      // A signed message for this line is always handled here, never by the public Chef bot on the same path:
      // link codes and seller questions must not end up in a public-lead chat. While the line is not usable
      // (suspended or rejected credentials) it waits in the queue and is answered within 24 h once Twilio recovers.
      const event = waInboxMessage(req.body, config, now(), Boolean(media));
      if (event) {
        try {
          const contact = contactOf(event.from);
          const code = /^VINCULAR ([a-f0-9]{32})$/i.exec(event.text);
          const linked = code
            ? await bindings.exists({ challenge: hash(code[1].toLowerCase()), expectedContact: contact, until: { $gt: now() } })
            : await bindings.exists({ contact });
          const kind = code ? 'link' : 'welcome';
          const interval = code ? MINUTE : DAY;
          const id = linked ? hash(config.phone + ':' + event.id) : hash(contact + ':' + kind + ':' + Math.floor(event.at / interval));
          const message = linked ? event : { from: event.from, at: event.at, welcome: !code, linkProblem: Boolean(code) };
          const encrypted = sealToken(JSON.stringify(message), config.key, id);
          const queued = await jobs.updateOne({ _id: id }, {
            $setOnInsert: { encrypted, phase: 'queued', at: new Date(event.at), expiresAt: new Date(event.at + DAY) }
          }, { upsert: true });
          if (linked && queued.upsertedCount) console.info('[mi-coach-whatsapp] Seller message queued:', code ? 'link' : event.audio ? 'voice' : 'text');
          if (code && !linked && queued.upsertedCount) console.info('[mi-coach-whatsapp] Link rejected: no matching code for sender.');
        } catch (error) {
          if (error?.code !== 11000) return res.sendStatus(503);
        }
      }
      return res.type('text/xml').send('<Response></Response>');
    });
  }

  async function state(owner, email) {
    if (!seller(email)) return null;
    return { online: lineOnline(), linked: Boolean(await bindings.exists({ _id: owner, contact: { $exists: true } })) };
  }

  function registerConnections(app, own, back) {
    app.post(COACH_WA_INBOX_PATH + 'link', own(async (req, res, actor) => {
      if (!seller(actor.email) || !actor.direct) return res.sendStatus(403);
      const input = String(req.body.phone || '').trim();
      const country = req.body.country;
      let phone;
      if (country !== undefined) {
        if (typeof country !== 'string' || !isSupportedCountry(country)) return back(res, 'waInboxPhone');
        const parsed = parsePhoneNumberFromString(input, { defaultCountry: country, extract: false });
        if (!parsed?.isPossible() || parsed.ext || parsed.country !== country) return back(res, 'waInboxPhone');
        phone = parsed.number.slice(1);
      } else {
        // Los formularios abiertos antes del selector todavía envían el número por sí solo.
        const digits = input.replace(/^\+/, '').replace(/[\s()-]/g, '');
        phone = !input.startsWith('+') && /^[2-9]\d{2}[2-9]\d{6}$/.test(digits) ? '1' + digits : digits;
      }
      if (!phonePattern.test(phone)) return back(res, 'waInboxPhone');
      if (phone === config.phone) return back(res, 'waInboxPersonalPhone');
      if (!await checkLine({ cached: true })) return back(res, 'waInboxUnavailable');
      const code = randomBytes(16).toString('hex');
      try {
        await bindings.updateOne({ _id: actor.id, contact: { $exists: false } }, {
          $set: { challenge: hash(code), expectedContact: contactOf(phone), until: new Date(now() + 10 * MINUTE), zone: validZone(req.body.zone) || 'America/Chicago' }
        }, { upsert: true });
      } catch (error) {
        if (error?.code === 11000) return back(res, 'waInboxAlreadyLinked');
        throw error;
      }
      return res.redirect(303, waLink + '?text=' + encodeURIComponent('VINCULAR ' + code));
    }));
    app.post(COACH_WA_INBOX_PATH + 'unlink', own(async (_req, res, actor) => {
      if (!actor.direct || !bindings) return res.sendStatus(403);
      await bindings.deleteOne({ _id: actor.id });
      return back(res, 'waInboxUnlinked');
    }));
  }

  async function reply(event) {
    if (event.welcome) return { text: 'Hola, soy tu Coach de TEC. Si eres vendedor de TEC, vincula tu WhatsApp en Mis conexiones: ' + connectPage };
    const linkHelp = 'No se pudo vincular tu WhatsApp. En Mis conexiones, escribe el mismo número desde el que mandaste este mensaje, con el prefijo del país, y genera un código nuevo: ' + connectPage;
    if (event.linkProblem) return { text: linkHelp };
    const contact = contactOf(event.from);
    const code = /^VINCULAR ([a-f0-9]{32})$/i.exec(event.text);
    if (code) {
      try {
        const binding = await bindings.findOneAndUpdate({
          challenge: hash(code[1].toLowerCase()), expectedContact: contact, until: { $gt: now() }, contact: { $exists: false }
        }, { $set: { contact }, $unset: { challenge: 1, expectedContact: 1, until: 1 } }, { new: true }).lean();
        if (binding) {
          const user = await getUser(binding._id);
          if (seller(user?.email) && await eligible(user)) return { owner: binding._id, contact, text: 'Tu WhatsApp quedó vinculado a TEC. Puedes preguntarme «¿Qué sigue?», «¿A quién le marco?» o «¿Qué quedó de mi demo?».' };
          await bindings.deleteOne({ _id: binding._id, contact });
        }
      } catch (error) {
        if (error?.code !== 11000) throw error;
      }
      return { text: linkHelp };
    }
    const binding = await bindings.findOne({ contact }).lean();
    const user = binding ? await getUser(binding._id) : null;
    if (!seller(user?.email) || !await eligible(user)) return null;
    // Abre la ventana de 24 h de Meta y guarda el número cifrado para los recordatorios.
    await bindings.updateOne({ _id: binding._id, contact, $or: [{ lastInbound: { $exists: false } }, { lastInbound: { $lt: new Date(event.at) } }] },
      { $set: { lastInbound: new Date(event.at), phone: sealToken(event.from, config.key, phoneAad(binding._id)) } });
    const done = result => ({ ...result, voice: Boolean(event.audio), owner: binding._id, contact });
    if (event.image && media) {
      let photo;
      try {
        photo = await transport.image(event.image);
      } catch (error) {
        if (error?.code === 'media_too_large') return done({ text: 'La imagen supera los 5 MB. Reenvíala como foto en WhatsApp para que la comprima.' });
        console.warn('[mi-coach-whatsapp] Could not download referral photo.');
        return done({ text: 'No pude descargar la foto de WhatsApp. Puedes reenviar la misma imagen.' });
      }
      try {
        return done(await media.photo({ owner: binding._id, photo, message: event.id, format: contactAttachmentFormat(foldPhrase(event.text)),
          isCurrent: async () => Boolean(await caller(event.from).then(who => who && String(who.user._id) === String(binding._id))) }));
      } catch (error) {
        if (error?.code === 'invalid_referral_photo') return done({ text: 'Abrió la descarga, pero no pude decodificar la foto. Prueba enviarla como JPG o PNG.' });
        console.warn('[mi-coach-whatsapp] Could not finish referral photo recognition or save its draft.');
        return done({ text: 'Recibí tu foto, pero no pude terminar de leer la hoja. Puedes reenviar la misma imagen.' });
      }
    }
    let text;
    try {
      if (event.audio) {
        const audio = await transport.audio(event.audio);
        text = await voice.transcribe(audio.buffer, audio.mime, {
          prompt: 'Transcribe el mensaje para el Coach de TEC. Agenda, citas, telemarketing, resultados de llamadas y 4 en 14. No inventes palabras.'
        });
      } else text = event.text;
    } catch { return { text: 'No pude transcribir ese audio. Prueba una nota más corta o envíame tu pregunta por escrito.' }; }
    const phrase = foldPhrase(text);
    if (reminderOff.test(phrase) || reminderOn.test(phrase)) {
      const off = reminderOff.test(phrase);
      await bindings.updateOne({ _id: binding._id, contact }, { $set: { remindersOff: off } });
      return done({ text: off ? 'Listo, ya no te mando los recordatorios de las 8 am y 9 pm. Para volver a recibirlos escribe «Activa los recordatorios».'
        : 'Listo, te mando tus recordatorios de Mi día a las 8 am y a las 9 pm.' });
    }
    if (media && /\b(subir|cargar|analiz\w*|proces\w*|transcrib\w*|pasa\w*|manda\w*)\b.*\b(grabacion|demo|junta|audio grabado)\b/i.test(phrase) && !/\b(no quiero|no subas|no analices|no mandes)\b/.test(phrase)) {
      return done({ text: await media.uploadLink(binding._id), speech: 'Te dejo por escrito un enlace para subir tu grabación.', detailed: true });
    }
    const reviewPhoto = /^(?:quiero\s+)?(?:revisa\w*|corrige\w*|edita\w*)\s+(?:(?:mi|la|esta|esa|ultima)\s+)*(?:hoja|foto|lista|referidos)\b/.test(phrase);
    const requestFile = /\b(?:pdf|excel|xlsx|csv|adjunt\w*)\b/.test(phrase) ||
      /\b(?:manda\w*|pasa\w*|envia\w*|dame|quiero|necesito)\b.*\b(?:archivo|hoja|lista)\b/.test(phrase);
    if (media && (reviewPhoto || requestFile) && !coachWaResource(text) &&
        !/\b(?:garantia|manual|factura|contrato|mi dia|agenda|lista de llamadas)\b/.test(phrase)) {
      const draft = await media.latestPhoto(binding._id, reviewPhoto ? 'review' : contactAttachmentFormat(phrase));
      if (draft) return done({ ...draft, speech: 'Te dejo la respuesta por escrito.', detailed: true });
      return done({ text: 'No encontré una hoja reciente. Envíame la foto y te adjunto el documento.' });
    }
    const answer = await respond(binding, user, contact, text);
    return answer && done(answer);
  }

  // Lo mismo para WhatsApp y para la llamada: el agente del Coach (lenguaje natural y propuestas con confirmación)
  // con el contexto guardado en la vinculación; si no contesta, quedan las frases fijas.
  async function respond(binding, user, contact, text, { fixedFirst = false, channel = 'whatsapp', history = [] } = {}) {
    const resource = coachWaResource(text);
    if (resource) return { text: resource, speech: 'Te dejo el material por escrito.', detailed: true, options: [] };
    if (learn) Promise.resolve().then(() => learn({ owner: String(binding._id), message: text })).catch(() => {});
    // Precios, garantías y productos van directo a lo que sabe el Coach: el agente de conexiones no los conoce.
    if (coach && isProductQuestion(text)) {
      try {
        const reply = await coach({ text, owner: String(binding._id), history, channel });
        if (reply) return await bindings.exists({ _id: binding._id, contact }) ? { text: reply, options: [] } : null;
      } catch { console.warn('[mi-coach-whatsapp] Coach knowledge unavailable; trying the agent.'); }
    }
    const zone = binding.zone || 'America/Chicago';
    const actor = { owner: user._id, email: user.email, name: user.name, zone, session: 'whatsapp:' + contact };
    const context = { actor, binding, myDay: myDay(), latestDemo, now: now(),
      saveCall: (ref, day) => bindings.updateOne({ _id: binding._id, contact }, { $set: { nextCall: ref, callDay: day } }) };
    // En la llamada, las frases fijas («A quién le marco», «No contestó», «Qué tengo hoy») contestan al instante.
    if (fixedFirst) {
      const fixed = await callReply(text, context) || await inboxReply(text, context);
      // An appointment request («confírmala», «muévela») goes to the agent: it has the proposal to confirm.
      if (fixed && fixed !== FIXED_HELP && fixed !== APPOINTMENT_REFUSAL) {
        if (!await bindings.exists({ _id: binding._id, contact })) return null;
        return { text: fixed, options: [] };
      }
    }
    if (agent) {
      try {
        const live = async () => Boolean(await bindings.exists({ _id: binding._id, contact })) && seller(user.email) && await eligible(await getUser(binding._id));
        const answer = await agent({ user, zone, contact, sealed: binding.agent, text, live });
        if (answer?.text) {
          const saved = await bindings.updateOne({ _id: binding._id, contact }, { $set: { agent: answer.sealed } });
          if (!saved.matchedCount) return null;
          return { text: answer.text, speech: answer.speech, detailed: answer.detailed, options: answer.options || [] };
        }
      } catch { console.warn('[mi-coach-whatsapp] Coach agent unavailable; using fixed phrases.'); }
    }
    let result = await callReply(text, context) || await inboxReply(text, context);
    // Precios, garantías, productos, demo u objeciones: el agente los pasa al Coach y aquí los contesta lo que sabe el Coach.
    if (result === FIXED_HELP && coach) {
      try { result = await coach({ text, owner: String(binding._id), history, channel }) || result; }
      catch { console.warn('[mi-coach-whatsapp] Coach knowledge unavailable; using fixed phrases.'); }
    }
    if (!await bindings.exists({ _id: binding._id, contact })) return null;
    return { text: result, options: [] };
  }

  // Vendedor vinculado y activo para el número que llama, o null. No dice por qué no (vinculación, cuenta o piloto).
  async function caller(from) {
    if (!available || !phonePattern.test(String(from || ''))) return null;
    const contact = contactOf(from);
    const binding = await bindings.findOne({ contact }).lean();
    const user = binding ? await getUser(binding._id) : null;
    if (!seller(user?.email) || !await eligible(user)) return null;
    return { binding, user, contact };
  }

  // Un turno de la llamada. No abre la ventana de 24 h de WhatsApp (una llamada no cuenta para Meta).
  async function talk(from, text, { fixedFirst = false, history = [] } = {}) {
    const who = await caller(from);
    if (!who) return null;
    const answer = await respond(who.binding, who.user, who.contact, text, { fixedFirst, channel: 'call', history });
    if (!answer) return null;
    // Teléfonos, enlaces u opciones largas se mandan también por WhatsApp, solo si la ventana de 24 h está abierta.
    const fresh = await bindings.findOne({ _id: who.binding._id, contact: who.contact }).lean();
    const open = fresh?.phone && fresh.lastInbound && now() - new Date(fresh.lastInbound).getTime() < SERVICE_WINDOW;
    let copied = false;
    if (open && (answer.detailed || /https?:\/\/|\+\d{8,15}/.test(answer.text)) && lineOnline()) {
      try {
        const to = openToken(fresh.phone, config.key, phoneAad(who.binding._id));
        for (const part of splitMessage(answer.text)) await transport.send(to, part);
        copied = true;
      } catch { console.warn('[mi-coach-llamada] WhatsApp copy not sent.'); }
    }
    return { ...answer, copied };
  }

  // Un recordatorio por vuelta y por vendedor: se aparta antes de enviarlo para que dos servidores no lo repitan.
  async function remindOne(binding) {
    const zone = validZone(binding.zone) || 'America/Chicago';
    const due = dueReminder(now(), zone);
    if (!due || binding.reminders?.includes(due.key) || !binding.phone) return false;
    const open = binding.lastInbound && now() - new Date(binding.lastInbound).getTime() < SERVICE_WINDOW;
    if (!open && !config.reminderTemplate) return false;
    const claimed = await bindings.updateOne({ _id: binding._id, contact: binding.contact, reminders: { $ne: due.key } },
      { $push: { reminders: { $each: [due.key], $slice: -10 } } });
    if (!claimed.modifiedCount) return false;
    const user = await getUser(binding._id);
    const day = myDay();
    if (!seller(user?.email) || !await eligible(user) || !day) return false;
    const message = await day.pushMessage({ owner: binding._id, user, zone, slot: due.slot });
    const to = openToken(binding.phone, config.key, phoneAad(binding._id));
    const name = String(user.name || '').trim().split(/\s+/)[0] || 'vendedor';
    try {
      if (open) await transport.send(to, message.title + '. ' + message.body);
      else await transport.template(to, config.reminderTemplate, { 1: name, 2: message.body.replace(/\s+/g, ' ').slice(0, 900) });
      console.info('[mi-coach-whatsapp] Reminder sent:', open ? 'text' : 'template');
    } catch (error) {
      console.warn('[mi-coach-whatsapp] Reminder not sent:', Number.isInteger(error?.status) ? error.status : 'connection');
    }
    return true;
  }

  // Un aviso de TEC por WhatsApp solo si la ventana de 24 h está abierta (texto libre, sin plantilla ni costo de Meta).
  // Si está cerrada no se manda nada: el aviso ya llegó al teléfono por la notificación de TEC.
  async function notifyIfOpen(owner, text) {
    if (!available || !lineOnline() || typeof text !== 'string' || !text.trim()) return false;
    const binding = await bindings.findOne({ _id: owner, contact: { $exists: true }, phone: { $exists: true } }).lean();
    const open = binding?.lastInbound && now() - new Date(binding.lastInbound).getTime() < SERVICE_WINDOW;
    if (!open) return false;
    const user = await getUser(binding._id);
    if (!seller(user?.email) || !await eligible(user)) return false;
    try {
      const to = openToken(binding.phone, config.key, phoneAad(binding._id));
      for (const part of splitMessage(text.slice(0, 1500))) await transport.send(to, part);
      console.info('[mi-coach-whatsapp] Coach work notice sent.');
      return true;
    } catch (error) {
      console.warn('[mi-coach-whatsapp] Coach work notice not sent:', Number.isInteger(error?.status) ? error.status : 'connection');
      return false;
    }
  }

  async function remind() {
    if (reminding || !lineOnline()) return;
    reminding = true;
    try {
      const list = await bindings.find({ contact: { $exists: true }, phone: { $exists: true }, remindersOff: { $ne: true } }).limit(500).lean();
      for (const binding of list) await remindOne(binding).catch(() => console.warn('[mi-coach-whatsapp] Reminder skipped.'));
    } catch { console.warn('[mi-coach-whatsapp] Reminders temporarily unavailable.'); }
    finally { reminding = false; }
  }

  async function runOne() {
    const nowMs = now();
    const job = await jobs.findOneAndUpdate({
      expiresAt: { $gt: new Date(nowMs) },
      $or: [{ phase: 'queued' }, { phase: 'working', lease: { $lt: new Date(nowMs) } }]
    }, { $set: { phase: 'working', lease: new Date(nowMs + 5 * MINUTE) } }, {
      new: true, sort: { at: 1 }
    }).lean();
    if (!job) return;
    try {
      const event = JSON.parse(openToken(job.encrypted, config.key, job._id));
      const replyData = await reply(event);
      const voiceId = replyData?.voice && !replyData?.attachment ? await transport.voice(replyData.speech || replyData.text).catch(() => null) : null;
      const claim = await jobs.updateOne({ _id: job._id, phase: 'working', lease: job.lease },
        { $set: { phase: 'done' }, $unset: { encrypted: 1, lease: 1 } });
      // Commit before sending. A network failure with unknown delivery never causes a duplicate reply.
      if (claim.modifiedCount && replyData?.text && now() - event.at < DAY &&
        (!replyData.owner || await bindings.exists({ _id: replyData.owner, contact: replyData.contact }))) {
        try {
          if (replyData.attachment) {
            const mediaUrl = await media.contactAttachment(replyData.owner, replyData.attachment).catch(() => {
              console.warn('[mi-coach-whatsapp] Could not prepare contact attachment.');
              return '';
            });
            if (mediaUrl && await bindings.exists({ _id: replyData.owner, contact: replyData.contact })) {
              await transport.send(event.from, '', mediaUrl);
              console.info('[mi-coach-whatsapp] Contact document accepted:', replyData.attachment.format);
            } else {
              if (mediaUrl) return;
              replyData.text = 'No pude crear el adjunto. Escribe «Revisar hoja» para comprobar tu borrador.';
            }
          }
          if (voiceId) await transport.send(event.from, replyData.text, voiceId);
          // Con nota de voz, el texto también va cuando trae opciones o enlaces que no se pueden escuchar.
          if (!voiceId || replyData.detailed) for (const part of splitMessage(replyData.text)) await transport.send(event.from, part);
          if (replyData.owner) console.info('[mi-coach-whatsapp] Seller reply accepted:', voiceId ? 'voice' : 'text');
        } catch (error) {
          await jobs.updateOne({ _id: job._id, phase: 'done' }, { $set: { phase: 'send-failed' } });
          console.warn('[mi-coach-whatsapp] Reply send failed:', Number.isInteger(error?.status) ? error.status : 'connection');
        }
      }
    } catch {
      const failed = await jobs.updateOne({ _id: job._id, phase: 'working', lease: job.lease },
        { $set: { phase: 'failed' }, $unset: { encrypted: 1, lease: 1 } }).catch(() => null);
      // Tell a linked seller once that the message failed, instead of leaving it unanswered.
      let event = null;
      try { event = JSON.parse(openToken(job.encrypted, config.key, job._id)); } catch { /* unreadable job */ }
      if (failed?.modifiedCount && event?.from && !event.welcome && now() - event.at < DAY) {
        try {
          if (await bindings.exists({ contact: contactOf(event.from) })) {
            await transport.send(event.from, 'No pude terminar de procesar ese mensaje. Revisa Mi día en el Coach antes de repetirlo, por si algo alcanzó a guardarse.');
          }
        } catch { console.warn('[mi-coach-whatsapp] Failure notice not sent.'); }
      }
    }
  }

  function start() {
    if (!available || worker) return;
    void checkLine();
    monitor = setInterval(checkLine, LINE_REFRESH);
    monitor.unref();
    worker = setInterval(async () => {
      if (running || !lineOnline()) return;
      running = true;
      try { await runOne(); }
      catch { console.error('[mi-coach-whatsapp] Worker temporarily unavailable.'); }
      finally { running = false; }
    }, 1000);
    worker.unref();
    reminderTimer = setInterval(() => void remind(), MINUTE);
    reminderTimer.unref();
  }
  return { registerWebhook, registerConnections, state, start, remind, caller, talk, notifyIfOpen,
    stop: () => { clearInterval(worker); clearInterval(monitor); clearInterval(reminderTimer); worker = undefined; }, busy: () => running || reminding };
}
