import { createHash, randomBytes } from 'node:crypto';
import express from 'express';
import { openToken, sealToken } from './coach-hycite-gmail.js';
import { analyzeCoachReferralImage, isCompletePhone } from './coach-referral-photo.js';
import { attachmentTypes, buildContactAttachment, contactColumns, contactPhotoRows } from './coach-wa-contact-attachment.js';

const base = '/coach/whatsapp/';
const site = 'https://totalelitecoaching.com';
const minute = 60_000;
const reviewAge = 72 * 60 * minute;
const attachmentAge = 10 * minute;
const maxAudio = 7 * 1024 * 1024;
const audioTypes = ['audio/mpeg', 'audio/mp3', 'audio/mp4', 'audio/x-m4a', 'audio/wav', 'audio/x-wav', 'audio/webm', 'audio/ogg'];
const hash = value => createHash('sha256').update(value).digest('hex');
const reviewPath = id => base + 'revisar/' + id;
const link = id => site + reviewPath(id);
const esc = value => String(value ?? '').replace(/[&<>"']/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[char]);
const ids = /^[0-9a-f]{64}$/;

export function createCoachWaFilesModel(mongoose) {
  const schema = new mongoose.Schema({
    _id: String, owner: String, kind: String, phase: String, createdAt: Date, expiresAt: Date, lease: Date, sealed: String
  });
  schema.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  schema.index({ kind: 1, phase: 1, createdAt: 1 });
  schema.index({ owner: 1, kind: 1, createdAt: -1 });
  return mongoose.models.CoachWaFile || mongoose.model('CoachWaFile', schema);
}

function page(res, title, content, status = 200) {
  res.set({
    'Cache-Control': 'private, no-store',
    'Referrer-Policy': 'no-referrer',
    'Content-Security-Policy': "default-src 'none'; style-src 'self'; script-src 'self'; connect-src 'self'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
  });
  return res.status(status).type('html').send(`<!doctype html><html lang="es"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1"><title>${esc(title)} · TEC Coach</title>
    <link rel="stylesheet" href="/coach/whatsapp-files.css"><main><header><a href="/coach/app/">TEC Coach</a>
    <h1>${esc(title)}</h1></header>${content}</main><script src="/coach/whatsapp-files.js" defer></script></html>`);
}

function photoPage(id, { sheet, edits }) {
  const allRows = contactPhotoRows(sheet);
  const rows = allRows.map((row, index) => `<fieldset data-row>
    <legend>${esc(row.location || 'Contacto ' + (index + 1))}</legend>
    <label class="exclude"><input type="checkbox" data-exclude ${edits?.[index]?.exclude ? 'checked' : ''}> Excluir de los archivos</label>
    ${contactColumns.map(([key, label], column) => `<label>${label}
      ${row.uncertainFields.includes(key) ? '<small>Revisar en la foto</small>' : ''}
      <input type="${key === 'phone' ? 'tel' : 'text'}" data-cell value="${esc(edits?.[index]?.cells?.[column] ?? row[key])}"></label>`).join('')}
  </fieldset>`).join('');
  return `<p>Compara nombres y teléfonos con el original. Corrige lo que puedas confirmar y excluye los contactos dudosos.</p>
    ${sheet.review.overflow || sheet.review.lowResolution ? '<p class="notice">La foto puede contener filas omitidas o texto poco legible. Revisa toda la hoja.</p>' : ''}
    <details><summary>Ver la foto original</summary><img loading="lazy" alt="Foto original de la hoja" src="${reviewPath(id)}/foto"></details>
    <p><a href="${reviewPath(id)}/pdf">Descargar hoja en PDF</a></p>
    <form id="contact-review">${rows}
    <label class="confirm"><input type="checkbox" id="contact-confirm"> Revisé las filas que quiero exportar.</label>
    <div class="actions"><button type="button" data-export="save">Guardar revisión</button><button type="button" data-export="csv">CSV</button>
    <button type="button" data-export="excel">Excel</button><button type="button" data-export="pdf">Imprimir o guardar PDF</button></div>
    <p data-status role="status"></p></form><section id="print-output"></section>`;
}

function demoPage(result) {
  const report = result.report;
  const steps = (Array.isArray(report?.nextSteps) ? report.nextSteps : []).join('\n');
  const referrals = (Array.isArray(report?.possibleReferrals) ? report.possibleReferrals : []).map(item => item.name + ' · ' + item.quote).join('\n');
  return `<p>Revisa el borrador y corrige lo que haga falta antes de copiarlo o descargarlo.</p>
    <label>Transcripción<textarea id="demo-transcript" rows="14">${esc(result.transcript)}</textarea></label>
    <label>Resumen<textarea id="demo-summary" rows="4">${esc(report?.summary)}</textarea></label>
    <label>Próximos pasos<textarea id="demo-steps" rows="5">${esc(steps)}</textarea></label>
    <label>Posibles referidos<textarea id="demo-referrals" rows="4">${esc(referrals)}</textarea></label>
    <button id="demo-download" type="button">Descargar borrador</button>`;
}

export function createCoachWaFiles({ model, key, owns, activeBinding, transcribe, summarize, notify, capturePhoto, analyzePhoto = analyzeCoachReferralImage, now = Date.now }) {
  let worker;
  let busy = false;
  const time = () => new Date(now());
  const encrypt = (id, value) => sealToken(JSON.stringify(value), key, id);
  const read = doc => JSON.parse(openToken(doc.sealed, key, doc._id));
  const usable = id => ({ _id: id, expiresAt: { $gt: time() } });

  function photoReply(id, format, count, captured = '') {
    if (format === 'review') return { text: 'Abre tu hoja para corregir los datos. ' + link(id) };
    const advice = Number.isInteger(count) ? 'Leí ' + count + ' contactos. ' : '';
    if (format === 'private-pdf') return {
      text: advice + 'Descarga tu hoja con tu cuenta de TEC. Revisa los campos marcados. ' + link(id) + '/pdf'
    };
    if (format === 'jpg') return {
      text: captured || advice + 'Te adjunto la hoja. Revisa los campos marcados.',
      attachment: { id, format }
    };
    if (format === 'csv') return {
      text: advice + 'Te adjunto el Excel. El CSV está disponible en la revisión privada: ' + link(id),
      attachment: { id, format: 'xlsx' }
    };
    return { text: (captured ? captured + ' ' : advice) + 'Te adjunto la hoja. Verifica los campos marcados. Escribe «Revisar hoja» si quieres corregirla.',
      attachment: { id, format } };
  }

  async function captureDraft(doc, isCurrent) {
    const draft = read(doc);
    if (capturePhoto && draft.captured === undefined) {
      const result = await capturePhoto({ owner: doc.owner, id: doc._id, sheet: draft.sheet, isCurrent });
      draft.captured = result.text;
      if (!result.retry) await model.updateOne({ ...usable(doc._id), owner: doc.owner, sealed: doc.sealed },
        { $set: { sealed: encrypt(doc._id, draft) } });
    }
    return draft;
  }

  async function photo({ owner, photo, message, format = 'pdf', source = 'whatsapp', isCurrent = () => activeBinding(owner) }) {
    const id = hash(source + '-photo:' + owner + ':' + message);
    const query = { ...usable(id), owner: String(owner), kind: 'photo', phase: 'ready' };
    let doc = await model.findOne(query).lean();
    if (!doc) {
      const sheet = await analyzePhoto(photo.buffer);
      if (!sheet?.referrals?.length && !sheet?.hostName && !sheet?.hostPhone && !sheet?.header?.clientPhones.length)
        return { text: 'No pude distinguir contactos en esa hoja. Toma otra foto de cerca, con buena luz.' };
      if (!await isCurrent()) return { text: 'Vuelve a vincular tu teléfono en Mis conexiones.' };
      const data = 'data:' + photo.mime + ';base64,' + photo.buffer.toString('base64');
      await model.updateOne({ _id: id }, { $setOnInsert: { owner: String(owner), kind: 'photo', phase: 'ready', createdAt: time(),
        expiresAt: new Date(now() + reviewAge), sealed: encrypt(id, { sheet, data }) } }, { upsert: true });
      doc = await model.findOne(query).lean();
      if (!doc) return { text: 'No pude recuperar esa hoja. Envíame la foto de nuevo.' };
    }
    const draft = await captureDraft(doc, isCurrent);
    return photoReply(id, format, draft.sheet.referrals.length, draft.captured);
  }

  async function latestPhoto(owner, format = 'pdf', { save = false, isCurrent = () => activeBinding(owner) } = {}) {
    const query = model.findOne({ owner: String(owner), kind: 'photo', phase: 'ready', expiresAt: { $gt: time() } })
      .sort({ createdAt: -1 });
    const doc = await (save ? query : query.select('_id')).lean();
    if (!doc) return null;
    if (!save) return photoReply(doc._id, format);
    const draft = await captureDraft(doc, isCurrent);
    return photoReply(doc._id, format, draft.sheet.referrals.length, draft.captured);
  }

  async function contactAttachment(owner, { id, format }) {
    if (!ids.test(id) || !Object.hasOwn(attachmentTypes, format)) return '';
    const doc = await model.findOne({ ...usable(id), owner: String(owner), kind: 'photo', phase: 'ready' }).lean();
    if (!doc || !await activeBinding(owner)) return '';
    const buffer = await buildContactAttachment(read(doc), format);
    if (!buffer) return '';
    const token = randomBytes(32).toString('hex');
    const digest = hash(token);
    await model.create({
      _id: digest, owner: String(owner), kind: 'attachment', phase: format, createdAt: time(),
      expiresAt: new Date(Math.min(now() + attachmentAge, doc.expiresAt.getTime())), sealed: sealToken(buffer.toString('base64'), key, digest)
    });
    return site + base + 'adjunto/' + token + '/' + attachmentTypes[format].name;
  }

  async function uploadLink(owner) {
    const token = randomBytes(32).toString('hex');
    await model.create({ _id: hash(token), owner: String(owner), kind: 'audio', phase: 'open', createdAt: time(), expiresAt: new Date(now() + 30 * minute) });
    return 'Sube una grabación hecha con permiso. El enlace acepta un archivo de hasta 7 MB y vence en 30 minutos. ' + site + base + 'subir/' + token;
  }

  function register(app) {
    app.get(base + 'adjunto/:token/:filename', async (req, res) => {
      res.set({ 'Cache-Control': 'private, no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff' });
      const { token, filename } = req.params;
      if (!ids.test(token)) return res.sendStatus(404);
      const doc = await model.findOne({ ...usable(hash(token)), kind: 'attachment' }).lean();
      const type = doc && attachmentTypes[doc.phase];
      if (!type || filename !== type.name || !await activeBinding(doc.owner)) return res.sendStatus(404);
      const bytes = Buffer.from(openToken(doc.sealed, key, doc._id), 'base64');
      return res.type(type.mime).set('Content-Disposition', 'inline; filename="' + type.name + '"').send(bytes);
    });
    app.get(base + 'subir/:token', async (req, res) => {
      const token = req.params.token;
      const doc = ids.test(token) && await model.findOne({ ...usable(hash(token)), kind: 'audio', phase: 'open' }).select('owner').lean();
      if (!doc || !await activeBinding(doc.owner)) return page(res, 'Enlace no disponible', '<p>Solicita otro enlace a tu Coach por WhatsApp.</p>', 404);
      return page(res, 'Sube tu grabación', `<form id="audio-upload"><label>Archivo MP3, M4A, WAV, WebM u OGG
        <input type="file" accept="audio/*,.m4a,.mp3,.wav,.ogg,.webm" required></label>
        <label class="confirm"><input type="checkbox" required> Tengo permiso de las personas grabadas y autorizo el análisis de este archivo.</label>
        <button>Subir grabación</button><p data-status role="status"></p></form>`);
    });
    app.post(base + 'subir/:token', async (req, res, next) => {
      res.set('Cache-Control', 'private, no-store');
      const token = req.params.token;
      if (!ids.test(token) || req.get('x-tec-audio-permission') !== 'yes' || req.get('origin') !== site)
        return res.status(403).json({ error: 'Abre el enlace original y confirma el permiso para analizar la grabación.' });
      const id = hash(token);
      const open = { ...usable(id), kind: 'audio', phase: 'open' };
      const doc = await model.findOne(open).select('owner').lean();
      if (!doc || !await activeBinding(doc.owner)) return res.status(404).json({ error: 'El enlace ya se usó o venció. Pide uno nuevo en WhatsApp.' });
      res.locals.upload = { id };
      return next();
    }, express.raw({ type: audioTypes, limit: maxAudio }), async (req, res) => {
      const mime = req.get('content-type')?.split(';')[0].toLowerCase();
      if (!audioTypes.includes(mime) || !Buffer.isBuffer(req.body) || req.body.length < 64)
        return res.status(415).json({ error: 'Usa una grabación en MP3, M4A, WAV, WebM u OGG.' });
      const id = res.locals.upload.id;
      const accepted = await model.updateOne({ ...usable(id), kind: 'audio', phase: 'open' }, { $set: { phase: 'queued',
        expiresAt: new Date(now() + reviewAge), sealed: encrypt(id, { mime, audio: req.body.toString('base64') }) } });
      if (!accepted.modifiedCount) return res.status(409).json({ error: 'Este enlace ya recibió una grabación.' });
      return res.status(202).json({ review: reviewPath(id) });
    });
    app.post(base + 'revisar/:id', express.json({ limit: '40kb' }), async (req, res) => {
      res.set('Cache-Control', 'private, no-store');
      if (req.get('origin') !== site) return res.sendStatus(403);
      const owner = await owns(req);
      const id = req.params.id;
      if (!owner || !ids.test(id)) return res.sendStatus(403);
      const query = { ...usable(id), owner: String(owner), kind: 'photo', phase: 'ready' };
      const doc = await model.findOne(query).lean();
      if (!doc) return res.sendStatus(404);
      const original = read(doc);
      const limits = [120, 32, 240, 100, 80];
      const rows = req.body?.rows;
      if (!Array.isArray(rows) || rows.length !== contactPhotoRows(original.sheet).length ||
          rows.some(row => typeof row?.exclude !== 'boolean' || !Array.isArray(row.cells) || row.cells.length !== limits.length ||
            row.cells.some((value, index) => typeof value !== 'string' || value.length > limits[index]) ||
            (!row.exclude && row.cells[1] && !isCompletePhone(row.cells[1])))) {
        return res.status(400).json({ error: 'Revisa los renglones y confirma los teléfonos completos antes de guardar.' });
      }
      const saved = await model.updateOne({ ...query, sealed: doc.sealed }, { $set: { sealed: encrypt(id, { ...original, edits: rows }) } });
      return saved.matchedCount ? res.json({ ok: true }) : res.status(409).json({ error: 'Otra ventana guardó esta hoja. Actualiza para ver la última revisión.' });
    });
    app.get([base + 'revisar/:id', base + 'revisar/:id/foto', base + 'revisar/:id/pdf'], async (req, res) => {
      const owner = await owns(req);
      if (!owner) return page(res, 'Abre tu cuenta de TEC', '<p><a href="/coach/app/">Inicia sesión</a> y vuelve a abrir el enlace del Coach.</p>', 401);
      const id = req.params.id;
      const doc = ids.test(id) && await model.findOne({ ...usable(id), owner: String(owner) }).lean();
      if (!doc) return page(res, 'Borrador no disponible', '<p>Comprueba la cuenta o solicita otro enlace al Coach.</p>', 404);
      if (req.path.endsWith('/pdf')) {
        if (doc.kind !== 'photo' || doc.phase !== 'ready' || !await activeBinding(owner)) return res.sendStatus(404);
        const buffer = await buildContactAttachment(read(doc), 'pdf');
        if (!buffer) return page(res, 'Hoja sin contactos', '<p>Revisa tu hoja para incluir los contactos que quieras descargar.</p>', 404);
        return res.set({ 'Cache-Control': 'private, no-store', 'Referrer-Policy': 'no-referrer',
          'X-Content-Type-Options': 'nosniff' }).attachment(attachmentTypes.pdf.name).send(buffer);
      }
      if (req.path.endsWith('/foto')) {
        if (doc.kind !== 'photo' || doc.phase !== 'ready') return res.sendStatus(404);
        const match = /^data:(image\/(?:jpeg|png|webp));base64,(.+)$/.exec(read(doc).data);
        if (!match) return res.sendStatus(404);
        return res.set('Cache-Control', 'private, no-store').type(match[1]).send(Buffer.from(match[2], 'base64'));
      }
      if (doc.phase === 'ready') return doc.kind === 'photo'
        ? page(res, 'Revisa tu hoja', photoPage(id, read(doc)))
        : page(res, 'Revisa tu grabación', demoPage(read(doc)));
      if (doc.phase === 'failed') return page(res, 'No se pudo terminar', '<p>Pide un enlace nuevo en WhatsApp y prueba otro archivo.</p>');
      return page(res, 'Grabación en proceso', '<p>Actualiza esta página para revisar el resultado.</p>');
    });
  }

  async function tick() {
    if (busy) return;
    busy = true;
    try {
      const lease = new Date(now() + 5 * minute);
      const doc = await model.findOneAndUpdate({ kind: 'audio', expiresAt: { $gt: time() },
        $or: [{ phase: 'queued' }, { phase: 'reading', lease: { $lte: time() } }] },
      { $set: { phase: 'reading', lease } }, { new: true, sort: { createdAt: 1 } }).lean();
      if (!doc) return;
      const claim = { _id: doc._id, phase: 'reading', lease };
      let output;
      try {
        if (!await activeBinding(doc.owner)) throw Error('inactive');
        const { mime, audio } = read(doc);
        const transcript = await transcribe(Buffer.from(audio, 'base64'), mime);
        if (!transcript || transcript.length < 20) throw Error('insufficient transcript');
        if (!await activeBinding(doc.owner)) throw Error('inactive');
        const report = await summarize(transcript);
        output = { transcript, report };
      } catch {
        await model.updateOne(claim, { $set: { phase: 'failed' }, $unset: { lease: 1, sealed: 1 } });
        return;
      }
      const saved = await model.updateOne(claim, { $set: { phase: 'ready', sealed: encrypt(doc._id, output) }, $unset: { lease: 1 } });
      if (saved.modifiedCount && await activeBinding(doc.owner)) await notify(doc.owner, 'Tu grabación está lista. Revisa el borrador privado: ' + link(doc._id));
    } finally {
      busy = false;
    }
  }
  return {
    photo, latestPhoto, contactAttachment, uploadLink, register, tick,
    start() { if (!worker) { worker = setInterval(() => tick().catch(() => console.warn('[mi-coach-whatsapp] Cola de grabaciones temporalmente no disponible.')), 2000); worker.unref(); } },
    stop() { clearInterval(worker); worker = undefined; },
    busy: () => busy
  };
}
