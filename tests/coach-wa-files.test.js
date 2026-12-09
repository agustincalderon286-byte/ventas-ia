import assert from 'node:assert/strict';
import test from 'node:test';
import express from 'express';
import sharp from 'sharp';
import { createCoachWaFiles } from '../src/coach-wa-files.js';
import { coachWaResource } from '../src/coach-wa-resources.js';
import { waInboxMessage } from '../src/coach-wa-inbox.js';
import { analyzeCoachReferralImage } from '../src/coach-referral-photo.js';
import { buildContactAttachment } from '../src/coach-wa-contact-attachment.js';
import { unzipSync, strFromU8 } from 'fflate';
import { PDFDocument } from 'pdf-lib';

function fixture() {
  const records = new Map();
  const matches = (doc, query) => doc && Object.entries(query).every(([key, value]) => {
    if (key === '$or') return value.some(option => matches(doc, option));
    if (value?.$gt) return doc[key] > value.$gt;
    if (value?.$lte) return doc[key] <= value.$lte;
    return doc[key] === value;
  });
  const find = query => [...records.values()].find(doc => matches(doc, query));
  const wrap = doc => ({ sort: () => wrap(doc), select: () => wrap(doc), lean: async () => doc && { ...doc } });
  const apply = (doc, update) => {
    Object.assign(doc, update.$set);
    for (const field of Object.keys(update.$unset || {})) delete doc[field];
    return doc;
  };
  return {
    async exists(query) { return Boolean(find(query)); },
    async create(doc) { records.set(doc._id, { ...doc }); },
    findOne(query) { return wrap(find(query)); },
    findOneAndUpdate(query, update) {
      const doc = find(query);
      return wrap(doc && apply(doc, update));
    },
    async updateOne(query, update, options) {
      let doc = find(query);
      if (!doc && options?.upsert) {
        doc = { _id: query._id, ...update.$setOnInsert };
        records.set(doc._id, doc);
      }
      if (!doc) return { modifiedCount: 0, matchedCount: 0 };
      apply(doc, update);
      return { modifiedCount: 1, matchedCount: 1 };
    }
  };
}

test('WhatsApp selecciona recursos concretos y no reemplaza una consulta de precio con un enlace', () => {
  assert.match(coachWaResource('Pásame el video de la Power Blender Go'), /mN2JvoB9aeo/);
  assert.match(coachWaResource('Mándame la prueba de agua'), /tool-prueba-agua\.jpg/);
  assert.equal(coachWaResource('¿Cuánto cuesta la Chocolatera?'), null);
  assert.doesNotMatch(coachWaResource('Quiero sólo la foto de la Chocolatera'), /youtube|Vista 3D/);
  assert.match(coachWaResource('Pásame la Chocolatera'), /producto=chocolatera/);
});

test('la foto del webhook se acepta sólo con la función activa y medios auténticos de Twilio', () => {
  const accountSid = 'AC' + '1'.repeat(32), message = 'MM' + 'b'.repeat(32), media = 'ME' + 'c'.repeat(32);
  const config = { phone: '12025550111', accountSid };
  const input = { To: 'whatsapp:+' + config.phone, From: 'whatsapp:+12025550112', AccountSid: accountSid,
    MessageSid: message, NumMedia: '1', MediaContentType0: 'image/jpeg', MediaUrl0: `https://api.twilio.com/2010-04-01/Accounts/${accountSid}/Messages/${message}/Media/${media}` };
  assert.equal(waInboxMessage(input, config, 1), null);
  assert.deepEqual(waInboxMessage(input, config, 1, true).image, { message, id: media });
  assert.equal(waInboxMessage({ ...input, MediaUrl0: 'https://example.com/photo.jpg' }, config, 1, true), null);
});

test('foto y grabación tienen revisión privada, cambios persistentes y carga de un solo uso', async t => {
  const app = express();
  const notices = [];
  let at = Date.now();
  let linked = true;
  const feature = createCoachWaFiles({
    key: Buffer.alloc(32, 1), model: fixture(), owns: req => req.get('x-test-seller'), activeBinding: owner => linked && owner === 'a', now: () => at,
    analyzePhoto: bytes => {
      assert.ok(Buffer.isBuffer(bytes), 'WhatsApp debe pasar los bytes, no una URL de datos');
      return analyzeCoachReferralImage(bytes, { apiKey: 'test', fetchImpl: async (_url, init) => {
        const request = JSON.parse(init.body);
        assert.equal(request.messages[1].content.filter(part => part.type === 'image_url').length, 6);
        assert.match(request.messages[1].content[2].text, /Detalle superior de ancho completo/);
        const content = JSON.stringify({ documentType: 'referrals', hostName: '', hostPhone: '', uncertainHostFields: [], overflow: false,
          referrals: [{ fullName: 'Prueba', phone: '', uncertainFields: ['phone'], location: 'Izquierda', address: '', city: '', relationship: '' }] });
        return Response.json({ choices: [{ finish_reason: 'stop', message: { content } }] });
      } });
    },
    transcribe: async (buffer, mime) => { assert.equal(buffer.length, 100); assert.equal(mime, 'audio/mpeg'); return 'Contenido de grabación para una prueba de TEC.'; },
    summarize: async () => ({ summary: 'Un resumen', nextSteps: ['Llamar el lunes'] }),
    notify: async (owner, message) => notices.push({ owner, message })
  });
  feature.register(app);
  const server = app.listen(0, '127.0.0.1');
  t.after(() => server.close());
  await new Promise((resolve, reject) => server.once('listening', resolve).once('error', reject));
  const local = 'http://127.0.0.1:' + server.address().port;
  const fromLink = text => local + new URL(text.match(/https:\/\/\S+/)[0]).pathname;
  const auth = { 'x-test-seller': 'a' };
  const origin = { origin: 'https://totalelitecoaching.com' };

  const buffer = await sharp({ create: { width: 420, height: 630, channels: 3, background: 'white' } }).jpeg().toBuffer();
  const received = await feature.photo({ owner: 'a', photo: { mime: 'image/jpeg', buffer }, message: 'MM-demo' });
  assert.deepEqual(received.attachment.format, 'pdf');
  assert.doesNotMatch(received.text, /https:\/\//);
  const file = fromLink(await feature.contactAttachment('a', received.attachment));
  const head = await fetch(file, { method: 'HEAD' });
  assert.equal(head.status, 200);
  assert.equal(head.headers.get('content-type'), 'application/pdf');
  assert.match(head.headers.get('cache-control'), /no-store/);
  const attachedPdf = await PDFDocument.load(await (await fetch(file)).arrayBuffer());
  assert.match(attachedPdf.getTitle(), /Programa de Regalos 4 en 14/);
  assert.equal(attachedPdf.getPageCount(), 1);
  assert.equal(await feature.contactAttachment('b', received.attachment), '');
  assert.equal((await fetch(file.replace(/\.pdf$/, '.xlsx'))).status, 404);
  const photo = fromLink((await feature.latestPhoto('a', 'review')).text);
  assert.equal((await fetch(photo)).status, 401);
  assert.equal((await fetch(photo + '/foto', { headers: { 'x-test-seller': 'b' } })).status, 404);
  assert.match(await (await fetch(photo, { headers: auth })).text(), /Revisar en la foto/);
  const save = await fetch(photo, {
    method: 'POST', headers: { ...auth, ...origin, 'Content-Type': 'application/json' },
    body: JSON.stringify({ rows: [{ exclude: false, cells: ['Corregido', '3125550100', '', '', ''] }] })
  });
  assert.equal(save.status, 200);
  assert.match(await (await fetch(photo, { headers: auth })).text(), /Corregido/);
  assert.equal(fromLink((await feature.latestPhoto('a', 'review')).text), photo);
  const spreadsheet = await feature.latestPhoto('a', 'xlsx');
  const xlsxUrl = fromLink(await feature.contactAttachment('a', spreadsheet.attachment));
  const xlsx = await fetch(xlsxUrl);
  assert.match(xlsx.headers.get('content-type'), /spreadsheetml\.sheet/);
  const parts = unzipSync(new Uint8Array(await xlsx.arrayBuffer()));
  assert.match(strFromU8(parts['xl/worksheets/sheet1.xml']), /Corregido.*3125550100/);
  assert.doesNotMatch(strFromU8(parts['xl/worksheets/sheet1.xml']), />Prueba</);
  assert.equal((await feature.latestPhoto('a', 'csv')).attachment.format, 'xlsx');
  const privateLink = (await feature.latestPhoto('a', 'private-pdf')).text;
  const privatePdf = fromLink(privateLink);
  assert.equal(privatePdf, photo + '/pdf');
  assert.equal((await fetch(privatePdf)).status, 401);
  assert.equal((await fetch(privatePdf, { headers: { 'x-test-seller': 'b' } })).status, 404);
  const pdfReply = await fetch(privatePdf, { headers: auth });
  assert.equal(pdfReply.status, 200);
  assert.match(pdfReply.headers.get('cache-control'), /private, no-store/);
  assert.match(pdfReply.headers.get('content-disposition'), /attachment.*\.pdf/);
  const privateDocument = await PDFDocument.load(await pdfReply.arrayBuffer());
  assert.match(privateDocument.getTitle(), /Programa de Regalos 4 en 14/);
  const inline = await feature.latestPhoto('a', 'jpg');
  const imageUrl = fromLink(await feature.contactAttachment('a', inline.attachment));
  const image = await fetch(imageUrl);
  assert.equal(image.status, 200);
  assert.equal(image.headers.get('content-type'), 'image/jpeg');
  assert.match(image.headers.get('cache-control'), /private, no-store/);
  const imageLayout = await sharp(Buffer.from(await image.arrayBuffer())).metadata();
  assert.deepEqual([imageLayout.format, imageLayout.width, imageLayout.height], ['jpeg', 1224, 1584]);

  const upload = fromLink(await feature.uploadLink('a'));
  const body = Buffer.alloc(100, 1);
  const headers = { ...origin, 'Content-Type': 'audio/mpeg', 'X-TEC-Audio-Permission': 'yes' };
  assert.equal((await fetch(upload, { method: 'POST', headers: { ...headers, 'X-TEC-Audio-Permission': 'no' }, body })).status, 403);
  const accepted = await fetch(upload, { method: 'POST', headers, body });
  assert.equal(accepted.status, 202);
  const review = local + (await accepted.json()).review;
  assert.equal((await fetch(upload, { method: 'POST', headers, body })).status, 404);
  await feature.tick();
  assert.match(await (await fetch(review, { headers: auth })).text(), /Un resumen/);
  assert.equal((await fetch(review, { headers: { 'x-test-seller': 'b' } })).status, 404);
  assert.equal(notices.length, 1);
  assert.equal(fromLink(notices[0].message), review);
  linked = false;
  assert.equal((await fetch(file)).status, 404);
  assert.equal((await fetch(privatePdf, { headers: auth })).status, 404);
  linked = true;
  at += 11 * 60 * 1000;
  assert.equal((await fetch(file)).status, 404);
  assert.equal((await fetch(xlsxUrl)).status, 404);
  assert.equal((await fetch(photo, { headers: auth })).status, 200);
});

test('el PDF 4 en 14 agrega hojas para contactos adicionales y campos largos; las boletas usan la lista', async () => {
  const positions = ['Izquierda', 'Derecha'].flatMap(column =>
    Array.from({ length: 5 }, (_, index) => column + ' · fila ' + (index + 1)));
  const referrals = positions.map(location => ({
    location, fullName: 'Nombre ficticio', phone: '3125550100', uncertainFields: []
  }));
  referrals.push({ ...referrals[0], location: '' });
  const sheet = { documentType: 'referrals', hostName: 'Anfitrión ficticio', referrals,
    review: { uncertainHostFields: [], overflow: false, lowResolution: false } };
  const render = async () => PDFDocument.load(await buildContactAttachment({ sheet }, 'pdf'));
  assert.equal((await render()).getPageCount(), 2);
  referrals[1].address = 'Una dirección de prueba con detalles adicionales extensos. '.repeat(4);
  assert.equal((await render()).getPageCount(), 3);
  sheet.documentType = 'tickets';
  assert.match((await render()).getTitle(), /Hoja de contactos/);
});
