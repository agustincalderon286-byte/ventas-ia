import assert from 'node:assert/strict';
import test from 'node:test';
import { COACH_SMS_WEBHOOK, coachSmsEnabled, createCoachSmsInbox } from '../src/coach-sms-inbox.js';
import { coachWaInboxTransport } from '../src/coach-wa-inbox-transport.js';
import { createWaKnowledge } from '../src/coach-wa-knowledge.js';
import { createCoachSmsResponder } from '../src/coach-sms-media.js';

const config = { ready: true, accountSid: 'AC' + '1'.repeat(32), phone: '12025550111',
  authToken: 'test-token', key: Buffer.alloc(32, 1) };
const from = '+12025550122';
const sid = 'SM' + '2'.repeat(32);
const outboundSid = 'SM' + '3'.repeat(32);

function setup({ sendError, answerError, responder, speak } = {}) {
  const jobs = new Map();
  const sent = [];
  let handler;
  let selectedOwner = 'seller1';
  let reads = 0;
  let now = 1_800_000_000_000;
  const inbox = createCoachSmsInbox({
    config, enabled: true, now: () => now, acceptMedia: Boolean(responder),
    validate: req => req.signed,
    caller: async digits => selectedOwner && digits === from.slice(1) ? { user: { _id: selectedOwner } } : null,
    answer: async event => {
      reads++;
      if (answerError) throw new Error('model unavailable');
      return responder ? responder(event) : 'Respuesta a: ' + event.text;
    },
    speak,
    send: async (to, reply, mediaUrl) => {
      sent.push({ to, reply, ...(mediaUrl && { mediaUrl }) });
      if (sendError) throw new Error('timeout');
      return outboundSid;
    },
    jobs: {
      findOneAndUpdate(query, { $set }) {
        const job = [...jobs.values()].find(item => item.expiresAt > query.expiresAt.$gt &&
          (item.phase === 'queued' || (item.phase === 'working' && item.lease <= query.$or[1].lease.$lte)));
        if (job) Object.assign(job, $set);
        return { lean: async () => job && { ...job } };
      },
      async updateOne(filter, change, options) {
        const job = jobs.get(filter._id);
        if (options?.upsert && !job) jobs.set(filter._id, { _id: filter._id, ...change.$setOnInsert });
        if (options?.upsert || !job || job.phase !== filter.phase || (filter.lease && job.lease !== filter.lease)) return { modifiedCount: 0 };
        Object.assign(job, change.$set);
        for (const field of Object.keys(change.$unset || {})) delete job[field];
        return { modifiedCount: 1 };
      }
    }
  });
  inbox.register({ post(path, parser, receive) { assert.equal(path, COACH_SMS_WEBHOOK); handler = receive; } });
  return {
    inbox, jobs, sent, reads: () => reads,
    link: owner => { selectedOwner = owner; },
    advance: ms => { now += ms; },
    async receive(overrides = {}, signed = true) {
      const body = { To: '+' + config.phone, From: from, AccountSid: config.accountSid,
        MessageSid: sid, Body: '¿Qué le digo si está caro?', ...overrides };
      return handler({ body, signed }, { sendStatus: status => status, type: () => ({ send: value => value }) });
    }
  };
}

test('SMS requiere activación, firma, cuenta y número de destino correctos', async () => {
  assert.equal(coachSmsEnabled({}, config), false);
  assert.equal(coachSmsEnabled({ COACH_SMS_ENABLED: '1' }, config), true);
  const h = setup();
  assert.equal(await h.receive({}, false), 403);
  assert.equal(await h.receive({ To: '+12025550199' }), 403);
  assert.equal(await h.receive({ AccountSid: 'AC' + '9'.repeat(32) }), 403);
  await h.receive({ Body: 'STOP', OptOutType: 'STOP' });
  await h.receive({ Body: 'BAJA' });
  await h.receive({ From: '+12025550198' });
  assert.equal(h.jobs.size, 0);
});

test('el webhook confirma rápido y dos entregas del mismo SID producen una sola respuesta', async () => {
  const h = setup();
  assert.equal(await h.receive(), '<Response/>');
  await h.receive();
  assert.equal(h.reads(), 0);
  await h.inbox.tick();
  await h.receive();
  await h.inbox.tick();
  assert.equal(h.reads(), 1);
  assert.deepEqual(h.sent, [{ to: from, reply: 'Respuesta a: ¿Qué le digo si está caro?' }]);
  assert.equal(h.jobs.get(sid).outboundSid, outboundSid);
  assert.equal(h.jobs.get(sid).phase, 'accepted');
  assert.equal(h.jobs.get(sid).encrypted, undefined);
});

test('ignora un mensaje si cambió el vendedor vinculado o si la cola quedó atrasada', async () => {
  const h = setup();
  await h.receive();
  h.link('seller2');
  await h.inbox.tick();
  assert.equal(h.jobs.get(sid).phase, 'unlinked');
  const late = 'SM' + '4'.repeat(32);
  await h.receive({ MessageSid: late });
  h.advance(16 * 60 * 1000);
  await h.inbox.tick();
  assert.equal(h.jobs.get(late).phase, 'expired');
  assert.equal(h.reads(), 0);
  assert.equal(h.sent.length, 0);
});

test('una falla del modelo genera una respuesta breve y un timeout de Twilio no se reenvía', async () => {
  const h = setup({ answerError: true, sendError: true });
  await h.receive();
  await h.inbox.tick();
  await h.inbox.tick();
  assert.match(h.sent[0].reply, /No pude consultar la biblioteca/);
  assert.equal(h.sent.length, 1);
  assert.equal(h.jobs.get(sid).phase, 'send-failed');
});

test('la respuesta sale como SMS de la línea del Coach y usa únicamente el catálogo y la guía', async () => {
  const knowledge = createWaKnowledge({
    env: { OPENAI_API_KEY: 'test' }, knowledge: () => 'Biblioteca de prueba',
    fetcher: async (_url, options) => {
      const request = JSON.parse(options.body);
      assert.match(request.messages[1].content, /por SMS.*Si pide citas, datos de clientes/s);
      assert.match(request.messages[2].content, /Biblioteca de prueba/);
      assert.equal(Object.hasOwn(request, 'tools'), false);
      return Response.json({ choices: [{ message: { content: 'Consejo de ventas' } }] });
    }
  });
  const transport = coachWaInboxTransport(config, {
    fetcher: async (url, options) => {
      assert.match(url, /\/Messages\.json$/);
      assert.equal(options.body.get('To'), from);
      assert.equal(options.body.get('From'), '+' + config.phone);
      assert.equal(options.body.get('Body'), 'TEC Coach: Consejo de ventas\nPara dejar de recibir SMS, responde STOP.');
      return Response.json({ sid: outboundSid });
    }
  });
  const answer = await knowledge({ text: '¿Qué le digo?', owner: 'seller1', channel: 'sms' });
  assert.equal(await transport.sendSms(from, answer), outboundSid);
});

test('un MMS de voz AMR sin texto llega al Coach y recibe una sola respuesta de audio', async () => {
  const message = 'MM' + 'a'.repeat(32);
  const id = 'ME' + 'b'.repeat(32);
  const frame = Buffer.alloc(13);
  frame[0] = 4;
  const amr = Buffer.concat([Buffer.from('#!AMR\n'), ...Array(50).fill(frame)]);
  const url = 'https://api.twilio.com/2010-04-01/Accounts/' + config.accountSid + '/Messages/' + message + '/Media/' + id;
  const transport = coachWaInboxTransport(config, {
    fetcher: async actual => {
      assert.equal(actual, url);
      return new Response(amr, { headers: { 'Content-Type': 'audio/amr' } });
    }
  });
  const responder = createCoachSmsResponder({
    transport,
    transcribe: async (bytes, mime) => {
      assert.equal(mime, 'audio/wav');
      assert.equal(bytes.subarray(0, 4).toString(), 'RIFF');
      assert.equal(bytes.readUInt32LE(24), 24000);
      return '¿Cómo presento la licuadora?';
    },
    knowledge: async query => {
      assert.deepEqual(query, { owner: 'seller1', text: '¿Cómo presento la licuadora?', channel: 'sms' });
      return 'Empieza por preguntar qué prepara normalmente el cliente.';
    }
  });
  const mediaUrl = 'https://totalelitecoaching.com/webhooks/coach/whatsapp-audio/ficticio.mp3';
  const h = setup({ responder, speak: async text => {
    assert.equal(text, 'Empieza por preguntar qué prepara normalmente el cliente.');
    return mediaUrl;
  } });
  const input = { Body: '', MessageSid: message, NumMedia: '1', MediaContentType0: 'audio/amr', MediaUrl0: url };
  assert.equal(await h.receive(input, false), 403);
  assert.equal(await h.receive(input), '<Response/>');
  await h.receive(input);
  await h.inbox.tick();
  await h.inbox.tick();
  assert.deepEqual(h.sent, [{ to: from, reply: 'Te respondo por audio.', mediaUrl }]);
  assert.equal(h.jobs.get(message).outboundSid, outboundSid);
  assert.equal(h.jobs.get(message).encrypted, undefined);
});

test('MMS de foto usa el borrador del vendedor y rechaza adjuntos ajenos o múltiples', async () => {
  const photo = { mime: 'image/png', buffer: Buffer.from('foto de prueba') };
  const photoArgs = [];
  const attachment = { id: 'foto-prueba', format: 'jpg' };
  const mediaUrl = 'https://totalelitecoaching.com/coach/whatsapp/adjunto/ficticio/TEC-4-en-14.jpg';
  const responder = createCoachSmsResponder({
    transport: { mmsImage: async media => {
      assert.equal(media.id, 'ME' + 'b'.repeat(32));
      return photo;
    } },
    files: {
      photo: async input => { photoArgs.push(input); return { text: 'Guardados en tus hojas de TEC: 1.', attachment }; },
      contactAttachment: async (owner, item) => {
        assert.equal(owner, 'seller1');
        assert.deepEqual(item, attachment);
        return mediaUrl;
      }
    },
    knowledge: () => assert.fail('la imagen debe ir al lector de hojas')
  });
  const h = setup({ responder });
  const input = { Body: '', NumMedia: '1', MediaContentType0: 'image/png',
    MediaUrl0: 'https://api.twilio.com/2010-04-01/Accounts/' + config.accountSid + '/Messages/' + sid + '/Media/ME' + 'b'.repeat(32) };
  await h.receive({ ...input, MessageSid: 'MM' + 'f'.repeat(32) });
  await h.receive({ ...input, MessageSid: 'MM' + 'e'.repeat(32), NumMedia: '2' });
  await h.receive(input);
  for (let i = 0; i < 3; i++) await h.inbox.tick();
  assert.deepEqual(photoArgs, [{ owner: 'seller1', photo, message: sid, format: 'jpg', source: 'sms' }]);
  assert.match(h.sent[0].reply, /No pude abrir/);
  assert.match(h.sent[1].reply, /una sola foto/);
  assert.deepEqual(h.sent[2], { to: from, reply: 'Guardados en tus hojas de TEC: 1.', mediaUrl });
});

test('un mensaje escrito sigue recibiendo texto aunque la voz esté disponible', async () => {
  const h = setup({ responder: async ({ text }) => text, speak: async () => assert.fail('no sintetiza un SMS escrito') });
  await h.receive();
  await h.inbox.tick();
  assert.deepEqual(h.sent, [{ to: from, reply: '¿Qué le digo si está caro?' }]);
});
