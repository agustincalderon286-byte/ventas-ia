import assert from 'node:assert/strict';
import test from 'node:test';
import { COACH_SMS_WEBHOOK, coachSmsEnabled, createCoachSmsInbox } from '../src/coach-sms-inbox.js';
import { coachWaInboxTransport } from '../src/coach-wa-inbox-transport.js';
import { createWaKnowledge } from '../src/coach-wa-knowledge.js';
import { createCoachSmsResponder } from '../src/coach-sms-media.js';
import { createCoachSmsConnections, COACH_SMS_CONNECTION_PATH } from '../src/coach-sms-connections.js';
import { connectionsPage } from '../src/coach-connections-page.js';

const config = { ready: true, accountSid: 'AC' + '1'.repeat(32), phone: '12025550111',
  authToken: 'test-token', key: Buffer.alloc(32, 1) };
const from = '+12025550122';
const sid = 'SM' + '2'.repeat(32);
const outboundSid = 'SM' + '3'.repeat(32);

function setup({ sendError, answerError, responder, speak, connections, acceptWhatsApp = false } = {}) {
  const jobs = new Map();
  const sent = [];
  let handler;
  let selectedOwner = 'seller1';
  let reads = 0;
  let now = 1_800_000_000_000;
  const inbox = createCoachSmsInbox({
    config, enabled: true, now: () => now, acceptMedia: Boolean(responder), acceptWhatsApp,
    validate: req => req.signed,
    handleLink: connections?.handleLink,
    caller: connections?.caller || (async digits => selectedOwner && digits === from.slice(1) ? { user: { _id: selectedOwner } } : null),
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
  await h.receive({ Body: 'VINCULAR SMS 0123456789ABCDEF' });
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

test('un buzón configurado para ambos canales valida el origen y responde por WhatsApp', async () => {
  const h = setup({ acceptWhatsApp: true });
  const to = 'whatsapp:+' + config.phone;
  await h.receive({ To: to, From: from });
  await h.receive({ From: 'whatsapp:' + from });
  assert.equal(h.jobs.size, 0);
  await h.receive({ To: to, From: 'whatsapp:' + from });
  await h.receive({ To: to, From: 'whatsapp:' + from });
  await h.inbox.tick();
  assert.deepEqual(h.sent, [{ to: 'whatsapp:' + from, reply: 'Respuesta a: ¿Qué le digo si está caro?' }]);
  assert.equal(await setup().receive({ To: to, From: 'whatsapp:' + from }), 403);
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

function setupLinking({ allowLinking = true } = {}) {
  const records = new Map();
  const routes = new Map();
  const legacy = new Map();
  const users = new Map(['seller1', 'seller2'].map(id => [id, { _id: id, email: id + '@example.test', active: true }]));
  let now = 1_800_000_000_000;
  const duplicate = () => Object.assign(new Error('duplicate'), { code: 11000 });
  const matches = (record, filter) => Object.entries(filter).every(([key, value]) => {
    if (value?.$gt) return record[key] > value.$gt;
    if (value?.$exists === false) return !Object.hasOwn(record, key);
    return record[key] === value;
  });
  const query = record => ({ lean: async () => record, select: () => query(record) });
  const service = createCoachSmsConnections({
    config, allowLinking, now: () => now,
    getUser: async id => users.get(id),
    eligible: async user => user.active,
    legacyCaller: async digits => legacy.has(digits) ? { user: users.get(legacy.get(digits)) } : null,
    bindings: {
      findById: id => query(records.get(id)),
      findOne: filter => query([...records.values()].find(record => matches(record, filter))),
      async updateOne(filter, change, options) {
        let record = records.get(filter._id);
        if (!record || !matches(record, filter)) {
          if (!options?.upsert) return { modifiedCount: 0 };
          if (record) throw duplicate();
          record = { _id: filter._id };
        }
        const contact = change.$set?.contact;
        if (contact && [...records.values()].some(other => other._id !== record._id && other.contact === contact)) throw duplicate();
        Object.assign(record, change.$set);
        for (const field of Object.keys(change.$unset || {})) delete record[field];
        records.set(record._id, record);
        return { modifiedCount: 1 };
      }
    }
  });
  service.register({ post: (path, handler) => routes.set(path, handler) }, handler => handler, (_res, result) => result);
  return {
    service, legacy, records, users,
    advance: ms => { now += ms; },
    form: (action, { owner = 'seller1', phone = from, direct = true } = {}) =>
      routes.get(COACH_SMS_CONNECTION_PATH + action)({ body: { phone } }, { set() {}, send: html => html, sendStatus: code => code }, { id: owner, direct })
  };
}

test('vincula por SMS al vendedor correcto sin WhatsApp, sin responder al código y con revocación de la cola', async () => {
  const h = setupLinking();
  const chat = setup({ connections: h.service });
  assert.equal(await h.form('link', { direct: false }), 403);
  assert.equal(await h.form('link', { phone: '+' + config.phone }), 'smsInvalidPhone');
  const html = await h.form('link');
  assert.match(html, /href="sms:\+12025550111"/);
  const code = html.match(/VINCULAR SMS [0-9A-F]{16}/)[0];
  assert.ok(h.records.get('seller1').challenge);
  assert.ok(!JSON.stringify(h.records.get('seller1')).includes(code.slice(-16)));
  assert.equal((await h.service.state('seller1')).pending, true);
  assert.equal(await chat.receive({ Body: code }, false), 403);
  await chat.receive({ Body: code, From: '+12025550198' });
  await chat.receive({ Body: code, NumMedia: '1' });
  assert.equal((await h.service.state('seller1')).linked, false);
  await chat.receive({ Body: code, NumMedia: '0' });
  await chat.receive({ Body: code });
  assert.equal(chat.jobs.size, 0);
  assert.equal((await h.service.state('seller1')).linked, true);
  const panel = connectionsPage({ personalSms: await h.service.state('seller1'), csrf: 'test-csrf' });
  assert.match(panel, /Desvincular SMS/);
  await chat.receive();
  await chat.inbox.tick();
  assert.equal(chat.sent.length, 1);
  assert.equal(chat.sent[0].to, from);
  const newSid = 'SM' + 'b'.repeat(32);
  await chat.receive({ MessageSid: newSid });
  assert.equal(await h.form('unlink'), 'smsUnlinked');
  const newCode = (await h.form('link')).match(/VINCULAR SMS [0-9A-F]{16}/)[0];
  await chat.receive({ Body: newCode });
  await chat.inbox.tick();
  assert.equal(chat.jobs.get(newSid).phase, 'unlinked');
  assert.equal(chat.sent.length, 1);
});

test('rechaza códigos vencidos, cuentas inactivas y números ya verificados en otra cuenta', async () => {
  const h = setupLinking();
  const readCode = async (...args) => (await h.form('link', ...args)).match(/VINCULAR SMS [0-9A-F]{16}/)[0];
  const old = await readCode();
  h.advance(10 * 60 * 1000);
  await h.service.handleLink(from, old, '0');
  assert.equal((await h.service.state('seller1')).linked, false);

  const code = await readCode();
  h.users.get('seller1').active = false;
  await h.service.handleLink(from, code, '0');
  assert.equal((await h.service.state('seller1')).linked, false);
  h.users.get('seller1').active = true;
  h.legacy.set(from.slice(1), 'seller2');
  await h.service.handleLink(from, code, '0');
  assert.equal((await h.service.state('seller1')).linked, false);

  h.legacy.delete(from.slice(1));
  const second = await readCode({ owner: 'seller2' });
  await h.service.handleLink(from, code, '0');
  await h.service.handleLink(from, second, '0');
  assert.equal((await h.service.state('seller2')).linked, false);
  assert.equal((await h.service.caller(from.slice(1))).user._id, 'seller1');
});

test('una vinculación pendiente se puede cancelar sin desconectar el acceso por WhatsApp', async () => {
  const h = setupLinking();
  h.legacy.set(from.slice(1), 'seller1');
  await h.form('link');
  assert.equal(await h.form('cancel'), 'smsLinkCancelled');
  assert.equal((await h.service.state('seller1')).pending, false);
  assert.equal((await h.service.caller(from.slice(1))).user._id, 'seller1');
  await h.form('unlink');
  assert.equal(await h.service.caller(from.slice(1)), null);
});

test('se puede pausar el alta directa sin desactivar los SMS de los vendedores vinculados', async () => {
  const h = setupLinking({ allowLinking: false });
  h.legacy.set(from.slice(1), 'seller1');
  assert.equal(await h.service.state('seller1'), null);
  assert.equal(await h.form('link'), 403);
  assert.equal((await h.service.caller(from.slice(1))).user._id, 'seller1');
  h.records.set('seller1', { _id: 'seller1', fallbackDisabled: true });
  assert.equal(await h.service.caller(from.slice(1)), null);
});
