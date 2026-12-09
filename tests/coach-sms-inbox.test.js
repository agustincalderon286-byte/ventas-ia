import assert from 'node:assert/strict';
import test from 'node:test';
import { COACH_SMS_WEBHOOK, coachSmsEnabled, createCoachSmsInbox } from '../src/coach-sms-inbox.js';
import { coachWaInboxTransport } from '../src/coach-wa-inbox-transport.js';
import { createWaKnowledge } from '../src/coach-wa-knowledge.js';

const config = { ready: true, accountSid: 'AC' + '1'.repeat(32), phone: '12025550111',
  authToken: 'test-token', key: Buffer.alloc(32, 1) };
const from = '+12025550122';
const sid = 'SM' + '2'.repeat(32);
const outboundSid = 'SM' + '3'.repeat(32);

function setup({ sendError, answerError } = {}) {
  const jobs = new Map();
  const sent = [];
  let handler;
  let selectedOwner = 'seller1';
  let reads = 0;
  let now = 1_800_000_000_000;
  const inbox = createCoachSmsInbox({
    config, enabled: true, now: () => now,
    validate: req => req.signed,
    caller: async digits => selectedOwner && digits === from.slice(1) ? { user: { _id: selectedOwner } } : null,
    answer: async ({ text }) => {
      reads++;
      if (answerError) throw new Error('model unavailable');
      return 'Respuesta a: ' + text;
    },
    send: async (to, reply) => {
      sent.push({ to, reply });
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
