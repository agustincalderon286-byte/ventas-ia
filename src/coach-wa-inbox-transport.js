import { jorgeSpeechDocument, speechText, VOICE_MAX_BYTES } from './coach-voice.js';
import { WA_REFERRAL_IMAGE_MAX_BYTES } from './coach-referral-document-image.js';
import { isMmsAudioType } from './coach-team-chat-media.js';

const api = 'https://api.twilio.com';
const types = new Set(['audio/ogg', 'audio/mpeg', 'audio/mp4']);
const failure = () => new Error('WhatsApp media or messaging request failed');

async function readMedia(response, allowed, limit) {
  if (!response.ok || !response.body) throw failure();
  const mime = (response.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
  // WhatsApp may return an octet stream. Only accept real Ogg in that case.
  if (!allowed(mime)) {
    await response.body.cancel();
    throw failure();
  }
  const reader = response.body.getReader();
  const chunks = [];
  let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.length;
    if (size > limit) {
      await reader.cancel();
      throw Object.assign(failure(), { code: 'media_too_large' });
    }
    chunks.push(value);
  }
  const buffer = Buffer.concat(chunks, size);
  if (!size || (mime === 'application/octet-stream' && buffer.subarray(0, 4).toString() !== 'OggS')) throw failure();
  return { buffer, mime: mime === 'application/octet-stream' ? 'audio/ogg' : mime };
}

const audioTypes = new Set([...types, 'application/octet-stream']);
const imageTypes = new Set(['image/jpeg', 'image/png', 'image/webp']);

export function coachWaInboxTransport(config, { env = process.env, fetcher = fetch, storeAudio } = {}) {
  const authorization = 'Basic ' + Buffer.from(config.accountSid + ':' + config.authToken).toString('base64');
  const accountPath = '/2010-04-01/Accounts/' + config.accountSid;
  const from = 'whatsapp:+' + config.phone;
  function request(url, init = {}, authenticate = true) {
    return fetcher(url, {
      ...init, redirect: 'manual', signal: AbortSignal.timeout(12000),
      headers: { ...(authenticate ? { Authorization: authorization } : {}), ...init.headers }
    });
  }
  async function json(response) {
    if (!response.ok) throw Object.assign(failure(), { status: response.status });
    return response.json();
  }

  async function download(media) {
    if (!/^(?:SM|MM)[a-f0-9]{32}$/i.test(media.message) || !/^ME[a-f0-9]{32}$/i.test(media.id)) throw failure();
    let response = await request(api + accountPath + '/Messages/' + media.message + '/Media/' + media.id);
    if (response.status >= 300 && response.status < 400) {
      const url = new URL(response.headers.get('location'));
      if (url.protocol !== 'https:' || url.port || url.username || url.password ||
        !/(?:^|\.)(?:twilio\.com|twiliocdn\.com)$/.test(url.hostname)) throw failure();
      response = await request(url, {}, false);
    }
    return response;
  }

  async function speak(text, type, timeout) {
    const region = env.AZURE_SPEECH_REGION;
    if (!env.AZURE_SPEECH_KEY || !/^[a-z0-9]+$/.test(region || '')) return null;
    const audio = await readMedia(await fetcher('https://' + region + '.tts.speech.microsoft.com/cognitiveservices/v1', {
      method: 'POST', redirect: 'error', signal: AbortSignal.timeout(timeout),
      headers: {
        'Ocp-Apim-Subscription-Key': env.AZURE_SPEECH_KEY,
        'Content-Type': 'application/ssml+xml',
        'X-Microsoft-OutputFormat': type === 'mp3' ? 'audio-24khz-48kbitrate-mono-mp3' : 'ogg-24khz-16bit-mono-opus',
        'User-Agent': 'TEC-Coach'
      },
      body: jorgeSpeechDocument(speechText(text))
    }), mime => audioTypes.has(mime), VOICE_MAX_BYTES);
    if (type === 'mp3' && audio.mime !== 'audio/mpeg') throw failure();
    return storeAudio(audio.buffer, type);
  }

  return {
    async lineStatus() {
      const response = await request('https://messaging.twilio.com/v2/Channels/Senders?Channel=whatsapp&PageSize=100');
      if ([401, 403].includes(response.status)) {
        // The sender listing may be restricted independently of the messaging account.
        // Use only the HTTP result: the account response can contain credentials.
        await response.body?.cancel();
        const account = await request(api + accountPath + '.json');
        await account.body?.cancel();
        if (account.ok) return 'signed-webhook-required';
        if ([401, 403, 404].includes(account.status)) return 'unauthorized';
        throw Object.assign(failure(), { status: account.status });
      }
      if (response.status >= 400 && response.status < 500 && ![408, 429].includes(response.status)) return 'lookup-rejected';
      const info = await json(response);
      const sender = info.senders?.find(item => item.sender_id === from);
      if (!sender) return 'not-registered';
      if (!['ONLINE', 'ONLINE:UPDATING'].includes(sender.status)) return 'offline';
      try {
        const callback = new URL(sender.webhook?.callback_url);
        const hosts = ['totalelitecoaching.com', 'www.totalelitecoaching.com', 'cmwf-crm-api.onrender.com'];
        return callback.protocol === 'https:' && !callback.port && hosts.includes(callback.hostname)
          && callback.pathname === '/webhooks/twilio/whatsapp'
          && (!config.webhookToken || callback.searchParams.get('token') === config.webhookToken)
          && (sender.webhook.callback_method || 'POST').toUpperCase() === 'POST' ? 'online' : 'webhook-pending';
      } catch { return 'webhook-pending'; }
    },
    async audio(media) {
      return readMedia(await download(media), mime => audioTypes.has(mime), VOICE_MAX_BYTES);
    },
    async image(media) { return readMedia(await download(media), mime => imageTypes.has(mime), WA_REFERRAL_IMAGE_MAX_BYTES); },
    async mmsAudio(media) { return readMedia(await download(media), isMmsAudioType, WA_REFERRAL_IMAGE_MAX_BYTES); },
    async mmsImage(media) {
      const photo = await readMedia(await download(media), mime => imageTypes.has(mime) || mime === 'image/jpg', WA_REFERRAL_IMAGE_MAX_BYTES);
      return photo.mime === 'image/jpg' ? { ...photo, mime: 'image/jpeg' } : photo;
    },
    async voice(text) { return speak(text, 'ogg', 12000); },
    async smsVoice(text) { return speak(text, 'mp3', 12000); },
    // La voz de Jorge para la llamada: mp3, con poco tiempo de espera para que Twilio no cuelgue.
    async callVoice(text) { return speak(text, 'mp3', 5000); },
    // Voz de Jorge en vivo para la llamada: μ-law 8 kHz, cada pedazo se manda en cuanto Azure lo produce.
    async streamVoice(text, onChunk, signal) {
      const region = env.AZURE_SPEECH_REGION;
      if (!env.AZURE_SPEECH_KEY || !/^[a-z0-9]+$/.test(region || '')) throw failure();
      const timeout = AbortSignal.timeout(8000);
      const response = await fetcher('https://' + region + '.tts.speech.microsoft.com/cognitiveservices/v1', {
        method: 'POST', redirect: 'error', signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
        headers: { 'Ocp-Apim-Subscription-Key': env.AZURE_SPEECH_KEY, 'Content-Type': 'application/ssml+xml',
          'X-Microsoft-OutputFormat': 'raw-8khz-8bit-mono-mulaw', 'User-Agent': 'TEC-Coach' },
        body: jorgeSpeechDocument(speechText(text))
      });
      if (!response.ok || !response.body) { await response.body?.cancel(); throw failure(); }
      let size = 0;
      for await (const chunk of response.body) {
        size += chunk.length;
        if (size > 4 * 1024 * 1024) throw failure();
        onChunk(chunk);
      }
      if (!size) throw failure();
    },
    // Mensaje con plantilla aprobada por Meta (fuera de la ventana de 24 h). variables: {"1": "...", ...}.
    async template(to, contentSid, variables) {
      if (!/^HX[a-f0-9]{32}$/i.test(contentSid || '')) throw failure();
      const form = new URLSearchParams({ From: from, To: 'whatsapp:+' + to, ContentSid: contentSid, ContentVariables: JSON.stringify(variables) });
      await json(await request(api + accountPath + '/Messages.json', { method: 'POST', body: form }));
    },
    async send(to, text, mediaUrl = null) {
      const form = new URLSearchParams({ From: from, To: 'whatsapp:+' + to });
      if (mediaUrl) form.set('MediaUrl', mediaUrl);
      else form.set('Body', text.slice(0, 1600));
      await json(await request(api + accountPath + '/Messages.json', { method: 'POST', body: form }));
    },
    async sendSms(to, text, mediaUrl) {
      const form = new URLSearchParams({ From: '+' + config.phone, To: to,
        Body: 'TEC Coach: ' + Array.from(text).slice(0, 400).join('') + '\nPara dejar de recibir SMS, responde STOP.',
        ValidityPeriod: '300' });
      if (mediaUrl) form.set('MediaUrl', mediaUrl);
      const message = await json(await request(api + accountPath + '/Messages.json', { method: 'POST', body: form }));
      if (!/^(?:SM|MM)[a-f\d]{32}$/i.test(message.sid || '')) throw failure();
      return message.sid;
    }
  };
}
