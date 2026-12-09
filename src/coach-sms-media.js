import { decodeMmsAudioToPcm } from './coach-team-chat-media.js';
import { pcmToWav } from './coach-voice.js';

export function createCoachSmsResponder({ transport, files, transcribe, knowledge, bindingIsCurrent }) {
  async function attach(owner, result) {
    if (!result?.attachment) return result?.text;
    const mediaUrl = await files.contactAttachment(owner, result.attachment).catch(() => '');
    if (mediaUrl) return { text: result.text, mediaUrl };
    return result.text + ' El adjunto falló. Escribe «Mándame la hoja» para pedirlo otra vez.';
  }
  return async function respond({ media, owner, from, grant = '', text }) {
    if (media?.kind === 'multiple') return 'Envíame una sola foto de la hoja o una nota de voz por mensaje.';
    if (media?.kind === 'unsupported') return 'No pude abrir ese adjunto. Envía una foto JPG o PNG de la hoja, una nota de voz breve o tu pregunta por escrito.';
    if (media?.kind === 'image') {
      if (!files) return 'La lectura de hojas no está disponible ahora. Envíame la foto más tarde.';
      try {
        const photo = await transport.mmsImage(media);
        const result = await files.photo({ owner, photo, message: media.message, format: 'jpg', source: 'sms',
          ...(bindingIsCurrent && { isCurrent: () => bindingIsCurrent(from, owner, grant) }) });
        return attach(owner, result);
      } catch (error) {
        if (error?.code === 'media_too_large') return 'La imagen supera los 5 MB. Envía una foto más ligera de la hoja completa.';
        return 'No pude leer esa foto. Envíame una foto JPG o PNG de la hoja completa, con buena luz.';
      }
    }
    if (media?.kind === 'audio') {
      try {
        const audio = await transport.mmsAudio(media);
        const pcm = await decodeMmsAudioToPcm(audio.buffer, audio.mime);
        text = await transcribe(pcmToWav([pcm]), 'audio/wav');
        if (!text?.trim()) throw new Error('No speech found');
      } catch {
        return 'No pude transcribir esa nota. Prueba con una nota de hasta 90 segundos o escríbeme tu pregunta.';
      }
    }
    const phrase = text.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[¿?¡!.,]/g, ' ').replace(/\s+/g, ' ').trim();
    const requestsReview = /^(?:revisa\w*|corrige\w*|edita\w*)\s+(?:(?:mi|la|esta|esa|ultima)\s+)*(?:hoja|foto|referidos)\b/.test(phrase);
    const requestsSave = /^guard(?:a|ame|ar)\s+(?:(?:mi|la|esta|esa|ultima)\s+)*(?:hoja|foto|referidos)\b/.test(phrase);
    const requestsSheet = /^(?:pdf|manda\w* el archivo|pasa\w* el pdf|envia\w* el pdf)$/.test(phrase) ||
      /\b(?:pdf|archivo|descarg\w*|manda\w*|envia\w*)\b.*\b(?:hoja|referidos|4 en 14)\b/.test(phrase) ||
      /\b(?:hoja|referidos|4 en 14)\b.*\bpdf\b/.test(phrase);
    if (files && (requestsReview || requestsSheet || requestsSave)) {
      const draft = await files.latestPhoto(owner, 'jpg', { save: requestsSave,
        ...(bindingIsCurrent && { isCurrent: () => bindingIsCurrent(from, owner, grant) }) });
      return draft ? attach(owner, draft) : 'Envíame una foto de tu hoja 4 en 14 para leerla y guardarla en TEC.';
    }
    return knowledge({ text, owner, channel: 'sms' });
  };
}
