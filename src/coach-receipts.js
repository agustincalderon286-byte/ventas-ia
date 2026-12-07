// Comprobante de una acción del Coach que un servicio (Google Sheets, Calendar o Gmail) confirmó de verdad.
// Regla del producto: el Coach solo dice «ya quedó» con comprobante. Un comprobante necesita tres datos:
//   · identificador: lo que el servicio devolvió (fila de la hoja, referencia de la cita, mensaje de Gmail)
//   · fecha: el momento en que quedó confirmado
//   · contacto: la persona de la que trata
// Si falta cualquiera, no hay comprobante y la acción se informa como no comprobada, con su motivo.
// El folio que ve el vendedor se deriva del identificador; el identificador mismo no se muestra.
import {createHash} from 'node:crypto';

const done = {note:'Nota guardada',add:'Alta guardada',appointment:'Cita agendada',move:'Cita movida',cancel:'Cita borrada',
  result:'Resultado guardado',email:'Correo enviado',crm:'Ficha actualizada'};
// Cómo se dice que algo NO se hizo, según la acción.
const notDone = {note:'No se guardó la nota.',add:'No se guardó el alta.',appointment:'No se agendó la cita.',move:'No se movió la cita.',
  cancel:'No se borró la cita.',result:'No se guardó el resultado.',email:'No se envió el correo.',crm:'No se actualizó la ficha.'};
const line = (value,max) => String(value ?? '').replace(/[\p{Cc}\p{Cf}]+/gu,' ').replace(/\s+/g,' ').trim().slice(0,max);
const folioPattern = /^TEC-[0-9A-F]{6}$/;

export const receiptKinds = Object.freeze(Object.keys(done));

// proof: el identificador que devolvió el servicio. El mismo guardado da siempre el mismo folio,
// así que repetir una confirmación no produce un comprobante distinto.
export function makeReceipt({kind,contact,proof,where='',at} = {}) {
  const person=line(contact,130), evidence=line(proof,400), time=Number(at);
  if (!Object.hasOwn(done,kind) || !person || !evidence || !Number.isFinite(time) || time<=0) return null;
  const folio='TEC-'+createHash('sha256').update([kind,evidence,person].join('\n')).digest('hex').slice(0,6).toUpperCase();
  return {folio,kind,contact:person,where:line(where,130),at:new Date(time).toISOString()};
}

export function validReceipt(receipt) {
  return Boolean(receipt && folioPattern.test(receipt.folio || '') && Object.hasOwn(done,receipt.kind) &&
    line(receipt.contact,130) && Number.isFinite(Date.parse(receipt.at)));
}

// «Comprobante TEC-4F2A9C · Nota guardada · Luz Pérez · 4 en 14, fila 7 · 6 dic 2026, 8:14 p. m.»
export function receiptLine(receipt, zone='America/Chicago') {
  if (!validReceipt(receipt)) return '';
  let when;
  try { when=new Intl.DateTimeFormat('es-US',{dateStyle:'medium',timeStyle:'short',timeZone:zone}).format(new Date(receipt.at)); }
  catch { when=new Intl.DateTimeFormat('es-US',{dateStyle:'medium',timeStyle:'short',timeZone:'America/Chicago'}).format(new Date(receipt.at)); }
  return ['Comprobante '+receipt.folio,done[receipt.kind],receipt.contact,receipt.where,when].filter(Boolean).join(' · ');
}

export function notDoneLabel(kind) {
  return notDone[kind] || 'No se completó.';
}

// La voz y el teléfono reciben la respuesta escrita del Coach: esta es la señal de que algo quedó hecho.
export const receiptMark = /Comprobante TEC-[0-9A-F]{6}\b/;
