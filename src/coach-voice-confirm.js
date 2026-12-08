// Confirmar diciendo «sí» (decisión de Agustín, 7-dic-2026): además del botón, un «sí» claro confirma la ÚLTIMA propuesta
// que el Coach le leyó (cita, nota, ficha de un cliente), por escrito o en la llamada. Así funciona sin mirar la pantalla.
// Lo decide esta regla, no la inteligencia artificial (pendiente U5 de la auditoría): solo cuenta un «sí» limpio.
// «sí, pero a las 2», «espera», «no», o cualquier dato nuevo NO confirma: se corrige o se pregunta.
const fold = text => String(text || '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase()
  .replace(/[¿?¡!.,;:"«»()]+/g, ' ').replace(/\s+/g, ' ').trim();

const YES = new Set(['si', 'sip', 'simon', 'claro', 'claro que si', 'correcto', 'exacto', 'dale', 'adelante', 'ok', 'okay', 'okey', 'va', 'sale', 'de acuerdo',
  'hazlo', 'esta bien', 'todo bien', 'asi', 'asi esta bien', 'perfecto', 'listo', 'por favor', 'porfa', 'ya', 'confirmo', 'yes']);
const ACTIONS = /^(?:confirm(?:a|o|ar|ala|alo|alas|alos|ame(?:la|lo)?)|agend(?:a|ala|alo|ar|amela|amelo)|guard(?:a|ala|alo|ar|amela|amelo)|anot(?:a|ala|alo|ar)|envi(?:a|ala|alo|ar)|mand(?:a|ala|alo|ar)|reserv(?:a|ala|alo|ar)|hazlo|hazla|actualiza(?:la|lo)?|registra(?:la|lo)?)$/;
const FILLER = new Set(['si', 'ya', 'por', 'favor', 'porfa', 'porfavor', 'coach', 'jorge', 'todo', 'eso', 'asi', 'esta', 'bien', 'claro', 'dale', 'adelante',
  'ok', 'okay', 'va', 'sale', 'perfecto', 'listo', 'correcto', 'exacto', 'de', 'acuerdo', 'que', 'la', 'lo', 'las', 'los', 'cita', 'nota', 'ficha', 'propuesta']);
const NEVER = /\b(?:no|nada|nunca|pero|espera|esperate|aguanta|cambia|cambiale|corrige|mejor|otro|otra|antes|despues|en vez|cancela|borra|tampoco|aun no|todavia no)\b|\d/;

export function explicitYes(text) {
  const q = fold(text);
  if (!q || q.length > 60 || NEVER.test(q)) return false;
  if (YES.has(q)) return true;
  const words = q.split(' ');
  // Toda palabra tiene que ser de confirmación o relleno, y al menos una tiene que confirmar.
  let confirms = false;
  for (const word of words) {
    if (ACTIONS.test(word) || ['si', 'sip', 'simon', 'claro', 'dale', 'adelante', 'ok', 'okay', 'correcto', 'exacto', 'perfecto', 'listo', 'confirmo', 'hazlo'].includes(word)) confirms = true;
    else if (!FILLER.has(word)) return false;
  }
  return confirms;
}

// «No», «no lo guardes», «cancela», «olvídalo»: descarta la propuesta, sin guardar nada.
export function explicitNo(text) {
  const q = fold(text);
  if (!q || q.length > 60) return false;
  return /^(?:no|nop|nel|nah|no gracias|no lo guardes|no la guardes|no guardes nada|no la agendes|no lo agendes|cancela(?:la|lo)?|cancelalo todo|olvidalo|olvidala|dejalo|dejala|asi no|mejor no|no todavia|todavia no)$/.test(q);
}
