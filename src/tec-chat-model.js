export const TEC_CHAT_MODEL = 'gpt-6-luna';

// Prueba de Agustín (7-dic-2026): el chat del Coach con GPT-6.1 Terra ($1/$5 por millón, contra $0.10/$0.50 de Luna)
// solo para las cuentas de COACH_TERRA_EMAILS («*» = todos). Mismas reglas de respuestas cortas; todos los demás
// siguen con Luna. Sin la variable no cambia nada.
export const TEC_CHAT_MODEL_TRIAL = 'gpt-6.1-terra';

export function chatModelFor(email, env = process.env) {
  const account = String(email || '').trim().toLowerCase();
  const list = String(env?.COACH_TERRA_EMAILS || '').toLowerCase().split(',').map(value => value.trim()).filter(Boolean);
  if (!account || !(list.includes('*') || list.includes(account))) return TEC_CHAT_MODEL;
  return String(env?.COACH_TRIAL_CHAT_MODEL || TEC_CHAT_MODEL_TRIAL).trim() || TEC_CHAT_MODEL;
}
