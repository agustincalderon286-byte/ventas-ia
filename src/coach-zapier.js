// Zapier para el Coach (experimento de Agustín, COACH_ZAPIER_EMAILS). Zapier conecta miles de aplicaciones;
// su servidor MCP deja que el Coach use las acciones que el dueño de la cuenta eligió en mcp.zapier.com.
// La dirección del servidor (COACH_ZAPIER_MCP_URL) y la clave (COACH_ZAPIER_MCP_TOKEN, si Zapier la da aparte)
// son secretas: solo viven en Render y nunca se muestran. OpenAI llama a Zapier directamente.
const emails = value => String(value || '').toLowerCase().split(',').map(item => item.trim()).filter(Boolean);

export function zapierConfig(env) {
  let url = '';
  try {
    const parsed = new URL(String(env.COACH_ZAPIER_MCP_URL || '').trim());
    // Solo servidores de Zapier por https: una dirección equivocada no manda nada a otro lado.
    if (parsed.protocol === 'https:' && /(^|\.)zapier\.com$/.test(parsed.hostname) && !parsed.username && !parsed.password) url = parsed.href;
  } catch {}
  return { url, token: String(env.COACH_ZAPIER_MCP_TOKEN || '').trim(), emails: emails(env.COACH_ZAPIER_EMAILS) };
}

export function zapierAllowed(config, email) {
  return Boolean(config?.url) && config.emails.includes(String(email || '').toLowerCase());
}

// La herramienta MCP para la API de OpenAI. Sin aprobación por llamada (el ciclo del Coach no tiene ese paso):
// por eso en Zapier solo deben quedar activas las acciones que el dueño acepta que el Coach haga.
export function zapierTool(config) {
  return { type: 'mcp', server_label: 'zapier', server_description: 'Acciones de Zapier que el vendedor activó en su cuenta.',
    server_url: config.url, require_approval: 'never', ...(config.token && { headers: { Authorization: 'Bearer ' + config.token } }) };
}

export const zapierNote = 'Tienes Zapier conectado (herramientas del servidor «zapier»): úsalo solo cuando el vendedor pida algo de una aplicación ' +
  'que no tienes con tus otras herramientas. Antes de una acción que envía, publica, paga o borra algo, dile exactamente qué vas a hacer y ' +
  'espera a que te diga que sí en su siguiente mensaje. Nunca escribas a clientes por WhatsApp ni confirmes citas por ellos.';
