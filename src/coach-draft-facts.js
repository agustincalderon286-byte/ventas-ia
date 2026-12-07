// Revisor de borradores: un mensaje que el Coach prepara en nombre del vendedor solo puede llevar datos que el
// vendedor dio o que salieron de sus cuentas en esta conversación. Este módulo no usa IA: compara el borrador
// con esa evidencia y devuelve lo que el borrador afirma sin respaldo, para que el Coach lo quite o lo pregunte.
//
// Qué revisa:
//   · hora            «a las 4», «5:30 pm»
//   · día             «mañana», «el jueves», «10 de diciembre», y la parte del día («por la tarde»)
//   · dinero          «$1,299», «20 %», «15 dólares»
//   · tiempo          «llego en 15 minutos»
//   · situación       «ya voy en camino», «hay tráfico», «ya llegué», una excusa («por la lluvia»)
//   · canal           «te llamo», «paso a tu casa», «por WhatsApp», «por correo»
//   · promesa         «gratis», «descuento», «garantía», «sin intereses»
//
// said: lo que dijo el vendedor (este mensaje y los anteriores de la conversación).
// channel: dónde más puede haberse acordado el canal (lo que el Coach le contestó antes, o el canal del propio borrador).
// seen: lo que leyeron las herramientas en sus cuentas y lo que el Coach ya le contestó.
// La situación del vendedor («voy en camino», «hay tráfico») solo vale si la dijo él: no sale de sus cuentas.

const fold = value => String(value ?? '').normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();
const hourWords = { una: 1, uno: 1, dos: 2, tres: 3, cuatro: 4, cinco: 5, seis: 6, siete: 7, ocho: 8, nueve: 9, diez: 10, once: 11, doce: 12 };
const hourWord = Object.keys(hourWords).join('|');
const months = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto', 'septiembre', 'octubre', 'noviembre', 'diciembre'];
const weekdays = ['domingo', 'lunes', 'martes', 'miercoles', 'jueves', 'viernes', 'sabado'];

// Horas como minutos en reloj de 12 horas: «5 pm», «17:00» y «las cinco» son la misma hora.
function clockTimes(text) {
  const found = new Set();
  const add = (hour, minute = 0) => {
    const h = Number(hour), m = Number(minute);
    if (Number.isInteger(h) && h >= 0 && h <= 24 && Number.isInteger(m) && m >= 0 && m < 60) found.add((h % 12) * 60 + m);
  };
  const extra = word => (word === 'media' ? 30 : word === 'cuarto' ? 15 : 0);
  for (const hit of text.matchAll(/(?<![\d-])(\d{1,2}):(\d{2})(?![\d:])/g)) add(hit[1], hit[2]);
  for (const hit of text.matchAll(/(?<![\d:$.,])(\d{1,2})(?: y (media|cuarto))?\s?(?:a\.?\s?m\b\.?|p\.?\s?m\b\.?)/g)) add(hit[1], extra(hit[2]));
  // «a las 4», «después de las cinco», «la una y media». Un número seguido de una cosa («las 2 ollas», «para las dos familias») no es una hora.
  const tail = '(?:(?: y (media|cuarto))|(?= (?:de la |de |del |en punto|o |y |a |[ap]\\.? ?m|hrs?\\b|horas?\\b|para |por |en |si |te |le |nos |como |mas |aprox|con |cuando |que )|[.,;:!?)»"]|\\s*$))';
  const spoken = new RegExp('\\b(?:las|la) (\\d{1,2}|' + hourWord + ')\\b(?!:\\d| ?(?:%|por ciento))' + tail, 'g');
  for (const hit of text.matchAll(spoken)) add(hourWords[hit[1]] ?? hit[1], extra(hit[2]));
  // Con «a las», «desde las» o «después de las» delante, es una hora venga lo que venga después («a las 4 paso»).
  const anchored = new RegExp('\\b(?:a|desde|hasta|tipo|como a|antes de|despues de|a partir de|entre) (?:las|la) (\\d{1,2}|' + hourWord + ')\\b(?!:\\d| ?(?:%|por ciento))(?: y (media|cuarto))?', 'g');
  for (const hit of text.matchAll(anchored)) add(hourWords[hit[1]] ?? hit[1], extra(hit[2]));
  if (/\b(?:al )?mediodia\b|\bmedianoche\b/.test(text)) add(12, 0);
  return found;
}

function civil(now, zone) {
  let parts;
  try { parts = new Intl.DateTimeFormat('en-CA', { timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(new Date(now)); }
  catch { parts = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Chicago', year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(new Date(now)); }
  const part = key => Number(parts.find(item => item.type === key).value);
  return Date.UTC(part('year'), part('month') - 1, part('day'));
}
const iso = at => new Date(at).toISOString().slice(0, 10);
const DAY = 86400000;

// Días mencionados, como fechas AAAA-MM-DD. Un día de la semana puede ser el de esta semana o el de la siguiente.
function dayMentions(text, now, zone) {
  const today = civil(now, zone), found = new Set();
  if (/\bhoy\b|\besta (?:tarde|noche|manana)\b|\bahorita\b|\ben un rato\b|\bal rato\b/.test(text)) found.add(iso(today));
  if (/\bpasado manana\b/.test(text)) found.add(iso(today + 2 * DAY));
  // «por la mañana» es una parte del día; «mañana» sola o «mañana por la tarde» es el día siguiente.
  if (/(?<!\b(?:la|esta|de la|por la|en la|cada|toda la|buena) )\bmanana\b/.test(text.replace(/\bpasado manana\b/g, ' '))) found.add(iso(today + DAY));
  for (const [index, name] of weekdays.entries()) {
    if (!new RegExp('\\b' + name + '\\b').test(text)) continue;
    const ahead = (index - new Date(today).getUTCDay() + 7) % 7;
    found.add(iso(today + ahead * DAY)); found.add(iso(today + (ahead + 7) * DAY));
  }
  const year = new Date(today).getUTCFullYear();
  const dated = (month, day, y = year) => {
    let at = Date.UTC(y, month, day);
    if (new Date(at).getUTCDate() !== day) return;
    if (y === year && at < today - DAY) at = Date.UTC(year + 1, month, day);
    found.add(iso(at));
  };
  for (const hit of text.matchAll(new RegExp('\\b(\\d{1,2}) de (' + months.join('|') + ')(?: (?:de|del) (\\d{4}))?', 'g'))) dated(months.indexOf(hit[2]), Number(hit[1]), hit[3] ? Number(hit[3]) : year);
  for (const hit of text.matchAll(/\b(\d{4})-(\d{2})-(\d{2})\b/g)) dated(Number(hit[2]) - 1, Number(hit[3]), Number(hit[1]));
  for (const hit of text.matchAll(/(?<![\d/])(\d{1,2})\/(\d{1,2})(?:\/(\d{2,4}))?(?![\d/])/g)) {
    // El equipo escribe día/mes; en un mensaje al cliente también puede ir mes/día. Se aceptan las dos lecturas.
    const a = Number(hit[1]), b = Number(hit[2]), y = hit[3] ? (hit[3].length === 2 ? 2000 + Number(hit[3]) : Number(hit[3])) : year;
    if (b >= 1 && b <= 12) dated(b - 1, a, y);
    if (a >= 1 && a <= 12) dated(a - 1, b, y);
  }
  // «el 15», «el día 15»: el próximo día 15.
  for (const hit of text.matchAll(/\bel (?:dia )?(\d{1,2})\b(?! ?(?:de|%|por ciento|:|\/|[ap]\.? ?m|minutos|horas|anos|pulgadas|piezas|dolares))/g)) {
    const day = Number(hit[1]), base = new Date(today);
    if (day < 1 || day > 31) continue;
    const month = base.getUTCMonth() + (day < base.getUTCDate() ? 1 : 0);
    dated(month % 12, day, year + Math.floor(month / 12));
  }
  return found;
}
// Fechas que el vendedor dio de forma relativa («en ocho días», «la otra semana»): no se pueden comparar una a una.
const looseDay = /\ben (?:\d+|un|dos|tres|cuatro|cinco|seis|siete|ocho|quince) dias?\b|\b(?:proxima|otra|siguiente|entrante) semana\b|\bsemana (?:que viene|entrante|proxima)\b|\ben (?:una|dos|tres|\d+) semanas?\b|\bfin de (?:semana|mes)\b|\bquincena\b|\bproximo mes\b|\bmes que viene\b/;
const looseTime = /\ben (?:una|media|dos|tres|\d+) (?:horas?|minutos?)\b|\bdentro de\b|\ben un rato\b|\bal rato\b|\bahorita\b|\ben punto\b/;

const partOfDay = /\b(?:por|en|de|a) la (manana|tarde|noche)\b|\besta (manana|tarde|noche)\b|\b(mediodia)\b/g;
function partsOfDay(text) {
  const found = new Set();
  for (const hit of text.matchAll(partOfDay)) found.add(hit[1] || hit[2] || hit[3]);
  return found;
}

const numberOf = raw => Number(String(raw).replace(/,(?=\d{3}\b)/g, '').replace(',', '.'));
function amounts(text) {
  const found = [];
  for (const hit of text.matchAll(/\$\s?(\d[\d,]*(?:\.\d+)?)/g)) found.push({ value: numberOf(hit[1]), text: hit[0].trim() });
  for (const hit of text.matchAll(/(?<![\d$.,])(\d[\d,]*(?:\.\d+)?)\s?(?:dolares|dlls?|usd|pesos)\b/g)) found.push({ value: numberOf(hit[1]), text: hit[0].trim() });
  for (const hit of text.matchAll(/(?<![\d$.,])(\d+(?:\.\d+)?)\s?(?:%|por ciento)/g)) found.push({ value: numberOf(hit[1]), text: hit[0].trim() });
  return found;
}
function durations(text) {
  const found = [];
  for (const hit of text.matchAll(/(?<![\d$.,:])(\d{1,3})\s?(?:minutos?|min\b|horas?)/g)) found.push({ value: Number(hit[1]), text: hit[0].trim() });
  return found;
}
const smallNumbers = { un: 1, una: 1, uno: 1, dos: 2, tres: 3, cuatro: 4, cinco: 5, seis: 6, siete: 7, ocho: 8, nueve: 9, diez: 10, quince: 15, veinte: 20, treinta: 30, cuarenta: 40, cuarenta_y_cinco: 45, media: 30 };
function allNumbers(text) {
  const found = new Set();
  for (const hit of text.matchAll(/\d[\d,]*(?:\.\d+)?/g)) { const value = numberOf(hit[0]); if (Number.isFinite(value)) found.add(value); }
  for (const [word, value] of Object.entries(smallNumbers)) if (new RegExp('\\b' + word.replaceAll('_', ' ') + '\\b').test(text)) found.add(value);
  return found;
}

// Una frase del vendedor que niega o pone en duda («no sé si hay tráfico», «todavía no salgo») no respalda la afirmación.
const doubt = '(?:no se si|no se|sin saber si|quien sabe si|a ver si|no creo que|no hay|no habia|sin|todavia no|aun no|ya no|no he|no estoy|no voy|no)';
const backed = (said, word) => new RegExp('\\b' + word).test(said) && !new RegExp('\\b' + doubt + '\\b[^.,;:!?]{0,30}\\b' + word).test(said);

const situations = [
  { name: 'que ya vas en camino', draft: /\b(?:en|de) camino\b|\b(?:voy|vamos|ando|estoy|estamos) (?:ya )?(?:para alla|saliendo|llegando)\b|\bya sali(?:mos)?\b|\b(?:voy|vamos) saliendo\b|\bya voy\b/,
    proof: said => (backed(said, 'camino') || backed(said, 'para alla') || backed(said, 'saliendo') || backed(said, 'sali\\b') || backed(said, 'salimos')) &&
      !/\b(?:sigo|todavia estoy|aun estoy|estoy) en (?:mi |la )?casa\b|\bno he salido\b|\bno salgo\b/.test(said) },
  { name: 'que hay tráfico', draft: /\btrafico\b/, proof: said => backed(said, 'trafico') },
  { name: 'que ya llegaste', draft: /\bya llegue\b|\bya llegamos\b|\b(?:estoy|estamos) (?:aqui )?(?:afuera|en la puerta|en tu puerta|en su puerta)\b/,
    proof: said => backed(said, 'llegue') || backed(said, 'llegamos') || backed(said, 'afuera') || backed(said, 'puerta') },
  ...['accidente', 'lluvia', 'nieve', 'clima', 'llanta', 'ponch', 'emergencia', 'doctor', 'hospital', 'enferm', 'descompus'].map(word => ({
    name: 'el motivo («' + word + '»)', draft: new RegExp('\\b' + word), proof: (said, seen) => backed(said, word) || new RegExp('\\b' + word).test(seen) }))
];

const channels = [
  { name: 'una llamada', draft: /\b(?:te|le|les) (?:llamo|llamare|llamamos|marco|marcare|hablo|hablare)\b|\b(?:llamarte|llamarle|marcarte|marcarle)\b|\b(?:una|la|tu|su) llamada\b/, proof: /\bllam|\bmarc|\btelefon|\bhabl(?:o|ar|e)\b/ },
  { name: 'una visita', draft: /\b(?:paso|pasare|pasamos|pasar) (?:a|por)\b|\b(?:paso|pasare|pasamos)(?: \w+){1,4}? a (?:tu|su) (?:casa|domicilio|negocio|trabajo)\b|\b(?:llego|llegamos|estare|estaremos) (?:a|en) (?:tu|su) (?:casa|domicilio|negocio)\b|\b(?:te|le|los|las) visit|\b(?:voy|vamos|ire|iremos) a (?:tu|su) casa\b/, proof: /\bvisit|\bpas(?:o|ar|e|are|amos)\b|\bdemo|\bcita\b|\b(?:voy|ir|vamos) (?:a|con)\b|\bverl|\bvernos|\bexhibidor/ },
  { name: 'WhatsApp', draft: /\bwhats ?app\b|\bwasap\b/, proof: /\bwhats ?app\b|\bwasap\b/ },
  { name: 'un correo', draft: /\b(?:por|un|el|tu|su) (?:correo|email|mail)\b/, proof: /\bcorreo\b|\bemail\b|\bmail\b/ }
];

const promises = [
  ['gratis', /\bgratis\b|\bsin costo\b|\bde cortesia\b/], ['un regalo', /\bregal/], ['un descuento', /\bdescuent|\brebaj/],
  ['una promoción', /\bpromocion|\boferta\b/], ['la garantía', /\bgarantia/], ['sin intereses', /\bsin interes/],
  ['un crédito aprobado', /\b(?:credito|financiamiento) (?:ya )?aprobad|\bpreaprobad/]
];
// Regla del equipo: nunca prometer ingresos. No depende de lo que haya dicho el vendedor.
const income = /\b(?:ganar|ganaras|ganes|ganando|generar|generes)\b[^.!?]{0,40}(?:\$|\d|\bdinero\b|\bdolares\b|\bingresos?\b)|\bingresos? (?:extra|adicional(?:es)?|seguros?|garantizados?|de \$?\d)|\bdinero extra\b/;

const ask = {
  hora: 'la hora', dia: 'el día', dinero: 'el precio o la cantidad', tiempo: 'cuánto tiempo', situacion: 'qué está pasando de verdad',
  canal: 'por dónde será (llamada, mensaje o visita)', promesa: 'si eso se le puede ofrecer',
  regla: 'cómo decirlo sin prometer ingresos (regla del equipo)'
};

const list = items => (items.length > 1 ? items.slice(0, -1).join(', ') + ' y ' + items.at(-1) : items[0] || '');

// Devuelve la lista de datos del borrador que no tienen respaldo. Lista vacía: el borrador no inventa nada.
export function draftProblems(draft, { said = '', seen = '', channel = '', now = Date.now(), zone = 'America/Chicago' } = {}) {
  const text = fold(draft), own = fold(said), all = own + '\n' + fold(seen);
  const problems = [], push = (dato, texto) => { if (!problems.some(item => item.dato === dato && item.texto === texto)) problems.push({ dato, texto }); };

  const knownTimes = clockTimes(all);
  if (!looseTime.test(own)) for (const minute of clockTimes(text)) if (!knownTimes.has(minute)) push('hora', (Math.floor(minute / 60) || 12) + ':' + String(minute % 60).padStart(2, '0'));

  const knownDays = dayMentions(all, now, zone);
  // «Hoy» va implícito en un aviso: no se pide. Los demás días sí tienen que venir del vendedor o de sus cuentas.
  const today = iso(civil(now, zone));
  const draftDays = dayMentions(text, now, zone);
  if (!looseDay.test(own)) for (const day of draftDays) {
    // De las dos fechas posibles de un día de la semana se informa una sola.
    if (day === today || draftDays.has(iso(Date.parse(day) - 7 * DAY))) continue;
    // Un día de la semana da dos fechas posibles: basta con que una coincida.
    if (!knownDays.has(day) && ![...draftDays].some(other => other !== day && knownDays.has(other) && Math.abs(Date.parse(other) - Date.parse(day)) === 7 * DAY)) push('dia', day);
  }
  const knownParts = partsOfDay(all);
  // Preguntarle al cliente «¿por la mañana o por la tarde?» es darle a elegir, no afirmar un dato.
  for (const part of partsOfDay(text.replace(/¿[^?]*\?/g, ' '))) if (!knownParts.has(part) && !knownTimes.size) push('dia', 'por la ' + part);

  const knownNumbers = allNumbers(all);
  for (const amount of amounts(text)) if (!knownNumbers.has(amount.value)) push('dinero', amount.text);
  for (const span of durations(text)) if (!knownNumbers.has(span.value)) push('tiempo', span.text);

  for (const situation of situations) if (situation.draft.test(text) && !situation.proof(own, fold(seen))) push('situacion', situation.name);
  // El canal lo decide el vendedor: no se toma de los nombres de las columnas de su hoja ni de otros datos leídos.
  const spoken = own + '\n' + fold(channel);
  for (const item of channels) if (item.draft.test(text) && !item.proof.test(spoken)) push('canal', item.name);
  for (const [name, pattern] of promises) if (pattern.test(text) && !pattern.test(all)) push('promesa', name);
  if (income.test(text)) push('regla', 'promete ingresos');
  return problems;
}

// Texto para el Coach (el modelo): qué quitar o preguntar antes de volver a preparar el borrador.
export function draftProblemNote(problems) {
  const kinds = [...new Set(problems.map(item => item.dato))];
  const detail = problems.slice(0, 6).map(item => item.dato + ': ' + item.texto).join('; ');
  return 'El borrador afirma datos que el vendedor no dio y que no salieron de sus cuentas en esta conversación (' + detail + '). ' +
    'No los inventes ni los supongas. Si el dato está en su ficha o en su agenda, léelo primero con la herramienta y vuelve a preparar el mensaje. ' +
    'Si no, pregúntale al vendedor ' + list(kinds.map(kind => ask[kind])) + ' en una sola pregunta corta, o prepara el mensaje sin ese dato.';
}

// Pregunta directa para el vendedor, cuando no hay un modelo que la redacte.
export function draftProblemQuestion(problems) {
  const kinds = [...new Set(problems.map(item => item.dato))];
  return 'Para no inventar nada en el mensaje, me falta que me digas ' + list(kinds.map(kind => ask[kind])) + '. ¿Me lo dices, o lo preparo sin ese dato?';
}
