export const voiceLeadFields = ["summary", "phone", "email", "address", "project", "status", "next_action", "notes", "details", "source", "date"];
const ORDINALS = ["Primero", "Segundo", "Tercero", "Cuarto"];
const countWords = ["cero", "uno", "dos", "tres", "cuatro"];
const requestedFields = {
  telefono: "phone",
  correo: "email",
  direccion: "address",
  trabajo: "project",
  estado: "status",
  nota: "notes",
  notas: "notes",
  detalle: "details",
  detalles: "details",
  "proximo paso": "next_action",
};
const spokenStatuses = {
  nuevo: "new", nueva: "new", contactado: "contacted", contactada: "contacted",
  cotizado: "quoted", cotizada: "quoted", agendado: "booked", agendada: "booked",
  ganado: "won", ganada: "won", perdido: "lost", perdida: "lost",
};

export const foldSpeech = (value) => value.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase()
  .replace(/[¿?¡!,.;:]/g, " ").trim().replace(/\s+/g, " ");

function spokenText(value, limit) {
  if (typeof value !== "string") return "";
  const clean = value.replace(/https?:\/\/\S+|\bwww\.\S+/gi, "").replace(/[·•|_*#[\]{}<>]+/g, " ")
    .replace(/\s+/g, " ").trim();
  if (clean.length <= limit) return clean;
  return clean.slice(0, limit + 1).replace(/\s+\S*$/, "").slice(0, limit);
}

function spokenPhone(value) {
  const digits = String(value || "").replace(/\D/g, "");
  const local = /^1?(\d{3})(\d{3})(\d{4})$/.exec(digits);
  const groups = local ? local.slice(1) : digits.match(/.{1,3}/g);
  return groups?.map((group) => [...group].join(" ")).join(", ") || "";
}

function spokenEmail(value) {
  return String(value || "").replace(/@/g, " arroba ").replace(/\./g, " punto ")
    .replace(/_/g, " guion bajo ").replace(/-/g, " guion ").replace(/\+/g, " más ");
}

export function voiceEditSummary(lines) {
  return lines.map((line) => {
    if (line.startsWith("Teléfono: ")) return "Teléfono: " + spokenPhone(line.slice("Teléfono: ".length));
    if (line.startsWith("Correo: ")) return "Correo: " + spokenEmail(line.slice("Correo: ".length));
    return line;
  }).join(". ");
}

function namedLeadQuery(message) {
  const phrase = message.normalize("NFC").trim()
    .replace(/^[¿¡]+|[?!.]+$/g, "").replace(/,?\s+por favor$/iu, "").trim();
  const query = /^(?:(?:me )?puedes (?:a )?|quiero )?(?:revisar?|buscar?|consultar?|ver|abrir|abre) (?:el |al )?(lead|lid|link|cliente|prospecto) (?:de |a )?(.+)$/iu.exec(phrase);
  const details = /^(?:quiero (?:ver|saber|revisar)|dame|dime|pásame|muéstrame) (?:(?:el|la|los|las) )?(informaci[oó]n|datos|ficha|tel[eé]fono|correo|direcci[oó]n|trabajo|estado|notas?|detalles?|pr[oó]ximo paso) de (.+)$/iu.exec(phrase);
  const name = (query?.[2] || details?.[2] || "").trim();
  if (!/^[\p{L}]+(?:[’'-][\p{L}]+)*(?: [\p{L}]+(?:[’'-][\p{L}]+)*){0,4}$/u.test(name) ||
      /^(?:el|ella|ese|esa|del|de|la|que|hoy|cliente|lid|link|lead|prospecto|todos|todas)\b/.test(foldSpeech(name)) ||
      (query?.[1].toLowerCase() === "link" && !name.includes(" "))) return null;
  return { action: "find", target: name, field: details ? requestedFields[foldSpeech(details[1])] || "summary" : "summary" };
}

export function voiceFollowup(message) {
  const words = foldSpeech(message).replace(/^(?:ok|okay|okey|bueno|perfecto) /, "").replace(/ por favor$/, "");
  if (/^(?:que|cuales) (?:leads?|solicitudes|prospectos) (?:entraron|llegaron) hoy$/.test(words)) {
    return { action: "list", period: "today" };
  }
  if (/^(?:si )?(?:dime|dame los datos|dame la informacion|continua|sigue)$/.test(words)) {
    return { action: "find", target: "@selected", field: "summary" };
  }
  const change = /^(?:(?:me )?puedes )?(?:marcar?(?:lo|la)?|pon(?:er)?(?:lo|la)?|cambiar?(?:lo|la)?) (?:(?:como|a|en) )?([a-z]+)$/.exec(words);
  if (change && Object.hasOwn(spokenStatuses, change[1])) {
    return { action: "update", target: "@selected", changes: { status: spokenStatuses[change[1]] } };
  }
  const question = /^(?:(?:dame|dime|pasame|muestrame|leeme|quiero (?:saber|ver)) )?(?:(?:la|el|los|las|su) )?(informacion|datos|ficha|telefono|correo|direccion|trabajo|estado|notas?|detalles?|proximo paso)(?: (?:de |sobre )?(.+))?$/.exec(words);
  const reference = (question?.[2] || (question ? "" : words)).replace(/^(?:hablame|dime) (?:de |sobre )/, "");
  const index = /^(?:(?:el|la|del) )?(primero|primer lead|primera|segundo|segunda|tercero|tercer lead|tercera|cuarto|cuarta|opcion uno|opcion dos|opcion tres|opcion cuatro)$/.exec(reference);
  let target;
  if (/^(?:(?:el|del|la|de la) )?(?:(?:lead|cliente|solicitud|prospecto) )?que (?:llego|entro) hoy$/.test(reference)) {
    target = "@today";
  } else if (index) {
    const order = /primer|uno/.test(index[1]) ? 1 : /segund|dos/.test(index[1]) ? 2 : /tercer|tres/.test(index[1]) ? 3 : 4;
    target = "@" + order;
  } else if ((question && !reference) ||
    /^(?:el|ella|de el|de ella|ese|esa|ese lead|el lead|ese cliente|el cliente|esa solicitud|ese mismo|el mismo|la misma)$/.test(reference)) {
    target = "@selected";
  }
  return target ? { action: "find", target, field: requestedFields[question?.[1]] || "summary" } : namedLeadQuery(message);
}

export function voiceLeadList(leads, { today = false, choose = false, more = false } = {}) {
  if (!leads.length) return today ? "No encontré leads de hoy." : "No encontré leads que coincidan.";
  const items = leads.map((lead, index) => {
    const name = spokenText(lead.fullName, 45) || "Cliente sin nombre";
    const job = spokenText(lead.projectType, 40);
    const place = spokenText(lead.location, 25);
    return [leads.length > 1 ? ORDINALS[index] : "", name, job, place].filter(Boolean).join(", ");
  }).join(". ");
  if (leads.length === 1) return (today ? "Hoy entró un lead. " : "Encontré un lead. ") + items + ".";
  const intro = choose || !today ? "Encontré " : "Hoy encontré ";
  const count = more ? "más de cuatro leads. Estos son los cuatro más recientes" : countWords[leads.length] + " leads";
  return intro + count + ". " + items + ". ¿Cuál quieres revisar?";
}

export function voiceLeadDetails(lead, field, { labelStatus, formatDate, sourceLabel, note }) {
  const name = spokenText(lead.fullName, 80) || "El cliente";
  const status = labelStatus(lead.status);
  const fields = {
    phone: spokenPhone(lead.phone || lead.phoneDisplay),
    email: spokenEmail(lead.email),
    address: spokenText(lead.addressLine || lead.location, 145),
    project: spokenText(lead.projectType, 110),
    status,
    next_action: spokenText(lead.nextAction, 140),
    notes: spokenText(note, 180),
    details: spokenText(lead.details, 180),
    source: spokenText(sourceLabel(lead), 100),
    date: spokenText(formatDate(lead.createdAt), 80),
  };
  const labels = {
    phone: "Teléfono", email: "Correo", address: "Dirección", project: "Trabajo solicitado", status: "Estado",
    next_action: "Próximo paso", notes: "Última nota", details: "Detalles del trabajo", source: "Origen", date: "Fecha de entrada",
  };
  if (Object.hasOwn(labels, field)) {
    return fields[field] ? name + ". " + labels[field] + ": " + fields[field] + "." : "No tengo ese dato registrado para " + name + ".";
  }
  const place = spokenText(lead.location, 65);
  return [
    name,
    [fields.project, place && "en " + place].filter(Boolean).join(" "),
    status && "Está como " + status.toLowerCase(),
    fields.next_action && "Próximo paso: " + fields.next_action,
    !fields.next_action && fields.details,
  ].filter(Boolean).join(". ") + ".";
}
