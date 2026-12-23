const id = (name) => document.getElementById(name);
const form = id("estimado");
const list = id("opciones");
const leadId = new URLSearchParams(location.search).get("lead") || "";
const base = "/api/metalworks-crm/leads/" + encodeURIComponent(leadId) + "/estimate-options";
const displayMoney = new Intl.NumberFormat("es-US", { style: "currency", currency: "USD" });
let proposals = [];
let customer = {};
let current = null;
let dirty = false;
let busy = false;

function element(tag, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

function say(text, error = false) {
  id("mensaje").textContent = text;
  id("mensaje").dataset.error = String(error);
}

async function request(suffix = "", body) {
  const response = await fetch(base + suffix, {
    cache: "no-store",
    ...(body && { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }),
  });
  const result = await response.json();
  if (!response.ok) throw Error(result.error || "No pude completar la operación.");
  return result;
}

function button(text, onClick) {
  const node = element("button", text);
  node.type = "button";
  node.addEventListener("click", onClick);
  return node;
}

function inputField(title, name, value = "", { max, number = false, multiline = false, required = false } = {}) {
  const label = element("label", title);
  const input = element(multiline ? "textarea" : "input");
  input.name = name;
  input.value = value;
  input.required = required;
  if (multiline) input.rows = 3;
  if (max) input.maxLength = max;
  if (number) input.inputMode = "decimal";
  label.append(input);
  return label;
}

function stageChanged() {
  dirty = true;
  id("ver-cliente").hidden = true;
  id("copiar").hidden = true;
  id("vista-previa").hidden = true;
  say("Cambios sin guardar. Guarda el borrador para actualizar la vista previa.");
  id("pdf").removeAttribute("src");
  id("enviar").disabled = true;
  refreshLabels();
}

function addItem(container, data = {}) {
  const item = element("div");
  item.className = "item";
  item.append(
    inputField("Descripción", "itemDescription", data.description, { max: 1600, required: true, multiline: true }),
    inputField("Cantidad", "quantity", String(data.quantity ?? 1), { number: true, required: true }),
    inputField("Precio unitario", "unitPrice", data.unitCents == null ? (data.unitPrice ?? "") : (data.unitCents / 100).toFixed(2), { number: true, required: true }),
    button("Quitar", () => {
      if (container.children.length <= 1) return;
      item.remove();
      stageChanged();
    }),
  );
  container.append(item);
}

function draftCard(option = {}) {
  const card = element("article");
  card.className = "card";
  const head = element("header");
  const heading = element("h2");
  const remove = button("Quitar opción", () => {
    if (list.children.length <= 1) return;
    card.remove();
    stageChanged();
  });
  remove.dataset.removeOption = "";
  const duplicate = button("Duplicar opción", () => {
    if (cards().length >= 8) return say("Cada propuesta admite hasta 8 opciones.", true);
    const copy = draftCard(readCard(card));
    list.append(copy);
    stageChanged();
    const title = copy.querySelector('[name="title"]');
    title.focus();
    title.select();
  });
  head.append(heading, duplicate, remove);
  const items = element("div");
  items.className = "items";
  for (const data of option.items?.length ? option.items : [{}]) addItem(items, data);
  const footer = element("footer");
  const total = element("strong");
  footer.append(
    button("Agregar partida", () => {
      if (items.children.length >= 50) return say("Cada opción admite hasta 50 partidas.", true);
      addItem(items);
      stageChanged();
    }),
    total,
  );
  card.append(
    head,
    inputField("Nombre de la opción", "title", option.title, { max: 100, required: true }),
    inputField("Enlace 3D opcional · URL pública HTTPS", "visualUrl", option.visualUrl, { max: 2048 }),
    inputField("Alcance del trabajo", "description", option.description, { max: 12000, multiline: true, required: true }),
    inputField("Exclusiones y condiciones", "exclusions", option.exclusions, { max: 8000, multiline: true }),
    inputField("Garantía para el cliente", "warranty", option.warranty, { max: 4000, multiline: true }),
    items, footer,
  );
  return card;
}

const value = (node, name) => node.querySelector(`[name="${name}"]`).value;
const cards = () => Array.from(list.children);
const lineItems = (card) => Array.from(card.querySelectorAll(".item")).map(item => ({
  description: value(item, "itemDescription"), quantity: value(item, "quantity"), unitPrice: value(item, "unitPrice"),
}));

function readCard(card) {
  return {
    title: value(card, "title"), visualUrl: value(card, "visualUrl"), description: value(card, "description"),
    exclusions: value(card, "exclusions"), warranty: value(card, "warranty"), items: lineItems(card),
  };
}

function refreshLabels() {
  id("resumen").hidden = false;
  id("comparar").replaceChildren();
  cards().forEach((card, index) => {
    card.querySelector("h2").textContent = "Opción " + String.fromCharCode(65 + index);
    card.querySelector("[data-remove-option]").disabled = cards().length < 2;
    const cents = lineItems(card).reduce((sum, item) => {
      const quantity = Number(item.quantity);
      const price = Number(item.unitPrice);
      const lineTotal = Math.round(Math.round(quantity * 1000) * Math.round(price * 100) / 1000);
      return sum + (Number.isFinite(lineTotal) ? lineTotal : 0);
    }, 0);
    const amount = displayMoney.format(cents / 100);
    card.querySelector("footer strong").textContent = amount;
    const row = element("div");
    const jump = button(String.fromCharCode(65 + index) + " · " + (value(card, "title") || "Sin nombre"),
      () => card.scrollIntoView({ block: "start" }));
    row.append(jump, element("strong", amount));
    if (current && !dirty) row.append(button("Ver PDF", () => {
      id("pdf-opcion").value = String(index);
      preview();
      id("vista-previa").scrollIntoView({ block: "start" });
    }));
    id("comparar").append(row);
  });
}

function remember(record) {
  const index = proposals.findIndex(row => row.id === record.id);
  if (index < 0) proposals.unshift(record);
  else proposals[index] = record;
}

function show(record) {
  current = record;
  dirty = false;
  const select = id("propuestas");
  select.replaceChildren(new Option("Propuesta nueva", ""), ...proposals.map((row) => {
    const state = row.chosenAt ? "Aceptada: " + row.draft.options[row.chosenIndex].title :
      row.deliveredAt ? "Enviada" : row.publishedAt ? "Envío por confirmar" : "Borrador";
    const date = new Date(row.issueAt).toLocaleDateString("es-US");
    return new Option(`${row.draft.options.map(option => option.title).join(" / ")} · ${state} · ${date}`, row.id);
  }));
  select.value = current?.id || "";
  form.elements.validUntil.value = record?.draft.validUntil || "";
  form.elements.hideWorkDate.checked = record ? Boolean(record.draft.hideWorkDate) : true;
  id("copiar").hidden = !record;
  id("ver-cliente").hidden = !record;
  if (record) id("ver-cliente").href = base + "/" + record.id + "/preview?revision=" + encodeURIComponent(record.revision);
  list.replaceChildren(...(record?.draft.options || [{ description: customer.scope }]).map(draftCard));
  refreshLabels();
  const published = Boolean(record?.publishedAt);
  for (const field of form.querySelectorAll("input,textarea,#opciones button,#agregar-opcion")) {
    field.disabled = published || field.disabled;
  }
  form.elements.validUntil.disabled = published;
  form.elements.hideWorkDate.disabled = published;
  id("agregar-opcion").disabled = published;
  id("guardar").hidden = published;
  id("enviar").disabled = !record || Boolean(record.chosenAt) || Boolean(record.deliveredAt);
  id("enviar").textContent = published && !record.deliveredAt ? "Revisar canal de envío" : "Enviar opciones al cliente";
  id("vista-previa").hidden = !record;
  if (record) {
    id("pdf-opcion").replaceChildren(...record.draft.options.map((option, index) => new Option(option.title, index)));
    preview();
  } else id("pdf").removeAttribute("src");
  form.hidden = false;
}

function preview() {
  if (!current || dirty) return;
  const url = base + "/" + encodeURIComponent(current.id) + "/pdf/" + id("pdf-opcion").value +
    "?revision=" + encodeURIComponent(current.revision);
  id("abrir-pdf").href = url;
  id("pdf").src = url;
}

form.addEventListener("input", stageChanged);
id("pdf-opcion").addEventListener("change", preview);
id("agregar-opcion").addEventListener("click", () => {
  if (cards().length >= 8) return say("Cada propuesta admite hasta 8 opciones.", true);
  const card = draftCard();
  list.append(card);
  stageChanged();
  card.querySelector("input").focus();
});

function changeProposal(record) {
  if (busy) return;
  if (dirty && !window.confirm("¿Abrir otra propuesta sin guardar los cambios?")) {
    id("propuestas").value = current?.id || "";
    return;
  }
  show(record);
  say("");
}

id("propuestas").addEventListener("change", (event) => {
  changeProposal(proposals.find(record => record.id === event.target.value) || null);
});
id("copiar").addEventListener("click", () => {
  if (!current || busy || dirty) return;
  const draft = current.draft;
  show(null);
  list.replaceChildren(...draft.options.map(draftCard));
  stageChanged();
  say("Copia sin guardar. Revisa precios, enlaces y fechas antes de guardarla como propuesta nueva.");
});
id("nueva").addEventListener("click", () => changeProposal(null));

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (busy || current?.publishedAt) return;
  const body = {
    ...(current && { id: current.id, revision: current.revision }),
    validUntil: form.elements.validUntil.value,
    hideWorkDate: form.elements.hideWorkDate.checked,
    options: cards().map(readCard),
  };
  busy = true;
  id("guardar").disabled = true;
  const fields = [...form.querySelectorAll("input,textarea,#opciones button,#agregar-opcion")];
  const oldStates = fields.map(field => field.disabled);
  fields.forEach(field => { field.disabled = true; });
  let saved = false;
  try {
    const record = await request("", body);
    remember(record);
    show(record);
    saved = true;
    say("Borrador guardado. Puedes revisar el PDF completo de cada opción.");
    id("resumen").scrollIntoView({ block: "start" });
  } catch (error) {
    say(error.message, true);
  } finally {
    if (!saved) fields.forEach((field, index) => { field.disabled = oldStates[index]; });
    busy = false;
    id("guardar").disabled = false;
  }
});

id("enviar").addEventListener("click", async () => {
  if (busy || dirty || !current) return;
  const { name, email, phone } = customer;
  if (!window.confirm([
    `¿Enviar a ${name || "este cliente"} el enlace con ${current.draft.options.length} opciones?`,
    email ? "Correo: " + email : "",
    phone ? "Texto si el cliente puede recibirlo: " + phone : "",
  ].filter(Boolean).join("\n"))) return;
  busy = true;
  id("enviar").disabled = true;
  try {
    const result = await request("/" + encodeURIComponent(current.id) + "/send", { revision: current.revision });
    remember(result.proposal);
    show(result.proposal);
    const channels = [result.email?.delivered && "correo", result.text?.delivered && "texto"].filter(Boolean);
    if (channels.length) {
      const unconfirmed = [result.email && !result.email.delivered && "correo", result.text && !result.text.delivered && "texto"].filter(Boolean);
      const detail = unconfirmed.length ? " Falta confirmar " + unconfirmed.join(" y ") + "." : "";
      say("Enviado por " + channels.join(" y ") + "." + detail);
    }
    else say(result.email?.error || "El envío quedó sin confirmar. Revisa el correo o la conversación del cliente.", true);
  } catch (error) {
    say(error.message, true);
  } finally {
    busy = false;
    if (!current?.deliveredAt && !current?.chosenAt) id("enviar").disabled = false;
  }
});

window.addEventListener("beforeunload", (event) => {
  if (dirty) event.preventDefault();
});

try {
  if (!/^[a-f0-9]{24}$/i.test(leadId)) throw Error("Abre un cliente en el CRM para preparar sus estimados.");
  id("volver").href += "?lead=" + encodeURIComponent(leadId);
  const result = await request();
  proposals = result.proposals;
  customer = result.customer;
  id("cliente").textContent = [customer.name, customer.address].filter(Boolean).join(" · ");
  show(proposals[0] || null);
} catch (error) {
  say(error.message, true);
  id("nueva").disabled = true;
  id("propuestas").disabled = true;
}
