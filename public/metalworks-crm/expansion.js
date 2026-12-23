const base = "/api/metalworks-crm/campanas";
const byId = id => document.getElementById(id);
const statuses = {
  pending: "Pendiente", scheduled: "Programado", sent: "Enviado", accepted: "Aceptado por el proveedor",
  bounced: "Rebotado", replied: "Respondió", sending: "Enviando", skipped: "Omitido", review: "Por verificar",
};
const eventTitles = { imported: "Importado desde Leads archivados", converted: "Convertido a lead caliente",
  note: "Nota de campaña", created: "Contacto creado", updated: "Contacto editado" };
const temperatures = { cold: "Frío", warm: "Tibio", hot: "Caliente" };
const selected = new Map();
let latest;
let city = new URL(location.href).searchParams.get("ciudad") || "";
let campaignId = new URL(location.href).searchParams.get("campana") || "";
let page = 1;
let requestId = 0;
let currentContact;
let currentBatch;
let importing = false;
const contactDialog = byId("contacto-dialog");
const campaignDialog = byId("campana-dialog");
const campaignForm = byId("campana-form");
const batchDialog = byId("lote-dialog");
const contactForm = byId("contacto-form");
const batchForm = byId("lote-form");
const approvalDialog = byId("aprobacion-dialog");
const approvalForm = byId("aprobacion-form");
let reviewingBatch;
const convertForm = byId("convertir-form");
const dateFormat = new Intl.DateTimeFormat("es-US", { dateStyle: "medium", timeStyle: "short", timeZone: "America/Chicago" });
const date = value => value && Number.isFinite(+new Date(value)) ? dateFormat.format(new Date(value)) : "—";

function element(tag, text, attributes = {}) {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  return node;
}
function button(text, action, cls) {
  const node = element("button", text, { type: "button" });
  if (cls) node.className = cls;
  node.addEventListener("click", action);
  return node;
}
function setOptions(select, options) {
  select.replaceChildren(...Object.entries(options).map(([value, title]) => element("option", title, { value })));
}

function campaignOptions(forCity, emptyLabel) {
  const campaigns = (latest?.campaigns || []).filter(row => row.city === forCity);
  return { "": emptyLabel, ...Object.fromEntries(campaigns.map(row => [row._id, row.name])) };
}

function showContactCampaigns(value = "") {
  const select = contactForm.elements.campaignId;
  const options = campaignOptions(contactForm.elements.city.value, "Sin campaña asignada");
  setOptions(select, options);
  select.value = Object.hasOwn(options, value) ? value : "";
}

function selectCampaign(forCity, id = "") {
  city = forCity;
  campaignId = id;
  page = 1;
  selected.clear();
  const url = new URL(location.href);
  url.searchParams.set("ciudad", city);
  if (campaignId) url.searchParams.set("campana", campaignId);
  else url.searchParams.delete("campana");
  url.searchParams.delete("lote");
  history.replaceState(null, "", url);
}

async function api(path = "", { method = "GET", body } = {}) {
  const response = await fetch(base + path, {
    method, credentials: "same-origin", cache: "no-store",
    ...(body && { headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) }),
  });
  if (response.status === 401) {
    location.assign("/metalworks-crm/login/?next=" + encodeURIComponent(location.pathname + location.search));
    throw Error("Inicia sesión para continuar.");
  }
  const result = await response.json();
  if (!response.ok) throw Error(result.error || "No se pudo completar la operación.");
  return result;
}
function announce(message, error = false) {
  const node = byId("mensaje");
  node.textContent = message;
  node.dataset.error = String(error);
}
function selection() {
  byId("seleccion").textContent = selected.size ? selected.size + " de 5 seleccionados" : "";
  byId("programar").disabled = !selected.size || !latest?.mailEnabled;
}
function editableForSend(row) {
  return row.email && !row.queuedBatchId && !row.needsReview && row.blockedEmail !== row.email &&
    !["replied", "bounced"].includes(row.deliveryStatus);
}

function showRows(items) {
  const rows = items.map(item => {
    const tr = element("tr");
    const box = element("input", null, { type: "checkbox", "aria-label": "Seleccionar " + item.company });
    box.checked = selected.has(item._id);
    box.disabled = !editableForSend(item) || (!box.checked && selected.size >= 5);
    box.addEventListener("change", () => {
      if (box.checked) selected.set(item._id, item);
      else selected.delete(item._id);
      showRows(items);
    });
    const check = element("td");
    check.append(box);
    const name = element("td");
    name.append(button(item.company, () => openContact(item._id), "link"));
    if (item.type) name.append(element("span", item.type));
    if (item.archivedAt) name.append(element("span", "Archivado en campaña"));
    const contact = element("td", item.email || "—");
    if (item.phone) contact.append(element("span", item.phone));
    const status = element("td", statuses[item.deliveryStatus]);
    if (item.needsReview) status.append(element("span", "Requiere revisión"));
    const registered = latest.campaigns?.find(row => row._id === item.campaignId);
    tr.append(check, name, contact, element("td", temperatures[item.temperature]), status,
      element("td", date(item.lastSentAt)), element("td", registered?.name || item.campaign || "—"));
    return tr;
  });
  if (!rows.length) {
    const tr = element("tr");
    tr.append(element("td", "No hay contactos con estos filtros.", { colspan: "7" }));
    rows.push(tr);
  }
  byId("contactos").replaceChildren(...rows);
  selection();
}

function showBatches(lots) {
  byId("lotes").replaceChildren(...lots.map(lot => {
    const card = element("article", null, { class: "lote" });
    const summary = element("div");
    const states = { draft: "Por aprobar", scheduled: "Programado", paused: lot.revision ? "Reprogramación por aprobar" : "Pausado",
      completed: "Completado", cancelled: "Cancelado" };
    summary.append(element("strong", lot.campaign + " · " + states[lot.status]));
    summary.append(element("p", lot.pauseReason || [lot.subject, lot.nextAt && date(lot.nextAt)].filter(Boolean).join(" · ")));
    card.append(summary);
    if (lot.status === "scheduled") {
      card.append(button("Pausar lote", async event => {
        const control = event.currentTarget;
        control.disabled = true;
        try {
          await api("/lotes/" + lot._id, { method: "POST", body: { action: "pause" } });
          announce("Lote pausado. Los envíos que faltan quedan pendientes.");
          await load();
        } catch (error) { announce(error.message, true); control.disabled = false; }
      }));
    } else if (lot.revision) {
      card.append(button("Revisar para aprobar", () => reviewBatch(lot._id), "primary"));
    } else if (lot.status === "paused" && lot.recipients.some(item => item.state === "pending")) {
      const resume = button("Reprogramar pendientes", () => openBatch(lot));
      resume.disabled = !latest.mailEnabled;
      card.append(resume);
    }
    const detail = element("details");
    detail.append(element("summary", lot.recipients.length + " destinatarios"));
    const rows = element("ul");
    rows.append(...lot.recipients.map(item => element("li",
      item.email + " · " + (item.state === "draft" ? "Por aprobar" : statuses[item.state] || item.state) + (item.reason ? " · " + item.reason : ""))));
    detail.append(rows);
    card.append(detail);
    return card;
  }));
  if (!lots.length) byId("lotes").append(element("p", "Todavía no hay lotes en esta ciudad."));
}

async function load() {
  const id = ++requestId;
  const query = new URLSearchParams({ city, page, campaignId, temperature: byId("temperatura").value, status: byId("estado").value });
  try {
    const data = await api("?" + query);
    if (id !== requestId) return;
    latest = data;
    city = data.city;
    byId("ciudades").replaceChildren(...data.cities.map(item => {
      const badge = item.approvalCount ? " · " + item.approvalCount + " por aprobar" : "";
      const tab = button(item.city + " (" + (item.total - item.converted) + ")" + badge, () => {
        if (item.city === city) return;
        selectCampaign(item.city);
        load();
      });
      tab.setAttribute("aria-pressed", String(item.city === city));
      return tab;
    }));
    setOptions(byId("campana"), campaignOptions(city, "Todas las campañas"));
    byId("campana").value = campaignId;
    byId("borrador-campana").hidden = !data.campaign?.subject && !data.campaign?.message;
    byId("asunto-campana").textContent = data.campaign?.subject || "";
    byId("texto-campana").textContent = data.campaign?.message || "";
    const stats = data.cities.find(item => item.city === city);
    byId("resumen-titulo").textContent = "Actividad en " + city;
    const labels = { total: "Contactos registrados", sent: "Enviados", accepted: "Aceptados", bounced: "Rebotados",
      replies: "Respuestas", converted: "Leads calientes generados" };
    byId("resumen").replaceChildren(...Object.entries(labels).map(([key, label]) => {
      const metric = element("div");
      metric.append(element("dt", label), element("dd", stats[key]));
      return metric;
    }));
    for (const row of data.items) if (!editableForSend(row)) selected.delete(row._id);
    showRows(data.items);
    showBatches(data.batches);
    byId("importar").disabled = importing || !data.importable;
    byId("nueva-campana").disabled = false;
    byId("importar").textContent = data.importable ? "Importar archivados (" + data.importable + ")" : "Importar archivados";
    byId("buzon").textContent = !data.mailEnabled ? "Envío automático sin habilitar" :
      data.mailState?.inboxError || (data.mailState?.inboxCheckedAt ? "Buzón revisado · " + date(data.mailState.inboxCheckedAt) : "Buzón oficial");
    const pages = Math.max(1, Math.ceil(data.total / data.pageSize));
    byId("paginas").hidden = pages === 1 && page === 1;
    byId("anterior").disabled = page <= 1;
    byId("siguiente").disabled = page >= pages;
    byId("pagina").textContent = page + " de " + pages;
  } catch (error) { if (id === requestId) announce(error.message, true); }
}

async function openContact(id) {
  try {
    const data = id ? await api("/contactos/" + id) : null;
    currentContact = data?.contact || null;
    byId("contacto-error").textContent = "";
    contactForm.reset();
    byId("resultado-form").reset();
    convertForm.reset();
    setOptions(contactForm.elements.city, Object.fromEntries(latest.cities.map(({ city }) => [city, city])));
    contactForm.elements.city.value = currentContact?.city || city;
    showContactCampaigns(currentContact ? currentContact.campaignId : campaignId);
    contactForm.elements.archived.checked = Boolean(currentContact?.archivedAt);
    byId("contacto-titulo").textContent = currentContact?.company || "Nuevo contacto";
    byId("contacto-operaciones").hidden = !currentContact;
    if (currentContact) {
      for (const key of ["company", "email", "phone", "website", "type", "temperature", "campaign", "notes"]) {
        contactForm.elements[key].value = currentContact[key] || "";
      }
      convertForm.elements.reason.required = !currentContact.repliedAt;
      const history = [
        ...data.campaignEvents.map(item => ({ date: item.at, title: eventTitles[item.kind] || statuses[item.kind] || item.kind,
          body: [item.note, item.message, item.actor].filter(Boolean).join("\n") })),
        ...data.priorActivity.map(item => ({ date: item.createdAt, title: item.title || item.activityType, body: item.body })),
        ...data.conversation.map(item => ({ date: item.createdAt, title: "Conversación original", body: item.content })),
      ].sort((a, b) => +new Date(b.date) - +new Date(a.date));
      byId("historial").replaceChildren(...history.map(item => {
        const line = element("li", item.title + (item.body ? " · " + item.body : ""));
        line.append(element("small", date(item.date)));
        return line;
      }));
      if (!history.length) byId("historial").append(element("li", "Sin movimientos registrados."));
    }
    if (!contactDialog.open) contactDialog.showModal();
  } catch (error) { announce(error.message, true); }
}

function bindForm(form, errorId, handler) {
  form.addEventListener("submit", async event => {
    event.preventDefault();
    const submit = event.submitter;
    submit.disabled = true;
    byId(errorId).textContent = "";
    try {
      await handler(Object.fromEntries(new FormData(form)));
    } catch (error) { byId(errorId).textContent = error.message; }
    finally { submit.disabled = false; }
  });
}
bindForm(campaignForm, "campana-error", async input => {
  const saved = await api("/campanas", { method: "POST", body: input });
  byId("temperatura").value = "";
  byId("estado").value = "";
  selectCampaign(saved.city, saved._id);
  campaignDialog.close();
  announce("Campaña guardada.");
  await load();
});
bindForm(contactForm, "contacto-error", async input => {
  await api("/contactos" + (currentContact ? "/" + currentContact._id : ""), {
    method: currentContact ? "PATCH" : "POST", body: { ...input, archived: contactForm.elements.archived.checked },
  });
  if (currentContact) selected.delete(currentContact._id);
  contactDialog.close();
  announce("Contacto guardado.");
  await load();
});
bindForm(byId("resultado-form"), "contacto-error", async input => {
  await api("/contactos/" + currentContact._id + "/estado", { method: "POST", body: input });
  await openContact(currentContact._id);
  announce("Resultado registrado.");
  await load();
});
bindForm(convertForm, "contacto-error", async input => {
  const result = await api("/contactos/" + currentContact._id + "/convertir", { method: "POST", body: input });
  selected.delete(currentContact._id);
  contactDialog.close();
  if (latest.total === 1 && page > 1) page -= 1;
  await load();
  announce("El contacto ya está en Leads con su historial. ");
  byId("mensaje").append(element("a", "Abrir lead", { href: "/metalworks-crm/?lead=" + encodeURIComponent(result.leadId) }));
});

function openBatch(batch = null) {
  currentBatch = batch;
  batchForm.reset();
  if (!batch && latest.campaign) {
    batchForm.elements.campaign.value = latest.campaign.name;
    batchForm.elements.subject.value = latest.campaign.subject || "";
    batchForm.elements.message.value = latest.campaign.message || "";
  }
  byId("lote-error").textContent = "";
  byId("lote-titulo").textContent = batch ? "Reprogramar lote" : "Programar lote";
  byId("lote-contenido").hidden = Boolean(batch);
  for (const input of byId("lote-contenido").querySelectorAll("input,textarea")) input.disabled = Boolean(batch);
  byId("destinos").textContent = [...selected.values()].map(row => row.company + " (" + row.email + ")").join(", ");
  byId("zona").textContent = "· Tu zona horaria: " + Intl.DateTimeFormat().resolvedOptions().timeZone;
  const next = new Date(Date.now() + 15 * 60_000);
  batchForm.elements.sendAt.value = new Date(+next - next.getTimezoneOffset() * 60_000).toISOString().slice(0, 16);
  batchDialog.showModal();
}
bindForm(batchForm, "lote-error", async input => {
  const sendAt = new Date(input.sendAt).toISOString();
  const body = currentBatch ? { action: "resume", sendAt } : {
    ...input, sendAt, city, intervalMinutes: Number(input.intervalMinutes), contactIds: [...selected.keys()],
  };
  await api("/lotes" + (currentBatch ? "/" + currentBatch._id : ""), { method: "POST", body });
  selected.clear();
  batchDialog.close();
  announce("Lote programado.");
  await load();
});
async function reviewBatch(id) {
  try {
    const batch = await api("/lotes/" + encodeURIComponent(id));
    if (!batch.revision) { announce("Este lote ya no está pendiente de aprobación."); return; }
    reviewingBatch = batch;
    byId("aprobacion-error").textContent = "";
    byId("aprobacion-titulo").textContent = batch.type === "reply" ? "Aprobar respuesta" : "Aprobar lote";
    byId("aprobacion-asunto").textContent = batch.subject;
    byId("aprobacion-mensaje").textContent = batch.message;
    byId("aprobacion-hora").textContent = date(batch.requestedAt) + " (Chicago)";
    const pending = batch.recipients.filter(row => ["draft", "pending"].includes(row.state));
    byId("aprobacion-destinos").replaceChildren(...pending.map(row => element("li", row.email)));
    byId("aprobacion-origen").textContent = batch.preparedBy;
    byId("aprobacion-intervalo").textContent = pending.length > 1 ? batch.intervalMinutes + " minutos entre envíos" : "";
    byId("aprobacion-confirmar").disabled = !latest.mailEnabled;
    if (!approvalDialog.open) approvalDialog.showModal();
  } catch (error) { announce(error.message, true); }
}

bindForm(approvalForm, "aprobacion-error", async () => {
  const batch = reviewingBatch;
  await api("/lotes/" + encodeURIComponent(batch.id) + "/aprobar", { method: "POST", body: { revision: batch.revision } });
  approvalDialog.close();
  announce("Aprobado. El correo quedó programado.");
  await load();
});

byId("importar").addEventListener("click", async () => {
  importing = true;
  byId("importar").disabled = true;
  let imported = 0;
  announce("Importando contactos con prefijo de ciudad…");
  try {
    let remaining;
    do {
      const result = await api("/importar", { method: "POST", body: {} });
      imported += result.imported;
      remaining = result.remaining;
      if (remaining) announce(imported + " importados. Faltan " + remaining + " por importar…");
    } while (remaining);
    announce(imported + (imported === 1 ? " contacto importado con su historial." : " contactos importados con su historial."));
  } catch (error) {
    announce((imported ? imported + " ya importados. " : "") + error.message, true);
  } finally {
    importing = false;
    await load();
  }
});
byId("nuevo").addEventListener("click", () => openContact());
byId("nueva-campana").addEventListener("click", () => {
  campaignForm.reset();
  byId("campana-error").textContent = "";
  const defaultCity = city === "Chicago-Daniel" ? "Chicago" : city;
  setOptions(campaignForm.elements.city, Object.fromEntries(latest.cities.map(row => [row.city, row.city])));
  campaignForm.elements.city.value = defaultCity;
  campaignDialog.showModal();
});
byId("campana").addEventListener("change", event => {
  selectCampaign(city, event.target.value);
  load();
});
contactForm.elements.city.addEventListener("change", () => showContactCampaigns());
byId("programar").addEventListener("click", () => openBatch());
byId("anterior").addEventListener("click", () => { page -= 1; load(); });
byId("siguiente").addEventListener("click", () => { page += 1; load(); });
for (const id of ["temperatura", "estado"]) {
  byId(id).addEventListener("change", () => { page = 1; selected.clear(); load(); });
}
for (const close of document.querySelectorAll("[data-cerrar]")) {
  close.addEventListener("click", () => byId(close.dataset.cerrar).close());
}
setOptions(byId("temperatura"), { "": "Todas", ...temperatures });
setOptions(byId("estado"), { "": "Todos", ...Object.fromEntries(Object.entries(statuses).slice(0, 6)) });
setOptions(contactForm.elements.temperature, temperatures);
setOptions(byId("resultado-form").elements.status, { pending: statuses.pending, sent: statuses.sent,
  accepted: statuses.accepted, bounced: statuses.bounced, replied: statuses.replied });
byId("nuevo").disabled = true;
await load();
byId("nuevo").disabled = !latest;

const reviewId = new URL(location.href).searchParams.get("lote") || "";
if (latest && /^[a-f0-9]{24}$/i.test(reviewId)) await reviewBatch(reviewId);
