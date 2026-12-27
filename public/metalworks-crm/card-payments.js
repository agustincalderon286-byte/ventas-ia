(() => {
  const panel = document.createElement("dialog");
  panel.className = "crm-pay";
  panel.setAttribute("aria-labelledby", "pay-heading");
  panel.innerHTML = `<header><strong id="pay-heading">Cobrar con tarjeta</strong><button type="button" aria-label="Cerrar" data-close>×</button></header>
    <div data-pay-content></div><p data-pay-notice role="status"></p>`;
  document.body.append(panel);
  const content = panel.querySelector("[data-pay-content]");
  const notice = panel.querySelector("[data-pay-notice]");
  const money = c => (c / 100).toLocaleString("en-US", { style: "currency", currency: "USD" });
  const esc = value => escapeHtml(String(value ?? ""));
  const kind = p => p.kind === "deposit" ? "Anticipo" : "Saldo";
  const channel = p => p.channel === "sms" ? "SMS" : "Correo";
  const label = { draft: "Por autorizar", sending: "Enviando", open: "Enviado", starting: "Abriendo Stripe",
    checkout: "En proceso", paid: "Pagado", review: "Revisar en Stripe" };
  const docType = type => type === "invoice" ? "Factura" : "Estimado";
  let id, url, data, busy = false, generation = 0;

  function feedback(text, error = false) {
    notice.textContent = text;
    notice.classList.toggle("error", error);
    if (text) notice.scrollIntoView({ block: "nearest" });
  }
  async function run(fn) {
    if (busy) return;
    busy = true;
    const ticket = generation;
    content.inert = true;
    feedback("");
    try { await fn(); }
    catch (error) { if (ticket === generation) feedback(error.message || "Vuelve a consultar el cobro.", true); }
    finally { busy = false; content.inert = false; }
  }
  const post = (suffix, body) => apiRequest(url + suffix, { method: "POST", body });
  const balance = () => data.document.total - data.document.collected;
  function summary() {
    const d = data.document;
    return `<section class="pay-summary"><small>${docType(d.type)} · ${esc(d.reference)}</small>
      <h2>${esc(d.name || "Sin nombre")}</h2><p>${esc(d.job)}</p>
      <div><span>Total<b>${money(d.total)}</b></span><span>Cobrado<b>${money(d.collected)}</b></span>
      <span>Saldo<b>${money(balance())}</b></span></div></section>`;
  }
  function render() {
    const d = data.document;
    const active = data.requests.find(p => !["paid","draft"].includes(p.status));
    const rows = data.requests.filter(p => p.status !== "paid").map(p => `<article>
      <small>${label[p.status]} · ${new Date(p.createdAt).toLocaleDateString("es-US")}</small>
      <h3>${kind(p)} · ${money(p.cents)}</h3><p>${channel(p)} · ${esc(p.destination)}</p>
      ${p.status === "draft" ? '<p>Preparó ' + esc(p.draftedBy) + '</p>' : ""}
      ${p.outdated ? "<p>El documento cambió. Revisa este cobro.</p>" : ""}
      ${p.status === "draft" && !active && !p.outdated ? `<button data-preview="${esc(p.id)}">Revisar envío</button>` : ""}
      ${["draft","open","checkout"].includes(p.status) ? `<button class="pay-link" data-cancel="${esc(p.id)}">${p.status === "draft" ? "Descartar borrador" : "Desactivar enlace"}</button>` : ""}
    </article>`).join("");
    const paid = data.requests.filter(p => p.status === "paid").map(p =>
      `<article><small>Pagado · ${new Date(p.paidAt).toLocaleDateString("es-US")}</small><h3>${kind(p)} · ${money(p.cents)}</h3></article>`).join("");
    content.innerHTML = summary() +
      (!data.configured || !data.live ? '<p class="pay-alert">Stripe pendiente de activación. Puedes preparar borradores sin enviarlos.</p>' : "") +
      (active ? "<p>Ya hay una solicitud activa. Verifica el pago antes de solicitar otro.</p>" : "") +
      (balance() <= 0 ? "<p>Sin saldo pendiente.</p>" : "") +
      rows +
      (!active && balance() > 0 ? `<section><h3>Nueva solicitud</h3>
       <label>Concepto<select name="kind"><option value="deposit">Anticipo</option><option value="balance">Saldo completo · ${money(balance())}</option></select></label>
       <label data-amount>Importe en USD<input type="number" inputmode="decimal" name="amount" min="0.50" step="0.01" max="${balance()/100}" placeholder="0.00"></label>
       <label>Enviar por<select name="channel"><option value="">Selecciona un canal</option>
       ${d.email ? `<option value="email">Correo · ${esc(d.email)}</option>` : ""}
       ${d.phone ? `<option value="sms">SMS · ${esc(d.phone)}</option>` : ""}</select></label>
       <button class="pay-main" data-draft>Preparar y revisar</button><p>Este paso guarda un borrador. Aún no se envía nada.</p></section>` : "") +
      paid + '<button class="pay-link" data-reload>Actualizar estado</button>';
    panel.scrollTop = 0;
  }
  function preview(p) {
    content.innerHTML = summary() + `<section><small>REVISIÓN DEL ENVÍO</small><h2>${kind(p)} · ${money(p.cents)}</h2>
      <p><b>${channel(p)}</b> · ${esc(p.destination)}</p><p>Saldo después del pago · ${money(p.total-p.collected-p.cents)}</p>
      <p>${p.channel === "email" ? "Se adjuntará el PDF y un enlace al documento." : "Se enviará un enlace al documento por SMS."}
      ${p.documentType === "estimate" ? "El cliente deberá aprobar el estimado antes de pagar." : "El cliente podrá pagar con tarjeta en Stripe."} El enlace de pago dura hasta 7 días.</p>
      <details><summary>Descripción del trabajo</summary><p>${esc(data.document.description)}</p></details>
      ${data.configured && data.live ? `<label>Tu contraseña del CRM<input type="password" autocomplete="current-password" data-password></label>
      <button class="pay-main" data-approve="${esc(p.id)}">Autorizar y enviar por ${p.channel === "sms" ? "SMS" : "correo"}</button>` :
      '<p class="pay-alert">Borrador guardado. Los envíos requieren Stripe activo.</p>'}
      <button class="pay-link" data-back>Volver sin enviar</button></section>`;
    panel.scrollTop = 0;
  }
  async function reload() {
    const response = await apiRequest(url);
    if (state.selectedLeadId !== id) { panel.close(); return; }
    data = response;
    render();
  }
  panel.querySelector("[data-close]").onclick = () => { if (!busy) panel.close(); };
  panel.oncancel = e => { if (busy) e.preventDefault(); };
  panel.onclose = () => { generation++; content.replaceChildren(); data = null; };
  content.onchange = event => {
    if (event.target.name === "kind") content.querySelector("[data-amount]").hidden = event.target.value === "balance";
  };
  content.onclick = event => {
    const b = event.target.closest("button");
    if (!b || busy) return;
    if (id !== state.selectedLeadId) { panel.close(); return; }
    const a = b.dataset;
    const p = data.requests.find(item => item.id === (a.preview || a.approve || a.cancel));
    if (a.preview) return preview(p);
    if ("back" in a) return run(reload);
    if ("reload" in a) return run(reload);
    if (a.cancel && window.confirm(p.status === "draft" ? "¿Descartar este borrador?" : "¿Desactivar el enlace sin enviar otro mensaje?")) {
      return run(async () => { await post("/" + p.id + "/cancel", {}); await reload(); });
    }
    if ("draft" in a) {
      const field = name => content.querySelector('[name="' + name + '"]').value;
      const values = { kind: field("kind"), channel: field("channel") };
      if (!values.channel) return feedback("Selecciona correo o SMS.", true);
      if (values.kind === "deposit") values.amount = field("amount");
      return run(async () => {
        const result = await post("", values);
        await reload();
        const fresh = data?.requests.find(item => item.id === result.draft.id);
        if (fresh && !fresh.outdated && fresh.status === "draft") preview(fresh);
      });
    }
    if (a.approve && p) {
      const input = content.querySelector("[data-password]");
      if (!input?.value) return feedback("Escribe tu contraseña para autorizar el envío.", true);
      const password = input.value;
      input.value = "";
      return run(async () => {
        await post("/" + p.id + "/approve", { password, confirm: p });
        content.innerHTML = "<h2>Solicitud enviada</h2><p>" + channel(p) + " · " + esc(p.destination) +
          "</p><p>" + kind(p) + " · " + money(p.cents) + '</p><button data-reload>Ver estado</button>';
        if (!state.leadFormDirty && state.selectedLeadId === id) void loadLeadDetail(id).catch(() => {});
      });
    }
  };
  document.querySelectorAll("[data-card-payments]").forEach(button => button.onclick = () => {
    if (busy || !state.selectedLeadId || state.selectedLeadId !== state.leadDetail?.lead?.id) return;
    id = state.selectedLeadId;
    url = "/api/metalworks-crm/leads/" + encodeURIComponent(id) + "/card-payments";
    panel.showModal();
    if (state.leadFormDirty) {
      content.innerHTML = "<p>Guarda los cambios en la ficha antes de preparar un cobro.</p>";
      feedback("");
      return;
    }
    content.textContent = "Consultando el saldo…";
    void run(reload);
  });
})();
