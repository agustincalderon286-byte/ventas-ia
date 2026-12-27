"use strict";

const base = "/api/metalworks-crm/internal-costs";
const leadId = new URLSearchParams(location.search).get("lead");
const $ = selector => document.querySelector(selector);
const currency = new Intl.NumberFormat("es-US", { style: "currency", currency: "USD" });
const unitCurrency = new Intl.NumberFormat("es-US", { style: "currency", currency: "USD", maximumFractionDigits: 4 });
const quantity = new Intl.NumberFormat("es-US", { maximumFractionDigits: 3 });
const dollars = cents => currency.format(cents / 100);

async function read(path, signal) {
  const response = await fetch(base + path, {
    headers: { Accept: "application/json" }, cache: "no-store", signal,
  });
  if (response.status === 401) {
    location.replace("/metalworks-crm/login/?next=" + encodeURIComponent(location.pathname + location.search));
  }
  const body = await response.json();
  if (!response.ok) throw new Error(body.error || "No pude cargar los costos internos.");
  return body;
}

function add(parent, tag, text) {
  const child = document.createElement(tag);
  if (text) child.textContent = text;
  parent.append(child);
  return child;
}

const evidenceLabels = { receipt: "Recibo", supplier_quote: "Cotización de proveedor", other: "Respaldo" };
function showEvidence(parent, evidence) {
  if (!evidence) return;
  const label = [evidenceLabels[evidence.type], evidence.date, evidence.reference].filter(Boolean).join(" · ");
  if (evidence.assetId) {
    const link = add(parent, "a", label);
    link.href = "/api/metalworks-crm/assets/" + encodeURIComponent(evidence.assetId) + "/content";
    link.target = "_blank";
    link.rel = "noopener";
  } else {
    add(parent, "small", label);
  }
}

const search = $("[data-catalog-search]");
const catalogRows = $("[data-catalog-rows]");
const catalogTable = $("[data-catalog-table]");
const catalogStatus = $("[data-catalog-status]");
const more = $("[data-more]");
let searchController;
let nextOffset = null;

async function loadCatalog(append = false) {
  if (append && nextOffset === null) return;
  searchController?.abort();
  const request = searchController = new AbortController();
  const offset = append ? nextOffset : 0;
  if (!append) {
    catalogRows.replaceChildren();
    catalogTable.hidden = true;
    more.hidden = true;
  }
  more.disabled = true;
  catalogStatus.textContent = "Consultando el catálogo…";
  try {
    const query = new URLSearchParams({ q: search.elements.q.value.trim(), offset: String(offset) });
    const result = await read("/catalog?" + query, request.signal);
    if (searchController !== request) return;
    for (const item of result.items) {
      const row = add(catalogRows, "tr");
      const material = add(row, "td");
      add(material, "strong", item.name);
      add(material, "small", [item.specification, item.sku].filter(Boolean).join(" · "));
      add(row, "td", item.supplier);
      const price = add(row, "td");
      add(price, "strong", unitCurrency.format(item.unitPrice));
      add(price, "small", [item.unit, item.pricedOn].filter(Boolean).join(" · "));
      const proof = add(row, "td");
      if (item.evidence) showEvidence(proof, item.evidence);
      else add(proof, "small", "Sin respaldo registrado");
    }
    nextOffset = result.nextOffset;
    catalogTable.hidden = !catalogRows.children.length;
    catalogStatus.textContent = catalogTable.hidden ? "No hay materiales para esta búsqueda." : "";
    more.hidden = nextOffset === null;
  } catch (error) {
    if (searchController === request) catalogStatus.textContent = error.message;
  } finally {
    if (searchController === request) more.disabled = false;
  }
}

async function loadJob() {
  if (!leadId) return;
  $("[data-job]").hidden = false;
  $("[data-back]").href = "/metalworks-crm/?lead=" + encodeURIComponent(leadId);
  $("[data-back]").textContent = "← Volver al trabajo";
  const status = $("[data-job-status]");
  status.textContent = "Consultando los costos…";
  try {
    const { lead, costs, totals } = await read("/jobs/" + encodeURIComponent(leadId));
    $("[data-job-name]").textContent = [lead.name, lead.project].filter(Boolean).join(" · ");
    $("[data-job-metrics]").hidden = false;
    document.querySelectorAll("[data-total]").forEach(element => {
      element.textContent = dollars(totals[element.dataset.total]);
    });
    $("[data-person-panel]").hidden = totals.byPerson.length === 0;
    for (const person of totals.byPerson) {
      const row = add($("[data-people]"), "li");
      add(row, "span", person.person);
      add(row, "strong", dollars(person.paidCents));
    }
    for (const cost of costs) {
      const row = add($("[data-job-rows]"), "li");
      const name = cost.person || cost.material?.name || cost.description;
      add(row, "strong", cost.voided ? name + " · Anulado" : name);
      if (cost.material) {
        add(row, "small", [cost.material.specification, quantity.format(cost.quantity) + " × " + unitCurrency.format(cost.material.unitPrice), cost.material.unit].filter(Boolean).join(" · "));
      }
      if (cost.description && name !== cost.description) add(row, "small", cost.description);
      const amounts = [];
      if (cost.plannedCents != null) amounts.push(dollars(cost.plannedCents) + " previsto");
      if (cost.paidCents != null) amounts.push(dollars(cost.paidCents) + " pagado", cost.paidOn);
      add(row, "small", amounts.join(" · "));
      if (cost.voidReason) add(row, "small", cost.voidReason);
      showEvidence(row, cost.evidence);
    }
    status.textContent = costs.length ? "" : "Este trabajo todavía no tiene costos registrados.";
  } catch (error) {
    status.textContent = error.message;
  }
}

if (leadId) $("#catalog-title").outerHTML = '<h2 id="catalog-title">Catálogo de materiales</h2>';
search.addEventListener("submit", event => { event.preventDefault(); void loadCatalog(); });
more.addEventListener("click", () => void loadCatalog(true));
void loadJob();
void loadCatalog();
