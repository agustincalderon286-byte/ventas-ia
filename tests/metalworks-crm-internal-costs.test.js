import assert from "node:assert/strict";
import test from "node:test";
import { registerMetalworksInternalCosts } from "../src/metalworks-crm/internal-costs.js";

const V1 = "/api/metalworks-crm/v1/internal-costs";
const screen = "/api/metalworks-crm/internal-costs";
const lead = "a".repeat(24);
const otherLead = "b".repeat(24);
const costId = n => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const auth = { email: "owner@example.test", apiKeyId: "key-a", apiKeyLabel: "Asistente" };

function matches(row, filter) {
  return row && Object.entries(filter).every(([field, value]) => {
    if (field === "history.previewId") return row.history.some(item => item.previewId === value);
    if (field === "expiresAt") return row.expiresAt > value.$gt;
    if (field === "$or") return value.some(condition => matches(row, condition));
    const actual = field.split(".").reduce((result, part) => result?.[part], row);
    return value instanceof RegExp ? value.test(actual || "") : actual === value;
  });
}

function query(read) {
  let skip = 0;
  let limit = Infinity;
  let previewId;
  const self = {
    select: fields => {
      previewId = fields?.history?.$elemMatch?.previewId;
      return self;
    },
    sort: () => self,
    skip: count => { skip = count; return self; },
    limit: count => { limit = count; return self; },
    lean: async () => {
      const value = structuredClone(read());
      if (Array.isArray(value)) return value.slice(skip, skip + limit);
      if (previewId && value) value.history = value.history.filter(item => item.previewId === previewId);
      return value;
    },
  };
  return self;
}

function model() {
  const rows = new Map();
  return {
    findById: id => query(() => rows.get(id)),
    findOne: filter => query(() => [...rows.values()].find(row => matches(row, filter))),
    find: filter => query(() => [...rows.values()].filter(row => matches(row, filter))),
    findOneAndUpdate: (filter, update) => query(() => {
      const row = rows.get(filter._id);
      if (!matches(row, filter)) return null;
      Object.assign(row, structuredClone(update.$set));
      row.history.push(structuredClone(update.$push.history));
      return row;
    }),
    create: async row => {
      if (rows.has(row._id)) throw Object.assign(new Error("duplicate"), { code: 11000 });
      rows.set(row._id, structuredClone(row));
      return row;
    },
  };
}

function fixture() {
  const routes = new Map();
  const app = {
    get: (path, handler) => routes.set("GET " + path, handler),
    post: (path, handler) => routes.set("POST " + path, handler),
  };
  registerMetalworksInternalCosts(app, {
    Record: model(), Preview: model(),
    leads: { findById: id => query(() => [lead, otherLead].includes(id) ? { _id: id, fullName: "Proyecto de prueba" } : null) },
    assets: { exists: async ({ _id }) => _id === "c".repeat(24) },
    activity: {},
    requireAuth: async (req, res) => {
      if (req.actor) return req.actor;
      res.status(401).json({ error: "Inicia sesión" });
    },
  });

  async function request(method, path, body, { actor = auth, params = {}, query = {} } = {}) {
    const handler = routes.get(`${method} ${path}`);
    assert.equal(typeof handler, "function");
    const res = {
      code: 200,
      headers: {},
      set(name, value) { this.headers[name] = value; },
      status(code) { this.code = code; return this; },
      json(data) { this.body = data; return this; },
    };
    await handler({ actor, params, body, query }, res);
    return res;
  }
  return {
    routes, request,
    catalog: (body, options) => request("POST", V1 + "/catalog/preview", body, options),
    job: (body, leadId = lead) => request("POST", V1 + "/jobs/:leadId/preview", body, { params: { leadId } }),
    confirm: (draft, options) => request("POST", V1 + "/confirm", { confirm: draft.body.confirm }, options),
  };
}

const material = {
  id: "test-tube", revision: 0, name: "Tubo", supplier: "Proveedor de prueba",
  specification: '3" × 14 GA × 24 ft', sku: "TEST-1", unit: "tramo", unitPrice: "102.9867", pricedOn: "2026-12-18",
};
const purchase = {
  kind: "material", id: costId(1), revision: 0, materialId: material.id, quantity: "2.500",
};

test("only an approved preview from the same key saves a revision; retries and racing revisions are safe", async () => {
  const f = fixture();
  const draft = await f.catalog(material);
  assert.equal(draft.code, 201);
  assert.equal(draft.body.saved, false);
  assert.equal((await f.request("GET", V1 + "/catalog")).body.items.length, 0);
  assert.equal((await f.confirm(draft, { actor: { ...auth, apiKeyId: "key-b" } })).code, 409);
  assert.equal((await f.confirm(draft, { actor: { email: auth.email } })).code, 403);
  assert.equal((await f.request("POST", V1 + "/confirm", {})).code, 428);

  const [first, retry] = await Promise.all([f.confirm(draft), f.confirm(draft)]);
  assert.equal(first.body.saved, true);
  assert.equal(retry.body.saved, true);
  assert.deepEqual([first.code, retry.code].sort(), [200, 201]);

  const one = await f.catalog({ ...material, revision: 1, unitPrice: 100 });
  const two = await f.catalog({ ...material, revision: 1, unitPrice: 110 });
  assert.equal((await f.confirm(one)).code, 201);
  assert.equal((await f.confirm(two)).body.code, "revision_changed");
  assert.equal((await f.confirm(draft)).body.record.unitPrice, 102.9867);
  const read = await f.request("GET", screen + "/catalog/:id", null, { params: { id: material.id } });
  assert.equal(read.body.item.unitPrice, 100);
  assert.equal(read.body.history.length, 2);
  assert.equal(read.headers["Cache-Control"], "private, no-store");
});

test("a receipt verifies the same price, and catalog searches treat punctuation literally", async () => {
  const f = fixture();
  await f.confirm(await f.catalog(material));
  const proof = { type: "receipt", reference: "Factura de prueba", date: "2026-12-19", assetId: "c".repeat(24) };
  const draft = await f.catalog({ ...material, revision: 1, evidence: proof });
  assert.equal(draft.body.previous.unitPrice, draft.body.next.unitPrice);
  const saved = await f.confirm(draft);
  assert.deepEqual(saved.body.record.evidence, proof);
  const result = await f.request("GET", V1 + "/catalog", null, { query: { q: '3" × 14' } });
  assert.equal(result.body.items.length, 1);
  const literal = await f.request("GET", V1 + "/catalog", null, { query: { q: ".*" } });
  assert.equal(literal.body.items.length, 0);
  assert.equal((await f.catalog({ ...material, revision: 2, pricedOn: "2026-02-30" })).code, 422);
});

test("job costs keep their catalog price, separate actual spending, and add up wages by person", async () => {
  const f = fixture();
  await f.confirm(await f.catalog(material));
  const planned = await f.confirm(await f.job(purchase));
  assert.equal(planned.body.record.plannedCents, 25747);
  assert.equal(planned.body.record.paidCents, null);
  assert.equal((await f.job(purchase, otherLead)).body.code, "id_in_use");
  await f.confirm(await f.catalog({ ...material, revision: 1, unitPrice: 140 }));

  const actual = await f.confirm(await f.job({ ...purchase, revision: 1, paidAmount: 275.10, paidOn: "2026-12-22" }));
  assert.equal(actual.body.record.material.unitPrice, 102.9867);
  assert.equal(actual.body.record.material.revision, 1);
  assert.equal(actual.body.record.paidCents, 27510);
  const labor = { kind: "labor", revision: 0, paidOn: "2026-12-22" };
  assert.equal((await f.job({ ...labor, id: costId(2), person: "Equipo" })).body.code, "missing_payment");
  for (const row of [
    { ...labor, id: costId(2), person: "Persona A", paidAmount: 125 },
    { ...labor, id: costId(3), person: "persona a", paidAmount: 80.50 },
    { ...labor, id: costId(4), person: "Persona B", paidAmount: 70 },
  ]) {
    assert.equal((await f.confirm(await f.job(row))).code, 201);
  }
  await f.confirm(await f.job({ id: costId(4), revision: 1, void: true, reason: "Pago registrado en otro trabajo" }));
  const result = await f.request("GET", screen + "/jobs/:leadId", null, { params: { leadId: lead } });
  assert.deepEqual(result.body.totals, {
    plannedMaterialsCents: 25747, paidMaterialsCents: 27510, paidLaborCents: 20550,
    totalPaidCents: 48060,
    byPerson: [{ person: "Persona A", paidCents: 20550, payments: 2 }],
  });
  assert.equal(result.body.costs.filter(row => row.voided).length, 1);
  const restricted = await f.request("GET", screen + "/jobs/:leadId", null, { params: { leadId: lead }, actor: null });
  assert.equal(restricted.code, 401);
});
