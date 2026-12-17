import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import {
  calcularPasamanos, decimal, despieceCsv, ErrorDeFicha, fichaDeFabrica, fraccion, leerPulgadas,
} from "../src/metalworks-crm/pasamanos-calculo.js";

// Results validated against the shop's reference drawing (55 x 35 stair, 50 in landing, 1 degree).
const referencia = JSON.parse(readFileSync(new URL("./fixtures/metalworks-pasamanos-referencia.json", import.meta.url), "utf8"));
const casos = Object.entries(referencia).filter(([nombre]) => !nombre.startsWith("_"));

function iguales(real, esperado, ruta) {
  if (typeof esperado === "number") {
    assert.equal(typeof real, "number", ruta);
    assert.ok(Math.abs(real - esperado) <= 1e-6, `${ruta}: ${real} != ${esperado}`);
  } else if (Array.isArray(esperado)) {
    assert.equal(real?.length, esperado.length, `${ruta}: cantidad`);
    esperado.forEach((valor, i) => iguales(real[i], valor, `${ruta}[${i}]`));
  } else if (esperado && typeof esperado === "object") {
    for (const [clave, valor] of Object.entries(esperado)) iguales(real?.[clave], valor, `${ruta}.${clave}`);
  } else {
    assert.equal(real, esperado, ruta);
  }
}

test("reads field measures typed as decimals, fractions or feet", () => {
  for (const [texto, valor] of referencia._lecturas) assert.equal(leerPulgadas(texto), valor, JSON.stringify(texto));
  for (const [valor, dieciseis, treintaidos, dec] of referencia._fracciones) {
    assert.equal(fraccion(valor), dieciseis);
    assert.equal(fraccion(valor, 32), treintaidos);
    assert.equal(decimal(valor), dec);
  }
});

for (const [nombre, caso] of casos) {
  test(`handrail case "${nombre}" matches the validated model and cut list`, () => {
    const modelo = calcularPasamanos(caso.ficha);
    iguales(modelo, caso.modelo, nombre);
    assert.equal(modelo.piezas.length, caso.modelo.piezas.length);
    assert.equal(despieceCsv(modelo), caso.csv);
  });
}

test("the reference job gives the shop's known numbers", () => {
  const modelo = calcularPasamanos(fichaDeFabrica());
  const r = modelo.resumen;
  assert.equal(r.angulo.toFixed(2), "32.47");
  assert.equal(r.diagonal.toFixed(3), "65.192");
  assert.equal(r.desnivel_descanso.toFixed(3), "0.873");
  assert.equal(r.calce.toFixed(3), "0.733");
  assert.equal(r.hueco.toFixed(2), "5.49");
  assert.equal(r.piezas, 29);
  const estado = Object.fromEntries(modelo.comprobaciones.map((c) => [c.clave, c.estado]));
  assert.deepEqual(estado, { hueco: "bien", alineado: "bien", luz: "bien", pie: "bien", pared: "bien" });
});

test("a 2 inch bottom clearance warns that a 6 inch sphere passes", () => {
  const ficha = fichaDeFabrica();
  ficha.taller.holgura_inferior = "2";
  const hueco = calcularPasamanos(ficha).comprobaciones.find((c) => c.clave === "hueco");
  assert.equal(hueco.estado, "alerta");
  assert.equal(hueco.valor.toFixed(2), "6.38");
  assert.match(hueco.texto, /pasa la esfera de 6″/);
});

test("a bad measure names the field to fix instead of drawing something wrong", () => {
  const error = (cambio) => {
    const ficha = fichaDeFabrica();
    cambio(ficha);
    try { calcularPasamanos(ficha); } catch (e) { assert.ok(e instanceof ErrorDeFicha); return e.campo; }
    return assert.fail("accepted a bad sheet");
  };
  assert.equal(error((f) => { f.medidas.avance = "abc"; }), "medidas.avance");
  assert.equal(error((f) => { f.medidas.huellas = "0"; }), "medidas.huellas");
  assert.equal(error((f) => { f.medidas.descanso = "5"; }), "medidas.descanso");
  assert.equal(error((f) => { f.taller.retiro_abajo = "11"; }), "taller.retiro_abajo");
  assert.equal(error((f) => { f.taller.altura_final = "1"; }), "taller.altura_final");
  assert.equal(error((f) => { f.medidas = null; }), "medidas.huellas");
});

// --- The sheet inside the CRM --------------------------------------------------------

function fakeApp() {
  const routes = [];
  const app = { locals: {}, set() {}, use() {} };
  for (const method of ["get", "post", "patch", "put", "delete", "all"]) {
    app[method] = (path, ...handlers) => {
      for (const item of [].concat(path)) routes.push({ method, path: item, handler: handlers[handlers.length - 1] });
    };
  }
  return { app, routes };
}

function fakeResponse() {
  return {
    statusCode: 200, headers: {}, body: null,
    status(code) { this.statusCode = code; return this; },
    set(name, value) { this.headers[name] = value; return this; },
    json(body) { this.body = body; return this; },
    send(body) { this.body = body; return this; },
  };
}

// Just enough of a Mongoose model to hold sheets in memory.
function fakeFichaModel() {
  const rows = new Map();
  let next = 1;
  class Ficha {
    constructor(fields = {}) { Object.assign(this, fields); }
    markModified() {}
    async save() {
      this._id ||= String(next++).padStart(24, "0");
      this.updatedAt = new Date("2026-12-16T12:00:00Z");
      rows.set(this._id, JSON.parse(JSON.stringify(this)));
    }
    toObject() { return { ...this }; }
    static chain(value) { return { lean: async () => value, sort() { return this; }, limit() { return this; }, then: (ok) => ok(value) }; }
    static findById(id) { const row = rows.get(String(id)); return Ficha.chain(row ? Object.assign(new Ficha(), row) : null); }
    static find() { return Ficha.chain([...rows.values()]); }
    static async deleteOne({ _id }) { rows.delete(String(_id)); }
  }
  return { Ficha, rows };
}

async function crmDePrueba({ sesion = true } = {}) {
  const { registerMetalworksPasamanosRoutes } = await import("../src/metalworks-crm/pasamanos-routes.js");
  const { app, routes } = fakeApp();
  const { Ficha, rows } = fakeFichaModel();
  registerMetalworksPasamanosRoutes(app, {
    Ficha,
    mongoose: { Types: { ObjectId: { isValid: (id) => /^[0-9a-f]{24}$/.test(String(id)) } } },
    respondError: (res, status, error) => res.status(status).json({ error }),
    requireAuth: async (req, res) => {
      if (sesion) return { email: "crew@example.com" };
      res.status(401).json({ error: "Necesitas iniciar sesion." });
      return null;
    },
  });
  const llama = async (method, path, { body = {}, params = {} } = {}) => {
    const res = fakeResponse();
    await routes.find((r) => r.method === method && r.path === path).handler({ body, params, headers: {}, query: {} }, res);
    return res;
  };
  return { llama, rows, routes };
}

const BASE = "/api/metalworks-crm/pasamanos";

test("nothing about a handrail sheet is served without a CRM session", async () => {
  const { llama, routes } = await crmDePrueba({ sesion: false });
  assert.equal(routes.length, 8);
  for (const { method, path } of routes) {
    const res = await llama(method, path, { params: { fichaId: "000000000000000000000001" } });
    assert.equal(res.statusCode, 401, `${method} ${path}`);
  }
});

test("a sheet is saved, reopened, changed and its files follow the saved measures", async () => {
  const { llama } = await crmDePrueba();
  const ficha = fichaDeFabrica();
  ficha.nombre = "Sra. López · entrada";
  ficha.extra = { no: "se guarda" };

  const vivo = (await llama("post", `${BASE}/calcular`, { body: ficha })).body;
  assert.equal(vivo.ok, true);
  assert.equal(vivo.resumen.piezas, 29);
  assert.match(vivo.elevacion, /^<svg /);
  assert.match(vivo.detalle, /Línea de narices/);
  assert.equal(vivo.piezas[0].contorno, undefined, "the phone gets the drawing, not the raw outlines");

  const guardada = (await llama("post", `${BASE}/fichas`, { body: ficha })).body.ficha;
  assert.equal(guardada.nombre, "Sra. López · entrada");
  assert.equal(guardada.extra, undefined);
  const params = { fichaId: guardada.id };

  const lista = (await llama("get", `${BASE}/fichas`)).body;
  assert.equal(lista.fichas[0].medidas, "55″ × 35″ · descanso 50″");
  assert.equal(lista.fabrica.medidas.avance, "55");
  assert.equal((await llama("get", `${BASE}/fichas/:fichaId`, { params })).body.ficha.medidas.descanso, "50");

  const pdf = await llama("get", `${BASE}/fichas/:fichaId/plano.pdf`, { params });
  assert.equal(pdf.headers["Content-Type"], "application/pdf");
  assert.equal(pdf.body.subarray(0, 5).toString(), "%PDF-");
  assert.match(pdf.headers["Content-Disposition"], /Pasamanos-Sra-Lopez-entrada\.pdf/);
  const csv = (await llama("get", `${BASE}/fichas/:fichaId/despiece.csv`, { params })).body;
  assert.equal(csv.split("\r\n").filter((linea) => linea.includes(",Preliminar,")).length, 29);
  assert.match(csv, /Pendiente de obra/);
  const cad = JSON.parse((await llama("get", `${BASE}/fichas/:fichaId/modelo.json`, { params })).body);
  assert.equal(cad.formato, "cmw-pasamanos-1");
  assert.equal(cad.modelo.piezas.length, 29);
  assert.equal(cad.modelo.piezas[0].contorno.length, 4);

  // Different measures on the same sheet: the cut list and the model change together.
  const cambio = { ...guardada, medidas: { ...guardada.medidas, avance: "46 1/2", subida: "30 3/4", huellas: "4", descanso: "38 1/4" } };
  assert.equal((await llama("post", `${BASE}/fichas`, { body: cambio })).body.ficha.id, guardada.id);
  const csv2 = (await llama("get", `${BASE}/fichas/:fichaId/despiece.csv`, { params })).body;
  assert.equal(csv2.split("\r\n").filter((linea) => linea.includes(",Preliminar,")).length, 24);
  assert.equal(JSON.parse((await llama("get", `${BASE}/fichas/:fichaId/modelo.json`, { params })).body).modelo.piezas.length, 24);

  assert.equal((await llama("delete", `${BASE}/fichas/:fichaId`, { params })).body.ok, true);
  assert.equal((await llama("get", `${BASE}/fichas/:fichaId`, { params })).statusCode, 404);
  assert.equal((await llama("get", `${BASE}/fichas/:fichaId/plano.pdf`, { params: { fichaId: "../../etc" } })).statusCode, 404);
});

test("a sheet with a bad measure says which field, and its files are refused", async () => {
  const { llama } = await crmDePrueba();
  const ficha = fichaDeFabrica();
  ficha.medidas.avance = "<script>";
  const vivo = (await llama("post", `${BASE}/calcular`, { body: ficha })).body;
  assert.deepEqual([vivo.ok, vivo.campo], [false, "medidas.avance"]);
  const guardada = (await llama("post", `${BASE}/fichas`, { body: ficha })).body.ficha;
  assert.equal((await llama("get", `${BASE}/fichas/:fichaId/plano.pdf`, { params: { fichaId: guardada.id } })).statusCode, 422);
});

test("the whole CRM registers the handrail routes behind its own session check", async () => {
  const { default: mongoose } = await import("mongoose");
  const os = await import("node:os");
  const previous = process.env.METALWORKS_CRM_PASSWORD;
  process.env.METALWORKS_CRM_PASSWORD = "test-only-password";
  mongoose.set("bufferCommands", false);
  try {
    const { registerMetalworksCrm } = await import("../src/metalworks-crm.js");
    const { app, routes } = fakeApp();
    registerMetalworksCrm(app, { mongoose, publicDir: os.tmpdir(), privateDir: os.tmpdir() });
    const mine = routes.filter((r) => String(r.path).startsWith(BASE));
    assert.equal(mine.length, 8);
    for (const { method, path, handler } of mine) {
      const res = fakeResponse();
      await handler({ headers: {}, cookies: {}, query: {}, body: {}, params: { fichaId: "000000000000000000000001" }, originalUrl: path }, res);
      assert.equal(res.statusCode, 401, `${method} ${path}`);
    }
  } finally {
    if (previous === undefined) delete process.env.METALWORKS_CRM_PASSWORD;
    else process.env.METALWORKS_CRM_PASSWORD = previous;
    mongoose.set("bufferCommands", true);
  }
});

test("the phone page talks only to the CRM routes and sends people without a session to log in", () => {
  const html = readFileSync(new URL("../public/metalworks-crm/pasamanos.html", import.meta.url), "utf8");
  assert.match(html, /const API = "\/api\/metalworks-crm\/pasamanos"/);
  assert.match(html, /\/metalworks-crm\/login\/\?next=/);
  assert.doesNotMatch(html, /localhost|fetch\("\/api\//);
  assert.match(html, /Abrir-pasamanos\.FCMacro/);
  const macro = readFileSync(new URL("../public/metalworks-crm/assets/pasamanos/Abrir-pasamanos.FCMacro", import.meta.url), "utf8");
  assert.match(macro, /cmw-pasamanos-1/);
});

test("the CRM's Más menu opens the handrail sheet", () => {
  const shell = readFileSync(new URL("../private/metalworks-crm.html", import.meta.url), "utf8");
  const menu = shell.slice(shell.indexOf("crm-header-menu-list"));
  assert.match(menu, /href="\/metalworks-crm\/pasamanos\.html">\s*Pasamanos\s*<\/a>/);
});

test("picket marks are also given along the tube, where the tape is actually laid", async () => {
  const modelo = calcularPasamanos(fichaDeFabrica());
  const por = Object.fromEntries(modelo.piezas.map((q) => [q.codigo, q]));
  const pendiente = Math.hypot(1, 35 / 55);
  // On the stair the mark on the rail is the level distance stretched by the slope.
  assert.equal(por.E01.marca_inf.pieza, "RI-A");
  assert.ok(Math.abs(por.E01.marca_inf.dist - por.E01.nivel * pendiente) < 1e-9);
  assert.equal(por.E01.marca_inf.dist.toFixed(3), "4.103");
  assert.equal(por.E01.nivel.toFixed(3), "3.462");
  // Equal spaces: the first and the last gap of each run are the same.
  for (const t of modelo.tramos) {
    const barrotes = modelo.piezas.filter((q) => q.familia === "Barrote" && q.tramo === t.nombre);
    const ultimo = barrotes.at(-1);
    assert.ok(Math.abs(barrotes[0].nivel - t.luz) < 1e-9);
    assert.ok(Math.abs(t.claro - (ultimo.nivel + ultimo.seccion) - t.luz) < 1e-9);
  }
  // The rear post closes the landing piece of the top rail exactly.
  assert.ok(Math.abs(por.P03.marca_sup.dist + por.P03.seccion * Math.hypot(1, Math.tan(Math.PI / 180)) - por["RS-B"].lado1) < 1e-6);
  assert.match(despieceCsv(modelo), /E01,Barrote,escalera,.*,RI-A,4\.1030,4 1\/8,RS-A,10\.0295,10,Preliminar/);

  const { laminaPdf, hojaDeMarcasSvg } = await import("../src/metalworks-crm/pasamanos-dibujo.js");
  const { PDFDocument } = await import("pdf-lib");
  assert.equal((await PDFDocument.load(await laminaPdf(modelo))).getPageCount(), 2);
  const [hoja] = hojaDeMarcasSvg(modelo);
  assert.match(hoja, /Hoja de marcas y cortes/);
  assert.match(hoja, /RI-A · 4 1\/8″ \(4\.103\)/);
  assert.match(hoja, /sobre el riel se repite cada 5″ \(4\.992\)/);
});
