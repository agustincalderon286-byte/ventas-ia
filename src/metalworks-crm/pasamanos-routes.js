// Handrail field sheets inside the CRM: saved measurements, the live drawing, the PDF sheet,
// the cut list and the export that the FreeCAD macro opens. Screen routes only (CRM session).

import {
  calcularPasamanos, despieceCsv, ErrorDeFicha, fichaDeFabrica, fraccion, PASAMANOS_CAMPOS,
} from "./pasamanos-calculo.js";
import { laminaPdf, svgDetalle, svgElevacion } from "./pasamanos-dibujo.js";

const RUTA = "/api/metalworks-crm/pasamanos";
const fechaChicago = new Intl.DateTimeFormat("es-US", { timeZone: "America/Chicago", dateStyle: "short" });

export function getMetalworksPasamanosModel(mongoose) {
  const nombre = "MetalworksPasamanosFicha";
  if (mongoose.models[nombre]) return mongoose.models[nombre];
  return mongoose.model(nombre, new mongoose.Schema({
    nombre: { type: String, default: "" },
    cliente: { type: String, default: "" },
    notas: { type: String, default: "" },
    medidas: { type: mongoose.Schema.Types.Mixed, default: {} },
    taller: { type: mongoose.Schema.Types.Mixed, default: {} },
    createdByEmail: { type: String, default: "" },
    updatedByEmail: { type: String, default: "" },
  }, { timestamps: true, minimize: false, collection: "metalworks_pasamanos_fichas" }));
}

const texto = (valor, largo) => String(valor ?? "").replace(/[\u0000-\u0008\u000b-\u001f]/g, " ").trim().slice(0, largo);

// Keeps only the known fields, as the short texts the crew typed.
export function limpiarFichaPasamanos(cruda) {
  const ficha = fichaDeFabrica();
  ficha.nombre = texto(cruda?.nombre, 120);
  ficha.cliente = texto(cruda?.cliente, 200);
  ficha.notas = texto(cruda?.notas, 2000);
  for (const [grupo, clave, , fabrica] of PASAMANOS_CAMPOS) {
    const valor = cruda?.[grupo]?.[clave];
    if (valor === undefined || valor === null) continue;
    if (typeof fabrica === "boolean") ficha[grupo][clave] = valor === true;
    else if (Array.isArray(fabrica)) ficha[grupo][clave] = Array.isArray(valor) ? valor.slice(0, 30).map((v) => texto(v, 24)) : [];
    else ficha[grupo][clave] = texto(valor, 24);
  }
  return ficha;
}

function fichaGuardada(doc) {
  return {
    ...limpiarFichaPasamanos(doc),
    id: String(doc._id),
    guardada: doc.updatedAt ? new Date(doc.updatedAt).toISOString() : "",
    guardadaPor: doc.updatedByEmail || "",
  };
}

export function respuestaDeCalculo(ficha) {
  let modelo;
  try {
    modelo = calcularPasamanos(ficha);
  } catch (error) {
    if (error instanceof ErrorDeFicha) return { ok: false, error: error.message, campo: error.campo };
    throw error;
  }
  const piezas = modelo.piezas.map(({ contorno, hueco, direccion, ...pieza }) => ({ ...pieza, largo_fraccion: fraccion(pieza.largo) }));
  return {
    ok: true, estado: modelo.estado, resumen: modelo.resumen, comprobaciones: modelo.comprobaciones, piezas,
    tramos: modelo.tramos, totales: modelo.totales, pendientes: modelo.pendientes,
    elevacion: svgElevacion(modelo), detalle: svgDetalle(modelo),
  };
}

function nombreDeArchivo(ficha, extension) {
  const limpio = String(ficha.nombre || "").normalize("NFKD").replace(/[^\x20-\x7e]/g, "")
    .replace(/[^A-Za-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 40);
  return `Pasamanos-${limpio || "sin-nombre"}.${extension}`;
}

export function registerMetalworksPasamanosRoutes(app, { requireAuth, Ficha, mongoose, respondError }) {
  const conSesion = (accion) => async (req, res) => {
    const auth = await requireAuth(req, res);
    if (!auth) return;
    try {
      await accion(req, res, auth);
    } catch (error) {
      console.error("Metal Works handrail sheet request failed:", error?.name, error?.message);
      respondError(res, 500, "No pude completar esa acción de la ficha de pasamanos.");
    }
  };

  async function busca(req, res) {
    const id = String(req.params?.fichaId || "");
    const doc = mongoose.Types.ObjectId.isValid(id) ? await Ficha.findById(id).lean() : null;
    if (!doc) respondError(res, 404, "No encontré esa ficha de pasamanos.");
    return doc;
  }

  // The files come from the saved sheet so that a download always matches what was stored.
  const conModelo = (accion) => conSesion(async (req, res) => {
    const doc = await busca(req, res);
    if (!doc) return;
    const ficha = fichaGuardada(doc);
    let modelo;
    try {
      modelo = calcularPasamanos(ficha);
    } catch (error) {
      if (!(error instanceof ErrorDeFicha)) throw error;
      return respondError(res, 422, error.message);
    }
    res.set("Cache-Control", "no-store");
    return accion(res, ficha, modelo);
  });

  app.get(`${RUTA}/fichas`, conSesion(async (req, res) => {
    const docs = await Ficha.find({}).sort({ updatedAt: -1 }).limit(200).lean();
    res.json({
      ok: true,
      fabrica: fichaDeFabrica(),
      fichas: docs.map((doc) => ({
        id: String(doc._id),
        nombre: doc.nombre || "Sin nombre",
        cliente: doc.cliente || "",
        guardada: doc.updatedAt ? new Date(doc.updatedAt).toISOString() : "",
        medidas: `${texto(doc.medidas?.avance, 24) || "?"}″ × ${texto(doc.medidas?.subida, 24) || "?"}″ · descanso ${texto(doc.medidas?.descanso, 24) || "?"}″`,
      })),
    });
  }));

  app.post(`${RUTA}/calcular`, conSesion(async (req, res) => {
    res.json(respuestaDeCalculo(limpiarFichaPasamanos(req.body)));
  }));

  app.post(`${RUTA}/fichas`, conSesion(async (req, res, auth) => {
    const { nombre, cliente, notas, medidas, taller } = limpiarFichaPasamanos(req.body);
    const id = String(req.body?.id || "");
    let doc = mongoose.Types.ObjectId.isValid(id) ? await Ficha.findById(id) : null;
    if (!doc) doc = new Ficha({ createdByEmail: auth.email });
    Object.assign(doc, { nombre, cliente, notas, medidas, taller, updatedByEmail: auth.email });
    doc.markModified("medidas");
    doc.markModified("taller");
    await doc.save();
    res.json({ ok: true, ficha: fichaGuardada(doc.toObject()) });
  }));

  app.get(`${RUTA}/fichas/:fichaId`, conSesion(async (req, res) => {
    const doc = await busca(req, res);
    if (doc) res.json({ ok: true, ficha: fichaGuardada(doc) });
  }));

  app.delete(`${RUTA}/fichas/:fichaId`, conSesion(async (req, res) => {
    const doc = await busca(req, res);
    if (!doc) return;
    await Ficha.deleteOne({ _id: doc._id });
    res.json({ ok: true });
  }));

  app.get(`${RUTA}/fichas/:fichaId/plano.pdf`, conModelo(async (res, ficha, modelo) => {
    const pdf = await laminaPdf(modelo, fechaChicago.format(new Date()));
    res.set("Content-Type", "application/pdf");
    res.set("Content-Disposition", `inline; filename="${nombreDeArchivo(ficha, "pdf")}"`);
    res.send(pdf);
  }));

  app.get(`${RUTA}/fichas/:fichaId/despiece.csv`, conModelo(async (res, ficha, modelo) => {
    res.set("Content-Type", "text/csv; charset=utf-8");
    res.set("Content-Disposition", `attachment; filename="${nombreDeArchivo(ficha, "csv")}"`);
    res.send(despieceCsv(modelo));
  }));

  // What the FreeCAD macro opens: the finished geometry, so FreeCAD never recalculates.
  app.get(`${RUTA}/fichas/:fichaId/modelo.json`, conModelo(async (res, ficha, modelo) => {
    res.set("Content-Type", "application/json; charset=utf-8");
    res.set("Content-Disposition", `attachment; filename="${nombreDeArchivo(ficha, "pasamanos.json")}"`);
    res.send(JSON.stringify({ formato: "cmw-pasamanos-1", unidades: "in", ficha, modelo }));
  }));
}
