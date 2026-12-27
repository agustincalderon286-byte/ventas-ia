// Handrail field sheets inside the CRM: saved measurements, the live drawing, the PDF sheet,
// the cut list and the export that the FreeCAD macro opens.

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

export function registerMetalworksPasamanosRoutes(app, { actions, requireAuth, Ficha, mongoose, respondError }) {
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

  const listar = conSesion(async (req, res) => {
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
  });
  app.get(`${RUTA}/fichas`, listar);

  const calcular = conSesion(async (req, res) => {
    res.json(respuestaDeCalculo(limpiarFichaPasamanos(req.body)));
  });
  app.post(`${RUTA}/calcular`, calcular);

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

  const consultar = conSesion(async (req, res) => {
    const doc = await busca(req, res);
    if (doc) res.json({ ok: true, ficha: fichaGuardada(doc) });
  });
  app.get(`${RUTA}/fichas/:fichaId`, consultar);

  app.delete(`${RUTA}/fichas/:fichaId`, conSesion(async (req, res) => {
    const doc = await busca(req, res);
    if (!doc) return;
    await Ficha.deleteOne({ _id: doc._id });
    res.json({ ok: true });
  }));

  const plano = conModelo(async (res, ficha, modelo) => {
    const pdf = await laminaPdf(modelo, fechaChicago.format(new Date()));
    res.set("Content-Type", "application/pdf");
    res.set("Content-Disposition", `inline; filename="${nombreDeArchivo(ficha, "pdf")}"`);
    res.send(pdf);
  });
  app.get(`${RUTA}/fichas/:fichaId/plano.pdf`, plano);

  const csv = conModelo(async (res, ficha, modelo) => {
    res.set("Content-Type", "text/csv; charset=utf-8");
    res.set("Content-Disposition", `attachment; filename="${nombreDeArchivo(ficha, "csv")}"`);
    res.send(despieceCsv(modelo));
  });
  app.get(`${RUTA}/fichas/:fichaId/despiece.csv`, csv);

  // What the FreeCAD macro opens: the finished geometry, so FreeCAD never recalculates.
  const modeloJson = conModelo(async (res, ficha, modelo) => {
    res.set("Content-Type", "application/json; charset=utf-8");
    res.set("Content-Disposition", `attachment; filename="${nombreDeArchivo(ficha, "pasamanos.json")}"`);
    res.send(JSON.stringify({ formato: "cmw-pasamanos-1", unidades: "in", ficha, modelo }));
  });
  app.get(`${RUTA}/fichas/:fichaId/modelo.json`, modeloJson);

  const base = "/pasamanos/fichas";
  actions?.read(base, listar);
  actions?.read(base + "/:fichaId", consultar);
  actions?.read(base + "/:fichaId/plano.pdf", plano);
  actions?.read(base + "/:fichaId/despiece.csv", csv);
  actions?.read(base + "/:fichaId/modelo.json", modeloJson);
  actions?.read("/pasamanos/campos", (req, res) => res.json({ unidades: "in", campos: PASAMANOS_CAMPOS,
    aviso: "Los valores de fábrica son ejemplos. Confirma todas las medidas y ajustes antes de fabricar." }));
  function preparar(input) {
    for (const key of ["avance","subida","huellas","descanso"]) {
      if (!String(input.medidas?.[key] ?? "").trim()) actions.reject(422, "Falta la medida " + key + ".");
    }
    const ficha = limpiarFichaPasamanos(input);
    const defaults = PASAMANOS_CAMPOS.filter(([g,k]) => input[g]?.[k] == null).map(([g,k]) => g + "." + k);
    return { ficha, defaults, aviso: "Revisar las medidas y los valores de fábrica con el taller antes de fabricar." };
  }
  actions?.read("/pasamanos/calcular", (req, res) => {
    const data = preparar(req.body);
    const result = respuestaDeCalculo(data.ficha);
    return res.status(result.ok ? 200 : 422).json({ ...data, ...result });
  }, "post");
  actions?.post(base, async (_, input) => {
    let previous;
    if (input.id != null) {
      if (typeof input.id !== "string" || !mongoose.Types.ObjectId.isValid(input.id)) actions.reject(400, "Ficha inválida.");
      previous = await Ficha.findById(input.id).lean();
      if (!previous || !input.guardada || fichaGuardada(previous).guardada !== input.guardada)
        actions.reject(409, "Actualiza la ficha del taller.");
    }
    const data = preparar({ ...previous, ...input, medidas: { ...previous?.medidas, ...input.medidas },
      taller: { ...previous?.taller, ...input.taller } });
    const result = respuestaDeCalculo(data.ficha);
    if (!result.ok) actions.reject(422, result.error);
    return { ...data, action: previous ? "Actualizar ficha de pasamanos" : "Guardar ficha nueva de pasamanos",
      estado: result.estado, pendientes: result.pendientes, resumen: result.resumen, comprobaciones: result.comprobaciones };
  }, async (req, res, auth, preview) => {
    const fields = { ...preview.ficha, updatedByEmail: auth.email };
    const doc = req.body.id
      ? await Ficha.findOneAndUpdate({ _id: req.body.id, updatedAt: new Date(req.body.guardada) }, { $set: fields }, { new: true })
      : await Ficha.create({ ...fields, createdByEmail: auth.email });
    if (!doc) actions.reject(409, "La ficha cambió.");
    return res.json({ ok: true, ficha: fichaGuardada(doc.toObject()) });
  });
}
