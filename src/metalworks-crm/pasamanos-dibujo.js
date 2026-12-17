// Drawings of the handrail model: the same list of shapes is written as SVG for the phone
// and as a PDF sheet (17 x 11 in) for the shop. Nothing here measures; it only draws the model.

import {
  clip, degrees, endPath, PDFDocument, popGraphicsState, pushGraphicsState, rectangle, rgb, StandardFonts,
} from "pdf-lib";
import { decimal, fraccion } from "./pasamanos-calculo.js";

const ACERO = "#1f5f99";
const ACERO_RELLENO = "#dcebf9";
const POSTE_RELLENO = "#b9d2ea";
const CONCRETO = "#6f7a85";
const CONCRETO_RELLENO = "#eceff2";
const COTA = "#2c3a4a";
const TEXTO = "#17212c";
const TENUE = "#66727f";
const ALERTA = "#b42318";
const AVISO = "#8a5a00";
const FUENTE = "-apple-system, 'Helvetica Neue', Helvetica, Arial, sans-serif";

// Maps inches (x, z up) to the page (y down).
class Vista {
  constructor(ox, oy, escala, fuente = 13) {
    Object.assign(this, { ox, oy, k: escala, f: fuente });
  }

  pt(x, z) {
    return [this.ox + x * this.k, this.oy - z * this.k];
  }

  poligono(puntos, trazo, relleno, grosor = 1) {
    return { t: "poli", pts: puntos.map(([x, z]) => this.pt(x, z)), trazo, relleno, grosor };
  }

  linea(a, b, trazo = COTA, grosor = 1, raya = null) {
    return { t: "linea", a: this.pt(...a), b: this.pt(...b), trazo, grosor, raya };
  }

  texto(x, z, s, { ancla = "middle", tam = this.f, color = TEXTO, dx = 0, dy = 0, negrita = false, giro = null } = {}) {
    const [px, py] = this.pt(x, z);
    return { t: "texto", x: px + dx, y: py + dy, s: String(s), tam, ancla, color, negrita, giro };
  }

  cotaH(xa, xb, z, etiqueta, { dy = 0, tam = this.f, arriba = true } = {}) {
    const [x1, y0] = this.pt(xa, z);
    const [x2] = this.pt(xb, z);
    const y = y0 + dy;
    const partes = [{ t: "linea", a: [x1, y], b: [x2, y], trazo: COTA, grosor: 0.9 }];
    for (const x of [x1, x2]) {
      partes.push({ t: "linea", a: [x - 4, y + 4], b: [x + 4, y - 4], trazo: COTA, grosor: 1.2 });
      partes.push({ t: "linea", a: [x, y - 7], b: [x, y + 7], trazo: COTA, grosor: 0.6 });
    }
    partes.push({
      t: "texto", x: (x1 + x2) / 2, y: arriba ? y - 0.45 * tam : y + 1.1 * tam, s: etiqueta, tam,
      ancla: "middle", color: TEXTO, halo: true,
    });
    return partes;
  }

  cotaV(x, za, zb, etiqueta, { dx = 0, tam = this.f, izquierda = true } = {}) {
    const [px0, y1] = this.pt(x, za);
    const [, y2] = this.pt(x, zb);
    const px = px0 + dx;
    const partes = [{ t: "linea", a: [px, y1], b: [px, y2], trazo: COTA, grosor: 0.9 }];
    for (const y of [y1, y2]) {
      partes.push({ t: "linea", a: [px - 4, y + 4], b: [px + 4, y - 4], trazo: COTA, grosor: 1.2 });
      partes.push({ t: "linea", a: [px - 7, y], b: [px + 7, y], trazo: COTA, grosor: 0.6 });
    }
    partes.push({
      t: "texto", x: izquierda ? px - 0.5 * tam : px + 0.5 * tam, y: (y1 + y2) / 2 + 0.35 * tam, s: etiqueta, tam,
      ancla: izquierda ? "end" : "start", color: TEXTO, halo: true,
    });
    return partes;
  }
}

const ORDEN = { Barrote: 0, "Riel inferior": 1, "Riel superior": 1, Poste: 2 };

function acero(v, modelo, grosor = 1) {
  return [...modelo.piezas]
    .sort((a, b) => ORDEN[a.familia] - ORDEN[b.familia])
    .map((q) => v.poligono(q.contorno, ACERO, q.familia === "Poste" ? POSTE_RELLENO : ACERO_RELLENO, grosor));
}

function concreto(v, modelo, grosor = 1.1) {
  const g = modelo.geometria;
  const partes = [v.poligono(g.concreto, CONCRETO, CONCRETO_RELLENO, grosor)];
  if (modelo.resumen.piso) partes.push(v.linea([-10, 0], [g.muro, 0], CONCRETO, grosor));
  // The reference wall at the back of the landing.
  partes.push(v.linea([g.muro, g.muro_z], [g.muro, g.techo + 5], CONCRETO, grosor * 1.4));
  for (let i = 0; i < 6; i += 1) {
    const z = g.muro_z + 3 + (i * (g.techo + 1 - g.muro_z)) / 6;
    partes.push(v.linea([g.muro, z], [g.muro + 2, z + 2], CONCRETO, 0.6));
  }
  return partes;
}

function centro(contorno) {
  return [
    contorno.reduce((suma, [x]) => suma + x, 0) / contorno.length,
    contorno.reduce((suma, [, z]) => suma + z, 0) / contorno.length,
  ];
}

function elevacion(v, modelo) {
  const g = modelo.geometria;
  const r = modelo.resumen;
  const f = v.f;
  const chico = f * 0.85;
  const partes = [...concreto(v, modelo), ...acero(v, modelo)];
  partes.push(v.linea([0, g.z0], [g.run, g.zn], TENUE, 0.9, [6, 4])); // nosing line
  partes.push(...v.cotaH(0, g.run, g.fondo, `Avance ${fraccion(r.avance)}`, { dy: 2.2 * f, arriba: false }));
  partes.push(...v.cotaH(g.run, g.muro, g.fondo, `Descanso ${fraccion(r.descanso)}`, { dy: 2.2 * f, arriba: false }));
  partes.push(...v.cotaV(r.piso ? -10 : -3, g.z0, g.zn, `Subida ${fraccion(r.subida)}`, { dx: -1.2 * f }));
  if (r.piso) partes.push(...v.cotaV(-3, 0, g.z0, fraccion(r.subida_piso), { tam: chico }));
  const pisoLocal = g.zn + (g.fin_riel - g.run) * g.ls;
  partes.push(...v.cotaV(g.muro, pisoLocal, pisoLocal + r.altura_final, `${fraccion(r.altura_final)} final`, { dx: 1.6 * f, izquierda: false }));
  partes.push(...v.cotaH(0, g.primero, g.z0, fraccion(r.retiro_abajo), { dy: 1.5 * f, tam: chico, arriba: false }));
  partes.push(...v.cotaH(g.run, g.frente, g.zn, fraccion(r.retiro_descanso), { dy: 1.5 * f, tam: chico, arriba: false }));
  partes.push(...v.cotaH(g.trasero + g.poste, g.muro, g.muro_z, fraccion(r.trasero_pared), { dy: 1.5 * f, tam: chico, arriba: false }));

  const por = Object.fromEntries(modelo.piezas.map((q) => [q.codigo, q]));
  const giro = (-Math.atan(g.s) * 180) / Math.PI;
  let [x, z] = centro(por["RS-A"].contorno);
  partes.push(v.texto(x, z, `RS-A · ${r.angulo.toFixed(2)}° · diagonal nariz a nariz ${decimal(r.diagonal)}″`,
    { dy: -1.1 * f, giro, tam: chico, color: COTA }));
  [x, z] = centro(por["RS-B"].contorno);
  const caida = r.caida_grados < 1e-9 ? "a nivel" : `${decimal(r.caida_grados, 2)}° hacia la ${r.caida_sentido}`;
  partes.push(v.texto(x, z, `RS-B · descanso ${caida}`, { dy: -2.1 * f, tam: chico, color: COTA }));
  [x, z] = centro(por["RI-A"].contorno);
  partes.push(v.texto(x, z, "RI-A", { dy: 1.7 * f, dx: 1.2 * f, giro, tam: chico, color: COTA }));
  [x, z] = centro(por["RI-C"].contorno);
  partes.push(v.texto(x, z, "RI-C", { dy: -0.9 * f, tam: chico, color: COTA }));
  for (const codigo of ["P01", "P02", "P03"]) {
    const c = por[codigo].contorno;
    partes.push(v.texto(c[0][0] + g.poste / 2, Math.max(...c.map(([, zz]) => zz)), codigo,
      { dy: -0.7 * f, dx: codigo === "P01" ? -1.4 * f : 0, tam: chico, color: COTA, negrita: true }));
  }
  return partes;
}

function limitesElevacion(modelo) {
  const g = modelo.geometria;
  return [modelo.resumen.piso ? -10 : -3, g.muro, g.fondo, g.techo];
}

// Enlarged detail of the bottom rail joint at the landing nosing.
function detalle(modelo, x, y, ancho, alto, f) {
  const g = modelo.geometria;
  const r = modelo.resumen;
  const xa = g.run - 8.5;
  const xb = g.frente + g.poste + 6.5;
  const za = g.zn - 4.2;
  const zb = g.zn + r.holgura + g.riel + 6;
  const k = Math.min(ancho / (xb - xa), alto / (zb - za));
  const v = new Vista(x + (ancho - (xb - xa) * k) / 2 - xa * k, y + alto - (alto - (zb - za) * k) / 2 + za * k, k, f);
  const dentro = [v.poligono(g.concreto, CONCRETO, CONCRETO_RELLENO, 1.4), ...acero(v, modelo, 1.4)];
  dentro.push(v.linea([g.run - 30, g.zn - 30 * g.s], [g.run, g.zn], TENUE, 1.2, [7, 5]));
  const partes = [{ t: "recorte", x, y, ancho, alto, partes: dentro }];
  const hol = fraccion(r.holgura);
  const tam = f * 0.92;
  const sobreRiel = g.zn + r.holgura + g.riel;
  const xn = g.run - 5.2;
  const zLinea = g.zn + (xn - g.run) * g.s;
  partes.push(...v.cotaV(xn, zLinea, zLinea + r.holgura, `${hol} vertical`));
  const xd = g.frente + g.poste + 3.2;
  const zd = g.zn + (xd - g.run) * g.ls;
  partes.push(...v.cotaV(xd, zd, zd + r.holgura, hol, { izquierda: false }));
  partes.push(...v.cotaH(g.run, g.frente, sobreRiel + 3.4, `${fraccion(r.retiro_descanso)} nariz a cara del poste`));
  partes.push(v.linea([g.run, g.zn], [g.run, sobreRiel + 3.4], COTA, 0.6, [3, 3]));
  const giro = (-Math.atan(g.s) * 180) / Math.PI;
  partes.push(v.texto(g.run - 3.6, g.zn - 3.6 * g.s, "Línea de narices", { dy: 1.25 * f, giro, color: TENUE, tam }));
  partes.push(v.texto(g.run - 3, g.zn - 3 * g.s + r.holgura + g.riel, `RI-A · ${r.angulo.toFixed(2)}°`,
    { dy: -1.6 * f, dx: -2.5 * f, giro, color: COTA, tam }));
  partes.push(v.texto((g.run + g.frente) / 2, sobreRiel, "RI-B", { dy: -0.5 * f, color: COTA, tam }));
  partes.push(v.texto(g.frente + g.poste / 2, sobreRiel + 5, "P02",
    { dx: 0.9 * f + (g.poste * k) / 2, ancla: "start", color: COTA, negrita: true, tam }));
  partes.push(v.texto(g.frente + g.poste + 3.2, sobreRiel, "RI-C", { dy: -0.5 * f, color: COTA, tam }));
  partes.push(v.texto(g.run, g.zn, "Nariz del descanso", { dy: 1.5 * f, dx: 0.6 * f, ancla: "start", color: TENUE, tam }));
  return partes;
}

// Plan view: the view's z axis is the stair width.
function planta(v, modelo) {
  const g = modelo.geometria;
  const w = modelo.resumen.ancho;
  const x0 = modelo.resumen.piso ? -10 : 0;
  const partes = [v.poligono([[x0, 0], [g.muro, 0], [g.muro, w], [x0, w]], CONCRETO, "#ffffff", 1.1)];
  for (const x of g.nariz_x) partes.push(v.linea([x, 0], [x, w], CONCRETO, 0.9));
  partes.push(v.linea([g.muro, -2], [g.muro, w + 2], CONCRETO, 2));
  const e = g.poste / 2; // the rail axis sits half a post in from the side
  for (const [a, b, grueso] of [
    [g.inicio, g.fin_riel, g.riel_sup], [g.primero + g.poste, g.frente, g.riel], [g.frente + g.poste, g.trasero, g.riel],
  ]) {
    partes.push(v.poligono([[a, e - grueso / 2], [b, e - grueso / 2], [b, e + grueso / 2], [a, e + grueso / 2]], ACERO, ACERO_RELLENO, 0.9));
  }
  for (const x of [g.primero, g.frente, g.trasero]) {
    partes.push(v.poligono([[x, 0], [x + g.poste, 0], [x + g.poste, g.poste], [x, g.poste]], ACERO, POSTE_RELLENO, 1.1));
  }
  partes.push(...v.cotaV(x0, 0, w, `Ancho ${fraccion(w)}`, { dx: -1.2 * v.f }));
  return partes;
}

// --- SVG ---------------------------------------------------------------------------

const escapa = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
const n2 = (v) => (Math.round(v * 100) / 100).toString();
let recortes = 0;

function aSvg(partes, halo) {
  return partes.map((p) => {
    if (p.t === "poli") {
      return `<polygon points="${p.pts.map(([x, y]) => `${n2(x)},${n2(y)}`).join(" ")}" fill="${p.relleno}" stroke="${p.trazo}" stroke-width="${p.grosor}" stroke-linejoin="round"/>`;
    }
    if (p.t === "linea") {
      const raya = p.raya ? ` stroke-dasharray="${p.raya.join(" ")}"` : "";
      return `<line x1="${n2(p.a[0])}" y1="${n2(p.a[1])}" x2="${n2(p.b[0])}" y2="${n2(p.b[1])}" stroke="${p.trazo}" stroke-width="${p.grosor}"${raya}/>`;
    }
    if (p.t === "recorte") {
      recortes += 1;
      const id = `recorte-pasamanos-${recortes}`;
      return `<clipPath id="${id}"><rect x="${p.x}" y="${p.y}" width="${p.ancho}" height="${p.alto}"/></clipPath><g clip-path="url(#${id})">${aSvg(p.partes, halo)}</g>`;
    }
    const gira = p.giro === null || p.giro === undefined ? "" : ` transform="rotate(${n2(p.giro)} ${n2(p.x)} ${n2(p.y)})"`;
    const borde = halo && p.halo
      ? ` stroke="#ffffff" stroke-width="${n2(p.tam * 0.28)}" paint-order="stroke" stroke-linejoin="round"`
      : "";
    return `<text x="${n2(p.x)}" y="${n2(p.y)}" text-anchor="${p.ancla}" font-size="${n2(p.tam)}" font-weight="${p.negrita ? 600 : 400}" fill="${p.color}"${borde} font-family="${FUENTE}"${gira}>${escapa(p.s)}</text>`;
  }).join("");
}

export function svgElevacion(modelo, fuente = 20, escala = 9) {
  const [x0, x1, z0, z1] = limitesElevacion(modelo);
  const mi = 7.5 * fuente;
  const md = 6.5 * fuente;
  const ma = 2.6 * fuente;
  const mb = 4.2 * fuente;
  const ancho = (x1 - x0) * escala + mi + md;
  const alto = (z1 - z0) * escala + ma + mb;
  const v = new Vista(mi - x0 * escala, ma + z1 * escala, escala, fuente);
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${Math.round(ancho)} ${Math.round(alto)}" role="img" aria-label="Elevación lateral del pasamanos">${aSvg(elevacion(v, modelo), true)}</svg>`;
}

export function svgDetalle(modelo, fuente = 20) {
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 520" role="img" aria-label="Detalle de la unión del riel inferior">${aSvg(detalle(modelo, 0, 0, 900, 520, fuente), true)}</svg>`;
}

// --- Sheet (ANSI B landscape, 1632 x 1056 units = 17 x 11 in at 96 per inch) ----------

const HOJA = { ancho: 1632, alto: 1056 };

function lamina(modelo, fecha = "") {
  const { ancho: W, alto: H } = HOJA;
  const r = modelo.resumen;
  const g = modelo.geometria;
  const f = 13;
  const [x0, x1, z0, z1] = limitesElevacion(modelo);
  const col = 1010;
  const k = Math.min((985 - 190) / (x1 - x0), 455 / (z1 - z0), 215 / r.ancho);
  const ox = 150 - x0 * k;
  const vEl = new Vista(ox, 165 + z1 * k, k, f);
  const plantaY = 165 + (z1 - z0) * k + 105;
  const vPl = new Vista(ox, plantaY + r.ancho * k, k, f);
  const p = [];
  const raya = (xa, ya, xb, yb, grosor = 1) => p.push({ t: "linea", a: [xa, ya], b: [xb, yb], trazo: COTA, grosor });
  const t = (x, y, s, { tam = 13, ancla = "start", color = TEXTO, negrita = false } = {}) =>
    p.push({ t: "texto", x, y, s: String(s), tam, ancla, color, negrita, giro: null });

  p.push({ t: "poli", pts: [[28, 28], [W - 28, 28], [W - 28, H - 28], [28, H - 28]], trazo: COTA, relleno: "none", grosor: 1 });
  raya(28, 118, W - 28, 118);
  raya(col, 118, col, H - 28);
  t(52, 62, "CHICAGO METAL WORKS AND FENCING", { tam: 12, color: COTA });
  t(52, 98, `Pasamanos recto con descanso${modelo.nombre ? ` · ${modelo.nombre.slice(0, 60)}` : ""}`, { tam: 26 });
  t(W - 52, 72, "PRELIMINAR · NO LIBERAR A TALLER SIN REVISIÓN", { ancla: "end", color: ALERTA, negrita: true });
  t(W - 52, 98, fecha, { tam: 12, ancla: "end", color: TENUE });
  t(52, 146, "Elevación lateral", { tam: 14, negrita: true });
  p.push(...elevacion(vEl, modelo));
  t(52, plantaY - 22, "Planta", { tam: 14, negrita: true });
  p.push(...planta(vPl, modelo));
  t(52, H - 42, "Planta con el riel paralelo al costado de la escalera. Cotas en pulgadas.", { tam: 11, color: TENUE });

  const cx = col + 28;
  const cw = W - 28 - col - 56;
  t(cx, 146, "Detalle ampliado · unión del riel inferior", { tam: 14, negrita: true });
  p.push(...detalle(modelo, cx, 158, cw, 250, 12));
  t(cx, 428, "Caras alineadas, sin salto: el riel cambia de pendiente en la nariz del descanso.", { tam: 11.5, color: TENUE });
  raya(col, 440, W - 28, 440);

  let y = 463;
  const seccion = (nombre) => { t(cx, y, nombre, { tam: 14, negrita: true }); y += 20; };
  const fila = (nombre, valor, color = TEXTO) => {
    t(cx, y, nombre, { tam: 12, color });
    t(cx + cw, y, valor, { tam: 12, ancla: "end", color });
    y += 17.5;
  };
  const regla = () => { y -= 4; raya(col, y, W - 28, y, 0.6); y += 21; };

  seccion("Medidas del concreto");
  fila("Avance de la primera nariz a la del descanso", fraccion(r.avance));
  fila("Subida entre las mismas narices", fraccion(r.subida));
  if (r.uniforme) fila(`${r.huellas} huellas y contrahuellas uniformes`, `${fraccion(r.huella)} × ${fraccion(r.contrahuella)}`);
  else fila(`${r.huellas} huellas medidas por escalón`, "ver ficha");
  fila("Pendiente · diagonal nariz a nariz", `${r.angulo.toFixed(2)}° · ${decimal(r.diagonal)}″`);
  fila("Descanso de la nariz a la pared", fraccion(r.descanso));
  if (r.caida_grados < 1e-9) fila("Caída del descanso", "a nivel");
  else {
    fila(`Caída hacia la ${r.caida_sentido} (${r.caida_texto})`,
      `${r.caida_grados.toFixed(2)}° · ${r.desnivel_descanso.toFixed(3)}″ en ${fraccion(r.descanso)}`);
  }
  regla();
  seccion("Trazado en el taller");
  fila("Riel superior, altura final en vertical", fraccion(r.altura_final));
  fila("Riel inferior sobre narices y descanso", fraccion(r.holgura));
  fila("Postes: nariz a cara, abajo · descanso", `${fraccion(r.retiro_abajo)} · ${fraccion(r.retiro_descanso)}`);
  fila("Poste trasero y riel superior a la pared", `${fraccion(r.trasero_pared)} · ${fraccion(r.riel_fin_pared)}`);
  fila("Barrotes: escalera · descanso",
    `${r.barrotes_escalera} a ${fraccion(modelo.tramos[0].luz)} · ${r.barrotes_descanso} a ${fraccion(modelo.tramos[1].luz)}`);
  fila("Inglete en el cambio de pendiente", `${r.inglete.toFixed(2)}° por pieza`);
  regla();
  seccion("Calce para armar al revés");
  if (r.caida_grados < 1e-9) fila("Descanso a nivel: sin calce", "0″");
  else {
    fila(`Apoyos del freno separados ${fraccion(r.apoyos)}`, `${r.calce.toFixed(3)}″`);
    fila(`Calce en el extremo ${g.ls > 0 ? "hacia la escalera" : "hacia la casa"}; el otro apoya directo.`, "");
  }
  regla();
  seccion("Comprobaciones del dibujo");
  const marca = { bien: "bien", aviso: "revisar", alerta: "ALERTA" };
  for (const c of modelo.comprobaciones.slice(0, 6)) {
    fila(c.nombre, `${c.valor.toFixed(2)}″ · ${marca[c.estado]}`, c.estado === "alerta" ? ALERTA : c.estado === "aviso" ? AVISO : TEXTO);
  }
  const alerta = modelo.comprobaciones.find((c) => c.estado === "alerta");
  if (alerta) {
    t(cx, Math.min(y + 2, H - 38), alerta.texto.length > 98 ? `${alerta.texto.slice(0, 98)}…` : alerta.texto,
      { tam: 11.5, color: ALERTA, negrita: true });
  }
  return p;
}

export function laminaSvg(modelo, fecha = "") {
  const { ancho, alto } = HOJA;
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${ancho} ${alto}"><rect width="${ancho}" height="${alto}" fill="#ffffff"/>${aSvg(lamina(modelo, fecha), false)}</svg>`;
}

// --- Shop layout sheet: one row per piece, with the marks measured along the rails -----

const COLUMNAS = [0, 46, 150, 254, 310, 366, 476, 614]; // x of each column inside a 760-wide block
const FILAS_POR_COLUMNA = 37;

function filasDeMarcas(modelo) {
  const medida = (v) => `${fraccion(v)} (${v.toFixed(3)})`;
  const marca = (m) => (m ? `${m.pieza} · ${fraccion(m.dist)} (${m.dist.toFixed(3)})` : "");
  const angulo = (v) => `${v.toFixed(2)}°`;
  const filas = [];
  const grupo = (titulo, cabecera, piezas, celdas) => {
    if (!piezas.length) return;
    filas.push({ titulo }, { cabecera });
    for (const q of piezas) filas.push({ celdas: celdas(q), nota: q.cruza });
  };
  const de = (familia, tramo) => modelo.piezas.filter((q) => q.familia === familia && (!tramo || q.tramo === tramo));
  grupo("Rieles", ["Pieza", "Cara inferior", "Cara superior", "Corte A", "Corte B", "Largo máximo", "", ""],
    modelo.piezas.filter((q) => q.familia.startsWith("Riel")),
    (q) => [q.codigo, medida(q.lado1), medida(q.lado2), angulo(q.ang_a), angulo(q.ang_b), medida(q.largo), "", ""]);
  const verticales = ["Pieza", "Lado calle", "Lado pared", "Abajo", "Arriba", "A nivel", "Sobre riel inferior", "Sobre riel superior"];
  const vertical = (q) => [q.codigo, medida(q.lado1), medida(q.lado2), angulo(q.ang_a), angulo(q.ang_b), medida(q.nivel), marca(q.marca_inf), marca(q.marca_sup)];
  grupo("Postes · «a nivel» desde la primera nariz", verticales, de("Poste"), vertical);
  for (const t of modelo.tramos) {
    const barrotes = de("Barrote", t.nombre);
    // Along the tube the marks repeat at this step (face to face of consecutive pickets).
    const [a, b] = barrotes;
    const paso = b && a.marca_sup.pieza === b.marca_sup.pieza ? ` · sobre el riel se repite cada ${medida(b.marca_sup.dist - a.marca_sup.dist)}` : "";
    grupo(`Barrotes ${t.nombre === "escalera" ? "de la escalera" : "del descanso"} · ${t.cuenta} · espacios iguales de ${medida(t.luz)} a nivel${paso}`,
      verticales, barrotes, vertical);
  }
  return filas;
}

function hojasDeMarcas(modelo, fecha = "") {
  const { ancho: W, alto: H } = HOJA;
  const filas = filasDeMarcas(modelo);
  const porHoja = FILAS_POR_COLUMNA * 2;
  const hojas = [];
  for (let inicio = 0; inicio < filas.length; inicio += porHoja) {
    const p = [];
    const t = (x, y, s, { tam = 12, ancla = "start", color = TEXTO, negrita = false } = {}) =>
      p.push({ t: "texto", x, y, s: String(s), tam, ancla, color, negrita, giro: null });
    const raya = (xa, ya, xb, yb, grosor = 0.6) => p.push({ t: "linea", a: [xa, ya], b: [xb, yb], trazo: COTA, grosor });
    p.push({ t: "poli", pts: [[28, 28], [W - 28, 28], [W - 28, H - 28], [28, H - 28]], trazo: COTA, relleno: "none", grosor: 1 });
    raya(28, 118, W - 28, 118, 1);
    t(52, 62, "CHICAGO METAL WORKS AND FENCING", { color: COTA });
    t(52, 98, `Hoja de marcas y cortes${modelo.nombre ? ` · ${modelo.nombre.slice(0, 60)}` : ""}`, { tam: 26 });
    t(W - 52, 72, "PRELIMINAR · NO LIBERAR A TALLER SIN REVISIÓN", { tam: 13, ancla: "end", color: ALERTA, negrita: true });
    t(W - 52, 98, `${fecha}${hojas.length ? ` · hoja ${hojas.length + 2}` : ""}`, { ancla: "end", color: TENUE });
    t(52, 142, "«Sobre riel»: con la cinta a lo largo del tubo, hasta la cara del barrote o poste del lado de la calle. «A nivel»: en horizontal desde la cara del poste.",
      { tam: 12.5 });
    t(52, 160, "RI-A y RI-C se miden desde el corte contra el poste, por la cara superior. RI-B y RS-B, desde el inglete. RS-A, desde el extremo de abajo, por la cara inferior.",
      { tam: 12.5 });
    t(52, 178, "Largos geométricos de punta a punta, sin descuento por soldadura ni disco. Cortes en grados respecto a escuadra. Entre paréntesis, pulgadas decimales.",
      { tam: 12.5, color: TENUE });
    filas.slice(inicio, inicio + porHoja).forEach((fila, i) => {
      const x = 52 + Math.floor(i / FILAS_POR_COLUMNA) * 782;
      const y = 214 + (i % FILAS_POR_COLUMNA) * 21;
      if (fila.titulo) {
        t(x, y, fila.titulo, { tam: 13, negrita: true });
      } else {
        const celdas = fila.cabecera || fila.celdas;
        celdas.forEach((celda, c) => t(x + COLUMNAS[c], y, celda, {
          tam: fila.cabecera ? 10.5 : 11, color: fila.cabecera ? TENUE : TEXTO, negrita: !fila.cabecera && c === 0,
        }));
        if (fila.nota) t(x + 756, y, "*", { tam: 14, color: ALERTA, negrita: true });
        raya(x, y + 6, x + 752, y + 6, fila.cabecera ? 0.9 : 0.3);
      }
    });
    if (filas.some((fila) => fila.nota)) {
      t(52, H - 42, "* Cruza el cambio de pendiente: copiar la forma del extremo del dibujo.", { tam: 11.5, color: ALERTA });
    }
    hojas.push(p);
  }
  return hojas;
}

export function hojaDeMarcasSvg(modelo, fecha = "") {
  const { ancho, alto } = HOJA;
  return hojasDeMarcas(modelo, fecha).map((hoja) =>
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${ancho} ${alto}"><rect width="${ancho}" height="${alto}" fill="#ffffff"/>${aSvg(hoja, false)}</svg>`);
}

// --- PDF ---------------------------------------------------------------------------

function color(hex) {
  const v = Number.parseInt(hex.slice(1), 16);
  return rgb(((v >> 16) & 255) / 255, ((v >> 8) & 255) / 255, (v & 255) / 255);
}

// The built-in PDF fonts cover Latin-1 only.
const SIN_GLIFO = { "″": '"', "…": "...", "≈": "aprox.", "—": "-", "−": "-", "‹": "<" };

function textoPdf(s, fuente) {
  return Array.from(String(s), (letra) => {
    const cambio = SIN_GLIFO[letra] ?? letra;
    try { fuente.encodeText(cambio); return cambio; } catch { return "?"; }
  }).join("");
}

export async function laminaPdf(modelo, fecha = "") {
  const escala = 0.75; // 96 units per inch on the sheet, 72 points per inch in the PDF
  const alto = HOJA.alto * escala;
  const doc = await PDFDocument.create();
  doc.setTitle(`Pasamanos ${modelo.nombre || ""}`.trim());
  doc.setAuthor("Chicago Metal Works & Fencing");
  let pagina = null;
  const normal = await doc.embedFont(StandardFonts.Helvetica);
  const negrita = await doc.embedFont(StandardFonts.HelveticaBold);
  const X = (x) => x * escala;
  const Y = (y) => alto - y * escala;

  const dibuja = (partes) => {
    for (const p of partes) {
      if (p.t === "poli") {
        const ruta = `${p.pts.map(([x, y], i) => `${i ? "L" : "M"} ${X(x).toFixed(2)} ${(y * escala).toFixed(2)}`).join(" ")} Z`;
        pagina.drawSvgPath(ruta, {
          x: 0, y: alto, borderColor: color(p.trazo), borderWidth: p.grosor * escala,
          ...(p.relleno === "none" ? {} : { color: color(p.relleno) }),
        });
      } else if (p.t === "linea") {
        pagina.drawLine({
          start: { x: X(p.a[0]), y: Y(p.a[1]) }, end: { x: X(p.b[0]), y: Y(p.b[1]) },
          thickness: p.grosor * escala, color: color(p.trazo),
          ...(p.raya ? { dashArray: p.raya.map((v) => v * escala) } : {}),
        });
      } else if (p.t === "recorte") {
        pagina.pushOperators(pushGraphicsState(), rectangle(X(p.x), Y(p.y + p.alto), p.ancho * escala, p.alto * escala), clip(), endPath());
        dibuja(p.partes);
        pagina.pushOperators(popGraphicsState());
      } else {
        const fuente = p.negrita ? negrita : normal;
        const tam = p.tam * escala;
        const s = textoPdf(p.s, fuente);
        if (!s) continue;
        const largo = fuente.widthOfTextAtSize(s, tam);
        const corre = p.ancla === "middle" ? largo / 2 : p.ancla === "end" ? largo : 0;
        const angulo = ((p.giro ? -p.giro : 0) * Math.PI) / 180;
        pagina.drawText(s, {
          x: X(p.x) - corre * Math.cos(angulo), y: Y(p.y) - corre * Math.sin(angulo),
          size: tam, font: fuente, color: color(p.color), rotate: degrees(p.giro ? -p.giro : 0),
        });
      }
    }
  };
  for (const hoja of [lamina(modelo, fecha), ...hojasDeMarcas(modelo, fecha)]) {
    pagina = doc.addPage([HOJA.ancho * escala, alto]);
    dibuja(hoja);
  }
  return Buffer.from(await doc.save());
}
