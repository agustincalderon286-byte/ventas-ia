// Straight handrail with an in-line landing, computed from the concrete measurements.
// One calculation feeds the phone sheet, the drawing, the PDF, the cut list and the FreeCAD
// export. Units are inches. The worked example in tests/fixtures was validated against the
// shop's reference drawing; change the geometry only together with that fixture.

export const MM = 25.4;
const EPS = 1e-8;

// [group, key, Spanish label, factory value]
export const PASAMANOS_CAMPOS = [
  ["medidas", "avance", "Avance horizontal", "55"],
  ["medidas", "subida", "Subida vertical", "35"],
  ["medidas", "huellas", "Número de huellas", "5"],
  ["medidas", "descanso", "Fondo del descanso", "50"],
  ["medidas", "caida_modo", "Cómo se midió la caída", "grados"],
  ["medidas", "caida_grados", "Caída del descanso en grados", "1"],
  ["medidas", "caida_desnivel", "Desnivel medido con el nivel", ""],
  ["medidas", "caida_distancia", "Distancia horizontal del nivel", ""],
  ["medidas", "caida_sentido", "Sentido de la caída", "escalera"],
  ["medidas", "por_escalon", "Escalones desiguales", false],
  ["medidas", "huellas_reales", "Huellas por escalón", []],
  ["medidas", "contrahuellas_reales", "Contrahuellas por escalón", []],
  ["medidas", "piso", "Dibujar el piso inferior", true],
  ["medidas", "subida_piso", "Subida del piso a la primera huella", "7"],
  ["medidas", "ancho_escalera", "Ancho de la escalera", "42"],
  ["taller", "altura_final", "Altura final del riel superior", "37"],
  ["taller", "holgura_inferior", "Holgura bajo el riel inferior", "3/4"],
  ["taller", "retiro_abajo", "Nariz a cara del poste de abajo", "4"],
  ["taller", "retiro_descanso", "Nariz del descanso a cara del poste", "4"],
  ["taller", "trasero_pared", "Cara del poste trasero a la pared", "3"],
  ["taller", "riel_fin_pared", "Extremo del riel superior a la pared", "3"],
  ["taller", "riel_inicio", "Arranque del riel superior detrás de la primera nariz", "0"],
  ["taller", "poste", "Poste, tubo cuadrado", "1"],
  ["taller", "pared_poste", "Espesor de pared del poste", "0.12"],
  ["taller", "riel_superior", "Riel superior, tubo cuadrado", "1"],
  ["taller", "riel_inferior", "Riel inferior, tubo cuadrado", "1 1/2"],
  ["taller", "pared_riel", "Espesor de pared de los rieles", "0.12"],
  ["taller", "barrote", "Barrote, sección cuadrada", "3/4"],
  ["taller", "pared_barrote", "Espesor de pared del barrote (0 = macizo)", "0"],
  ["taller", "luz_barrotes", "Luz libre máxima entre barrotes", "3 3/4"],
  ["taller", "apoyos_calce", "Distancia entre apoyos del freno", ""],
  ["taller", "meta_hueco", "Meta del taller para el hueco triangular", "5 1/2"],
];
const ETIQUETA = new Map(PASAMANOS_CAMPOS.map(([g, k, e]) => [`${g}.${k}`, e]));

export function fichaDeFabrica() {
  const ficha = { nombre: "", cliente: "", notas: "", medidas: {}, taller: {} };
  for (const [grupo, clave, , valor] of PASAMANOS_CAMPOS) {
    ficha[grupo][clave] = Array.isArray(valor) ? [...valor] : valor;
  }
  return ficha;
}

export class ErrorDeFicha extends Error {
  constructor(mensaje, campo = null) {
    super(mensaje);
    this.name = "ErrorDeFicha";
    this.campo = campo;
  }
}

const FRACCIONES = { "½": " 1/2", "¼": " 1/4", "¾": " 3/4", "⅛": " 1/8", "⅜": " 3/8", "⅝": " 5/8", "⅞": " 7/8" };
const NUMERO = "(\\d+(?:\\.\\d*)?|\\.\\d+)";
const SOLO_NUMERO = new RegExp(`^${NUMERO}$`);
const SOLO_FRACCION = /^(\d+)\s*\/\s*(\d+)$/;
const MIXTO = /^(\d+)(?:\s+|\s*-\s*)(\d+)\s*\/\s*(\d+)$/;
const PIES = /^\s*(\d+(?:\.\d+)?)\s*(?:'|′|’|ft|pies|pie)\s*(.*)$/s;
const SOBRAS = ["pulgadas", "pulgada", "pulg", "inches", "inch", "in", "″", "”", "“", '"', "°", "grados"];

// Reads 11.75, 11,75, 11 3/4, 11-3/4, 3/4, 11¾ and 4' 7 1/2". Returns null when it is not a measure.
export function leerPulgadas(texto) {
  if (typeof texto === "boolean" || texto === null || texto === undefined) return null;
  if (typeof texto === "number") return Number.isFinite(texto) ? texto : null;
  let s = String(texto).trim().toLowerCase();
  for (const [simbolo, reemplazo] of Object.entries(FRACCIONES)) s = s.split(simbolo).join(reemplazo);
  s = s.split(",").join(".");
  for (const sobra of SOBRAS) s = s.split(sobra).join(" ");
  let pies = 0;
  let m = PIES.exec(s);
  if (m) {
    pies = Number(m[1]) * 12;
    s = m[2];
    if (!s.trim()) return pies;
  }
  s = s.replace(/\s+/g, " ").trim();
  let signo = 1;
  if (s.startsWith("-")) {
    signo = -1;
    s = s.slice(1).trim();
  }
  m = SOLO_NUMERO.exec(s);
  if (m) return signo * (pies + Number(m[1]));
  m = SOLO_FRACCION.exec(s);
  if (m && Number(m[2])) return signo * (pies + Number(m[1]) / Number(m[2]));
  m = MIXTO.exec(s);
  if (m && Number(m[3])) return signo * (pies + Number(m[1]) + Number(m[2]) / Number(m[3]));
  return null;
}

function redondeaPar(x) {
  const piso = Math.floor(x);
  const resto = x - piso;
  if (resto > 0.5) return piso + 1;
  if (resto < 0.5) return piso;
  return piso % 2 === 0 ? piso : piso + 1;
}

// 55 -> 55″, 11.75 -> 11 3/4″, rounded to the sixteenth.
export function fraccion(valor, denominador = 16) {
  const signo = valor < -1e-9 ? "-" : "";
  const partes = redondeaPar(Math.abs(valor) * denominador);
  const entero = Math.floor(partes / denominador);
  let resto = partes % denominador;
  if (!resto) return `${signo}${entero}″`;
  let d = denominador;
  while (resto % 2 === 0) {
    resto /= 2;
    d /= 2;
  }
  return entero ? `${signo}${entero} ${resto}/${d}″` : `${signo}${resto}/${d}″`;
}

export function decimal(valor, cifras = 3) {
  const texto = valor.toFixed(cifras);
  return texto.includes(".") ? texto.replace(/0+$/, "").replace(/\.$/, "") : texto;
}

const grados = (radianes) => (radianes * 180) / Math.PI;

function numero(ficha, grupo, clave, { minimo = 0, estricto = true, vacio = null } = {}) {
  const campo = `${grupo}.${clave}`;
  const etiqueta = ETIQUETA.get(campo);
  const crudo = ficha?.[grupo]?.[clave];
  if (crudo === null || crudo === undefined || String(crudo).trim() === "") {
    if (vacio !== null) return vacio;
    throw new ErrorDeFicha(`Falta: ${etiqueta}.`, campo);
  }
  const valor = leerPulgadas(crudo);
  if (valor === null) {
    throw new ErrorDeFicha(`No entendí «${String(crudo).slice(0, 40)}» en ${etiqueta}. Usa 11.75 o 11 3/4.`, campo);
  }
  if (valor < minimo || (estricto && valor <= minimo)) {
    throw new ErrorDeFicha(`${etiqueta}: debe ser ${estricto ? "mayor que" : "al menos"} ${decimal(minimo)}.`, campo);
  }
  if (valor > 2000) throw new ErrorDeFicha(`${etiqueta}: la medida es demasiado grande.`, campo);
  return valor;
}

function lista(ficha, clave, cuantos) {
  const campo = `medidas.${clave}`;
  const etiqueta = ETIQUETA.get(campo);
  const crudos = Array.isArray(ficha?.medidas?.[clave]) ? ficha.medidas[clave] : [];
  if (crudos.length !== cuantos) throw new ErrorDeFicha(`${etiqueta}: captura las ${cuantos} medidas.`, campo);
  return crudos.map((crudo, i) => {
    const valor = String(crudo ?? "").trim() ? leerPulgadas(crudo) : null;
    if (valor === null || valor <= 0 || valor > 2000) {
      throw new ErrorDeFicha(`${etiqueta}: revisa el escalón ${i + 1}.`, `${campo}.${i}`);
    }
    return valor;
  });
}

function parametros(ficha) {
  const med = ficha?.medidas || {};
  const p = {};
  const huellas = leerPulgadas(med.huellas ?? "");
  if (huellas === null || !Number.isInteger(huellas) || huellas < 1 || huellas > 30) {
    throw new ErrorDeFicha("Número de huellas: ingresa un entero entre 1 y 30.", "medidas.huellas");
  }
  const n = huellas;
  const avance = numero(ficha, "medidas", "avance");
  const subida = numero(ficha, "medidas", "subida");
  Object.assign(p, { avance_medido: avance, subida_medida: subida, huellas: n, por_escalon: Boolean(med.por_escalon) });
  if (p.por_escalon) {
    p.anchos = lista(ficha, "huellas_reales", n);
    p.altos = lista(ficha, "contrahuellas_reales", n);
  } else {
    p.anchos = Array(n).fill(avance / n);
    p.altos = Array(n).fill(subida / n);
  }
  p.piso = Boolean(med.piso);
  p.subida_piso = p.piso ? numero(ficha, "medidas", "subida_piso") : 0;
  p.descanso = numero(ficha, "medidas", "descanso");
  p.ancho = numero(ficha, "medidas", "ancho_escalera", { vacio: 42 });

  let modo = med.caida_modo ?? "grados";
  const sentido = med.caida_sentido ?? "escalera";
  if (sentido !== "escalera" && sentido !== "pared") {
    throw new ErrorDeFicha("Indica hacia dónde cae el descanso.", "medidas.caida_sentido");
  }
  let pendiente;
  if (modo === "nivel") {
    const desnivel = numero(ficha, "medidas", "caida_desnivel", { estricto: false });
    const distancia = numero(ficha, "medidas", "caida_distancia");
    pendiente = desnivel / distancia;
    p.caida_texto = `${fraccion(desnivel)} en ${fraccion(distancia)} con nivel y cinta`;
    p.caida_desnivel = desnivel;
    p.caida_distancia = distancia;
  } else {
    modo = "grados";
    const angulo = numero(ficha, "medidas", "caida_grados", { estricto: false, vacio: 0 });
    if (angulo >= 20) {
      throw new ErrorDeFicha("La caída del descanso en grados parece demasiado grande.", "medidas.caida_grados");
    }
    pendiente = Math.tan((angulo * Math.PI) / 180);
    p.caida_texto = `${decimal(angulo, 2)}°`;
  }
  p.caida_modo = modo;
  p.caida_sentido = sentido;
  // Positive: the concrete rises from the nosing to the wall (water runs toward the stair).
  p.pend_descanso = sentido === "escalera" ? pendiente : -pendiente;

  for (const [clave, estricto] of [
    ["altura_final", true], ["holgura_inferior", true], ["retiro_abajo", false], ["retiro_descanso", true],
    ["trasero_pared", false], ["riel_fin_pared", false], ["riel_inicio", false], ["poste", true],
    ["pared_poste", true], ["riel_superior", true], ["riel_inferior", true], ["pared_riel", true],
    ["barrote", true], ["pared_barrote", false], ["luz_barrotes", true], ["meta_hueco", true],
  ]) {
    p[clave] = numero(ficha, "taller", clave, { estricto });
  }
  p.apoyos_calce = numero(ficha, "taller", "apoyos_calce", { vacio: 0 }) || null;
  return p;
}

function entre(x0, x1, abajo, arriba, quiebresAbajo = [], quiebresArriba = []) {
  if (x1 <= x0) throw new ErrorDeFicha("Una pieza quedó sin longitud. Revisa retiros y perfiles.");
  const bajos = [x0, ...quiebresAbajo.filter((q) => x0 < q && q < x1), x1].map((x) => [x, abajo(x)]);
  const altos = [x0, ...quiebresArriba.filter((q) => x0 < q && q < x1), x1].map((x) => [x, arriba(x)]);
  if ([...bajos, ...altos].some(([x]) => arriba(x) - abajo(x) <= EPS)) {
    throw new ErrorDeFicha("El riel superior queda por debajo del inferior. Revisa la altura final.", "taller.altura_final");
  }
  return [...bajos, ...altos.reverse()];
}

function largoDe(contorno, [ux, uz]) {
  const proy = contorno.map(([x, z]) => x * ux + z * uz);
  return Math.max(...proy) - Math.min(...proy);
}

const dist = (a, b) => Math.hypot(b[0] - a[0], b[1] - a[1]);
const seis = (v) => Math.round(v * 1e6) / 1e6;
const cuatro = (v) => Math.round(v * 1e4) / 1e4;

function perfilDe(seccion, pared) {
  return pared ? `Tubo cuadrado ${fraccion(seccion)} × ${decimal(pared)}″ de pared` : `Barra maciza ${fraccion(seccion)}`;
}

// Returns the whole model (plain JSON) or throws ErrorDeFicha naming the field to fix.
export function calcularPasamanos(ficha) {
  const p = parametros(ficha);
  const n = p.huellas;
  const z0 = p.subida_piso;
  const X = [0];
  const Z = [z0];
  for (let i = 0; i < n; i += 1) {
    X.push(X[i] + p.anchos[i]);
    Z.push(Z[i] + p.altos[i]);
  }
  const run = X[n];
  const zn = Z[n];
  const subida = zn - z0;
  const s = subida / run;
  const normal = Math.hypot(1, s);
  const ls = p.pend_descanso;
  const ln = Math.hypot(1, ls);
  if (ls >= s - 1e-6) {
    throw new ErrorDeFicha("La caída del descanso debe ser menor que la pendiente de la escalera.", "medidas.caida_grados");
  }
  const muro = run + p.descanso;
  const poste = p.poste;
  const riel = p.riel_inferior;
  const rielSup = p.riel_superior;
  const rt = p.pared_riel;
  const pt = p.pared_poste;
  const bt = p.pared_barrote;
  const barrote = p.barrote;
  if (rt >= Math.min(riel, rielSup) / 2) throw new ErrorDeFicha("El espesor de pared no cabe en los rieles.", "taller.pared_riel");
  if (pt >= poste / 2) throw new ErrorDeFicha("El espesor de pared no cabe en el poste.", "taller.pared_poste");
  if (bt >= barrote / 2) throw new ErrorDeFicha("El espesor de pared no cabe en el barrote.", "taller.pared_barrote");
  const holgura = p.holgura_inferior;
  const primero = p.retiro_abajo;
  const frente = run + p.retiro_descanso;
  const trasero = muro - p.trasero_pared - poste;
  const finRiel = muro - p.riel_fin_pared;
  const inicio = p.riel_inicio;
  if (primero + poste > p.anchos[0] + EPS) {
    throw new ErrorDeFicha("El poste de abajo no cabe en la primera huella con ese retiro.", "taller.retiro_abajo");
  }
  if (inicio > primero) {
    throw new ErrorDeFicha("El riel superior debe arrancar antes del poste de abajo.", "taller.riel_inicio");
  }
  if (frente + poste >= trasero) {
    throw new ErrorDeFicha("Los dos postes no caben en el descanso. Revisa el fondo y los retiros.", "medidas.descanso");
  }
  if (!(trasero + poste - EPS <= finRiel && finRiel <= muro + EPS)) {
    throw new ErrorDeFicha("El riel superior debe cubrir el poste trasero y terminar antes de la pared.", "taller.riel_fin_pared");
  }

  const altoRiel = zn + p.altura_final; // top face of the top rail above the landing nosing
  const bajoRiel = zn + holgura; // bottom face of the bottom rail above the landing nosing
  const descansoZ = (x) => (x - run) * ls;
  // Both faces, offset perpendicular to the rail, share the mitre line.
  const esquina = (z, desplazo) => {
    const x = run + (desplazo * (ln - normal)) / (s - ls);
    return [x, z + descansoZ(x) + desplazo * ln];
  };
  const zEnRiel = (z, desplazo, x) => {
    const [kx, kz] = esquina(z, desplazo);
    return kz + Math.min(x - kx, 0) * s + Math.max(x - kx, 0) * ls;
  };
  const bajoSuperior = (x) => zEnRiel(altoRiel, -rielSup, x);
  const sobreInferior = (x) => zEnRiel(bajoRiel, riel, x);
  const caraInferior = (x) => zEnRiel(bajoRiel, 0, x);
  const sobreInferiorDescanso = (x) => bajoRiel + riel * ln + descansoZ(x);
  const caraInferiorDescanso = (x) => bajoRiel + descansoZ(x);

  const angEscalera = grados(Math.atan(s));
  const angDescanso = grados(Math.atan(Math.abs(ls)));
  const piezas = [];
  const redondo = (puntos) => puntos.map(([x, z]) => [seis(x), seis(z)]);

  function agrega(codigo, familia, seccion, pared, contorno, direccion, hueco, datos) {
    const pieza = {
      codigo, familia, seccion, pared, perfil: perfilDe(seccion, pared),
      contorno: redondo(contorno), hueco: hueco ? redondo(hueco) : null,
      direccion, largo: largoDe(contorno, direccion), marca: "", nota: "", ...datos,
    };
    piezas.push(pieza);
    return pieza;
  }

  function corteRiel(contorno, [ux, uz]) {
    const [p0, p1, p2, p3] = contorno;
    const angulo = (a, b) => {
      const cx = b[0] - a[0];
      const cz = b[1] - a[1];
      return grados(Math.atan2(Math.abs(cx * ux + cz * uz), Math.abs(-cx * uz + cz * ux)));
    };
    return {
      ang_a: angulo(p0, p3), ang_b: angulo(p1, p2), lado1: dist(p0, p1), lado2: dist(p3, p2),
      lado1_nombre: "cara inferior", lado2_nombre: "cara superior",
    };
  }

  function parConInglete(codigo, familia, x0, x1, z, [a, b], seccion, refA, refB) {
    const tramo = (desplazo, sube) => {
      const quiebre = esquina(z, desplazo);
      if (sube) return [[x0, z + desplazo * normal + (x0 - run) * s], quiebre];
      return [quiebre, [x1, z + descansoZ(x1) + desplazo * ln]];
    };
    for (const [sufijo, sube] of [["A", true], ["B", false]]) {
      const lazo = (d0, d1) => [...tramo(d0, sube), ...tramo(d1, sube).reverse()];
      const direccion = sube ? [1 / normal, s / normal] : [1 / ln, ls / ln];
      const contorno = lazo(a, b);
      const otro = `${codigo}-${sube ? "B" : "A"}`;
      agrega(`${codigo}-${sufijo}`, familia, seccion, rt, contorno, direccion, lazo(a + rt, b - rt), {
        ref_a: sube ? refA : `Inglete con ${otro} en el cambio de pendiente`,
        ref_b: sube ? `Inglete con ${otro} en el cambio de pendiente` : refB,
        tramo: sube ? "escalera" : "descanso",
        ...corteRiel(contorno, direccion),
      });
    }
  }

  parConInglete("RS", "Riel superior", inicio, finRiel, altoRiel, [-rielSup, 0], rielSup,
    `Corte a plomo a ${fraccion(inicio)} detrás de la primera nariz. Remate o extensión por definir`,
    `Corte a plomo a ${fraccion(p.riel_fin_pared)} de la pared. Tapa o remate por definir`);
  parConInglete("RI", "Riel inferior", primero + poste, frente, bajoRiel, [0, riel], riel,
    "Corte a plomo contra la cara de P01", "Corte a plomo contra la cara de P02");
  const quiebreInf = esquina(bajoRiel, riel)[0];
  const quiebreSup = esquina(altoRiel, -rielSup)[0];
  if (!(primero + poste < quiebreInf && quiebreInf <= run + EPS)) {
    throw new ErrorDeFicha("El riel inferior inclinado no cabe entre el poste de abajo y la nariz del descanso.", "taller.retiro_abajo");
  }
  const direccionDescanso = [1 / ln, ls / ln];
  const contornoC = entre(frente + poste, trasero, caraInferiorDescanso, sobreInferiorDescanso);
  agrega("RI-C", "Riel inferior", riel, rt, contornoC, direccionDescanso,
    entre(frente + poste, trasero, (x) => caraInferiorDescanso(x) + rt * ln, (x) => sobreInferiorDescanso(x) - rt * ln), {
      ref_a: "Corte a plomo contra la cara de P02", ref_b: "Corte a plomo contra la cara de P03",
      tramo: "descanso", ...corteRiel(contornoC, direccionDescanso),
    });

  // Marks for laying out with the tape on the tube, not level: measured along the rail face
  // where the picket sits, up to the street-side face of the picket.
  const marcaSuperior = (x) => (x <= quiebreSup + EPS
    ? { pieza: "RS-A", dist: (x - inicio) * normal }
    : { pieza: "RS-B", dist: (x - quiebreSup) * ln });
  const marcaInferior = (x, grupo) => {
    if (grupo === "D") return { pieza: "RI-C", dist: (x - (frente + poste)) * ln };
    if (x <= quiebreInf + EPS) return { pieza: "RI-A", dist: (x - (primero + poste)) * normal };
    return { pieza: "RI-B", dist: (x - quiebreInf) * ln };
  };

  const vertical = (x0, x1, abajo, arriba, quiebres) => ({
    ang_a: grados(Math.atan(Math.abs(abajo(x1) - abajo(x0)) / (x1 - x0))),
    ang_b: grados(Math.atan(Math.abs(arriba(x1) - arriba(x0)) / (x1 - x0))),
    lado1: arriba(x0) - abajo(x0), lado2: arriba(x1) - abajo(x1),
    lado1_nombre: "lado hacia la calle", lado2_nombre: "lado hacia la pared",
    cruza: quiebres.some((q) => x0 < q && q < x1),
  });

  for (const [codigo, x] of [["P01", primero], ["P02", frente], ["P03", trasero]]) {
    const abajo = codigo === "P01";
    const base = abajo ? () => z0 : (xx) => zn + descansoZ(xx);
    const refA = abajo
      ? "A escuadra sobre la primera huella. Placa base y anclaje por definir"
      : `${Math.abs(ls) < 1e-9 ? "A escuadra sobre el descanso" : "Sigue la caída del descanso"}. Placa base y anclaje por definir`;
    agrega(codigo, "Poste", poste, pt, entre(x, x + poste, base, bajoSuperior, [], [quiebreSup]), [0, 1],
      entre(x + pt, x + poste - pt, base, bajoSuperior, [], [quiebreSup]), {
        ref_a: refA, ref_b: "Bajo el riel superior, soldado", tramo: abajo ? "escalera" : "descanso",
        nivel: x, marca_sup: marcaSuperior(x), marca_inf: null,
        ...vertical(x, x + poste, base, bajoSuperior, [quiebreSup]),
      });
  }

  const tramos = [];
  for (const [grupo, izq, der, nombre] of [["E", primero + poste, frente, "escalera"], ["D", frente + poste, trasero, "descanso"]]) {
    const claro = der - izq;
    const cuenta = Math.max(1, Math.ceil((claro - p.luz_barrotes) / (barrote + p.luz_barrotes) - EPS));
    const luz = (claro - cuenta * barrote) / (cuenta + 1);
    if (luz <= 0 || cuenta > 150) {
      throw new ErrorDeFicha("Revisa el barrote o la luz libre: no se pueden repartir.", "taller.luz_barrotes");
    }
    tramos.push({ grupo, nombre, izquierda: izq, derecha: der, claro, cuenta, luz });
    const pie = grupo === "E" ? sobreInferior : sobreInferiorDescanso;
    for (let i = 0; i < cuenta; i += 1) {
      const x = izq + luz + i * (barrote + luz);
      const contorno = entre(x, x + barrote, pie, bajoSuperior, [quiebreInf], [quiebreSup]);
      const hueco = bt ? entre(x + bt, x + barrote - bt, pie, bajoSuperior, [quiebreInf], [quiebreSup]) : null;
      const datos = vertical(x, x + barrote, pie, bajoSuperior, [quiebreInf, quiebreSup]);
      agrega(`${grupo}${String(i + 1).padStart(2, "0")}`, "Barrote", barrote, bt, contorno, [0, 1], hueco, {
        ref_a: "Sobre el riel inferior", ref_b: "Bajo el riel superior", tramo: nombre,
        nivel: x - izq, marca_sup: marcaSuperior(x), marca_inf: marcaInferior(x, grupo),
        ...datos,
        marca: `${fraccion(x - izq)} (${(x - izq).toFixed(3)}″) desde la cara del poste, lado de la calle`,
        nota: datos.cruza ? "Cruza el cambio de pendiente: copiar el extremo del dibujo" : "",
      });
    }
  }

  // The bottom rail must arrive lined up on both sides of the landing post.
  const salto = Math.max(
    Math.abs(caraInferior(frente) - caraInferiorDescanso(frente)),
    Math.abs(sobreInferior(frente) - sobreInferiorDescanso(frente)),
    Math.abs(caraInferior(frente + poste) - caraInferiorDescanso(frente + poste)),
  );

  // --- Geometric checks ---------------------------------------------------------
  const lucesNariz = X.map((x, i) => bajoRiel + (x - run) * s - Z[i]);
  const menorLuz = Math.min(...lucesNariz);
  if (menorLuz <= 0.05) {
    throw new ErrorDeFicha(
      `El riel inferior choca con la nariz ${lucesNariz.indexOf(menorLuz) + 1}. Sube la holgura o revisa las medidas por escalón.`,
      "taller.holgura_inferior");
  }
  const huecos = [];
  for (let i = 1; i <= n; i += 1) {
    huecos.push(2 * Math.max(lucesNariz[i], (p.altos[i - 1] + lucesNariz[i]) / (1 + s + normal)));
  }
  const hueco = Math.max(...huecos);
  const pasoHueco = huecos.indexOf(hueco) + 1;
  const luzMax = Math.max(...tramos.map((t) => t.luz));
  const comprobaciones = [];
  const revisa = (clave, nombre, valor, estado, texto) => comprobaciones.push({ clave, nombre, valor: cuatro(valor), estado, texto });

  if (hueco >= 6) {
    revisa("hueco", "Hueco triangular bajo el riel inclinado", hueco, "alerta",
      `Cabe una esfera de ${hueco.toFixed(2)}″ en el escalón ${pasoHueco}: pasa la esfera de 6″. `
      + "Baja la holgura del riel inferior (con ¾″ este hueco suele quedar dentro de la meta).");
  } else if (hueco > p.meta_hueco + 1e-6) {
    revisa("hueco", "Hueco triangular bajo el riel inclinado", hueco, "aviso",
      `${hueco.toFixed(2)}″: no pasa la esfera de 6″, pero supera la meta del taller de ${fraccion(p.meta_hueco)}.`);
  } else {
    revisa("hueco", "Hueco triangular bajo el riel inclinado", hueco, "bien",
      `${hueco.toFixed(2)}″: dentro de la meta del taller de ${fraccion(p.meta_hueco)} y no pasa la esfera de 6″.`);
  }
  revisa("alineado", "Riel inferior alineado en el poste del descanso", salto, salto < 1e-6 ? "bien" : "alerta",
    `Caras alineadas por ambos lados de P02, salto de ${salto.toFixed(3)}″. Cambia de pendiente en la nariz del descanso.`);
  for (const [clave, nombre, valor] of [
    ["luz", "Luz libre entre barrotes", luzMax],
    ["pie", "Concreto del descanso al riel inferior", holgura],
    ["pared", "Cara del poste trasero a la pared", p.trasero_pared],
  ]) {
    if (valor >= 4) revisa(clave, nombre, valor, "alerta", `${fraccion(valor)}: pasa la esfera de 4″ del criterio del taller.`);
    else revisa(clave, nombre, valor, "bien", `${fraccion(valor)} (${valor.toFixed(3)}″): no pasa la esfera de 4″.`);
  }
  if (p.por_escalon) {
    const intermedias = lucesNariz.slice(1, -1);
    if (intermedias.length) {
      const menor = Math.min(...intermedias);
      const mayor = Math.max(...intermedias);
      revisa("narices", "Riel inferior sobre cada nariz", menor, menor >= holgura - 1 / 16 ? "bien" : "aviso",
        `Con escalones desiguales la luz sobre las narices va de ${menor.toFixed(3)}″ a ${mayor.toFixed(3)}″ `
        + `(en la primera y en la del descanso es ${fraccion(holgura)}).`);
    }
    for (const [clave, nombre, suma, medido] of [
      ["avance", "huellas", run, p.avance_medido], ["subida", "contrahuellas", subida, p.subida_medida],
    ]) {
      if (Math.abs(suma - medido) > 1 / 16 + 1e-9) {
        revisa(`suma_${clave}`, `Suma de ${nombre} contra el total medido`, suma - medido, "alerta",
          `Las ${nombre} suman ${fraccion(suma)} y el total medido es ${fraccion(medido)}. `
          + "El dibujo usa la suma por escalón: vuelve a medir antes de cortar.");
      } else {
        revisa(`suma_${clave}`, `Suma de ${nombre} contra el total medido`, suma - medido, "bien",
          `Las ${nombre} suman ${fraccion(suma)} y coinciden con el total medido.`);
      }
    }
  }

  // --- Shop shim for building the rail upside down ----------------------------------
  const apoyos = p.apoyos_calce || trasero - frente;
  const calce = apoyos * Math.abs(ls);
  let calceTexto;
  if (Math.abs(ls) < 1e-9) {
    calceTexto = "Descanso a nivel: se arma sin calce.";
  } else {
    const lado = ls > 0 ? "hacia la escalera" : "hacia la casa";
    const formula = p.caida_modo === "grados"
      ? `${decimal(apoyos)}″ × tan(${decimal(angDescanso, 2)}°)`
      : `${decimal(p.caida_desnivel)}″ × ${decimal(apoyos)}″ / ${decimal(p.caida_distancia)}″`;
    calceTexto = `Para armar al revés, calce de ${calce.toFixed(3)}″ (≈ ${fraccion(calce, 32)}) en el extremo ${lado}; `
      + `el otro extremo apoya directo en el freno. ${formula}.`;
    if (ls < 0) calceTexto += " El lado del calce con caída hacia la pared se dedujo por simetría: confírmalo en el taller.";
  }

  // --- Reference concrete ----------------------------------------------------------
  const fondo = p.piso ? 0 : -6;
  const concreto = [[0, fondo], [0, z0]];
  for (let i = 1; i <= n; i += 1) concreto.push([X[i], Z[i - 1]], [X[i], Z[i]]);
  const muroZ = zn + descansoZ(muro);
  concreto.push([muro, muroZ], [muro, fondo]);

  const totales = new Map();
  for (const pieza of piezas) {
    const t = totales.get(pieza.perfil) || { perfil: pieza.perfil, piezas: 0, largo: 0 };
    t.piezas += 1;
    t.largo += pieza.largo;
    totales.set(pieza.perfil, t);
  }

  const pendientes = [
    ["PL", "Placas base", "3", "Tamaño, espesor y barrenos por definir (el borrador de SkyDive usa 3″ × 3″ con cuatro tornillos)."],
    ["AN", "Anclajes al concreto", "por definir", "Tipo, diámetro y profundidad según el concreto de la obra."],
    ["EX", "Arranque del riel superior", "1", "Extensión, lengua o remate en el extremo de abajo: por definir en obra."],
    ["RM", "Remate del riel superior hacia la pared", "1", "Tapa o retorno a la pared: por definir en obra."],
    ["TP", "Tapas de postes y rieles", "por definir", "Confirmar si los tubos llevan tapa."],
    ["SD", "Soldaduras y acabado", "—", "Tipo de soldadura, esmerilado y pintura o galvanizado: por definir."],
    ["LG", "Largos de corte", "—", "Los largos son geométricos, de punta a punta, sin descuento por soldadura ni ancho de disco."],
  ].map(([codigo, concepto, cantidad, nota]) => ({ codigo, concepto, cantidad, nota }));

  const resumen = {
    avance: run, subida, huellas: n, huella: run / n, contrahuella: subida / n,
    uniforme: !p.por_escalon, piso: p.piso, subida_piso: z0,
    angulo: angEscalera, diagonal: Math.hypot(run, subida),
    descanso: p.descanso, caida_grados: angDescanso, caida_sentido: p.caida_sentido,
    caida_texto: p.caida_texto, caida_modo: p.caida_modo,
    desnivel_descanso: p.descanso * Math.abs(ls),
    altura_final: p.altura_final, holgura, hueco,
    retiro_abajo: primero, retiro_descanso: p.retiro_descanso, trasero_pared: p.trasero_pared,
    riel_fin_pared: p.riel_fin_pared, apoyos, calce, calce_texto: calceTexto,
    piezas: piezas.length, postes: 3, barrotes_escalera: tramos[0].cuenta, barrotes_descanso: tramos[1].cuenta,
    inglete: (angEscalera - grados(Math.atan(ls))) / 2, ancho: p.ancho,
  };
  const geometria = {
    nariz_x: X, nariz_z: Z, run, zn, z0, s, ls, muro, muro_z: muroZ,
    primero, frente, trasero, fin_riel: finRiel, inicio,
    poste, riel, riel_sup: rielSup, barrote, alto_riel: altoRiel, bajo_riel: bajoRiel,
    concreto, fondo, quiebre_inf: quiebreInf, quiebre_sup: quiebreSup,
    techo: Math.max(...piezas.flatMap((pieza) => pieza.contorno.map(([, z]) => z))),
  };
  return {
    estado: "Preliminar",
    nombre: String(ficha?.nombre || "").trim(),
    cliente: String(ficha?.cliente || "").trim(),
    resumen, geometria, piezas, tramos, comprobaciones,
    totales: [...totales.values()], pendientes, luces_nariz: lucesNariz,
  };
}

function celda(valor) {
  const texto = String(valor ?? "");
  return /[",\r\n]/.test(texto) ? `"${texto.replace(/"/g, '""')}"` : texto;
}

// Review cut list, one row per piece. Everything stays "Preliminar" until the shop reviews it.
export function despieceCsv(modelo) {
  const filas = [];
  const fila = (...celdas) => filas.push(celdas.map(celda).join(","));
  const r = modelo.resumen;
  fila("Trabajo", modelo.nombre || "Sin nombre", "Estado", "PRELIMINAR - no liberar a taller sin revisión");
  fila("Medidas", `Avance ${decimal(r.avance)} in`, `Subida ${decimal(r.subida)} in`, `${r.huellas} huellas`,
    `Descanso ${decimal(r.descanso)} in`, `Caída ${r.caida_texto} hacia la ${r.caida_sentido}`,
    `Pendiente ${r.angulo.toFixed(2)} grados`, `Calce ${r.calce.toFixed(3)} in con apoyos a ${decimal(r.apoyos)} in`);
  fila();
  fila("Pieza", "Familia", "Tramo", "Cantidad", "Perfil", "Sección exterior in", "Espesor de pared in",
    "Largo máximo in", "Largo máximo fracción", "Largo máximo mm", "Lado 1", "Largo lado 1 in", "Lado 2", "Largo lado 2 in",
    "Extremo A ángulo respecto a escuadra (grados)", "Extremo A referencia",
    "Extremo B ángulo respecto a escuadra (grados)", "Extremo B referencia", "Marca de posición a nivel",
    "Riel inferior: pieza", "Riel inferior: marca sobre el riel in", "Riel inferior: marca fracción",
    "Riel superior: pieza", "Riel superior: marca sobre el riel in", "Riel superior: marca fracción",
    "Estado", "Notas");
  const marcaCsv = (marca) => (marca ? [marca.pieza, marca.dist.toFixed(4), fraccion(marca.dist).replace("″", "")] : ["", "", ""]);
  for (const q of modelo.piezas) {
    fila(q.codigo, q.familia, q.tramo, 1, q.perfil, decimal(q.seccion, 4), q.pared ? decimal(q.pared, 4) : "macizo",
      q.largo.toFixed(4), fraccion(q.largo).replace("″", ""), (q.largo * MM).toFixed(2),
      q.lado1_nombre, q.lado1.toFixed(4), q.lado2_nombre, q.lado2.toFixed(4),
      q.ang_a.toFixed(2), q.ref_a, q.ang_b.toFixed(2), q.ref_b, q.marca,
      ...marcaCsv(q.marca_inf), ...marcaCsv(q.marca_sup), "Preliminar", q.nota);
  }
  fila();
  fila("Detalles de obra pendientes");
  fila("Clave", "Concepto", "", "Cantidad", ...Array(21).fill(""), "Estado", "Notas");
  for (const q of modelo.pendientes) fila(q.codigo, q.concepto, "", q.cantidad, ...Array(21).fill(""), "Pendiente de obra", q.nota);
  fila();
  fila("Material por perfil (suma de largos máximos, sin desperdicio)");
  fila("Perfil", "Piezas", "Largo total in", "Largo total pies");
  for (const t of modelo.totales) fila(t.perfil, t.piezas, t.largo.toFixed(2), (t.largo / 12).toFixed(2));
  fila();
  fila("Marcas sobre el riel", "Se miden con la cinta a lo largo del tubo hasta la cara del barrote o poste del lado de la calle. "
    + "RI-A y RI-C: desde el corte contra el poste, por la cara superior. RI-B y RS-B: desde el inglete. "
    + "RS-A: desde el extremo de abajo, por la cara inferior.");
  fila();
  fila("Comprobaciones geométricas");
  for (const c of modelo.comprobaciones) fila(c.nombre, c.estado.toUpperCase(), c.texto);
  return `﻿${filas.join("\r\n")}\r\n`;
}
