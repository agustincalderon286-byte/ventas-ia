// Auditoría del 6-dic-2026: lo que sabe el Coach del negocio.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { searchCoachKnowledge, buildCoachKnowledgeContext, classifyCoachQuestion, COACH_CONSULTATION_PROMPT } from '../src/knowledge/coach-knowledge.js';
import { createSalesGuide, SALES_GUIDE_RULES } from '../src/coach-sales-guide.js';

const data = file => new URL('../src/data/' + file, import.meta.url);
const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');

test('ningún prompt lleva clientes reales, la demo de Ecuador ni datos de Redfin', () => {
  for (const file of ['Eric_Material_viejo', 'redfin_23', 'Demo_venta_1']) {
    assert.equal(fs.existsSync(data(file)), false, file);
    assert.doesNotMatch(server, new RegExp(file));
  }
  assert.doesNotMatch(server, /inteligenciaVentas|redfinProperties|EXPERIENCIA REAL DE CLIENTES|REAL ESTATE:/);
  // El chef público ya no recibe guiones de venta, cierres ni reclutamiento.
  const chef = server.slice(server.indexOf('function construirContextoEstaticoChef'), server.indexOf('function construirContextoEstaticoCoach'));
  assert.doesNotMatch(chef, /"VENTAS"|"CIERRES"|"RECLUTAMIENTO"|"DEMO"|PROPIEDADES/);
  const vector = fs.readFileSync(new URL('../src/knowledge/vector-store.js', import.meta.url), 'utf8');
  assert.match(vector, /ARCHIVOS_PRIVADOS = new Set\(\["Lista_Precios_2026"\]\)/);
});

test('cancelar una compra explica los 3 días hábiles; cancelar una cita sigue en el chat normal', () => {
  for (const q of ['¿Cómo cancelo una compra que hice ayer?', 'el cliente quiere cancelar el pedido, ya lo abrió']) {
    const result = searchCoachKnowledge(q);
    assert.equal(result.records[0].kind, 'cancel', q);
    assert.match(buildCoachKnowledgeContext(q), /tercer día hábil[\s\S]*no importa si ya abrió/);
  }
  assert.equal(classifyCoachQuestion('El cliente canceló la cita de mañana').cancel, false);
  assert.ok(searchCoachKnowledge('devolver la olla sin abrir').records.some(r => r.kind === 'cancel'), 'la devolución también aclara la cancelación');
  assert.match(COACH_CONSULTATION_PROMPT, /nunca digas que solo puede cancelar si no abrió el producto/);
});

test('las formas oficiales de pagar la cuenta llegan al Coach; los pagos estimados usan la tabla de TEC', () => {
  const result = searchCoachKnowledge('¿Cómo pago mi cuenta por Western Union?');
  assert.ok(result.records.length && result.records.every(r => r.kind === 'payment'));
  assert.match(buildCoachKnowledgeContext('¿Cómo pago mi cuenta por Western Union?'), /Opciones de pago Royal Prestige[\s\S]*HYCITE/);
  assert.match(COACH_CONSULTATION_PROMPT, /24=5\.64%/);
  assert.match(COACH_CONSULTATION_PROMPT, /RoyalOne confirma los pagos finales/);
  assert.match(COACH_CONSULTATION_PROMPT, /pagado en su totalidad y cuenta al corriente/);
});

test('la lista de precios no tiene códigos que choquen, ni espacios, ni el producto de prueba', () => {
  const prices = JSON.parse(fs.readFileSync(data('lista_de_precios.json'), 'utf8'));
  const byCode = new Map();
  for (const row of prices) {
    assert.equal(row['Codigo Del Producto'], row['Codigo Del Producto'].trim());
    assert.doesNotMatch(row['Nombre Del Producto NOVEL'], /COSINA|UTELSILIOS|PERFETC|EXTRACTOR DE JUEGO/);
    if (!row['Codigo Del Producto']) continue;
    const seen = byCode.get(row['Codigo Del Producto']);
    if (seen) assert.deepEqual(row, seen, row['Codigo Del Producto']);
    byCode.set(row['Codigo Del Producto'], row);
  }
  assert.equal(byCode.get('CO9230')['Nombre Del Producto NOVEL'], 'SARTEN DE 8" INNOVE');
  assert.equal(byCode.get('WF0653')['Nombre Del Producto NOVEL'], 'LUZ ULTRA VIOLETA');
  assert.ok(byCode.has('CU0814') && !byCode.has('CU814'));
  assert.doesNotMatch(fs.readFileSync(data('royalprestige_productos_site.json'), 'utf8'), /Test site sync/);
});

test('el material de ventas no promete devoluciones falsas, ingresos ni iniciativas vencidas', () => {
  const all = ['12_cierres_alex_dey.json', 'mentalidad_ventas_olmedo.json', 'reclutamiento_ciprian.json', 'sistema_4_citas_14_dias.json']
    .map(file => fs.readFileSync(data(file), 'utf8')).join('\n');
  assert.doesNotMatch(all, /100% de su dinero|\$8,000\+\/mes en ingresos|van a ganar mucho dinero|cheque posfechado, o|No les estoy vendiendo nada/);
  const plan = JSON.parse(fs.readFileSync(data('plan_negocio_2026_us_coach.json'), 'utf8'));
  const expired = JSON.stringify(plan).match(/VENCIDA el/g) || [];
  assert.equal(expired.length, 2);
});

test('la guía de ventas llega al Coach solo cuando la pregunta es de ventas, con sus reglas por delante', () => {
  const guide = createSalesGuide();
  const caro = guide('El cliente dice que está muy caro, ¿cómo lo cierro?');
  assert.ok(caro.startsWith('\n' + SALES_GUIDE_RULES));
  assert.match(caro, /CIERRES Y OBJECIONES/);
  assert.match(guide('¿Qué necesito para el bono de liderazgo?'), /PLAN DE NEGOCIO 2026/);
  assert.match(guide('¿Cómo consigo más referidos?'), /SISTEMA 4 CITAS/);
  assert.equal(guide('Dame una receta de pollo'), '');
  assert.equal(guide('¿Dónde hace el abono el cliente?'), '', '«abono» no es «bono»');
  assert.match(SALES_GUIDE_RULES, /no prometas ingresos[\s\S]*3 días hábiles[\s\S]*telemarketing/);
  assert.match(server, /const guia = guiaVentasCoach\(pregunta\) \+ guiaLideresCoach\(pregunta, \{ history, enhanced \}\);/);
});

test('una pregunta de precio con varios productos encuentra el precio de cada uno (7-dic-2026)', () => {
  const result = searchCoachKnowledge('Quiero el precio de la Power Blender Max, la chocolatera y el extractor de jugo para armar un paquete');
  const codes = new Set(result.records.filter(r => r.kind === 'price').map(r => r.code.trim()));
  for (const code of ['ES0082', 'CO0101', 'JU0038']) assert.ok(codes.has(code), code);
  // Una sola pieza sigue igual.
  assert.deepEqual(searchCoachKnowledge('¿Cuánto cuesta la chocolatera?').records.filter(r => r.kind === 'price').map(r => r.code.trim()), ['CO0101']);
});

test('una lista con «olla» no deja fuera la chocolatera ni el extractor, y «¿cuánto me sale…?» también es precio (7-dic-2026)', () => {
  const codes = q => searchCoachKnowledge(q).records.filter(r => r.kind === 'price').map(r => r.code.trim()).sort();
  assert.deepEqual(codes('Dame el precio de la olla de presión de 10 litros, el extractor de jugo y la chocolatera.'), ['CO0101', 'CO1258', 'JU0038']);
  assert.deepEqual(codes('Hola, quería ver si me podías dar los precios de un paquete, sería la olla de presión de 10 litros, la chocolatera y el extractor de jugo.'), ['CO0101', 'CO1258', 'JU0038']);
  assert.deepEqual(codes('¿Cuánto me sale el paquete con la olla de presión de 10 litros y la chocolatera?'), ['CO0101', 'CO1258']);
  assert.equal(searchCoachKnowledge('precio olla de presion 10 litros, chocolatera, extractor de jugo').productList, true);
  assert.deepEqual(codes('¿Cuánto cuesta la olla de presión de 10 litros?'), ['CO1258'], 'un solo producto sigue igual');
});
