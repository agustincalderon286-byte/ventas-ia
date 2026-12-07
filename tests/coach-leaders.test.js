// Lo que enseñan los líderes de Master Legacy Talk: quién es quién y lecciones con el enlace al minuto.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createLeadersGuide, LEADERS_RULES } from '../src/coach-leaders.js';

const lesson = (autor, tema, titulo, extra = {}) => ({ id: autor + titulo, tema, titulo, que_hacer: 'Haz ' + titulo.toLowerCase() + '.',
  frase_exacta: '', autor, enlace: 'https://www.youtube.com/watch?v=abc&t=60s', video: 'https://www.youtube.com/watch?v=abc',
  charla: 'Charla de ' + autor, fecha: '2021-05-24', nota_charla: 4, aplica_eeuu: true, ojo: '', ...extra });
const data = {
  personas: [
    { nombre: 'Adrián Olmedo', alias: [], nivel: 'Master Premier Network Leader', ciudad_pais: 'Los Ángeles', linea: 'Hogarmex',
      perfil: 'Vendió pianos 12 años antes de entrar en 1994.', charlas: [{ titulo: 'Ser vendedor', video: 'https://www.youtube.com/watch?v=NM3' }] },
    { nombre: 'Laura Olmedo', alias: [], nivel: 'Master de Territorio', ciudad_pais: 'Los Ángeles', linea: 'Hogarmex', perfil: 'Esposa de Adrián.', charlas: [] }
  ],
  lecciones: [
    lesson('Adrián Olmedo', 'cierre', 'No las necesita se las merece', { frase_exacta: 'usted no las necesita, se las merece', nota_charla: 5 }),
    lesson('Adrián Olmedo', 'objeciones', 'Vende la cuota', { nota_charla: 5 }),
    lesson('Adrián Olmedo', 'cierre', 'Tercer cierre de Adrián', { nota_charla: 5 }),
    lesson('Marco Castro', 'cierre', 'Cierre de Marco', { aplica_eeuu: false, nota_charla: 4 }),
    lesson('Amparo Arango', 'reclutamiento', 'Cuatro referidos', { ojo: 'No prometer ingresos.' })
  ]
};
const guide = createLeadersGuide({ load: () => data });

test('sabe quién es cada líder por nombre y apellido, y trae sus lecciones', () => {
  const text = guide('¿Quién es Adrián Olmedo?');
  assert.ok(text.startsWith('\n' + LEADERS_RULES));
  assert.match(text, /QUIÉN ES:\n- Adrián Olmedo — Master Premier Network Leader · Los Ángeles · Hogarmex\. Vendió pianos/);
  assert.doesNotMatch(text, /Laura Olmedo/, 'un apellido compartido no trae a otra persona');
  assert.match(text, /No las necesita se las merece[\s\S]*Frase: «usted no las necesita, se las merece»\. — Adrián Olmedo · https:\/\/www\.youtube\.com\/watch\?v=abc&t=60s/);
});

test('por tema elige las mejores lecciones, no más de dos por líder, y marca lo de otro país y los avisos', () => {
  const text = guide('El cliente dice lo voy a pensar, ¿cómo cierro?');
  assert.equal((text.match(/— Adrián Olmedo/g) || []).length, 2);
  assert.match(text, /Cierre de Marco[\s\S]*— Marco Castro \(otro país\)/);
  assert.match(guide('¿Cómo recluto más gente?'), /Cuatro referidos[\s\S]*Ojo: No prometer ingresos\./);
  assert.match(guide('¿Qué charla me recomiendas para cerrar?'), /CHARLAS RECOMENDADAS:\n- Charla de Adrián Olmedo — https:\/\/www\.youtube\.com\/watch\?v=abc/);
  assert.equal(guide('Dame una receta de pollo'), '');
});

test('las reglas mandan sobre las charlas y la guía llega a todas las conversaciones del Coach', () => {
  assert.match(LEADERS_RULES, /no reglas oficiales[\s\S]*nunca una promesa[\s\S]*otro país[\s\S]*telemarketing llama y confirma/);
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const guia = guiaVentasCoach\(pregunta\) \+ guiaLideresCoach\(pregunta\);/);
  const real = JSON.parse(fs.readFileSync(new URL('../src/data/master_legacy_talk.json', import.meta.url), 'utf8'));
  assert.ok(real.lecciones.length > 1000 && real.personas.length > 50);
  for (const item of real.lecciones.slice(0, 300)) assert.match(item.enlace, /^https:\/\/www\.youtube\.com\/watch\?v=[\w-]{11}(&t=\d+s)?$/);
  assert.ok(createLeadersGuide()('¿Quién es Adrián Olmedo?').includes('Adrián Olmedo'));
});
