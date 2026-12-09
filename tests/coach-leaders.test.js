// Lo que enseñan los líderes de Master Legacy Talk: quién es quién y lecciones con el enlace al minuto.
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createLeadersGuide, practiceState, LEADERS_RULES, LEADERS_USE, LEADERS_LIVE, LEADERS_PRACTICE, LEADERS_EVALUATE } from '../src/coach-leaders.js';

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
  assert.match(server, /const guia = guiaVentasCoach\(pregunta\) \+ guiaLideresCoach\(pregunta, \{ history, enhanced \}\);/);
  const real = JSON.parse(fs.readFileSync(new URL('../src/data/master_legacy_talk.json', import.meta.url), 'utf8'));
  assert.ok(real.lecciones.length > 1000 && real.personas.length > 50);
  for (const item of real.lecciones.slice(0, 300)) assert.match(item.enlace, /^https:\/\/www\.youtube\.com\/watch\?v=[\w-]{11}(&t=\d+s)?$/);
  assert.ok(createLeadersGuide()('¿Quién es Adrián Olmedo?').includes('Adrián Olmedo'));
});

// Bloque 2 (Muse/TEC): el Coach usa a los líderes por su cuenta.
test('en una pregunta general de ventas, las lecciones llegan con la orden de usarlas: frase lista, quién lo enseña, pregunta y enlace', () => {
  const text = guide('Después de la demo el cliente me dice "lo voy a pensar". ¿Qué le digo?');
  assert.match(text, /LECCIONES:\n[\s\S]*No las necesita se las merece/);
  assert.ok(text.includes(LEADERS_USE));
  assert.ok(text.trimEnd().endsWith(LEADERS_LIVE), 'la forma de usarlas es lo último que lee el Coach');
  assert.match(LEADERS_USE, /no des un consejo genérico/);
  assert.match(LEADERS_USE, /frase lista para decir, entre «»/);
  assert.match(LEADERS_USE, /quién lo enseña/);
  assert.match(LEADERS_USE, /pregunta corta que el vendedor le puede hacer al cliente/);
  assert.match(LEADERS_USE, /enlace al minuto/);
  assert.match(LEADERS_USE, /Si ninguna encaja[\s\S]*no fuerces una cita/);
  // Con el cliente enfrente, corto y con la frase primero.
  assert.match(LEADERS_LIVE, /menos de 60 palabras\. Primero la frase lista para decir/);
  assert.ok(guide('estoy en la demo y me dice que está caro').includes(LEADERS_LIVE));
  assert.equal(guide('¿Cómo manejo la objeción de que está caro?').includes(LEADERS_LIVE), false);
  // Preguntar quién es alguien, sin lecciones que usar, no trae la orden.
  const alone = createLeadersGuide({ load: () => ({ ...data, lecciones: [] }) });
  assert.equal(alone('¿Quién es Laura Olmedo?').includes(LEADERS_USE), false);
});

test('práctica: el Coach hace de cliente, el tema se conserva y a la tercera respuesta o al pedirlo, evalúa con la charla del líder', () => {
  const user = content => ({ role: 'user', content }), coach = content => ({ role: 'assistant', content });
  const start = 'Quiero practicar el cierre cuando me dicen que lo van a pensar';
  assert.deepEqual(practiceState(start, []), { mode: 'practice', request: 'quiero practicar el cierre cuando me dicen que lo van a pensar' });
  const first = guide(start, { history: [user(start)] });
  assert.ok(first.trimEnd().endsWith(LEADERS_PRACTICE));
  assert.equal(first.includes(LEADERS_USE), false, 'en el ensayo no se contesta con el consejo');
  assert.match(LEADERS_PRACTICE, /haz de cliente\. Di una sola réplica corta/);
  assert.match(LEADERS_PRACTICE, /No te contestes tú ni des consejos todavía/);

  // La respuesta del vendedor no menciona el tema: se conserva el del pedido y siguen llegando las lecciones.
  const history = [user(start), coach('Mire, está bonito, pero déjeme pensarlo.'), user('Entiendo, señora. ¿Qué es lo que le gustaría pensar?')];
  assert.equal(practiceState(history.at(-1).content, history).mode, 'practice');
  const second = guide(history.at(-1).content, { history });
  assert.match(second, /LECCIONES:\n[\s\S]*No las necesita se las merece/);
  assert.ok(second.trimEnd().endsWith(LEADERS_PRACTICE));

  // Tercera respuesta: evaluación.
  const long = [...history, coach('Pues el precio.'), user('¿Comparado con qué le parece alto?'), coach('Con lo que tengo.'), user('Usted no las necesita, se las merece.')];
  assert.equal(practiceState(long.at(-1).content, long).mode, 'evaluate');
  const graded = guide(long.at(-1).content, { history: long });
  assert.ok(graded.trimEnd().endsWith(LEADERS_EVALUATE));
  assert.match(graded, /LECCIONES:/);
  assert.match(LEADERS_EVALUATE, /lo que hizo bien[\s\S]*Una sola cosa por mejorar[\s\S]*frase que enseña un líder[\s\S]*enlace al minuto/i);
  assert.match(LEADERS_EVALUATE, /No pongas calificación con número ni prometas resultados/);

  // Puede pedir la evaluación antes.
  const early = [...history, coach('Pues el precio.'), user('evalúame')];
  assert.equal(practiceState('evalúame', early).mode, 'evaluate');
  // Después de evaluado, o pasado el ensayo, la conversación vuelve a lo normal.
  assert.equal(practiceState('¿qué tengo mañana?', [...early, coach('Lo hiciste bien…'), user('¿qué tengo mañana?')]), null);
  assert.equal(practiceState('otra cosa', [...long, coach('Evaluación…'), user('otra cosa')]), null);
  // Hablar de «la práctica» o de «prácticas» no abre un ensayo.
  for (const text of ['¿Qué prácticas recomiendan los líderes para prospectar?', 'En la práctica, ¿cómo cierro?', '¿Cómo manejo «está caro»?'])
    assert.equal(practiceState(text, []), null, text);
  for (const text of ['practiquemos el está caro', 'haz de cliente y dime que no tienes dinero', 'vamos a ensayar la demo', 'practica conmigo el cierre'])
    assert.equal(practiceState(text, [])?.mode, 'practice', text);
  // Un ensayo sin tema reconocible igual hace de cliente.
  assert.equal(guide('haz de cliente', { history: [] }), '\n' + LEADERS_PRACTICE);
});

test('durante un ensayo, las respuestas del vendedor no se van al asistente de sus cuentas', () => {
  const server = fs.readFileSync(new URL('../server.js', import.meta.url), 'utf8');
  assert.match(server, /const ensayoAbierto = coachVistaPrevia && !\/\^TEC\[A-Z\]\+ \/\.test\(preguntaLimpia\) &&\s+Boolean\(practiceState\(preguntaLimpia, obtenerHistorialConversacionMemoria\(sessionId, 12\)\)\);/);
  assert.match(server, /if \(modoChat === "coach" && !ensayoAbierto\) \{/);
});

test('la regla de respuestas cortas no apaga a los líderes ni al ensayo', async () => {
  const { COACH_RESPONSE_STYLE, COACH_PROMPT_VERSION } = await import('../src/knowledge/coach-knowledge.js');
  assert.match(COACH_RESPONSE_STYLE, /Excepción, líderes y práctica: si el contexto trae «CÓMO USAR LAS LECCIONES»[\s\S]*sigue esa forma completa[\s\S]*el enlace no cuenta en el límite de palabras/);
  assert.match(COACH_RESPONSE_STYLE, /«MODO PRÁCTICA» o «EVALUACIÓN DE LA PRÁCTICA», sigue ese modo/);
  // Los títulos que nombra la regla son los mismos que llegan con las lecciones.
  assert.ok(LEADERS_USE.startsWith('CÓMO USAR LAS LECCIONES'));
  assert.ok(LEADERS_PRACTICE.startsWith('MODO PRÁCTICA'));
  assert.ok(LEADERS_EVALUATE.startsWith('EVALUACIÓN DE LA PRÁCTICA'));
  // Versión nueva: las respuestas genéricas guardadas antes no se reutilizan.
  assert.equal(COACH_PROMPT_VERSION, 'tec-consultation-v14-installments');
});

// «¿Qué sabes de Master Legacy?» o «¿quiénes son los líderes?»: antes no llegaba nada sin nombre ni tema (7-dic-2026).
test('una pregunta general por Master Legacy o por los líderes trae el resumen del canal y va al Coach', async () => {
  const { LEADERS_OVERVIEW_USE } = await import('../src/coach-leaders.js');
  const guide = createLeadersGuide();
  for (const q of ['¿Qué sabes de Master Legacy Talk?', '¿Quiénes son los líderes más famosos de Royal Prestige?', '¿Conoces el MLT?']) {
    const text = guide(q);
    assert.match(text, /MASTER LEGACY TALK \(lo que sabes\)[\s\S]*LÍDERES CON MÁS CHARLAS:\n- [\s\S]*aparece en \d+ charlas/, q);
    assert.ok(text.trimEnd().endsWith(LEADERS_OVERVIEW_USE), q);
    assert.equal(guide.asks(q), true, q);
  }
  assert.match(LEADERS_OVERVIEW_USE, /No digas que no tienes la información/);
  // Con un tema, además del resumen llegan las lecciones de ese tema.
  assert.match(guide('¿Conoces Master Legacy? ¿Qué enseñan sobre reclutar?'), /MASTER LEGACY TALK[\s\S]*LECCIONES:\n- \[reclutamiento\]/);
  // Lo que no es de los líderes sigue sin traer nada.
  assert.equal(guide('Dame una receta de pollo'), '');
  assert.equal(guide.asks('¿Qué tengo mañana en mi agenda?'), false);
});

// «¿Quién es Adrián Olmedo?» con preguntas pendientes de una visita: no se toma como el anfitrión (7-dic-2026).
test('una pregunta al Coach no se toma como respuesta de la visita ni la contesta el asistente de contactos', async () => {
  const { asksTheCoach } = await import('../src/coach-visit.js');
  for (const q of ['¿Quién es Adrián Olmedo?', 'quien es adrian olmedo?', '¿Sabes quién es Laura Olmedo?', '¿Qué es Master Legacy?', 'Oye, ¿conoces a Freddy Reynoso?'])
    assert.equal(asksTheCoach(q), true, q);
  for (const a of ['Adrián Olmedo', 'En casa de María López, 773 555 0101', 'Sí hubo venta, $1,899', 'mañana a las 6', 'Quedamos el jueves'])
    assert.equal(asksTheCoach(a), false, a);
  const visit = fs.readFileSync(new URL('../src/coach-visit.js', import.meta.url), 'utf8');
  assert.match(visit, /if \(!questions\.length \|\| asksTheCoach\(text\)\) return \{ understood: false/);
  const connections = fs.readFileSync(new URL('../src/coach-connections.js', import.meta.url), 'utf8');
  assert.doesNotMatch(connections, /!body\?\.coachQuestionFocus && leaderOnly/);
});
