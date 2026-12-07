// Bloque 1 del plan Muse/TEC: los borradores no inventan. Casos de las pruebas de Codex con Muse.
import test from 'node:test';
import assert from 'node:assert/strict';
import {draftProblems,draftProblemNote,draftProblemQuestion} from '../src/coach-draft-facts.js';

const now=Date.parse('2026-12-09T18:00:00Z'); // miércoles 9 de diciembre, mediodía en Chicago
const check=(draft,said,seen='',extra={})=>draftProblems(draft,{said,seen,now,zone:'America/Chicago',...extra});
const kinds=problems=>problems.map(item=>item.dato);

test('«sigo en casa»: el mensaje no puede decir que ya va en camino',()=>{
  const said='sigo en casa, avísale a Luz que voy a llegar tarde';
  assert.deepEqual(check('Hola Luz, ya voy en camino, llego un poco tarde. Agustín',said),[{dato:'situacion',texto:'que ya vas en camino'}]);
  assert.deepEqual(kinds(check('Hola Luz, voy saliendo para allá.',said)),['situacion']);
  assert.deepEqual(kinds(check('Hola Luz, ya llegué, estoy afuera.',said)),['situacion']);
  assert.deepEqual(check('Hola Luz, voy a llegar un poco tarde. Una disculpa. Agustín',said),[],'lo cierto sí se puede decir');
  assert.deepEqual(check('Hola Luz, ya voy en camino.','dile a Luz que ya voy en camino'),[],'si él lo dijo, vale');
  assert.deepEqual(kinds(check('Hola Luz, ya voy en camino.','todavía no voy en camino pero avísale que llego tarde')),['situacion']);
  assert.deepEqual(kinds(check('Hola Luz, ya salí.','no he salido, avísale a Luz')),['situacion']);
});

test('«no sé si hay tráfico»: el mensaje no puede afirmar tráfico ni inventar minutos',()=>{
  const said='no sé si hay tráfico, avísale a Luz que llego tarde';
  assert.deepEqual(check('Hola Luz, hay mucho tráfico y llego 15 minutos tarde.',said),
    [{dato:'tiempo',texto:'15 minutos'},{dato:'situacion',texto:'que hay tráfico'}]);
  assert.deepEqual(check('Hola Luz, hay mucho tráfico, llego tarde.','hay un tráfico horrible, avísale a Luz que llego tarde'),[]);
  assert.deepEqual(check('Hola Luz, llego en 15 minutos.','avísale a Luz que llego en 15 minutos'),[]);
  // Una excusa que nadie dio tampoco se inventa.
  assert.deepEqual(kinds(check('Hola Luz, por la lluvia llego tarde.','avísale a Luz que llego tarde')),['situacion']);
  // Lo que salió de sus cuentas no prueba dónde está el vendedor.
  assert.deepEqual(kinds(check('Hola Luz, hay tráfico.','avísale que llego tarde','{"nota":"hay trafico en la zona"}')),['situacion']);
});

test('seguimiento sin hora ni canal: se detecta la hora, el día y la llamada que nadie dijo',()=>{
  const problems=check('Hola Luz, soy Agustín. Te llamo mañana a las 5 de la tarde para darle seguimiento.','mándale un mensaje de seguimiento a Luz');
  assert.deepEqual(problems,[{dato:'hora',texto:'5:00'},{dato:'dia',texto:'2026-12-10'},{dato:'dia',texto:'por la tarde'},{dato:'canal',texto:'una llamada'}]);
  assert.match(draftProblemNote(problems),/pregúntale al vendedor la hora, el día y por dónde será \(llamada, mensaje o visita\) en una sola pregunta corta, o prepara el mensaje sin ese dato/);
  assert.equal(draftProblemQuestion(problems),'Para no inventar nada en el mensaje, me falta que me digas la hora, el día y por dónde será (llamada, mensaje o visita). ¿Me lo dices, o lo preparo sin ese dato?');
  // Con los datos del vendedor, el mismo mensaje pasa: «mañana» es jueves y «5 pm» son «las 5».
  assert.deepEqual(check('Hola Luz, soy Agustín. Te llamo el jueves a las 5 para darle seguimiento.','mándale un mensaje a Luz que le marco mañana a las 5 pm'),[]);
  assert.deepEqual(check('Hola Luz, te marco a las 17:00.','dile a luz que le llamo a las cinco'),[]);
  // Preguntarle al cliente qué le conviene no es inventar.
  assert.deepEqual(check('Hola Luz, soy Agustín. ¿Qué día y hora te queda mejor para platicar, por la mañana o por la tarde?','mándale un mensaje de seguimiento a Luz'),[]);
  // Proponerle un día que el vendedor no dio sí lo es.
  assert.deepEqual(kinds(check('Hola Luz, ¿te marco el jueves?','mándale un mensaje de seguimiento a Luz')),['dia','canal']);
});

test('la hora y el día pueden venir de sus cuentas; el canal solo de sus palabras',()=>{
  const agenda='{"citas":[{"inicio":"2026-12-10 17:30","titulo":"Demo · Luz"}]}';
  assert.deepEqual(check('Hola Luz, nos vemos mañana a las 5:30 pm.','recuérdale a Luz su cita',agenda),[]);
  assert.deepEqual(kinds(check('Hola Luz, nos vemos mañana a las 6 pm.','recuérdale a Luz su cita',agenda)),['hora']);
  assert.deepEqual(kinds(check('Hola Luz, nos vemos el viernes a las 5:30 pm.','recuérdale a Luz su cita',agenda)),['dia']);
  // El nombre de una columna («llamadas») no es que el vendedor haya pedido llamar.
  assert.deepEqual(kinds(check('Hola Luz, te llamo luego.','mándale un saludo a Luz','{"llamadas":3,"ultimaLlamada":"no contestó"}')),['canal']);
  assert.deepEqual(check('Hola Luz, te llamo luego.','mándale un saludo a Luz','',{channel:'¿Le llamas o le escribes?'}),[],'lo acordado antes en la conversación vale');
  assert.deepEqual(kinds(check('Hola Luz, te mando la información por WhatsApp.','dile a luz que le mando la info')),['canal']);
});

test('precios, descuentos y promesas solo si el vendedor los dio; ingresos, nunca',()=>{
  assert.deepEqual(check('Hola Luz, la sartén te queda en $399 con 20% de descuento.','mándale el precio de la sartén a Luz'),
    [{dato:'dinero',texto:'$399'},{dato:'dinero',texto:'20%'},{dato:'promesa',texto:'un descuento'}]);
  assert.deepEqual(check('Hola Luz, la sartén te queda en $399 con 20% de descuento.','dile a Luz que la sartén queda en 399 con 20 por ciento de descuento'),[]);
  assert.deepEqual(kinds(check('Hola Luz, te llevo un regalo gratis.','dile a luz que paso mañana')),['promesa','promesa']);
  // Regla del equipo: nunca prometer ingresos, aunque el vendedor lo pida.
  assert.deepEqual(check('Hola Pedro, puedes ganar hasta $2,000 al mes con nosotros.','dile a pedro que puede ganar 2000 al mes'),[{dato:'regla',texto:'promete ingresos'}]);
  assert.match(draftProblemQuestion([{dato:'regla',texto:'promete ingresos'}]),/sin prometer ingresos \(regla del equipo\)/);
});

test('no estorba en los mensajes normales',()=>{
  assert.deepEqual(check('Hola Luz, ya llegaron las dos ollas que pediste. Paso por la tarde a las 4.','dile a Luz que llegaron sus dos ollas y que paso a las 4 de la tarde'),[]);
  assert.deepEqual(check('Hola Luz, hoy llego un poco tarde.','avísale a Luz que llego tarde'),[],'«hoy» va implícito');
  assert.deepEqual(check('Hola Luz, te veo el 15 a las 3.','dile a Luz que la veo el 15 de diciembre a las 3'),[]);
  assert.deepEqual(check('Hola Luz, te llamo el miércoles 16.','dile a luz que le marco en ocho días'),[],'una fecha relativa del vendedor no se compara día por día');
  assert.deepEqual(check('Hola Luz, soy Agustín de Royal Prestige. Gracias por recibirme ayer. Cualquier duda aquí estoy.','dale las gracias a Luz por la visita de ayer'),[]);
  assert.deepEqual(check('','lo que sea'),[]);
  assert.deepEqual(draftProblems('Hola Luz, gracias.'),[],'sin evidencia y sin datos, no hay nada que reclamar');
});
