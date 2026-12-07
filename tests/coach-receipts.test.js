// Bloque 1 del plan Muse/TEC: «ya quedó» solo con comprobante (identificador, fecha y contacto).
import test from 'node:test';
import assert from 'node:assert/strict';
import {makeReceipt,validReceipt,receiptLine,notDoneLabel,receiptMark,receiptKinds} from '../src/coach-receipts.js';

const at=Date.parse('2026-12-07T02:14:00Z'); // 6 dic 2026, 8:14 p. m. en Chicago

test('un comprobante necesita identificador, fecha y contacto; si falta uno, no hay comprobante',()=>{
  const receipt=makeReceipt({kind:'note',contact:'Luz Ficticia',proof:'sheet:1:7:quiere la sartén',where:'4 en 14, fila 7',at});
  assert.match(receipt.folio,/^TEC-[0-9A-F]{6}$/);
  assert.deepEqual({...receipt,folio:''},{folio:'',kind:'note',contact:'Luz Ficticia',where:'4 en 14, fila 7',at:'2026-12-07T02:14:00.000Z'});
  assert.equal(validReceipt(receipt),true);
  for (const missing of [{contact:''},{proof:''},{at:0},{at:NaN},{kind:'otra'},{proof:'   '},{contact:'​'}])
    assert.equal(makeReceipt({kind:'note',contact:'Luz Ficticia',proof:'sheet:1:7',at,...missing}),null,JSON.stringify(missing));
  assert.equal(makeReceipt(),null);
  assert.equal(validReceipt(null),false);
  assert.equal(validReceipt({...receipt,folio:'TEC-123'}),false);
  assert.equal(validReceipt({...receipt,contact:''}),false);
});

test('el mismo guardado da el mismo folio y otro guardado da otro; el identificador no se muestra',()=>{
  const base={kind:'appointment',contact:'Luz Ficticia',proof:'cita:evt123:saved:2026-12-10T23:00:00Z',where:'Seguimientos TEC',at};
  const first=makeReceipt(base), again=makeReceipt({...base,at:at+60000});
  assert.equal(first.folio,again.folio,'repetir la confirmación no inventa otro comprobante');
  assert.notEqual(makeReceipt({...base,proof:'cita:evt999:saved:2026-12-10T23:00:00Z'}).folio,first.folio);
  assert.notEqual(makeReceipt({...base,contact:'Otra Persona'}).folio,first.folio);
  assert.doesNotMatch(JSON.stringify(first),/evt123/);
});

test('la línea del comprobante dice qué quedó, de quién, dónde y cuándo, en la hora del vendedor',()=>{
  const receipt=makeReceipt({kind:'note',contact:'Luz Ficticia',proof:'sheet:1:7',where:'4 en 14, fila 7',at});
  const line=receiptLine(receipt,'America/Chicago');
  assert.match(line,/^Comprobante TEC-[0-9A-F]{6} · Nota guardada · Luz Ficticia · 4 en 14, fila 7 · 6 dic 2026, 8:14/);
  assert.match(line,receiptMark);
  assert.match(receiptLine(receipt,'America/New_York'),/9:14/);
  assert.match(receiptLine(receipt,'Marte/Base'),/8:14/,'una zona inválida usa Chicago');
  assert.equal(receiptLine({folio:'TEC-ZZZZZZ'}),'','sin comprobante válido no hay línea');
  const labels={note:'Nota guardada',add:'Alta guardada',appointment:'Cita agendada',move:'Cita movida',cancel:'Cita borrada',result:'Resultado guardado',email:'Correo enviado',crm:'Ficha actualizada'};
  assert.deepEqual([...receiptKinds].sort(),Object.keys(labels).sort());
  for (const [kind,label] of Object.entries(labels)) assert.ok(receiptLine(makeReceipt({kind,contact:'Ana',proof:'x',at})).includes(label));
});

test('sin comprobante se dice qué NO se hizo, con las palabras de cada acción',()=>{
  assert.equal(notDoneLabel('note'),'No se guardó la nota.');
  assert.equal(notDoneLabel('appointment'),'No se agendó la cita.');
  assert.equal(notDoneLabel('email'),'No se envió el correo.');
  assert.equal(notDoneLabel('otra'),'No se completó.');
  assert.doesNotMatch('Te dejé lista la nota para que la confirmes.',receiptMark);
});
