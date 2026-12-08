import test from 'node:test';
import assert from 'node:assert/strict';
import {createConversationPlan,closingReport} from '../src/coach-conversation-plan.js';
import {readFollowup,followupTime} from '../src/coach-followup-input.js';

const start='La que me refirió Rosa quiere que le marque el viernes. Anótalo y déjame un correo para confirmar la llamada.';
const clarify='A Luisa, y mejor a las cinco de la tarde.';
const choose='Guarda la nota y la cita, pero el correo déjamelo tantito.';
const overdue='Dime a quién se me pasó marcar y prepara un correo para el primero.';
const resolve={
  [start]:{kind:'plan',operations:['list','note','email','appointment'],host:'Rosa',note:'quiere que le marque el viernes',schedule:'el viernes',mailInstruction:'confirmar la llamada'},
  [clarify]:{kind:'revise',operations:[],contact:'Luisa',schedule:'a las cinco de la tarde'},
  [choose]:{kind:'select',select:['note','appointment']},
  'Ahora sí envíalo':{kind:'select',select:['email'],sendEmail:true},
  '¿A quién le toca hoy?':{kind:'plan',operations:['list'],bucket:'today'},
  [overdue]:{kind:'plan',operations:['list','email'],bucket:'overdue',ordinal:1,mailInstruction:'saludarle'},
  'Cámbialo al jueves a las seis de la tarde':{kind:'revise',operations:[],schedule:'jueves a las seis de la tarde'},
  '¿Cómo vendo mejor?':{kind:'none'}
};
function fixture({activity=null,preview=['a@example.com','r@example.com']}={}) {
  const docs=new Map(),writes=[], prepared=[],checks=[],grants={a:'sa',r:'sr'};
  const now=Date.parse('2026-11-21T15:00:00Z');
  let seq=0,expired=false,conflict=false,failOnce=false,noProof=false;
  const plans={
    async load(key){const doc=structuredClone(docs.get(key));return expired && doc?{...doc,data:null}:doc;},
    async save(key,prev,data){if(docs.get(key)?.revision!==prev) return null;
      const revision=(++seq).toString(16).padStart(24,'0');docs.set(key,{revision,data:structuredClone(data)});return revision;}
  };
  const contacts=(owner)=>Array.from({length:14},(_,i)=>({fullName:i===0?'Luisa':i===1?'María':'Persona '+i,
    host:'Rosa',key:owner+i,email:'ficticio'+i+'@example.com',identityKey:owner+i,sheetTitle:'4 en 14',row:4+i,reason:'Se venció el seguimiento.'}));
  const runner=createConversationPlan({config:{sheetsPilot:['a@example.com','r@example.com'],previewPilot:preview},plans,now:()=>now,activity,
    readSession:async req=>req.auth,switched:req=>req.switched,interpret:async t=>resolve[t] || {kind:'none'},
    sheets:{access:async owner=>({token:'t',grant:grants[owner],spreadsheetId:'w'+owner}),current:async (owner,g)=>g===grants[owner]},
    sheetTools:{
      search:async (ctx,{name,host,bucket,offset=0})=>{let rows=contacts(ctx.owner);if(bucket==='today') rows=[];if(host) rows=rows.slice(0,2);if(name) rows=rows.filter(x=>x.fullName===name);return {total:rows.length,contacts:rows.slice(offset,offset+12)};},
      revalidate:async(ctx,id)=>{checks.push([ctx.owner,id]);if(conflict) throw Object.assign(Error('Cambió la fila.'),{status:409});},
      prepareNote:async(ctx,data)=>({preview:data.note,proposal:data}),
      confirmNote:async(ctx,data)=>{writes.push(['note',ctx.owner,data.key]);return {status:'saved',message:'Nota guardada.',...(!noProof && {contact:'Luisa',where:'4 en 14, fila 4',proof:'sheet:1:4:'+data.note})};}
    },
    channels:{
      appointment:async(actor,state,{name,schedule})=>{const next=readFollowup(schedule,state,{timeZone:actor.zone,now}).state;
        const when=followupTime(next,now);if(when.question)return {state:next,question:when.question};
        prepared.push(['appointment',actor.owner,when.start]);return {state:next,preview:name+' '+when.start,whenText:when.start,proposal:{start:when.start}};},
      email:async(actor,{to,instruction,whenText})=>{prepared.push(['mail',actor.owner,to,whenText]);return {proposal:{to},preview:'Borrador '+to+' '+instruction+' '+(whenText||'')};},
      confirmAppointment:async(actor,p)=>{if(failOnce){failOnce=false;return {status:'retry',message:'Reintenta.'};}writes.push(['appointment',actor.owner,p.start]);return {status:'saved',message:'Cita confirmada.',contact:'Luisa',where:'Seguimientos TEC',proof:'cita:'+p.start};},
      confirmEmail:async(actor,p)=>{writes.push(['email',actor.owner,p.to]);return {status:'saved',message:'Enviado.',contact:p.to,where:'Gmail · Enviados',proof:'correo:'+p.to};}
    }
  });
  async function ask(owner,text,rev='',login='personal',extra={}) {
    const auth={user:{_id:owner,email:owner+'@example.com',name:owner},session:{accessMode:'direct',tokenHash:login}};
    const req={auth,body:{coachPlanVersion:1,coachTimeZone:'America/Chicago',accountId:owner,coachPlanPending:rev}};
    return runner({req,auth,sessionId:'mi-chat',text,...extra});
  }
  const click=(owner,btn,rev=btn.revision,login)=>ask(owner,['TECPLAN',btn.revision,btn.op,btn.arg].join(' '),rev,login);
  return {ask,click,writes,prepared,checks,grants,expire:()=>expired=true,move:()=>conflict=true,fail:()=>failOnce=true,unproven:()=>noProof=true};
}
const buttons=(r,op)=>r.coachHelpActions.filter(a=>a.op===op);
const button=(r,op,arg)=>buttons(r,op).find(a=>a.arg===arg);
async function review(f,owner='a'){
  const first=await f.ask(owner,start);assert.equal(buttons(first,'contact').length,2);
  const second=await f.ask(owner,clarify,first.coachPlanPending);
  assert.match(second.respuesta,/2026-11-27T23:00:00/);
  assert.match(second.respuesta,/Borrador ficticio0@example.com/);
  return second;
}
test('cada vendedor desambigua al referido, revisa el horario y confirma solo lo elegido',async()=>{
  const f=fixture();
  for(const owner of ['a','r']){
    const r=await review(f,owner);assert.equal(button(r,'apply','email'),undefined);
    const s=await f.ask(owner,choose,r.coachPlanPending);
    const b=button(s,'apply','note,appointment');assert.ok(b);
    assert.equal(f.writes.filter(w=>w[1]===owner).length,0);
    assert.match((await f.click(owner,{...b,arg:'email'})).respuesta,/cambió/);
    const [x,y]=await Promise.all([f.click(owner,b),f.click(owner,b)]);
    const done=[x,y].find(v=>v.respuesta.includes('Resultado'));
    assert.ok(done);assert.match(done.respuesta,/Borrador/);
    assert.deepEqual(f.writes.filter(w=>w[1]===owner).map(w=>w[0]),['note','appointment']);
    const later=await f.ask(owner,'Ahora sí envíalo',done.coachPlanPending);
    assert.ok(button(later,'apply','email'));assert.equal(f.writes.some(w=>w[0]==='email'),false);
    assert.ok(f.checks.filter(([o])=>o===owner).every(([o,id])=>id.startsWith(o)));
  }
});
test('cambio de conexión, sesión, contacto o revisión impide aplicar una propuesta anterior',async()=>{
  const f=fixture(),r=await review(f),b=button(r,'apply','appointment');
  assert.match((await f.click('r',b)).respuesta,/caducó/);
  assert.match((await f.click('a',b,b.revision,'otro-login')).respuesta,/caducó/);
  const next=await f.ask('a','Cámbialo al jueves a las seis de la tarde',r.coachPlanPending);
  assert.match(next.respuesta,/2026-11-27T00:00:00/);
  assert.match((await f.click('a',b)).respuesta,/caducó/);
  const fresh=button(next,'apply','appointment');f.grants.a='changed';
  assert.match((await f.click('a',fresh)).respuesta,/conexión/);f.grants.a='sa';f.move();
  assert.match((await f.click('a',fresh)).respuesta,/Cambió la fila/);assert.deepEqual(f.writes,[]);
  f.expire();assert.match((await f.click('a',fresh)).respuesta,/caducó/);
});
test('lee hoy, sin fecha y vencidos, navega sin contar boletas ajenas y acepta primero en el mismo turno',async()=>{
  const f=fixture();
  const first=await f.ask('r','¿A quién le toca hoy?');
  assert.match(first.respuesta,/Para hoy \(0\).*Vencidos \(14\).*Pendientes sin fecha \(14\)/s);
  const late=await f.click('r',button(first,'page','overdue1'));
  assert.equal(buttons(late,'contact').length,10);
  const more=await f.click('r',button(late,'page','overdue2'));assert.equal(buttons(more,'contact').length,4);
  assert.match(more.respuesta,/Persona 10/);
  const picked=await f.ask('r',overdue,more.coachPlanPending);
  assert.match(picked.respuesta,/Borrador ficticio0/);assert.deepEqual(f.writes,[]);
});
test('una falla parcial se puede reintentar sin duplicar la nota',async()=>{
  const f=fixture();f.fail();const r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const partial=await f.click('a',button(s,'apply','note,appointment'));assert.match(partial.respuesta,/Reintenta/);
  assert.equal(button(partial,'apply','note'),undefined);
  const done=await f.click('a',button(partial,'apply','appointment'));assert.match(done.respuesta,/Cita confirmada/);
  assert.deepEqual(f.writes.map(w=>w[0]),['note','appointment']);
});
test('una conversación comercial normal pasa al Coach habitual',async()=>{
  const f=fixture();assert.equal(await f.ask('a','¿Cómo vendo mejor?'),null);
});

// Bloque 1 (Muse/TEC): «ya quedó» solo con comprobante.
test('al confirmar, cada acción guardada trae su comprobante con folio, contacto, lugar y fecha',async()=>{
  const f=fixture(),r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const done=await f.click('a',button(s,'apply','note,appointment'));
  assert.match(done.respuesta,/Nota guardada\.\nComprobante TEC-[0-9A-F]{6} · Nota guardada · Luisa · 4 en 14, fila 4 · 21 nov 2026, 9:00/);
  assert.match(done.respuesta,/Cita confirmada\.\nComprobante TEC-[0-9A-F]{6} · Cita agendada · Luisa · Seguimientos TEC · 21 nov 2026/);
  const folios=done.respuesta.match(/TEC-[0-9A-F]{6}/g);
  assert.equal(new Set(folios).size,2,'cada acción tiene su folio');
});
test('si el servicio dice «guardado» pero no entrega con qué comprobarlo, el Coach no lo da por hecho',async()=>{
  const f=fixture();f.unproven();const r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const partial=await f.click('a',button(s,'apply','note,appointment'));
  assert.match(partial.respuesta,/Sin comprobante: no puedo asegurar que quedó guardado\. Revísalo en tu cuenta de Google antes de repetirlo/);
  assert.doesNotMatch(partial.respuesta,/Nota guardada/,'no se repite la frase del servicio');
  assert.doesNotMatch(partial.respuesta,/Comprobante TEC-/,'nada se da por hecho');
  // Se detiene ahí: la cita no se intenta hasta aclarar la nota, y las dos conservan su botón.
  assert.deepEqual(f.writes.map(w=>w[0]),['note']);
  assert.ok(button(partial,'apply','note'),'la nota queda con su botón para comprobarla de nuevo');
  assert.ok(button(partial,'apply','appointment'));
});
test('una acción que no se hizo lo dice con su motivo, nunca en silencio',async()=>{
  const f=fixture();f.fail();const r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const partial=await f.click('a',button(s,'apply','note,appointment'));
  assert.match(partial.respuesta,/Sin comprobante todavía\. Reintenta\./);
  assert.equal(partial.respuesta.match(/Comprobante TEC-/g).length,1);
});

// Bloque 2 (Muse/TEC): «Lo que aprobaste» y el cierre en tres partes.
test('cada botón que el vendedor confirma queda en «Lo que aprobaste»: con comprobante si se hizo, con el motivo si no',async()=>{
  const log=[];
  const f=fixture({activity:{record:async(owner,entry)=>{log.push([owner,entry]);return true;}}});
  f.fail();
  const r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const partial=await f.click('a',button(s,'apply','note,appointment'));
  assert.deepEqual(log.map(([owner,entry])=>[owner,entry.type,entry.status,entry.title]),
    [['a','aprobado','hecho','Nota guardada · Luisa'],['a','aprobado','pendiente','Sin comprobante · Luisa']]);
  assert.match(log[0][1].summary,/^Comprobante TEC-[0-9A-F]{6} · Nota guardada · Luisa · 4 en 14, fila 4 · /);
  assert.equal(log[1][1].summary,'Reintenta.');
  // El cierre dice las tres cosas por separado.
  assert.match(partial.respuesta,/Guardado: Nota en Sheets \(TEC-[0-9A-F]{6}\)\.\nNo se hizo: Cita personal \(sin comprobante\)\. El motivo está arriba\./);
  const done=await f.click('a',button(partial,'apply','appointment'));
  assert.deepEqual(log.at(-1)[1].title,'Cita agendada · Luisa');
  assert.equal(log.length,3,'la nota ya guardada no se vuelve a anotar');
  assert.match(done.respuesta,/Guardado: Nota en Sheets \(TEC-[0-9A-F]{6}\), Cita personal \(TEC-[0-9A-F]{6}\)\.\nPendiente de tu botón: Correo\.|Guardado: Nota en Sheets \(TEC-[0-9A-F]{6}\), Cita personal \(TEC-[0-9A-F]{6}\)\./);
  // Si el registro falla, la confirmación no se cae.
  const broken=fixture({activity:{record:async()=>{throw new Error('sin base');}}});
  const r2=await review(broken),s2=await broken.ask('a',choose,r2.coachPlanPending);
  assert.match((await broken.click('a',button(s2,'apply','note,appointment'))).respuesta,/Comprobante TEC-/);
});
test('vista previa: para una cuenta que no la tiene, el plan confirma igual pero sin registro ni cierre en tres partes',async()=>{
  const log=[];
  const f=fixture({preview:[],activity:{record:async(owner,entry)=>{log.push([owner,entry]);return true;}}});
  f.fail();
  const r=await review(f),s=await f.ask('a',choose,r.coachPlanPending);
  const partial=await f.click('a',button(s,'apply','note,appointment'));
  assert.match(partial.respuesta,/Comprobante TEC-/,'la confirmación sigue funcionando');
  assert.doesNotMatch(partial.respuesta,/Guardado: |No se hizo: Cita personal/);
  assert.deepEqual(log,[]);
});
test('el cierre en tres partes solo aparece cuando hay más de una acción',()=>{
  const receipt={folio:'TEC-ABC123'};
  assert.equal(closingReport({ops:['note'],steps:{note:{status:'saved',receipt}}}),'');
  assert.equal(closingReport({ops:['note','appointment','email'],sendEmail:true,steps:{note:{status:'saved',receipt},appointment:{status:'blocked'},email:{status:'ready'}}}),
    'Guardado: Nota en Sheets (TEC-ABC123).\nPendiente de tu botón: Correo.\nNo se hizo: Cita personal. El motivo está arriba.');
  assert.equal(closingReport({ops:['note','email'],steps:{note:{status:'saved',receipt},email:{status:'ready'}}}),'Guardado: Nota en Sheets (TEC-ABC123).','un correo sin permiso de envío no espera botón');
});

// «Sí» por voz o por escrito (7-dic-2026): confirma lo listo igual que el botón; con varias cosas pregunta cuál.
test('un «sí» claro confirma la propuesta igual que el botón y queda como «confirmado por voz»',async()=>{
  const log=[];
  const f=fixture({activity:{record:async(owner,entry)=>{log.push([owner,entry]);return true;}}});
  const r=await review(f);
  const which=await f.ask('a','sí',r.coachPlanPending,'personal',{voiceConfirm:true});
  assert.match(which.respuesta,/^Tienes 2 cosas por confirmar: Nota en Sheets, Cita personal\. Dime cuál confirmo/);
  assert.deepEqual(f.writes,[],'con varias cosas listas un «sí» a secas no adivina');
  const cita=await f.ask('a','confirma la cita',r.coachPlanPending,'personal',{voiceConfirm:true});
  assert.deepEqual(f.writes.map(w=>w[0]),['appointment']);
  assert.match(cita.respuesta,/Comprobante TEC-[0-9A-F]{6} · Cita agendada · Luisa/);
  assert.match(log.at(-1)[1].summary,/ · Confirmado por voz$/);
  // Con lo elegido («la nota y la cita»), un «sí» confirma exactamente eso.
  const g=fixture(),r2=await review(g),s2=await g.ask('a',choose,r2.coachPlanPending);
  await g.ask('a','sí, confírmalo',s2.coachPlanPending,'personal',{voiceConfirm:true});
  assert.deepEqual(g.writes.map(w=>w[0]),['note','appointment']);
  // Sin vista previa no se confirma con la voz: sigue el botón.
  const h=fixture({preview:[]}),r3=await review(h);
  await h.ask('a','sí',r3.coachPlanPending,'personal',{voiceConfirm:true});
  assert.deepEqual(h.writes,[]);
});
