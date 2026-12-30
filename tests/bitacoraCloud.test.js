import test from 'node:test'
import assert from 'node:assert/strict'
import express from 'express'
import {createHash,randomBytes} from 'node:crypto'
import {cloud,meter} from '../src/bitacoraCloud.js'
import {analyze,wav,noiseFloor} from '../src/bitacoraSpeech.js'
import {provider,models,Problem,processClip} from '../src/bitacoraModels.js'

test('v2 private trial, no relay, no credentials or cross-session updates',async t=>{
  const key=randomBytes(32).toString('hex')
  const env={BITACORA_PHONE_SHA:createHash('sha256').update(key).digest('hex'),OPENAI_API_KEY:'fake'}
  let count=0,remaining=30000
  const budget={available:async()=>remaining,reserve:async n=>{if(n>remaining)throw new Problem(409,'limite');return remaining-=n}}
  const api={
    transcribe:async()=>{count++;return '¿Puede el jueves a las 9?'},
    clean:async()=>({lines:['Ya confirmó el jueves a las 8.']}),
    note:async()=>({title:'Consulta',summary:'Revisar',items:[{type:'Acuerdo',detail:'Cambio',evidence:'No ocurrió'}]})
  }
  const app=express()
  const decode=async()=>Buffer.alloc(30*32000)
  app.use('/v2',cloud({env,api,budget,decode,ready:()=>true}))
  const server=app.listen(0,'127.0.0.1')
  t.after(()=>server.close())
  await new Promise(r=>server.once('listening',r))
  const ts=Date.now(), hex=ts.toString(16).padStart(12,'0').toUpperCase()
  const name=ts+'-'+hex.slice(0,8)+'-'+hex.slice(8)+'-B172-ACDC-000000000000-p.opus'
  const body=Buffer.alloc(80);body.write('OggS');body.write('OpusHead',28)
  const post=(file=name,token=key)=>fetch('http://127.0.0.1:'+server.address().port+'/v2/audio',
    {method:'POST',body,headers:{Authorization:'Bearer '+token,'Content-Type':'audio/ogg','X-Bitacora-File':file}})
  assert.equal((await post(name,'bad')).status,401)
  assert.equal((await post(name.replace('B172','B170'))).status,400)
  assert.equal((await post(name.replace('-p.','-m.'))).status,400)
  const r=await (await post()).json()
  assert.deepEqual(r.note.lines,r.note.original)
  assert.equal(r.note.items.length,1)
  assert.match(r.note.items[0],/^Revisar/)
  assert.match(r.note.summary,/Borrador/)
  assert.equal(r.remaining,0)
  assert.deepEqual(await (await post()).json(),r)
  assert.equal((await post(name.replace('ACDC','ABCD'))).status,409)
  assert.equal(count,1)
  body[51]=1
  assert.equal((await post()).status,409)
})
test('cloud adapters direct only audio to transcribe, reject incomplete output',async()=>{
  const calls=[]
  const api=provider('fake',async(url,req)=>{
    if(req.body instanceof FormData){
      calls.push(req.body.get('model'))
      assert.deepEqual(req.body.getAll('languages[]'),['es','en'])
      return Response.json({text:'Good morning'})
    }
    const data=JSON.parse(req.body)
    calls.push(data.model)
    assert.equal(data.store,false);assert.equal(data.text.format.strict,true)
    return Response.json({status:'incomplete'})
  })
  assert.equal(await api.transcribe(Buffer.alloc(32)),'Good morning')
  await assert.rejects(api.clean([]),/luna_incompleto/)
  await assert.rejects(api.note([]),/sol_incompleto/)
  assert.deepEqual(calls,models)
  assert.equal(wav(Buffer.alloc(100)).length,144)
  await assert.rejects(meter({readyState:0}).available(),/contador/)
})
test('no identity claimed for silence',async()=>{
  const empty=await analyze(Buffer.alloc(32000),[])
  assert.deepEqual(empty.turns,[{start:0,end:32000,voice:'?'}])
})

test('spoken alternatives without punctuation cannot become confirmed tasks',async()=>{
  const q='Do we ship it or do you pick it up'
  const api={transcribe:async()=>q,clean:async()=>({lines:[q]}),
    note:async()=>({title:'Entrega',summary:'Consultar',items:[{type:'Acuerdo',detail:'Enviar',evidence:q}]})}
  const {note}=await processClip(api,Buffer.alloc(60),[{start:0,end:60,voice:1}],[])
  assert.match(note.items[0],/^Revisar/)
  assert.match(note.items[1],/^Por confirmar/)
})

test('noise reduction backs off for quiet or continuous speech',()=>{
  const buf=Buffer.alloc(32000)
  assert.equal(noiseFloor(buf),null)
  for(let i=0;i<buf.length;i+=2)buf.writeInt16LE(290,i)
  assert.equal(noiseFloor(buf),-51)
  for(let i=16000;i<buf.length;i+=2)buf.writeInt16LE(6100,i)
  assert.equal(noiseFloor(buf),-34)
})

test('continuous client handles long sessions without quota, protects identity, age and retries',async t=>{
  const key=randomBytes(32).toString('hex')
  const env={BITACORA_PHONE_SHA:createHash('sha256').update(key).digest('hex'),OPENAI_API_KEY:'fake'}
  let count=0
  const api={transcribe:async()=>{count++;return 'Entrega.'},clean:async()=>({lines:['Entrega.']}),
    note:async()=>({title:'Consulta',summary:'Revisar',items:[]})}
  const budget={available:async()=>0,reserve:async()=>{throw new Problem(409,'limite')}}
  const detect=async pcm=>({turns:[{voice:1,start:0,end:pcm.length}],centers:[]})
  const app=express()
  app.use('/v2',cloud({env,api,budget,detect,decode:async()=>Buffer.alloc(960000),ready:()=>true}))
  const server=app.listen(0,'127.0.0.1')
  t.after(()=>server.close())
  await new Promise(r=>server.once('listening',r))
  const url='http://127.0.0.1:'+server.address().port+'/v2/continua'
  const headers={Authorization:'Bearer '+key}
  assert.equal((await fetch(url+'/conexion')).status,401)
  const status=await (await fetch(url+'/conexion',{headers})).json()
  assert.equal(status.continuous,true)
  assert.ok(!('remaining' in status))
  const body=Buffer.alloc(80);body.write('OggS');body.write('OpusHead',28)
  const t0=Date.now()-9*86400000
  const hex=t0.toString(16).padStart(12,'0').toUpperCase()
  const name=ms=>ms+'-'+hex.slice(0,8)+'-'+hex.slice(8)+'-B172-ACDC-000000000000-p.opus'
  const post=(file,token=key)=>fetch(url+'/audio',{method:'POST',body,headers:{
    Authorization:'Bearer '+token,'Content-Type':'audio/ogg','X-Bitacora-File':file}})
  const now=Date.now()
  assert.equal((await post(name(now),'wrong')).status,401)
  assert.equal((await post(name(now).replace('-p.','-m.'))).status,400)
  assert.equal((await post(name(now).replace('B172','B170'))).status,400)
  assert.equal((await post(name(t0))).status,400)
  assert.equal((await post(name(now+120000))).status,400)
  for(let i=0;i<65;i++){
    const file=name(now-(64-i)*30000)
    const r=await (await post(file)).json()
    assert.equal(r.continuous,true)
    assert.equal(r.name,file)
    assert.ok(!('remaining' in r))
  }
  assert.equal((await post(name(now))).status,200)
  assert.equal(count,65)
})

test('cycle: 10 clips, one review, retry, short final interval and private input',async t=>{
  const key=randomBytes(32).toString('hex')
  const env={BITACORA_PHONE_SHA:createHash('sha256').update(key).digest('hex'),OPENAI_API_KEY:'fake'}
  let clips=0,cleaned=0
  const reviews=[]
  const api={transcribe:async()=>('Dato '+ ++clips),clean:async lines=>{cleaned++;return {lines}},
    note:async lines=>{reviews.push(lines);return {title:'Prueba',summary:'Texto',items:[]}}}
  const app=express()
  app.use('/v2',cloud({env,api,ready:()=>true,decode:async()=>Buffer.alloc(960000),
    detect:async pcm=>({turns:[{voice:1,start:0,end:pcm.length}],centers:[]})}))
  const server=app.listen(0,'127.0.0.1')
  t.after(()=>server.close())
  await new Promise(r=>server.once('listening',r))
  const url='http://127.0.0.1:'+server.address().port+'/v2/ciclo/'
  const start=Date.now()-350000,hex=start.toString(16).padStart(12,'0').toUpperCase()
  const name=i=>(start+30000*i)+'-'+hex.slice(0,8)+'-'+hex.slice(8)+'-B172-ACDC-000000000000-p.opus'
  const audio=Buffer.alloc(80);audio.write('OggS');audio.write('OpusHead',28)
  const post=(i,rows,token=key)=>fetch(url+(rows?'resumen':'audio'),{method:'POST',
    headers:{Authorization:'Bearer '+token,'Content-Type':rows?'application/json':'audio/ogg','X-Bitacora-File':name(i)},
    body:rows?JSON.stringify(rows):audio})
  const rows=[]
  for(let i=0;i<10;i++){
    const r=await (await post(i)).json()
    assert.equal(r.note.pending,true)
    assert.equal(r.usage.transcribe,0.00225)
    assert.equal(r.usage.sol,0)
    rows.push(...r.note.original)
  }
  assert.equal(clips,10);assert.equal(cleaned,10);assert.equal(reviews.length,0)
  assert.equal((await post(9,rows,'invalid')).status,401)
  assert.equal((await post(9,['unlabelled'])).status,400)
  assert.equal((await post(9,[])).status,400)
  const r=await (await post(9,rows)).json()
  assert.equal(r.review.summary,'Texto')
  assert.deepEqual(await (await post(9,rows)).json(),r)
  assert.equal(reviews.length,1)
  assert.equal(reviews[0].length,10)
  const next=await (await post(10)).json()
  assert.equal((await post(10,next.note.original)).status,200)
  assert.deepEqual(reviews[1],[{voice:1,text:'Dato 11'}])
})
test('cost estimates split discounted input and output, flag missing data',async()=>{
  const usage={luna:0,sol:0,partial:false}
  const response={status:'completed',output:[{type:'message',content:[{type:'output_text',text:'{}'}]}],
    usage:{input_tokens:1000,input_tokens_details:{cached_tokens:200},output_tokens:100}}
  const api=provider('fake',async()=>Response.json(response),usage)
  await api.clean([]);await api.note([])
  assert.equal(usage.luna,0.000132)
  assert.equal(usage.sol,0.00262)
  delete response.usage
  await api.note([])
  assert.equal(usage.partial,true)
})
