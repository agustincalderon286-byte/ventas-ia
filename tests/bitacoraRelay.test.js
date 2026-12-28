import {test} from 'node:test'
import assert from 'node:assert/strict'
import {once} from 'node:events'
import {createHash} from 'node:crypto'
import express from 'express'
import {bitacoraRelay} from '../src/bitacoraRelay.js'
const hash=x=>createHash('sha256').update(x).digest('hex')
test('separate access for phone, reader and Mac, no interception outside mount',async t=>{
  const p='p'.repeat(48),m='m'.repeat(48),w='w'.repeat(48)
  const env={BITACORA_PHONE_SHA:hash(p),BITACORA_MUSE_SHA:hash(m),BITACORA_WORKER_SHA:hash(w),BITACORA_READ_UNTIL:Date.now()/1000+60}
  const app=express()
  app.use('/api/bitacora/v1',bitacoraRelay(env))
  app.get('/api/healthz',(req,res)=>res.json({ok:true}))
  const s=app.listen(0,'127.0.0.1')
  t.after(()=>s.close())
  await once(s,'listening')
  const url='http://127.0.0.1:'+s.address().port
  const req=(path,key,body)=>fetch(url+'/api/bitacora/v1'+path,{method:body?'POST':'GET',headers:{Authorization:'Bearer '+key},body})
  assert.equal((await fetch(url+'/api/healthz')).status,200)
  assert.equal((await req('/audio',m,'x'.repeat(50))).status,401)
  assert.equal((await req('/notas',p)).status,401)
  assert.equal((await req('/worker',m)).status,401)
  assert.equal((await req('/clave',p,'x')).status,404)
  assert.equal((await req('/conexion',p)).status,503)
  for(const audio of [true,false]){
    const next=req('/worker',w)
    await new Promise(resolve=>setTimeout(resolve,35))
    const call=audio?req('/audio',p,'x'.repeat(55)):req('/notas?cursor=0',m)
    const job=await (await next).json()
    assert.equal(!!job.body,audio)
    assert.equal(!!job.auth,!audio)
    assert.equal((await req('/reply',w,JSON.stringify({id:job.id,code:200,data:{ok:true}}))).status,200)
    assert.equal((await (await call).json()).ok,true)
  }
  env.BITACORA_READ_UNTIL=0
  assert.equal((await req('/estado',m)).status,410)
})
