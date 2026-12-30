import { randomUUID, createHash, timingSafeEqual } from 'node:crypto'
import { existsSync } from 'node:fs'
import ffmpeg from 'ffmpeg-static'
import {decodeVoice,analyze} from './bitacoraSpeech.js'
import {provider,processClip,summarize,Problem,models} from './bitacoraModels.js'

const limit=1800000, budgetId='bitacora-cloud-pilot-2'
const digest=b=>createHash('sha256').update(b).digest()
const ttl=10*60*1000
// One atomic duration counter survives deploys. Never persist audio, text, voiceprints
// or session identifiers. Reserve before sending audio, even on uncertain responses.
export function meter(connection){
  function db(){
    if(connection.readyState!==1)throw new Problem(503,'contador')
    return connection.db.collection('bitacora_quota')
  }
  return {
    async available(){
      const row=await db().findOne({_id:budgetId})
      return limit-(row?.ms??0)
    },
    async reserve(ms){
      const c=db()
      await c.updateOne({_id:budgetId},{$setOnInsert:{ms:0}},{upsert:true})
      const row=await c.findOneAndUpdate({_id:budgetId,ms:{$lte:limit-ms}},{$inc:{ms}},
        {returnDocument:'after',includeResultMetadata:false})
      if(!row)throw new Problem(409,'limite')
      return limit-row.ms
    }
  }
}
function authenticate(req,expected){
  const key=/^Bearer ([a-fA-F0-9]{64})$/.exec(req.headers.authorization||'')?.[1]
  return key && /^[0-9a-f]{64}$/.test(expected) && timingSafeEqual(digest(key),Buffer.from(expected,'hex'))
}
async function input(req){
  const size=Number(req.headers['content-length'])
  if(!Number.isInteger(size)||size<64||size>380000||req.headers['content-type']!=='audio/ogg')
    throw new Problem(413,'tamano')
  const chunks=[]
  for await(const chunk of req)chunks.push(chunk)
  const body=Buffer.concat(chunks)
  if(body.length!==size||body.toString('ascii',0,4)!=='OggS'||body.toString('ascii',28,36)!=='OpusHead')
    throw new Problem(400,'opus')
  return body
}
// The phone keeps pending text through offline periods and server restarts.
// Only the original labelled lines for one closed interval are accepted.
async function reviewInput(req){
  const size=Number(req.headers['content-length'])
  if(!Number.isInteger(size)||size<1||size>128000||req.headers['content-type']!=='application/json')
    throw new Problem(413,'tamano')
  const chunks=[]
  for await(const chunk of req)chunks.push(chunk)
  try{
    const rows=JSON.parse(Buffer.concat(chunks).toString('utf8'))
    if(!Array.isArray(rows)||!rows.length||rows.length>80)throw new Error()
    return rows.map(row=>{
      const match=typeof row==='string' && /^Voz ([1-9]|\?) · (.{1,6000})$/u.exec(row)
      if(!match||!match[2].trim())throw new Error()
      return {voice:match[1]==='?'?'?':Number(match[1]),text:match[2]}
    })
  }catch{throw new Problem(400,'texto')}
}
export function cloud({connection,env=process.env,budget=meter(connection),api,
  decode=decodeVoice,detect=analyze,ready=()=>ffmpeg&&existsSync(ffmpeg)}){
  const saved=new Map(),windows=new Map()
  let busy=false,blocked=''
  const sweep=()=>{
    for(const cache of [saved,windows])for(const [k,v] of cache)if(v.until<=Date.now())cache.delete(k)
  }
  setInterval(sweep,30000).unref()
  return async (req,res)=>{
    res.set('Cache-Control','private, no-store')
    const fail=(status,error)=>res.status(status).json({error})
    if(req.headers.origin||req.headers.referer||req.headers['sec-fetch-site']||!authenticate(req,env.BITACORA_PHONE_SHA))return fail(401,'clave')
    if(!env.OPENAI_API_KEY||!ready())return fail(503,!env.OPENAI_API_KEY?'proveedor':'filtro')
    // Only the new client opts into metered, continuous use. Keep the original
    // allowance contract for already-installed 2.0 clients while rolling out.
    const cycle=req.url.startsWith('/ciclo/')
    const continuous=cycle||req.url==='/continua/conexion'||req.url==='/continua/audio'
    const route=cycle?req.url.slice('/ciclo'.length):continuous?req.url.slice('/continua'.length):req.url
    const status=req.method==='GET'&&route==='/conexion'
    const review=cycle&&route==='/resumen'
    if(!status && !(req.method==='POST'&&(route==='/audio'||review)))return fail(404,'ruta')
    if(busy&&!status)return fail(429,'ocupado')
    if(!status)busy=true
    const control=new AbortController()
    const timer=setTimeout(()=>control.abort(),95000)
    res.once('close',()=>control.abort())
    try{
      sweep()
      if(status)return res.json(continuous?{continuous:true,models,blocked}:{remaining:await budget.available(),models,blocked})
      const name=req.headers['x-bitacora-file']
      const match=/^(\d{13})-([0-9A-F]{8}-[0-9A-F]{4}-B172-[0-9A-F]{4}-[0-9A-F]{12})-p\.opus$/.exec(name||'')
      if(!match)return fail(400,'version')
      const origin=parseInt(match[2].slice(0,13).replace('-',''),16),t=Number(match[1])
      if(t<origin-2000||(!continuous && t-origin>1805000)||t>Date.now()+60000||Date.now()-t>7*86400000)return fail(400,'fecha')
      const usage={id:randomUUID(),transcribe:0,luna:0,sol:0,partial:false}
      const service=api??provider(env.OPENAI_API_KEY,fetch,usage)
      const session=(cycle?'cycle:':'')+match[2]+'-'+Math.floor(Math.max(0,t-origin+1500)/300000)
      const cacheKey=(cycle?'cycle:':'')+name
      function remember(key,result,id){
        if(saved.size>=64)saved.delete(saved.keys().next().value)
        saved.set(key,{result,id,until:Date.now()+ttl})
        return res.json(result)
      }
      if(review){
        const lines=await reviewInput(req)
        const id=digest(JSON.stringify(lines)).toString('hex')
        const key='review:'+session+':'+id
        const previous=saved.get(key)
        if(previous)return res.json({...previous.result,name})
        if(blocked)return fail(503,blocked)
        const review=summarize(await service.note(lines,control.signal),lines)
        return remember(key,{name,review,usage,continuous:true,models},id)
      }
      const data=await input(req)
      const id=digest(data).toString('hex')
      const cached=saved.get(cacheKey)
      if(cached){
        if(cached.id!==id)return fail(409,'conflicto')
        if(cycle)return res.json(cached.result)
        const reply={name,note:cached.result.note,models}
        return res.json(continuous?{...reply,continuous:true}:{...reply,remaining:await budget.available()})
      }
      if(blocked)return fail(503,blocked)
      if(!continuous && (await budget.available())<=0)return fail(409,'limite')
      const pcm=await decode(data)
      const ms=Math.ceil(pcm.length/32)
      if(ms<20||ms>31250)return fail(400,'duracion')
      usage.transcribe=ms*0.0045/60000
      const prior=windows.get(session)
      const {turns,centers}=await detect(pcm,structuredClone(prior?.centers??[]))
      control.signal.throwIfAborted()
      const mode=continuous?{continuous:true}:{remaining:await budget.reserve(Math.max(ms,5000))}
      const {note,context}=await processClip(service,pcm,turns,prior?.context??[],control.signal,cycle)
      const until=Date.now()+ttl
      const result={name,note,...mode,models,...(cycle?{usage}:{})}
      if(windows.size>=10)windows.delete(windows.keys().next().value)
      windows.set(session,{context:cycle?context.slice(-2):context,centers,until})
      return remember(cacheKey,result,id)
    }catch(error){
      if(error instanceof Problem){
        if(/_(401|403|404)$/.test(error.message))blocked=error.message
        return fail(error.code,error.message)
      }
      return fail(503,control.signal.aborted?'tiempo':'proceso')
    }finally{
      clearTimeout(timer)
      control.abort()
      if(!status)busy=false
    }
  }
}
