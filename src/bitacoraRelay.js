import { createHash, randomUUID, timingSafeEqual } from 'node:crypto'

function accepts(header, expected) {
  const token = /^Bearer ([A-Za-z0-9_-]{32,160})$/.exec(header || '')?.[1]
  return !!token && /^[a-f0-9]{64}$/.test(expected) &&
    timingSafeEqual(createHash('sha256').update(token).digest(), Buffer.from(expected, 'hex'))
}

// One instance, bounded pending requests. Never store audio or transcripts in the CRM.
export function bitacoraRelay(env = process.env) {
  const jobs = new Map()
  let pending = null, seen = 0
  const send = (res, code, data) => {
    if (!res.destroyed && !res.writableEnded) res.status(code).json(data)
  }
  function deliver() {
    if (!pending) return
    const job = [...jobs.values()].find(j => !j.taken)
    if (!job) return
    const wait = pending
    pending = null
    clearTimeout(wait.timeout)
    job.taken = true
    send(wait.res, 200, job.data)
    job.data = null
  }
  async function handle(req, res) {
    res.set('Cache-Control','private, no-store')
    const fail=(code,error)=>send(res,code,{error})
    if (!env.BITACORA_WORKER_SHA) return fail(404,'ruta')
    if (req.headers.origin || req.headers.referer || req.headers['sec-fetch-site'] || req.url.length>240) return fail(403,'cliente')
    const path=req.url.split('?')[0]
    const voice=req.method==='POST' && req.url==='/audio'
    const check=req.method==='GET' && req.url==='/conexion'
    const read=req.method==='GET' && ['/estado','/notas'].includes(path)
    const poll=req.method==='GET' && req.url==='/worker'
    const done=req.method==='POST' && req.url==='/reply'
    if(!voice && !read && !check && !poll && !done) return fail(404,'ruta')
    const expected=read ? env.BITACORA_MUSE_SHA : (voice||check ? env.BITACORA_PHONE_SHA : env.BITACORA_WORKER_SHA)
    if(!accepts(req.headers.authorization,expected)) return fail(401,'clave')
    if(read && !(Date.now()<Number(env.BITACORA_READ_UNTIL)*1000))return fail(410,'permiso_vencido')
    if(poll){
      if(pending) return fail(409,'ocupado')
      seen=Date.now()
      const item={res}
      item.timeout=setTimeout(()=>{
        if (pending===item) pending=null
        send(res,200,{wait:true})
      },18000)
      pending=item
      res.once('close',()=>{clearTimeout(item.timeout);if(pending===item)pending=null})
      return deliver()
    }
    let body
    if(voice||done){
      const size=Number(req.headers['content-length'])
      if(!Number.isInteger(size)||size<10||size>(voice?1500000:600000)) return fail(413,'longitud')
      const parts=[]
      for await(const chunk of req) parts.push(chunk)
      body=Buffer.concat(parts)
      if(body.length!==size)return fail(400,'incompleto')
    }
    if(done){
      let message
      try {message=JSON.parse(body.toString('utf8'))} catch {return fail(400,'json')}
      const job=jobs.get(message?.id)
      if(!job?.taken || ![200,400,401,403,404,409,410,422,429,500,503].includes(message.code))return fail(404,'caducado')
      send(job.res,message.code,message.data)
      jobs.delete(message.id)
      clearTimeout(job.timeout)
      return send(res,200,{ok:true})
    }
    if(Date.now()-seen>45000)return fail(503,'mac_desconectada')
    if(check) return send(res,200,{text:'ok'})
    if(jobs.size>=6)return fail(429,'ocupado')
    const id=randomUUID()
    const data={id,path:req.url}
    if(voice)data.body=body.toString('base64')
    else data.auth=req.headers.authorization
    const timeout=setTimeout(()=>{jobs.delete(id);fail(504,'reintentar')},90000)
    jobs.set(id,{data,res,timeout,taken:false})
    res.once('close',()=>{jobs.delete(id);clearTimeout(timeout)})
    deliver()
  }
  return (req,res)=>handle(req,res).catch(()=>send(res,400,{error:'solicitud'}))
}
