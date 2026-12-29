// Ephemeral acoustic grouping. Never map a voice to a person's identity.
import { spawn } from 'node:child_process'
import { Worker, workerData, parentPort, isMainThread } from 'node:worker_threads'
import ffmpeg from 'ffmpeg-static'

function ff(blob,path,filter) {
  return new Promise((resolve,reject)=>{
    const p=spawn(path,['-nostdin','-loglevel','error','-threads','1','-filter_threads','1',
      '-protocol_whitelist','pipe','-f','ogg','-i','pipe:0','-vn','-t','32','-ac','1','-ar','16000',
      '-af',filter,'-f','s16le','pipe:1'],
      {env:{},timeout:12000,stdio:['pipe','pipe','ignore']})
    const result=[]
    let size=0
    p.on('error',reject)
    p.stdin.on('error',()=>{})
    p.stdout.on('data',b=>{size+=b.length;if(size>1024000)p.kill();else result.push(b)})
    p.on('close',code=>{
      if(code!==0 || size<640 || size>1000000 || size%2) return reject(new Error('audio'))
      resolve(Buffer.concat(result))
    })
    p.stdin.end(blob)
  })
}

// Estimate the noise floor from the quietest 20 ms frames. Increase suppression
// only for stable background with enough headroom above it for spoken words.
export function noiseFloor(pcm){
  const levels=[]
  for(let k=0;k+640<=pcm.length;k+=640){
    let sum=0
    for(let i=k;i<k+640;i+=2)sum+=pcm.readInt16LE(i)**2
    levels.push(20*Math.log10(Math.max(1,Math.sqrt(sum/320))/32768))
  }
  levels.sort((a,b)=>a-b)
  if(levels.length<35)return null
  const q=p=>levels[Math.floor(levels.length*p)]
  if(q(.1)<-62)return null
  if(q(.2)-q(.05)>4 || q(.9)-q(.1)<12)return -51
  return Math.max(-60,Math.min(-34,Math.round(q(.1)+7),Math.floor(q(.9)-18)))
}
export async function decodeVoice(blob,path=ffmpeg){
  const pcm=await ff(blob,path,'highpass=f=85,lowpass=f=7400')
  const nf=noiseFloor(pcm)
  if(nf===null)return pcm
  const filtered=await ff(blob,path,'highpass=f=85,lowpass=f=7400,afftdn=nr=12:nf='+nf+':tn=1')
  return filtered.length===pcm.length ? filtered : pcm
}

export function wav(pcm){
  const h=Buffer.alloc(44)
  h.write('RIFF'); h.writeUInt32LE(36+pcm.length,4); h.write('WAVEfmt ',8)
  h.writeUInt32LE(16,16);h.writeUInt16LE(1,20);h.writeUInt16LE(1,22)
  h.writeUInt32LE(16000,24);h.writeUInt32LE(32000,28);h.writeUInt16LE(2,32)
  h.writeUInt16LE(16,34);h.write('data',36);h.writeUInt32LE(pcm.length,40)
  return Buffer.concat([h,pcm])
}
const median=a=>a.slice().sort((x,y)=>x-y)[a.length>>1]||0
// Estimate fundamental frequency using normalized autocorrelation on 40 ms windows.
function pitch(x,base){
  let best=0, period=0
  const corr=[]
  for(let lag=24;lag<=112;lag++){
    let ab=0, aa=1, bb=1
    for(let j=0;j<200;j++){
      const a=x[base+2*j],b=x[base+2*(j+lag)]
      ab+=a*b; aa+=a*a; bb+=b*b
    }
    const score=ab/Math.sqrt(aa*bb)
    corr.push(score)
    if(score>best){best=score;period=lag}
  }
  if(best<.55)return 0
  for(let i=1;i<corr.length-1;i++){
    if(corr[i]>.91*best && corr[i]>=corr[i-1] && corr[i]>=corr[i+1])return 8000/(i+24)
  }
  return 8000/period
}
// Compare formant energy profiles in addition to pitch. Per-frame normalization
// makes the comparison less dependent on distance to the microphone.
const bands=Array.from({length:20},(_,i)=>2*Math.cos(2*Math.PI*(220*1.182**i)/16000))
function spectrum(x,start){
  const y=bands.map(k=>{
    let a=0,b=0
    for(let j=0;j<480;j++){
      const v=x[start+j]+k*a-b
      b=a;a=v
    }
    return Math.log(1+a*a+b*b-k*a*b)
  })
  const mean=y.reduce((a,b)=>a+b,0)/y.length
  return y.map(v=>v-mean)
}
function profile(frames){
  const voiced=frames.filter(f=>f.hz>0)
  if(voiced.length<7)return null
  return {hz:median(voiced.map(f=>f.hz)),spec:bands.map((_,i)=>median(voiced.map(f=>f.spec[i])))}
}
function distance(x,y){
  const delta=x.spec.reduce((s,v,i)=>s+(v-y.spec[i])**2,0)
  return Math.abs(Math.log2(x.hz/y.hz))+.12*Math.sqrt(delta/bands.length)
}
function group(v,centers){
  if(!v)return '?'
  const ranks=centers.map((c,i)=>({i,d:distance(c,v)})).sort((a,b)=>a.d-b.d)
  if(!ranks.length || (ranks[0].d>.49 && centers.length<4)){
    centers.push(v);return centers.length
  }
  const {i,d}=ranks[0]
  if(d>.43 || (ranks[1] && ranks[1].d-d<.12))return '?'
  const c=centers[i]
  c.hz=.8*c.hz+.2*v.hz
  c.spec=c.spec.map((a,j)=>.8*a+.2*v.spec[j])
  return i+1
}
export function splitVoices(pcm,centers=[]){
  const x=new Int16Array(pcm.buffer,pcm.byteOffset,pcm.length/2)
  const f=[]
  for(let i=0;i+640<=x.length;i+=320){
    let power=0
    for(let j=0;j<640;j++)power+=x[i+j]**2
    const rms=Math.sqrt(power/640)
    const hz=rms>23?pitch(x,i):0
    f.push({rms,hz,spec:hz?spectrum(x,i):null})
  }
  const sorted=f.map(v=>v.rms).sort((a,b)=>a-b)
  const gate=Math.max(23,Math.min(2.4*sorted[Math.floor(f.length*.1)],.14*sorted[Math.floor(f.length*.92)]))
  let prev=-1
  const cuts=[0]
  for(let i=0;i<f.length;i++){
    if(f[i].rms<gate)continue
    if(prev>=0 && i-prev>=10 && i-cuts.at(-1)>24)cuts.push((prev+i)>>1)
    prev=i
  }
  cuts.push(f.length)
  // Look for sustained differences at a handover even without a long pause.
  for(let i=1;i<cuts.length;i++){
    let best=.88, split=0
    for(let a=cuts[i-1]+42;a+42<cuts[i];a+=7){
      const left=profile(f.slice(a-42,a)),right=profile(f.slice(a,a+42))
      if(left && right && distance(left,right)>best){
        best=distance(left,right);split=a
      }
    }
    if(split)cuts.splice(i,0,split)
  }
  const turns=[]
  for(let i=1;i<cuts.length;i++){
    const start=cuts[i-1],end=cuts[i]
    const label=group(profile(f.slice(start,end)),centers)
    const last=turns.at(-1)
    if(last && last.voice===label)last.end=end*640
    else turns.push({start:start*640,end:end*640,voice:label})
  }
  turns.at(-1).end=pcm.length
  // Bound provider requests. Never discard samples or assign mixed speech a confident label.
  while(turns.length>6){
    let idx=0
    for(let i=1;i<turns.length-1;i++)if(turns[i+1].end-turns[i].start<turns[idx+1].end-turns[idx].start)idx=i
    turns.splice(idx,2,{start:turns[idx].start,end:turns[idx+1].end,voice:'?'})
  }
  return {turns,centers}
}
if(!isMainThread && workerData?.bitacoraAudio){
  parentPort.postMessage(splitVoices(workerData.bitacoraAudio,workerData.centers))
}
export function analyze(pcm,centers){
  return new Promise((resolve,reject)=>{
    const w=new Worker(new URL(import.meta.url),{workerData:{bitacoraAudio:pcm,centers},env:{},resourceLimits:{maxOldGenerationSizeMb:36}})
    const timer=setTimeout(()=>w.terminate(),8000)
    w.once('message',resolve)
    w.once('error',reject)
    w.once('exit',()=>{clearTimeout(timer);reject(new Error('voice'))})
  })
}
