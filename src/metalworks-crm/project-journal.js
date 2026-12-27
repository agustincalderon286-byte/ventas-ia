import { createHash } from "node:crypto";
import sharp from "sharp";
import { METALWORKS_CRM_ORIGIN } from "./origin.js";
import { METALWORKS_API_V1_PATH } from "./api-keys.js";

const web = "https://www.chicagometalworksandfencing.com";
const journal = METALWORKS_CRM_ORIGIN + "/work/";
const services = {
  gates:"gate-repair-chicago", fences:"fence-repair-chicago", railings:"handrails-chicago",
  welding:"mobile-welding-chicago", stairs:"metal-porch-repair-chicago", fabrication:"metal-fabrication-chicago",
};
const areas = {
  south:"South Side, Chicago", west:"West Side, Chicago", north:"North Side, Chicago",
  northwest:"Northwest Side, Chicago", chicago:"Chicago", blueisland:"Blue Island, IL",
  suburbs:"Chicago suburbs", southwest:"Southwest suburbs", metro:"Chicago area",
};
const validId = value => typeof value==="string" && /^[a-f0-9]{24}$/.test(value);
const hash = data => createHash("sha256").update(data).digest("hex");
const str = value => typeof value==="string" ? value.trim().toLowerCase() : "";
const published = {state:"published"};
const allowed = (map,key) => typeof key==="string" && Object.hasOwn(map,key);

export function acquisition(body) {
  const e=body?.entry, t=body?.tracking || {};
  const entry=e && typeof e==="object" && !Array.isArray(e) ? e : null;
  const rawPath=entry?.path || t.landingPath || body?.pagePath;
  const path=typeof rawPath==="string" && /^\/(?:[a-z0-9-]{1,100}\.html)?$/.test(rawPath) ? rawPath : "unknown";
  const medium=str(entry ? entry.medium : t.utmMedium);
  const source=str(entry ? entry.source : t.utmSource);
  let host=str(entry?.host);
  if(!entry){
    try{host=new URL(t.referrer || body?.referrer).hostname}catch{}
  }
  const match=domain=>host===domain || host.endsWith("."+domain);
  let channel="direct_or_unknown";
  if((entry ? entry.paid===true : t.gclid || t.wbraid || t.gbraid) ||
    /^(cpc|ppc|cpm|ads?|display|paid.*|retargeting)$/.test(medium) || path.startsWith("/google-ads-"))channel="paid_or_campaign";
  else if(body?.referral==="qr" || body?.referral==="share" || body?.referral==="card")channel="business_card";
  else if(["chatgpt","chatgpt.com","openai"].includes(source) || match("chatgpt.com") || match("chat.openai.com"))channel="chatgpt";
  else if(["perplexity","perplexity.ai"].includes(source) || match("perplexity.ai"))channel="perplexity";
  else if(["gemini","gemini.google.com"].includes(source) || match("gemini.google.com"))channel="gemini";
  else if(["copilot","copilot.microsoft.com"].includes(source) || match("copilot.microsoft.com"))channel="copilot";
  else if(["claude","claude.ai"].includes(source) || match("claude.ai"))channel="claude";
  else if(source && medium!=="organic")channel="other_campaign";
  else if(match("google.com") || (source==="google" && medium==="organic"))channel="google_search";
  else if(match("bing.com") || match("duckduckgo.com") || match("search.yahoo.com") || medium==="organic")channel="other_search";
  else if(match("crm.chicagometalworksandfencing.com"))channel="crm_referral";
  else if(host && !match("chicagometalworksandfencing.com"))channel="referral";
  return {channel,path};
}

function journalModel(mongoose) {
  const name="MetalworksPublicProject";
  if(mongoose.models[name])return mongoose.models[name];
  const schema=new mongoose.Schema({
    slug:{type:String,unique:true},leadId:{type:String,index:true},state:String,
    title:String,service:String,area:String,language:String,problem:String,work:String,result:String,
    photos:[{_id:false,alt:String,assetId:String,digest:String}],
    images:{type:[Buffer],select:false},actor:String,publishedAt:Date,withdrawnAt:Date,withdrawnBy:String,
    permissionConfirmed:Boolean,privacyChecked:Boolean,
  },{versionKey:false});
  schema.index({leadId:1},{unique:true,partialFilterExpression:{state:"published"},name:"one_public_project_per_lead"});
  schema.index({state:1,publishedAt:-1});
  return mongoose.model(name,schema);
}

// A public response is always built from this allowlist. Never serialize a lead or its activity log.
export function publicStory(row) {
  const {slug,title,service,area,language,problem,work,result,publishedAt}=row;
  return {slug,title,service,area,language,problem,work,result,publishedAt,
    photos:row.photos.map(({alt},i)=>({alt,url:journal+slug+"/photos/"+i+".jpg"})),url:journal+slug};
}
const esc = v=>String(v).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"})[c]);
const logo = web + "/assets/logo.png";
function layout({title,path,body,lang="en",description,structured="",photo}){
  const image = photo || {url:logo,alt:"Chicago Metal Works & Fencing"};
  return `<!doctype html><html lang="${lang}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(title)} | Chicago Metal Works &amp; Fencing</title>
<meta name="description" content="${esc(description)}">
<link rel="canonical" href="${esc(journal+path)}">
<meta property="og:site_name" content="Chicago Metal Works &amp; Fencing">
<meta property="og:type" content="${structured?"article":"website"}">
<meta property="og:url" content="${esc(journal+path)}">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(description)}">
<meta property="og:image" content="${esc(image.url)}">
<meta property="og:image:alt" content="${esc(image.alt)}">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="${esc(title)}">
<meta name="twitter:description" content="${esc(description)}">
<meta name="twitter:image" content="${esc(image.url)}">
<meta name="twitter:image:alt" content="${esc(image.alt)}">
<style>
*{box-sizing:border-box}body{margin:0;color:#142738;background:#f4f5f5;font:17px/1.62 system-ui,sans-serif}
header{background:#12293c;border-top:5px solid #ffb351;padding:18px;color:white}header a{color:white;font-weight:750;text-decoration:none}
main,nav{max-width:810px;margin:auto}main{padding:32px clamp(16px,4vw,34px) 68px;background:white}
h1{font-size:clamp(32px,5vw,48px);line-height:1.09;letter-spacing:-.04em;margin:12px 0 24px}
h2{line-height:1.2;letter-spacing:-.02em;margin-bottom:.4em}small,figcaption{color:#465764}
article{border-top:1px solid #cfd7dc;padding:26px 0}article h2{margin-top:.3em}a{color:#813817;text-underline-offset:4px}
figure{margin:24px 0}img{width:100%;max-height:660px;object-fit:contain;background:#f4f5f5}
a.cta{display:inline-block;padding:12px 18px;border-radius:7px;background:#ffba59;color:#172736;text-decoration:none;font-weight:700}
footer{margin-top:32px;padding-top:20px;border-top:1px solid #ddd}main{overflow-wrap:anywhere}
header img{display:block;width:156px;height:auto;border-radius:6px}</style>
${structured}</head><body><header><nav><a href="${web}/"><img src="${logo}" width="1019" height="557" alt="Chicago Metal Works &amp; Fencing"></a></nav></header>
<main>${body}<footer><a href="${web}/#get-quote" class="cta">${lang==="es"?"Pedir un estimado":"Request a free estimate"}</a>
 &nbsp; <a href="tel:+17083406162">708-340-6162</a></footer></main></body></html>`;
}
function page(row) {
  const s=publicStory(row), es=s.language==="es";
  const labels=es?["El problema","Qué hicimos","El resultado"]:["The problem","What we did","The result"];
  const structured={"@context":"https://schema.org","@type":"Article",headline:s.title,description:s.result,
    inLanguage:s.language,mainEntityOfPage:s.url,datePublished:s.publishedAt,image:s.photos.map(p=>p.url),
    author:{"@type":"Organization",name:"Chicago Metal Works & Fencing",url:web+"/"}};
  return layout({title:s.title,lang:s.language,path:s.slug,description:s.result,photo:s.photos[0],
    structured:'<script type="application/ld+json">'+JSON.stringify(structured).replaceAll("<","\\u003c")+'</script>',
    body:`<a href="${journal}">${es?"Todos los trabajos":"Project journal"}</a> · ${esc(s.area)}
    <h1>${esc(s.title)}</h1><small>${new Date(s.publishedAt).toISOString().slice(0,10)}</small>
    ${[s.problem,s.work,s.result].map((part,i)=>'<h2>'+labels[i]+'</h2><p>'+esc(part)+'</p>').join("")}
    ${s.photos.map(p=>'<figure><img src="'+p.url+'" alt="'+esc(p.alt)+'"><figcaption>'+esc(p.alt)+'</figcaption></figure>').join("")}
    <a href="${web}/${services[s.service]}.html">${es?"Ver el servicio":"Explore this service"} →</a>`});
}

function publicPages(app,store) {
  const serve = handler => async(req,res)=>{
    res.set("Cache-Control","no-store");
    res.set("Referrer-Policy","strict-origin-when-cross-origin");
    res.set("Content-Security-Policy","default-src 'none'; img-src 'self' "+METALWORKS_CRM_ORIGIN+" "+logo+"; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'");
    try{return await handler(req,res)}catch{return res.status(503).send("Temporarily unavailable")}
  };
  // This process also serves a separate site. Its robots and sitemap must stay intact.
  const host=new URL(journal).hostname;
  app.get("/robots.txt",(req,res,next)=>{
    if(req.hostname!==host)return next();
    res.set("Cache-Control","no-cache");
    return res.type("text/plain").send([
      "User-agent: *","Disallow: /","Allow: /work/","Allow: /api/public/metalworks/reviews",
      "","Sitemap: "+METALWORKS_CRM_ORIGIN+"/sitemap.xml","",
    ].join("\n"));
  });
  app.get("/sitemap.xml",(req,res,next)=>{
    if(req.hostname!==host)return next();
    return serve(async(_,out)=>{
      const projects=await store.find(published).select("slug").sort({publishedAt:-1}).limit(49000).lean();
      const paths=projects.length ? ["",...projects.map(p=>p.slug)] : [];
      return out.type("application/xml").send('<?xml version="1.0" encoding="UTF-8"?>'+
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'+
        paths.map(path=>"<url><loc>"+esc(journal+path)+"</loc></url>").join("")+"</urlset>");
    })(req,res);
  });
  app.get("/work/feed.json",serve(async(req,res)=>{
    res.set("X-Robots-Tag","noindex");
    const filter={...published};
    if(req.query.service){
      if(!allowed(services,req.query.service))return res.sendStatus(400);
      filter.service=req.query.service;
    }
    const rows=await store.find(filter).sort({publishedAt:-1}).limit(12).lean();
    return res.json({stories:rows.map(publicStory)});
  }));
  app.get("/work/",serve(async(req,res)=>{
    const n=Number(req.query.page || 1);
    if(!Number.isInteger(n) || n<1 || n>10000)return res.sendStatus(404);
    const rows=await store.find(published).sort({publishedAt:-1,_id:-1}).skip((n-1)*20).limit(21).lean();
    if(!rows.length && n>1)return res.sendStatus(404);
    if(!rows.length)res.set("X-Robots-Tag","noindex, follow");
    const items=rows.slice(0,20).map(publicStory).map(s=>`<article lang="${s.language}"><small>${esc(s.area)}</small>
      <h2><a href="${s.url}">${esc(s.title)}</a></h2><p>${esc(s.result)}</p></article>`).join("");
    return res.type("html").send(layout({title:"Chicago project journal",path:n===1?"":"?page="+n,
      description:"Metal repair and fabrication projects from Chicago Metal Works & Fencing.",
      body:'<h1>Project journal</h1><p><a href="'+web+'/projects.html">See the Chicago project gallery</a></p>'+items+
      (n>1?'<a href="?page='+(n-1)+'">Newer projects</a> ':"")+
      (rows.length>20?'<a href="?page='+(n+1)+'">Older projects</a>':"")}));
  }));
  app.get("/work/:slug",serve(async(req,res)=>{
    const row=await store.findOne({...published,slug:req.params.slug}).lean();
    if(!row)return res.sendStatus(404);
    return res.type("html").send(page(row));
  }));
  app.get("/work/:slug/photos/:index.jpg",serve(async(req,res)=>{
    if(!/^[0-2]$/.test(req.params.index))return res.sendStatus(404);
    const row=await store.findOne({...published,slug:req.params.slug}).select("+images");
    const bytes=row?.images?.[Number(req.params.index)];
    if(!bytes)return res.sendStatus(404);
    return res.type("image/jpeg").send(Buffer.from(bytes));
  }));
}

export function registerProjectJournal(app,{mongoose,actions,leads,assets,appendActivity,store=journalModel(mongoose)}) {
  const {reject}=actions;
  publicPages(app,store);
  async function image(leadId,assetId) {
    if(!validId(assetId) || !validId(leadId))reject(400,"Identificador de foto inválido.");
    const asset=await assets.findOne({_id:assetId,leadId}).select("mimeType fileData storage");
    if(!asset?.fileData || !asset.mimeType?.startsWith("image/"))reject(404,"Elige una foto guardada en esta ficha.");
    try {
      const bytes=await sharp(Buffer.from(asset.fileData),{limitInputPixels:48000000})
        .rotate().resize(1440,1440,{fit:"inside",withoutEnlargement:true}).jpeg({quality:82}).toBuffer();
      if(bytes.length>2500000)throw Error();
      return bytes;
    }catch{reject(422,"No se pudo preparar esta foto. Elige otra.");}
  }
  actions.read("/leads/:leadId/stories/photos/:assetId",async(req,res)=>{
    const bytes=await image(req.params.leadId,req.params.assetId);
    return res.type("image/jpeg").send(bytes);
  });
  actions.read("/stories",async(req,res)=>{
    const {leadId,before}=req.query;
    if((leadId && !validId(leadId)) || (before && !validId(before)))reject(400,"Revisa el identificador.");
    const filter={...(leadId?{leadId}:{}),...(before?{_id:{$lt:before}}:{})};
    const rows=await store.find(filter).sort({_id:-1}).limit(51).lean();
    return res.json({stories:rows.slice(0,50).map(row=>({id:String(row._id),leadId:row.leadId,
      state:row.state,withdrawnAt:row.withdrawnAt,...publicStory(row)})),
      before:rows.length>50?String(rows[49]._id):null,services:Object.keys(services),areas});
  });
  actions.post("/leads/:leadId/stories/publish",async({leadId},input)=>{
    if(!validId(leadId))reject(400,"Ficha inválida.");
    const lead=await leads.findById(leadId).select("status fullName").lean();
    if(lead?.status!=="won" || input.completed!==true)reject(409,"Verifica que la ficha esté ganada y la obra terminada.");
    if(input.permissionConfirmed!==true || input.privacyChecked!==true)
      reject(400,"Confirma el permiso del cliente para publicar y revisa la privacidad del texto y cada foto.");
    const {service,area,language,photos=[]}=input;
    if(!allowed(services,service) || !allowed(areas,area) || !["es","en"].includes(language))
      reject(400,"Elige servicio y zona de GET /stories e idioma es o en.");
    if(!Array.isArray(photos) || photos.length>3 || new Set(photos.map(p=>p?.assetId)).size!==photos.length)
      reject(400,"Elige hasta tres fotografías distintas.");
    const text=(value,min,max)=>{
      const v=typeof value==="string"?value.trim().replace(/\s+/g," "):"";
      const name=str(lead.fullName);
      if(v.length<min || v.length>max || /[<>@]|https?:|www\.|\b\d{5}\b|(?:\d[\s.()+-]*){7}|\b\d{1,5}\s+(?:[nsew]\.?\s+)?[a-z ]{2,45}\s+(?:street|st|road|rd|ave|avenue|blvd|drive|dr|lane|ln|way|place|pl)\b/i.test(v) ||
        (name.length>=5 && v.toLowerCase().includes(name)))
        reject(422,"Revisa la longitud y elimina nombres de clientes, direcciones, contactos y enlaces.");
      return v;
    };
    const title=text(input.title,10,110);
    const stem=title.normalize("NFD").replace(/[\u0300-\u036f]/g,"").toLowerCase().replace(/[^a-z0-9]+/g,"-").slice(0,70).replace(/^-|-$/g,"");
    if(!stem)reject(422,"Revisa el título.");
    const previous=await store.findOne({leadId}).sort({_id:-1}).lean();
    if(previous?.state==="published")reject(409,"Retira primero la publicación activa con su propia aprobación.");
    const slug=stem+"-"+hash([leadId,previous?._id || "",title].join("/")).slice(0,12);
    const plan={leadId,slug,url:journal+slug,title,area:areas[area],service,language,
      problem:text(input.problem,15,650),work:text(input.work,20,1200),result:text(input.result,15,480),
      completed:true,permissionConfirmed:true,privacyChecked:true,photos:[]};
    for(const p of photos){
      const alt=text(p?.alt,6,160);
      const bytes=await image(leadId,p.assetId);
      plan.photos.push({assetId:p.assetId,alt,digest:hash(bytes),
        previewUrl:METALWORKS_API_V1_PATH+"leads/"+leadId+"/stories/photos/"+p.assetId});
    }
    return plan;
  },async(req,res,auth,plan)=>{
    const images=[];
    for(const p of plan.photos){
      const bytes=await image(plan.leadId,p.assetId);
      if(hash(bytes)!==p.digest)reject(409,"Cambió la imagen. Prepara otra vista previa.");
      images.push(bytes);
    }
    let row;
    try {
      row=await store.create({...plan,images,photos:plan.photos.map(({assetId,alt,digest})=>({assetId,alt,digest})),
        state:"published",publishedAt:new Date(),actor:auth.apiKeyId});
    }catch(err){
      if(err.code===11000)reject(409,"La obra ya tiene una publicación. Consulta GET /stories.");
      throw err;
    }
    await appendActivity({req,leadId:plan.leadId,activityType:"project_published",title:"Trabajo publicado",body:plan.url});
    return res.status(201).json({id:String(row._id),published:true,url:plan.url});
  });
  actions.post("/stories/:id/unpublish",async({id})=>{
    if(!validId(id))reject(400,"Identificador inválido.");
    const row=await store.findOne({_id:id,...published}).lean();
    if(!row)reject(404,"No hay una publicación activa.");
    return {id,leadId:row.leadId,action:"unpublish",...publicStory(row)};
  },async(req,res,auth,plan)=>{
    const result=await store.updateOne({_id:plan.id,...published},
      {$set:{state:"withdrawn",withdrawnAt:new Date(),withdrawnBy:auth.apiKeyId},$unset:{images:1}});
    if(!result.modifiedCount)reject(409,"La publicación cambió.");
    await appendActivity({req,leadId:plan.leadId,activityType:"project_withdrawn",title:"Trabajo retirado",body:plan.url});
    return res.json({id:plan.id,published:false});
  });
  actions.read("/acquisition",async(req,res)=>{
    const days=Number(req.query.days ?? 28);
    if(!Number.isInteger(days) || days<1 || days>365)reject(400,"Elige entre 1 y 365 días.");
    const since=new Date(Date.now()-days*86400000);
    const data=await leads.aggregate([
      {$match:{sourceType:"website_form",createdAt:{$gte:since}}},
      {$group:{_id:{channel:{$ifNull:["$entryChannel","unmeasured"]},landing:{$ifNull:["$entryPath","unknown"]}},
        leads:{$sum:1},withEstimate:{$sum:{$cond:[{$gt:["$estimateAmount",0]},1,0]}},
        won:{$sum:{$cond:[{$eq:["$status","won"]},1,0]}}}},
      {$sort:{leads:-1,"_id.channel":1,"_id.landing":1}},
    ]);
    const reported=await leads.aggregate([
      {$match:{sourceType:"website_form",createdAt:{$gte:since},discovery:{$type:"string"}}},
      {$group:{_id:"$discovery",leads:{$sum:1},won:{$sum:{$cond:[{$eq:["$status","won"]},1,0]}}}},
    ]);
    return res.json({since,days,scope:"website_form",reported,rows:data.map(({_id,...counts})=>({..._id,...counts}))});
  });
}
