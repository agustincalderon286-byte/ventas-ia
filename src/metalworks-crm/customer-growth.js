import { createHash, randomBytes } from "node:crypto";
import { campaignEmail, validCampaignEmail, createExpansionMail } from "./expansion-mail.js";
import { CHICAGO_DOCUMENT_EMAIL } from "./client-document.js";

const base = "/api/public/metalworks";
const site = "https://www.chicagometalworksandfencing.com";
const digest = str => createHash("sha256").update(str).digest("hex");
const idOK = id => typeof id === "string" && /^[a-f0-9]{24}$/.test(id);
const clean = value => typeof value === "string" ? value.trim() : "";
const oneLine = value => clean(value).replace(/\s+/g," ");
const day = 86400000;
export const referral = value => ["qr","share","card"].includes(value) ? value : "";
const events = ["qr","share","card","sms","email","fb","native","copy"];

function models(mongoose) {
  function model(name, fields) {
    return mongoose.models[name] || mongoose.model(name, new mongoose.Schema(fields,{versionKey:false}));
  }
  return {
    reviews:model("MetalworksCustomerReview",{
      leadId:{type:String,unique:true}, token:{type:String,select:false,index:true},
      channel:String, delivery:String, requestedAt:Date, expiresAt:Date, actor:String,
      name:String, stars:Number, text:String, consent:Boolean, photoConsent:Boolean,
      photo:{type:Buffer,select:false}, receivedAt:Date, publishedAt:Date, moderator:String,
    }),
    imports:model("MetalworksSelectedMail",{_id:String,provider:String,leadId:String,createdAt:Date,complete:Boolean}),
    counts:model("MetalworksReferralCount",{_id:String,date:String,event:String,total:Number}),
  };
}
const projection = row => ({id:String(row._id),stars:row.stars,text:row.text,name:row.name || "",
  photo:row.photoConsent===true});
const published = {consent:true,publishedAt:{$type:"date"}};
const ready = token => ({token:digest(token),expiresAt:{$gt:new Date()},receivedAt:null,
  delivery:{$in:["sending","accepted","unknown"]}});

export async function receiveReview(reviews, input) {
  const {token, stars, consent, photo, photoConsent}=input || {};
  const name=consent ? oneLine(input.name) : "";
  const text=clean(input?.text);
  if(typeof token!=="string" || !/^[a-f0-9]{64}$/.test(token))return 410;
  if(!Number.isInteger(stars) || stars<1 || stars>5 || !text || text.length>1500 || name.length>40 ||
    typeof consent!=="boolean" || (photo && (!consent || photoConsent!==true ||
    typeof photo!=="string" || photo.length>2200000)))return 400;
  if(!await reviews.exists(ready(token)))return 410;
  const fields={receivedAt:new Date(),stars,consent,name,text,photoConsent:false};
  if(photo){
    try{
      const bytes=Buffer.from(photo,"base64");
      if(bytes[0]!==255 || bytes[1]!==216)return 400;
      const {default:sharp}=await import("sharp");
      fields.photo=await sharp(bytes,{limitInputPixels:4096000}).rotate().resize(1200,1200,{fit:"inside",withoutEnlargement:true})
        .jpeg({quality:82}).toBuffer();
      fields.photoConsent=true;
    }catch{return 400}
  }
  const saved=await reviews.updateOne(ready(token),{$set:fields,$unset:{token:1}});
  return saved.modifiedCount ? 201 : 410;
}

function publicRoutes(app,{reviews,counts}) {
  const route = fn => async(req,res)=>{
    res.set("Cache-Control","no-store");
    try {return await fn(req,res)}
    catch {return res.status(503).json({error:"Unavailable"})}
  };
  app.post(base+"/reviews",route(async(req,res)=>{
    if(!req.is("application/json"))return res.sendStatus(415);
    const status=await receiveReview(reviews,req.body);
    return res.status(status).json({received:status===201});
  }));
  app.get(base+"/reviews",route(async(req,res)=>{
    const rows=await reviews.find(published).sort({receivedAt:-1}).limit(30).lean();
    return res.json({reviews:rows.map(projection)});
  }));
  app.get(base+"/reviews/:id/photo",route(async(req,res)=>{
    const row=idOK(req.params.id) && await reviews.findOne({...published,_id:req.params.id,photoConsent:true}).select("+photo").lean();
    if(!row?.photo)return res.sendStatus(404);
    return res.type("image/jpeg").send(row.photo);
  }));
  app.post(base+"/referrals",route(async(req,res)=>{
    const event=req.body?.event;
    if(!req.is("application/json") || !events.includes(event))return res.sendStatus(400);
    const date=new Date().toISOString().slice(0,10);
    await counts.updateOne({_id:date+"-"+event},{$inc:{total:1},$setOnInsert:{date,event}},{upsert:true});
    return res.sendStatus(204);
  }));
}

export function registerCustomerGrowth(app,options) {
  const {mongoose,actions,leads,sms,normalizePhone,appendActivity,visible,notify=()=>{}}=options;
  const {reject}=actions;
  const {reviews,imports,counts}=options.store || models(mongoose);
  const mail=options.mail || createExpansionMail({mongoose,env:process.env});
  publicRoutes(app,{reviews,counts});
  actions.read("/referrals",async(req,res)=>{
    const since=new Date(Date.now()-29*day);
    since.setUTCHours(0,0,0,0);
    const totals=Object.fromEntries(events.map(k=>[k,0]));
    for(const row of await counts.find({date:{$gte:since.toISOString().slice(0,10)}}).lean())
      if(events.includes(row.event))totals[row.event]+=row.total;
    const newLeads={};
    for(const code of ["qr","share","card"])newLeads[code]=await leads.countDocuments({createdAt:{$gte:since},referral:code});
    return res.json({since,totals,newLeads,card:site+"/card.html"});
  });
  actions.read("/reviews",async(req,res)=>{
    const filter={};
    if(req.query.leadId){
      if(!idOK(req.query.leadId))reject(400,"Ficha inválida.");
      filter.leadId=req.query.leadId;
    }
    if(req.query.pending==="true")Object.assign(filter,{receivedAt:{$type:"date"},consent:true,publishedAt:null});
    if(req.query.before){
      if(!idOK(req.query.before))reject(400,"Cursor inválido.");
      filter._id={$lt:req.query.before};
    }
    const rows=await reviews.find(filter).sort({_id:-1}).limit(101).lean();
    return res.json({reviews:rows.slice(0,100).map(row=>({...projection(row),leadId:row.leadId,channel:row.channel,
      delivery:row.delivery,requestedAt:row.requestedAt,expiresAt:row.expiresAt,receivedAt:row.receivedAt,
      consent:row.consent,publishedAt:row.publishedAt})),before:rows.length>100?String(rows[99]._id):null});
  });
  actions.read("/reviews/:id/photo",async(req,res)=>{
    const row=idOK(req.params.id) && await reviews.findOne({_id:req.params.id,consent:true,photoConsent:true}).select("+photo").lean();
    if(!row?.photo)reject(404,"Sin foto.");
    return res.type("image/jpeg").send(row.photo);
  });
  actions.post("/leads/:leadId/reviews/request",async({leadId},{channel,language="en",completed})=>{
    if(!idOK(leadId) || !["sms","email"].includes(channel) || !["es","en"].includes(language) || completed!==true)
      reject(400,"Confirma el trabajo terminado, canal e idioma.");
    const lead=await leads.findById(leadId).lean();
    if(!lead || !visible(lead))reject(404,"No encontré un cliente activo.");
    const prior=await reviews.findOne({leadId}).lean();
    if(prior && (prior.receivedAt || prior.expiresAt>new Date()))reject(409,"Ya hay una invitación o reseña.");
    const to=channel==="sms"?lead.phone:campaignEmail(lead.email);
    if(channel==="sms" && !(await sms?.textStatus?.(to))?.canText)reject(409,"SMS no autorizado o no disponible.");
    if(channel==="email" && (!mail.enabled || !validCampaignEmail(to) || to===CHICAGO_DOCUMENT_EMAIL))
      reject(409,"Revisa el correo del cliente y la configuración de envíos.");
    const es=language==="es";
    const message=es?"Gracias por confiar en nuestro equipo. ¿Cómo quedó el trabajo? Comparte tu opinión aquí.":
      "Thank you for choosing our crew. How did we do? Share your honest feedback here.";
    return {leadId,customer:lead.fullName,project:lead.projectType,channel,to,language,completed,message,
      notice:channel==="email"?"Incluye la dirección postal configurada del negocio y la opción de baja.":"Incluye instrucciones de baja por STOP.",
      subject:es?"¿Cómo quedó el trabajo?":"How did we do?",link:site+"/review.html"+(es?"?es":"")+"#[private]",days:30};
  },async(req,res,auth,plan)=>{
    const token=randomBytes(32).toString("hex");
    const requestedAt=new Date();
    const {leadId,channel,to,subject}=plan;
    const record={leadId,channel,actor:auth.apiKeyId,requestedAt,expiresAt:new Date(+requestedAt+30*day),
      token:digest(token),delivery:"sending"};
    let row;
    try {
      row=await reviews.findOneAndUpdate({leadId,receivedAt:null,expiresAt:{$lte:requestedAt}},
        {$set:record},{upsert:true,new:true}).lean();
    }catch(err){
      if(err.code===11000)reject(409,"La invitación ya existe.");
      throw err;
    }
    const message=plan.message+" "+plan.link.replace("[private]",token);
    let delivery="unknown";
    try{
      if(channel==="sms"){
        const sent=await sms.sendDocumentText(to,message,{leadId,actor:auth.email,agent:auth.apiKeyLabel,
          historyText:plan.message+" [enlace privado]"});
        if(sent.ok)delivery="accepted";
        else if(sent.reason==="no_consent" || sent.reason==="opted_out")delivery="skipped";
      }else{
        const sent=await mail.send({subject,message},{_id:String(row._id),email:to});
        if(["accepted","skipped"].includes(sent.kind))delivery=sent.kind;
      }
    }catch{ /* An uncertain delivery must not cause an automatic second invitation. */ }
    await reviews.updateOne({_id:row._id,requestedAt},{$set:{delivery,...(delivery==="skipped"?{expiresAt:new Date(0)}:{})}});
    await appendActivity({leadId,req,activityType:"review_requested",title:"Solicitud de reseña",body:channel+" · "+delivery});
    return res.json({id:String(row._id),delivery,accepted:delivery==="accepted"});
  });

  for(const publish of [true,false]){
    actions.post("/reviews/:id/"+(publish?"publish":"unpublish"),async({id},input)=>{
      const row=idOK(id) && await reviews.findById(id).lean();
      if(!row?.receivedAt || row.consent!==true || Boolean(row.publishedAt)===publish)
        reject(409,"Revisa el estado y el permiso del cliente.");
      if(publish && (input.privacyChecked!==true || (row.photoConsent && input.photoChecked!==true)))
        reject(400,"Revisa los datos personales y la foto antes de publicar.");
      return {...projection(row),leadId:row.leadId,publish,receivedAt:row.receivedAt,publishedAt:row.publishedAt};
    },async(req,res,auth,plan)=>{
      const result=await reviews.updateOne({_id:plan.id,consent:true,receivedAt:plan.receivedAt,publishedAt:plan.publishedAt || null},
        {$set:{publishedAt:publish?new Date():null,moderator:auth.apiKeyId}});
      if(!result.modifiedCount)reject(409,"La reseña cambió.");
      await appendActivity({leadId:plan.leadId,req,activityType:"review_visibility",title:publish?"Reseña publicada":"Reseña retirada"});
      return res.json({id:plan.id,published:publish});
    });
  }

  actions.post("/mail/import",async(_,input)=>{
    const {provider,leadId}=input;
    const messageId=clean(input.messageId);
    const email=campaignEmail(clean(input.email));
    const subject=oneLine(input.subject), details=clean(input.details);
    const phone=normalizePhone(clean(input.phone));
    if(!["gmail","hostinger"].includes(provider) || !messageId || messageId.length>400 ||
       typeof input.email!=="string" || !validCampaignEmail(email) || email===CHICAGO_DOCUMENT_EMAIL ||
       !details || details.length>3500 || subject.length>200 || (input.phone && phone.length!==10) ||
       (leadId && !idOK(leadId)))reject(400,"Revisa el mensaje seleccionado, el remitente y los datos del trabajo.");
    const key=digest(provider+"\n"+messageId);
    if(await imports.exists({_id:key}))reject(409,"Este mensaje ya se procesó o está en curso.");
    const query={$or:[{email:{$regex:"^"+email.replace(/[.*+?^${}()|[\]\\]/g,"\\$&")+"$",$options:"i"}}]};
    if(phone)query.$or.push({phone});
    if(leadId)query._id=leadId;
    const matches=await leads.find(query).sort({updatedAt:-1}).limit(2).lean();
    if(matches.length>1 || (leadId && !matches.length))reject(409,"Selecciona una ficha que coincida con el remitente.");
    const lead=matches[0];
    if(lead && (!visible(lead) || (lead.email && campaignEmail(lead.email)!==email) ||
        (phone && lead.phone && phone!==lead.phone)))reject(409,"Revisa el contacto y el estado de la ficha.");
    return {key,provider,email,phone,subject,details,fullName:oneLine(input.fullName).slice(0,120) || email,
      projectType:oneLine(input.projectType).slice(0,140) || subject || "Email",leadId:lead?String(lead._id):null,
      existingName:lead?.fullName,operation:lead?"attach":"create",sendsNothing:true};
  },async(req,res,auth,plan)=>{
    const {key,provider,email,phone,subject,details,fullName,projectType}=plan;
    const createdAt=new Date();
    const leadId=plan.leadId || String(new mongoose.Types.ObjectId());
    try{await imports.create({_id:key,leadId,provider,createdAt,complete:false})}
    catch(err){if(err.code===11000)reject(409,"Correo ya procesado.");throw err}
    if(!plan.leadId)await leads.create({_id:leadId,fullName,email,phone,phoneDisplay:phone,projectType,details,
      status:"new",sourceType:"email_import",sourceExternalSystem:provider,sourceExternalId:key,createdAt,updatedAt:createdAt});
    await appendActivity({leadId,req,activityType:"email_import",title:provider+" · "+(subject || "Nuevo trabajo"),
      body:details,externalEventKey:"mail-"+key,meta:{provider,email,details,projectType}});
    if(plan.leadId)await leads.updateOne({_id:leadId},{$set:{updatedAt:createdAt}});
    await imports.updateOne({_id:key},{$set:{complete:true}});
    notify();
    return res.json({leadId,operation:plan.operation,provider});
  });
}
