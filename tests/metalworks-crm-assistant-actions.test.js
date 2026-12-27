import test from "node:test";
import assert from "node:assert/strict";
import mongoose from "mongoose";
import { createAssistantActions } from "../src/metalworks-crm/assistant-actions.js";
import { registerVisitTranscriptionApproval } from "../src/metalworks-crm/visit-transcripts.js";
import { registerMetalworksEstimateOptions } from "../src/metalworks-crm/estimate-options.js";
import { registerCardPayments } from "../src/metalworks-crm/card-payments.js";
import { registerMetalworksCustomerSms } from "../src/metalworks-crm/customer-sms.js";
import { registerMetalworksCustomerCalls } from "../src/metalworks-crm/customer-calls.js";
import { registerMetalworksCrmLeadOperationRoutes } from "../src/metalworks-crm/lead-operation-routes.js";
import { registerMetalworksExpansion } from "../src/metalworks-crm/expansion-routes.js";
import { registerMetalworksCrmAgendaRoutes } from "../src/metalworks-crm/agenda-routes.js";
import { registerMetalworksPasamanosRoutes } from "../src/metalworks-crm/pasamanos-routes.js";
import { fieldTools } from "../src/metalworks-crm/field-map.js";

const leadId="a".repeat(24), assetId="b".repeat(24), id="c".repeat(24);
const lean = value => ({ select(){return this;}, sort(){return this;},limit(){return this;},lean:async()=>value });
const env = { NODE_ENV:"test", CMWF_MESSAGES_TWILIO_ACCOUNT_SID:"AC"+"a".repeat(32), CMWF_MESSAGES_TWILIO_AUTH_TOKEN:"fixture".repeat(4),
  CMWF_CUSTOMER_SMS_PHONE:"+13125550122", CMWF_CUSTOMER_CALL_FORWARD_TO:"+13125550133", CMWF_MESSAGES_PHONE:"+13125550144",
  CMWF_CUSTOMER_SMS_SERVICE_SID:"MG"+"a".repeat(32), CMWF_CUSTOMER_SMS_SEND_ENABLED:"1", CMWF_CUSTOMER_SMS_REPLY_TO_INBOUND:"1",
  OPENAI_API_KEY:"fixture" };
function setup(){
  const handlers = new Map(), docs = new Map();
  const app = {};
  for(const method of ["get","post","patch","delete","put"]) app[method]=(path,...fns)=>handlers.set(method+" "+path,fns.at(-1));
  const clock = { ms: Date.now() };
  const match = q => {
    const doc = docs.get(q._id);
    return doc && !doc.approvedAt && doc.expiresAt>q.expiresAt.$gt &&
      ["operation","keyId","actor","binding"].every(k=>q[k]===undefined || doc[k]===q[k]);
  };
  const model = {create:async row=>docs.set(row._id,row),exists:async filter=>match(filter),
    updateOne:async(filter,op)=>{
      if(!match(filter)) return {modifiedCount:0};
      Object.assign(docs.get(filter._id),op.$set);
      return {modifiedCount:1};
    }};
  const requireAuth = async(req,res)=>req.auth || (res.status(401).json({}),null);
  const actions=createAssistantActions(app,{model,requireAuth,now:()=>new Date(clock.ms)});
  async function call(path,body={},options={}){
    const method=options.method||"post";
    const handler=handlers.get(method+" /api/metalworks-crm/v1"+path);
    assert.ok(handler,path);
    const req={method:method.toUpperCase(),body:structuredClone(body),headers:{},params:{leadId,assetId,id,applicantId:id,...options.params},
      query:options.query||{},is:()=>true,auth:options.anon?null:{via:"api_key",email:"test@example.test",apiKeyId:"key1",apiKeyLabel:"Agent",...options.auth}};
    const res={code:200,status(c){this.code=c;return this;},json(v){this.body=v;return this;},set(){return this;},
      type(){return this;},send(v){this.body=v;return this;},sendStatus(c){this.code=c;return this;}};
    await handler(req,res);
    return res;
  }
  async function prepare(path,body={}){
    const r=await call(path+"/preview",body);
    assert.equal(r.code,200,JSON.stringify(r.body));
    assert.equal(r.body.executed,false);
    return {approved:true,confirm:r.body.confirm};
  }
  const lead={_id:leadId,fullName:"Sample",phone:"3125550100",email:"test@example.test",status:"new",updatedAt:new Date()};
  const shared={actions,requireAuth,mongoose,env,leads:{findById:()=>lean(lead)},appendActivity:async()=>{}};
  return { app,call,actions,prepare,docs,clock,lead,shared };
}
test("one preview binds actor, operation, current data, input, target and expiry and cannot be replayed",async()=>{
  const h=setup();
  let count=0,recipient="one";
  for(const op of ["/go","/other"]) h.actions.post(op,async()=>({recipient}),async(req,res)=>res.json({n:++count}));
  const body=await h.prepare("/go",{message:"private",qty:1});
  assert.ok(!JSON.stringify([...h.docs.values()]).includes("private"));
  assert.equal((await h.call("/go",body,{anon:true})).code,401);
  assert.equal((await h.call("/go",body,{auth:{via:"session"}})).code,403);
  assert.equal((await h.call("/go",body,{auth:{apiKeyId:"key2"}})).code,409);
  assert.equal((await h.call("/go",body,{params:{id:leadId}})).code,409);
  assert.equal((await h.call("/go",{...body,approved:"true"})).code,428);
  assert.equal((await h.call("/go",{...body,qty:2})).code,428);
  assert.equal((await h.call("/go",{approved:true,confirm:{...body.confirm,input:{qty:2}}})).code,409);
  assert.equal((await h.call("/other",body)).code,409);
  recipient="two";
  assert.equal((await h.call("/go",body)).code,409);
  recipient="one";
  assert.equal(count,0);
  const results=await Promise.all([h.call("/go",body),h.call("/go",body)]);
  assert.deepEqual(results.map(r=>r.code).sort(),[200,409]);
  const expired=await h.prepare("/go");
  h.clock.ms+=900000;
  assert.equal((await h.call("/go",expired)).code,409);
  assert.equal(count,1);
});
test("visit audio must belong to the lead and passing a token only queues a single transcription",async()=>{
  const h=setup(), path="/assets/:assetId/request-transcript";
  let runs=0;
  const audio={transcriptStatus:"awaiting_approval",fileName:"visit.m4a"};
  registerVisitTranscriptionApproval(h.app,{...h.shared,worker:{available:true,kick:()=>runs++},
    assets:{findOne:q=>lean(q.leadId===leadId?audio:null),updateOne:async(q,u)=>{
      assert.equal(q._id,assetId);assert.equal(q.leadId,leadId);Object.assign(audio,u.$set);return {modifiedCount:1};
    }}});
  assert.equal((await h.call(path+"/preview",{leadId:id})).code,404);
  const body=await h.prepare(path,{leadId});
  assert.equal(runs,0);
  assert.equal((await h.call(path,body)).code,202);
  assert.equal(audio.visitTranscriptionApprovedBy,"test@example.test");
  assert.equal((await h.call(path,body)).code,409);
  assert.equal(runs,1);
});
test("a paid or changed checkout cannot be canceled as the approved draft",async()=>{
  const h=setup(), path="/leads/:leadId/card-payments/:id/cancel";
  const p={_id:id,leadId,status:"open",cents:3500,customer:"Example",kind:"deposit"};
  const model={findOne:()=>lean({...p}),findOneAndUpdate:(filter,update)=>{
    assert.equal(filter.status,p.status);
    Object.assign(p,update.$set);
    return lean(p);
  }};
  registerCardPayments(h.app,{...h.shared,model,background:false});
  const body=await h.prepare(path);
  p.status="paid";
  assert.equal((await h.call(path,body)).code,409);
  p.status="open";
  const ok=await h.call(path,await h.prepare(path));
  assert.equal(ok.body.request.status,"cancelled");
  assert.equal(ok.body.sent,false);
});
test("preparing options does not send, a changed SMS permission stops delivery, PDF and email work",async()=>{
  const h=setup(), path="/leads/:leadId/estimate-options", send=path+"/:id/send";
  let proposal, mailed=0, sms=false;
  class Model {
    constructor(fields){Object.assign(this,fields,{_id:id});}
    async save(){proposal=this;}
    static findOne(){return lean({...proposal});}
    static async updateOne(q,u){Object.assign(proposal,u.$set);return {modifiedCount:1};}
    static find(){return lean([proposal]);}
  }
  registerMetalworksEstimateOptions(h.app,{...h.shared,model:Model,buildSnapshot:l=>({...l,projectLabel:"Fence",jobAddress:"Test",firstName:"Test"}),
    smsStatus:async()=>({canText:sms}), delivery:{send:async()=>{mailed++;return {delivered:true};}},
    createPdf:async()=>Buffer.from("mock pdf")});
  const options=["Repair","Replace"].map((title,i)=>({title,description:"Scope",items:[{description:"Work",quantity:1,unitPrice:100+i}]}));
  const save=await h.prepare(path,{options});
  assert.equal(proposal,undefined);
  const saved=await h.call(path,save);
  assert.equal(saved.code,201);
  assert.equal(saved.body.draft.options[1].totalCents,10100);
  const revision=saved.body.revision;
  const pdf=await h.call(path+"/:id/pdf/:index",{},{method:"get",params:{index:"0"},query:{revision}});
  assert.equal(pdf.body.toString(),"mock pdf");
  const body=await h.prepare(send,{revision});
  sms=true;
  assert.equal((await h.call(send,body)).code,409);
  assert.equal(mailed,0);
  sms=false;
  const result=await h.call(send,await h.prepare(send,{revision}));
  assert.equal(result.body.delivered,true);
  assert.equal(mailed,1);
  assert.equal((await h.call(send+"/preview",{revision})).code,409);
  assert.doesNotMatch(JSON.stringify((await h.call(path,{},{method:"get"})).body),/token|previewToken/);
});

test("an applicant SMS needs inbound consent, a stable recipient, a UUID and a single yes",async()=>{
  const h=setup(), path="/applicants/:applicantId/sms";
  const contact={lastInboundAt:new Date()}, sent=[];
  const models={MetalworksCustomerSmsContact:{findById:()=>lean(contact)},MetalworksCustomerSmsMessage:{
    create:async()=>{},updateOne:async()=>({matchedCount:1})}};
  registerMetalworksCustomerSms(h.app,{...h.shared,mongoose:{models,Schema:mongoose.Schema,Types:mongoose.Types},
    findApplicant:async()=>h.lead,fetchImpl:async(url,opts)=>{
      sent.push(opts.body.get("To"));return {ok:true,json:async()=>({sid:"SM"+"9".repeat(32)})};
    }});
  const data={message:"Hola",requestId:"75e4013e-5403-48af-92ac-007e1382c618"};
  const body=await h.prepare(path,data);
  contact.optedOut=true;
  assert.equal((await h.call(path,body)).code,409);
  contact.optedOut=false;
  h.lead.phone="3125550101";
  assert.equal((await h.call(path,body)).code,409);
  assert.equal(sent.length,0);
  const r=await h.call(path,await h.prepare(path,data));
  assert.equal(r.body.status,"accepted");
  assert.deepEqual(sent,["+13125550101"]);
});
test("outbound calls reach the selected staff first and require a preview of that customer",async()=>{
  const h=setup(), path="/leads/:leadId/calls/outbound";
  const attempts=[];
  registerMetalworksCustomerCalls(h.app,{...h.shared,mongoose:{Types:mongoose.Types,Schema:mongoose.Schema,models:{
    MetalworksCustomerCall:{findOne:()=>lean(null),updateOne:async()=>{}}}},
    fetchImpl:async(url,opts)=>{attempts.push(opts.body);return {ok:true,json:async()=>({sid:"CA"+"1".repeat(32)})};}});
  const body=await h.prepare(path,{staff:"daniel"});
  assert.equal(attempts.length,0);
  assert.equal((await h.call(path,body)).body.ok,true);
  assert.notEqual(attempts[0].get("To"),"+13125550100");
  assert.equal((await h.call(path,body)).code,409);
  assert.equal(attempts.length,1);
});
test("a batch approval verifies the exact list of recipients again and schedules only on yes",async()=>{
  const h=setup(), path="/campaigns/batches/:id/approve";
  const row={_id:id,status:"draft",revision:"a",requestedAt:new Date(),recipients:[{email:"one@example.test",contactId:id,state:"pending"}]};
  let sends=0;
  registerMetalworksExpansion(h.app,{...h.shared,service:{readBatch:async()=>row,approveBatch:async(i,r,actor)=>{
    assert.equal(actor,"test@example.test");sends++;return {...row, status:"scheduled"};
  }}});
  const body=await h.prepare(path,{revision:"a"});
  row.recipients[0].email="new@example.test";
  assert.equal((await h.call(path,body)).code,409);
  assert.equal(sends,0);
  const r=await h.call(path,await h.prepare(path,{revision:"a"}));
  assert.equal(r.body.batch.status,"scheduled");
  assert.equal(sends,1);
});
test("web chat and record updates reject stale previews, invalid fields and oversized imports",async()=>{
  const h=setup(), path="/leads/:leadId/live-chat-reply", record="/leads/:leadId/record";
  const lead={...h.lead,save:async()=>{},conversationHistory:[]};
  registerMetalworksCrmLeadOperationRoutes(h.app,{...h.shared,MetalworksLead:{findById:()=>Object.assign(Promise.resolve(lead),lean(lead))},
    MetalworksLeadActivity:{find:()=>lean([])},isWebsiteLiveChatLead:()=>true,normalizeStatus:v=>v,
    cleanText:v=>String(v||"").trim(),mergeConversationHistory:(a,b)=>a.concat(b),sendWebsiteLiveChatReplyPushAlert:async()=>{},
    listLeadAssets:async()=>[],cleanLead:()=>({}),cleanActivity:()=>{},normalizeLeadSourceGroup:v=>v,getLeadSourceGroup:()=>"manual"});
  assert.equal((await h.call(record+"/preview",{status:"won"})).code,400);
  lead.privateNotes="x".repeat(11999);
  assert.equal((await h.call(record+"/preview",{textThreadImport:"Hola"})).code,409);
  const stale=await h.prepare(record,{sourceGroup:"website"});
  const msg=await h.prepare(path,{message:"Hello"});
  lead.updatedAt=new Date(+lead.updatedAt+1000);
  assert.equal((await h.call(record,stale)).code,409);
  assert.equal((await h.call(path,msg)).code,409);
  assert.equal(lead.conversationHistory.length,0);
  assert.equal((await h.call(path,await h.prepare(path,{message:"Hello"}))).body.ok,true);
  assert.equal(lead.conversationHistory.length,1);
});
test("agenda events are internal, date-bound, single use and cannot invite a customer",async()=>{
  const h=setup(), path="/agenda-events", events=[];
  registerMetalworksCrmAgendaRoutes(h.app,{...h.shared,getMetalworksCrmProfile:()=>({displayName:"Test"}),
    cleanText:s=>s||"",parseCrmDatetimeInput:s=>new Date(s),normalizeAgendaEventType:()=>"internal",
    MetalworksAgendaEvent:{create:async e=>{events.push(e);return e;}},cleanAgendaEvent:e=>e});
  const body=await h.prepare(path,{title:"Taller",startsAt:"2027-01-14T14:00:00Z"});
  assert.equal(events.length,0);
  assert.equal((await h.call(path,body)).code,201);
  assert.equal(events[0].relatedLeadId,null);
  assert.equal((await h.call(path,body)).code,409);
  assert.equal(events.length,1);
});
test("map and workshop calculations do not save automatically, changing a route stops a lookup",async()=>{
  const h=setup(), path="/job-map/lookup", sheets="/pasamanos/fichas";
  h.lead.location="123 Sample St, Chicago";
  fieldTools({leads:h.shared.leads,eligible:()=>true,properties:{},routes:{}}).register(h.app,h.shared.requireAuth,h.actions);
  const body=await h.prepare(path,{id:leadId,kind:"travel"});
  h.lead.location="127 Sample St, Chicago";
  assert.equal((await h.call(path,body)).code,409);
  let saved=0;
  registerMetalworksPasamanosRoutes(h.app,{...h.shared,Ficha:{create:async f=>{saved++;return {toObject:()=>({...f,_id:id})};}}});
  assert.equal((await h.call("/pasamanos/calcular",{})).code,422);
  const data={nombre:"Example",medidas:{avance:"55",subida:"35",huellas:"5",descanso:"50"}};
  const calc=await h.call("/pasamanos/calcular",data);
  assert.equal(calc.body.ok,true);
  assert.ok(calc.body.defaults.length);
  const preview=await h.prepare(sheets,data);
  assert.equal(saved,0);
  assert.equal((await h.call(sheets,preview)).body.ficha.id,id);
  assert.equal(saved,1);
});

import { registerCustomerGrowth, receiveReview, referral } from "../src/metalworks-crm/customer-growth.js";
function growth() {
  const tools=setup();
  const {app,shared,lead}=tools;
  const sent=[],records=[],received=[],messages=new Set();
  let row=null;
  const reviews={
    findOne:()=>lean(row),findById:()=>lean(row),
    findOneAndUpdate:(_,op)=>lean(row={_id:id,...op.$set}),
    exists:q=>q.token===row?.token && !row.receivedAt,
    updateOne:async(q,op)=>{
      if(q.token && !reviews.exists(q))return {modifiedCount:0};
      Object.assign(row,op.$set);
      if(op.$unset)delete row.token;
      return {modifiedCount:1};
    }
  };
  registerCustomerGrowth(app,{...shared,visible:()=>true,normalizePhone:p=>p,
    store:{reviews,imports:{exists:q=>messages.has(q._id),create:async v=>messages.add(v._id),updateOne:async()=>{}},counts:{}},
    leads:{...shared.leads,create:async v=>records.push(v),find:q=>lean(q._id?[lead]:[]),updateOne:async()=>{}},
    appendActivity:async v=>received.push(v),
    sms:{textStatus:async()=>({canText:true}),sendDocumentText:async(to,message,options)=>{
      sent.push({to,message,options});return {ok:true};
    }},
    mail:{enabled:true,send:async({message},{email})=>{sent.push({to:email,message});return {kind:"accepted"}}}
  });
  return {...tools,reviews,sent,records,received,row:()=>row};
}
test("review requests need a yes and a completed job, hide private links and accept one response",async()=>{
  const {call,prepare,reviews,sent,row}=growth();
  const path="/leads/:leadId/reviews/request";
  assert.equal((await call(path,{channel:"sms"})).code,428);
  assert.equal((await call(path+"/preview",{channel:"sms"})).code,400);
  const body={channel:"sms",completed:true,language:"es"};
  const yes=await prepare(path,body);
  assert.equal(sent.length,0);
  assert.equal((await call(path,yes)).body.accepted,true);
  assert.equal((await call(path,yes)).code,409);
  assert.equal((await call(path+"/preview",body)).code,409);
  assert.equal(sent.length,1);
  const token=sent[0].message.split("#")[1];
  assert.equal(token.length,64);
  assert.notEqual(token,row().token);
  assert.ok(!sent[0].options.historyText.includes(token));
  const review={token,text:"Private",stars:1,consent:false};
  assert.equal(await receiveReview(reviews,{...review,photo:"a"}),400);
  assert.equal(await receiveReview(reviews,{...review,stars:6}),400);
  assert.equal(await receiveReview(reviews,review),201);
  assert.equal(await receiveReview(reviews,review),410);
  assert.equal((await call("/reviews/:id/publish/preview",{privacyChecked:true})).code,409);
});
test("a low rating may be published with permission, then removed, with separate approvals",async()=>{
  const {call,prepare,reviews,sent,row}=growth();
  const path="/leads/:leadId/reviews/request";
  const yes=await prepare(path,{channel:"email",completed:true});
  await call(path,yes);
  const token=sent[0].message.split("#")[1];
  const {default:sharp}=await import("sharp");
  const photo=await sharp({create:{width:5,height:5,channels:3,background:"white"}}).jpeg().toBuffer();
  const input={token,text:"Late",stars:1,consent:true,photo:photo.toString("base64")};
  assert.equal(await receiveReview(reviews,input),400);
  assert.equal(await receiveReview(reviews,{...input,photoConsent:true}),201);
  const publish="/reviews/:id/publish",remove="/reviews/:id/unpublish";
  assert.ok(!row().publishedAt);
  assert.equal((await call(publish+"/preview",{privacyChecked:true})).code,400);
  assert.equal((await call(publish,await prepare(publish,{privacyChecked:true,photoChecked:true}))).body.published,true);
  assert.ok(row().publishedAt);
  assert.equal((await call(remove,await prepare(remove))).body.published,false);
  assert.equal(row().publishedAt,null);
});
test("approved selected email creates or attaches once without sending or granting consent",async()=>{
  const {call,prepare,received,records,sent,lead}=growth();
  const path="/mail/import";
  const body={provider:"gmail",messageId:"message",email:lead.email,subject:"Gate",details:"Broken lock"};
  const yes=await prepare(path,body);
  assert.equal(records.length,0);
  assert.equal((await call(path,yes)).body.operation,"create");
  assert.equal(records[0].status,"new");
  assert.equal((await call(path+"/preview",body)).code,409);
  const next=await prepare(path,{...body,provider:"hostinger",leadId});
  assert.equal((await call(path,next)).body.operation,"attach");
  assert.equal(records.length,1);
  assert.equal(received.length,2);
  assert.equal(sent.length,0);
  assert.equal(referral("qr"),"qr");
  assert.equal(referral("untrusted"),"");
});

import {registerProjectJournal,acquisition} from "../src/metalworks-crm/project-journal.js";
test("session attribution distinguishes AI, search, campaign and unknown without retaining URLs",()=>{
  for(const [host,channel] of [["chatgpt.com","chatgpt"],["www.google.com","google_search"],["gemini.google.com","gemini"],
    ["www.perplexity.ai","perplexity"],["copilot.microsoft.com","copilot"],["fakechatgpt.com","referral"],["","direct_or_unknown"]]){
    assert.deepEqual(acquisition({entry:{host,path:"/handrails-chicago.html"}}),{channel,path:"/handrails-chicago.html"});
  }
  assert.equal(acquisition({entry:{source:"chatgpt.com",medium:"cpc"}}).channel,"paid_or_campaign");
  assert.equal(acquisition({entry:{path:"/?name=private",source:"chatgpt.com"}}).path,"unknown");
  assert.equal(acquisition({tracking:{gclid:"old"},entry:{host:"www.google.com"}}).channel,"google_search");
  assert.equal(acquisition({tracking:{referrer:"https://chatgpt.com/"}}).channel,"chatgpt");
});
test("public project requires completed sale, permissions, same image bytes and explicit yes, then retracts all copies",async()=>{
  const {app,shared,call,prepare,lead}=setup();
  const {default:sharp}=await import("sharp");
  const fakePhoto=color=>sharp({create:{width:6,height:6,channels:3,background:color}}).withMetadata().jpeg().toBuffer();
  let fileData=await fakePhoto("red"), row;
  const routes={}, get=app.get;
  app.get=(path,handler)=>{routes[path]=handler;get(path,handler)};
  function found(filter){
    const v=row && Object.keys(filter).every(k=>row[k]===filter[k]) ? row:null;
    return {...lean(v),select(){return v}};
  }
  const store={findOne:found,find:()=>lean(row?.state==="published"?[row]:[]),create:async v=>(row={...v,_id:id}),
    updateOne:async(q,op)=>{Object.assign(row,op.$set);delete row.images;return {modifiedCount:1}}};
  registerProjectJournal(app,{...shared,store,assets:{findOne:({leadId:l,_id:a})=>({select:async()=>
    l===leadId && a===assetId?{fileData,mimeType:"image/jpeg"}:null})}});
  async function request(path,params={}) {
    const res={set(){return this;},type(){return this;},status(n){this.code=n;return this;},sendStatus:n=>n,json:v=>v,send:v=>v};
    return routes[path]({params,query:{}},res);
  }
  const path="/leads/:leadId/stories/publish";
  const input={completed:true,permissionConfirmed:true,privacyChecked:true,area:"south",service:"gates",language:"en",
    title:"Restoring an iron gate",problem:"The gate was dragging.",work:"The hinge was realigned and welded.",result:"The gate swings freely.",
    photos:[{assetId,alt:"Gate hinge after repair"}]};
  const inspect=body=>call(path+"/preview",body);
  assert.equal((await inspect(input)).code,409);
  lead.status="won";
  for(const change of [{permissionConfirmed:false},{privacyChecked:false},{area:"Home address"},{title:"Contact 312-555-0198"},
    {title:"Contact test@example.com"},{title:"<script>alert(1)</script>"}])assert.ok((await inspect({...input,...change})).code>=400);
  assert.equal((await inspect({...input,photos:[{assetId:id,alt:"Another asset"}]})).code,404);
  const yes=await prepare(path,input);
  assert.equal(row,undefined);
  assert.equal((await call(path,input)).code,428);
  fileData=await fakePhoto("green");
  assert.equal((await call(path,yes)).code,409);
  const current=await prepare(path,input);
  const edited=structuredClone(current);edited.confirm.input.title="Different work";
  assert.equal((await call(path,edited)).code,409);
  assert.equal((await call(path,current)).code,201);
  assert.equal((await call(path,current)).code,409);
  const params={slug:row.slug,index:"0"};
  const html=await request("/work/:slug",params);
  assert.match(html,/Restoring an iron gate/);
  const feed=await request("/work/feed.json");
  assert.equal(feed.stories.length,1);
  assert.ok(html.includes('property="og:image" content="'+feed.stories[0].photos[0].url+'"'));
  assert.ok(html.includes('property="og:url" content="'+feed.stories[0].url+'"'));
  assert.match(html,/name="twitter:title" content="Restoring an iron gate"/);
  assert.match(html,/property="og:description" content="The gate swings freely\."/);
  assert.match(html,/<img src="https:\/\/www\.chicagometalworksandfencing\.com\/assets\/logo.png"/);
  for(const secret of [assetId,leadId,lead.fullName,lead.email,"key1","fileData","permissionConfirmed"]){
    assert.ok(!(html+JSON.stringify(feed)).includes(secret));
  }
  assert.equal((await sharp(await request("/work/:slug/photos/:index.jpg",params)).metadata()).exif,undefined);
  const remove="/stories/:id/unpublish";
  assert.equal((await call(remove,await prepare(remove))).body.published,false);
  assert.equal(await request("/work/:slug",params),404);
  assert.equal(await request("/work/:slug/photos/:index.jpg",params),404);
  assert.deepEqual(await request("/work/feed.json"),{stories:[]});
});
