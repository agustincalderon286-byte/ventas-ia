import assert from "node:assert/strict";
import test from "node:test";
import { registerCardPayments, paymentTerms } from "../src/metalworks-crm/card-payments.js";
import { registerMetalworksEstimateApproval } from "../src/metalworks-crm/estimate-approval.js";
import { buildMetalworksClientDocumentSnapshot as buildSnapshot } from "../src/metalworks-crm.js";
import { METALWORKS_CRM_ORIGIN as origin } from "../src/metalworks-crm/origin.js";

const leadId = "1234567890abcdef12345678";
const base = "/api/metalworks-crm/leads/:leadId/card-payments";
const documentPath = "/chicago-metalworks/estimate/:token";
const checkout = "/chicago-metalworks/card/:token";
const deposit = { kind: "deposit", amount: "100.25", channel: "email" };

function collection() {
  const items = new Map();
  const match = (doc, query) => Object.entries(query).every(([key,v]) => {
    if (key === "$or") return v.some(q => match(doc, q));
    if (v instanceof Date) return +doc[key] === +v;
    if (v && typeof v === "object") {
      if ("$in" in v) return v.$in.includes(doc[key]);
      if ("$ne" in v) return Array.isArray(doc[key]) ? !doc[key].includes(v.$ne) : doc[key] != v.$ne;
      if ("$lt" in v) return doc[key] < v.$lt;
      if ("$lte" in v) return doc[key] <= v.$lte;
      if ("$gt" in v) return doc[key] > v.$gt;
    }
    return doc[key] == v;
  });
  const rows = q => [...items.values()].filter(d => match(d,q));
  const read = f => ({ select() {return this;}, sort(){return this;}, limit(){return this;}, lean:async()=>structuredClone(f()) });
  const apply = (doc, op) => {
    if (!doc) return null;
    if (op.$set?.activeLead && rows({activeLead: op.$set.activeLead}).length) throw Object.assign(Error(), {code:11000});
    Object.assign(doc,op.$set);
    for (const k in op.$unset) delete doc[k];
    for (const k in op.$inc) doc[k] = (doc[k] || 0) + op.$inc[k];
    for (const k in op.$addToSet) (doc[k] ||= []).push(op.$addToSet[k]);
    return doc;
  };
  return { items, init: async()=>{}, findById:id=>read(()=>items.get(id)), findOne:q=>read(()=>rows(q)[0]),
    find:q=>read(()=>rows(q)), exists:async q=>!!rows(q).length,
    create:async doc=>{items.set(doc._id,structuredClone(doc));return doc;},
    updateOne:async(q,op)=>({ modifiedCount:Number(!!apply(rows(q)[0],op)) }),
    updateMany:async(q,op)=>rows(q).forEach(d=>apply(d,op)),
    findOneAndUpdate:(q,op)=>read(()=>apply(rows(q)[0],op)) };
}
function setup(type = "invoice") {
  const routes = {}, leads = collection(), model = collection(), docs = collection();
  const messages = [], events = [], sessions = [];
  const lead = { _id:leadId, fullName:"Test Example", phoneDisplay:"(312) 555-0100", email:"client@example.test",
    projectType:"Gate", clientDocumentDescription:"Repair gate.", estimateAmount:500.50, invoiceDepositAmount:50, clientDocumentType:type };
  leads.items.set(leadId,lead);
  const app = {};
  for (const method of ["post","get"]) app[method] = (paths,...handlers) => {
    for (const path of [paths].flat()) routes[method+path] = handlers.at(-1);
  };
  const settings = { allow:true, account:"acct_1Ur85P9zwn7TJ05g", sent:true, clock:new Date() };
  const now = ()=>settings.clock;
  const approvals = registerMetalworksEstimateApproval(app, { model:docs, leads, now, paymentView:(...args)=>card.display(...args) });
  const client = {
    checkout:{sessions:{
      list:async (params,options)=>{
        if (options.stripeAccount !== settings.account) throw Error("Unexpected merchant");
        assert.equal(params.created.lt,1);
        return {object:"list",data:[]};
      },
      create: async config=>{
        const price=config.line_items[0].price_data;
        const s={...config,id:"cs_"+sessions.length,amount_total:price.unit_amount,currency:price.currency,
          status:"open",payment_status:"unpaid",url:"https://checkout.stripe.com/mock",livemode:true};
        sessions.push(s);
        return s;
      },
      retrieve:async id=>sessions.find(s=>s.id===id),
      expire:async id=>Object.assign(sessions.find(s=>s.id===id),{status:"expired"}),
    }},
  };
  const card = registerCardPayments(app,{ model,leads,client,approvals,buildSnapshot,background:false,now,
    env:{CMWF_STRIPE_SECRET_KEY:"rk_live_"+"fixture",CMWF_DOCUMENT_MAIL_TOKEN:"demo"},
    requireAuth:async req=>req.auth, verifyPassword:async(req,email,password)=>password==="staff",
    appendActivity:async event=>events.push(event),
    delivery:{send:async({message})=>{messages.push(message.text);return {delivered:settings.sent};},
      sendText:async({deliver})=>({delivered:(await deliver()).ok})},
    sms:{textStatus:async()=>({canText:settings.allow}),sendDocumentText:async(phone,text)=>{messages.push(text);return {ok:true};}},
  });
  const call = async (route,body={},args={})=>{
    const res={code:200,status(c){this.code=c;return this;},set(){return this;},type(){return this;},
      send(b){this.body=b;return this;},sendStatus(c){this.code=c;},json(b){this.body=b;},redirect(c,url){this.code=c;this.url=url;}};
    const token=messages.at(-1)?.split("/").at(-1);
    await routes[route]({params:{leadId,token,id:body.confirm?.id,action:"approve",...args.params},body,query:{},
      auth:args.api?{via:"api_key",email:"owner@example.test",apiKeyId:args.key||"api",apiKeyLabel:args.label||"Muse"}:{email:"staff@example.test",session:{}},
      headers:{origin:args.origin||origin},is:()=>args.json!==false},res);
    return res;
  };
  const draft = async(body=deposit)=>(await call("post"+base.replace("/leads","/v1/leads"),body,{api:true})).body.draft;
  const send = (p,opts={})=>call("post"+base+"/:id/:action",{confirm:p,password:"staff"},opts);
  return {lead,settings,events,sessions,messages,model,card,call,draft,send,checkout:()=>call("post"+checkout)};
}

test("amounts use cents, subtract prior collections and reject unsafe proposals",()=>{
  const s=buildSnapshot(setup().lead);
  assert.equal(paymentTerms(s,"balance",null,"email").cents,45050);
  for (const v of [-1,0,0.49,"12.341",451,"1e2",NaN]) assert.throws(()=>paymentTerms(s,"deposit",v,"sms"));
  assert.throws(()=>paymentTerms(s,"balance",45,"sms"));
  assert.throws(()=>paymentTerms(s,"balance",null,"both"));
});
test("assistant draft has no payment URL. Web approval requires human credentials, same origin and unchanged terms",async()=>{
  const h=setup(), p=await h.draft();
  assert.equal(p.status,"draft");assert.doesNotMatch(JSON.stringify(p),/https:|sessionId|linkId/);
  assert.equal((await h.send(p,{api:true})).code,403);
  assert.equal((await h.send(p,{origin:"https://untrusted.example"})).code,403);
  assert.equal((await h.call("post"+base+"/:id/:action",{confirm:p})).code,403);
  for (const change of [{cents:1},{channel:"sms"},{destination:"bad@example.test"}]) assert.equal((await h.send({...p,...change})).code,409);
  h.lead.email="new@example.test";
  assert.equal((await h.send(p)).code,409);
  assert.equal(h.messages.length,0);assert.equal(h.sessions.length,0);
});
test("approval cannot fall back to another channel or use a different Stripe account",async()=>{
  const h=setup();const p=await h.draft({...deposit,channel:"sms"});h.settings.allow=false;
  assert.equal((await h.send(p)).code,409);assert.equal(h.messages.length,0);
  const b=setup();b.settings.account="wrong";
  assert.equal((await b.send(await b.draft())).code,503);assert.equal(b.messages.length,0);
});
test("estimate deposit requires acceptance and one authorized delivery. Return, worker and duplicate events credit once",async()=>{
  const h=setup("estimate"), p=await h.draft();
  const res=await Promise.all([h.send(p),h.send(p)]);
  assert.deepEqual(res.map(r=>r.code).sort(),[200,409]);
  assert.equal(h.messages.length,1);assert.ok(h.messages[0].includes(origin));
  assert.match((await h.call("get"+documentPath)).body,/after approval/);
  assert.equal((await h.checkout()).code,409);
  const accepted=await h.call("post"+documentPath);
  assert.match(accepted.body,/Pay Deposit · \$100.25/);
  assert.equal(h.sessions.length,0);
  assert.equal((await h.checkout()).code,303);assert.equal((await h.checkout()).code,303);assert.equal(h.sessions.length,1);
  const session=h.sessions[0];assert.equal(session.amount_total,10025);
  await h.card.checkOutstanding();assert.equal(h.lead.invoiceDepositAmount,50);
  Object.assign(session,{status:"complete",payment_status:"paid",payment_intent:"pi_test"});
  const copy=structuredClone(h.model.items.get(p.id));
  await assert.rejects(h.card.reconcile(copy,{...session,amount_total:99}));
  await Promise.all([h.card.reconcile(copy,session),h.card.reconcile(copy,session)]);
  assert.equal(h.lead.invoiceDepositAmount,150.25);assert.equal(h.lead.stripeCollectedCents,10025);
  assert.equal(h.model.items.get(p.id).status,"paid");
  assert.equal((await h.checkout()).code,409);
  assert.match((await h.call("get"+documentPath)).body,/Payment received/);
  assert.equal((await h.draft({kind:"balance",channel:"sms"})).cents,35025);
});
test("invoice pays only remaining balance, ignores caller amount, and expires open checkout on cancellation",async()=>{
  const h=setup(),p=await h.draft({kind:"balance",channel:"sms"});
  assert.equal((await h.send(p)).code,200);
  assert.match(h.messages[0],/Balance \$450.50/);
  assert.match((await h.call("get"+documentPath.replace("estimate","invoice"))).body,/Pay Balance/);
  assert.equal((await h.call("post"+checkout,{amount:1})).code,303);
  assert.equal(h.sessions[0].amount_total,45050);
  assert.equal((await h.send(p,{params:{action:"cancel"}})).code,200);
  assert.equal(h.sessions[0].status,"expired");assert.equal((await h.checkout()).code,409);
});
test("stale documents, failures and expired drafts never become payable",async()=>{
  for (const mode of ["delivery","stale","expired"]) {
    const h=setup(),p=await h.draft();
    if(mode==="delivery") h.settings.sent=false;
    if(mode==="expired") h.settings.clock=new Date(+h.settings.clock+86401000);
    const r=await h.send(p);
    assert.equal(r.code,mode==="delivery"?502:mode==="expired"?409:200);
    if(mode==="stale") h.lead.invoiceDepositAmount=300;
    assert.equal((await h.checkout()).code,409);assert.equal(h.sessions.length,0);
  }
});
test("an old expired session cannot invalidate a newer checkout for the same document", async()=>{
  const h=setup(), p=await h.draft();
  await h.send(p);
  await h.checkout();
  const copy=structuredClone(h.model.items.get(p.id));
  h.sessions[0].status="expired";
  await h.card.checkOutstanding();
  h.settings.clock=new Date(+h.settings.clock+1);
  assert.equal((await h.checkout()).code,303);
  await h.card.reconcile(copy,h.sessions[0]);
  assert.equal(h.model.items.get(p.id).sessionId,h.sessions[1].id);
  assert.equal(h.model.items.get(p.id).status,"checkout");
});
test("if collections change externally during checkout, confirmed funds are flagged without double credit",async()=>{
  const h=setup(),p=await h.draft();
  await h.send(p);await h.checkout();
  h.lead.invoiceDepositAmount=120;
  Object.assign(h.sessions[0],{status:"complete",payment_status:"paid",payment_intent:"pi_test"});
  await h.card.checkOutstanding();
  assert.equal(h.model.items.get(p.id).status,"review");
  assert.equal(h.lead.invoiceDepositAmount,120);
  assert.ok(await h.card.isActive(leadId));
  assert.equal((await h.checkout()).code,409);
});

const v1 = base.replace("/leads","/v1/leads");
const prepare = async (h, terms=deposit, opts={}) => (await h.call("post"+v1,terms,{api:true,...opts})).body;
const submit = (h,confirm,opts={},body={}) => h.call("post"+v1+"/:id/send",{approved:true,confirm,...body},{api:true,...opts});

test("any authenticated assistant can report a yes, sending exactly one document and link with no password",async()=>{
  for (const [label,terms] of [["Sebastián",deposit],["Goku Blue",{kind:"balance",channel:"sms"}],["Daniel AI",{...deposit,channel:"sms"}]]) {
    const h=setup(), opts={label,key:"key-"+label}, preview=await prepare(h,terms,opts);
    const {confirm,draft,question}=preview;
    assert.equal(preview.sent,false);
    assert.equal(preview.sendPath,v1.replace(":leadId",leadId)+"/"+draft.id+"/send");
    assert.equal(+draft.expiresAt-Number(h.settings.clock),900000);
    for (const detail of [draft.customer,draft.project,draft.reference,draft.destination,terms.kind==="balance"?"$450.50":"$100.25",terms.channel==="sms"?"SMS":"correo","$50.00"])
      assert.ok(question.includes(detail));
    assert.equal(h.messages.length,0);
    const history=(await h.call("get"+v1,{},{api:true})).body;
    assert.ok(confirm.previewToken);
    assert.doesNotMatch(JSON.stringify(history),/previewToken|previewHash|draftKeyId/);
    assert.ok(!JSON.stringify([history,h.events,[...h.model.items.values()]]).includes(confirm.previewToken));
    const responses=await Promise.all([submit(h,confirm,opts),submit(h,confirm,opts)]);
    assert.deepEqual(responses.map(r=>r.code).sort(),[200,409]);
    const result=responses.find(r=>r.code===200).body;
    assert.equal(result.sent,true);
    assert.equal(result.delivered,true);
    assert.equal(result.request.status,"open");
    assert.equal(result.request.approvedVia,"api_key");
    assert.equal(result.request.approvedKeyLabel,label);
    assert.equal(h.events.at(-1).meta.approvedKeyLabel,label);
    assert.doesNotMatch(JSON.stringify([result,preview]),/https:|sessionId|linkId/);
    assert.equal((await submit(h,confirm,opts)).code,409);
    assert.equal(h.messages.length,1);
    assert.ok(h.messages[0].includes(origin));
    assert.equal(h.sessions.length,0);
  }
});
test("API requires an explicit yes for the same key, lead, request, recipient, amount and current preview",async()=>{
  const h=setup();
  assert.equal((await h.call("post"+v1,{...deposit,approved:true},{api:true})).code,400);
  const {confirm}=await prepare(h);
  const other=await prepare(h);
  for(const approved of [false,"true",undefined,1]) assert.equal((await submit(h,confirm,{},{approved})).code,428);
  for(const opts of [{key:"other"},{api:false},{json:false}]) assert.equal((await submit(h,confirm,opts)).code,403);
  assert.equal((await submit(h,confirm,{params:{leadId:"a".repeat(24)}})).code,404);
  assert.equal((await submit(h,confirm,{params:{id:other.draft.id}})).code,409);
  assert.equal((await submit(h,confirm,{},{amount:100})).code,409);
  for(const change of [{previewToken:other.confirm.previewToken},{previewToken:undefined},{amount:1}])
    assert.equal((await submit(h,{...confirm,...change})).code,428);
  for(const change of [{channel:"sms"},{cents:1},{total:123},{kind:"balance"},{destination:"new@example.test"},{customer:"Other"},{reference:"ABC"}])
    assert.equal((await submit(h,{...confirm,...change})).code,409);
  h.settings.clock=new Date(+h.settings.clock+900000);
  assert.equal((await submit(h,confirm)).code,409);
  assert.equal(h.messages.length,0);
});
test("API rechecks consent, changed documents, cancellations and delivery failure before reporting success",async()=>{
  for (const reason of ["consent","change","cancel","failure"]) {
    const h=setup("estimate"),{draft,confirm}=await prepare(h,reason==="failure"?deposit:{...deposit,channel:"sms"});
    if(reason==="consent") h.settings.allow=false;
    if(reason==="change") h.lead.clientDocumentDescription="New work";
    if(reason==="cancel") await h.send(draft,{params:{action:"cancel"}});
    if(reason==="failure") h.settings.sent=false;
    const r=await submit(h,confirm);
    assert.equal(r.code,reason==="failure"?502:409);
    assert.ok(!r.body.delivered);
    assert.equal(h.messages.length,reason==="failure"?1:0);
    assert.equal(h.sessions.length,0);
  }
});
