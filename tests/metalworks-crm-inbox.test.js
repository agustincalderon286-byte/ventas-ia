import test from "node:test";
import assert from "node:assert/strict";
import { readInbox, inboxFilters } from "../src/metalworks-crm/inbox.js";
import { zonedDayStart, matchTeamMember } from "../src/metalworks-crm/api-routes.js";

const now = new Date("2026-03-08T16:00:00Z");
const at = minutes => new Date(+now + minutes * 60000);
const ctx = { now, today:"2026-03-08", start:zonedDayStart("2026-03-08"), tomorrow:zonedDayStart("2026-03-09"),
  timeZone:"America/Chicago",base:"/api/metalworks-crm/v1",visible:l=>!l.cold,isChat:l=>l.web,appointmentType:l=>l.appointmentType };
function collection(rows) {
  return { find(query) {
    const matches=rows.filter(r=>(!query._id || r._id > query._id.$gt) && (!query.leadId || query.leadId.$in.includes(r.leadId)));
    return {select(){return this;},slice(){return this;},sort(){return this;},limit(n){this.n=n;return this;},
      async lean(){return matches.slice(0,this.n);} };
  }};
}
const run=(leads, extra={}, query={}) => readInbox({
  MetalworksLead:collection(leads.map((l,i)=>({_id:String(i).padStart(4,"0"),status:"contacted",...l}))),
  ...Object.fromEntries(["LeadAsset","CardPayment","EstimateOptions","CustomerCall","AgendaEvent","Applicant"]
    .map(k=>["Metalworks"+k,collection(extra[k]||[])])),
},inboxFilters(query,["Rigo"],matchTeamMember),ctx);

test("SMS is a review signal, last outgoing texts and already answered chats are excluded",async()=>{
  const r=await run([
    {lastSmsDirection:"in",lastSmsAt:at(-45),lastSmsText:"Gracias",status:"new"},
    {lastSmsDirection:"out",lastSmsAt:at(-5),lastCustomerSmsAt:at(-120)},
    {cold:true,lastSmsDirection:"in"},
    {web:true,conversationHistory:[{role:"user",content:"Hola",createdAt:at(-2)}]},
    {web:true,conversationHistory:[{role:"assistant",content:"Hi"}]},
    {status:"new",createdAt:at(-20)},
  ]);
  assert.deepEqual(r.items.map(i=>i.type),["sms","chat","new_lead"]);
  assert.equal(r.items[0].ageMinutes,45);
  assert.equal(r.items[0].preview,"Gracias");
  assert.equal(r.items[0].url,ctx.base+"/leads/0000/sms");
  assert.equal(r.counts.byType.call,0);
});

test("Chicago spring-forward day, work dates, ongoing events, assignments and inactive appointments",async()=>{
  const leads=[
    {nextActionAt:at(-1),appointmentType:"callback",appointmentAssignedTo:"Rigo"},
    {nextActionAt:at(1),appointmentStatus:"canceled"},
    {nextActionAt:at(-1),appointmentStatus:"completed"},
    {nextActionAt:new Date("2026-03-09T04:59:59Z"),appointmentType:"estimate_visit"},
    {nextActionAt:new Date("2026-03-09T05:00:00Z"),appointmentType:"job",status:"won",clientDocumentWorkDate:at(1440)},
    {status:"booked",clientDocumentWorkDate:at(100)},
  ];
  const extra={AgendaEvent:[{_id:1,owner:"Rigo",startsAt:at(-5),endsAt:at(30)},{_id:2,startsAt:at(-90),endsAt:at(-5)}],
    Applicant:[{_id:"c",status:"interview_scheduled",nextActionAt:at(45)}]};
  const r=await run(leads,extra);
  assert.deepEqual(r.counts.byTiming,{overdue:1,today:4,upcoming:1,unscheduled:0});
  assert.equal(r.counts.byType.job,2);
  assert.equal(r.uniqueLeads,4);
  assert.equal((await run(leads,extra,{assigned_to:"Rigoberto"})).total,2);
  assert.equal((await run(leads,extra,{assigned_to:"unassigned",timing:"today"})).total,3);
});
test("estimates, approvals, drafts and recorded balances stay distinct from actual payments",async()=>{
  const leads=[
    {status:"won",estimateApprovedAt:at(-60),estimateAmount:750,invoiceDepositAmount:50},
    {status:"won",estimateApprovedAt:at(-20),estimateAmount:50,invoiceDepositAmount:50,appointmentType:"job",nextActionAt:at(500)},
    {status:"quoted",estimateSentAt:at(-100),estimateValidUntil:at(-1440)},
    {clientDocumentType:"invoice",estimateSentAt:at(-500),estimateAmount:100},
    {status:"won",estimateAmount:1000},
    {}, {},
  ];
  const extra={CardPayment:[
    {_id:"review",leadId:"0004",status:"review",kind:"deposit",cents:4500,createdAt:at(-10)},
    {_id:"oldDraft",leadId:"0004",status:"draft",expiresAt:at(20)},
    {_id:"draft",leadId:"0005",status:"draft",expiresAt:at(5)},
    {_id:"old",leadId:"0005",status:"draft",expiresAt:at(-1)},
  ],EstimateOptions:[{leadId:"0006",deliveredAt:at(-4),draft:{validUntil:"2026-03-09"}}]};
  const r=await run(leads,extra);
  assert.equal(r.items[0].status,"review");
  assert.equal(r.counts.byType.approved,1);
  assert.equal(r.counts.byType.payment,2);
  assert.equal(r.counts.byType.estimate,2);
  assert.equal(r.items.find(i=>i.options).status,"sent");
  assert.equal(r.items.find(i=>i.leadId==="0002").status,"expired");
  assert.deepEqual(r.items.filter(i=>i.type==="balance").map(i=>i.cents),[70000,10000]);
  assert.equal((await run(leads,extra,{type:"payment"})).total,2);
});
test("only the latest call is considered and multiple audios are separate pending tasks",async()=>{
  const r=await run([{},{}],{CustomerCall:[
    {leadId:"0000",callStatus:"no-answer",createdAt:at(-60)},
    {leadId:"0000",direction:"outbound",callStatus:"completed",createdAt:at(-30)},
    {leadId:"0001",callStatus:"no-answer",receptionist:"answered",createdAt:at(-10)},
  ],LeadAsset:["awaiting_approval","pending","failed"].map((transcriptStatus,i)=>({_id:i,leadId:"0001",transcriptStatus,uploadedAt:at(-5)}))});
  assert.equal(r.uniqueLeads,1);
  assert.equal(r.items[0].status,"receptionist");
  assert.equal(r.counts.byType.transcript,3);
  assert.equal(new Set(r.items.map(i=>i.id)).size,4);
});
test("filtered totals and deterministic pagination include leads after the first database batch",async()=>{
  const leads=Array.from({length:503},()=>({lastSmsDirection:"in",lastSmsAt:at(-4)}));
  const r=await run(leads,{}, {type:"sms",offset:"500",limit:"3"});
  assert.equal(r.total,503);
  assert.deepEqual(r.items.map(i=>i.leadId),["0500","0501","0502"]);
  assert.equal(r.nextOffset,null);
});
