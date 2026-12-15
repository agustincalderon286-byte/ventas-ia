import test from "node:test";
import assert from "node:assert/strict";
import {fieldTools, parcelPoint, streetOf, travelPlan} from "../src/metalworks-crm/field-map.js";
import {buildMetalworksJobMapSnapshot} from "../src/metalworks-crm.js";
import {createMetalworksMessageAssistant} from "../src/metalworks-crm/message-assistant.js";
const start=Date.parse('2026-12-15T14:00:00Z');
const lead={_id:"a".repeat(24),fullName:"Demo",addressLine:"123 Example St",city:"Chicago",zipCode:"60600",status:"new"};
const appointment={...lead,nextActionAt:new Date(start+3600000),appointmentType:"estimate_visit"};
const routes={minutes:async()=>20};
test("field customers include unscheduled leads but never invent a site coordinate",()=>{
  assert.equal(buildMetalworksJobMapSnapshot([lead],"today",new Date(start)).items.length,0);
  const rows=buildMetalworksJobMapSnapshot([lead,{...lead,_id:"b".repeat(24)}],"clients").items;
  assert.equal(rows.length,2);
  assert.equal(rows[0].startsAt,"");
  assert.equal(rows[0].scheduleMode,"none");
  assert.ok(rows[0].mapPoint?.source.startsWith("city:"));
  assert.deepEqual(rows[0].mapPoint,rows[1].mapPoint);
});
test("street, city and postal area are distinct; never navigate to a ZIP alone",()=>{
  assert.equal(streetOf({location:"Chicago, IL 60615"}),null);
  assert.equal(streetOf({addressLine:"123 Example St"}),null);
  assert.equal(streetOf({location:"123 Example St, Chicago, IL 60600"}).query,"123 Example St, Chicago, IL, 60600");
});
test("only accept one matching parcel, never send owners to the map",async()=>{
  const candidate={address:lead.addressLine,city:lead.city,zipCode:lead.zipCode,lat:41.9,lon:-87.7,ownerName:'Private'};
  const match=(...candidates)=>parcelPoint(lead,{search:async()=>({candidates})});
  assert.deepEqual(await match(candidate),{lat:41.9,lng:-87.7,source:"parcel",query:streetOf(lead).query});
  assert.equal(await match(candidate,candidate),null);
  assert.equal(await match({...candidate,zipCode:'60601'}),null);
  assert.equal(await match({...candidate,address:"124 Example St"}),null);
});
test("twenty minutes driving and ten minutes of margin for a Chicago appointment",async()=>{
  const plan=await travelPlan(routes,appointment,null,start);
  assert.equal(plan.minutes,20);
  assert.equal(plan.margin,10);
  assert.match(plan.leave,/8:30/);
  assert.equal((await travelPlan(routes,appointment,null,start+55*60000)).late,true);
  assert.equal((await travelPlan(routes,lead,null,start)).scheduled,false);
  await assert.rejects(travelPlan(routes,lead,{city:'Chicago'},start));
});
test("previous customer is a real address, never a map centroid",async()=>{
  const calls=[];
  await travelPlan({minutes:async(a,b)=>{calls.push([a,b]);return 9;}},lead,{...lead,addressLine:"201 Test Dr"},start);
  assert.equal(calls.length,1);
  assert.match(calls[0][0],/201 Test Dr/);
  assert.match(calls[0][1],/123 Example St/);
});
test("field lookup requires authentication and rejects archived customers before any provider call",async()=>{
  let handler,auth=null,reads=0;
  fieldTools({leads:{findById(){reads++;return {lean:async()=>lead}}},eligible:()=>false,routes})
    .register({post(path,fn){handler=fn}},async()=>auth);
  const res={set(){},sendStatus(n){return n}};
  const req={body:{kind:"travel",id:lead._id},is:()=>true};
  await handler(req,res);
  assert.equal(reads,0);
  auth={email:'demo@example.com'};
  assert.equal(await handler(req,res),404);
  assert.equal(reads,1);
  assert.equal(await handler({...req,body:{kind:'route',id:lead._id}},res),400);
});
test("staff voice and SMS answer the next trip, avoid conflicting times and respect disabled access",async()=>{
  let calls=0,access=true;
  const rows=[appointment];
  const leads={find(){calls++;return {sort(){return this},limit(){return this},lean:async()=>rows}}};
  const tools=fieldTools({leads,visit:()=>true,routes});
  const answer=createMetalworksMessageAssistant({nextTrip:tools.nextTrip,activeActor:()=>access,key:"demo",now:()=>new Date(start)});
  const event={owner:"demo",grant:"demo",from:"+13125550100",text:"¿A qué hora tengo que salir para mi próxima cita?"};
  assert.match(await answer({...event,callId:"test"}),/20 minutos/);
  assert.match(await answer(event),/8:30/);
  rows.push(appointment);
  assert.match(await answer(event),/varias visitas/);
  access=false;
  assert.equal(await answer(event),null);
  assert.equal(calls,3);
  assert.equal(await tools.nextTrip('cancela la proxima cita por trafico','demo',new Date(start)),null);
});

test("show the Chicago date on a later departure even when the clock looks identical",async()=>{
  const tomorrow={...appointment,nextActionAt:new Date(start+25*3600000)};
  const result=await travelPlan(routes,tomorrow,null,start);
  assert.match(result.leave,/16.*8:30/);
  assert.match(result.arrival,/16.*8:50/);
});
