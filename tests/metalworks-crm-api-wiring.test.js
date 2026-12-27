import test from "node:test";
import assert from "node:assert/strict";
import os from "node:os";

import mongoose from "mongoose";
import { createMetalworksApiKeyToken, hashMetalworksApiKey } from "../src/metalworks-crm/api-keys.js";

// Registers the whole CRM on a fake app (no database) to check how the API is wired in.

function fakeApp() {
  const routes = [];
  const app = { locals: {}, set() {}, use() {} };
  for (const method of ["get", "post", "patch", "put", "delete", "all"]) {
    app[method] = (path, ...handlers) => {
      for (const item of [].concat(path)) {
        routes.push({ method, path: item, handler: handlers[handlers.length - 1] });
      }
    };
  }
  return { app, routes };
}

function fakeResponse() {
  return {
    statusCode: 200,
    headers: {},
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    set(name, value) {
      this.headers[name] = value;
      return this;
    },
    json(body) {
      this.body = body;
      return this;
    },
    type() {
      return this;
    },
    send(body) {
      this.body = body;
      return this;
    },
  };
}

test("the CRM registers the API and keeps keys away from the screen routes", async (t) => {
  const previousPassword = process.env.METALWORKS_CRM_PASSWORD;
  process.env.METALWORKS_CRM_PASSWORD = "test-only-password";
  mongoose.set("bufferCommands", false);
  t.after(() => {
    if (previousPassword === undefined) delete process.env.METALWORKS_CRM_PASSWORD;
    else process.env.METALWORKS_CRM_PASSWORD = previousPassword;
    mongoose.set("bufferCommands", true);
  });

  const { registerMetalworksCrm } = await import("../src/metalworks-crm.js");
  const { app, routes } = fakeApp();
  registerMetalworksCrm(app, { mongoose, publicDir: os.tmpdir(), privateDir: os.tmpdir() });

  const find = (method, path) => routes.find((route) => route.method === method && route.path === path);

  for (const [method, path] of [
    ["get", "/api/metalworks-crm/v1/leads"],
    ["get", "/api/metalworks-crm/v1/leads/:leadId"],
    ["post", "/api/metalworks-crm/v1/leads"],
    ["patch", "/api/metalworks-crm/v1/leads/:leadId"],
    ["post", "/api/metalworks-crm/v1/leads/:leadId/notes"],
    ["get", "/api/metalworks-crm/v1/leads/:leadId/document"],
    ["post", "/api/metalworks-crm/v1/leads/:leadId/document/send"],
    ["get", "/api/metalworks-crm/v1/agenda"],
    ["get", "/api/metalworks-crm/v1/inbox"],
    ...["/job-map","/leads/:leadId/calls/:callId/audio","/pasamanos/campos","/pasamanos/fichas",
      "/pasamanos/fichas/:fichaId","/pasamanos/fichas/:fichaId/plano.pdf","/pasamanos/fichas/:fichaId/despiece.csv",
      "/pasamanos/fichas/:fichaId/modelo.json","/leads/:leadId/estimate-options","/leads/:leadId/estimate-options/:id/pdf/:index"]
      .map(p=>["get","/api/metalworks-crm/v1"+p]),
    ["post","/api/metalworks-crm/v1/pasamanos/calcular"],
    ...["/leads/:leadId/card-payments/:id/cancel","/assets/:assetId/request-transcript","/leads/:leadId/estimate-options",
      "/leads/:leadId/estimate-options/:id/send","/leads/:leadId/live-chat-reply","/leads/:leadId/record",
      "/leads/:leadId/calls/outbound","/applicants/:applicantId/sms","/campaigns/batches/:id/approve",
      "/agenda-events","/job-map/lookup","/pasamanos/fichas"].flatMap(p=>["","/preview"].map(end=>["post","/api/metalworks-crm/v1"+p+end])),
    ["get", "/api/metalworks-crm/v1/metrics"],
    ["get", "/api/metalworks-crm/v1/guide"],
    ["get", "/api/metalworks-crm/v1/internal-costs/catalog"],
    ["get", "/api/metalworks-crm/v1/internal-costs/jobs/:leadId"],
    ["post", "/api/metalworks-crm/v1/internal-costs/catalog/preview"],
    ["post", "/api/metalworks-crm/v1/internal-costs/jobs/:leadId/preview"],
    ["post", "/api/metalworks-crm/v1/internal-costs/confirm"],
    ["get", "/api/metalworks-crm/v1/campaigns"],
    ["get", "/api/metalworks-crm/v1/campaigns/contacts/:id"],
    ["post", "/api/metalworks-crm/v1/campaigns/contacts"],
    ["patch", "/api/metalworks-crm/v1/campaigns/contacts/:id"],
    ["post", "/api/metalworks-crm/v1/campaigns/contacts/:id/replies"],
    ["post", "/api/metalworks-crm/v1/campaigns/batches"],
    ["post", "/api/metalworks-crm/campanas/lotes/:id/aprobar"],
    ["get", "/api/metalworks-crm/v1/team/sms"],
    ["post", "/api/metalworks-crm/v1/team/sms"],
    ["post", "/api/metalworks-crm/v1/leads/:leadId/customer-sms"],
    ["get", "/api/metalworks-crm/v1/applicants"],
    ["get", "/api/metalworks-crm/v1/applicants/:applicantId"],
    ["post", "/api/metalworks-crm/v1/applicants"],
    ["patch", "/api/metalworks-crm/v1/applicants/:applicantId"],
    ["post", "/api/metalworks-crm/v1/applicants/:applicantId/notes"],
    ["post", "/api/metalworks-crm/api-keys"],
  ]) {
    assert.ok(find(method, path), `${method.toUpperCase()} ${path} is registered`);
  }

  assert.equal(routes.some((route) => route.method === "delete" && route.path.includes("/v1/")), false);

  // Express stops at the first match, so a /v1 route added after the 404 catch-all is never reached.
  const catchAll = routes.findIndex((route) => route.method === "all" && route.path === "/api/metalworks-crm/v1/*");
  assert.ok(catchAll > 0, "the /v1 catch-all is registered");
  const late = routes.slice(catchAll + 1).filter((route) => String(route.path).startsWith("/api/metalworks-crm/v1"));
  assert.deepEqual(late.map((route) => `${route.method.toUpperCase()} ${route.path}`), [], "every /v1 route comes before the catch-all");

  // A key on a screen route (the dashboard, delete, key creation) is refused before any lookup.
  for (const [method, path] of [
    ["get", "/api/metalworks-crm/dashboard"],
    ["get", "/api/metalworks-crm/internal-costs/catalog"],
    ["delete", "/api/metalworks-crm/leads/:leadId"],
    ["get", "/api/metalworks-crm/campanas"],
    ["post", "/api/metalworks-crm/api-keys"],
  ]) {
    const res = fakeResponse();
    await find(method, path).handler(
      {
        headers: { authorization: "Bearer cmw_example" },
        originalUrl: path.replace(":leadId", "64b000000000000000000001"),
        params: { leadId: "64b000000000000000000001" },
        query: {},
        body: {},
        cookies: {},
      },
      res,
    );
    assert.equal(res.statusCode, 403, `${method.toUpperCase()} ${path} refuses API keys`);
    assert.equal(res.body.code, "api_key_wrong_path");
  }

  const guide = fakeResponse();
  await find("get", "/api/metalworks-crm/v1/guide").handler({ headers: {} }, guide);
  assert.match(guide.body, /Dirección base/);
  for (const endpoint of ["GET /master-context", "PUT /master-context/base", "POST /master-context/entries", "GET /master-context/history", "GET /campaigns", "GET /campaigns/contacts/{id}"]) {
    assert.ok(guide.body.includes(`\`${endpoint}\``), `guide documents ${endpoint}`);
  }
});

// Exercise the registered routes and real key authentication. Only the Mongo
// collections are replaced, so queries and inserts still go through Mongoose.
async function masterContextApi(t) {
  const env = { METALWORKS_CRM_PASSWORD: "test-only", METALWORKS_CRM_ALLOWED_EMAILS: "writer@example.test,editor@example.test" };
  for (const [key, value] of Object.entries(env)) {
    const previous = process.env[key];
    process.env[key] = value;
    t.after(() => {
      if (previous === undefined) delete process.env[key];
      else process.env[key] = previous;
    });
  }
  const { registerMetalworksCrm } = await import("../src/metalworks-crm.js");
  const { app, routes } = fakeApp();
  registerMetalworksCrm(app, { mongoose, publicDir: os.tmpdir(), privateDir: os.tmpdir() });
  const tokens = [createMetalworksApiKeyToken(), createMetalworksApiKeyToken()];
  const owners = env.METALWORKS_CRM_ALLOWED_EMAILS.split(",");
  const keys = owners.map((ownerEmail, i) => ({
    _id: new mongoose.Types.ObjectId(), ownerEmail, label: `Equipo ${i + 1}`,
    keyHash: hashMetalworksApiKey(tokens[i]), lastUsedAt: new Date(),
  }));
  t.mock.method(mongoose.models.MetalworksCrmApiKey.collection, "findOne", async ({ keyHash }) =>
    keys.find((key) => key.keyHash === keyHash) ?? null);
  const collection = mongoose.models.MetalworksMasterContextRevision.collection;
  const rows = [];
  function select(filter, options) {
    return rows.filter((row) => !filter.kind || row.kind === filter.kind)
      .sort((a, b) => (a._id - b._id) * options.sort._id);
  }
  t.mock.method(collection, "findOne", async (filter, options) => select(filter, options)[0] ?? null);
  t.mock.method(collection, "find", (filter, options) => ({ toArray: async () => select(filter, options) }));
  t.mock.method(collection, "insertOne", async (row) => {
    if (rows.some((other) => other._id === row._id)) {
      throw Object.assign(new Error("Duplicate _id"), { code: 11000 });
    }
    rows.push(row);
    return { acknowledged: true, insertedId: row._id };
  });
  async function request(method, suffix, body, user = 0) {
    const originalUrl = `/api/metalworks-crm/v1/master-context${suffix}`;
    const route = routes.find((route) => route.method === method && route.path === originalUrl);
    const res = fakeResponse();
    const headers = tokens[user] ? { authorization: `Bearer ${tokens[user]}` } : {};
    await route.handler({ originalUrl, headers, body }, res);
    return res;
  }
  const authors = keys.map(({ _id, ownerEmail, label }) => ({
    email: ownerEmail, apiKeyId: String(_id), apiKeyLabel: label,
  }));
  async function inbox(query = {}, user = 0, resource = "inbox") {
    const originalUrl = "/api/metalworks-crm/v1/" + resource;
    const route = routes.find(r => r.method === "get" && [].concat(r.path).includes(originalUrl));
    const headers = tokens[user] ? { authorization: "Bearer " + tokens[user] } : {};
    const res = fakeResponse();
    await route.handler({ originalUrl, headers, query, cookies: {} }, res);
    return res;
  }
  async function operation(path, body, user = 0) {
    const originalUrl = "/api/metalworks-crm/v1" + path;
    const route = routes.find(r => r.method === "post" && r.path === originalUrl);
    const res = fakeResponse();
    const headers = tokens[user] ? { authorization: "Bearer " + tokens[user] } : {};
    await route.handler({ method:"POST", originalUrl, headers, is:()=>true, body, cookies:{}, params:{}, query:{} },res);
    return res;
  }
  return { request, authors, inbox, operation, keys };
}

test("master context requires an API key on all four routes", async (t) => {
  const { request } = await masterContextApi(t);
  for (const [method, suffix] of [["get", ""], ["get", "/history"], ["put", "/base"], ["post", "/entries"]]) {
    const res = await request(method, suffix, {}, -1);
    assert.equal(res.statusCode, 401);
    assert.equal(res.body.code, "api_key_required");
  }
});

test("master context preserves the base, records the authenticated author and renders Markdown in order", async (t) => {
  const { request, authors } = await masterContextApi(t);
  const initial = await request("get", "");
  assert.equal(initial.statusCode, 200);
  assert.deepEqual(initial.body, {
    version: 0, updatedAt: null, updatedBy: null, content: "", entriesCount: 0, baseSeeded: false,
  });
  const content = "# Manual\n\n" + "á".repeat(51_200) + "\n";
  const seed = await request("put", "/base", { content, author: "inventado" });
  assert.equal(seed.statusCode, 201);
  assert.equal(seed.body.version, 1);
  assert.deepEqual(seed.body.updatedBy, authors[0]);
  const repeat = await request("put", "/base", { content: "Reemplazo" });
  assert.equal(repeat.statusCode, 409);
  assert.equal(repeat.body.code, "base_already_seeded");
  assert.deepEqual((await request("get", "/history")).body.entries, []);

  const fields = { section: "Acabado", text: "  Conservar la sangría.\n", source: "Taller" };
  const append = await request("post", "/entries", {
    ...fields, author: authors[0], version: 99, createdAt: "2001-01-01",
  }, 1);
  assert.equal(append.statusCode, 201);
  assert.equal(append.body.version, 2);
  const { entry } = append.body;
  assert.deepEqual(entry.author, authors[1]);
  assert.equal(entry.version, 2);
  assert.equal(entry.source, fields.source);
  assert.match(entry.createdAt, /^\d{4}-\d\d-\d\dT.*Z$/);
  assert.equal(entry.createdAtChicago, new Intl.DateTimeFormat("es-US", {
    timeZone: "America/Chicago", dateStyle: "long", timeStyle: "long",
  }).format(new Date(entry.createdAt)));
  const correction = await request("post", "/entries", { section: "Corrección", text: "Usar acabado mate." });
  assert.equal(correction.body.version, 3);
  assert.equal(correction.body.entry.source, null);
  const current = (await request("get", "")).body;
  assert.deepEqual(current, {
    content: `${content}\n\n## Acabado\n\n${fields.text}\n\n## Corrección\n\nUsar acabado mate.`,
    entriesCount: 2, baseSeeded: true, version: 3, updatedBy: authors[0], updatedAt: correction.body.entry.createdAt,
  });
  assert.deepEqual((await request("get", "/history")).body.entries, [correction.body.entry, entry]);
});

test("master context validates field types and UTF-8 sizes before writing", async (t) => {
  const { request } = await masterContextApi(t);
  for (const [field, value] of [
    ["section", "  "], ["section", "s".repeat(161)], ["text", ""], ["text", {}],
    ["text", "á".repeat(8193)], ["source", false], ["source", "s".repeat(513)],
    ["content", "   "], ["content", "x".repeat(256 * 1024 + 1)],
  ]) {
    const res = field === "content"
      ? await request("put", "/base", { content: value })
      : await request("post", "/entries", { section: "Medidas", text: "Datos", [field]: value });
    assert.equal(res.statusCode, 422);
    assert.equal(res.body.field, field);
    assert.equal(res.body.code, "invalid_field");
  }
  assert.equal((await request("get", "")).body.version, 0);
});

test("master context keeps entries before a late seed and serializes competing writes", async (t) => {
  const { request } = await masterContextApi(t);
  const post = (text) => request("post", "/entries", { section: "Materiales", text });
  assert.equal((await post("Primera entrada")).body.version, 1);
  const results = await Promise.all([
    request("put", "/base", { content: "Base A" }), request("put", "/base", { content: "Base B" }),
    post("Segunda entrada"), post("Tercera entrada"),
  ]);
  assert.deepEqual(results.slice(0, 2).map((res) => res.statusCode).sort(), [201, 409]);
  const versions = results.filter((res) => res.statusCode === 201).map((res) => res.body.version).sort();
  assert.deepEqual(versions, [2, 3, 4]);
  const state = (await request("get", "")).body;
  assert.equal(state.version, 4);
  assert.equal(state.entriesCount, 3);
  const winningBase = results[0].statusCode === 201 ? "Base A" : "Base B";
  assert.ok(state.content.startsWith(`${winningBase}\n\n## Materiales\n\nPrimera entrada`));
});

test("inbox uses real assistant authentication and Mongoose projections without exposing secrets", async t => {
  const { inbox } = await masterContextApi(t);
  assert.equal((await inbox({}, 9)).statusCode, 401);
  for (const q of [{ type:"bogus" },{ timing:"yesterday" },{ limit:"101" },{ offset:"-1" },{ assigned_to:"nonexistent" },{ type: { $gt:"" } }]) {
    assert.equal((await inbox(q)).statusCode, 422);
  }
  const me = await inbox({}, 0, "me");
  assert.equal(new Set(me.body.endpoints.assistantOperations).size,53);
  for (const name of ["GET /stories","GET /acquisition","POST /leads/:leadId/stories/publish","POST /stories/:id/unpublish","GET /reviews","GET /referrals","POST /mail/import","POST /leads/:leadId/reviews/request"])
    assert.ok(me.body.endpoints.assistantOperations.includes(name));
  assert.equal(me.body.endpoints.inbox, "/api/metalworks-crm/v1/inbox");
  const id = new mongoose.Types.ObjectId(), now = new Date(Date.now() - 600000);
  const lead = { _id:id, fullName:"Example", projectType:"Gate", appointmentAssignedTo:"writer", status:"booked",
    lastSmsText:"Please call",lastSmsDirection:"in",lastSmsAt:now, privateNotes:"hidden", phone:"hidden",
    appointmentType:"job", nextActionAt:now, createdAt:now };
  const fake = {
    MetalworksLead:[lead],
    MetalworksCustomerCall:[],
    MetalworksCardPayment:[{_id:"request",leadId:String(id),status:"open",cents:12050,kind:"deposit",sentAt:now,
      expiresAt:new Date(Date.now()+3600000),destination:"hidden",previewHash:"hidden",linkId:"hidden"}],
    MetalworksEstimateOptions:[],
    MetalworksLeadAsset:[{_id:new mongoose.Types.ObjectId(),leadId:id,transcriptStatus:"awaiting_approval",uploadedAt:now,fileData:"hidden"}],
    MetalworksAgendaEvent:[], MetalworksApplicant:[],
  };
  const queries = {};
  for (const [name,rows] of Object.entries(fake)) {
    t.mock.method(mongoose.models[name].collection, "find", (filter,opts) => {
      queries[name] = {filter,projection:opts.projection};
      return { toArray: async()=>rows };
    });
  }
  for (const user of [0,1]) {
    const res = await inbox({},user);
    assert.equal(res.statusCode,200);
    assert.match(res.headers["Cache-Control"],/no-store/);
    assert.equal(res.body.uniqueLeads,1);
    assert.deepEqual(Object.fromEntries(Object.entries(res.body.counts.byType).filter(([,n])=>n)),{ sms:1,job:1,transcript:1,payment:1 });
    assert.equal(res.body.items.find(i=>i.type==="payment").cents,12050);
    assert.equal(res.body.items.find(i=>i.type==="sms").ageMinutes,10);
    assert.equal(res.body.items.find(i=>i.type==="job").timing,"overdue");
    assert.doesNotMatch(JSON.stringify(res.body),/hidden|previewHash|fileData|linkId|destination/);
  }
  assert.deepEqual(queries.MetalworksLead.projection.conversationHistory,{$slice:-1});
  assert.deepEqual(queries.MetalworksLead.filter.status.$nin,["lost","archived"]);
  assert.equal(queries.MetalworksLead.filter.campaignDetachedAt,null);
  assert.equal(queries.MetalworksLeadAsset.projection.fileData,undefined);
  assert.equal(queries.MetalworksCardPayment.projection.linkId,undefined);
  assert.equal(queries.MetalworksCardPayment.filter.leadId.$in[0],String(id));
  assert.equal((await inbox({assigned_to:"writer",type:"sms"})).body.total,1);
  assert.equal((await inbox({assigned_to:"editor"})).body.total,0);
  assert.equal((await inbox({assigned_to:"unassigned"})).body.total,0);
  const first=(await inbox({limit:"2"})).body;
  const second=(await inbox({limit:"2",offset:String(first.nextOffset)})).body;
  assert.equal(first.total,4);
  assert.equal(second.nextOffset,null);
  assert.equal(new Set(first.items.concat(second.items).map(i=>i.id)).size,4);
});

test("real keys, persisted previews and agenda events enforce revocation and single-use confirmation",async t=>{
  const {operation,keys}=await masterContextApi(t);
  const approval=mongoose.models.MetalworksAssistantApproval.collection;
  const events=mongoose.models.MetalworksAgendaEvent.collection;
  const rows=new Map(), scheduled=[];
  const matches=filter=>{
    const row=rows.get(filter._id);
    return row && !row.approvedAt && filter.expiresAt.$gt < row.expiresAt &&
      ["operation","actor","binding","keyId"].every(k=>filter[k]===undefined || filter[k]===row[k]);
  };
  t.mock.method(approval,"insertOne",async doc=>{rows.set(doc._id,doc);return {acknowledged:true,insertedId:doc._id};});
  t.mock.method(approval,"findOne",async filter=>matches(filter)?rows.get(filter._id):null);
  t.mock.method(approval,"updateOne",async (filter,update)=>{
    if(!matches(filter))return {acknowledged:true,modifiedCount:0};
    Object.assign(rows.get(filter._id),update.$set);
    return {acknowledged:true,modifiedCount:1};
  });
  t.mock.method(events,"insertOne",async doc=>{scheduled.push(doc);return {acknowledged:true,insertedId:doc._id};});
  const path="/agenda-events",input={title:"Internal review",startsAt:"2027-01-07T10:30",notes:"Test"};
  const preview=await operation(path+"/preview",input);
  assert.equal(preview.statusCode,200);
  assert.equal(scheduled.length,0);
  const body=JSON.parse(JSON.stringify({approved:true,confirm:preview.body.confirm}));
  assert.equal((await operation(path,body,1)).statusCode,409);
  keys[0].revokedAt=new Date();
  assert.equal((await operation(path,body)).statusCode,401);
  assert.equal(scheduled.length,0);
  const another=await operation(path+"/preview",input,1);
  const confirmed={approved:true,confirm:another.body.confirm};
  assert.equal((await operation(path,confirmed,1)).statusCode,201);
  assert.equal((await operation(path,confirmed,1)).statusCode,409);
  assert.equal(scheduled.length,1);
  assert.equal(scheduled[0].startsAt.toISOString(),"2027-01-07T16:30:00.000Z");
  assert.ok([...rows.values()].some(r=>r.approvedAt instanceof Date && r.keyId===String(keys[1]._id)));
});
