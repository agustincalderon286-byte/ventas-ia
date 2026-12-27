import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";

const source = readFileSync(new URL("../public/metalworks-crm/app.js", import.meta.url), "utf8");

// Exercise the browser functions with controlled response ordering, without a live CRM.
function browserFunctions(names, env) {
  const functions = names.map(name => {
    const start = source.search(new RegExp("^(?:async )?function " + name + "[(]", "m"));
    assert.notEqual(start, -1);
    return source.slice(start, source.indexOf("\n}", start) + 2);
  });
  return runInNewContext(functions.join("\n") + "\n({" + names.join(",") + "})", env);
}

test("a slow customer response cannot replace a more recent selection, even after switching back", async () => {
  const waiting = [];
  const draws = [];
  const state = { selectedLeadId: "A", view: "leads" };
  const { loadLeadDetail } = browserFunctions(["loadLeadDetail"], {
    state, detailRequest: 0, apiRequest: () => new Promise(resolve => waiting.push(resolve)),
    renderLeadDetail: value => draws.push(value),
  });
  const first = loadLeadDetail("A");
  state.selectedLeadId = "B";
  const second = loadLeadDetail("B");
  state.selectedLeadId = "A";
  const last = loadLeadDetail("A");
  waiting[2]("current A");
  waiting[0]("old A");
  waiting[1]("old B");
  await Promise.all([first, second, last]);
  assert.deepEqual(draws, ["current A"]);
});

test("a late search response cannot replace the latest list or its local copy", async () => {
  const waiting = [];
  const state = { filters: { search: "first" } };
  const saved = [], shown = [];
  const { loadDashboard } = browserFunctions(["loadDashboard", "buildQueryString"], {
    state, URLSearchParams, dashboardRequest: 0, CRM_DASHBOARD_CACHE_KEY: "test",
    apiRequest: () => new Promise(resolve => waiting.push(resolve)),
    setCacheEntry: (_, data) => saved.push(data),
    renderDashboardSnapshot: data => shown.push(data),
  });
  const first = loadDashboard();
  state.filters.search = "second";
  const second = loadDashboard();
  waiting[1]("second");
  waiting[0]("first");
  await Promise.all([first, second]);
  assert.deepEqual(shown, ["second"]);
  assert.deepEqual(saved, shown);
});

test("refreshing a visible conversation leaves the reading position intact and polling stops offscreen", () => {
  const state = { view: "leads", detailTab: "contact", mobilePane: "workspace", leadDetail: { lead: { id: "A" } } };
  const thread = { scrollHeight: 1200, scrollTop: 0 };
  let refreshes = 0, stops = 0;
  const { setDetailTab, syncPhoneThreadPolling } = browserFunctions(
    ["setDetailTab", "syncPhoneThreadPolling", "phoneThreadVisible"], {
      state, isMobileCrmLayout: () => true, resolveMobilePane: () => state.mobilePane,
      detailTabButtons: [], detailViews: [], fitConversation() {}, customerSmsHistory: thread,
      phoneThreadTimer: 0, CRM_PHONE_THREAD_POLL_MS: 10000,
      markPhoneThreadSeen() {}, refreshPhoneThread() { refreshes++; },
      window: { scrollTo() {}, setInterval: () => 1, clearInterval() { stops++; } },
    });
  setDetailTab("conversation");
  assert.equal(thread.scrollTop, 1200);
  thread.scrollTop = 219;
  setDetailTab("conversation");
  assert.equal(thread.scrollTop, 219);
  assert.equal(refreshes, 1);
  state.mobilePane = "inbox";
  syncPhoneThreadPolling();
  assert.equal(stops, 1);
});

test("applicants and leads share the phone row and tabs without sharing click targets or unread flags", () => {
  const { phoneListRow } = browserFunctions(["phoneListRow", "jobPhotoMarkup", "contactTone", "getContactDisplayName",
    "getContactInitials", "escapeHtml", "escapeAttribute"], { formatThreadListTime: () => "Hoy" });
  const person = { id: "123", fullName: "Prueba Uno", status: "new" };
  const settings = { preview: "<test>", meta: "Nuevo", isActive: true };
  const applicant = phoneListRow(person, { ...settings, candidate: true });
  const lead = phoneListRow(person, settings);
  assert.equal(applicant.replace("data-applicant-id", "data-lead-id"), lead);
  assert.match(applicant, /crm-thread-avatar.*>PU</);
  const withPhoto = { ...person, jobPhoto: { thumbnailUrl: "/api/metalworks-crm/v1/leads/123/job-photo/abc" } };
  assert.match(phoneListRow(withPhoto, settings), /PU<img class="crm-job-photo".*job-photo\/abc/);
  assert.equal(phoneListRow(withPhoto, { ...settings, candidate: true }), applicant);
  assert.match(applicant, /&lt;test&gt;/);
  assert.doesNotMatch(applicant, /data-lead-id|is-unread/);
  const html = readFileSync(new URL("../private/metalworks-crm.html", import.meta.url), "utf8");
  const tabs = selector => Array.from(html.matchAll(new RegExp('data-crm-' + selector + '="([^"]+)"', "g")), m => m[1]);
  assert.deepEqual(tabs("applicant-detail-tab"), tabs("detail-tab"));
  assert.deepEqual(tabs("applicant-quick"), tabs("contact-quick"));
});

test("late applicant responses cannot overwrite a different applicant or a lead", async () => {
  const waiting = [], results = [];
  const state = { view: "applicants", selectedApplicantId: "A" };
  const { loadApplicantDetail } = browserFunctions(["loadApplicantDetail"], {
    state, applicantDetailRequest: 0, apiRequest: () => new Promise(resolve => waiting.push(resolve)),
    renderApplicantDetail: detail => results.push(detail.applicant.id), refreshApplicantCalls() {},
  });
  const first = loadApplicantDetail("A");
  state.selectedApplicantId = "B";
  const second = loadApplicantDetail("B");
  waiting[1]({ applicant: { id: "B" } });
  waiting[0]({ applicant: { id: "A" } });
  await Promise.all([first, second]);
  const third = loadApplicantDetail("B");
  state.view = "leads";
  waiting[2]({ applicant: { id: "B" } });
  await third;
  assert.deepEqual(results, ["B"]);
});

test("the hiring transcript displays both sides and escapes candidate text", () => {
  const thread = { innerHTML: "", scrollHeight: 400, scrollTop: 34, clientHeight: 150 };
  const { renderApplicantMessages } = browserFunctions(["renderApplicantMessages", "escapeHtml", "getContactDisplayName"], {
    applicantConversationThread: thread, applicantConversationSummary: {},
    applicantCallsCache: { applicantId: "", leadId: "", calls: [] },
  });
  renderApplicantMessages({ applicant: { fullName: "Prueba", conversationHistory: [
    { role: "user", content: "<hola>" }, { role: "assistant", content: "Entrevista" },
  ] } });
  assert.match(thread.innerHTML, /is-in.*\n.*&lt;hola&gt;/);
  assert.match(thread.innerHTML, /is-out.*\n.*Entrevista/);
  assert.equal(thread.scrollTop, 34);
});

test("a candidate moved from Leads still shows its calls with the recording and transcript", () => {
  const thread = { innerHTML: "", scrollHeight: 400, scrollTop: 0, clientHeight: 150 };
  const drawn = [];
  const { renderApplicantMessages } = browserFunctions(["renderApplicantMessages", "escapeHtml", "getContactDisplayName"], {
    applicantConversationThread: thread, applicantConversationSummary: {},
    applicantCallsCache: { applicantId: "C1", leadId: "L1", calls: [{ id: "CA1", createdAt: "2026-12-14T18:31:01Z" }] },
    formatPhoneDay: () => "Hoy", formatPhoneTime: () => "6:31",
    renderPhoneThreadItem: (kind, call, leadId) => { drawn.push([kind, call.id, leadId]); return "<article>llamada</article>"; },
  });
  renderApplicantMessages({ applicant: { id: "C1", fullName: "Soldador", conversationHistory: [] } });
  assert.deepEqual(drawn, [["call", "CA1", "L1"]]);
  assert.match(thread.innerHTML, /<article>llamada<\/article>/);
  renderApplicantMessages({ applicant: { id: "C2", fullName: "Otro", conversationHistory: [] } });
  assert.equal(drawn.length, 1, "another candidate never shows these calls");
});

test("on a computer, opening a customer from Agenda or Más returns to the Leads screen", () => {
  const state = { mobilePane: "agenda" };
  let layouts = 0;
  const { openMobileWorkspacePane, desktopPaneFor } = browserFunctions(["openMobileWorkspacePane", "desktopPaneFor"], {
    state, isMobileCrmLayout: () => false, resolveMobilePane: () => state.mobilePane,
    normalizeCrmMobilePane: value => ["workspace", "agenda", "more"].includes(value) ? value : "inbox",
    rememberMobilePane: pane => { state.mobilePane = pane; }, applyMobilePaneLayout: () => { layouts++; },
  });
  openMobileWorkspacePane();
  assert.equal(desktopPaneFor(state.mobilePane), "inbox");
  assert.equal(layouts, 1);
  openMobileWorkspacePane();
  assert.equal(layouts, 1, "already on Leads: nothing moves");
  state.mobilePane = "more";
  openMobileWorkspacePane();
  assert.equal(state.mobilePane, "workspace");
  const css = readFileSync(new URL("../public/metalworks-crm/desktop.css", import.meta.url), "utf8");
  assert.match(css, /^@media \(min-width: 1081px\)/m, "the computer layout never reaches phones");
});

test("the candidate conversation displays inherited chat, SMS, MMS and standalone photos in order", () => {
  const thread = { innerHTML: "", scrollHeight: 400, scrollTop: 0, clientHeight: 150 };
  const { renderApplicantMessages } = browserFunctions([
    "renderApplicantMessages", "renderPhoneThreadItem", "renderPhoneBubbleMedia",
    "escapeAttribute", "escapeHtml", "getContactDisplayName",
  ], {
    applicantConversationThread: thread, applicantConversationSummary: {},
    applicantCallsCache: { applicantId: "", leadId: "", calls: [] },
    state: {}, formatPhoneDay: () => "Hoy", formatPhoneTime: () => "6:31",
  });
  renderApplicantMessages({
    applicant: { id: "candidate", fullName: "Prueba", conversationHistory: [] },
    sourceConversation: [{ content: "Mensaje del sitio", createdAt: "2026-12-22T16:00:00Z" }],
    smsMessages: [{
      direction: "incoming", text: "Mensaje SMS", createdAt: "2026-12-22T16:01:00Z",
      media: [{ id: "mms", url: "/api/metalworks-crm/assets/mms/content" }],
    }],
    sourceAssets: [
      { id: "mms", downloadUrl: "/api/metalworks-crm/assets/mms/content" },
      { id: "photo", downloadUrl: "/api/metalworks-crm/assets/photo/content",
        fileName: "Foto de trabajo", uploadedAt: "2026-12-22T16:02:00Z" },
    ],
  });
  assert.match(thread.innerHTML, /Mensaje del sitio[\s\S]*Mensaje SMS[\s\S]*Foto de trabajo/);
  assert.equal((thread.innerHTML.match(/<img[^>]*src="[^"]*assets\/mms\/content"/g) || []).length, 1);
  assert.match(thread.innerHTML, /<img[^>]*src="[^"]*assets\/photo\/content"/);
});

test("the candidate form sends to its own recipient and preserves a draft if delivery is uncertain", async () => {
  const detail = { applicant: { id: "candidate" }, sms: { recipient: "+13125550101" } };
  const state = { view: "applicants", selectedApplicantId: "candidate", applicantDetail: detail };
  const draft = { message: "Hola", requestId: "", sending: false, feedback: "" };
  const input = { value: "Hola" };
  const posts = [];
  let status = "unknown";
  const { sendApplicantSms } = browserFunctions(["sendApplicantSms"], {
    state, applicantSmsDraft: draft, applicantSmsInput: input, applicantSmsForm: { hidden: false },
    renderApplicantSmsComposer() {}, loadApplicantDetail: async () => {},
    apiRequest: async (url, options) => { posts.push([url, options]); return { status }; },
    crypto: { randomUUID: () => "request-id" },
  });
  await sendApplicantSms({ preventDefault() {} });
  assert.equal(input.value, "Hola");
  assert.match(draft.feedback, /pendiente/);
  status = "accepted";
  await sendApplicantSms({ preventDefault() {} });
  assert.equal(input.value, "");
  assert.equal(posts.length, 2);
  assert.equal(posts[0][0], "/api/metalworks-crm/applicants/candidate/customer-sms");
  assert.equal(posts[0][1].body.recipient, "+13125550101");
  assert.equal(posts[0][1].body.requestId, posts[1][1].body.requestId);
});
