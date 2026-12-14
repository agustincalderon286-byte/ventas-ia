import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runInNewContext } from "node:vm";

const script = name => readFileSync(new URL("../public/metalworks-crm/" + name + ".js", import.meta.url), "utf8");

test("SMS alerts open the conversation, other lead alerts open the contact, invalid links stay in CRM", () => {
  const target = runInNewContext(script("operator-sw") + "\ncrmTarget", {
    URL, self: { addEventListener() {}, location: { origin: "https://example.invalid" } },
  });
  const leadId = "a".repeat(24);
  assert.equal(target({ leadId, alertType: "customer_sms" }), "/metalworks-crm/?lead=" + leadId + "&open=sms");
  assert.equal(target({ leadId }), "/metalworks-crm/?lead=" + leadId + "&open=contact");
  assert.equal(target({ url: "https://wrong.invalid/metalworks-crm/" }), "/metalworks-crm/");
  const shell = readFileSync(new URL("../private/metalworks-crm.html", import.meta.url), "utf8");
  for (const [, asset] of shell.matchAll(/(?:src|href)="(\/metalworks-crm\/[^"]+\.(?:css|js)\?[^"]+)"/g)) {
    assert.ok(script("operator-sw").includes('"' + asset + '"'), asset);
  }
});

function fixture() {
  const localStorage = {}, events = {}, posted = [];
  let backs = 0, pulls = 0;
  const fake = {
    localStorage: Object.assign(localStorage, {
      setItem(k, v) { this[k] = v; }, removeItem(k) { delete this[k]; },
    }),
    readStoredJson: key => JSON.parse(localStorage[key] || "null"),
    writeStoredJson: (key, data) => { localStorage[key] = JSON.stringify(data); },
    window: { scrollY: 0, addEventListener() {} }, navigator: { onLine: true },
    document: { querySelector() { return {}; }, addEventListener(n, fn) { events[n] = fn; } },
    CRM_CACHE_MAX_AGE_MS: 1800000, CRM_CACHED_LEAD_DATA_KEYS: [],
    manualLeadForm: null, liveChatForm: null, documentDictation: null,
    setPhotoUploadFeedback() {}, setTimeout() {}, clearTimeout() {}, state: { leadDetail: { lead: { id: "B" } } },
    isMobileCrmLayout: () => true, resolveMobilePane: () => "workspace",
    mobileBackButton: { click() { backs++; } }, refreshDashboardSafely: () => { pulls++; },
    phoneThreadVisible: () => false, customerSmsInput: { value: "" }, resizeCustomerSmsInput() {},
    AbortController, fetch: async (url, args) => { posted.push([url, args]); return { ok: true, json: async () => ({ ok: true }) }; },
  };
  const tools = runInNewContext(script("mobile-tools").replace("return { start, clean,", "return { upload, start, clean,") + "\nmobileTools", fake);
  tools.start({ email: "staff@example.invalid" }, false);
  return { tools, events, fake, posted, counts: () => [backs, pulls] };
}

test("local drafts are per staff, per customer and SMS recipient and never automatically sent", async () => {
  const { tools, fake, posted } = fixture();
  tools.remember("A", "fields", { name: "note", value: "prueba" });
  assert.equal(tools.read("A", "fields").note, "prueba");
  assert.equal(tools.read("B", "fields").note, undefined);
  tools.keep("A", "sms", { recipient: "demo1", text: "hola" });
  tools.restoreSms({ leadId: "A", recipient: "demo2" });
  assert.equal(fake.customerSmsInput.value, "");
  tools.restoreSms({ leadId: "A", recipient: "demo1" });
  assert.equal(fake.customerSmsInput.value, "hola");
  assert.deepEqual(posted, []);
  assert.ok(tools.localUser());
  await tools.clean();
  assert.equal(tools.localUser(), null);
  assert.equal(tools.read("A", "fields").note, undefined);
});

test("a video queued for A stays on A even while B is selected, with no cross-user uploads", async () => {
  const { tools, posted } = fixture();
  const item = { staff: "staff@example.invalid", leadId: "A", file: { type: "video/quicktime", name: "a.mov" } };
  await tools.upload(item);
  assert.equal(posted[0][0], "/api/metalworks-crm/v1/leads/A/media");
  assert.equal(posted[0][1].body, item.file);
  await assert.rejects(tools.upload({ ...item, staff: "another@example.invalid" }));
  assert.equal(posted.length, 1);
});

test("edge swipes go back, pulls refresh only at the top and ignore form inputs", async () => {
  const { counts, events } = fixture();
  async function gesture(x, dx, dy, scrollTop = 0, input = false) {
    events.touchstart({ touches: [{ clientX: x, clientY: 10 }], target: { scrollTop, closest: () => input } });
    await events.touchend({ touches: [], changedTouches: [{ clientX: x + dx, clientY: 10 + dy }] });
  }
  await gesture(18, 100, 15);
  await gesture(115, 100, 15);
  await gesture(110, 0, 120, 48);
  await gesture(110, 0, 120, 0, true);
  assert.deepEqual(counts(), [1, 0]);
  await gesture(110, 0, 120);
  assert.deepEqual(counts(), [1, 1]);
});
