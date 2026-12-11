import test from "node:test";
import assert from "node:assert/strict";

import {
  appendMetalworksLeadSubmissionDetails,
  assistantNameLooksReliable,
  buildOpenLeadByPhoneQuery,
  clearCrmLoginFailures,
  consumePublicUploadBudget,
  extractAssistantLocation,
  extractAssistantName,
  getCrmLoginThrottle,
  isPlaceholderLeadName,
  mergeAssistantUniqueNotes,
  pickLeadName,
  recordCrmLoginFailure,
  scoreMetalworksOperatorLead,
  selectAssistantLocation,
} from "../src/metalworks-crm.js";
import {
  pickSearchKingsLeadName,
  registerMetalworksSearchKingsRoutes,
} from "../src/metalworks-crm/searchkings-routes.js";
import { buildSearchKingsSmsEmailCandidate } from "../src/searchkings-sms-email.js";

test("one phone rule: same 10-digit phone, open lead, touched in the last 90 days", () => {
  const now = new Date("2026-12-10T12:00:00Z");
  const query = buildOpenLeadByPhoneQuery("+1 (773) 555-0142", { now, excludeId: "lead-9" });

  assert.equal(query.phone, "7735550142");
  assert.deepEqual(query.status, { $nin: ["won", "lost", "archived"] });
  assert.equal(query.updatedAt.$gte.toISOString(), "2026-09-11T12:00:00.000Z");
  assert.deepEqual(query._id, { $ne: "lead-9" });
  assert.equal(buildOpenLeadByPhoneQuery("555-0142"), null);
});

test("the phone rule never joins a chat lead, whose phone a stranger typed", () => {
  const query = buildOpenLeadByPhoneQuery("7735550142");

  assert.ok(query.sourceType.$nin.includes("assistant_chat"));
  assert.ok(query.sourceType.$nin.includes("website_live_chat"));
});

test("a long lead keeps the original request and the newest message", () => {
  const original = `Original request. ${"a".repeat(11000)}`;
  const merged = appendMetalworksLeadSubmissionDetails(original, "Newest message here", {
    at: new Date("2026-12-10T18:00:00Z"),
  });

  assert.ok(merged.length <= 12000);
  assert.match(merged, /^Original request\./);
  assert.match(merged, /Newest message here$/);
});

test("a time like 'at 3 pm' is not taken for an address and never beats a ZIP", () => {
  assert.equal(extractAssistantLocation("Can you come tomorrow at 3 pm?"), "");
  assert.equal(selectAssistantLocation("3 pm", "ZIP 60453"), "ZIP 60453");
});

test("a new request is added under the old one instead of replacing it", () => {
  const at = new Date("2026-12-10T18:00:00Z");
  const merged = appendMetalworksLeadSubmissionDetails("Back porch is rusted.", "Also two stairs are loose.", {
    at,
    label: "Nuevo formulario del sitio",
  });

  assert.match(merged, /^Back porch is rusted\./);
  assert.match(merged, /--- Nuevo formulario del sitio \(.+\) ---\nAlso two stairs are loose\.$/);
  assert.equal(appendMetalworksLeadSubmissionDetails("Same text", "Same text"), "Same text");
  assert.equal(appendMetalworksLeadSubmissionDetails("", "First text"), "First text");
});

test("a placeholder name never replaces a real one", () => {
  assert.equal(isPlaceholderLeadName("Thumbtack conversation"), true);
  assert.equal(isPlaceholderLeadName("SMS +17735550142"), true);
  assert.equal(isPlaceholderLeadName("Jordan Test"), false);
  assert.equal(pickLeadName("Jordan Test", "Thumbtack conversation"), "Jordan Test");
  assert.equal(pickLeadName("Thumbtack lead", "Jordan Test"), "Jordan Test");
  assert.equal(pickLeadName("", "Thumbtack lead"), "Thumbtack lead");
  assert.equal(pickSearchKingsLeadName("Paul L", "SMS +17735550142"), "Paul L");
  assert.equal(pickSearchKingsLeadName("SearchKings SMS lead", "Jordan Test"), "Jordan Test");
});

test("chat names: no digits, no reply words, no 'im' inside other words", () => {
  assert.equal(assistantNameLooksReliable("Jordan Test 708-555-0100, day"), false);
  assert.equal(assistantNameLooksReliable("fine with you entering"), false);
  assert.equal(assistantNameLooksReliable("Jordan Test"), true);
  assert.equal(extractAssistantName("this is Jordan and I need a gate fixed"), "Jordan");
  assert.equal(extractAssistantName("I told him the gate is stuck"), "");
});

test("chat location: a ZIP beats a stray sentence that contains 'at'", () => {
  assert.equal(extractAssistantLocation("the crack that runs through the step feels unsafe"), "");
  assert.equal(extractAssistantLocation("we are at 1234 W Example St"), "1234 W Example St");
  assert.equal(
    selectAssistantLocation("runs through the step and feels unsafe", "ZIP 60643"),
    "ZIP 60643",
  );
  assert.equal(selectAssistantLocation("ZIP 60643", "1234 W Example St, Chicago"), "1234 W Example St, Chicago");
});

test("photo uploads have a daily budget per sender address", () => {
  const now = Date.UTC(2026, 11, 10, 12);
  const ip = "203.0.113.77";
  const twentyMb = 20 * 1024 * 1024;

  for (let index = 0; index < 4; index += 1) {
    assert.equal(consumePublicUploadBudget(ip, twentyMb, now).allowed, true);
  }

  assert.equal(consumePublicUploadBudget(ip, twentyMb, now).allowed, false);
  assert.equal(consumePublicUploadBudget("203.0.113.78", twentyMb, now).allowed, true);
  assert.equal(consumePublicUploadBudget(ip, twentyMb, now + 24 * 60 * 60 * 1000).allowed, true);
});

test("a stranger's wrong passwords do not lock the owner out", () => {
  const email = "owner@example.test";
  const stranger = { ip: "198.51.100.10" };
  const owner = { ip: "198.51.100.20" };
  const now = Date.now();

  clearCrmLoginFailures(stranger, email);
  clearCrmLoginFailures(owner, email);

  for (let attempt = 0; attempt < 5; attempt += 1) {
    recordCrmLoginFailure(stranger, email, now);
  }

  assert.equal(getCrmLoginThrottle(stranger, email, now).blocked, true);
  assert.equal(getCrmLoginThrottle(owner, email, now).blocked, false);
});

test("a fresh uncalled lead outranks a task that is months overdue", () => {
  const now = new Date("2026-12-10T21:00:00Z");
  const freshLead = {
    id: "fresh",
    status: "new",
    createdAt: "2026-12-08T20:36:00Z",
    updatedAt: "2026-12-08T20:36:00Z",
  };
  const staleLead = {
    id: "stale",
    status: "new",
    createdAt: "2026-07-29T15:18:00Z",
    updatedAt: "2026-07-29T15:18:00Z",
    nextActionAt: "2026-07-30T14:00:00Z",
  };

  assert.ok(scoreMetalworksOperatorLead(freshLead, now) > scoreMetalworksOperatorLead(staleLead, now));
});

test("merged notes keep every distinct note once", () => {
  assert.equal(
    mergeAssistantUniqueNotes("Called, left voicemail.", "", "Called, left voicemail.", "Sent photos."),
    "Called, left voicemail.\n\nSent photos.",
  );
});

test("SearchKings SMS summary starts with the customer's words", () => {
  const candidate = buildSearchKingsSmsEmailCandidate({
    gmailMessageId: "msg-1",
    from: "SearchKings <calls@searchkings.com>",
    subject: "SearchKings: New SMS Lead from +17735550142",
    body: "From: +17735550142\nTo: +17735550100\nMessage: Need a gate repair in Chicago",
  });

  assert.match(candidate.details, /^Need a gate repair in Chicago/);
  assert.equal(candidate.fullName, "SMS +17735550142");
});

function registerSearchKingsWithFakes({ existingCustomerLead, knownEventKeys = new Set() }) {
  const routes = [];
  const activities = [];
  const created = [];
  const pushes = [];
  registerMetalworksSearchKingsRoutes(
    { post: (path, handler) => routes.push({ path, handler }) },
    {
      searchKingsWebhookConfigured: () => true,
      searchKingsSmsEmailConfigured: () => true,
      respondError: (_res, status, error) => ({ status, error }),
      requestHasSearchKingsWebhookAccess: () => true,
      requestHasSearchKingsSmsEmailAccess: () => true,
      parseSearchKingsWebhookBody: (value) => value,
      cleanText: (value, maxLength = 0) => String(value || "").trim().slice(0, maxLength || undefined),
      normalizePhone: (value) => String(value || "").replace(/\D/g, "").replace(/^1(?=\d{10}$)/, ""),
      normalizeEmail: (value) => String(value || "").trim().toLowerCase(),
      buildTrackingPayload: (value) => value,
      MetalworksLead: {
        findOne: () => ({ sort: async () => null }),
        create: async (doc) => {
          created.push(doc);
          return { ...doc, _id: "new-lead" };
        },
      },
      getClientIp: () => "127.0.0.1",
      appendActivity: async (activity) => {
        activities.push(activity);
        if (activity.externalEventKey) {
          knownEventKeys.add(activity.externalEventKey);
        }
      },
      sendMetalworksPushAlert: async () => {
        pushes.push(true);
        return { delivered: true };
      },
      cleanExternalLeadReceipt: (lead) => lead,
      findOpenLeadByPhone: async () => existingCustomerLead,
      externalEventExists: async (key) => knownEventKeys.has(key),
    },
  );
  return { routes, activities, created, pushes };
}

test("a text from a phone with an open call lead joins that lead", async () => {
  let saved = 0;
  const existingCustomerLead = {
    _id: "call-lead",
    fullName: "Jordan Test",
    phone: "7735550142",
    sourceType: "searchkings_call",
    details: "Caller asked about a gate.",
    updatedAt: new Date("2026-12-01T12:00:00Z"),
    save: async () => {
      saved += 1;
    },
    toObject() {
      return this;
    },
  };
  const { routes, activities, created, pushes } = registerSearchKingsWithFakes({ existingCustomerLead });
  const route = routes.find((item) => item.path === "/api/integrations/searchkings/sms-email");
  const responses = [];

  await route.handler(
    {
      body: {
        gmailMessageId: "msg-2",
        from: "SearchKings <calls@searchkings.com>",
        subject: "SearchKings: New SMS Lead from +17735550142",
        body: "From: +17735550142\nTo: +17735550100\nMessage: Here are the gate photos",
      },
      headers: {},
      query: {},
    },
    { json: (body) => responses.push(body) },
  );

  assert.equal(created.length, 0);
  assert.equal(saved, 1);
  assert.equal(existingCustomerLead.fullName, "Jordan Test");
  assert.equal(existingCustomerLead.sourceType, "searchkings_call");
  assert.equal(existingCustomerLead.details, "Caller asked about a gate.");
  assert.equal(activities.at(-1).meta.joinedExistingLead, true);
  assert.equal(pushes.length, 1);
  assert.equal(responses[0].ok, true);
});

test("a call joined to an open lead alerts once, even when SearchKings re-sends it", async () => {
  const existingCustomerLead = {
    _id: "form-lead",
    fullName: "Jordan Test",
    phone: "7735550142",
    sourceType: "website_form",
    details: "Gate is dragging.",
    updatedAt: new Date("2026-12-01T12:00:00Z"),
    save: async () => {},
    toObject() {
      return this;
    },
  };
  const { routes, activities, created, pushes } = registerSearchKingsWithFakes({ existingCustomerLead });
  const route = routes.find(
    (item) => Array.isArray(item.path) && item.path.includes("/api/integrations/searchkings/webhook"),
  );
  const callEvent = {
    body: {
      eventType: "call.completed",
      call: {
        callId: "call-77",
        callerName: "JORDAN TEST",
        callerPhone: "+1 (773) 555-0142",
        summary: "Caller wants the gate fixed this week.",
        outcome: "answered",
        duration: "95",
      },
    },
    headers: {},
    query: {},
  };
  const responses = [];
  const res = { json: (body) => responses.push(body) };

  await route.handler(callEvent, res);
  await route.handler(callEvent, res);

  assert.equal(created.length, 0, JSON.stringify(responses));
  assert.equal(existingCustomerLead.sourceType, "website_form");
  assert.equal(existingCustomerLead.fullName, "Jordan Test");
  assert.equal(activities.filter((item) => item.activityType === "searchkings_call_joined").length, 1);
  assert.equal(pushes.length, 1);
});
