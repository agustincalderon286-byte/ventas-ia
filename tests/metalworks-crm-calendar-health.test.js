import test from "node:test";
import assert from "node:assert/strict";

import { getGoogleCalendarHealth, resetGoogleCalendarHealthCache } from "../src/metalworks-crm.js";

const ENV_KEYS = [
  "METALWORKS_GOOGLE_CALENDAR_ID",
  "GOOGLE_CALENDAR_CLIENT_ID",
  "GOOGLE_CALENDAR_CLIENT_SECRET",
  "GOOGLE_CALENDAR_REFRESH_TOKEN",
];

async function withCalendarEnv(values, fn) {
  const saved = Object.fromEntries(ENV_KEYS.map((key) => [key, process.env[key]]));
  ENV_KEYS.forEach((key) => {
    if (values[key] === undefined) delete process.env[key];
    else process.env[key] = values[key];
  });
  try {
    return await fn();
  } finally {
    ENV_KEYS.forEach((key) => {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    });
  }
}

const configuredEnv = {
  METALWORKS_GOOGLE_CALENDAR_ID: "calendar-test",
  GOOGLE_CALENDAR_CLIENT_ID: "client-test",
  GOOGLE_CALENDAR_CLIENT_SECRET: "secret-test",
  GOOGLE_CALENDAR_REFRESH_TOKEN: "refresh-test",
};

function fakeLeadModel({ lastAttempt = null, lastOk = null } = {}) {
  return {
    findOne(filter) {
      const doc = filter.googleCalendarSyncStatus ? lastOk : lastAttempt;
      const query = {
        sort: () => query,
        select: () => query,
        lean: async () => doc,
      };
      return query;
    },
  };
}

test("calendar health reports a revoked Google token and when it last worked", async () => {
  resetGoogleCalendarHealthCache();
  await withCalendarEnv(configuredEnv, async () => {
    const health = await getGoogleCalendarHealth(
      fakeLeadModel({
        lastAttempt: {
          googleCalendarLastSyncedAt: new Date("2026-12-11T05:55:00Z"),
          googleCalendarSyncStatus: "error",
          googleCalendarSyncError: "Bad Request",
        },
        lastOk: { googleCalendarLastSyncedAt: new Date("2026-08-04T19:02:00Z"), googleCalendarSyncStatus: "skipped" },
      }),
      {
        tokenCheck: async () => {
          throw new Error("Token has been expired or revoked.");
        },
      },
    );

    assert.equal(health.configured, true);
    assert.equal(health.healthy, false);
    assert.equal(health.lastError, "Token has been expired or revoked.");
    assert.equal(health.lastOkAt.toISOString(), "2026-08-04T19:02:00.000Z");
  });
});

test("calendar health is green when the token works, and the result is cached", async () => {
  resetGoogleCalendarHealthCache();
  let checks = 0;
  await withCalendarEnv(configuredEnv, async () => {
    const synced = { googleCalendarLastSyncedAt: new Date("2026-12-11T05:55:00Z"), googleCalendarSyncStatus: "created" };
    const model = fakeLeadModel({ lastAttempt: synced, lastOk: synced });
    const tokenCheck = async () => {
      checks += 1;
      return "token";
    };
    const first = await getGoogleCalendarHealth(model, { tokenCheck, now: 1_000 });
    const second = await getGoogleCalendarHealth(model, { tokenCheck, now: 2_000 });

    assert.equal(first.healthy, true);
    assert.equal(first.lastError, "");
    assert.equal(second, first);
    assert.equal(checks, 1);
  });
});

test("calendar health says not configured without calling Google", async () => {
  resetGoogleCalendarHealthCache();
  await withCalendarEnv({}, async () => {
    const health = await getGoogleCalendarHealth(fakeLeadModel(), {
      tokenCheck: async () => {
        throw new Error("should not be called");
      },
    });
    assert.equal(health.configured, false);
    assert.equal(health.healthy, false);
  });
});
