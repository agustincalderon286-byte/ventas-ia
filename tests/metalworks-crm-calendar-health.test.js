import test from "node:test";
import assert from "node:assert/strict";

import {
  getGoogleCalendarHealth,
  resetGoogleCalendarHealthCache,
  resyncMetalworksGoogleCalendar,
  setMetalworksCalendarConnectionForTests,
} from "../src/metalworks-crm.js";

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
    const calendarCheck = async (config, token) => {
      assert.equal(config.calendarId, "calendar-test");
      assert.equal(token, "token");
      return {};
    };
    const first = await getGoogleCalendarHealth(model, { tokenCheck, calendarCheck, now: 1_000 });
    const second = await getGoogleCalendarHealth(model, { tokenCheck, calendarCheck, now: 2_000 });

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

test("calendar health is red when the account cannot open the CRM calendar", async () => {
  resetGoogleCalendarHealthCache();
  await withCalendarEnv(configuredEnv, async () => {
    const health = await getGoogleCalendarHealth(fakeLeadModel(), {
      tokenCheck: async () => "token",
      calendarCheck: async () => {
        throw new Error("Not Found");
      },
    });
    assert.equal(health.healthy, false);
    assert.match(health.lastError, /no puede usar el calendario del CRM: Not Found/);
  });
});

test("a token saved from the CRM screen replaces the one in Render", async () => {
  resetGoogleCalendarHealthCache();
  let usedToken = "";
  setMetalworksCalendarConnectionForTests({
    ensureLoaded: async () => {},
    current: () => ({ refreshToken: "from-crm", email: "calendar@example.com", connectedAt: new Date(0) }),
  });
  try {
    await withCalendarEnv(configuredEnv, async () => {
      const health = await getGoogleCalendarHealth(fakeLeadModel(), {
        tokenCheck: async (config) => {
          usedToken = config.refreshToken;
          return "token";
        },
        calendarCheck: async () => ({}),
      });
      assert.equal(health.healthy, true);
      assert.equal(health.connectedEmail, "calendar@example.com");
    });
  } finally {
    setMetalworksCalendarConnectionForTests(null);
  }
  assert.equal(usedToken, "from-crm");
});

test("resync counts what it created, updated and removed, and only looks at events or recent dates", async () => {
  let query = null;
  const leads = [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }];
  const statuses = ["created", "updated", "skipped", "ignored", "error"];
  const result = await resyncMetalworksGoogleCalendar(
    {
      async find(filter) {
        query = filter;
        return leads;
      },
    },
    {
      now: Date.parse("2026-12-11T12:00:00Z"),
      pauseMs: 0,
      sync: async (lead) => {
        const status = statuses[lead.id - 1];
        return status === "error" ? { status, error: new Error("Bad Request") } : { status };
      },
    },
  );
  assert.deepEqual(result, { checked: 5, created: 1, updated: 1, removed: 1, ignored: 1, errors: 1, firstError: "Bad Request" });
  assert.equal(query.$or.length, 3);
  assert.equal(query.$or[1].nextActionAt.$gte.toISOString(), "2026-12-10T12:00:00.000Z");
});
