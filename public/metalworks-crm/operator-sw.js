const CACHE_NAME = "cmwf-operator-shell-v28";
const SHELL_URLS = [
  "/metalworks-crm/card-payments.js?v=1",
  "/metalworks-crm/card-payments.css?v=1",
  "/metalworks-crm/",
  "/metalworks-crm/operator/",
  "/metalworks-crm/app.js?v=20261227-job-photo",
  "/metalworks-crm/visit-capture.js?v=4",
  "/metalworks-crm/mobile-tools.js?v=20261227-job-photo",
  "/metalworks-crm/api-keys.js?v=20261210.2",
  "/metalworks-crm/premium.css?v=20261227-job-photo-size",
  "/metalworks-crm/access.js?v=20261214-1",
  "/metalworks-crm/webauthn.js",
  "/metalworks-crm/theme.js?v=20261213-linea2",
  "/metalworks-crm/luna.css?v=20261213-linea2",
  "/metalworks-crm/desktop.css?v=20261215-field3",
  "/metalworks-crm/styles.css?v=20261227-job-photo",
  "/metalworks-crm/crm.webmanifest",
  "/metalworks-crm/crm-icon.svg",
  "/metalworks-crm/crm-icon-180.png",
  "/metalworks-crm/crm-icon-192.png",
  "/metalworks-crm/crm-icon-512.png",
  "/metalworks-crm/operator-mobile.css",
  "/metalworks-crm/operator-mobile.js",
  "/metalworks-crm/operator.webmanifest",
  "/metalworks-crm/operator-icon.svg",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then(cache => Promise.allSettled(SHELL_URLS.map(async url => {
      const response = await fetch(url, { cache: "reload" });
      if (response.ok && !response.redirected) await cache.put(url, response);
    }))),
  );
  self.skipWaiting();
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(
        keys
          .filter((key) => key !== CACHE_NAME && key.startsWith("cmwf-operator-shell"))
          .map((key) => caches.delete(key)),
      ),
    ),
  );
  self.clients.claim();
});

self.addEventListener("fetch", (event) => {
  if (event.request.method !== "GET") {
    return;
  }

  const requestUrl = new URL(event.request.url);

  if (requestUrl.origin !== self.location.origin) {
    return;
  }

  if (
    requestUrl.pathname === "/metalworks-crm/" ||
    requestUrl.pathname === "/metalworks-crm" ||
    requestUrl.pathname === "/metalworks-crm/operator/" ||
    requestUrl.pathname === "/metalworks-crm/operator"
  ) {
    const cacheKey =
      requestUrl.pathname === "/metalworks-crm/" || requestUrl.pathname === "/metalworks-crm"
        ? "/metalworks-crm/"
        : "/metalworks-crm/operator/";
    event.respondWith(
      fetch(event.request)
        .then((response) => {
          if (response && response.ok && response.type === "basic" && !response.redirected) {
            const clone = response.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put(cacheKey, clone));
          }
          return response;
        })
        .catch(() => caches.match(cacheKey)),
    );
    return;
  }

  if (
    SHELL_URLS.includes(requestUrl.pathname + requestUrl.search) ||
    requestUrl.pathname === "/metalworks-crm/app.js" ||
    requestUrl.pathname === "/metalworks-crm/theme.js" ||
    requestUrl.pathname === "/metalworks-crm/luna.css" ||
    requestUrl.pathname === "/metalworks-crm/desktop.css" ||
    requestUrl.pathname === "/metalworks-crm/styles.css" ||
    requestUrl.pathname === "/metalworks-crm/crm.webmanifest" ||
    requestUrl.pathname === "/metalworks-crm/operator-mobile.css" ||
    requestUrl.pathname === "/metalworks-crm/operator-mobile.js" ||
    requestUrl.pathname === "/metalworks-crm/operator.webmanifest" ||
    requestUrl.pathname === "/metalworks-crm/operator-icon.svg" ||
    requestUrl.pathname === "/metalworks-crm/operator-sw.js"
  ) {
    event.respondWith(
      fetch(event.request)
        .then((response) => {
          if (response && response.ok && response.type === "basic") {
            const clone = response.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put(event.request, clone));
          }
          return response;
        })
        .catch(() => caches.match(event.request)),
    );
    return;
  }

  if (SHELL_URLS.includes(requestUrl.pathname)) {
    event.respondWith(caches.match(event.request).then((cached) => cached || fetch(event.request)));
  }
});

self.addEventListener("push", (event) => {
  const payload = (() => {
    try {
      return event.data ? JSON.parse(event.data.text()) : {};
    } catch {
      return {};
    }
  })();

  const title = String(payload.title || "New lead").trim() || "New lead";
  const body = String(payload.body || "Chicago Metal Works & Fencing sent an update.").trim();
  const url = String(payload.url || "/metalworks-crm/operator/").trim() || "/metalworks-crm/operator/";
  const receivedAt = Date.now();
  const stableTag = String(payload.leadId || payload.alertType || "cmwf-operator-alert").trim();
  const notificationTag = `${stableTag || "cmwf-operator-alert"}:${receivedAt}`;
  const setBadgePromise =
    "setAppBadge" in self.navigator
      ? self.navigator.setAppBadge().catch(() => null)
      : Promise.resolve();

  event.waitUntil(
    Promise.all([
      self.registration.showNotification(title, {
        body,
        icon: "/metalworks-crm/crm-icon-192.png",
        badge: "/metalworks-crm/crm-icon-192.png",
        data: {
          url,
          receivedAt,
          alertType: String(payload.alertType || "").trim(),
          leadId: String(payload.leadId || "").trim(),
        },
        tag: notificationTag,
        renotify: true,
        silent: false,
        timestamp: receivedAt,
        requireInteraction: true,
        vibrate: [250, 120, 250],
      }),
      setBadgePromise,
    ]),
  );
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const targetUrl = crmTarget(event.notification.data);

  event.waitUntil(
    Promise.all([
      "clearAppBadge" in self.navigator ? self.navigator.clearAppBadge().catch(() => null) : null,
      clients.matchAll({ type: "window", includeUncontrolled: true }).then(async (clientList) => {
        for (const client of clientList) {
          if ("focus" in client && /^\/metalworks-crm\/(operator\/)?$/.test(new URL(client.url).pathname)) {
            const opened = await client.navigate(targetUrl).catch(() => null);
            if (opened) return opened.focus();
          }
        }

        if (clients.openWindow) {
          return clients.openWindow(targetUrl);
        }

        return null;
      }),
    ]),
  );
});

function crmTarget(data = {}) {
  const lead = String(data?.leadId || "");
  if (/^[0-9a-f]{24}$/i.test(lead)) {
    const view = data.alertType === "customer_sms" ? "sms" : "contact";
    return "/metalworks-crm/?lead=" + lead + "&open=" + view;
  }
  try {
    const url = new URL(data.url, self.location.origin);
    if (url.origin === self.location.origin && url.pathname.startsWith("/metalworks-crm/")) {
      return url.pathname + url.search;
    }
  } catch {}
  return "/metalworks-crm/";
}

self.addEventListener("message", event => {
  if (event.data === "clear-crm") {
    event.waitUntil(caches.open(CACHE_NAME).then(cache => Promise.all([
      cache.delete("/metalworks-crm/"), cache.delete("/metalworks-crm/operator/"),
    ])));
  }
});
