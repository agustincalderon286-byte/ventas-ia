const CACHE_NAME = "cmwf-operator-shell-v10";
const SHELL_URLS = [
  "/metalworks-crm/",
  "/metalworks-crm/operator/",
  "/metalworks-crm/app.js",
  "/metalworks-crm/theme.js?v=20261213-chicago",
  "/metalworks-crm/luna.css?v=20261213-chicago",
  "/metalworks-crm/styles.css",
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
    caches.open(CACHE_NAME).then((cache) => cache.addAll(SHELL_URLS)).catch(() => null),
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
    requestUrl.pathname === "/metalworks-crm/app.js" ||
    requestUrl.pathname === "/metalworks-crm/theme.js" ||
    requestUrl.pathname === "/metalworks-crm/luna.css" ||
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
  const targetUrl =
    String(event.notification?.data?.url || "/metalworks-crm/operator/").trim() ||
    "/metalworks-crm/operator/";

  event.waitUntil(
    Promise.all([
      "clearAppBadge" in self.navigator ? self.navigator.clearAppBadge().catch(() => null) : null,
      clients.matchAll({ type: "window", includeUncontrolled: true }).then((clientList) => {
        for (const client of clientList) {
          if ("focus" in client && client.url.includes("/metalworks-crm/")) {
            client.navigate(targetUrl).catch(() => null);
            return client.focus();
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
