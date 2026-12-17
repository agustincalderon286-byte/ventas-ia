import path from "node:path";
import { expansionModels } from "./expansion-model.js";
import { createExpansionMail } from "./expansion-mail.js";
import { createExpansionService } from "./expansion-service.js";

const page = "/metalworks-crm/campanas/";
const api = "/api/metalworks-crm/campanas";

export function registerMetalworksExpansion(app, {
  privateDir, getAuth, requireAuth, mongoose, leads, activity, normalizePhone, getAllowedEmails,
  parseLocal, env = process.env, fetchImpl = fetch, now, service: injectedService,
}) {
  const service = injectedService || createExpansionService({
    ...expansionModels(mongoose), mongo: mongoose.connection, leads, activity, normalizePhone, getAllowedEmails,
    parseLocal, mail: createExpansionMail({ mongoose, env, fetchImpl }), now,
  });

  app.get([page, page.slice(0, -1)], async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    try {
      const auth = await getAuth(req, { touch: false });
      if (!auth?.email) return res.redirect(302, "/metalworks-crm/login/?next=" + encodeURIComponent(page));
      if (req.path !== page) return res.redirect(302, page);
      return res.sendFile(path.join(privateDir, "metalworks-campanas.html"), { cacheControl: false });
    } catch {
      return res.status(503).send("No se pudo abrir Campañas / Expansión.");
    }
  });

  function guard(handler) {
    return async (req, res) => {
      res.set("Cache-Control", "private, no-store");
      const auth = await requireAuth(req, res);
      if (!auth) return;
      if (req.method !== "GET" && !req.is("application/json")) {
        return res.status(415).json({ error: "Usa application/json." });
      }
      try {
        return res.json(await handler(req, auth));
      } catch (error) {
        const expected = [400, 404, 409, 503].includes(error.statusCode);
        if (!expected) console.warn("[Metal Works] Operación de Campañas fallida.", error.code || error.name);
        return res.status(expected ? error.statusCode : 503)
          .json({ error: expected ? error.message : "No se pudo completar la operación de Campañas." });
      }
    };
  }

  app.get(api, guard(req => service.dashboard(req.query)));
  app.post(api + "/importar", guard(() => service.importArchived()));
  app.get(api + "/contactos/:id", guard(req => service.detail(req.params.id)));
  app.post(api + "/contactos", guard(req => service.saveContact(null, req.body)));
  app.patch(api + "/contactos/:id", guard(req => service.saveContact(req.params.id, req.body)));
  app.post(api + "/contactos/:id/estado", guard(req => service.manualOutcome(req.params.id, req.body)));
  app.post(api + "/contactos/:id/convertir", guard(req => service.convert(req.params.id, req.body)));
  app.post(api + "/lotes", guard((req, auth) => service.schedule(req.body, auth.email.trim().toLowerCase())));
  app.post(api + "/lotes/:id", guard(req => service.batchAction(req.params.id, req.body)));

  if (env.NODE_ENV !== "test" && !injectedService) setInterval(service.tick, 30_000).unref();
  return service;
}
