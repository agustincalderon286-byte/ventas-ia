export const METALWORKS_CRM_ORIGIN = "https://crm.chicagometalworksandfencing.com";
export const METALWORKS_CRM_HOST = new URL(METALWORKS_CRM_ORIGIN).hostname;

const previousHosts = new Set([
  "totalelitecoaching.com",
  "www.totalelitecoaching.com",
  "cmwf-crm-api.onrender.com",
]);

const entryPaths = [
  "/metalworks-crm",
  "/metalworks-crm/login",
  "/metalworks-crm/recuperar",
  "/metalworks-crm/operator",
  "/metalworks-crm/job-map",
  "/metalworks-crm/fabricacion",
  "/metalworks-crm/phone-access",
];

export function registerMetalworksCrmEntryRedirects(app) {
  app.get("/", (req, res, next) => {
    if (req.hostname !== METALWORKS_CRM_HOST) return next();
    return res.redirect(302, "/metalworks-crm/");
  });

  app.get(entryPaths, (req, res, next) => {
    if (!previousHosts.has(req.hostname)) return next();
    const queryStart = req.originalUrl.indexOf("?");
    const query = queryStart < 0 ? "" : req.originalUrl.slice(queryStart);
    const pathname = req.path.endsWith("/") ? req.path : `${req.path}/`;
    res.set("Cache-Control", "no-store");
    return res.redirect(302, `${METALWORKS_CRM_ORIGIN}${pathname}${query}`);
  });
}
