import path from "node:path";

const home = "/metalworks-crm/fabricacion";
const assets = new Map([
  [home, ["index.html", "text/html"]],
  [`${home}/caso-cad/Vista-del-barandal.html`, ["caso-cad/Vista-del-barandal.html", "text/html"]],
  [`${home}/caso-cad/Despiece-preliminar.csv`, ["caso-cad/Despiece-preliminar.csv", "text/csv"]],
  [`${home}/caso-cad/Elevacion-y-planta.dxf`, ["caso-cad/Elevacion-y-planta.dxf", "application/dxf"]],
  [`${home}/Caso-CAD-barandal.zip`, ["Caso-CAD-barandal.zip", "application/zip"]],
]);

export function registerMetalworksFabrication(app, { privateDir, getAuth }) {
  app.get([...assets.keys()], async (req, res) => {
    res.set("Cache-Control", "private, no-store");
    try {
      const auth = await getAuth(req, { touch: false });
      const pathname = req.path.replace(/\/$/, "");
      const asset = assets.get(pathname);
      if (!asset) return res.sendStatus(404);

      const destination = pathname === home ? `${home}/` : pathname;
      if (!auth?.email) {
        return res.redirect(302, `/metalworks-crm/login/?next=${encodeURIComponent(destination)}`);
      }
      if (req.path !== destination) return res.redirect(302, destination);

      const [file, contentType] = asset;
      return res.type(contentType).sendFile(path.join(privateDir, "metalworks-fabrication", file), {
        cacheControl: false,
      });
    } catch (error) {
      console.error("Error al abrir Fabricación del CRM de Chicago:", error.message);
      return res.status(503).send("No se pudo verificar tu sesión. Vuelve a intentarlo.");
    }
  });
}
