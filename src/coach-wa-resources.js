const site = 'https://totalelitecoaching.com';
const coach = site + '/coach/';
const fold = text => text.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase();

export function coachWaResource(text) {
  const question = fold(text);
  const requestLink = /\b(pasa\w*|manda\w*|envia\w*|comparte\w*|dame|link|enlace|ver|video|foto|imagen|3d|pdf)\b/.test(question);
  if (!requestLink) return null;
  const namedModel = /\b(power\s*blend(?:er)?|licuadora)\b/.test(question);
  if (namedModel && /\bvideo\b/.test(question)) {
    if (/\bgo\s+plus\b/.test(question)) return null;
    if (!/\b(?:max|go)\b/.test(question)) return '¿La Power Blender Max o la Power Blender Go? Dime cuál y te mando su video.';
    const go = /\bgo\b/.test(question);
    return (go ? 'Power Blender Go' : 'Power Blender Max') + ' · video oficial\nhttps://www.youtube.com/watch?v=' + (go ? 'mN2JvoB9aeo' : 'CWVjdd84sZA');
  }
  if (/\bchocolatera\b/.test(question)) {
    const photo = /\b(foto|imagen)\b/.test(question);
    const video = /\bvideo\b/.test(question);
    const model = /\b(3d|modelo)\b/.test(question);
    const all = !photo && !video && !model;
    if (all && /\b(precio|garantia|cuesta|costo|pago|cuanto)\b/.test(question)) return null;
    return [
      (all || photo) && 'Foto: ' + coach + 'assets/catalog/innove/products/chocolatera.webp',
      (all || video) && 'Video oficial: https://www.youtube.com/watch?v=9Qp3YyHIL4U',
      (all || model) && 'Vista 3D (abre con tu cuenta de TEC): ' + site + '/prototipo-agustin20-chef-ar/?producto=chocolatera'
    ].filter(Boolean).join('\n');
  }
  if (/\bprueba\s+(?:de(?:l| la)?\s+)?agua\b/.test(question))
    return 'Prueba de agua · material de TEC\n' + coach + 'assets/tools/tool-prueba-agua.jpg';
  if (/\b(catalogo)\b/.test(question)) {
    const innove = /\binnove\b/.test(question);
    if (innove) return 'Catálogo Innove\n' + coach + 'resources/innove-catalog-usa-0226.pdf';
    return 'Catálogo Novel\n' + coach + (/\bpdf\b/.test(question) ? 'resources/novel-catalog-digital-3.pdf' : 'document.html?document=catalogo');
  }
  if (/\b(presentacion|(?:7|siete) pasos)\b/.test(question))
    return 'Carpeta de presentación Novel\n' + coach + (/\bpdf\b/.test(question) ? 'resources/novel-sales-presentation-2024.pdf' : 'document.html?document=carpeta');
  if (/\b(app|aplicacion)\b/.test(question)) return 'Abre TEC Coach\n' + coach + 'app/';
  return null;
}
