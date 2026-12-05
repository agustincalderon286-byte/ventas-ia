(() => {
  'use strict';
  // Tarjeta del flyer en el chat (piloto de marketing). El servidor guarda la foto que hizo la IA, sin letras;
  // aquí se pone encima el texto exacto en estilo TEC y se ofrece compartir, descargar y copiar la publicación.
  const PATH = '/api/coach/flyers/';
  const W = 1080, H = 1620;
  const NAVY = '#102b4e', RED = '#bf253d', WHITE = '#ffffff';
  const POLL_MS = 3000, GIVE_UP_MS = 3 * 60 * 1000;
  const FONT = '"Helvetica Neue", Helvetica, Arial, sans-serif';
  const KIND_LABEL = { exhibidor: 'Exhibidor', demo: 'Demostración de cocina', reclutamiento: 'Únete al equipo', evento: 'Evento', promocion: 'Promoción' };
  const el = (tag, className, text) => { const node = document.createElement(tag); if (className) node.className = className; if (text !== undefined) node.textContent = text; return node; };

  // Corta el texto en renglones que quepan en el ancho; si sobran, el último termina en «…».
  function lines(ctx, text, width, max) {
    const words = String(text || '').split(/\s+/).filter(Boolean), out = [];
    let line = '';
    for (const word of words) {
      const next = line ? line + ' ' + word : word;
      if (ctx.measureText(next).width <= width || !line) line = next;
      else { out.push(line); line = word; }
    }
    if (line) out.push(line);
    if (out.length > max) { out.length = max; out[max - 1] = out[max - 1].replace(/\s*\S*$/, '') + '…'; }
    return out;
  }

  // Dibuja el flyer: foto de fondo, banda azul arriba con el título, píldora roja con la fecha y banda de abajo
  // con el lugar, los detalles y el vendedor («Distribuidor independiente»). Sin logos de otras marcas.
  function compose(photo, flyer) {
    const canvas = document.createElement('canvas'); canvas.width = W; canvas.height = H;
    const ctx = canvas.getContext('2d');
    const f = flyer.fields || {};
    const scale = Math.max(W / photo.naturalWidth, H / photo.naturalHeight);
    const pw = photo.naturalWidth * scale, ph = photo.naturalHeight * scale;
    ctx.drawImage(photo, (W - pw) / 2, (H - ph) / 2, pw, ph);
    const top = ctx.createLinearGradient(0, 0, 0, 560);
    top.addColorStop(0, 'rgba(16,43,78,.95)'); top.addColorStop(.7, 'rgba(16,43,78,.75)'); top.addColorStop(1, 'rgba(16,43,78,0)');
    ctx.fillStyle = top; ctx.fillRect(0, 0, W, 560);
    const bottom = ctx.createLinearGradient(0, H - 640, 0, H);
    bottom.addColorStop(0, 'rgba(16,43,78,0)'); bottom.addColorStop(.3, 'rgba(16,43,78,.82)'); bottom.addColorStop(1, 'rgba(16,43,78,.97)');
    ctx.fillStyle = bottom; ctx.fillRect(0, H - 640, W, 640);
    ctx.textBaseline = 'top'; ctx.fillStyle = WHITE;
    // Etiqueta pequeña y título grande.
    ctx.font = '700 34px ' + FONT;
    ctx.fillStyle = '#ffd6dd'; ctx.fillText((KIND_LABEL[flyer.kind] || 'TEC').toUpperCase(), 72, 76);
    ctx.fillStyle = WHITE; ctx.font = '800 92px ' + FONT;
    let y = 128;
    for (const line of lines(ctx, f.titulo, W - 144, 3)) { ctx.fillText(line, 72, y); y += 104; }
    // Fecha en píldora roja.
    if (f.fecha) {
      ctx.font = '700 40px ' + FONT;
      const text = lines(ctx, f.fecha, W - 200, 1)[0];
      const width = ctx.measureText(text).width + 64;
      ctx.fillStyle = RED;
      if (ctx.roundRect) { ctx.beginPath(); ctx.roundRect(72, y + 18, width, 76, 38); ctx.fill(); } else ctx.fillRect(72, y + 18, width, 76);
      ctx.fillStyle = WHITE; ctx.fillText(text, 104, y + 36);
    }
    // Abajo: lugar, detalles y vendedor.
    let by = H - 400;
    ctx.fillStyle = WHITE;
    if (f.lugar) { ctx.font = '700 44px ' + FONT; for (const line of lines(ctx, f.lugar, W - 144, 2)) { ctx.fillText(line, 72, by); by += 54; } by += 10; }
    if (f.detalles) { ctx.font = '400 36px ' + FONT; ctx.fillStyle = '#dbe6f3'; for (const line of lines(ctx, f.detalles, W - 144, 2)) { ctx.fillText(line, 72, by); by += 46; } }
    ctx.fillStyle = RED; ctx.fillRect(72, H - 168, 96, 6);
    ctx.fillStyle = WHITE; ctx.font = '700 40px ' + FONT;
    ctx.fillText(lines(ctx, [f.vendedor, f.contacto].filter(Boolean).join(' · ') || 'Tu distribuidor', W - 144, 1)[0], 72, H - 140);
    ctx.font = '400 30px ' + FONT; ctx.fillStyle = '#c9d6e6';
    ctx.fillText('Distribuidor independiente', 72, H - 88);
    return canvas;
  }

  const toBlob = canvas => new Promise((resolve, reject) => canvas.toBlob(blob => (blob ? resolve(blob) : reject(new Error('sin imagen'))), 'image/jpeg', 0.9));
  const loadImage = url => new Promise((resolve, reject) => { const img = new Image(); img.onload = () => resolve(img); img.onerror = reject; img.src = url; });

  function card(id, request) {
    const box = el('div', 'tec-flyer');
    const status = el('p', 'tec-flyer-status', 'Creando tu flyer… tarda menos de un minuto.'); status.setAttribute('role', 'status');
    const frame = el('div', 'tec-flyer-frame'); frame.append(el('span', 'tec-flyer-spinner'));
    box.append(frame, status);
    const started = Date.now();
    const fail = text => { frame.replaceChildren(); frame.classList.add('is-empty'); status.textContent = text; };
    async function finish(flyer) {
      try {
        const photo = await loadImage(PATH + id + '/imagen');
        const blob = await toBlob(compose(photo, flyer));
        const url = URL.createObjectURL(blob);
        const file = new File([blob], 'flyer-tec.jpg', { type: 'image/jpeg' });
        const img = el('img', 'tec-flyer-image'); img.src = url; img.alt = 'Flyer: ' + (flyer.fields?.titulo || '');
        frame.replaceChildren(img);
        status.textContent = 'Listo. Compártelo en tus redes o guárdalo.';
        const bar = el('div', 'tec-flyer-actions');
        if (navigator.canShare?.({ files: [file] })) {
          const share = el('button', 'tec-flyer-button is-primary', 'Compartir'); share.type = 'button';
          share.addEventListener('click', () => navigator.share({ files: [file], text: flyer.caption || '' }).catch(() => {}));
          bar.append(share);
        }
        const save = el('a', 'tec-flyer-button', 'Descargar'); save.href = url; save.download = 'flyer-tec.jpg';
        bar.append(save);
        if (flyer.caption) {
          const copy = el('button', 'tec-flyer-button', 'Copiar publicación'); copy.type = 'button';
          copy.addEventListener('click', async () => {
            try { await navigator.clipboard.writeText(flyer.caption); copy.textContent = '✓ Copiada'; } catch { copy.textContent = 'No se pudo copiar'; }
            window.setTimeout(() => { copy.textContent = 'Copiar publicación'; }, 2500);
          });
          bar.append(copy);
          const caption = el('details', 'tec-flyer-caption');
          caption.append(el('summary', '', 'Ver la publicación'), el('p', '', flyer.caption));
          box.append(bar, caption);
        } else box.append(bar);
      } catch { fail('No pude armar el flyer. Pídeselo otra vez a tu Coach.'); }
    }
    async function poll() {
      let flyer = null;
      try { flyer = await request(PATH + id, { timeoutMs: 10000 }); } catch (error) {
        if (error?.status === 404 || error?.status === 403) return fail('Ese flyer ya no está disponible.');
      }
      if (flyer?.status === 'ready') return finish(flyer);
      if (flyer?.status === 'failed') return fail('No se pudo crear la foto del flyer. Pídeselo otra vez a tu Coach.');
      if (Date.now() - started > GIVE_UP_MS) return fail('El flyer tardó demasiado. Pídeselo otra vez a tu Coach.');
      window.setTimeout(poll, POLL_MS);
    }
    window.setTimeout(poll, 1500);
    return box;
  }

  window.TecCoachFlyer = Object.freeze({ card, compose });
})();
