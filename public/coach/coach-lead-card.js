/* Tarjeta de un cliente en el chat del Coach (7-dic-2026, vista previa).
   Nombre, estado, dirección (abre el mapa), teléfono (botón de llamar), notas, lo último que pasó y el siguiente paso.
   El micrófono graba lo que pasó con ESTE cliente: el Coach propone los cambios y nada se guarda hasta «Confirmar».
   Al guardar se muestra el comprobante (TEC-XXXXXX) y la tarjeta se actualiza. */
(function () {
  "use strict";
  let config = { accountId: "", request: null };
  const MAX_MS = 180000;
  const el = (tag, className, text) => { const node = document.createElement(tag); if (className) node.className = className; if (text != null) node.textContent = text; return node; };
  const when = iso => { if (!iso) return ""; const date = new Date(iso); return Number.isNaN(date.getTime()) ? "" :
    new Intl.DateTimeFormat("es-US", { weekday: "short", day: "numeric", month: "short", hour: "numeric", minute: "2-digit" }).format(date); };
  const localInput = iso => { if (!iso) return ""; const d = new Date(iso); if (Number.isNaN(d.getTime())) return "";
    const pad = n => String(n).padStart(2, "0"); return d.getFullYear() + "-" + pad(d.getMonth() + 1) + "-" + pad(d.getDate()) + "T" + pad(d.getHours()) + ":" + pad(d.getMinutes()); };
  const RESULTS = [["sin_cambio", "Sin cambio de estado"], ["venta", "Venta"], ["no_venta", "No hubo venta"], ["seguimiento", "Seguimiento"],
    ["demo_hecha", "Demo hecha"], ["cita_agendada", "Cita agendada"], ["reagendada", "Cita movida"], ["no_atendio", "No atendió"]];
  const NEXT = [["", "Sin siguiente paso"], ["llamar", "Llamar"], ["cita", "Cita"], ["demo", "Demo"], ["seguimiento", "Seguimiento"]];
  const mimeType = () => ["audio/webm;codecs=opus", "audio/mp4", "audio/webm"].find(type => window.MediaRecorder?.isTypeSupported?.(type)) || "";

  function init(options = {}) { config = { ...config, ...options }; }

  async function transcribe(blob) {
    const headers = { "Content-Type": blob.type || "audio/webm" };
    if (config.accountId) headers["X-TEC-Account-ID"] = String(config.accountId);
    const response = await fetch("/api/coach/voice/transcribe", { method: "POST", credentials: "same-origin", headers, body: blob });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.error || "No pude escuchar el audio. Inténtalo otra vez.");
    const text = String(data.text || "").trim();
    if (!text) throw new Error("No escuché nada claro. Vuelve a grabar.");
    return text;
  }

  function card(data) {
    const root = el("div", "lead-card");
    root.dataset.leadId = data.id;
    let current = data;

    function paint() {
      root.replaceChildren();
      const head = el("div", "lead-card__head");
      head.append(el("strong", "lead-card__name", current.name));
      const chip = el("span", "lead-card__status lead-card__status--" + (current.status || "nuevo"), current.statusLabel || current.status || "");
      head.append(chip);
      root.append(head);
      const rows = el("div", "lead-card__rows");
      if (current.address) {
        const link = el("a", "lead-card__row lead-card__address", "📍 " + current.address);
        link.href = "https://www.google.com/maps/search/?api=1&query=" + encodeURIComponent(current.address);
        link.target = "_blank"; link.rel = "noopener noreferrer";
        rows.append(link);
      }
      if (current.phoneShown) rows.append(el("div", "lead-card__row", "📞 " + current.phoneShown));
      if (current.notes) rows.append(el("div", "lead-card__row lead-card__notes", "📝 " + current.notes));
      if (current.lastEvent) rows.append(el("div", "lead-card__row lead-card__last", "Lo último: " + current.lastEvent));
      const next = [current.nextAction ? current.nextAction.charAt(0).toUpperCase() + current.nextAction.slice(1) : "", when(current.nextActionAt)].filter(Boolean).join(" · ");
      if (next) rows.append(el("div", "lead-card__row lead-card__next", "Siguiente paso: " + next));
      if (current.saleAmount) rows.append(el("div", "lead-card__row", "Venta: $" + current.saleAmount.toLocaleString("en-US")));
      root.append(rows);
      const actions = el("div", "lead-card__actions");
      if (current.phone && /^\+[1-9]\d{6,14}$/.test(current.phone)) {
        const call = el("a", "lead-card__btn lead-card__btn--call", "Llamar");
        call.href = "tel:" + current.phone;
        actions.append(call);
      }
      const mic = el("button", "lead-card__btn lead-card__btn--mic", "🎤 Cuéntame cómo te fue");
      mic.type = "button";
      mic.addEventListener("click", () => record(mic));
      const write = el("button", "lead-card__btn", "Escribir");
      write.type = "button";
      write.addEventListener("click", () => writeNote());
      actions.append(mic, write);
      root.append(actions);
      root.append(el("div", "lead-card__status-line"));
    }
    const status = text => { const line = root.querySelector(".lead-card__status-line"); if (line) line.textContent = text || ""; };

    let recorder = null, stopTimer = null;
    async function record(button) {
      if (recorder) { recorder.stop(); return; }
      if (!navigator.mediaDevices?.getUserMedia || !window.MediaRecorder) { status("Este teléfono no deja grabar aquí. Usa «Escribir»."); return; }
      let stream;
      try { stream = await navigator.mediaDevices.getUserMedia({ audio: true }); }
      catch { status("El micrófono está bloqueado. Actívalo en los permisos de TEC o usa «Escribir»."); return; }
      const chunks = [], mime = mimeType();
      try { recorder = new MediaRecorder(stream, mime ? { mimeType: mime, audioBitsPerSecond: 32000 } : {}); }
      catch { recorder = new MediaRecorder(stream); }
      recorder.ondataavailable = event => { if (event.data?.size) chunks.push(event.data); };
      recorder.onstop = async () => {
        clearTimeout(stopTimer); stream.getTracks().forEach(track => track.stop());
        const blob = new Blob(chunks, { type: recorder.mimeType || mime || "audio/webm" });
        recorder = null;
        button.textContent = "🎤 Cuéntame cómo te fue"; button.classList.remove("is-recording");
        if (blob.size < 800) { status("No alcancé a escuchar. Mantén el botón un poco más."); return; }
        status("Escuchando lo que dijiste…");
        try { await propose(await transcribe(blob)); } catch (error) { status(error.message); }
      };
      recorder.start();
      button.textContent = "⏹ Toca para terminar"; button.classList.add("is-recording");
      status("Grabando… cuenta qué pasó con " + current.name + ".");
      stopTimer = setTimeout(() => recorder?.state === "recording" && recorder.stop(), MAX_MS);
    }

    function writeNote() {
      const box = el("div", "lead-card__write");
      const area = el("textarea", "lead-card__textarea"); area.rows = 3; area.placeholder = "Ej. Salió con venta de $1,899 y quiere que le llamen el jueves después de las 5";
      const send = el("button", "lead-card__btn lead-card__btn--primary", "Revisar"); send.type = "button";
      send.addEventListener("click", () => { const text = area.value.trim(); if (text.length >= 3) { box.remove(); propose(text); } });
      box.append(area, send);
      root.querySelector(".lead-card__write")?.remove();
      root.querySelector(".lead-card__actions").after(box);
      area.focus();
    }

    async function propose(text) {
      status("Preparando lo que voy a guardar…");
      let data;
      try { data = await config.request("/api/coach/fichas/" + encodeURIComponent(current.id) + "/propuesta", { method: "POST", body: { texto: text } }); }
      catch (error) { status(error.message || "No pude preparar los cambios."); return; }
      status("");
      showProposal(data.propuesta || {}, data.texto || text);
    }

    // Lo que el Coach entendió, para confirmar o corregir. Nada se guarda sin «Confirmar».
    function showProposal(p, heard) {
      root.querySelector(".lead-card__proposal")?.remove();
      const box = el("div", "lead-card__proposal");
      box.append(el("div", "lead-card__heard", "Escuché: «" + heard + "»"));
      box.append(el("div", "lead-card__proposal-title", "Voy a guardar en la ficha de " + current.name + ":"));
      const field = (label, input) => { const row = el("label", "lead-card__field"); row.append(el("span", "", label), input); box.append(row); return input; };
      const select = (options, value) => { const s = el("select"); for (const [v, t] of options) { const o = el("option", "", t); o.value = v; if (v === value) o.selected = true; s.append(o); } return s; };
      const result = field("Resultado", select(RESULTS, p.resultado || "sin_cambio"));
      const amount = field("Monto de la venta", Object.assign(el("input"), { type: "number", min: "0", step: "1", value: p.monto ? String(p.monto) : "", placeholder: "$" }));
      const note = field("Nota", Object.assign(el("textarea"), { rows: 2, value: p.nota || "" }));
      const next = field("Siguiente paso", select(NEXT, p.siguiente || ""));
      const at = field("Cuándo", Object.assign(el("input"), { type: "datetime-local", value: localInput(p.cuando) }));
      if (Array.isArray(p.dudas) && p.dudas.length) box.append(el("div", "lead-card__doubts", "Revisa: " + p.dudas.join(" ")));
      const buttons = el("div", "lead-card__actions");
      const ok = el("button", "lead-card__btn lead-card__btn--primary", "Confirmar y guardar"); ok.type = "button";
      const cancel = el("button", "lead-card__btn", "Cancelar"); cancel.type = "button";
      cancel.addEventListener("click", () => { box.remove(); status("No guardé nada."); });
      ok.addEventListener("click", async () => {
        ok.disabled = true; status("Guardando en la ficha…");
        const changes = { resultado: result.value, monto: Number(amount.value) || 0, nota: note.value.trim(), siguiente: next.value,
          cuando: at.value ? new Date(at.value).toISOString() : "", cuandoTexto: p.cuandoTexto || "" };
        try {
          const saved = await config.request("/api/coach/fichas/" + encodeURIComponent(current.id) + "/guardar", { method: "POST", body: { cambios: changes } });
          if (saved.card) current = saved.card;
          paint();
          status(saved.saved ? "✅ " + saved.comprobante : "⚠️ " + (saved.mensaje || "No pude comprobar que quedó guardado."));
        } catch (error) { ok.disabled = false; status(error.message || "No se guardó. Inténtalo otra vez."); }
      });
      buttons.append(ok, cancel);
      box.append(buttons);
      root.querySelector(".lead-card__actions").after(box);
    }

    paint();
    return root;
  }

  window.TecLeadCard = { init, card };
})();
