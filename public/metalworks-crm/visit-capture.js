function createVisitAudioRecorder({ mediaDevices, Recorder, onState, onSave, onError, wakeLock }) {
  const maxBytes = 12 * 1024 * 1024;
  const formats = ["audio/mp4", "audio/webm;codecs=opus", "audio/webm", "audio/ogg;codecs=opus"];
  let leadId = "";
  let opening = null;
  let current = null;
  const busy = () => Boolean(opening || current);
  const report = (status = "idle") => onState({ status, leadId: current?.leadId || opening?.leadId || "" });
  const release = stream => stream?.getTracks().forEach(track => track.stop());

  function stop(reason = "") {
    if (!current || current.stopping) return;
    current.stopping = true;
    current.reason = reason;
    report("saving");
    if (current.recorder.state !== "inactive") current.recorder.stop();
  }

  function selectLead(id) {
    leadId = id || "";
    if (opening && opening.leadId !== leadId) opening.cancelled = true;
    if (current && current.leadId !== leadId) stop();
  }

  async function start() {
    if (!leadId || busy()) return;
    if (!mediaDevices?.getUserMedia || !Recorder) {
      onError("Este navegador no puede grabar aquí. Puedes grabar con el teléfono y adjuntar el audio.");
      return;
    }
    const target = opening = { leadId, cancelled: false };
    report("opening");
    let stream;
    try {
      stream = await mediaDevices.getUserMedia({ audio: true });
      if (target.cancelled || target.leadId !== leadId) return;
      const chosen = formats.find(type => Recorder.isTypeSupported?.(type));
      const recorder = new Recorder(stream, { ...(chosen && { mimeType: chosen }), audioBitsPerSecond: 48_000 });
      const item = { leadId: target.leadId, recorder, chunks: [], bytes: 0, started: Date.now() };
      recorder.addEventListener("dataavailable", event => {
        if (!event.data?.size) return;
        item.chunks.push(event.data);
        item.bytes += event.data.size;
        if (item.bytes >= maxBytes - 512 * 1024) stop("Se guardó esta parte al llegar al límite del audio. Puedes iniciar otra.");
      });
      recorder.addEventListener("error", () => stop("El micrófono se interrumpió. Se guardó el audio recibido."));
      recorder.addEventListener("stop", async () => {
        release(stream);
        void item.lock?.release().catch(() => {});
        if (!item.stopping) {
          item.stopping = true;
          report("saving");
        }
        try {
          if (!item.bytes) throw new Error("No se capturó audio. Revisa el micrófono y vuelve a intentarlo.");
          const rawType = (recorder.mimeType || item.chunks[0].type || chosen || "").split(";")[0];
          const type = rawType === "video/mp4" ? "audio/mp4" : rawType === "video/webm" ? "audio/webm" : rawType;
          const ext = { "audio/mp4": "m4a", "audio/webm": "webm", "audio/ogg": "ogg" }[type];
          const stamp = new Date(item.started).toISOString().replace(/[:.]/g, "-");
          const file = new File(item.chunks, `Visita-${stamp}.${ext || "audio"}`, { type });
          await onSave(item.leadId, file, item.reason || "", ext ? maxBytes : 0);
        } catch (error) {
          onError(error.message || "No pude guardar la grabación.");
        } finally {
          current = null;
          report();
        }
      }, { once: true });
      stream.getAudioTracks().forEach(track => track.addEventListener("ended", () => {
        stop("El micrófono se desconectó. Se guardó el audio recibido.");
      }, { once: true }));
      recorder.start(1000);
      current = item;
      if (wakeLock) {
        void wakeLock.request("screen").then(lock => {
          if (current === item && !item.stopping) item.lock = lock;
          else void lock.release().catch(() => {});
        }).catch(() => {});
      }
      report("recording");
    } catch (error) {
      if (!target.cancelled) onError(error.name === "NotAllowedError"
        ? "Permite el micrófono en el navegador para grabar la visita."
        : "No pude iniciar el micrófono. Revisa que esté disponible.");
    } finally {
      opening = null;
      if (!current) {
        release(stream);
        report();
      }
    }
  }

  return { selectLead, start, stop, busy };
}

function bindVisitAudioRecorder({ enqueue, notify }) {
  const button = document.querySelector("[data-visit-record]");
  const bar = document.querySelector("[data-visit-recording]");
  if (!button || !bar) return null;
  const stopButton = bar.querySelector("button");
  const micLabel = button.querySelector("[data-visit-mic-label]");
  const label = bar.querySelector("[data-visit-record-label]");
  const time = bar.querySelector("[data-visit-record-time]");
  const link = document.querySelector("[data-visit-audio-rescue]");
  const feedback = document.querySelector("[data-visit-feedback]");
  const pickers = [...document.querySelectorAll("[data-visit-picker]")];
  const rescue = new Map();
  let selected = "";
  let timer;
  let mode = "idle";
  const syncRescue = () => {
    const file = rescue.get(selected);
    link.hidden = !file;
    link.href = file?.url || "#";
    link.download = file?.name || "";
    if (mode === "idle") button.disabled = !selected || Boolean(file);
  };
  const warnUnload = event => {
    event.preventDefault();
    event.returnValue = "";
  };
  const show = (message) => {
    feedback.textContent = message;
    if (message) notify(message, 6500);
  };
  const sync = ({ status }) => {
    mode = status;
    clearInterval(timer);
    const recording = status === "recording";
    const saving = status === "saving";
    bar.hidden = !recording && !saving;
    stopButton.disabled = saving;
    button.disabled = !selected || saving || status === "opening" || (status === "idle" && rescue.has(selected));
    micLabel.textContent = recording ? "Detener y guardar" : status === "opening" ? "Abriendo micrófono…" : saving ? "Guardando audio…" : "Grabar audio";
    label.textContent = saving ? "Guardando audio" : "Grabando visita";
    pickers.forEach(el => { el.disabled = status !== "idle"; });
    if (status === "idle" && !rescue.size) window.removeEventListener("beforeunload", warnUnload);
    else window.addEventListener("beforeunload", warnUnload);
    if (recording) {
      const started = Date.now();
      const tick = () => {
        const elapsed = Math.floor((Date.now() - started) / 1000);
        time.textContent = `${Math.floor(elapsed / 60)}:${String(elapsed % 60).padStart(2, "0")}`;
      };
      tick();
      timer = setInterval(tick, 1000);
    }
  };
  const recorder = createVisitAudioRecorder({
    mediaDevices: navigator.mediaDevices, Recorder: window.MediaRecorder, wakeLock: navigator.wakeLock,
    onState: sync, onError: show,
    async onSave(originalLead, file, reason, maxBytes) {
      try {
        if (!maxBytes || file.size > maxBytes) throw new Error("El audio superó el límite o el formato no es compatible.");
        await enqueue(originalLead, [file]);
        if (reason) show(reason);
      } catch (error) {
        const previous = rescue.get(originalLead);
        if (previous) URL.revokeObjectURL(previous.url);
        rescue.set(originalLead, { url: URL.createObjectURL(file), name: file.name });
        syncRescue();
        show(error.message + " Puedes descargar el audio desde la ficha donde lo empezaste.");
      }
    },
  });
  link.addEventListener("click", () => {
    const id = selected;
    const saved = rescue.get(id);
    if (!saved) return;
    setTimeout(() => {
      if (rescue.get(id) !== saved) return;
      rescue.delete(id);
      URL.revokeObjectURL(saved.url);
      syncRescue();
      if (!rescue.size && mode === "idle") window.removeEventListener("beforeunload", warnUnload);
    }, 1000);
  });
  stopButton.addEventListener("click", () => recorder.stop());
  button.addEventListener("click", () => {
    if (mode === "recording") recorder.stop();
    else if (mode === "idle") void recorder.start();
  });
  return {
    busy: recorder.busy,
    selectLead(id) {
      const next = id || "";
      if (next !== selected) feedback.textContent = "";
      selected = next;
      recorder.selectLead(next);
      syncRescue();
    },
  };
}
