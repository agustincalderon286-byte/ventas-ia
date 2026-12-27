function createVisitAudioRecorder({ mediaDevices, Recorder, Stream, onState, onSave, onPhoto, onError, wakeLock, now = () => performance.now() }) {
  const maxBytes = 12 * 1024 * 1024;
  const formats = ["audio/mp4", "audio/webm;codecs=opus", "audio/webm", "audio/ogg;codecs=opus"];
  let leadId = "";
  let opening = null;
  let current = null;
  const busy = () => Boolean(opening || current);
  const report = (status = "idle") => onState({
    status, leadId: current?.leadId || opening?.leadId || "", startedAt: current?.started || 0,
    cameraStream: current?.cameraStream || null,
  });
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

  async function takePhoto(readFrame) {
    const item = current;
    const track = item?.cameraStream?.getVideoTracks()[0];
    if (item?.stopping || track?.readyState !== "live" || track.muted) {
      throw new Error("La cámara aún no muestra una imagen disponible.");
    }
    const capture = { sessionId: item.sessionId, offsetMs: Math.round(now() - item.startedAtTick) };
    const photo = await readFrame();
    // Keep the lead that owned the frame even if the operator has switched records.
    await onPhoto(item.leadId, photo, capture);
  }

  async function start({ withCamera = false } = {}) {
    if (!leadId || busy()) return;
    if (!mediaDevices?.getUserMedia || !Recorder || (withCamera && !Stream)) {
      onError("Este navegador no puede grabar aquí. Puedes grabar con el teléfono y adjuntar el audio.");
      return;
    }
    const target = opening = { leadId, cancelled: false };
    report("opening");
    let stream;
    try {
      stream = await mediaDevices.getUserMedia({
        audio: true,
        ...(withCamera && { video: { facingMode: { ideal: "environment" }, width: { ideal: 1920 }, height: { ideal: 1440 } } }),
      });
      if (target.cancelled || target.leadId !== leadId) return;
      const chosen = formats.find(type => Recorder.isTypeSupported?.(type));
      const audioTracks = stream.getAudioTracks();
      const cameraTrack = withCamera ? stream.getVideoTracks()[0] : null;
      if (withCamera && (!cameraTrack || !audioTracks.length)) throw new Error("capture_tracks_missing");
      // One device request. The recorder receives only audio, and still frames come from the camera track.
      const audioStream = withCamera ? new Stream(audioTracks) : stream;
      const cameraStream = cameraTrack ? new Stream([cameraTrack]) : null;
      const recorder = new Recorder(audioStream, { ...(chosen && { mimeType: chosen }), audioBitsPerSecond: 48_000 });
      const sessionId = withCamera ? crypto.randomUUID() : "";
      const item = { leadId: target.leadId, recorder, cameraStream, chunks: [], bytes: 0, sessionId };
      cameraTrack?.addEventListener("ended", () => {
        if (current !== item || item.stopping) return;
        item.cameraStream = null;
        report("recording");
        onError("Se cerró la cámara. El audio sigue grabándose.");
      }, { once: true });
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
          await onSave(item.leadId, file, item.reason || "", ext ? maxBytes : 0, sessionId ? { sessionId } : undefined);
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
      item.started = Date.now();
      item.startedAtTick = now();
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
      if (!target.cancelled) {
        if (withCamera) {
          onError(error.name === "NotAllowedError"
            ? "Permite la cámara y el micrófono en el navegador, o elige Grabar audio."
            : "No pude abrir la cámara y el micrófono juntos. Puedes elegir Grabar audio.");
        } else {
          onError(error.name === "NotAllowedError"
            ? "Permite el micrófono en el navegador para grabar la visita."
            : "No pude iniciar el micrófono. Revisa que esté disponible.");
        }
      }
    } finally {
      opening = null;
      if (!current) {
        release(stream);
        report();
      }
    }
  }

  return { selectLead, start, stop, busy, takePhoto };
}

async function snapshotVisitCamera(video) {
  if (video.paused || video.readyState < 2 || !video.videoWidth || !video.videoHeight) {
    throw new Error("Espera a que aparezca la imagen de la cámara.");
  }
  const scale = Math.min(1, 2048 / Math.max(video.videoWidth, video.videoHeight));
  const canvas = document.createElement("canvas");
  canvas.width = Math.round(video.videoWidth * scale);
  canvas.height = Math.round(video.videoHeight * scale);
  const context = canvas.getContext("2d");
  if (!context) throw new Error("Este navegador no pudo capturar la foto.");
  context.drawImage(video, 0, 0, canvas.width, canvas.height);
  const image = await new Promise(resolve => canvas.toBlob(resolve, "image/jpeg", 0.92));
  if (!image?.size) throw new Error("La foto salió vacía. Inténtalo otra vez.");
  const stamp = new Date().toISOString().replace(/[:.]/g, "-");
  return new File([image], `Visita-foto-${stamp}-${crypto.randomUUID().slice(0, 8)}.jpg`, { type: "image/jpeg" });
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
  const combined = document.querySelector("[data-visit-record-and-photo]");
  const viewfinder = document.querySelector("[data-visit-viewfinder]");
  const liveVideo = viewfinder.querySelector("video");
  const shutter = viewfinder.querySelector("[data-visit-shutter]");
  const resume = viewfinder.querySelector("[data-visit-resume-camera]");
  const cameraStop = viewfinder.querySelector("[data-camera-stop]");
  const cameraTime = viewfinder.querySelector("[data-camera-time]");
  const clientName = viewfinder.querySelector("[data-camera-client]");
  const cameraMessage = viewfinder.querySelector("[data-camera-message]");
  const photoCount = viewfinder.querySelector("[data-camera-count]");
  const thumbnail = viewfinder.querySelector("[data-camera-thumbnail]");
  const lastPhoto = thumbnail.querySelector("img");
  const review = viewfinder.querySelector("[data-camera-review]");
  const back = viewfinder.querySelector("[data-camera-back]");
  const photoRescueLink = document.querySelector("[data-visit-photo-rescue]");
  const pickers = [...document.querySelectorAll("[data-visit-picker]")];
  const rescue = new Map();
  const photoRescue = new Map();
  let takingPhoto = false;
  let photoUrl = "";
  let count = 0;
  let selected = "";
  let timer;
  let mode = "idle";
  const updateShutter = () => {
    shutter.disabled = takingPhoto || mode !== "recording" || liveVideo.paused || liveVideo.readyState < 2 || photoRescue.has(selected);
    resume.hidden = !viewfinder.open || !review.hidden || !liveVideo.paused;
  };
  const toggleReview = reviewing => {
    review.hidden = back.hidden = !reviewing;
    shutter.hidden = photoCount.hidden = reviewing;
    thumbnail.hidden = reviewing || !photoUrl;
    if (reviewing) review.src = photoUrl;
    else review.removeAttribute("src");
    updateShutter();
  };
  const clearPreview = () => {
    if (photoUrl) URL.revokeObjectURL(photoUrl);
    photoUrl = "";
    lastPhoto.removeAttribute("src");
    count = 0;
    photoCount.textContent = "0 fotos";
    cameraMessage.textContent = "";
    toggleReview(false);
  };
  const syncRescue = () => {
    for (const [links, files] of [[link, rescue], [photoRescueLink, photoRescue]]) {
      const file = files.get(selected);
      links.hidden = !file;
      links.href = file?.url || "#";
      links.download = file?.name || "";
    }
    if (mode === "idle") {
      button.disabled = !selected || rescue.has(selected);
      combined.disabled = button.disabled || takingPhoto || photoRescue.has(selected);
    }
    updateShutter();
  };
  const warnUnload = event => {
    event.preventDefault();
    event.returnValue = "";
  };
  const show = (message) => {
    feedback.textContent = message;
    if (viewfinder.open) cameraMessage.textContent = message;
    else if (message) notify(message, 6500);
  };
  const sync = ({ status, cameraStream, startedAt }) => {
    mode = status;
    clearInterval(timer);
    const recording = status === "recording";
    const saving = status === "saving";
    const preview = recording ? cameraStream : null;
    bar.hidden = Boolean(preview) || (!recording && !saving);
    stopButton.disabled = saving;
    button.disabled = status !== "idle" || !selected || rescue.has(selected);
    micLabel.textContent = recording ? "Grabando…" : status === "opening" ? "Abriendo…" : saving ? "Guardando audio…" : "Grabar audio";
    label.textContent = saving ? "Guardando audio" : "Grabando visita";
    combined.disabled = button.disabled || takingPhoto || photoRescue.has(selected);
    pickers.forEach(el => { el.disabled = status !== "idle"; });
    if (preview && !viewfinder.open) {
      clientName.textContent = document.querySelector("[data-crm-contact-name]")?.textContent.trim() || "";
      cameraMessage.parentElement.append(photoRescueLink);
      viewfinder.showModal();
    } else if (!preview && viewfinder.open) {
      viewfinder.close();
      link.after(photoRescueLink);
      clearPreview();
    }
    if (liveVideo.srcObject !== preview) {
      liveVideo.srcObject = preview;
      if (preview) void liveVideo.play().catch(updateShutter);
    }
    updateShutter();
    if (status === "idle" && !rescue.size && !photoRescue.size && !takingPhoto) window.removeEventListener("beforeunload", warnUnload);
    else window.addEventListener("beforeunload", warnUnload);
    if (recording) {
      const tick = () => {
        const elapsed = Math.floor((Date.now() - startedAt) / 1000);
        time.textContent = `${Math.floor(elapsed / 60)}:${String(elapsed % 60).padStart(2, "0")}`;
        cameraTime.textContent = time.textContent;
      };
      tick();
      timer = setInterval(tick, 1000);
    }
  };
  const recorder = createVisitAudioRecorder({
    mediaDevices: navigator.mediaDevices, Recorder: window.MediaRecorder, Stream: window.MediaStream, wakeLock: navigator.wakeLock,
    async onPhoto(originalLead, file, capture) {
      try {
        await enqueue(originalLead, [file], capture);
      } catch {
        photoRescue.set(originalLead, { url: URL.createObjectURL(file), name: file.name });
        syncRescue();
        throw new Error("Descarga la foto pendiente para conservarla y seguir tomando fotos.");
      }
      if (!viewfinder.open || originalLead !== selected) return;
      if (photoUrl) URL.revokeObjectURL(photoUrl);
      photoUrl = URL.createObjectURL(file);
      lastPhoto.src = photoUrl;
      thumbnail.hidden = false;
      count++;
      photoCount.textContent = count === 1 ? "1 foto" : count + " fotos";
    },
    onState: sync, onError: show,
    async onSave(originalLead, file, reason, maxBytes, capture) {
      try {
        if (!maxBytes || file.size > maxBytes) throw new Error("El audio superó el límite o el formato no es compatible.");
        await enqueue(originalLead, [file], capture);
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
  for (const [download, files] of [[link, rescue], [photoRescueLink, photoRescue]]) {
    download.addEventListener("click", () => {
      const id = selected;
      const saved = files.get(id);
      if (!saved) return;
      setTimeout(() => {
        if (files.get(id) !== saved) return;
        files.delete(id);
        URL.revokeObjectURL(saved.url);
        syncRescue();
        if (files === photoRescue && selected === id) show("");
        if (!rescue.size && !photoRescue.size && !takingPhoto && mode === "idle") window.removeEventListener("beforeunload", warnUnload);
      }, 1000);
    });
  }
  ["loadeddata", "playing", "pause", "emptied"].forEach(event => liveVideo.addEventListener(event, updateShutter));
  resume.addEventListener("click", () => void liveVideo.play().catch(() => show("No pude reactivar la imagen de la cámara.")));
  viewfinder.addEventListener("cancel", event => {
    event.preventDefault();
    if (!review.hidden) toggleReview(false);
    else recorder.stop();
  });
  cameraStop.addEventListener("click", () => recorder.stop());
  thumbnail.addEventListener("click", () => {
    toggleReview(true);
    back.focus();
  });
  back.addEventListener("click", () => {
    toggleReview(false);
    shutter.focus();
  });
  combined.addEventListener("click", () => {
    if (mode === "idle") void recorder.start({ withCamera: true });
  });
  shutter.addEventListener("click", async () => {
    if (shutter.disabled) return;
    takingPhoto = true;
    thumbnail.disabled = true;
    show("");
    updateShutter();
    try {
      const capture = recorder.takePhoto(() => snapshotVisitCamera(liveVideo));
      if (liveVideo.animate && !window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
        liveVideo.animate([{ opacity: .35 }, { opacity: 1 }], 160);
      }
      await capture;
    } catch (error) {
      show(error.message || "No pude tomar la foto.");
    } finally {
      takingPhoto = false;
      thumbnail.disabled = false;
      syncRescue();
      if (!rescue.size && !photoRescue.size && mode === "idle") window.removeEventListener("beforeunload", warnUnload);
    }
  });
  stopButton.addEventListener("click", () => recorder.stop());
  button.addEventListener("click", () => {
    if (mode === "idle") void recorder.start();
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
