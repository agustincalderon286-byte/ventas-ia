// "Claves de API" panel: each CRM user creates and revokes the keys their digital assistant uses.
(() => {
  const panel = document.querySelector("[data-crm-api-keys]");

  if (!panel) {
    return;
  }

  const form = panel.querySelector("[data-crm-api-key-form]");
  const list = panel.querySelector("[data-crm-api-key-list]");
  const feedback = panel.querySelector("[data-crm-api-key-feedback]");
  const newKeyBox = panel.querySelector("[data-crm-api-key-new]");
  const tokenField = panel.querySelector("[data-crm-api-key-token]");
  const copyButton = panel.querySelector("[data-crm-api-key-copy]");
  const copySetupButton = panel.querySelector("[data-crm-api-key-copy-setup]");
  const apiBase = `${window.location.origin}/api/metalworks-crm/v1`;
  let lastToken = "";

  const escapeHtml = (value) =>
    String(value ?? "").replace(/[&<>"']/g, (character) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    })[character]);

  const formatDate = (value) => {
    if (!value) return "nunca";
    const date = new Date(value);
    return Number.isNaN(date.getTime())
      ? "—"
      : date.toLocaleString("es-US", { timeZone: "America/Chicago", dateStyle: "medium", timeStyle: "short" });
  };

  const say = (message, isError = false) => {
    feedback.textContent = message || "";
    feedback.dataset.state = isError ? "error" : "ok";
  };

  async function request(path, options = {}) {
    const response = await fetch(path, {
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      ...options,
    });
    const data = await response.json().catch(() => ({}));

    if (!response.ok) {
      throw new Error(data.error || "No se pudo completar.");
    }

    return data;
  }

  function render(keys = []) {
    if (!keys.length) {
      list.innerHTML = '<p class="crm-photo-help">Todavía no tienes claves.</p>';
      return;
    }

    list.innerHTML = keys
      .map(
        (key) => `
          <article class="crm-api-key-card">
            <strong>${escapeHtml(key.label)}</strong>
            <p>${escapeHtml(key.displayPrefix)} · creada ${escapeHtml(formatDate(key.createdAt))} · último uso ${escapeHtml(formatDate(key.lastUsedAt))}</p>
            ${
              key.active
                ? `<button type="button" class="crm-card-action" data-crm-api-key-revoke="${escapeHtml(key.id)}" data-label="${escapeHtml(key.label)}">Revocar ${escapeHtml(key.label)}</button>`
                : `<p>Revocada ${escapeHtml(formatDate(key.revokedAt))}</p>`
            }
          </article>`,
      )
      .join("");
  }

  async function load() {
    try {
      const data = await request("/api/metalworks-crm/api-keys");
      render(data.keys || []);
    } catch (error) {
      say(error.message, true);
    }
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const formData = new FormData(form);
    const label = String(formData.get("label") || "").trim();
    const password = String(formData.get("password") || "");

    if (!label) {
      say("Ponle nombre a la clave.", true);
      return;
    }

    try {
      const data = await request("/api/metalworks-crm/api-keys", {
        method: "POST",
        body: JSON.stringify({ label, password }),
      });
      lastToken = data.token || "";
      tokenField.textContent = lastToken;
      newKeyBox.hidden = !lastToken;
      form.reset();
      say(`Clave «${label}» creada. Cópiala ahora: no se vuelve a mostrar.`);
      await load();
    } catch (error) {
      form.elements.password.value = "";
      say(error.message, true);
    }
  });

  list.addEventListener("click", async (event) => {
    const button = event.target.closest("[data-crm-api-key-revoke]");

    if (!button) {
      return;
    }

    const label = button.dataset.label || "esta clave";

    if (!window.confirm(`¿Revocar «${label}»? El asistente que la use dejará de entrar al CRM de inmediato.`)) {
      return;
    }

    try {
      await request(`/api/metalworks-crm/api-keys/${encodeURIComponent(button.dataset.crmApiKeyRevoke)}/revoke`, {
        method: "POST",
        body: "{}",
      });
      say(`Clave «${label}» revocada.`);
      await load();
    } catch (error) {
      say(error.message, true);
    }
  });

  async function copy(text, message) {
    try {
      await navigator.clipboard.writeText(text);
      say(message);
    } catch {
      say("No pude copiar. Selecciona el texto y cópialo a mano.", true);
    }
  }

  copyButton.addEventListener("click", () => copy(lastToken, "Clave copiada."));

  copySetupButton.addEventListener("click", () =>
    copy(
      [
        "Vas a operar el CRM de Chicago Metal Works por su API.",
        `Dirección base: ${apiBase}`,
        "Autenticación: encabezado Authorization: Bearer <la clave que te di>. Guarda la clave en tu almacenamiento seguro y nunca la repitas.",
        `Antes de empezar, lee la guía completa: ${apiBase}/guide`,
        `Después pide GET ${apiBase}/me para confirmar quién eres.`,
      ].join("\n"),
      "Instrucciones copiadas. La clave va aparte.",
    ),
  );

  load();
})();
