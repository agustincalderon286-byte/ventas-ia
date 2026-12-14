(() => {
  const browser = window.SimpleWebAuthnBrowser;
  if (!browser?.browserSupportsWebAuthn() || location.hostname !== "crm.chicagometalworksandfencing.com") return;
  const login = document.querySelector("[data-passkey-login]");
  const form = document.querySelector("[data-passkey-form]");
  const call = (path, body = {}) => apiRequest("/api/metalworks-crm/passkeys/" + path, { method: "POST", body });
  if (login) {
    login.hidden = false;
    login.onclick = async () => {
      login.disabled = true;
      try {
        const optionsJSON = await call("login");
        const response = await browser.startAuthentication({ optionsJSON });
        await call("verify", response);
        location.assign(getPostLoginDestination());
      } catch {
        setFeedback("No se completó el acceso. Puedes volver a intentar o entrar con tu contraseña.", "error");
      } finally {
        login.disabled = false;
      }
    };
  }
  if (form) {
    form.hidden = false;
    form.onsubmit = async event => {
      event.preventDefault();
      const revoke = event.submitter?.value === "revoke";
      if (revoke && !confirm("¿Quitar todas tus llaves del CRM? Podrás entrar con tu contraseña.")) return;
      const result = form.querySelector("output");
      const password = form.elements.password.value;
      form.reset();
      const controls = form.querySelectorAll("button");
      controls.forEach(button => button.disabled = true);
      result.textContent = "Verificando…";
      try {
        if (revoke) {
          await call("revoke", { password });
          result.textContent = "Llaves desactivadas en el CRM.";
        } else {
          const optionsJSON = await call("register", { password });
          const response = await browser.startRegistration({ optionsJSON });
          await call("save", response);
          result.textContent = "Llave activada. Ya puedes usarla al entrar al CRM.";
        }
      } catch {
        result.textContent = "No se completó el cambio. Comprueba tu contraseña y las llaves de este dispositivo.";
      } finally {
        controls.forEach(button => button.disabled = false);
      }
    };
  }
})();
