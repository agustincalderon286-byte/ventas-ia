(() => {
  // Personal themes (only "luna-azul", Rigoberto's) layer a look, a picture and a song over the CRM.
  const CRM_PERSONAL_THEMES = new Set(["luna-azul"]);
  const CRM_THEME_MUSIC_PAUSED_KEY = "cmwf-theme-music-paused";
  let themeMusic = null;

  function syncThemeMusicButton() {
    if (!themeMusic) return;
    const playing = !themeMusic.audio.paused;
    themeMusic.button.classList.toggle("is-playing", playing);
    themeMusic.button.setAttribute("aria-pressed", playing ? "true" : "false");
    themeMusic.button.setAttribute("aria-label", playing ? "Pausar la canción" : "Tocar la canción");
    themeMusic.icon.innerHTML = playing
      ? '<svg viewBox="0 0 16 16" width="14" height="14" fill="currentColor"><rect x="3" y="2" width="3.6" height="12" rx="1"/><rect x="9.4" y="2" width="3.6" height="12" rx="1"/></svg>'
      : '<svg viewBox="0 0 16 16" width="14" height="14" fill="currentColor"><path d="M4 2.2v11.6c0 .6.7 1 1.2.6l9-5.8a.7.7 0 0 0 0-1.2l-9-5.8C4.7 1.2 4 1.6 4 2.2Z"/></svg>';
  }

  function playThemeMusic() {
    if (!themeMusic) return;
    themeMusic.audio.play().catch(() => {
      // Browsers only allow sound after the first tap: start it then, unless it was paused.
      const startOnTap = () => {
        if (themeMusic && !themeMusic.pausedByUser) themeMusic.audio.play().catch(() => {});
      };
      window.addEventListener("pointerdown", startOnTap, { once: true, capture: true });
      window.addEventListener("keydown", startOnTap, { once: true, capture: true });
    });
  }

  // The song plays each time the CRM opens; the button pauses it (and it stays paused while this
  // tab is open) or plays it again.
  function setupThemeMusic(enabled) {
    if (!enabled) {
      if (themeMusic) {
        themeMusic.audio.pause();
        themeMusic.button.remove();
        themeMusic = null;
      }
      return;
    }
    if (themeMusic) return;
    const audio = new Audio("/api/metalworks-crm/theme/song");
    audio.preload = "auto";
    const button = document.createElement("button");
    button.type = "button";
    button.className = "crm-theme-music";
    button.innerHTML = '<span class="crm-theme-music-note" aria-hidden="true">♪</span><span class="crm-theme-music-icon" aria-hidden="true"></span>';
    themeMusic = { audio, button, icon: button.querySelector(".crm-theme-music-icon"), pausedByUser: false };
    try {
      themeMusic.pausedByUser = sessionStorage.getItem(CRM_THEME_MUSIC_PAUSED_KEY) === "1";
    } catch {}
    button.addEventListener("click", (event) => {
      event.stopPropagation();
      if (audio.paused) {
        themeMusic.pausedByUser = false;
        try { sessionStorage.removeItem(CRM_THEME_MUSIC_PAUSED_KEY); } catch {}
        if (audio.ended) audio.currentTime = 0;
        audio.play().catch(() => {});
      } else {
        themeMusic.pausedByUser = true;
        try { sessionStorage.setItem(CRM_THEME_MUSIC_PAUSED_KEY, "1"); } catch {}
        audio.pause();
      }
    });
    for (const type of ["play", "pause", "ended"]) audio.addEventListener(type, syncThemeMusicButton);
    document.body.appendChild(button);
    syncThemeMusicButton();
    if (!themeMusic.pausedByUser) playThemeMusic();
  }

  window.applyMetalworksPersonalTheme = (profile = {}) => {
    const theme = CRM_PERSONAL_THEMES.has(profile.theme) ? profile.theme : "";
    if (theme) {
      document.body.dataset.crmTheme = theme;
    } else {
      delete document.body.dataset.crmTheme;
    }
    setupThemeMusic(Boolean(theme && profile.themeSong));
  };
})();
