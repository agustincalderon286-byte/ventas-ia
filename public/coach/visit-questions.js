/* Coach Jorge's questions about a recorded visit. Jorge asks them as a normal chat message (nothing stays
   pinned over the conversation) and the seller answers with a voice message or text; one answer can settle
   several, and each is saved where it belongs. */
(function () {
  "use strict";
  function init({ accountId, request, addMessage, openChat }) {
    let items = [], loading = null;
    const told = id => { try { return sessionStorage.getItem("tec-visit-told:" + accountId + ":" + id) === "1"; } catch { return false; } };
    const tell = id => { try { sessionStorage.setItem("tec-visit-told:" + accountId + ":" + id, "1"); } catch {} };
    const total = () => items.reduce((sum, item) => sum + item.questions.length, 0);
    // The same questions are asked once per session; new or remaining ones are asked again.
    const askedKey = item => "tec-visit-asked:" + accountId + ":" + item.id + ":" + item.questions.map(question => question.ask).join("|");

    function render() {
      for (const item of items) {
        if (!item.questions.length) continue;
        const key = askedKey(item);
        try { if (sessionStorage.getItem(key) === "1") continue; sessionStorage.setItem(key, "1"); } catch {}
        const who = item.host ? " con " + item.host : "";
        const count = item.questions.length;
        const list = item.questions.map((question, index) => (count > 1 ? (index + 1) + ". " : "") + question.ask).join("\n");
        const waiting = item.waiting.length ? "\n" + item.waiting.join("\n") : "";
        addMessage("Para terminar tu visita" + who + " me " + (count === 1 ? "falta 1 dato" : "faltan " + count + " datos") + ":\n" + list + waiting +
          "\nContéstame con un audio o escríbelo aquí abajo. Puedes contestar varias de una vez.");
      }
    }

    // A short account of what the demo left saved, once per visit.
    function announce(news) {
      for (const item of news || []) {
        if (told(item.id)) continue;
        tell(item.id);
        const who = item.host ? " con " + item.host : "";
        const saved = item.lines.length ? " Ya guardé: " + item.lines.join(" ") : "";
        const missing = item.questions ? "" : " No me falta nada.";
        addMessage("Listo, revisé tu demo" + who + "." + saved + missing);
        void request("/api/coach/visits/" + encodeURIComponent(item.id) + "/seen", { method: "POST", body: {} }).catch(() => null);
      }
    }

    async function refresh({ open = false } = {}) {
      if (loading) return loading;
      loading = (async () => {
        try {
          const result = await request("/api/coach/visits/pending");
          items = Array.isArray(result.items) ? result.items : [];
          if (result.news?.length) { if (open) openChat(); announce(result.news); }
          render();
        } catch { /* The next refresh tries again. */ }
        finally { loading = null; }
      })();
      return loading;
    }

    // Returns the text Jorge says, or null when the message was not an answer (the normal chat takes it).
    async function answer(text) {
      for (const item of items.filter(found => found.questions.length).slice(0, 2)) {
        let result;
        try { result = await request("/api/coach/visits/" + encodeURIComponent(item.id) + "/answer", { method: "POST", body: { text } }); }
        catch { continue; }
        if (!result?.understood) continue;
        if (result.later) { items = items.filter(found => found.id !== item.id); return "Va, lo dejamos para después. Te lo vuelvo a preguntar más tarde."; }
        const index = items.findIndex(found => found.id === item.id);
        const next = { ...item, questions: result.questions || [], waiting: result.waiting || [] };
        if (next.questions.length || next.waiting.length) items[index] = next; else items.splice(index, 1);
        // What is still missing is asked in its own message, after Jorge's reply to this answer.
        setTimeout(render, 50);
        const saved = result.saved?.length ? "Guardé: " + result.saved.join(" ") : "";
        const doubts = (result.clarify || []).join(" ");
        const left = next.questions.length ? "" : "Con eso quedó completa la visita.";
        return [saved || (doubts ? "" : "Anotado."), doubts, left].filter(Boolean).join(" ");
      }
      return null;
    }

    window.addEventListener("tec:offline-status", event => { if (event.detail?.analysis?.status === "completed") void refresh({ open: true }); });
    window.addEventListener("tec:coach-session-change", () => { items = []; });
    document.addEventListener("visibilitychange", () => { if (!document.hidden) void refresh(); });
    void refresh();
    return { answer, refresh, hasPending: () => total() > 0 };
  }
  window.TecVisitQuestions = { init };
})();
