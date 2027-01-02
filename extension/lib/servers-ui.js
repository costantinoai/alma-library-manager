/* ALMa Connector — server manager UI (shared).
 *
 * `almaServersUI.mount(container, { onActiveChange })` renders an
 * interactive list of ALMa servers into `container`:
 *   - configured servers + auto-detected running instances on the
 *     standard ports (DETECTED tag),
 *   - a live status dot per row (probed via /ping),
 *   - click a row to make it the active target,
 *   - change the address of a saved server (pencil) or remove it (×),
 *     Add detected ones,
 *   - one form (url + optional API key) that adds a server or changes one's
 *     address, with a host permission request for non-default origins.
 *
 * Used by the popup's in-panel Settings view and by the standalone
 * options page, so the two never drift. All DOM is built with nodes +
 * textContent — no innerHTML. Load it after lib/dom.js, lib/settings.js and
 * lib/outbox.js, which it reads.
 */
(function (root) {
  "use strict";

  const S = root.almaSettings;
  const OB = root.almaOutbox;
  const { clear, elem, svg } = root.almaDom;

  // The icons of the panel.
  const ICON_RECHECK = ["M23 4v6h-6", "M1 20v-6h6",
    "M3.5 9a9 9 0 0 1 14.9-3.4L23 10", "M1 14l4.6 4.4A9 9 0 0 0 20.5 15"];
  const ICON_CROSS = ["M18 6 6 18", "M6 6l12 12"];
  const ICON_PENCIL = ["M12 20h9", "M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z"];

  function mount(container, opts) {
    opts = opts || {};
    const onActiveChange = opts.onActiveChange || function () {};

    let candidates = [];   // [{url, apiKey, configured, online, version, probing}]
    let activeUrl = "";
    let outboxItems = []; // queued offline captures — shown so the queue is never invisible
    let syncing = false;

    // Draw the panel again from storage. A storage error is shown in place of
    // the panel, never as an empty list.
    async function refresh() {
      try {
        await reload();
      } catch (err) {
        clear(serversBox);
        clear(queueBox);
        serversBox.appendChild(elem("div", "sm-error", "Couldn't read the connector's storage: " + (err && err.message)));
      }
    }

    // Read the saved servers and the queue again, show them at once with
    // "checking" dots, then ping every server and show what answered.
    async function reload() {
      outboxItems = await OB.list();
      const loaded = await S.loadCandidates();
      activeUrl = loaded.activeUrl;
      candidates = loaded.candidates;
      candidates.forEach((c) => { c.probing = true; });
      render();

      await Promise.all(candidates.map(async (c) => {
        await S.probe(c);
        c.probing = false;
      }));
      render();
    }

    function visible() {
      // configured always; detected (well-known) only when online or still probing
      return candidates.filter((c) => c.configured || c.online || c.probing);
    }

    // Make a server the target of the next save. A detected one (a standard
    // port that is not saved yet) is saved by the same step.
    async function setActive(url) {
      await S.setActive(url);
      onActiveChange(url);
      await refresh();
    }
    // Forget a saved server; when it was the active one, the first that is
    // left becomes active.
    async function removeServer(url) {
      const st = await S.load();
      st.servers = st.servers.filter((s) => s.url !== url);
      if (st.activeUrl === url) st.activeUrl = st.servers[0] ? st.servers[0].url : "";
      await S.save(st);
      onActiveChange(st.activeUrl);
      await refresh();
    }

    // Draw the two parts that follow the state: the servers (the count,
    // Recheck and one row per server) and the offline queue. The form that
    // sits between them is not touched.
    function render() {
      clear(serversBox);
      clear(queueBox);

      // toolbar: count + recheck
      const bar = elem("div", "sm-bar");
      bar.appendChild(elem("span", "sm-count",
        visible().length + (visible().length === 1 ? " server" : " servers")));
      const recheck = elem("button", "sm-recheck");
      recheck.appendChild(svg({ paths: ICON_RECHECK, sw: "1.8" }));
      recheck.appendChild(document.createTextNode("Recheck"));
      recheck.addEventListener("click", refresh);
      bar.appendChild(recheck);
      serversBox.appendChild(bar);

      // list
      const list = elem("div", "sm-list");
      visible().forEach((c) => list.appendChild(row(c)));
      serversBox.appendChild(list);

      if (outboxItems.length) queueBox.appendChild(outboxSection());
    }

    // Offline queue: captures saved while their target ALMa was down
    // (lib/outbox.js). Surfaced here so queued work is visible and
    // recoverable — never a silent background state.
    function outboxSection() {
      const sec = elem("div", "ob-section");

      const head = elem("div", "ob-head");
      head.appendChild(elem("span", "sm-form-label ob-label",
        "Offline queue · " + outboxItems.length + (outboxItems.length === 1 ? " capture" : " captures")));
      const sync = elem("button", "ob-sync", syncing ? "Syncing…" : "Sync now");
      sync.disabled = syncing;
      sync.addEventListener("click", async () => {
        if (syncing) return;
        syncing = true;
        render();
        try { await OB.flushVia(S); } catch (e) { /* best effort */ }
        syncing = false;
        await refresh();
      });
      head.appendChild(sync);
      sec.appendChild(head);

      const list = elem("div", "ob-list");
      outboxItems.forEach((it) => {
        const held = it.status === "conflict" || it.status === "rejected";
        const r = elem("div", "ob-row" + (held ? " is-conflict" : ""));
        const label = (it.body && (it.body.title || it.body.doi || it.body.url)) || "Untitled capture";
        const title = elem("span", "ob-title", label);
        title.title = label;
        r.appendChild(title);
        r.appendChild(elem("span", "ob-target", "→ " + S.shortHost(it.url)));
        if (it.status === "conflict") {
          const tag = elem("span", "ob-tag", "different DB");
          tag.title = "Held — this address now serves a different database than the one this capture was queued for, or an ALMa too old to say which database it is. It will sync when the right instance is back.";
          r.appendChild(tag);
        } else if (it.status === "rejected") {
          // ALMa answered that this capture cannot be saved as it is: it is
          // not sent again, and the row says why.
          const tag = elem("span", "ob-tag", "refused");
          tag.title = "Held — ALMa refused this capture" + (it.lastError ? ": " + it.lastError : "") + ". Discard it, or open the paper's page and save it again.";
          r.appendChild(tag);
        } else if (it.attempts > 0) {
          const tag = elem("span", "ob-tag ob-retry", "retrying");
          tag.title = (it.attempts) + " failed " + (it.attempts === 1 ? "attempt" : "attempts") + (it.lastError ? " · " + it.lastError : "");
          r.appendChild(tag);
        } else {
          r.appendChild(elem("span", "sm-spacer", ""));
        }
        const rm = elem("button", "sm-remove");
        rm.title = "Discard this capture";
        rm.setAttribute("aria-label", "Discard queued capture: " + label);
        rm.appendChild(svg({ paths: ICON_CROSS, sw: "2.2" }));
        rm.addEventListener("click", async () => { await OB.remove(it.id, it.url); await refresh(); });
        r.appendChild(rm);
        list.appendChild(r);
      });
      sec.appendChild(list);
      return sec;
    }

    // One server: status dot, short name, address, its role (Active,
    // detected) and the action it offers (Add for a detected one, × for a
    // saved one). Clicking a row that is not active makes it active.
    function row(c) {
      const isActive = c.url === activeUrl;
      const r = elem("div", "sm-row" + (isActive ? " is-active" : ""));
      if (!isActive) {
        r.setAttribute("role", "button");
        r.setAttribute("tabindex", "0");
        r.addEventListener("click", () => setActive(c.url));
        r.addEventListener("keydown", (e) => {
          if (e.key === "Enter" || e.key === " ") { e.preventDefault(); setActive(c.url); }
        });
      }

      const dot = elem("span", "dot " + (c.probing ? "is-checking" : c.online ? "is-on" : "is-off"));
      r.appendChild(dot);

      const host = elem("span", "sm-host", S.shortHost(c.url));
      r.appendChild(host);

      // Under the name: the address, or why a server that answers cannot be used.
      const blocked = !c.probing && !c.online && c.problem !== "down";
      const url = elem("span", "sm-url" + (blocked ? " sm-blocked" : ""),
        blocked ? (c.problem === "key" ? "API key refused" : "not ALMa") : c.url.replace(/^https?:\/\//, ""));
      url.title = blocked ? c.url + ": " + S.offlineReason(c) : c.url + (c.version ? "  (ALMa " + c.version + ")" : "");
      r.appendChild(url);

      // right side: status/role + action
      if (isActive) {
        r.appendChild(elem("span", "sm-tag sm-active", "Active"));
      } else if (!c.configured) {
        r.appendChild(elem("span", "sm-tag sm-detected", "detected"));
      } else {
        r.appendChild(elem("span", "sm-tag sm-spacer", ""));
      }

      if (!c.configured) {
        const add = elem("button", "sm-add-btn", "Add");
        add.title = "Save this server";
        add.addEventListener("click", (e) => { e.stopPropagation(); setActive(c.url); });
        r.appendChild(add);
      } else {
        const edit = elem("button", "sm-edit");
        edit.title = "Change the address; the API key is kept";
        edit.setAttribute("aria-label", "Change the address of " + c.url);
        edit.appendChild(svg({ paths: ICON_PENCIL, sw: "2" }));
        edit.addEventListener("click", (e) => { e.stopPropagation(); form.change(c.url); });
        r.appendChild(edit);
        const rm = elem("button", "sm-remove");
        rm.title = "Remove server";
        rm.setAttribute("aria-label", "Remove " + c.url);
        rm.appendChild(svg({ paths: ICON_CROSS, sw: "2.2" }));
        rm.addEventListener("click", (e) => { e.stopPropagation(); removeServer(c.url); });
        r.appendChild(rm);
      }
      return r;
    }

    // The form that adds a server by address, with an optional API key; the new
    // server becomes the active one. Its `change(url)` turns it into the form
    // that gives a saved server a new address, until that is done or cancelled.
    function serverForm() {
      const form = elem("form", "sm-form");
      const label = elem("div", "sm-form-label");
      form.appendChild(label);
      let changing = ""; // the address being changed, or "" to add a server

      const urlIn = elem("input", "sm-input");
      urlIn.type = "text"; urlIn.spellcheck = false; urlIn.autocomplete = "off";
      urlIn.placeholder = "http://localhost:8000 or a LAN address";

      const keyIn = elem("input", "sm-input sm-input-key");
      keyIn.type = "password"; keyIn.spellcheck = false; keyIn.autocomplete = "off";

      const errorEl = elem("div", "sm-error");
      errorEl.hidden = true;

      const addBtn = elem("button", "sm-submit");
      addBtn.type = "submit";
      const cancelBtn = elem("button", "sm-cancel", "Cancel");
      cancelBtn.type = "button";
      cancelBtn.addEventListener("click", () => change(""));

      // Switch between adding ("") and changing the address of `url`.
      function change(url) {
        changing = url;
        label.textContent = url ? "Change the address of " + S.shortHost(url) : "Add a server";
        addBtn.textContent = url ? "Change" : "Add";
        cancelBtn.hidden = !url;
        keyIn.placeholder = url ? "New API key (empty: keep the saved one)" : "API key (optional)";
        urlIn.value = url; keyIn.value = ""; errorEl.hidden = true;
        if (url) { urlIn.focus(); urlIn.select(); }
      }

      const rowWrap = elem("div", "sm-form-row");
      rowWrap.appendChild(urlIn);
      rowWrap.appendChild(addBtn);
      rowWrap.appendChild(cancelBtn);
      form.appendChild(rowWrap);
      form.appendChild(keyIn);
      form.appendChild(errorEl);

      form.addEventListener("submit", async (e) => {
        e.preventDefault();
        errorEl.hidden = true;
        let url = String(urlIn.value || "").trim();
        if (!url) { showErr("Enter a server address."); return; }
        if (!/^https?:\/\//i.test(url)) url = "http://" + url;
        url = S.normUrl(url);
        if (!S.originPattern(url)) { showErr("That doesn't look like a valid URL."); return; }

        addBtn.disabled = true;
        try {
          // Firefox asks the user once for any host that is not a standard port.
          const granted = await S.ensureOrigin(url);
          if (!granted) { showErr("Permission to reach that host was denied."); return; }

          const key = String(keyIn.value || "");
          if (changing) {
            // What was queued for the old address moves along with the server.
            await S.changeAddress(changing, url, key);
            if (changing !== url) await OB.retarget(changing, url);
          } else {
            // Add it, or give an already saved server its new key.
            const st = await S.load();
            if (st.servers.some((s) => s.url === url)) {
              st.servers = st.servers.map((s) => (s.url === url ? { url, apiKey: key || s.apiKey } : s));
            } else {
              st.servers.push({ url, apiKey: key });
            }
            st.activeUrl = url; // a freshly added server becomes the target
            await S.save(st);
          }
          change("");
        } catch (err) {
          showErr("Couldn't save the server: " + (err && err.message));
          return;
        } finally {
          addBtn.disabled = false;
        }
        onActiveChange(url);
        await refresh();
      });

      function showErr(msg) { errorEl.textContent = msg; errorEl.hidden = false; }
      change("");
      return { element: form, change };
    }

    // The panel has three parts. The servers and the offline queue are drawn
    // again on every change. The form between them is built once, so an
    // address being typed, or an error under it, survives a redraw (the
    // servers are redrawn whenever one of them answers).
    const serversBox = elem("div");
    const queueBox = elem("div");
    clear(container);
    container.appendChild(serversBox);
    const form = serverForm();
    container.appendChild(form.element);
    container.appendChild(queueBox);

    refresh();
    return { refresh };
  }

  root.almaServersUI = { mount };
  if (typeof module !== "undefined" && module.exports) module.exports = root.almaServersUI;
})(typeof globalThis !== "undefined" ? globalThis : this);
