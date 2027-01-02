/* ALMa Connector — popup controller.
 *
 * Flow:
 *   1. Probe servers (configured + standard ports), pick a live one, show
 *      it in the connection-pill dropdown.
 *   2. Identify the paper (URL baseline → injected DOM read → PDF scan).
 *   3. Look it up: if it's already in the Library / Reading list, show a
 *      calm "already saved" ribbon and pre-select its rating + destination.
 *   4. The rating + destination are SELECTORS — nothing is written until
 *      the explicit **Save** button. **Cancel** closes without doing
 *      anything.
 *   5. After a save, show success + **Undo** (reverses the save) / **Done**.
 *
 * All dynamic UI is built with DOM nodes + textContent — no innerHTML.
 */
(function () {
  "use strict";

  const api = globalThis.browser || globalThis.chrome;
  const A = globalThis.almaExtract;
  const S = globalThis.almaSettings;
  const SUI = globalThis.almaServersUI;
  const OB = globalThis.almaOutbox;
  const { clear, svg } = globalThis.almaDom;
  const STAR_PATH = "M12 2l3 6.5 7 .8-5.2 4.8L18.4 22 12 18.3 5.6 22l1.6-7.9L2 9.3l7-.8z";

  const RESTRICTED = /^(about:|moz-extension:|chrome:|chrome-extension:|view-source:|resource:|edge:|data:)/i;

  const el = (id) => document.getElementById(id);
  const $conn = el("conn"), $connLabel = el("conn-label");
  const $menu = el("srv-menu"), $connWrap = el("conn-wrap");
  const $empty = el("empty"), $emptyTitle = el("empty-title"), $emptySub = el("empty-sub");
  const $main = el("main"), $paper = el("paper");
  const $title = el("title"), $badges = el("badges"), $meta = el("meta");
  const $detectedText = el("detected-text");
  const $savedRibbon = el("saved-ribbon"), $savedRibbonText = el("saved-ribbon-text"), $savedRating = el("saved-rating");
  const $savedOpen = el("saved-open");
  const $rating = el("rating"), $dest = el("dest"), $destLabel = el("dest-label"), $result = el("result");
  const $commitPre = el("commit-pre"), $commitPost = el("commit-post");
  const $cancel = el("cancel"), $saveBtn = el("save-btn"), $undoBtn = el("undo-btn"), $doneBtn = el("done-btn");
  const $settings = el("settings"), $serverManager = el("server-manager"), $settingsBack = el("settings-back");
  const $collLabel = el("coll-label"), $collRow = el("coll-row"), $collNew = el("coll-new");
  const $collChips = el("coll-chips");

  // The save contract this popup speaks (lib/contract.js).
  const CONTRACT = globalThis.almaContract;

  let candidates = [], active = null, detected = null;
  let destination = "library", selectedRating = "add";
  let menuOpen = false, mainView = "main", managerCtl = null;
  let membership = null;   // /lookup result, or null
  let undoToken = null;    // from the last successful save
  let undoTarget = null;   // { url, apiKey } of the server that PERFORMED the
                           // save — Undo must go there, not to whatever server
                           // is active when the button is clicked (the same
                           // paper id can exist in another instance's DB)
  let committed = false;   // a save went through: the receipt and Undo are shown
  let saving = false;      // a save is on its way to ALMa
  let resolving = false;   // fetching the title from the identifier for preview
  let collections = null;  // [{id,name,item_count}] from the server; null = unsupported/unknown → picker hidden
  let collectionSel = "";  // "" = none · a collection id · "__new__"
  let membershipSeq = 0;   // stale-response guards: switching servers mid-fetch
  let collectionsSeq = 0;  // must not let the old server's response win

  const connected = () => !!(active && active.online);
  // The target answers, but its address or API key is wrong: waiting does not help.
  const setWrong = () => active.problem === "key" || active.problem === "other";

  // Draw `n` filled stars out of five into `box`.
  function fillStars(box, n) {
    clear(box);
    for (let i = 1; i <= 5; i++) {
      const filled = i <= n;
      box.appendChild(svg({
        paths: [STAR_PATH], sw: "1.6", cls: filled ? "star-on" : "star-off",
        fill: filled ? "currentColor" : "none",
      }));
    }
  }

  // -------------------------------------------------------------------
  // Server probing + selection
  // -------------------------------------------------------------------
  // Find out which ALMa the popup talks to and whether it answers. The target
  // stays the server the user selected, also when it is down: a save made then
  // is queued for THAT instance and never lands in another running ALMa.
  async function probeServers() {
    let loaded;
    try {
      loaded = await S.loadCandidates();
    } catch (err) {
      // Without the saved servers there is no target to offer: say so.
      setConnLabel("off", "no settings");
      result("error", "Couldn't read the connector's settings: " + (err && err.message));
      return;
    }
    candidates = loaded.candidates;

    const probes = candidates.map(async (c) => {
      await S.probe(c);
      // Remember which DB lives at this URL so an offline capture can be
      // bound to the intended instance and verified at delivery time. A
      // failure to store it is logged; the popup works without it.
      if (c.online && c.instance) {
        await OB.recordIdentity(c.url, c.instance)
          .catch((err) => console.error("ALMa connector: server identity not stored", err));
      }
    });

    // Activate on the ACTIVE server's probe alone — don't hold the popup
    // hostage to another configured-but-down server's 1.5s ping timeout.
    // The active server is always one of the candidates (settings.load).
    const target = candidates.find((c) => c.url === loaded.activeUrl);
    await probes[candidates.indexOf(target)];
    active = target;
    renderConn();
    refreshActionState();
    loadCollections();

    // Late-landing probes refresh the dropdown dots when they complete.
    Promise.all(probes).then(() => {
      renderConn(); refreshActionState();
      if (collections === null && connected()) loadCollections();
    });
  }

  // The servers the dropdown lists: the saved ones, and a standard port only
  // when an ALMa answers there.
  function visibleCandidates() {
    return candidates.filter((c) => c.configured || c.online);
  }
  // Draw the connection pill (dot, short name, tooltip) and its dropdown.
  function renderConn() {
    setConnLabel(active.online ? "on" : "off", S.shortHost(active.url));
    if (active.online) {
      $conn.title = "Connected to " + active.url + (active.version ? " (ALMa " + active.version + ")" : "");
    } else {
      $conn.title = S.offlineReason(active) + (setWrong() ? " Set it right in Servers." : " Is it running?");
    }
    renderMenu();
  }
  function setConnLabel(state, label) { $conn.className = "conn is-" + state; $connLabel.textContent = label; }
  // Draw the dropdown: one row per server, then the link to the Servers panel.
  function renderMenu() {
    clear($menu);
    visibleCandidates().forEach((c) => {
      const item = document.createElement("button");
      item.className = "srv-item" + (active && c.url === active.url ? " is-active" : "");
      item.setAttribute("role", "option");
      item.setAttribute("data-url", c.url);
      item.setAttribute("aria-selected", String(!!(active && c.url === active.url)));
      const dot = document.createElement("span");
      dot.className = "dot is-" + (c.online ? "on" : "off");
      item.appendChild(dot);
      const host = document.createElement("span");
      host.className = "srv-host"; host.textContent = S.shortHost(c.url);
      item.appendChild(host);
      const url = document.createElement("span");
      url.className = "srv-url"; url.textContent = c.url.replace(/^https?:\/\//, "");
      item.appendChild(url);
      if (!c.configured) { const t = document.createElement("span"); t.className = "srv-tag srv-detected"; t.textContent = "detected"; item.appendChild(t); }
      else { item.appendChild(document.createElement("span")); }
      if (active && c.url === active.url) item.appendChild(svg({ cls: "srv-check", sw: "2.4", paths: ["M20 6 9 17l-5-5"] }));
      $menu.appendChild(item);
    });
    const manage = document.createElement("button");
    manage.className = "srv-manage";
    manage.textContent = "Manage servers…";
    manage.addEventListener("click", showSettings);
    $menu.appendChild(manage);
  }
  // Open or close the dropdown (no argument: flip it).
  function toggleMenu(open) {
    menuOpen = open === undefined ? !menuOpen : open;
    $menu.hidden = !menuOpen;
    $conn.setAttribute("aria-expanded", String(menuOpen));
  }
  // The user picked a server in the dropdown: it becomes the target at once,
  // and the choice is saved so the next popup opens on it.
  async function selectServer(url) {
    const chosen = candidates.find((c) => c.url === url);
    if (!chosen) return;
    active = chosen;
    chosen.configured = true; // a detected server is saved by picking it
    toggleMenu(false);
    renderConn();
    refreshActionState();
    loadCollections();
    refreshMembership();
    try {
      await S.setActive(url);
    } catch (err) {
      result("error", "Couldn't remember this choice: " + (err && err.message));
    }
  }

  // -------------------------------------------------------------------
  // Settings panel
  // -------------------------------------------------------------------
  // Show the Servers panel over the paper. The server manager is built the
  // first time and redrawn after that.
  function showSettings() {
    toggleMenu(false);
    $empty.classList.remove("show");
    $main.classList.add("hide");
    $settings.classList.remove("hide");
    if (!managerCtl) managerCtl = SUI.mount($serverManager, { onActiveChange: () => { probeServers().then(refreshMembership); } });
    else managerCtl.refresh();
  }
  // Back to the paper (or the empty state), with the servers probed again
  // because the panel may have changed them.
  function hideSettings() {
    $settings.classList.add("hide");
    if (mainView === "empty") $empty.classList.add("show"); else $main.classList.remove("hide");
    probeServers().then(refreshMembership);
  }

  // -------------------------------------------------------------------
  // Identification
  // -------------------------------------------------------------------
  function urlBaseline(url) {
    const arxivId = A.arxivIdFromUrl(url);
    const doi = A.doiFromUrl(url) || (arxivId ? A.arxivToDoi(arxivId) : "");
    const via = [];
    if (A.doiFromUrl(url)) via.push("page URL"); else if (arxivId) via.push("arXiv id");
    return { url, doi, arxivId, openalexId: "", title: "", authors: "", year: null, journal: "", abstract: "", isPdf: A.looksLikePdfUrl(url), detectedVia: via };
  }
  async function injectDomExtract(tabId) {
    try {
      await api.scripting.executeScript({ target: { tabId }, files: ["lib/extract.js"] });
      const out = await api.scripting.executeScript({ target: { tabId }, func: () => globalThis.almaExtract.extractFromDocument(document, location.href) });
      return (out && out[0] && out[0].result) || null;
    } catch (e) { return null; }
  }
  async function injectPdfScan(tabId) {
    try {
      const out = await api.scripting.executeScript({
        target: { tabId },
        func: async () => {
          try {
            const A = globalThis.almaExtract;
            const grab = async (range) => {
              try {
                const r = await fetch(location.href, range ? { headers: { Range: range } } : undefined);
                if (!r.ok && r.status !== 206) return null;
                return { buf: await r.arrayBuffer(), partial: r.status === 206 };
              } catch (e) { return null; }
            };
            // DOIs live in the Info dict / XMP packet near the head or in the
            // trailer at the tail — slice those instead of pulling a multi-MB
            // document through the popup. A server that ignores Range just
            // answers 200 with the whole file, which the head pass then covers
            // (partial=false → skip the tail fetch).
            const head = await grab("bytes=0-524287");
            let doi = head ? A.extractDoiFromPdfBytes(head.buf) : "";
            if (!doi && head && head.partial) {
              const tail = await grab("bytes=-262144");
              if (tail) doi = A.extractDoiFromPdfBytes(tail.buf);
            }
            if (!doi && !head) {
              // Range request itself failed — fall back to the full download.
              const full = await grab(null);
              if (full) doi = A.extractDoiFromPdfBytes(full.buf);
            }
            return doi || "";
          } catch (e) { return ""; }
        },
      });
      return (out && out[0] && out[0].result) || "";
    } catch (e) { return ""; }
  }
  function merge(base, dom) {
    if (!dom) return base;
    const pick = (a, b) => (a && String(a).trim() ? a : b);
    const via = [];
    (dom.detectedVia || []).forEach((v) => via.push(v));
    (base.detectedVia || []).forEach((v) => { if (!via.includes(v)) via.push(v); });
    return {
      url: base.url, doi: pick(dom.doi, base.doi), arxivId: pick(dom.arxivId, base.arxivId),
      openalexId: pick(dom.openalexId, base.openalexId), title: pick(dom.title, base.title),
      authors: pick(dom.authors, base.authors), year: dom.year || base.year,
      journal: pick(dom.journal, base.journal), abstract: pick(dom.abstract, base.abstract),
      isPdf: dom.isPdf || base.isPdf, detectedVia: via,
    };
  }
  async function identify(tab) {
    const base = urlBaseline(tab.url || "");
    const dom = await injectDomExtract(tab.id);
    let paper = merge(base, dom);
    if (!paper.doi && paper.isPdf) {
      const pdfDoi = A.cleanDoi(await injectPdfScan(tab.id));
      if (pdfDoi) { paper.doi = pdfDoi; if (!paper.detectedVia.includes("PDF metadata")) paper.detectedVia.push("PDF metadata"); }
    }
    return paper;
  }

  // -------------------------------------------------------------------
  // Rendering
  // -------------------------------------------------------------------
  function showEmpty(title, sub) {
    mainView = "empty"; $main.classList.add("hide"); $empty.classList.add("show");
    if (title) $emptyTitle.textContent = title;
    if (sub) $emptySub.textContent = sub;
  }
  function renderRatingStars() {
    $rating.querySelectorAll("button").forEach((btn) => fillStars(btn.querySelector(".stars"), parseInt(btn.getAttribute("data-stars"), 10) || 0));
  }
  // A badge is a <span>; pass `copyText` to make it a click-to-copy <button>
  // (identifiers are the thing you want on the clipboard — for a citation
  // manager, an email, a search box).
  function badge(text, cls, copyText) {
    const node = document.createElement(copyText ? "button" : "span");
    node.className = "badge " + (cls || "") + (copyText ? " is-copy" : "");
    node.textContent = text;
    node.title = copyText ? "Click to copy " + copyText : text;
    if (copyText) {
      node.addEventListener("click", async () => {
        try { await navigator.clipboard.writeText(copyText); } catch (e) { return; }
        const prev = node.textContent;
        node.textContent = "Copied ✓";
        node.classList.add("is-copied");
        setTimeout(() => { node.textContent = prev; node.classList.remove("is-copied"); }, 1200);
      });
    }
    return node;
  }
  function renderPaper(p) {
    mainView = "main";
    // With the Servers panel open the paper is drawn behind it; Back shows it.
    if ($settings.classList.contains("hide")) {
      $empty.classList.remove("show");
      $main.classList.remove("hide");
    }
    if (p.title) { $title.textContent = p.title; $title.classList.remove("is-untitled"); }
    else if (resolving) { $title.textContent = "Resolving title…"; $title.classList.add("is-untitled"); }
    else if (p.doi || p.arxivId) { $title.textContent = "Title couldn't be fetched — it'll fill in on save"; $title.classList.add("is-untitled"); }
    else { $title.textContent = "Couldn't read a title"; $title.classList.add("is-untitled"); }

    clear($badges);
    if (p.arxivId) $badges.appendChild(badge("arXiv:" + p.arxivId, "arxiv", p.arxivId));
    if (p.doi) $badges.appendChild(badge(p.doi, "doi", p.doi));
    if (p.isPdf) $badges.appendChild(badge("PDF", "pdf"));

    const bits = [];
    if (p.authors) bits.push(shorten(p.authors, 80));
    if (p.year) bits.push(String(p.year));
    if (p.journal) bits.push(p.journal);
    clear($meta);
    bits.forEach((b, i) => {
      if (i > 0) { const sep = document.createElement("span"); sep.className = "sep"; sep.textContent = "·"; $meta.appendChild(sep); }
      $meta.appendChild(document.createTextNode(b));
    });
    $meta.style.display = bits.length ? "" : "none";

    const via = (p.detectedVia || []).filter(Boolean);
    $detectedText.textContent = via.length ? "Detected via " + via.join(", ") : "No identifier found on this page";
    refreshActionState();
  }

  // -------------------------------------------------------------------
  // "File under" — optional collection filing at save time
  // -------------------------------------------------------------------
  // Every state is VISIBLE (no silent hiding):
  //   ready        chips: None · <collections> · ＋ New collection…
  //   empty        just the ＋ New chip, with a quiet hint
  //   unsupported  the active ALMa predates /extension/collections → a
  //                muted note says so (a hidden feature reads as broken)
  //   offline      section absent — filing can't be offered truthfully
  //                (queued captures deliver without it)
  let collectionsState = "loading"; // "ready" | "unsupported" | "error" | "loading"
  async function loadCollections() {
    const seq = ++collectionsSeq;
    if (!connected()) { collections = null; collectionsState = "loading"; renderCollections(); return; }
    let next = null, state = "error";
    try {
      const res = await S.request(active, "/collections");
      if (res.ok) {
        const data = await res.json();
        if (Array.isArray(data.collections)) { next = data.collections; state = "ready"; }
      } else if (res.status === 404) {
        state = "unsupported"; // older ALMa build — say so, don't vanish
      }
    } catch (e) { state = "error"; }
    if (seq !== collectionsSeq) return; // a newer load (server switch) owns the UI
    collections = next;
    collectionsState = state;
    renderCollections();
  }
  // Always-visible wrapping chips — no dropdown of any kind. Anything that
  // floats or expands over the popup fights the popup window's document-sized
  // bounds and gets cut; chips wrap in normal flow and the shelf scrolls
  // internally past ~3 rows.
  function collOptions() {
    const memberIds = new Set(((membership && membership.collections) || []).map((c) => c.id));
    const opts = [];
    if ((collections || []).length) {
      opts.push({ value: "", label: "None", title: "Don't file into a collection" });
    }
    (collections || []).forEach((c) => {
      const already = memberIds.has(c.id);
      opts.push({
        value: c.id,
        label: c.name,
        member: already,
        title: already
          ? c.name + " — already holds this paper"
          : c.name + (c.item_count ? " · " + c.item_count + (c.item_count === 1 ? " paper" : " papers") : ""),
      });
    });
    opts.push({ value: "__new__", label: "＋ New collection…", title: "Create a collection and file this paper into it" });
    return opts;
  }
  function collNote(text) {
    const note = document.createElement("div");
    note.className = "coll-hint";
    note.textContent = text;
    return note;
  }
  function renderCollections() {
    // Offline / still probing → no section (filing can't be offered).
    const show = !rateOnly() && connected() && collectionsState !== "loading" && collectionsState !== "error";
    $collLabel.hidden = !show;
    $collRow.hidden = !show;
    if (!show) { collectionSel = ""; return; }
    clear($collChips);
    if (collectionsState === "unsupported") {
      collectionSel = "";
      $collChips.appendChild(collNote("This ALMa build doesn't support collections yet — update ALMa to file papers."));
      $collNew.hidden = true;
      return;
    }
    const opts = collOptions();
    if (!opts.some((o) => o.value === collectionSel)) collectionSel = ""; // chosen collection vanished on refresh
    opts.forEach((o) => {
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "coll-chip" + (o.member ? " is-member" : "");
      chip.setAttribute("role", "radio");
      chip.setAttribute("aria-checked", String(o.value === collectionSel));
      chip.setAttribute("data-value", o.value);
      chip.textContent = o.label;
      chip.title = o.title;
      $collChips.appendChild(chip);
    });
    if (!(collections || []).length) {
      $collChips.appendChild(collNote("No collections yet — create the first one."));
    }
    $collNew.hidden = collectionSel !== "__new__";
  }
  function selectCollection(value) {
    // Tapping the selected chip again deselects (back to no filing).
    collectionSel = value === collectionSel && value !== "" ? "" : value;
    renderCollections();
    if (collectionSel === "__new__") $collNew.focus();
  }
  // The user's chosen filing, or {} when none / picker hidden.
  function collectionChoice() {
    if (!Array.isArray(collections) || $collRow.hidden) return {};
    if (collectionSel === "__new__") {
      const name = $collNew.value.trim();
      return name ? { collection_name: name } : {};
    }
    return collectionSel ? { collection_id: collectionSel } : {};
  }

  // -------------------------------------------------------------------
  // Membership (already in Library / Reading list?)
  // -------------------------------------------------------------------
  function ratingToStars(r) { r = parseInt(r, 10) || 0; return Math.max(0, Math.min(5, r)); }
  function starsToRating(r) { r = parseInt(r, 10) || 0; return r >= 5 ? "love" : r >= 4 ? "like" : "add"; }

  async function refreshMembership() {
    if (!detected || !connected() || !saveable() || committed) return;
    const seq = ++membershipSeq;
    // If the page gave us no title (e.g. a PDF), ask the server to resolve
    // it from the identifier so we can show the real title now, not on save.
    const needResolve = !(detected.title && detected.title.trim());
    if (needResolve) { resolving = true; renderPaper(detected); }
    let next = null;
    try {
      const res = await S.request(active, "/lookup", {
        body: { doi: detected.doi || null, openalex_id: detected.openalexId || null, title: detected.title || null, year: detected.year || null, resolve: needResolve },
      });
      next = res.ok ? await res.json() : null;
    } catch (e) { next = null; }
    if (seq !== membershipSeq) return; // superseded (server switch) — stale response must not win
    membership = next;
    resolving = false;

    // Fill in metadata we couldn't scrape, from the resolved result.
    if (membership && !(detected.title && detected.title.trim())) {
      if (membership.title) detected.title = membership.title;
      if (!detected.authors && membership.authors) detected.authors = membership.authors;
      if (!detected.year && membership.year) detected.year = membership.year;
      if (!detected.journal && membership.journal) detected.journal = membership.journal;
      if (!detected.openalexId && membership.openalex_id) detected.openalexId = membership.openalex_id;
    }
    renderPaper(detected);
    applyMembership();
    renderCollections(); // refresh the "already in" markers
  }
  function applyMembership() {
    const m = membership;
    if (m && m.found && m.in_library) {
      const reading = String(m.reading_status || "") === "reading";
      $savedRibbon.hidden = false;
      $savedRibbon.className = "saved-ribbon" + (reading ? " is-reading" : "");
      $savedRibbonText.textContent = reading ? "On your Reading list" : "In your Library";
      fillStars($savedRating, ratingToStars(m.rating));
      // Deep-link into the ALMa Library view of this exact paper (the web
      // app reads #/library?paper=<id> and opens it).
      if (m.paper_id && active) {
        $savedOpen.href = active.url + "/#/library?paper=" + encodeURIComponent(m.paper_id);
        $savedOpen.hidden = false;
      } else {
        $savedOpen.hidden = true;
      }
      $paper.classList.toggle("is-reading", reading);
      $paper.classList.toggle("is-saved", !reading);
      selectRating(starsToRating(m.rating));
      setDestination(reading ? "reading_list" : "library");
    } else if (m && m.found && m.rating >= 4) {
      // Liked or Loved, not saved: the paper teaches ALMa but is not in the Library.
      $savedRibbon.hidden = false;
      $savedRibbon.className = "saved-ribbon";
      $savedRibbonText.textContent = "Rated, not saved";
      fillStars($savedRating, ratingToStars(m.rating));
      $savedOpen.hidden = true;
      $paper.classList.remove("is-saved", "is-reading");
      selectRating(starsToRating(m.rating));
    } else {
      $savedRibbon.hidden = true;
      $paper.classList.remove("is-saved", "is-reading");
    }
    updatePrimaryAction();
  }

  // Add saves. Like and Love rate the paper and save nothing, so the button says
  // which one will happen, and the destination and collection do not apply.
  function rateOnly() { return selectedRating !== "add"; }
  function verbLabel() { return selectedRating === "love" ? "Love" : "Like"; }
  function updatePrimaryAction() {
    const isMember = !!(membership && membership.found && membership.in_library);
    const later = queueable();
    if (rateOnly()) $saveBtn.textContent = later ? verbLabel() + " for later" : verbLabel() + " in ALMa";
    else if (later) $saveBtn.textContent = "Save for later";
    else $saveBtn.textContent = isMember ? "Update" : "Save to ALMa";
    $destLabel.hidden = rateOnly();
    $dest.hidden = rateOnly();
    renderCollections();
  }

  // -------------------------------------------------------------------
  // Selectors (no commit)
  // -------------------------------------------------------------------
  // Like and Love rate a paper without saving it. That holds only when ALMa
  // and the connector speak the same save contract: an older ALMa would save
  // the paper, and a newer one refuses the request. On a mismatch only Add is
  // offered. With ALMa down the contract cannot be read, so nothing is held back.
  function rateOnlyOffered() {
    return !connected() || active.contract === CONTRACT;
  }
  // Choose Add, Like or Love (a rating that is not offered becomes Add).
  function selectRating(r) {
    if (r !== "add" && !rateOnlyOffered()) r = "add";
    selectedRating = r;
    $rating.querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b.getAttribute("data-rating") === r)));
    updatePrimaryAction();
  }
  // Choose where Add puts the paper: the Library or the Reading list.
  function setDestination(d) {
    destination = d;
    $dest.querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b.getAttribute("data-dest") === d)));
  }

  // The page gave something ALMa can find the paper by.
  function saveable() {
    return !!(detected && (detected.doi || detected.openalexId || (detected.title && detected.title.trim())));
  }
  // There is a paper and a target, but the target does not accept a save now
  // (down, or it refuses the API key): Save stores the capture for later.
  function queueable() {
    return !!active && !connected() && saveable();
  }
  // Work out, from the current state, whether Save can be pressed, what it
  // reads, and the standing message under it. Called after every change of
  // server, paper or membership.
  function refreshActionState() {
    // A receipt is shown, or a save is on its way: leave both alone.
    if (committed || saving) return;
    // Still asking which ALMa answers: nothing to offer or report yet.
    if (!active) { $saveBtn.disabled = true; return; }
    $saveBtn.disabled = !saveable();
    // Like and Love are switched off when the two sides do not speak the same
    // contract, and a choice made before that was known falls back to Add.
    const likeAndLove = rateOnlyOffered();
    $rating.querySelectorAll('button:not([data-rating="add"])').forEach((b) => { b.disabled = !likeAndLove; });
    if (!likeAndLove && rateOnly()) selectRating("add");
    updatePrimaryAction();

    const host = S.shortHost(active.url);
    const toServers = { standing: true, link: { text: "Servers", action: showSettings } };
    if (queueable()) {
      // The save cannot go through now, so it will be queued for this server.
      result("info", S.offlineReason(active) + (setWrong()
        ? " Save will queue this until it is set right in "
        : " Save will queue this and sync when it's back. To check the address, open "), toServers);
    } else if (!connected()) {
      // No target that answers and nothing to queue.
      if (detected) {
        result("error", S.offlineReason(active) + (setWrong()
          ? " Set it right in " : " Pick a running server in "), toServers);
      }
    } else if (detected && !saveable()) {
      result("info", "No DOI, identifier, or title found — open the paper's article page and try again.", { standing: true });
    } else if (!likeAndLove) {
      // Say which side to update. Anything but a newer ALMa is an older one.
      result("info", active.contract > CONTRACT
        ? "This connector is older than ALMa at " + host + ", so Like and Love are off until Firefox updates it. Add works."
        : "ALMa at " + host + " is older than this connector, so Like and Love are off: there they would save the paper. Add works; update ALMa to rate without saving.",
        { standing: true });
    } else if (resultIsStanding) {
      // Nothing to report any more; a receipt or a notice stays.
      hideResult();
    }
  }

  // Drain the offline queue: deliver each capture to the instance it was
  // queued for, verified by /ping identity (see lib/outbox.js). Best-effort;
  // surfaces a brief result only when something actually changed.
  async function flushOutbox() {
    let summary;
    try {
      if ((await OB.count()) === 0) return;
      summary = await OB.flushVia(S);
    } catch (err) {
      if (!committed) result("error", "Couldn't sync the offline queue: " + (err && err.message));
      return;
    }
    if (committed) return;
    const papers = (n) => n + (n === 1 ? " queued paper" : " queued papers");
    if (summary.delivered > 0) {
      result("success", "Synced " + papers(summary.delivered) +
        (summary.remaining ? " · " + summary.remaining + " still waiting" : ""));
    } else if (summary.rejected > 0) {
      // ALMa answered that these can never be saved as they are: they are
      // held, and the Servers panel shows the reason for each.
      result("error", "ALMa refused " + papers(summary.rejected) + " — see why in ",
        { link: { text: "Servers", action: showSettings } });
    } else if (summary.conflicts > 0) {
      result("info", summary.conflicts + (summary.conflicts === 1 ? " queued capture is" : " queued captures are") +
        " for a different database than the one now at this address — held until the right one is back.");
    }
  }

  // -------------------------------------------------------------------
  // Commit / Undo
  // -------------------------------------------------------------------
  // Lock or unlock the rating, destination and collection choices.
  function setSelectorsDisabled(d) {
    document.querySelectorAll("#rating button, #dest button, #coll-chips button").forEach((b) => (b.disabled = d));
    $collNew.disabled = d;
  }
  // A save went through: lock the choices and offer Undo and Done.
  function enterCommitted() {
    committed = true; setSelectorsDisabled(true);
    $commitPre.classList.add("hide"); $commitPost.classList.remove("hide");
    $undoBtn.disabled = false;
  }
  // The save was undone: back to the choices and the Save button.
  function exitCommitted() {
    committed = false; setSelectorsDisabled(false);
    $commitPost.classList.add("hide"); $commitPre.classList.remove("hide");
    // Recompute the Save button through the one shared path — it knows the
    // offline-queueable case (server down but a target selected), so undoing
    // a queued capture leaves "Save for later" clickable, not a dead button.
    refreshActionState();
  }

  // The save request: the choices, the contract, and what the page gave.
  function buildBody() {
    const coll = collectionChoice();
    return {
      action: selectedRating, contract: CONTRACT,
      destination: rateOnly() ? "library" : destination,
      doi: detected.doi || null, openalex_id: detected.openalexId || null,
      title: detected.title || null, url: detected.url || null,
      authors: detected.authors || null, year: detected.year || null,
      journal: detected.journal || null, abstract: detected.abstract || null,
      collection_id: rateOnly() ? null : coll.collection_id || null,
      collection_name: rateOnly() ? null : coll.collection_name || null,
    };
  }

  // Queue a capture for delivery when the (down) target server returns. Bound
  // to the active server URL + its last-known identity, so it can only ever be
  // delivered to the database it was meant for — never another instance.
  async function queueForLater(body, afterDrop) {
    const targetUrl = active.url;
    let queued;
    try {
      queued = await OB.enqueue(targetUrl, body);
    } catch (err) {
      // Not stored: say so, never "Queued".
      result("error", "Couldn't store this capture for later: " + (err && err.message));
      $saveBtn.disabled = false;
      return;
    }
    if (queued.full) { result("error", "Offline queue is full (" + OB.MAX_ITEMS + "). Open ALMa to sync first."); $saveBtn.disabled = false; return; }
    const n = await OB.count();
    undoToken = { __queued: { id: queued.item.id, url: targetUrl } };
    result("info",
      (afterDrop ? "Connection lost — queued for " : "Queued for ") + S.shortHost(targetUrl) +
      " · syncs when that ALMa is back" + (n > 1 ? " · " + n + " waiting" : ""),
      { title: body.title || (detected && detected.title) || "" });
    enterCommitted();
  }

  // What ALMa did with a save, as one line: where it went (or that it only
  // rated), the stars, the collection it was filed in, and on which server.
  function receiptText(body, data) {
    const stars = data.rating ? " · " + data.rating + "★" : "";
    // Name the filing in the receipt so the save's full effect is visible.
    let filed = "";
    if (body.collection_name) filed = " · in “" + body.collection_name + "”";
    else if (body.collection_id && Array.isArray(collections)) {
      const c = collections.find((x) => x.id === body.collection_id);
      if (c) filed = " · in “" + c.name + "”";
    }
    const where = data.status === "library" ? "Saved to " + destLabel(data.destination || destination) : verbLabel() + "d, not saved";
    return where + stars + filed + " on " + S.shortHost(active.url);
  }

  // What to say when ALMa refuses a save and gives no reason of its own.
  const REFUSAL_FALLBACK = {
    400: "Invalid request.",
    422: "Couldn't identify this paper. Try its article page.",
  };

  // The Save button. With ALMa down the capture is queued; otherwise it is
  // sent, and the answer becomes a receipt with Undo, or an error that leaves
  // the button usable.
  async function save() {
    if (!saveable() || committed || saving) return;
    // "New collection…" chosen but unnamed → block loudly rather than
    // silently saving without the filing the user asked for.
    if (!$collRow.hidden && collectionSel === "__new__" && !$collNew.value.trim()) {
      result("error", "Name the new collection, or unselect it, before saving.");
      $collNew.focus();
      return;
    }
    const body = buildBody();
    // Server down → queue it (bound to the intended instance) instead of
    // failing. The user clicked "Save for later".
    if (!connected()) { return queueForLater(body, false); }

    saving = true;
    $saveBtn.disabled = true;
    result("loading", (rateOnly() ? "Rating" : "Saving to " + destLabel(destination)) + " on " + S.shortHost(active.url) + "…");
    let res;
    try {
      res = await S.request(active, "/save", { body });
    } catch (e) {
      // Network dropped mid-save → don't lose it: queue, bound to this server.
      saving = false;
      active.online = false; renderConn();
      await queueForLater(body, true);
      return;
    }
    saving = false;

    if (!res.ok) {
      // Refused: show ALMa's own reason when it gives one.
      const reason = await S.refusalReason(res);
      result("error", reason || REFUSAL_FALLBACK[res.status] || "ALMa returned an error (" + res.status + "). Try again.");
      $saveBtn.disabled = false;
      return;
    }

    let data = {};
    try { data = await res.json(); } catch (e) { /* saved; the receipt has fewer details */ }
    undoToken = data.undo || null;
    undoTarget = { url: active.url, apiKey: active.apiKey || "" };
    result("success", receiptText(body, data),
      { title: data.title || detected.title || "", link: { text: "Open ALMa", href: active.url + "/" } });
    enterCommitted();
    loadCollections(); // a just-created collection should be in the list on Undo/next render
  }

  // The Undo button: take a queued capture back out of the queue, or ask the
  // server that performed the save to reverse it.
  async function undo() {
    if (!undoToken) return;
    $undoBtn.disabled = true;
    // A just-queued (offline) capture — "Undo" pulls it back out of the queue.
    if (undoToken.__queued) {
      try {
        await OB.remove(undoToken.__queued.id, undoToken.__queued.url);
      } catch (err) {
        result("error", "Couldn't remove it from the offline queue: " + (err && err.message));
        $undoBtn.disabled = false;
        return;
      }
      undoToken = null; exitCommitted();
      result("info", "Removed from the offline queue.");
      return;
    }
    // Undo goes to the server that performed the save (pinned at save time),
    // NOT the currently active one — switching the pill must never point an
    // Undo at a different instance's database.
    const target = undoTarget;
    result("loading", "Undoing…");
    try {
      const res = await S.request(target, "/undo", { body: undoToken });
      if (res.ok) {
        undoToken = null; undoTarget = null;
        exitCommitted();
        result("info", "Undone.");
        refreshMembership();
      } else { result("error", "Couldn't undo (" + res.status + ")."); $undoBtn.disabled = false; }
    } catch (e) { result("error", "Couldn't reach ALMa at " + S.shortHost(target.url) + " to undo."); $undoBtn.disabled = false; }
  }

  // -------------------------------------------------------------------
  // Result strip
  // -------------------------------------------------------------------
  // The icon of a message: spinner, tick, "i" or "!".
  function resultIcon(kind) {
    if (kind === "loading") return svg({ cls: "spin", paths: ["M21 12a9 9 0 1 1-6.2-8.5"] });
    if (kind === "success") return svg({ sw: "2.2", paths: ["M20 6 9 17l-5-5"] });
    if (kind === "info") return svg({ circles: [[12, 12, 9]], paths: ["M12 16v-4", "M12 8h.01"] });
    return svg({ circles: [[12, 12, 9]], paths: ["M12 8v5", "M12 16h.01"] });
  }
  // The strip under the buttons shows one message at a time, of two kinds.
  // A STANDING message describes the current state (ALMa is down, the page
  // has no identifier): `refreshActionState` sets it and removes it when the
  // state changes. Any other message reports something that just happened
  // (Saved, Undone, Synced, an error) and stays until the next message, so a
  // later state check cannot wipe it.
  //   kind  "loading" | "success" | "info" | "error"
  //   opts  { standing, title, link: { text, href | action } }
  let resultIsStanding = false;
  function result(kind, text, opts) {
    opts = opts || {};
    resultIsStanding = !!opts.standing;
    $result.className = "result show is-" + kind;
    clear($result);
    $result.appendChild(resultIcon(kind));
    const box = document.createElement("div");
    if (opts.title) { const t = document.createElement("div"); t.className = "r-title"; t.textContent = opts.title; box.appendChild(t); }
    const sub = document.createElement("div");
    sub.className = "r-sub"; sub.appendChild(document.createTextNode(text));
    if (opts.link) {
      const a = document.createElement("a");
      a.textContent = opts.link.text;
      if (opts.link.href) { a.href = opts.link.href; a.target = "_blank"; a.rel = "noopener"; }
      if (opts.link.action) a.addEventListener("click", (ev) => { ev.preventDefault(); opts.link.action(); });
      sub.appendChild(document.createTextNode(" ")); sub.appendChild(a);
    }
    box.appendChild(sub);
    $result.appendChild(box);
  }
  function hideResult() { resultIsStanding = false; $result.className = "result"; clear($result); }

  // -------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------
  function destLabel(d) { return d === "reading_list" ? "Reading list" : "Library"; }
  function shorten(s, n) { s = String(s || ""); return s.length > n ? s.slice(0, n - 1) + "…" : s; }

  // -------------------------------------------------------------------
  // Wire-up
  // -------------------------------------------------------------------
  function wire() {
    el("gear").addEventListener("click", showSettings);
    $settingsBack.addEventListener("click", hideSettings);
    $conn.addEventListener("click", (e) => { e.stopPropagation(); toggleMenu(); });
    $menu.addEventListener("click", (e) => { const item = e.target.closest(".srv-item"); if (item) { e.stopPropagation(); selectServer(item.getAttribute("data-url")); } });
    document.addEventListener("click", (e) => { if (menuOpen && $connWrap && !$connWrap.contains(e.target)) toggleMenu(false); });
    $collChips.addEventListener("click", (e) => {
      const chip = e.target.closest(".coll-chip");
      if (chip && !chip.disabled) selectCollection(chip.getAttribute("data-value"));
    });
    // Naming the new collection then hitting Enter = Save (one fluid motion).
    $collNew.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !$saveBtn.disabled && $collNew.value.trim()) { e.preventDefault(); save(); }
    });
    $rating.addEventListener("click", (e) => { const b = e.target.closest("button[data-rating]"); if (b && !b.disabled) selectRating(b.getAttribute("data-rating")); });
    $dest.addEventListener("click", (e) => { const b = e.target.closest("button[data-dest]"); if (b && !b.disabled) setDestination(b.getAttribute("data-dest")); });
    $saveBtn.addEventListener("click", save);
    $cancel.addEventListener("click", () => window.close());
    $undoBtn.addEventListener("click", undo);
    $doneBtn.addEventListener("click", () => window.close());
    // Enter = Save (the popup's one primary action). Ignored while typing in
    // an input, while a button has focus (native activation wins), in the
    // Servers panel, and after a commit. Esc already closes the popup natively.
    document.addEventListener("keydown", (e) => {
      if (e.key !== "Enter") return;
      const t = e.target;
      if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.tagName === "BUTTON" || t.isContentEditable)) return;
      if (mainView !== "main" || committed || !$settings.classList.contains("hide")) return;
      if (!$saveBtn.disabled) { e.preventDefault(); save(); }
    });
  }

  async function init() {
    renderRatingStars();
    wire();
    // Ask which ALMa answers while the page is being read, then look the
    // paper up there and drain any queued captures for whatever's reachable.
    probeServers().then(() => { refreshMembership(); flushOutbox(); });

    let tab;
    try { const tabs = await api.tabs.query({ active: true, currentWindow: true }); tab = tabs && tabs[0]; }
    catch (e) { /* no tab */ }

    if (!tab || !tab.url || RESTRICTED.test(tab.url)) {
      showEmpty("Nothing to save here", "Open a paper's page — a publisher article, an arXiv abstract, or a PDF — then click the ALMa button.");
      return;
    }

    detected = await identify(tab);
    if (!saveable() && !detected.isPdf && !detected.title && !detected.doi) {
      showEmpty("No paper detected here", "This page has no citation metadata or DOI. Try the article's main page instead of a listing or search result.");
      return;
    }
    renderPaper(detected);
    refreshMembership();
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
  else init();
})();
