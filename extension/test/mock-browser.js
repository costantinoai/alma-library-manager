/* ALMa Connector — a stand-in for the browser and for ALMa, for tests.
 *
 * Loaded BEFORE the connector's own scripts, it replaces the two things the
 * popup talks to, so the real popup code runs unchanged on a plain page:
 *   - the WebExtension API (`browser.storage`, `tabs`, `scripting`, ...),
 *     with the storage kept in memory;
 *   - `fetch`, answered as an ALMa server would answer the connector routes.
 *
 * Used by the browser test that drives the real popup.html
 * (frontend/e2e/connector-popup.spec.mjs).
 *
 * A test sets these on `window` before this script runs:
 *   __TAB_URL        the address of the open tab (default: a Nature article)
 *   __EMPTY_EXTRACT  true: the page gives no metadata at all (a bare PDF)
 *   __ONLINE_PORTS   the localhost ports where an ALMa answers (default: both)
 *   __PING_DELAY_MS  how long the handshake takes (default: 0)
 *   __PING_STATUS    the status of the handshake on an online port (default: 200)
 *   __PING_BY_HOST   {host: "alma" | "signin" | "gone"}: what answers at other hosts:
 *                    an ALMa, a sign-in page (200, no handshake), a site without ALMa (404)
 *   __SAVED          what the connector's storage holds before the popup opens
 *   __SERVER_CONTRACT the save contract the server speaks (default: 2)
 *   __PERMISSION     what asking for a host permission does: "grant" (default),
 *                    "deny" (the user says no) or "refuse" (Firefox rejects it)
 *   __RESOLVE_TITLE  a title the lookup resolves for a page without one
 *   __ALREADY_SAVED  {reading, rating}: the paper is already in the Library
 *   __SAVE_STATUS    the status of a save (default: 201)
 *
 * Every request is recorded in `window.__CALLS` as "METHOD path", and the
 * content scripts registered at run time are in `window.__REGISTERED`.
 */
(function () {
  "use strict";

  // The paper the open tab shows, as the page read would return it.
  const SAMPLE = {
    doi: "10.1038/s41586-021-03819-2", arxivId: "", openalexId: "",
    title: "Highly accurate protein structure prediction with AlphaFold",
    authors: "Jumper, John, Evans, Richard, Pritzel, Alexander, Green, Tim, Figurnov, Michael",
    year: 2021, journal: "Nature",
    abstract: "Proteins are essential to life…", isPdf: false,
    detectedVia: ["citation meta"],
  };
  // A PDF tab: nothing to read from the page.
  const EMPTY_EXTRACT = {
    doi: "", arxivId: "", openalexId: "", title: "", authors: "", year: null,
    journal: "", abstract: "", isPdf: true, detectedVia: [],
  };
  const TAB = { id: 1, url: window.__TAB_URL || "https://www.nature.com/articles/s41586-021-03819-2" };

  // storage.local kept in memory, so a queued capture can be read back.
  const store = (window.__STORE = JSON.parse(JSON.stringify(window.__SAVED || {})));
  const asList = (keys) => (Array.isArray(keys) ? keys : [keys]);
  globalThis.browser = {
    storage: {
      local: {
        get: async (keys) => {
          const out = {};
          asList(keys).forEach((k) => { if (k in store) out[k] = store[k]; });
          return out;
        },
        set: async (values) => { Object.assign(store, JSON.parse(JSON.stringify(values))); },
        remove: async (keys) => { asList(keys).forEach((k) => delete store[k]); },
      },
    },
    tabs: { query: async () => [TAB] },
    scripting: {
      // The popup injects the reader (a file), then calls it (a function).
      executeScript: async (opts) => (opts.func ? [{ result: window.__EMPTY_EXTRACT ? EMPTY_EXTRACT : SAMPLE }] : [{}]),
    },
    runtime: {
      getURL: (p) => p,
      // What the manifest runs the page announce on by itself.
      getManifest: () => ({ version: "0.0.0", content_scripts: [{ matches: ["http://localhost:8000/*", "http://localhost:8001/*"] }] }),
    },
    permissions: {
      // Held: whatever was granted through `request`.
      contains: async (wanted) => wanted.origins.every((o) => granted.includes(o)),
      request: async (wanted) => {
        const mode = window.__PERMISSION || "grant";
        if (mode === "refuse") throw new Error("permissions.request may only be called from a user input handler");
        if (mode === "deny") return false;
        granted.push(...wanted.origins);
        return true;
      },
    },
  };
  const granted = [];
  // Content scripts registered at run time (the page announce on saved servers).
  const registered = (window.__REGISTERED = []);
  globalThis.browser.scripting.getRegisteredContentScripts = async () => registered.slice();
  globalThis.browser.scripting.registerContentScripts = async (scripts) => { registered.push(...scripts); };
  globalThis.browser.scripting.unregisterContentScripts = async (filter) => {
    filter.ids.forEach((id) => {
      const at = registered.findIndex((s) => s.id === id);
      if (at >= 0) registered.splice(at, 1);
    });
  };

  const answer = (status, data) => ({ ok: status >= 200 && status < 300, status, json: async () => data });
  const pause = (ms) => new Promise((done) => setTimeout(done, ms));

  // One function per connector route, answering as ALMa does.
  const routes = {
    "/ping": async (url) => {
      await pause(window.__PING_DELAY_MS || 0);
      const other = (window.__PING_BY_HOST || {})[new URL(url).hostname];
      if (other === "gone") return answer(404, null);
      if (other === "signin") return { ok: true, status: 200, json: async () => { throw new SyntaxError("a page, not JSON"); } };
      const up = other === "alma" || (window.__ONLINE_PORTS || ["8000", "8001"]).some((p) => url.includes(":" + p + "/"));
      // A server that is down does not answer at all: fetch rejects.
      if (!up) throw new TypeError("NetworkError when attempting to fetch resource.");
      const status = window.__PING_STATUS || 200;
      return answer(status, status === 200
        ? { ok: true, service: "alma", connector_version: window.__SERVER_CONTRACT || 2, alma_version: "1.0.0", instance: { profile: "prod", db_fingerprint: "c227f1e4ba38" } }
        : { detail: "Invalid API key" });
    },
    "/collections": async () => answer(200, { collections: [
      { id: "c1", name: "Vision", item_count: 12 },
      { id: "c2", name: "Methods", item_count: 4 },
    ] }),
    "/lookup": async () => {
      if (window.__RESOLVE_TITLE) {
        return answer(200, { found: false, in_library: false, title: window.__RESOLVE_TITLE, authors: "A. Author", year: 2026, journal: "bioRxiv", doi: "10.64898/2026.03.23.713175", openalex_id: "W1" });
      }
      const saved = window.__ALREADY_SAVED;
      return answer(200, saved
        ? { found: true, in_library: true, reading_status: saved.reading ? "reading" : null, rating: saved.rating || 4, paper_id: "x", collections: [{ id: "c1", name: "Vision" }] }
        : { found: false });
    },
    "/save": async () => {
      const status = window.__SAVE_STATUS || 201;
      return answer(status, status === 201
        ? { paper_id: "x", rating: 3, destination: "library", status: "library", reading_status: null, title: SAMPLE.title, undo: { paper_id: "x", prior: null } }
        : { detail: "Could not identify this paper" });
    },
    "/undo": async () => answer(200, { ok: true, paper_id: "x", result: "removed_from_library" }),
  };

  const calls = (window.__CALLS = []);
  window.fetch = async (url, init) => {
    const u = String(url);
    const path = u.replace(/^.*\/api\/v1\/extension/, "");
    calls.push(((init && init.method) || "GET") + " " + path);
    // Which server each request went to, and whether it carried the key.
    (window.__SENT = window.__SENT || []).push({ host: new URL(u).host, path, key: ((init && init.headers) || {})["X-API-Key"] || "" });
    return routes[path] ? routes[path](u) : answer(404, {});
  };
})();
