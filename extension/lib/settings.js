/* ALMa Connector — the saved servers and the one way to talk to them.
 *
 * Loaded by the popup, the options page and the background script. It owns
 * these, so that no surface keeps its own copy:
 *   - the saved state (which ALMa servers the user added, which is active),
 *   - the list of servers a surface offers (the saved ones plus the standard
 *     local ports), and the handshake that says whether each one answers,
 *   - `request`, the single place that builds a call to ALMa's connector API
 *     (base path, API key header, JSON body),
 *   - host permission for a server, and the page announce on its origin.
 *
 * Saved state (storage.local):
 *   servers:   [{ url, apiKey }]   the servers the user added
 *   activeUrl: string              the one the popup saves into
 *
 * WELL_KNOWN are the standard local ports (Docker :8000, dev :8001) that the
 * manifest already grants host permission for. They are probed even when not
 * saved, so an ALMa that comes up there is offered in the list: select, don't
 * type.
 */
(function (root) {
  "use strict";

  const api = globalThis.browser || globalThis.chrome;
  const WELL_KNOWN = ["http://localhost:8000", "http://localhost:8001"];
  const DEFAULT_SERVERS = [{ url: "http://localhost:8000", apiKey: "" }];
  // Where ALMa serves the connector routes.
  const API_BASE = "/api/v1/extension";
  // How long a handshake may take before the server counts as not answering.
  // A local ALMa answers in milliseconds and a stopped one refuses at once. A
  // small server behind a tunnel needs a second or two when it is busy.
  const PING_TIMEOUT_MS = 6000;

  // A server address without spaces around it or slashes at its end.
  function normUrl(u) {
    return String(u || "").trim().replace(/\/+$/, "");
  }

  // The short name shown for a server: ":8000" for a local one, the host
  // (with its port) for any other.
  function shortHost(url) {
    try {
      const u = new URL(url);
      const local = u.hostname === "localhost" || u.hostname === "127.0.0.1";
      return local ? (u.port ? ":" + u.port : u.protocol === "https:" ? ":443" : ":80") : u.host;
    } catch (e) {
      return url || "";
    }
  }

  // The server list with addresses normalised, empty and repeated ones dropped.
  function cleanServers(list) {
    const seen = new Set();
    const out = [];
    (list || []).forEach((x) => {
      const url = normUrl(x && x.url);
      if (!url || seen.has(url)) return;
      seen.add(url);
      out.push({ url, apiKey: String((x && x.apiKey) || "") });
    });
    return out;
  }

  // Read the saved state. A storage error is raised, never read as "nothing
  // saved": a caller that then saved would overwrite the real list with the
  // default one.
  async function load() {
    const s = await api.storage.local.get(["servers", "activeUrl"]);

    // Nothing saved yet: start with the default local server.
    let servers = cleanServers(Array.isArray(s.servers) ? s.servers : []);
    if (!servers.length) servers = DEFAULT_SERVERS.map((x) => ({ ...x }));

    // The active server must be one of the saved ones; else the first is.
    let activeUrl = normUrl(s.activeUrl);
    if (!activeUrl || !servers.some((x) => x.url === activeUrl)) {
      activeUrl = servers[0] ? servers[0].url : WELL_KNOWN[0];
    }
    return { servers, activeUrl };
  }

  // Write the state back, cleaned, then make the page announce follow the
  // new server list.
  async function save(state) {
    const servers = cleanServers(state.servers);
    let activeUrl = normUrl(state.activeUrl);
    if (!servers.some((x) => x.url === activeUrl)) activeUrl = servers[0] ? servers[0].url : "";
    await api.storage.local.set({ servers, activeUrl });
    // The list is saved either way. A failed announce only costs the web
    // app's "update needed" notice on that server, so it is logged, not raised.
    await syncAnnounce().catch((err) => console.error("ALMa connector: page announce not updated", err));
    return { servers, activeUrl };
  }

  // Switch the active target. A server that was only detected (a standard
  // port, not saved yet) is added to the saved list so the choice sticks.
  async function setActive(url) {
    url = normUrl(url);
    const st = await load();
    if (url && !st.servers.some((x) => x.url === url)) st.servers.push({ url, apiKey: "" });
    st.activeUrl = url;
    return save(st);
  }

  // Give a saved server a new address. It keeps its place, its API key (unless
  // a new one is given) and its role as the active one.
  async function changeAddress(from, to, apiKey) {
    const st = await load();
    const old = st.servers.find((x) => x.url === from);
    if (!old) return st;
    const moved = { url: normUrl(to), apiKey: apiKey || old.apiKey };
    st.servers = st.servers
      .filter((x) => x === old || x.url !== moved.url)
      .map((x) => (x === old ? moved : x));
    if (st.activeUrl === from) st.activeUrl = moved.url;
    return save(st);
  }

  // The API key saved for a server address ("" when there is none).
  async function apiKeyFor(url) {
    const { servers } = await load();
    const server = servers.find((x) => x.url === url);
    return (server && server.apiKey) || "";
  }

  // The match pattern of a server's origin (host and port), the form the
  // permissions API takes; null for a string that is not an address.
  function originPattern(url) {
    try {
      const u = new URL(url);
      return u.protocol + "//" + u.host + "/*";
    } catch (e) {
      return null;
    }
  }

  // Ask for host permission for a server's origin (host AND port). Firefox
  // grants without a prompt what the connector already holds (the standard
  // local ports are in the manifest) and asks the user for anything else.
  // It must be the FIRST thing a click or submit handler waits for: after any
  // other await the handler no longer counts as a user action and Firefox
  // refuses the request. Resolves true (granted) or false (the user said
  // no); a request Firefox refuses rejects, and the caller shows why.
  function ensureOrigin(url) {
    return api.permissions.request({ origins: [originPattern(url)] });
  }

  // ---- page announce on the saved servers ----
  // content.js tells the ALMa web app that the connector is installed. The
  // manifest runs it on the standard local addresses; for every other saved
  // server it is registered here, so the web app served there sees the
  // connector too.
  const ANNOUNCE_ID_PREFIX = "alma-announce:";

  // The origin patterns the announce must be registered for: those of the
  // saved servers that the manifest's own list (`staticMatches`) leaves out.
  function announcePatterns(servers, staticMatches) {
    const patterns = servers.map((s) => originPattern(s.url)).filter(Boolean);
    return Array.from(new Set(patterns)).filter((p) => !staticMatches.includes(p));
  }

  // Make the registered announce scripts equal to what the saved servers
  // need: register the missing ones (only where the connector holds host
  // permission: elsewhere the script could not run) and unregister those of
  // servers that were removed.
  async function syncAnnounce() {
    const { servers } = await load();
    const staticMatches = api.runtime.getManifest().content_scripts[0].matches;
    const wanted = [];
    for (const pattern of announcePatterns(servers, staticMatches)) {
      if (await api.permissions.contains({ origins: [pattern] })) wanted.push(pattern);
    }
    const registered = (await api.scripting.getRegisteredContentScripts())
      .map((script) => script.id)
      .filter((id) => id.startsWith(ANNOUNCE_ID_PREFIX));

    const stale = registered.filter((id) => !wanted.includes(id.slice(ANNOUNCE_ID_PREFIX.length)));
    if (stale.length) await api.scripting.unregisterContentScripts({ ids: stale });
    const missing = wanted.filter((pattern) => !registered.includes(ANNOUNCE_ID_PREFIX + pattern));
    if (missing.length) {
      await api.scripting.registerContentScripts(missing.map((pattern) => ({
        id: ANNOUNCE_ID_PREFIX + pattern,
        matches: [pattern],
        // The same two files, in the same order, as the manifest's entry.
        js: ["lib/contract.js", "content.js"],
        runAt: "document_start",
      })));
    }
  }

  // Send one request to a server's connector API. `server` is { url, apiKey }.
  // With `opts.body` it is a JSON POST, without it a GET. Returns the fetch
  // promise: it rejects when the server does not answer at all.
  function request(server, path, opts) {
    opts = opts || {};
    const headers = {};
    if (server.apiKey) headers["X-API-Key"] = server.apiKey;
    const init = { method: "GET", headers, signal: opts.signal };
    if (opts.body !== undefined) {
      init.method = "POST";
      headers["Content-Type"] = "application/json";
      init.body = JSON.stringify(opts.body);
    }
    return fetch(server.url + API_BASE + path, init);
  }

  // The reason ALMa gives when it refuses a request: the `detail` of its JSON
  // answer when that is a sentence ("" otherwise: a schema error is a list).
  async function refusalReason(res) {
    try {
      const data = await res.json();
      return typeof data.detail === "string" ? data.detail : "";
    } catch (e) {
      return ""; // no readable body
    }
  }

  // The handshake: does an ALMa answer at this address, and what does it say?
  // Returns { ok, status, info }: `status` is the HTTP status (0 when nothing
  // answered in time), `info` the handshake body of an ALMa that accepted us.
  // Only ALMa's own handshake counts: a sign-in page in front of it answers
  // 200 too, and taking that for ALMa sends saves that are then refused.
  async function pingUrl(url, apiKey) {
    url = normUrl(url);
    if (!url) return { ok: false, status: 0 };
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), PING_TIMEOUT_MS);
    try {
      const res = await request({ url, apiKey }, "/ping", { signal: ctrl.signal });
      if (!res.ok) return { ok: false, status: res.status };
      let info = null;
      try { info = await res.json(); } catch (e) { /* a page, not a handshake */ }
      return info && info.service === "alma"
        ? { ok: true, status: res.status, info }
        : { ok: false, status: res.status };
    } catch (e) {
      // Nothing answered (connection refused, timeout, no permission).
      return { ok: false, status: 0 };
    } finally {
      clearTimeout(timer);
    }
  }

  // Every server a surface offers: the saved ones first, then the standard
  // local ports that are not saved (shown only when they answer).
  async function loadCandidates() {
    const { servers, activeUrl } = await load();
    const saved = servers.map((s) => ({ ...s, configured: true }));
    const standard = WELL_KNOWN
      .filter((u) => !servers.some((s) => s.url === u))
      .map((u) => ({ url: u, apiKey: "", configured: false }));
    return { candidates: saved.concat(standard), activeUrl };
  }

  // Ping one candidate and write the answer onto it:
  //   online     an ALMa accepted the handshake
  //   problem    why not, when it did not:
  //                "down"  nothing answered
  //                "key"   the API key was refused (401/403): the fix is the key
  //                "other" something else answers there, such as a sign-in page
  //                        or a site ALMa has moved away from
  //   version    the ALMa version, for the tooltip
  //   contract   the save contract that ALMa speaks (lib/contract.js has ours)
  //   instance   which database is behind the address ({profile, db_fingerprint})
  async function probe(candidate) {
    const r = await pingUrl(candidate.url, candidate.apiKey);
    candidate.online = r.ok;
    candidate.problem = r.ok ? null
      : r.status === 401 || r.status === 403 ? "key"
      : r.status === 0 || r.status >= 500 ? "down" : "other";
    candidate.version = r.info && r.info.alma_version;
    candidate.contract = r.info && r.info.connector_version;
    candidate.instance = (r.info && r.info.instance) || null;
    return candidate;
  }

  // Why a server that is not online cannot be used, as one sentence.
  function offlineReason(candidate) {
    const host = shortHost(candidate.url);
    return {
      key: "ALMa at " + host + " refused the API key.",
      other: host + " answers, but not as ALMa: its address or API key may have changed.",
      down: "ALMa at " + host + " is down.",
    }[candidate.problem] || "ALMa at " + host + " has not answered yet.";
  }

  root.almaSettings = {
    WELL_KNOWN, normUrl, shortHost, cleanServers, offlineReason,
    load, save, setActive, changeAddress, apiKeyFor, originPattern, ensureOrigin,
    announcePatterns, syncAnnounce,
    request, refusalReason, pingUrl, loadCandidates, probe,
  };
  if (typeof module !== "undefined" && module.exports) module.exports = root.almaSettings;
})(typeof globalThis !== "undefined" ? globalThis : this);
