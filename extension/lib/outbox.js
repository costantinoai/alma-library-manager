/* ALMa Connector — offline outbox.
 *
 * When the target ALMa server is down, a Save is queued here
 * (storage.local — survives browser restarts) BOUND TO THE INTENDED
 * INSTANCE: the active server URL plus its last-known identity
 * ({profile, db_fingerprint} from /ping). On flush we re-probe that URL and
 * deliver the capture ONLY to a server whose live identity matches what we
 * saw when it was queued — so a capture can never land in the wrong database
 * (dev / bare-metal / docker). Delivery always goes through the normal
 * POST /extension/save (the one canonical ingestion path); nothing here ever
 * touches a DB directly.
 *
 * Persisted (storage.local):
 *   almaOutbox:         [ item ]          queued captures
 *   almaServerIdentity: { [url]: id }     last-seen identity per server URL
 *
 * item = { id, url, identity|null, body, createdAt, attempts, lastError, status }
 *   status: "queued"   deliver when the matching instance is reachable
 *           "conflict" the URL now serves a DIFFERENT db, or a server that
 *                      cannot say which db it is — held, never sent
 *           "rejected" the server answered that this capture can never be
 *                      saved as it is — held with the reason, never sent again
 *
 * A storage error is raised to the caller, never swallowed: a capture that
 * could not be stored must not be reported as queued.
 */
(function (root) {
  "use strict";

  const api = globalThis.browser || globalThis.chrome;
  const OUTBOX_KEY = "almaOutbox";
  const IDENTITY_KEY = "almaServerIdentity";
  // The most captures the queue holds; one more is refused with a message.
  const MAX_ITEMS = 200;
  // Answers of /extension/save that no retry can change: 400 (the request
  // itself is refused: an unknown collection, a connector that is out of
  // date) and 422 (the paper cannot be identified). Every other failure can
  // pass (a wrong API key, a server error, the network) and is tried again.
  const FINAL_REFUSALS = [400, 422];

  const norm = (s) => String(s == null ? "" : s);

  // Stable per-capture id so re-queuing the same paper never duplicates and
  // replays stay idempotent (paired with the server's DOI / year+title dedup).
  function clientId(body) {
    const key = (
      norm(body && body.doi) ||
      norm(body && body.url) ||
      norm(body && body.title) + "|" + norm(body && body.year)
    ).toLowerCase();
    let h = 5381;
    for (let i = 0; i < key.length; i++) h = ((h << 5) + h + key.charCodeAt(i)) >>> 0;
    return "ob_" + h.toString(36);
  }

  // Do two identities name the same database? An unknown one equals nothing.
  function identityEquals(a, b) {
    if (!a || !b) return false;
    return norm(a.profile) === norm(b.profile) &&
           norm(a.db_fingerprint) === norm(b.db_fingerprint);
  }

  // PURE decision (unit-tested): given a queued item, the LIVE identity from a
  // fresh /ping of item.url, and whether that ping succeeded, what do we do?
  //   "wait"     server not reachable → leave queued, try later
  //   "deliver"  reachable + identity matches the snapshot
  //   "adopt"    reachable + a live identity, but we had no snapshot (URL
  //              never reached before) → pin the first instance, then send
  //   "conflict" reachable, but not shown to be the database the capture was
  //              queued for: a live identity that DIFFERS from the snapshot
  //              (the URL now serves a different db), or a server that reports
  //              no identity at all and so cannot be checked → hold, never send
  function decideDelivery(item, liveIdentity, reachable) {
    if (!reachable) return "wait";
    if (!liveIdentity) return "conflict";
    if (!item || !item.identity) return "adopt";
    return identityEquals(item.identity, liveIdentity) ? "deliver" : "conflict";
  }

  // ---- storage ----
  // Read one key, or `dflt` when it was never written.
  async function _get(key, dflt) {
    const s = await api.storage.local.get([key]);
    return s[key] == null ? dflt : s[key];
  }
  async function _set(key, val) {
    await api.storage.local.set({ [key]: val });
  }

  // Every change to the stored queue or identity map reads the stored value,
  // changes it and writes it back. Two such changes at once would each read
  // the old value and one would be lost, so they run one after the other.
  let changes = Promise.resolve();
  function _oneAtATime(change) {
    const run = changes.then(change);
    // A failed change is reported to its own caller; the next one still runs.
    changes = run.catch(() => {});
    return run;
  }

  async function list() { const v = await _get(OUTBOX_KEY, []); return Array.isArray(v) ? v : []; }
  async function count() { return (await list()).length; }
  async function _write(items) { await _set(OUTBOX_KEY, items.slice(0, MAX_ITEMS)); }
  // Two items are the same capture when they share the id and the target.
  const same = (a, b) => a.id === b.id && a.url === b.url;

  // The identity last seen at a server address, or null.
  async function getIdentity(url) { const m = await _get(IDENTITY_KEY, {}); return (m && m[url]) || null; }
  // Remember which database answered at a server address.
  async function recordIdentity(url, identity) {
    if (!url || !identity) return;
    await _oneAtATime(async () => {
      const m = await _get(IDENTITY_KEY, {});
      m[url] = { profile: norm(identity.profile), db_fingerprint: norm(identity.db_fingerprint) };
      await _set(IDENTITY_KEY, m);
    });
  }

  // Queue (or refresh) a capture for `url`, bound to that URL's last-known
  // identity. Returns { item, deduped, full }.
  function enqueue(url, body) {
    return _oneAtATime(async () => {
      const items = await list();
      const id = clientId(body);
      const existing = items.find((x) => x.id === id && x.url === url);
      if (existing) {
        // The same paper saved again: the newer choice replaces the older
        // one, and a capture that was held gets a fresh try.
        existing.body = body; existing.status = "queued"; existing.lastError = "";
        await _write(items);
        return { item: existing, deduped: true, full: false };
      }
      if (items.length >= MAX_ITEMS) return { item: null, deduped: false, full: true };
      const item = {
        id, url, identity: await getIdentity(url), body,
        createdAt: Date.now(), attempts: 0, lastError: "", status: "queued",
      };
      items.push(item);
      await _write(items);
      return { item, deduped: false, full: false };
    });
  }

  // Take one capture out of the queue (the user discarded it or undid it).
  function remove(id, url) {
    return _oneAtATime(async () => {
      await _write((await list()).filter((x) => !(x.id === id && (!url || x.url === url))));
    });
  }
  function clear() { return _oneAtATime(() => _write([])); }

  // A server moved to a new address: what is queued for the old one goes there.
  // Each capture stays bound to the database it was queued for, so it is still
  // sent only to that one. One already queued at the new address wins.
  function retarget(from, to) {
    return _oneAtATime(async () => {
      const items = await list();
      const there = new Set(items.filter((x) => x.url === to).map((x) => x.id));
      await _write(items
        .filter((x) => x.url !== from || !there.has(x.id))
        .map((x) => (x.url === from ? { ...x, url: to } : x)));
    });
  }

  // Write the outcome of one capture back into the queue: `change` is the
  // fields to set on it, or null to take it out (delivered). The queue is read
  // again right here, because a delivery takes seconds and the user may have
  // queued or discarded captures meanwhile: writing back the list read at the
  // start of the flush would undo that.
  function _settle(item, change) {
    return _oneAtATime(async () => {
      const items = await list();
      const at = items.findIndex((x) => same(x, item));
      if (at < 0) return; // discarded meanwhile: nothing to write
      if (change) Object.assign(items[at], change);
      else items.splice(at, 1);
      await _write(items);
    });
  }

  // Ping every server the queue targets, all at once, and return per address
  // { reachable, identity, apiKey }. A live identity is remembered, so a
  // capture queued later for that address is bound to it.
  async function _probeTargets(items, deps) {
    const urls = Array.from(new Set(items.map((x) => x.url)));
    const targets = {};
    await Promise.all(urls.map(async (url) => {
      const apiKey = deps.apiKeyFor ? await deps.apiKeyFor(url) : "";
      const r = await deps.ping(url, apiKey);
      const reachable = !!(r && r.ok);
      targets[url] = { reachable, identity: (reachable && r.info && r.info.instance) || null, apiKey };
    }));
    // One after the other: each write reads and rewrites the same stored map.
    for (const url of urls) {
      if (targets[url].identity) await recordIdentity(url, targets[url].identity);
    }
    return targets;
  }

  // Flush queued captures. `deps`:
  //   ping(url, apiKey)        -> { ok, info }            (almaSettings.pingUrl)
  //   save(url, apiKey, body)  -> { ok, status, detail }  (POST /extension/save)
  //   apiKeyFor(url)           -> string                  (optional)
  // Returns { delivered, conflicts, waiting, rejected, remaining }: what
  // happened to the captures in this flush, and how many are still queued.
  // Conflicts are held, never delivered — a capture cannot land in a database
  // other than the one it was queued for.
  async function flush(deps) {
    const tally = { delivered: 0, conflicts: 0, waiting: 0, rejected: 0, remaining: 0 };
    const items = await list();
    if (!items.length) return tally;
    const targets = await _probeTargets(items, deps);

    for (const it of items) {
      // Refused for good by the server on an earlier flush: held until the
      // user discards it or saves the paper again.
      if (it.status === "rejected") continue;
      const target = targets[it.url];
      const decision = decideDelivery(it, target.identity, target.reachable);
      if (decision === "wait") { tally.waiting++; continue; }
      if (decision === "conflict") {
        tally.conflicts++;
        if (it.status !== "conflict") await _settle(it, { status: "conflict" });
        continue;
      }
      // Discarded while an earlier capture was being delivered: do not send it.
      if (!(await list()).some((x) => same(x, it))) continue;

      let res = null;
      try { res = await deps.save(it.url, target.apiKey, it.body); } catch (e) { res = null; }
      if (res && res.ok) {
        tally.delivered++;
        await _settle(it, null);
      } else if (res && FINAL_REFUSALS.includes(res.status)) {
        tally.rejected++;
        await _settle(it, { status: "rejected", lastError: res.detail || "HTTP " + res.status });
      } else {
        await _settle(it, {
          status: "queued",
          attempts: (it.attempts || 0) + 1,
          lastError: res ? "HTTP " + res.status : "network",
        });
      }
    }
    tally.remaining = await count();
    return tally;
  }

  // Canonical browser wiring for flush(): ping + save + apiKey lookup built
  // from the shared settings module. Both the popup and the background
  // drainer call this, so the delivery path can never drift between the two.
  async function flushVia(S) {
    return flush({
      ping: (url, key) => S.pingUrl(url, key),
      save: async (url, key, body) => {
        try {
          const res = await S.request({ url, apiKey: key }, "/save", { body });
          // The reason ALMa gives for a refusal is kept for the queue's row.
          const detail = res.ok ? "" : await S.refusalReason(res);
          return { ok: res.ok, status: res.status, detail };
        } catch (e) { return { ok: false, status: 0, detail: "" }; }
      },
      apiKeyFor: (url) => S.apiKeyFor(url),
    });
  }

  root.almaOutbox = {
    OUTBOX_KEY, IDENTITY_KEY, MAX_ITEMS,
    clientId, identityEquals, decideDelivery,
    list, count, getIdentity, recordIdentity, enqueue, remove, clear, retarget, flush, flushVia,
  };
  if (typeof module !== "undefined" && module.exports) module.exports = root.almaOutbox;
})(typeof globalThis !== "undefined" ? globalThis : this);
