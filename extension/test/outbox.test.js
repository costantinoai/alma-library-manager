/*
 * Node test suite for the connector's offline outbox
 * (extension/lib/outbox.js). No browser: an in-memory storage stub stands
 * in for browser.storage.local, and fake ping/save deps drive flush.
 *
 * The central guarantee under test: a queued capture is delivered ONLY to a
 * server whose live /ping identity matches the instance it was queued for —
 * never to a different database (dev / bare-metal / docker).
 *
 * Run: node extension/test/outbox.test.js
 */
"use strict";

const assert = require("assert");

// In-memory storage stub, installed BEFORE requiring the module (it reads
// globalThis.browser at load). Like the real storage, it hands out and keeps
// copies: a caller that changes a list it read does not change what is stored.
const store = {};
const copy = (value) => JSON.parse(JSON.stringify(value));
globalThis.browser = {
  storage: {
    local: {
      async get(keys) {
        const out = {};
        (Array.isArray(keys) ? keys : [keys]).forEach((k) => { if (k in store) out[k] = copy(store[k]); });
        return out;
      },
      async set(obj) { Object.assign(store, copy(obj)); },
      async remove(keys) { (Array.isArray(keys) ? keys : [keys]).forEach((k) => delete store[k]); },
    },
  },
};
const OB = require("../lib/outbox.js");

let passed = 0, failed = 0;
async function test(name, fn) {
  try { await fn(); passed++; console.log("  ok  - " + name); }
  catch (e) { failed++; console.error("FAIL  - " + name + "\n        " + (e && e.message)); process.exitCode = 1; }
}
function reset() { for (const k of Object.keys(store)) delete store[k]; }

const DEV = { profile: "dev", db_fingerprint: "6ba21501b521" };
const PROD = { profile: "prod", db_fingerprint: "c227f1e4ba38" };
const body = (doi) => ({ action: "add", destination: "library", doi, title: "T " + doi, url: "https://x/" + doi });

(async () => {
  await test("clientId stable + distinct", () => {
    assert.strictEqual(OB.clientId(body("10.1/a")), OB.clientId(body("10.1/a")));
    assert.notStrictEqual(OB.clientId(body("10.1/a")), OB.clientId(body("10.1/b")));
  });

  await test("identityEquals", () => {
    assert.ok(OB.identityEquals(DEV, { profile: "dev", db_fingerprint: "6ba21501b521" }));
    assert.ok(!OB.identityEquals(DEV, PROD));
    assert.ok(!OB.identityEquals(DEV, null));
  });

  await test("decideDelivery: wait / unverifiable / adopt / deliver / conflict", () => {
    assert.strictEqual(OB.decideDelivery({ identity: DEV }, null, false), "wait");     // server down
    assert.strictEqual(OB.decideDelivery({ identity: DEV }, null, true), "conflict");  // reachable, says no identity → cannot be checked
    assert.strictEqual(OB.decideDelivery({ identity: null }, null, true), "conflict"); // the same for a capture with no snapshot
    assert.strictEqual(OB.decideDelivery({ identity: null }, PROD, true), "adopt");    // reachable, identity, none pinned
    assert.strictEqual(OB.decideDelivery({ identity: DEV }, DEV, true), "deliver");    // identity matches
    assert.strictEqual(OB.decideDelivery({ identity: DEV }, PROD, true), "conflict");  // identity differs
  });

  await test("enqueue binds last-known identity + dedups", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    const r1 = await OB.enqueue("http://localhost:8001", body("10.1/a"));
    assert.ok(!r1.deduped);
    assert.deepStrictEqual(r1.item.identity, DEV);
    const r2 = await OB.enqueue("http://localhost:8001", body("10.1/a"));
    assert.ok(r2.deduped);
    assert.strictEqual(await OB.count(), 1);
  });

  await test("flush NEVER delivers to a different DB; delivers when the right one returns", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV); // dev last seen at :8001
    await OB.enqueue("http://localhost:8001", body("10.1/dev"));
    const saved = [];
    // A DIFFERENT instance (prod) now answers at :8001 → must hold, not send.
    let res = await OB.flush({
      ping: async () => ({ ok: true, info: { instance: PROD } }),
      save: async (url, key, b) => { saved.push(b); return { ok: true, status: 200 }; },
    });
    assert.strictEqual(saved.length, 0, "must not deliver to a different DB");
    assert.strictEqual(res.conflicts, 1);
    assert.strictEqual(await OB.count(), 1, "conflict item held");
    // The intended instance (dev) comes back → deliver + drain.
    res = await OB.flush({
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      save: async (url, key, b) => { saved.push(b); return { ok: true, status: 200 }; },
    });
    assert.strictEqual(saved.length, 1, "delivered to the matching instance");
    assert.strictEqual(res.delivered, 1);
    assert.strictEqual(await OB.count(), 0, "drained after delivery");
  });

  await test("flush waits while down; adopts + pins identity when none was known", async () => {
    reset();
    await OB.enqueue("http://localhost:8000", body("10.1/new")); // no prior identity
    let res = await OB.flush({ ping: async () => ({ ok: false }), save: async () => ({ ok: true, status: 200 }) });
    assert.strictEqual(res.waiting, 1);
    assert.strictEqual(await OB.count(), 1);
    let saved = 0;
    res = await OB.flush({
      ping: async () => ({ ok: true, info: { instance: PROD } }),
      save: async () => { saved++; return { ok: true, status: 200 }; },
    });
    assert.strictEqual(saved, 1, "adopted the first instance that answered");
    assert.strictEqual(res.delivered, 1);
    assert.strictEqual(await OB.count(), 0);
    assert.deepStrictEqual(await OB.getIdentity("http://localhost:8000"), PROD, "identity pinned on adopt");
  });

  await test("flush holds a capture when the server cannot say which database it is", async () => {
    reset();
    await OB.enqueue("http://localhost:8000", body("10.1/old")); // no prior identity for this URL
    let saved = 0;
    const res = await OB.flush({
      ping: async () => ({ ok: true, info: { ok: true } }), // reachable, but no `instance` field
      save: async () => { saved++; return { ok: true, status: 200 }; },
    });
    assert.strictEqual(saved, 0, "nothing is sent to a database that cannot be checked");
    assert.strictEqual(res.conflicts, 1);
    assert.strictEqual((await OB.list())[0].status, "conflict");
  });

  await test("flush keeps the item (with attempt count) on a save error", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    await OB.enqueue("http://localhost:8001", body("10.1/x"));
    const res = await OB.flush({
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      save: async () => ({ ok: false, status: 500 }),
    });
    assert.strictEqual(res.delivered, 0);
    assert.strictEqual(await OB.count(), 1);
    assert.strictEqual((await OB.list())[0].attempts, 1);
  });

  await test("a capture queued while a flush is running is kept", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    await OB.enqueue("http://localhost:8001", body("10.1/first"));
    const res = await OB.flush({
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      // The user saves a second paper for later while the first is on its way.
      save: async () => {
        await OB.enqueue("http://localhost:8001", body("10.1/second"));
        return { ok: true, status: 201 };
      },
    });
    assert.strictEqual(res.delivered, 1);
    assert.deepStrictEqual((await OB.list()).map((x) => x.body.doi), ["10.1/second"]);
  });

  await test("a capture discarded while a flush is running stays discarded and is not sent", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    const first = (await OB.enqueue("http://localhost:8001", body("10.1/first"))).item;
    const second = (await OB.enqueue("http://localhost:8001", body("10.1/second"))).item;
    const sent = [];
    await OB.flush({
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      // The first delivery fails, and meanwhile the user discards the second.
      save: async (url, key, b) => {
        sent.push(b.doi);
        if (b.doi === "10.1/first") await OB.remove(second.id, second.url);
        return { ok: false, status: 500 };
      },
    });
    assert.deepStrictEqual(sent, ["10.1/first"], "the discarded capture is not sent");
    assert.deepStrictEqual((await OB.list()).map((x) => x.id), [first.id]);
  });

  await test("a capture the server refuses for good is held with the reason, not retried", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    await OB.enqueue("http://localhost:8001", body("10.1/refused"));
    let calls = 0;
    const deps = {
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      save: async () => { calls++; return { ok: false, status: 422, detail: "Could not identify this paper" }; },
    };
    let res = await OB.flush(deps);
    assert.strictEqual(res.rejected, 1);
    const held = (await OB.list())[0];
    assert.strictEqual(held.status, "rejected");
    assert.strictEqual(held.lastError, "Could not identify this paper");
    // The next flush (the 5-minute alarm) leaves it alone.
    res = await OB.flush(deps);
    assert.strictEqual(calls, 1, "a refused capture is not sent again");
    assert.strictEqual(res.rejected, 0, "only newly refused captures are counted");
    assert.strictEqual(await OB.count(), 1, "it stays visible until the user discards it");
  });

  await test("a failure that can pass (server error, wrong key) is retried", async () => {
    reset();
    await OB.recordIdentity("http://localhost:8001", DEV);
    await OB.enqueue("http://localhost:8001", body("10.1/retry"));
    let calls = 0;
    const deps = {
      ping: async () => ({ ok: true, info: { instance: DEV } }),
      save: async () => { calls++; return { ok: false, status: calls === 1 ? 401 : 503 }; },
    };
    await OB.flush(deps);
    await OB.flush(deps);
    assert.strictEqual(calls, 2);
    const item = (await OB.list())[0];
    assert.strictEqual(item.status, "queued");
    assert.strictEqual(item.attempts, 2);
    assert.strictEqual(item.lastError, "HTTP 503");
  });

  await test("two identities recorded at the same moment are both kept", async () => {
    reset();
    // The popup pings :8000 and :8001 together and both answer.
    await Promise.all([
      OB.recordIdentity("http://localhost:8000", PROD),
      OB.recordIdentity("http://localhost:8001", DEV),
    ]);
    assert.deepStrictEqual(await OB.getIdentity("http://localhost:8000"), PROD);
    assert.deepStrictEqual(await OB.getIdentity("http://localhost:8001"), DEV);
  });

  await test("a server that moved takes its queue along, still bound to the same database", async () => {
    reset();
    await OB.recordIdentity("http://old.example", PROD);
    await OB.enqueue("http://old.example", body("10.1/a"));
    await OB.enqueue("http://old.example", body("10.1/b"));
    await OB.enqueue("http://new.example", body("10.1/b")); // saved again at the new address
    await OB.enqueue("http://localhost:8001", body("10.1/c"));
    await OB.retarget("http://old.example", "http://new.example");
    const items = await OB.list();
    assert.deepStrictEqual(items.map((x) => [x.url, x.body.doi]).sort(), [
      ["http://localhost:8001", "10.1/c"], ["http://new.example", "10.1/a"], ["http://new.example", "10.1/b"],
    ]);
    assert.deepStrictEqual(items.find((x) => x.body.doi === "10.1/a").identity, PROD);
  });

  await test("a storage failure is not reported as queued", async () => {
    reset();
    const realSet = globalThis.browser.storage.local.set;
    globalThis.browser.storage.local.set = async () => { throw new Error("quota exceeded"); };
    try {
      await assert.rejects(OB.enqueue("http://localhost:8001", body("10.1/lost")), /quota exceeded/);
    } finally {
      globalThis.browser.storage.local.set = realSet;
    }
  });

  console.log("\n" + passed + " passed, " + failed + " failed");
})();
