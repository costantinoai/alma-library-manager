/*
 * Node test suite for the connector's settings (extension/lib/settings.js).
 * No browser: an in-memory storage stub stands in for browser.storage.local,
 * and stubs record what is asked of the permissions and scripting APIs.
 *
 * Run: node extension/test/settings.test.js
 */
"use strict";

const assert = require("assert");

// What the manifest runs the page announce on by itself.
const STATIC = ["http://localhost:8000/*", "http://127.0.0.1:8000/*", "http://localhost:8001/*"];

const store = {};
const copy = (value) => JSON.parse(JSON.stringify(value));
let held = [];        // origin patterns the connector holds permission for
let registered = [];  // content scripts registered at run time
globalThis.browser = {
  storage: {
    local: {
      async get(keys) {
        const out = {};
        keys.forEach((k) => { if (k in store) out[k] = copy(store[k]); });
        return out;
      },
      async set(obj) { Object.assign(store, copy(obj)); },
    },
  },
  runtime: { getManifest: () => ({ content_scripts: [{ matches: STATIC }] }) },
  permissions: { contains: async (p) => p.origins.every((o) => held.includes(o)) },
  scripting: {
    getRegisteredContentScripts: async () => copy(registered),
    registerContentScripts: async (scripts) => { registered.push(...copy(scripts)); },
    unregisterContentScripts: async (filter) => { registered = registered.filter((s) => !filter.ids.includes(s.id)); },
  },
};
const S = require("../lib/settings.js");

let passed = 0, failed = 0;
async function test(name, fn) {
  try { await fn(); passed++; console.log("  ok  - " + name); }
  catch (e) { failed++; console.error("FAIL  - " + name + "\n        " + (e && e.message)); process.exitCode = 1; }
}
function reset() {
  for (const k of Object.keys(store)) delete store[k];
  held = []; registered = [];
}

(async () => {
  await test("nothing saved yet: the default local server is the target", async () => {
    reset();
    assert.deepStrictEqual(await S.load(), {
      servers: [{ url: "http://localhost:8000", apiKey: "" }],
      activeUrl: "http://localhost:8000",
    });
  });

  await test("the active server is always one of the saved ones", async () => {
    reset();
    store.servers = [{ url: "http://alma.example:8000/", apiKey: "k" }];
    store.activeUrl = "http://gone.example";
    const state = await S.load();
    assert.deepStrictEqual(state.servers, [{ url: "http://alma.example:8000", apiKey: "k" }]);
    assert.strictEqual(state.activeUrl, "http://alma.example:8000");
  });

  await test("announcePatterns: saved servers the manifest does not cover, once each", () => {
    const servers = [
      { url: "http://localhost:8000" },           // covered by the manifest
      { url: "https://alma.example" },
      { url: "https://alma.example/" },           // the same origin again
      { url: "http://192.168.1.20:8000" },
      { url: "not an address" },
    ];
    assert.deepStrictEqual(S.announcePatterns(servers, STATIC), ["https://alma.example/*", "http://192.168.1.20:8000/*"]);
  });

  await test("saving a server registers the page announce on its origin", async () => {
    reset();
    held = ["https://alma.example/*"];
    await S.save({ servers: [{ url: "http://localhost:8000" }, { url: "https://alma.example" }], activeUrl: "https://alma.example" });
    assert.deepStrictEqual(registered, [{
      id: "alma-announce:https://alma.example/*",
      matches: ["https://alma.example/*"],
      js: ["lib/contract.js", "content.js"],
      runAt: "document_start",
    }]);
    // Saving again registers nothing twice.
    await S.save(await S.load());
    assert.strictEqual(registered.length, 1);
  });

  await test("no announce where the connector holds no permission", async () => {
    reset();
    await S.save({ servers: [{ url: "https://alma.example" }], activeUrl: "https://alma.example" });
    assert.deepStrictEqual(registered, []);
  });

  await test("removing a server unregisters its announce", async () => {
    reset();
    held = ["https://alma.example/*"];
    await S.save({ servers: [{ url: "https://alma.example" }], activeUrl: "https://alma.example" });
    await S.save({ servers: [{ url: "http://localhost:8000" }], activeUrl: "http://localhost:8000" });
    assert.deepStrictEqual(registered, []);
  });

  console.log("\n" + passed + " passed, " + failed + " failed");
})();
