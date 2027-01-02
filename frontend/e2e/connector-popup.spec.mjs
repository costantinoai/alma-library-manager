/**
 * The browser connector's popup, driven for real.
 *
 * Opens the real `extension/popup.html` with its real scripts in a browser
 * engine. Only the two things outside the popup are stand-ins
 * (`extension/test/mock-browser.js`): the WebExtension API and the ALMa
 * server's answers. What only a browser can show: what the popup says while it
 * is still looking for ALMa, what the button reads when ALMa is down, that a
 * save can be undone, and that a capture saved for later is really stored.
 *
 * Needs no running ALMa.
 * Run:  npm run e2e:connector
 * Screenshots go to $SHOTS_DIR (default /tmp) — LOOK at them.
 */
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { chromium } from 'playwright'

const EXTENSION = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../extension')
const POPUP = `file://${path.join(EXTENSION, 'popup.html')}`
const MOCK = path.join(EXTENSION, 'test/mock-browser.js')
const SHOTS = process.env.SHOTS_DIR ?? '/tmp'
const fails = []
const check = (ok, msg) => { console.log(`${ok ? '  ok  ' : '  FAIL'} ${msg}`); if (!ok) fails.push(msg) }

const browser = await chromium.launch({ executablePath: process.env.ALMA_BROWSER_EXECUTABLE || undefined })

/** Open the popup in a fresh profile, with the stand-in set up by `knobs`. */
async function openPopup(name, knobs = {}) {
  // Reduced motion: the popup's entrance fade is off, so a screenshot shows it settled.
  const ctx = await browser.newContext({ viewport: { width: 360, height: 640 }, reducedMotion: 'reduce' })
  // The knobs first, then the stand-in that reads them; both before the popup's scripts.
  await ctx.addInitScript((values) => Object.assign(window, values), knobs)
  await ctx.addInitScript({ path: MOCK })
  const page = await ctx.newPage()
  page.on('pageerror', (e) => check(false, `${name}: page error: ${String(e).slice(0, 200)}`))
  await page.goto(POPUP)
  return page
}
const text = (page, selector) => page.locator(selector).innerText()
/** Screenshot the popup once the Servers panel's short slide-in is over. */
async function shot(page, name) {
  await page.waitForTimeout(300)
  await page.screenshot({ path: `${SHOTS}/connector-popup-${name}.png` })
}
const queued = (page) => page.evaluate(() => (window.__STORE.almaOutbox || []).length)

try {
  // ALMa is up: the paper is shown, saved, and the save is undone.
  {
    const page = await openPopup('online')
    await page.locator('#save-btn:enabled').waitFor()
    check((await text(page, '#title')).includes('AlphaFold'), 'online: the detected paper is shown')
    check((await text(page, '#conn-label')) === ':8000', 'online: the pill names the active server')
    check((await text(page, '#save-btn')) === 'Save to ALMa', 'online: the button saves to ALMa')
    check(!(await page.locator('#result.show').count()), 'online: nothing to report before a save')
    await shot(page, 'online')
    await page.click('#save-btn')
    await page.locator('#result.is-success').waitFor()
    check((await text(page, '#result')).includes('Saved to Library'), 'online: the receipt says where it was saved')
    await page.click('#undo-btn')
    await page.locator('#result.is-info').waitFor()
    check((await text(page, '#result')).includes('Undone'), 'online: Undo reverses the save')
    const calls = await page.evaluate(() => window.__CALLS)
    check(calls.includes('POST /save') && calls.includes('POST /undo'), 'online: one save and one undo were sent')
    await page.context().close()
  }

  // The handshake is slow: no error is shown while the popup is still asking.
  {
    const page = await openPopup('slow', { __PING_DELAY_MS: 700 })
    await page.locator('#title:has-text("AlphaFold")').waitFor()
    await page.waitForTimeout(250)
    check(await page.locator('#conn.is-checking').count(), 'slow: the pill still says it is checking')
    check(!(await page.locator('#result.is-error').count()), 'slow: no "cannot reach ALMa" before the answer')
    await shot(page, 'slow-checking')
    await page.locator('#save-btn:enabled').waitFor()
    check(await page.locator('#conn.is-on').count(), 'slow: the pill turns on when ALMa answers')
    await page.context().close()
  }

  // ALMa is down: the save is stored for later, and Undo takes it back out.
  {
    const page = await openPopup('down', { __ONLINE_PORTS: [] })
    await page.locator('#save-btn:enabled').waitFor()
    check((await text(page, '#save-btn')) === 'Save for later', 'down: the button says it saves for later')
    check((await text(page, '#result')).includes('is down'), 'down: the popup says ALMa is down')
    await page.click('#save-btn')
    await page.locator('#commit-post:not(.hide)').waitFor()
    check((await text(page, '#result')).includes('Queued for :8000'), 'down: the receipt names the server it waits for')
    check((await queued(page)) === 1, 'down: the capture is in the stored queue')
    await shot(page, 'down-queued')
    await page.click('#undo-btn')
    await page.locator('#commit-pre:not(.hide)').waitFor()
    check((await queued(page)) === 0, 'down: Undo takes the capture out of the queue')
    await page.context().close()
  }

  // ALMa answers but refuses the API key: that is said, not "is ALMa running?".
  {
    const page = await openPopup('key', { __PING_STATUS: 401 })
    await page.locator('#save-btn:enabled').waitFor()
    check((await text(page, '#result')).includes('API key'), 'key: the popup says the API key was refused')
    check((await page.locator('#conn').getAttribute('title')).includes('API key'), 'key: so does the pill')
    await shot(page, 'key-refused')
    await page.context().close()
  }

  // ALMa refuses the save: the reason is shown and the button works again.
  {
    const page = await openPopup('refused', { __SAVE_STATUS: 422 })
    await page.locator('#save-btn:enabled').waitFor()
    await page.click('#save-btn')
    await page.locator('#result.is-error').waitFor()
    check((await text(page, '#result')).includes('Could not identify this paper'), 'refused: the reason from ALMa is shown')
    check(await page.locator('#save-btn:enabled').count(), 'refused: the button is usable again')
    check((await queued(page)) === 0, 'refused: nothing is queued')
    await page.context().close()
  }

  // The paper is already in the Library: the ribbon says so and the button updates.
  {
    const page = await openPopup('member', { __ALREADY_SAVED: { rating: 3 } })
    await page.locator('#saved-ribbon:not([hidden])').waitFor()
    check((await text(page, '#saved-ribbon-text')) === 'In your Library', 'member: the ribbon says it is in the Library')
    check((await text(page, '#save-btn')) === 'Update', 'member: the button updates the paper')
    check(await page.locator('.coll-chip.is-member').count(), 'member: the collection that holds it is marked')
    await shot(page, 'member')
    await page.context().close()
  }

  // ALMa is older than the connector: only Add is offered, and the popup says why.
  {
    const page = await openPopup('contract', { __SERVER_CONTRACT: 1 })
    await page.locator('#save-btn:enabled').waitFor()
    check(await page.locator('#rating button[data-rating="like"]:disabled').count(), 'contract: Like is off on an older ALMa')
    check(await page.locator('#rating button[data-rating="love"]:disabled').count(), 'contract: Love is off on an older ALMa')
    check(await page.locator('#rating button[data-rating="add"]:enabled').count(), 'contract: Add still works')
    check((await text(page, '#result')).includes('older than this connector'), 'contract: the popup says ALMa must be updated')
    await shot(page, 'contract-older-alma')
    await page.context().close()
  }

  // Adding a remote server: the announce is registered there; removing it takes it away.
  {
    const page = await openPopup('remote')
    await page.locator('#save-btn:enabled').waitFor()
    await page.click('#gear')
    await page.fill('.sm-form .sm-input:not(.sm-input-key)', 'https://alma.example')
    await page.click('.sm-submit')
    await page.locator('.sm-row.is-active:has-text("alma.example")').waitFor()
    const scripts = await page.evaluate(() => window.__REGISTERED)
    check(
      scripts.length === 1 && scripts[0].matches[0] === 'https://alma.example/*' && scripts[0].js.join() === 'lib/contract.js,content.js',
      'remote: the page announce is registered on the new server',
    )
    await page.click('.sm-row:has-text("alma.example") .sm-remove')
    await page.locator('.sm-row:has-text("alma.example")').waitFor({ state: 'detached' })
    check((await page.evaluate(() => window.__REGISTERED.length)) === 0, 'remote: removing the server unregisters it')
    await page.context().close()
  }

  // ALMa moved (the Pi, 2026-12-31): its old address answers 404. The popup says so, and a new
  // address keeps the API key and takes along what was queued.
  {
    const OLD = 'https://pi.example/alma'
    const page = await openPopup('moved', {
      __PING_BY_HOST: { 'pi.example': 'gone', 'alma.example': 'alma' },
      __SAVED: {
        servers: [{ url: OLD, apiKey: 'secret' }], activeUrl: OLD,
        almaOutbox: [{ id: 'ob_1', url: OLD, identity: { profile: 'prod', db_fingerprint: 'c227f1e4ba38' }, body: { doi: '10.1/x', title: 'Queued while it was away' }, createdAt: 1, attempts: 0, lastError: '', status: 'queued' }],
      },
    })
    await page.locator('#save-btn:enabled').waitFor()
    check((await text(page, '#result')).includes('answers, but not as ALMa'), 'moved: the popup says it is not ALMa that answers')
    check(!(await text(page, '#result')).includes('is down'), 'moved: it does not say ALMa is down')
    await shot(page, 'moved')
    await page.click('#result a')
    await page.locator('.sm-row .sm-blocked').waitFor()
    await shot(page, 'moved-servers')
    await page.click('.sm-row:has-text("pi.example") .sm-edit')
    check((await page.locator('.sm-form .sm-input:not(.sm-input-key)').inputValue()) === OLD, 'moved: the pencil puts the address in the form')
    await shot(page, 'moved-change')
    await page.fill('.sm-form .sm-input:not(.sm-input-key)', 'https://alma.example')
    await page.click('.sm-submit')
    await page.locator('.sm-row.is-active:has-text("alma.example") .dot.is-on').waitFor()
    const state = await page.evaluate(() => window.__STORE)
    check(state.servers.length === 1 && state.servers[0].apiKey === 'secret', 'moved: the server kept its API key')
    check(state.almaOutbox[0].url === 'https://alma.example', 'moved: the queued paper goes to the new address')
    check((await text(page, '.ob-row')).includes('Queued while it was away'), 'moved: the queue lists what waits')
    check(!(await page.locator('#main').isVisible()), 'moved: the Servers panel stays alone on screen')
    await shot(page, 'moved-done')
    await page.click('.ob-sync')
    await page.locator('.ob-row').waitFor({ state: 'detached' })
    const sent = await page.evaluate(() => window.__SENT.filter((r) => r.path === '/save'))
    check(sent.length === 1 && sent[0].host === 'alma.example' && sent[0].key === 'secret', `moved: it was delivered there once, with the key (${JSON.stringify(sent)})`)
    await page.context().close()
  }

  // A sign-in page answers in front of ALMa: that is not an ALMa that is up.
  {
    const page = await openPopup('signin', {
      __PING_BY_HOST: { 'alma.example': 'signin' },
      __SAVED: { servers: [{ url: 'https://alma.example', apiKey: '' }], activeUrl: 'https://alma.example' },
    })
    await page.locator('#save-btn:enabled').waitFor()
    check((await text(page, '#result')).includes('API key may have changed'), 'signin: the popup points at the address and the key')
    check((await text(page, '#save-btn')) === 'Save for later', 'signin: a save is queued, not sent to the sign-in page')
    await page.context().close()
  }

  // The permission is not given: the server is not added, and the panel says why.
  for (const [mode, words] of [['deny', 'denied'], ['refuse', "Couldn't save the server"]]) {
    const page = await openPopup(mode, { __PERMISSION: mode })
    await page.locator('#save-btn:enabled').waitFor()
    await page.click('#gear')
    await page.fill('.sm-form .sm-input:not(.sm-input-key)', 'https://alma.example')
    await page.click('.sm-submit')
    await page.locator('.sm-error:not([hidden])').waitFor()
    check((await text(page, '.sm-error')).includes(words), `permission ${mode}: the panel says so`)
    check(!(await page.locator('.sm-row:has-text("alma.example")').count()), `permission ${mode}: the server is not added`)
    await page.context().close()
  }

  // An address typed while the servers are still being checked is not wiped when they answer.
  {
    const page = await openPopup('typing', { __PING_DELAY_MS: 600 })
    await page.click('#gear')
    await page.fill('.sm-form .sm-input:not(.sm-input-key)', 'https://alma.example')
    await page.locator('.sm-row .dot.is-on').first().waitFor()
    check(
      (await page.locator('.sm-form .sm-input:not(.sm-input-key)').inputValue()) === 'https://alma.example',
      'typing: the address survives the redraw of the server list',
    )
    await page.context().close()
  }

  // The Servers panel lists the saved server and the standard port that answers.
  {
    const page = await openPopup('servers')
    await page.locator('#save-btn:enabled').waitFor()
    await page.click('#gear')
    await page.locator('.sm-row .dot.is-on').first().waitFor()
    check((await page.locator('.sm-row').count()) === 2, 'servers: both local servers are listed')
    check((await page.locator('.sm-row.is-active').count()) === 1, 'servers: one is the active one')
    await shot(page, 'servers')
    await page.click('#settings-back')
    check(await page.locator('#main:not(.hide)').count(), 'servers: Back returns to the paper')
    await page.context().close()
  }
} finally {
  await browser.close()
}

console.log(fails.length ? `\n${fails.length} FAILED` : '\nall ok')
process.exit(fails.length ? 1 : 0)
