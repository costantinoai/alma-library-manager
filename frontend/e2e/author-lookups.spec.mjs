// Author lookups leave the request (ledger 106 steps 6d-3 / 6e). Drives the real app.
//
// Run with a dev stack up and an ORCID of an author not yet in this ALMa:
//   ALMA_URL=http://127.0.0.1:5241 ALMA_ORCID=0000-0000-0000-0000 node e2e/author-lookups.spec.mjs
// It checks that
//   1. Add author by ORCID answers at once ("Author added"): no provider call in the request,
//   2. the background lookup's verdict arrives afterwards as its own toast,
//   3. the author's Identifiers tab runs "Look again" through the same job and says when it looked up,
//   4. the browser logged no errors.
// Screenshots are written to ALMA_SCREENSHOT_DIR.
import { chromium } from 'playwright'

const BASE = process.env.ALMA_URL ?? 'http://127.0.0.1:5173'
const ORCID = process.env.ALMA_ORCID
const SHOTS = process.env.ALMA_SCREENSHOT_DIR ?? '.'
if (!ORCID) throw new Error('Set ALMA_ORCID to an author not yet in this ALMa')

const VERDICT = /identity confirmed|needs your review|identity problem|no profile found|looked up/

const browser = await chromium.launch({ executablePath: process.env.ALMA_BROWSER_EXECUTABLE || undefined })
const page = await browser.newPage({ viewport: { width: 1360, height: 1200 } })
const errors = []
page.on('pageerror', (err) => errors.push(String(err)))
page.on('console', (msg) => {
  if (msg.type() === 'error') errors.push(msg.text())
})

// 1 + 2. Add author: the request writes, the lookup runs in the background.
await page.goto(`${BASE}/#/authors?action=follow`)
await page.getByPlaceholder('e.g., 0000-0002-1825-0097').fill(ORCID)
const started = Date.now()
await page.getByRole('button', { name: 'Add Author' }).click()
await page.getByText('Author added').first().waitFor({ timeout: 15_000 })
const addedMs = Date.now() - started
const verdictToast = page.getByText(VERDICT).first()
await verdictToast.waitFor({ timeout: 120_000 })
const verdictMs = Date.now() - started
const verdict = await verdictToast.innerText()
await page.screenshot({ path: `${SHOTS}/author-lookups-add.png`, fullPage: false })

// 3. The Identifiers tab reads what the lookup stored; "Look again" waits for the one job.
await page.goto(`${BASE}/#/authors?author=${encodeURIComponent(ORCID)}`)
await page.getByRole('tab', { name: 'Identifiers' }).click()
const lookButton = page.getByRole('button', { name: /Look (up|again)/ })
await lookButton.waitFor({ timeout: 30_000 })
// Wait inside the dialog: the Add toast above may still show a verdict for the same person.
const dialog = page.getByRole('dialog')
const lookStarted = Date.now()
await lookButton.click()
const looking = dialog.getByText('Looking this author up')
await looking.waitFor({ state: 'attached', timeout: 5_000 }).catch(() => {}) // a quick lookup may end first
await looking.waitFor({ state: 'detached', timeout: 120_000 })
const stamp = await dialog.getByText(/Candidates from the lookup of/).innerText({ timeout: 120_000 })
const inlineVerdict = await dialog.getByText(VERDICT).first().innerText({ timeout: 120_000 })
const lookMs = Date.now() - lookStarted
// The panel refetches the author after the lookup: its header must show the stored name, not the ORCID placeholder.
const realName = inlineVerdict.split(':')[0].trim()
await dialog.getByText(realName, { exact: true }).first().waitFor({ timeout: 10_000 })
// ...and its OpenAlex field the id the lookup stored (the fields used to keep the value they opened with).
const openalexField = dialog.getByPlaceholder('OpenAlex ID (A...)')
await page.waitForFunction((el) => /^A\d+$/.test(el.value), await openalexField.elementHandle(), { timeout: 10_000 })
const openalexShown = await openalexField.inputValue()
await page.screenshot({ path: `${SHOTS}/author-lookups-identifiers.png`, fullPage: false })
await browser.close()

// The stored lookup time is naive UTC: the page must show it in local time ("8 Nov 2026, 14:22").
const shown = stamp.match(/, (\d{2}):(\d{2})\./)
const now = new Date()
const minutesOff = shown ? Math.abs(Number(shown[1]) * 60 + Number(shown[2]) - (now.getHours() * 60 + now.getMinutes())) : null
console.log(JSON.stringify({ addedMs, verdictMs, verdict, lookMs, inlineVerdict, stamp, minutesOff, openalexShown, errors }, null, 2))
if (addedMs > 10_000) throw new Error(`Add author answered after ${addedMs} ms: the request still waits on a lookup`)
if (minutesOff === null || minutesOff > 10) throw new Error(`lookup time not shown in local time: "${stamp}"`)
if (errors.length) throw new Error(`browser errors: ${errors.join(' | ')}`)
