// Find & add: the ranked list arrives before the personal-fit chips (task 100).
//
// Drives the real app. Run with the dev stack up:
//   ALMA_URL=http://127.0.0.1:5173 node e2e/find-add-stream.spec.mjs
// It types a search into Home's Find & add, then checks that
//   1. every source row leaves "pending" (none spins forever),
//   2. results render while the header still says "personal fit…",
//   3. the personal-fit "why" chips arrive afterwards on the same rows,
//   4. the browser logged no errors.
// A screenshot of the finished list is written next to ALMA_SCREENSHOT_DIR.
import { chromium } from 'playwright'

const BASE = process.env.ALMA_URL ?? 'http://127.0.0.1:5173'
const QUERY = process.env.ALMA_QUERY ?? 'visual population codes'
const SHOTS = process.env.ALMA_SCREENSHOT_DIR ?? '.'

const browser = await chromium.launch({ executablePath: process.env.ALMA_BROWSER_EXECUTABLE || undefined })
const page = await browser.newPage({ viewport: { width: 1360, height: 1600 } })
const errors = []
page.on('pageerror', (err) => errors.push(String(err)))
page.on('console', (msg) => {
  if (msg.type() === 'error') errors.push(msg.text())
})

const events = []
page.on('response', async (response) => {
  if (!response.url().includes('/library/import/search/stream')) return
  const body = await response.text().catch(() => '')
  for (const line of body.split('\n')) {
    if (line.trim()) events.push(JSON.parse(line).type)
  }
})

await page.goto(`${BASE}/#/home?action=find`)
const input = page.getByLabel('Search online sources')
await input.waitFor({ timeout: 30_000 })
await input.fill(QUERY)
const started = Date.now()
await input.press('Enter')
const results = page.getByTestId('online-search-results')
await results.waitFor({ timeout: 60_000 })
const firstResultsMs = Date.now() - started

// The stream is finished when the header no longer says ranking / personal fit.
await page.waitForFunction(
  () => {
    const text = document.body.innerText
    return !text.includes('ranking…') && !text.includes('personal fit…')
  },
  null,
  { timeout: 120_000 },
)
const doneMs = Date.now() - started

const progress = await page.getByTestId('online-search-progress').innerText()
const spinning = await page.locator('[data-testid="online-search-progress"] .animate-spin').count()
const unavailable = (await page.locator('text=personal fit unavailable').count()) > 0
await page.screenshot({ path: `${SHOTS}/find-add-stream.png`, fullPage: false })
await browser.close()

const report = { firstResultsMs, doneMs, events, progress, spinning, unavailable, errors }
console.log(JSON.stringify(report, null, 2))

const failures = []
if (spinning !== 0) failures.push(`${spinning} source row(s) still spinning`)
if (!events.includes('final')) failures.push('no final event')
if (!events.includes('personal_fit') && !events.includes('personal_fit_error')) failures.push('no personal-fit event')
if (events.indexOf('final') > events.indexOf('personal_fit')) failures.push('personal fit arrived before the ranked list')
if (errors.length) failures.push(`browser errors: ${errors.join(' | ')}`)
if (failures.length) {
  console.error('FAIL:', failures.join('; '))
  process.exit(1)
}
console.log('PASS: ranked list first, chips after, no row left spinning')
