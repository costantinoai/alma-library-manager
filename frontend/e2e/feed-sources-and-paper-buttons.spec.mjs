/** Real app: the Feed's source toggles, and the same paper buttons wherever papers are listed.
 *
 * Andrea 2027-01-02: "the option via toggle to show/hide papers for each source type (keyword,
 * authors, venue)"; "any place where papers are shown, should have all buttons (including the add
 * to reading list, which now is not there in e.g. search)".
 *
 * Needs a running dev stack whose Feed holds papers from authors and from a keyword rule.
 * WRITES: puts two papers on the reading list and takes them off again. One of them is new to ALMa and
 * stays as a tracked paper. Run against a dev or throwaway profile, never prod. The search's answer
 * is a stand-in, so no provider is asked for it; saving the new paper does ask OpenAlex.
 *   ALMA_URL=http://127.0.0.1:5173 ALMA_API=http://127.0.0.1:8001/api/v1 node e2e/feed-sources-and-paper-buttons.spec.mjs
 */
import { chromium } from 'playwright'

const base = process.env.ALMA_URL ?? 'http://127.0.0.1:5173'
const api = process.env.ALMA_API ?? 'http://127.0.0.1:8001/api/v1'
const shots = process.env.ALMA_SHOT_DIR ?? '/tmp'
const fails = []
const check = (ok, msg) => { console.log(`${ok ? '  ok  ' : '  FAIL'} ${msg}`); if (!ok) fails.push(msg) }
const get = async (path) => (await fetch(`${api}${path}`)).json()
const QUEUE = 'Add to reading list — decide later'
const QUEUED = 'Remove from reading list'

/** The six paper buttons, by what a screen reader says. */
const BUTTONS = {
  'reading list': /reading list/i,
  save: /^(Save to library|Remove from library|In your library)$/,
  collections: /collections/i,
  dislike: /^Negative signal/,
  like: /^Like/,
  love: /^Love/,
}

const browser = await chromium.launch({ executablePath: process.env.ALMA_BROWSER_EXECUTABLE || undefined })
const context = await browser.newContext({ viewport: { width: 1360, height: 1000 }, reducedMotion: 'reduce' })
await context.addInitScript(() => {
  for (const key of ['home', 'feed', 'library', 'authors', 'discovery', 'insights', 'health', 'settings']) {
    localStorage.setItem(`alma.tour.${key}.completed`, 'done')
  }
})
const errors = []
/** One page per place, so the places are checked side by side. */
async function open(hash) {
  const page = await context.newPage()
  page.on('pageerror', (error) => errors.push(`${hash}: ${error}`))
  await page.goto(`${base}/#/${hash}`, { waitUntil: 'domcontentloaded' })
  return page
}
async function hasAllButtons(scope, place) {
  const row = scope.getByTestId('paper-actions').first()
  await row.waitFor({ timeout: 12_000 })
  const names = await row.getByRole('button').evaluateAll((all) =>
    all.map((b) => b.getAttribute('aria-label') === 'Collections' ? b.title : b.getAttribute('aria-label') || b.title))
  const missing = Object.entries(BUTTONS).filter(([, name]) => !names.some((n) => name.test(n))).map(([k]) => k)
  check(missing.length === 0, `${place}: every paper button${missing.length ? ` (missing: ${missing.join(', ')})` : ''}`)
  return row
}

async function feedToggles() {
  const totals = {}
  for (const [name, query] of Object.entries({
    authors: 'sources=authors', keywords: 'sources=keywords', both: 'sources=authors&sources=keywords',
    all: 'sources=authors&sources=keywords&sources=journals',
  })) totals[name] = (await get(`/feed?${query}`)).total
  const page = await open('feed')
  const group = page.getByRole('group', { name: 'Show papers from' })
  const toggle = (name) => group.getByRole('button', { name })
  const shows = async (count, msg) => {
    await page.getByText(`${count} papers`, { exact: true }).waitFor({ timeout: 15_000 }).then(
      () => check(true, `feed: ${msg} (${count})`), () => check(false, `feed: ${msg} (${count})`))
  }
  await shows(totals.both, 'authors and keywords at first, journals on their own tab')
  await page.screenshot({ path: `${shots}/feed-sources.png` })
  await toggle('Keywords').click()
  await shows(totals.authors, 'Keywords off leaves the authors')
  await page.reload({ waitUntil: 'domcontentloaded' })
  await shows(totals.authors, 'the choice survives a reload')
  await page.screenshot({ path: `${shots}/feed-sources-no-keywords.png` })
  await toggle('Authors').click()
  await page.getByText('Every source is hidden').waitFor()
  check(true, 'feed: with every source off the page says so')
  await toggle('Keywords').click()
  await shows(totals.keywords, 'only keywords')
  const strong = (await get('/feed?sources=keywords&hide_weak=true')).total
  await toggle('Hide weak matches').click()
  await shows(strong, 'weak keyword matches can be hidden')
  await page.screenshot({ path: `${shots}/feed-hide-weak.png` })
  await toggle('Hide weak matches').click()
  await shows(totals.keywords, 'and shown again')
  await toggle('Authors').click()
  await toggle('Journals').click()
  await shows(totals.all, 'Journals joins the inbox')
  await hasAllButtons(page, 'Feed')
  await toggle('Journals').click()
  await page.close()
}

async function search() {
  const held = (await get('/feed?sources=authors')).items.find((i) => !i.paper.reading_status).paper
  const item = (extra) => ({
    openalex_id: '', abstract: '', year: 2026, publication_date: '2026-12-20', journal: 'arXiv', url: '',
    cited_by_count: 0, topics: [], sources: ['arxiv'], paper_id: null, paper_status: null, in_library: false,
    rating: 0, reading_status: null, ...extra,
  })
  const fresh = `Manifolds of the e2e brain ${Date.now()}`
  const items = [
    item({ title: held.title, authors: held.authors ?? '', doi: held.doi ?? '', paper_id: held.id, paper_status: 'tracked' }),
    item({ title: fresh, authors: 'Ada Example', doi: `10.48550/arxiv.${Date.now()}` }),
  ]
  const page = await open('home?action=find')
  await page.route('**/library/import/search/stream*', (route) => route.fulfill({
    contentType: 'application/x-ndjson',
    body: [{ type: 'source_pending', source: 'arxiv' }, { type: 'source_partial', source: 'arxiv', items, ms: 9 },
      { type: 'final', items, total: 2 }, { type: 'personal_fit', items }].map((e) => JSON.stringify(e)).join('\n') + '\n',
  }))
  const input = page.getByLabel('Search online sources')
  await input.fill('manifolds of the brain')
  await input.press('Enter')
  const results = page.getByTestId('online-search-results')
  await hasAllButtons(results, 'Find & add search')
  const cards = results.getByTestId('paper-actions')
  for (const [i, what] of [[0, 'a paper ALMa holds'], [1, 'a paper new to ALMa']]) {
    await cards.nth(i).getByRole('button', { name: QUEUE }).click()
    await cards.nth(i).getByRole('button', { name: QUEUED }).waitFor({ timeout: 30_000 })
    check(true, `search: ${what} can be put on the reading list`)
  }
  await results.scrollIntoViewIfNeeded()
  await page.screenshot({ path: `${shots}/search-reading-list.png` })
  const queue = (await get('/library/reading-queue')).reading
  const added = queue.find((p) => p.title === fresh)
  check(Boolean(queue.find((p) => p.id === held.id)), 'search: the held paper is on the reading list')
  check(added?.status === 'tracked' && !added?.rating, 'search: the new paper is on the list, not saved and not rated')
  for (const i of [0, 1]) {
    await cards.nth(i).getByRole('button', { name: QUEUED }).click()
    await cards.nth(i).getByRole('button', { name: QUEUE }).waitFor()
  }
  const after = (await get('/library/reading-queue')).reading
  check(!after.some((p) => p.title === fresh || p.id === held.id), 'search: both can be taken off again')
  await page.close()
}

async function library() {
  const collection = (await get('/library/collections')).find((c) => c.item_count > 0)
  await Promise.all([
    (async () => {
      const page = await open(`library?collection=${collection.id}`)
      const row = await hasAllButtons(page, 'Library collections')
      await row.scrollIntoViewIfNeeded()
      await page.screenshot({ path: `${shots}/library-collections.png` })
      await page.close()
    })(),
    (async () => {
      const page = await open('library?tab=reading')
      await hasAllButtons(page, 'Reading list')
      await page.screenshot({ path: `${shots}/library-reading.png` })
      await page.close()
    })(),
    (async () => {
      const saved = (await get('/library/saved?limit=1'))
      const page = await open(`library?paper=${(Array.isArray(saved) ? saved : saved.items)[0].id}`)
      await page.route('**/prior-works*', (route) => route.fulfill({ json: {
        direction: 'prior', source_paper_id: 'x', status: 'fresh', fetched_at: null, remote_count: 1, in_library_count: 0,
        works: [{ paper_id: null, title: 'A work it builds on', openalex_id: 'W1', cited_by_count: 3, status: null }],
      } }))
      const dialog = page.getByRole('dialog')
      await hasAllButtons(dialog, 'Paper details')
      await page.screenshot({ path: `${shots}/paper-details.png` })
      await dialog.getByText('Builds on', { exact: true }).click()
      await dialog.getByText('A work it builds on').waitFor()
      await hasAllButtons(dialog.getByTestId('paper-actions').last().locator('..'), 'Paper details, a work it builds on')
      await page.close()
    })(),
    (async () => {
      const page = await open('library?tab=saved')
      await page.locator('summary', { hasText: 'Review Library metadata' }).click()
      await hasAllButtons(page, 'Library metadata review')
      await page.screenshot({ path: `${shots}/library-review.png` })
      await page.close()
    })(),
  ])
}

async function similarPapers() {
  const held = (await get('/feed?sources=authors')).items[1].paper
  const page = await open('library?tab=saved')
  await page.route('**/discovery/similar', (route) => route.fulfill({ json: {
    cached: true, seed_count: 1, channels: [], results: [
      { paper_id: held.id, title: held.title, authors: held.authors, score: 71, source_type: 'corpus_neighbour', status: 'tracked', rating: 0, reading_status: 'reading' },
      { paper_id: null, title: 'A similar paper from outside', doi: '10.1/out', score: 64, source_type: 'openalex_related', source_key: 'x' },
    ] } }))
  await page.getByRole('checkbox').nth(1).click()
  await page.getByRole('button', { name: /similar/i }).filter({ hasText: /similar/i }).first().click()
  const dialog = page.getByRole('dialog')
  await hasAllButtons(dialog, 'Similar papers')
  check(await dialog.getByRole('button', { name: QUEUED }).count() === 1, 'similar: a paper on the reading list is shown as queued')
  await page.screenshot({ path: `${shots}/similar-papers.png` })
  await page.close()
}

async function home() {
  const page = await open('home')
  const row = await hasAllButtons(page, 'Home reading list')
  check(await row.getByRole('button', { name: QUEUED }).count() === 1, 'home: a paper on the reading list is shown as queued')
  await row.scrollIntoViewIfNeeded()
  await page.screenshot({ path: `${shots}/home-reading.png` })
  await page.close()
}

async function authorPanel() {
  const authors = await get('/authors?limit=50')
  const list = Array.isArray(authors) ? authors : authors.items
  const author = list.find((a) => (a.publication_count ?? 0) > 0) ?? list[0]
  const page = await open(`authors?author=${encodeURIComponent(author.id)}`)
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('tab', { name: 'Publications' }).click()
  await hasAllButtons(dialog, 'Author publications')
  await page.screenshot({ path: `${shots}/author-publications.png` })
  await page.close()
}

try {
  const places = { feedToggles, library, similarPapers, home, authorPanel }
  await Promise.all(Object.entries(places).map(([name, run]) =>
    run().catch((error) => check(false, `${name}: ${String(error).split('\n').slice(0, 3).join(' ')}`))))
  // After the others: it changes the reading list they read.
  await search().catch((error) => check(false, `search: ${String(error).split('\n').slice(0, 3).join(' ')}`))
  check(errors.length === 0, `no page errors${errors.length ? `: ${errors.join(' | ')}` : ''}`)
} finally {
  await browser.close()
}
console.log(fails.length ? `\n${fails.length} FAILED` : '\nall ok')
process.exit(fails.length ? 1 : 0)
