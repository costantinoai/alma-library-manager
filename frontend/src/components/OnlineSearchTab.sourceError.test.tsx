import { render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { expect, it, vi } from 'vitest'

import { OnlineSearchTab } from './OnlineSearchTab'

// Owner, 2026-11-08 (Pi with its proxy down): every source but OpenAlex showed
// a green tick and 0 results. A source that failed says how, and the search
// ends in the error state, never in "no results".
vi.mock('@/api/client', async (original) => ({
  ...(await original<typeof import('@/api/client')>()),
  onlineImportSearchStream: vi.fn(async function* () {
    yield { type: 'source_pending', source: 'crossref' }
    yield { type: 'source_pending', source: 'semantic_scholar' }
    yield { type: 'source_pending', source: 'openalex' }
    yield {
      type: 'source_error',
      source: 'crossref',
      kind: 'unreachable',
      error: 'Crossref work search failed: HTTPSConnectionPool(host=api.crossref.org): Max retries exceeded',
      ms: 40,
    }
    yield { type: 'source_error', source: 'semantic_scholar', kind: 'skipped', error: 'HTTP 429 cooldown', ms: 0 }
    yield { type: 'source_timeout', source: 'openalex', ms: 15000 }
    yield {
      type: 'error',
      error:
        'Search failed, no source answered (unreachable: crossref; not asked: semantic_scholar; no answer in time: openalex).',
    }
  }),
}))

it('a failed source names its failure and the search ends as an error, not as no results', async () => {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <OnlineSearchTab initialQuery="ventral stream" autoRun />
    </QueryClientProvider>,
  )

  const strip = await screen.findByTestId('online-search-progress')
  const crossref = (await within(strip).findByText('crossref')).parentElement as HTMLElement
  const reason = await within(crossref).findByText(/unreachable/)
  // The transport's own text is the tooltip, not the label.
  expect(reason).toHaveAttribute('title', expect.stringContaining('Max retries exceeded'))
  expect(crossref.textContent).not.toContain('HTTPSConnectionPool')

  const s2 = (await within(strip).findByText('semantic_scholar')).parentElement as HTMLElement
  expect(await within(s2).findByText(/rate-limited/)).toBeInTheDocument()

  expect(await screen.findByText(/Search failed, no source answered/)).toBeInTheDocument()
  expect(screen.queryByText(/no results/i)).toBeNull()
  // Nothing reads as a success.
  expect(strip.querySelector('.text-success-600')).toBeNull()
})
