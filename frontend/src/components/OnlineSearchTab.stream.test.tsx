import { render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { expect, it, vi } from 'vitest'

import { OnlineSearchTab } from './OnlineSearchTab'

// Pi run 1 of v0.25.2-lite (2026-11-07, ledger 111): a source row got
// `source_pending` and then nothing, so it spun after the list was final.
vi.mock('@/api/client', async (original) => ({
  ...(await original<typeof import('@/api/client')>()),
  onlineImportSearchStream: vi.fn(async function* () {
    yield { type: 'source_pending', source: 'crossref' }
    yield { type: 'source_pending', source: 'semantic_scholar' }
    yield { type: 'source_partial', source: 'crossref', items: [], ms: 120 }
    yield { type: 'final', items: [], total: 0 }
  }),
}))

it('a source still loading when the list is final stops spinning and says timeout', async () => {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <OnlineSearchTab initialQuery="ventral stream" autoRun />
    </QueryClientProvider>,
  )

  const strip = await screen.findByTestId('online-search-progress')
  const row = (await within(strip).findByText('semantic_scholar')).parentElement as HTMLElement
  expect(await within(row).findByText(/timeout/)).toBeInTheDocument()
  expect(row.querySelector('.animate-spin')).toBeNull()
})
