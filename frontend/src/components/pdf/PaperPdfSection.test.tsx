import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import type { PaperPdfAttempt, PaperPdfState } from '@/api/client'

import { PaperPdfSection } from './PaperPdfSection'

vi.mock('@/hooks/usePdfSources', () => ({ usePdfFetchEnabled: () => true }))
vi.mock('@/hooks/usePdfJob', () => ({ usePdfJob: () => ({ running: false, message: null, run: vi.fn() }) }))
vi.mock('@/hooks/usePaperPdf', () => ({
  usePaperPdf: (_id: string, pdf: PaperPdfState) => ({ data: { title: '', pdf }, isError: false }),
}))

const attempt = (source_id: string, outcome: string, detail: string | null): PaperPdfAttempt => ({
  source_id,
  outcome,
  http_status: null,
  detail,
  candidate_url: null,
  job_id: null,
  attempted_at: '2026-12-13T10:00:00',
})

/** The section with no kept file and the given attempts, as the detail dialog mounts it. */
function mountSection(attempts: PaperPdfAttempt[]) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const pdf: PaperPdfState = { stored: null, file_missing: false, url: null, attempts }
  return render(
    <QueryClientProvider client={client}>
      <PaperPdfSection paperId="p1" pdf={pdf} />
    </QueryClientProvider>,
  )
}

describe('PDF panel: why each source failed', () => {
  it('opens the fold and gives the refusal reason when a source could not be reached', () => {
    const { container } = mountSection([
      attempt('unpaywall', 'no_candidate', null),
      attempt('publisher', 'error', 'refused — the address is private or not allowed (not a public internet address)'),
    ])
    expect(container.querySelector('details')?.open).toBe(true)
    expect(
      screen.getByText(
        'Publisher page: refused — the address is private or not allowed (not a public internet address)',
      ),
    ).toBeInTheDocument()
    expect(screen.getByText('Unpaywall: no copy listed')).toBeInTheDocument()
  })

  it('keeps the fold closed when no source failed to answer', () => {
    const { container } = mountSection([attempt('unpaywall', 'no_candidate', null)])
    expect(container.querySelector('details')?.open).toBe(false)
  })
})
