/** The "Builds on" / "Extended by" tabs read the stored list and wait on a job.
 *
 * GET /papers/{id}/prior-works is a pure read (ledger 116 step 5, decision D).
 * When it says `missing`, the section asks POST /network-refresh, waits for
 * the job (useAsyncRefresh) and then shows the list the read now returns.
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { TooltipProvider } from '@/components/ui/tooltip'
import type { Publication } from '@/api/client'
import { PaperDetailPanel } from './PaperDetailPanel'

const getPriorWorks = vi.fn()
const refreshPaperNetwork = vi.fn()
const waitForJob = vi.fn()

vi.mock('@/api/client', async (importOriginal) => {
  const real = await importOriginal<typeof import('@/api/client')>()
  return {
    ...real,
    api: { ...real.api, get: () => new Promise(() => undefined) },
    getPriorWorks: (...args: unknown[]) => getPriorWorks(...args),
    getDerivativeWorks: () => Promise.resolve({ direction: 'derivative', status: 'fresh', works: [], fetched_at: null }),
    refreshPaperNetwork: (...args: unknown[]) => refreshPaperNetwork(...args),
    waitForJob: (...args: unknown[]) => waitForJob(...args),
    trackInteraction: vi.fn(),
  }
})

const paper = { id: 'p1', title: 'Anchor paper', authors: 'A. Author', year: 2024, cited_by_count: 0 } as Publication

function renderPanel() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <TooltipProvider>
        <PaperDetailPanel paper={paper} open onOpenChange={() => undefined} surface="discovery" />
      </TooltipProvider>
    </QueryClientProvider>,
  )
}

const work = {
  paper_id: null, title: 'A referenced paper', authors: 'B. Author', year: 2020, doi: null, url: null,
  journal: null, abstract: null, tldr: null, cited_by_count: 1, openalex_id: 'W7', in_library: false,
}

describe('PaperDetailPanel network tabs', () => {
  beforeEach(() => {
    getPriorWorks.mockReset()
    refreshPaperNetwork.mockReset()
    waitForJob.mockReset()
  })

  it('fetches a missing list through the refresh job, then shows it', async () => {
    getPriorWorks
      .mockResolvedValueOnce({ direction: 'prior', source_paper_id: 'p1', status: 'missing', works: [], fetched_at: null })
      .mockResolvedValue({ direction: 'prior', source_paper_id: 'p1', status: 'fresh', works: [work], fetched_at: '2026-11-08T14:00:00' })
    refreshPaperNetwork.mockResolvedValue({ job_id: 'job_1', status: 'queued' })
    waitForJob.mockResolvedValue({ works: 1 })

    renderPanel()
    fireEvent.click(screen.getByText('Builds on'))

    expect(await screen.findByText('A referenced paper')).toBeInTheDocument()
    expect(refreshPaperNetwork).toHaveBeenCalledWith('p1', 'prior', false)
    expect(waitForJob).toHaveBeenCalledWith('job_1', expect.anything())
  })

  it('asks for no job when the stored list is fresh', async () => {
    getPriorWorks.mockResolvedValue({ direction: 'prior', source_paper_id: 'p1', status: 'fresh', works: [work], fetched_at: '2026-11-08T14:00:00' })

    renderPanel()
    fireEvent.click(screen.getByText('Builds on'))

    expect(await screen.findByText('A referenced paper')).toBeInTheDocument()
    expect(refreshPaperNetwork).not.toHaveBeenCalled()
  })

  it('shows the job failure instead of an empty list', async () => {
    getPriorWorks.mockResolvedValue({ direction: 'prior', source_paper_id: 'p1', status: 'missing', works: [], fetched_at: null })
    refreshPaperNetwork.mockResolvedValue({ job_id: 'job_1', status: 'queued' })
    waitForJob.mockRejectedValue(new Error('OpenAlex is unavailable'))

    renderPanel()
    fireEvent.click(screen.getByText('Builds on'))

    await waitFor(() => expect(screen.getByText(/Could not fetch from OpenAlex: OpenAlex is unavailable/)).toBeInTheDocument())
  })
})
