/** Opening the details popup, and a link clicked in it, are recorded once per
 * open with the surface the popup was opened on (the backend bounds repeats). */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import { TooltipProvider } from '@/components/ui/tooltip'
import { trackInteraction, type Publication } from '@/api/client'
import { PaperDetailPanel } from './PaperDetailPanel'

vi.mock('@/api/client', async (importOriginal) => {
  const real = await importOriginal<typeof import('@/api/client')>()
  return {
    ...real,
    api: { ...real.api, get: () => new Promise(() => undefined) },
    trackInteraction: vi.fn(),
  }
})

const paper = {
  id: 'p1', title: 'Opened paper', authors: 'A. Author', year: 2024, cited_by_count: 0,
  doi: '10.1000/p1',
} as Publication

function renderPanel(open: boolean) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const ui = (isOpen: boolean) => (
    <QueryClientProvider client={client}>
      <TooltipProvider>
        <PaperDetailPanel paper={paper} open={isOpen} onOpenChange={() => undefined} surface="feed" />
      </TooltipProvider>
    </QueryClientProvider>
  )
  const view = render(ui(open))
  return { rerender: (isOpen: boolean) => view.rerender(ui(isOpen)) }
}

describe('PaperDetailPanel engagement', () => {
  it('records one open per opening, with its surface', () => {
    vi.mocked(trackInteraction).mockClear()
    const view = renderPanel(false)
    expect(trackInteraction).not.toHaveBeenCalled()
    view.rerender(true)
    view.rerender(true)
    expect(vi.mocked(trackInteraction).mock.calls).toEqual([['paper_open', 'p1', { surface: 'feed' }]])
  })

  it('records a click on an external link', () => {
    vi.mocked(trackInteraction).mockClear()
    renderPanel(true)
    fireEvent.click(screen.getByRole('link', { name: /DOI/ }))
    expect(trackInteraction).toHaveBeenCalledWith('external_link_click', 'p1', { surface: 'feed' })
  })
})
