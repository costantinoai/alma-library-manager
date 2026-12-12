import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

/* The dwell sender and the backend handler both work (this file and
 * tests/test_signal_paper_opens.py); what reads an abstract most often is the
 * details popup, whose open PaperDetailPanel records. */

import { trackInteraction } from '@/api/client'
import { PaperCard } from './PaperCard'

vi.mock('@/api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/client')>()
  return { ...actual, listCollections: vi.fn().mockResolvedValue([]), trackInteraction: vi.fn() }
})

function renderCard() {
  const client = new QueryClient()
  return render(
    <QueryClientProvider client={client}>
      <PaperCard paper={{ id: 'paper-1', title: 'A paper', abstract: 'Some abstract text.' }} onAdd={() => undefined} />
    </QueryClientProvider>,
  )
}

describe('PaperCard abstract dwell', () => {
  afterEach(() => { vi.useRealTimers(); vi.mocked(trackInteraction).mockClear() })

  it('sends the dwell when the abstract is collapsed after more than two seconds', () => {
    vi.useFakeTimers()
    renderCard()
    fireEvent.click(screen.getByRole('button', { name: /Abstract/ }))
    vi.advanceTimersByTime(3000)
    fireEvent.click(screen.getByRole('button', { name: /Abstract/ }))
    expect(trackInteraction).toHaveBeenCalledWith('abstract_engagement', 'paper-1', { durationMs: 3000 })
  })

  it('sends nothing for a glance under two seconds', () => {
    vi.useFakeTimers()
    renderCard()
    fireEvent.click(screen.getByRole('button', { name: /Abstract/ }))
    vi.advanceTimersByTime(1000)
    fireEvent.click(screen.getByRole('button', { name: /Abstract/ }))
    expect(trackInteraction).not.toHaveBeenCalled()
  })

  it('sends the dwell when the card unmounts with the abstract open', () => {
    vi.useFakeTimers()
    const view = renderCard()
    fireEvent.click(screen.getByRole('button', { name: /Abstract/ }))
    vi.advanceTimersByTime(3000)
    view.unmount()
    expect(trackInteraction).toHaveBeenCalledWith('abstract_engagement', 'paper-1', { durationMs: 3000 })
  })
})
