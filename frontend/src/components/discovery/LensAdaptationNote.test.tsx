import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { LensAdaptation } from '@/api/client'
import { LensAdaptationNote } from './LensAdaptationNote'

const getLensAdaptation = vi.fn()
const resetLensAdaptation = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  getLensAdaptation: (...args: unknown[]) => getLensAdaptation(...args),
  resetLensAdaptation: (...args: unknown[]) => resetLensAdaptation(...args),
}))

function adaptation(labels: string[]): LensAdaptation {
  return {
    lens_id: 'lens-1',
    adapted_units: labels.length,
    units: labels.map((label) => ({
      unit: label,
      label,
      weights: {},
      baseline: {},
      deployed_at: '2026-12-10T10:00:00',
      decision: null,
    })),
  }
}

function show() {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <LensAdaptationNote lensId="lens-1" />
    </QueryClientProvider>,
  )
}

describe('LensAdaptationNote', () => {
  beforeEach(() => {
    getLensAdaptation.mockReset()
    resetLensAdaptation.mockReset().mockResolvedValue({ lens_id: 'lens-1', reset_units: 1 })
  })

  it('says nothing while every branch ranks with the configured weights', async () => {
    getLensAdaptation.mockResolvedValue(adaptation([]))
    show()
    await waitFor(() => expect(getLensAdaptation).toHaveBeenCalledWith('lens-1'))
    expect(screen.queryByRole('button', { name: 'Reset' })).not.toBeInTheDocument()
  })

  it('names the adapted branches and resets them', async () => {
    getLensAdaptation.mockResolvedValue(adaptation(['Vision / cortex']))
    show()
    expect(await screen.findByText(/adapted to your verdicts in 1 branch \(Vision \/ cortex\)/)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }))
    await waitFor(() => expect(resetLensAdaptation).toHaveBeenCalledWith('lens-1'))
  })
})
