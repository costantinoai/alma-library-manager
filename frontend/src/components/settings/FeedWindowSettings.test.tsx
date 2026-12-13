/** Feed > Tune monitors holds the Feed's window and preprint switch; each
 * change names only its own field (settings audit 2026-12-13, G4). */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { FeedWindowSettings } from './FeedWindowSettings'

const getDiscoverySettings = vi.fn()
const updateDiscoverySettings = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  getDiscoverySettings: () => getDiscoverySettings(),
  updateDiscoverySettings: (body: unknown) => updateDiscoverySettings(body),
}))

const SAVED = {
  monitor_defaults: { author_per_refresh: 20, search_limit: 15, recency_years: 2, include_preprints: true },
}

function renderIt() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <FeedWindowSettings />
    </QueryClientProvider>,
  )
}

describe('FeedWindowSettings', () => {
  beforeEach(() => {
    getDiscoverySettings.mockReset().mockResolvedValue(SAVED)
    updateDiscoverySettings.mockReset().mockResolvedValue({ ...SAVED, reschedule_error: null })
  })

  it('saves only the number of years', async () => {
    renderIt()
    const input = await screen.findByRole('spinbutton', { name: /Years of papers/ })
    await waitFor(() => expect(input).toHaveValue(2))

    fireEvent.change(input, { target: { value: '4' } })
    fireEvent.blur(input)

    await waitFor(() =>
      expect(updateDiscoverySettings).toHaveBeenCalledWith({ monitor_defaults: { recency_years: 4 } }),
    )
  })

  it('saves only the preprint switch', async () => {
    renderIt()
    const toggle = await screen.findByRole('switch', { name: /Include preprints/ })
    await waitFor(() => expect(toggle).not.toBeDisabled())

    fireEvent.click(toggle)

    await waitFor(() =>
      expect(updateDiscoverySettings).toHaveBeenCalledWith({ monitor_defaults: { include_preprints: false } }),
    )
  })
})
