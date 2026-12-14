/** One auto-refresh control per page header: the switch, and the interval
 * beside it only while the switch is on (settings audit 2026-12-13, G3). */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { AutoRefreshControl } from './AutoRefreshControl'

const getFeedSettings = vi.fn()
const updateFeedSettings = vi.fn()
const getDiscoverySettings = vi.fn()
const updateDiscoverySettings = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  getFeedSettings: () => getFeedSettings(),
  updateFeedSettings: (body: unknown) => updateFeedSettings(body),
  getDiscoverySettings: () => getDiscoverySettings(),
  updateDiscoverySettings: (body: unknown) => updateDiscoverySettings(body),
}))

function renderControl(kind: 'feed' | 'discovery') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <AutoRefreshControl kind={kind} />
    </QueryClientProvider>,
  )
}

describe('AutoRefreshControl', () => {
  beforeEach(() => {
    getFeedSettings.mockReset()
    updateFeedSettings.mockReset()
    getDiscoverySettings.mockReset()
    updateDiscoverySettings.mockReset()
  })

  it('shows no interval while auto-refresh is off', async () => {
    getFeedSettings.mockResolvedValue({ auto_refresh_enabled: false, refresh_interval_hours: 6 })
    renderControl('feed')
    await screen.findByText('Auto-refresh off')
    expect(screen.queryByRole('spinbutton')).toBeNull()
  })

  it('saves the Feed interval typed beside the switch', async () => {
    getFeedSettings.mockResolvedValue({ auto_refresh_enabled: true, refresh_interval_hours: 6 })
    updateFeedSettings.mockResolvedValue({
      auto_refresh_enabled: true, refresh_interval_hours: 12, reschedule_error: null,
    })
    renderControl('feed')
    const input = await screen.findByRole('spinbutton', { name: /Feed auto-refresh interval/ })

    fireEvent.change(input, { target: { value: '12' } })
    fireEvent.blur(input)

    await waitFor(() =>
      expect(updateFeedSettings).toHaveBeenCalledWith({ auto_refresh_enabled: true, refresh_interval_hours: 12 }),
    )
  })

  it('switches Discovery on with a partial update that names only the schedule', async () => {
    getDiscoverySettings.mockResolvedValue({ schedule: { refresh_enabled: false, refresh_interval_hours: 0 } })
    updateDiscoverySettings.mockResolvedValue({
      schedule: { refresh_enabled: true, refresh_interval_hours: 6 }, reschedule_error: null,
    })
    renderControl('discovery')

    const toggle = await screen.findByRole('switch', { name: /Discovery auto-refresh/ })
    await waitFor(() => expect(toggle).not.toBeDisabled())
    fireEvent.click(toggle)

    await waitFor(() =>
      expect(updateDiscoverySettings).toHaveBeenCalledWith({
        schedule: { refresh_enabled: true, refresh_interval_hours: 6 },
      }),
    )
  })
})
