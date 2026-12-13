/** Onboarding asks once what ALMa may do on its own (owner decisions
 * 2026-12-13, ASK-2 and ASK-8): pre-filled choices, written only on Continue,
 * through the same owners the pages use; Skip writes nothing. */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { StepBackground } from './steps/StepBackground'

const updateFeedSettings = vi.fn()
const updateDiscoverySettings = vi.fn()
const setMaintenanceConfig = vi.fn()
const setPluginEnabled = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  getFeedSettings: () => Promise.resolve({ auto_refresh_enabled: false, refresh_interval_hours: 6 }),
  getDiscoverySettings: () => Promise.resolve({ schedule: { refresh_enabled: false, refresh_interval_hours: 6 } }),
  getHealthOperations: () =>
    Promise.resolve({
      operations: [
        { key: 'metadata', destructive: false, auto_enabled: false },
        { key: 'merge', destructive: true, auto_enabled: false },
      ],
    }),
  listPlugins: () => Promise.resolve([{ id: 'open_access', enabled: true }]),
  updateFeedSettings: (body: unknown) => updateFeedSettings(body),
  updateDiscoverySettings: (body: unknown) => updateDiscoverySettings(body),
  setMaintenanceConfig: (key: string, body: unknown) => setMaintenanceConfig(key, body),
  setPluginEnabled: (id: string, enabled: boolean) => setPluginEnabled(id, enabled),
}))

function renderStep(next = vi.fn()) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <StepBackground
        state={{ step: 4 } as never}
        patch={vi.fn()}
        next={next}
        back={vi.fn()}
        finish={vi.fn()}
        finishing={false}
        total={14}
      />
    </QueryClientProvider>,
  )
  return next
}

describe('StepBackground', () => {
  beforeEach(() => {
    updateFeedSettings.mockReset().mockResolvedValue({ auto_refresh_enabled: true, refresh_interval_hours: 6, reschedule_error: null })
    updateDiscoverySettings.mockReset().mockResolvedValue({ schedule: { refresh_enabled: false, refresh_interval_hours: 6 }, reschedule_error: null })
    setMaintenanceConfig.mockReset().mockResolvedValue({})
    setPluginEnabled.mockReset().mockResolvedValue({})
  })

  it('writes the pre-filled choices on Continue, never a destructive repair', async () => {
    const next = renderStep()
    const proceed = await screen.findByRole('button', { name: 'Continue' })
    await waitFor(() => expect(proceed).not.toBeDisabled())

    fireEvent.click(proceed)

    await waitFor(() => expect(next).toHaveBeenCalled())
    expect(updateFeedSettings).toHaveBeenCalledWith({ auto_refresh_enabled: true, refresh_interval_hours: 6 })
    expect(updateDiscoverySettings).toHaveBeenCalledWith({ schedule: { refresh_enabled: false, refresh_interval_hours: 6 } })
    expect(setMaintenanceConfig).toHaveBeenCalledTimes(1)
    expect(setMaintenanceConfig).toHaveBeenCalledWith('metadata', { auto_enabled: true })
    expect(setPluginEnabled).not.toHaveBeenCalled()
  })

  it('writes nothing on Skip', async () => {
    const next = renderStep()
    fireEvent.click(await screen.findByRole('button', { name: /Skip/ }))
    expect(next).toHaveBeenCalled()
    expect(updateFeedSettings).not.toHaveBeenCalled()
    expect(setMaintenanceConfig).not.toHaveBeenCalled()
  })
})
