/** Onboarding asks once what ALMa may do on its own: pre-filled choices,
 * written only on Continue, through the same owners the pages use; the repair
 * answer sets "Keep my data repaired"; Skip writes nothing. */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { StepBackground } from './steps/StepBackground'

const updateFeedSettings = vi.fn()
const updateDiscoverySettings = vi.fn()
const setAutoRepair = vi.fn()
const setPluginEnabled = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  getFeedSettings: () => Promise.resolve({ auto_refresh_enabled: false, refresh_interval_hours: 6 }),
  getDiscoverySettings: () => Promise.resolve({ schedule: { refresh_enabled: false, refresh_interval_hours: 6 } }),
  listPlugins: () => Promise.resolve([{ id: 'open_access', enabled: true }]),
  updateFeedSettings: (body: unknown) => updateFeedSettings(body),
  updateDiscoverySettings: (body: unknown) => updateDiscoverySettings(body),
  setAutoRepair: (enabled: boolean) => setAutoRepair(enabled),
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
    setAutoRepair.mockReset().mockResolvedValue({ enabled: true })
    setPluginEnabled.mockReset().mockResolvedValue({})
  })

  it('writes the pre-filled choices on Continue, the repair answer as the master switch', async () => {
    const next = renderStep()
    const proceed = await screen.findByRole('button', { name: 'Continue' })
    await waitFor(() => expect(proceed).not.toBeDisabled())

    fireEvent.click(proceed)

    await waitFor(() => expect(next).toHaveBeenCalled())
    expect(updateFeedSettings).toHaveBeenCalledWith({ auto_refresh_enabled: true, refresh_interval_hours: 6 })
    expect(updateDiscoverySettings).toHaveBeenCalledWith({ schedule: { refresh_enabled: false, refresh_interval_hours: 6 } })
    expect(setAutoRepair).toHaveBeenCalledTimes(1)
    expect(setAutoRepair).toHaveBeenCalledWith(true)
    expect(setPluginEnabled).not.toHaveBeenCalled()
  })

  it('writes nothing on Skip', async () => {
    const next = renderStep()
    fireEvent.click(await screen.findByRole('button', { name: /Skip/ }))
    expect(next).toHaveBeenCalled()
    expect(updateFeedSettings).not.toHaveBeenCalled()
    expect(setAutoRepair).not.toHaveBeenCalled()
  })
})
