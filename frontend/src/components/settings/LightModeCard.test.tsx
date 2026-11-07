import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { expect, it, vi } from 'vitest'

import { LightModeCard } from './LightModeCard'

// Codex review of ledger 113: the switch updated its own query but not the
// bootstrap payload `useLightMode` reads, so AI surfaces stayed shown (or hidden)
// until the next bootstrap poll, minutes later.
vi.mock('@/api/client', async (original) => ({
  ...(await original<typeof import('@/api/client')>()),
  getComputeProfile: vi.fn(async () => ({ profile: 'full', forced_by_env: false })),
  updateComputeProfile: vi.fn(async (profile: string) => ({ profile, forced_by_env: false })),
}))

it('turning light mode on refetches the bootstrap payload the AI surfaces read', async () => {
  const client = new QueryClient()
  const invalidate = vi.spyOn(client, 'invalidateQueries')
  render(
    <QueryClientProvider client={client}>
      <LightModeCard />
    </QueryClientProvider>,
  )

  const toggle = await screen.findByRole('switch')
  await waitFor(() => expect(toggle).not.toBeDisabled())
  fireEvent.click(toggle)

  await waitFor(() => expect(invalidate).toHaveBeenCalledWith({ queryKey: ['bootstrap'] }))
})
