import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { expect, it, vi } from 'vitest'

import * as client from '@/api/client'

import { LightModeCard } from './LightModeCard'

// Codex review of ledger 113: the switch updated its own query but not the
// bootstrap payload `useLightMode` reads, so AI surfaces stayed shown (or hidden)
// until the next bootstrap poll, minutes later.
vi.mock('@/api/client', async (original) => ({
  ...(await original<typeof import('@/api/client')>()),
  getComputeProfile: vi.fn(async () => ({ profile: 'full', forced_by_env: false })),
  updateComputeProfile: vi.fn(async (profile: string) => ({ profile, forced_by_env: false })),
  setLightEmbedder: vi.fn(async () => ({})),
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

// Ledger 121: light mode's one local computation (the small embedder of the
// lite image) has a switch the owner can see and turn off.
function renderCard() {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <LightModeCard />
    </QueryClientProvider>,
  )
}

it('shows the embedder switch in light mode on a machine that has the embedder, and turns it off', async () => {
  vi.mocked(client.getComputeProfile).mockResolvedValueOnce({
    profile: 'light', stored: 'light', forced_by_env: true, light_embedder: true, light_embedder_on: true,
  })
  renderCard()

  const toggle = await screen.findByRole('switch', { name: 'Compute missing vectors on this machine' })
  expect(toggle).toBeChecked()
  expect(screen.getByText('Light mode (no heavy compute)')).toBeInTheDocument()
  fireEvent.click(toggle)

  await waitFor(() => expect(client.setLightEmbedder).toHaveBeenCalledWith(false))
})

it('shows no embedder switch on a machine without the embedder', async () => {
  vi.mocked(client.getComputeProfile).mockResolvedValueOnce({
    profile: 'light', stored: 'light', forced_by_env: true, light_embedder: false, light_embedder_on: false,
  })
  renderCard()

  await screen.findByText('Light mode (no AI, no heavy compute)')
  expect(screen.queryByRole('switch', { name: 'Compute missing vectors on this machine' })).toBeNull()
})
