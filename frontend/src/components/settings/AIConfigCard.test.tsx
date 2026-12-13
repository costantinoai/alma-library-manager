/** The AI card opens on its status, not on choices (settings audit 2026-12-13,
 * G5): provider, device and coverage are visible; the provider choice and the
 * read-only dependencies sit in a closed Advanced fold; no Model Tier. */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { AIConfigCard } from './AIConfigCard'

const get = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  api: { get: (...args: unknown[]) => get(...args), post: vi.fn(), delete: vi.fn() },
  getConnections: () => Promise.resolve([]),
}))

const STATUS = {
  providers: [
    {
      name: 'local',
      display_name: 'Local SPECTER2',
      dimension: 768,
      available: true,
      active: true,
      device: 'cuda',
      local_models: [{ key: 'specter2-base', display_name: 'SPECTER2 Base', dimension: 768 }],
    },
  ],
  embeddings: { total: 200, coverage_pct: 82.5, up_to_date: 165, missing: 35, stale: 0 },
  capability_tiers: { tier1_embeddings: { enabled: true, ready: true, available: true, active_provider: 'local' } },
  features: { summary: { ready: 1, total: 1 }, groups: [], items: [] },
  local_model: 'specter2-base',
  dependencies: { onnxruntime: { installed: true, version: '1.20.0' } },
  dependency_environment: { python_executable: '/repo/.venv/bin/python', python_version: '3.12.3' },
  dependency_setup_suggestions: [],
}

function renderCard() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <AIConfigCard />
    </QueryClientProvider>,
  )
}

describe('AIConfigCard', () => {
  beforeEach(() => {
    get.mockReset().mockResolvedValue(STATUS)
  })

  it('shows provider, device and coverage, and no choice, on first view', async () => {
    renderCard()
    await screen.findByText('GPU (CUDA)')
    expect(screen.getByText(/82\.5% of 200 papers have a vector/)).toBeInTheDocument()
    expect(screen.queryAllByRole('radio')).toHaveLength(0)
    expect(screen.queryByText('Model Tier')).toBeNull()
  })

  it('keeps the provider choice and the backend Python in the Advanced fold', async () => {
    renderCard()
    fireEvent.click(await screen.findByRole('button', { name: /^Advanced/ }))
    expect(screen.getAllByRole('radio').length).toBeGreaterThan(0)
    expect(screen.getByText(/\/repo\/\.venv\/bin\/python/)).toBeInTheDocument()
    expect(screen.queryByPlaceholderText(/backend's own Python/)).toBeNull()
  })
})
