/** The OpenAlex key is the one input a new user must not miss: its fold opens
 * by itself while the key or the contact address is missing, and the
 * Connections section's one button saves it (settings audit 2026-12-13, G1). */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { Settings } from '@/api/client'
import { OpenAlexSection } from './OpenAlexSection'

const get = vi.fn()

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  api: { get: (...args: unknown[]) => get(...args), put: vi.fn(), post: vi.fn() },
  getConnections: () => Promise.resolve([]),
}))

function renderWith(settings: Partial<Settings>) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const formData = { backend: 'openalex', network_access_enabled: true, ...settings } as Settings
  return render(
    <QueryClientProvider client={client}>
      <OpenAlexSection formData={formData} onFormDataChange={() => undefined} />
    </QueryClientProvider>,
  )
}

describe('OpenAlexSection', () => {
  beforeEach(() => {
    get.mockReset().mockResolvedValue({})
  })

  it('opens while the key is missing', () => {
    renderWith({ openalex_email: 'me@example.org', openalex_api_key: '' })
    expect(screen.getByPlaceholderText('openalex-...')).toBeInTheDocument()
  })

  it('stays closed once the key and the address are set', () => {
    renderWith({ openalex_email: 'me@example.org', openalex_api_key: '****abcd' })
    expect(screen.queryByPlaceholderText('openalex-...')).toBeNull()
  })

  it('has no save button of its own', () => {
    renderWith({ openalex_email: '', openalex_api_key: '' })
    expect(screen.queryByRole('button', { name: /save/i })).toBeNull()
  })
})
