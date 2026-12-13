/** The Discovery weights card is truthful while editing, not only after save.
 *
 * The bug this file exists for (2026-09-06): the slider total was memoised on
 * `values.weights`, an object react-hook-form mutates in place, so the total
 * never re-computed and every row's live "share" was read over the PRE-edit
 * total. Typing 0.9 into Recency showed 82% (0.9 / 1.1) instead of 47%
 * (0.9 / 1.9) until the next save.
 */
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { DiscoveryWeightsCard } from './DiscoveryWeightsCard'

const get = vi.fn()
const put = vi.fn()

// PARTIAL mock: keep every other client export and drive only the two calls
// the card makes.
vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  api: {
    get: (...args: unknown[]) => get(...args),
    put: (...args: unknown[]) => put(...args),
    post: vi.fn(),
  },
}))

// A weight map (sum 0.75) and what the ranker makes of it.
const WEIGHTS = {
  source_relevance: 0.15,
  text_similarity: 0.2,
  journal_affinity: 0.05,
  recency_boost: 0.1,
  citation_quality: 0.05,
  feedback_adj: 0.1,
  preference_affinity: 0.1,
}
// The card keeps no default table, so the API answer is the whole settings
// shape, as GET /discovery/settings returns it.
const SETTINGS = {
  limits: { min_score: 0 },
  schedule: { refresh_enabled: false, refresh_interval_hours: 6 },
  sources: {
    europe_pmc: { enabled: true },
  },
  monitor_defaults: {
    author_per_refresh: 20,
    search_limit: 15,
    recency_years: 2,
    include_preprints: true,
  },
  embedding_model: 'allenai/specter2_base',
  recommendation_mode: 'balanced',
}
const SAVED = {
  ...SETTINGS,
  weights: WEIGHTS,
  effective_weights: {
    semantic: 0.232,
    lexical: 0.0347,
    retrieval: 0.2,
    recency: 0.1333,
    citation: 0.0667,
    feedback: 0.1333,
    preference: 0.1333,
    venue: 0.0667,
  },
  reference_score: 55.0,
}
// Recency raised to 0.9: the total becomes 1.55 and the reference drops.
const RAISED = {
  ...SETTINGS,
  weights: { ...WEIGHTS, recency_boost: 0.9 },
  effective_weights: { ...SAVED.effective_weights, recency: 0.5806, retrieval: 0.0968 },
  reference_score: 45.3,
}

function renderCard() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={client}>
      <DiscoveryWeightsCard />
    </QueryClientProvider>,
  )
}

/** Opens the Signal Weights section: an Advanced override, closed by default. */
function openWeights() {
  fireEvent.click(screen.getByRole('button', { name: /^Signal Weights \(Advanced\)/ }))
}

/** The slider row for one family: its title paragraph and its number input. */
function row(label: string) {
  const title = screen.getByText((_, el) => el?.tagName === 'P' && (el.textContent ?? '').startsWith(label))
  const box = title.parentElement!.parentElement!.parentElement!
  return { title, input: within(box).getByRole('spinbutton') }
}

describe('DiscoveryWeightsCard', () => {
  beforeEach(() => {
    get.mockReset().mockResolvedValue(SAVED)
    put.mockReset().mockResolvedValue(RAISED)
  })

  it('opens with every section closed: no control on first view', async () => {
    renderCard()
    await screen.findByText('Typical paper scores 55')
    expect(screen.queryAllByRole('spinbutton')).toHaveLength(0)
    expect(screen.queryAllByRole('checkbox')).toHaveLength(0)
    expect(screen.queryAllByRole('switch')).toHaveLength(0)
    expect(screen.queryAllByRole('radio')).toHaveLength(0)
    for (const name of [/^Sources \(Advanced\)/, /^Signal Weights \(Advanced\)/, /^Recommendation Mode \(Advanced\)/, /^Limits \(Advanced\)/]) {
      expect(screen.getByRole('button', { name })).toBeInTheDocument()
    }
  })

  it('reads the saved shares and the reference from the API', async () => {
    renderCard()
    await screen.findByText('Typical paper scores 55')
    openWeights()
    expect(row('Recency').title).toHaveTextContent(/^Recency\s*share 13%$/)
    expect(row('Retrieval').title).toHaveTextContent(/^Retrieval\s*share 20%$/)
  })

  it('recomputes every share live over the NEW total while editing', async () => {
    renderCard()
    await screen.findByText('Typical paper scores 55')
    openWeights()

    fireEvent.change(row('Recency').input, { target: { value: '0.9' } })

    await waitFor(() => expect(row('Recency').title).toHaveTextContent('share 58% · saved 13%'))
    // Not this row alone: the others shrink with the same total, and each
    // discloses what it still gets under the saved weights.
    expect(row('Retrieval').title).toHaveTextContent('share 10% · saved 20%')
    // The header reports SAVED weights until a save happens.
    expect(screen.getByText('Typical paper scores 55')).toBeInTheDocument()
  })

  it('after save the card re-reads what the ranker now uses', async () => {
    renderCard()
    await screen.findByText('Typical paper scores 55')
    openWeights()
    fireEvent.change(row('Recency').input, { target: { value: '0.9' } })
    await waitFor(() => expect(row('Recency').title).toHaveTextContent('saved 13%'))

    fireEvent.click(screen.getByRole('button', { name: 'Save Discovery Settings' }))

    await screen.findByText('Typical paper scores 45')
    expect(put).toHaveBeenCalledWith(
      '/discovery/settings',
      expect.objectContaining({ weights: expect.objectContaining({ recency_boost: 0.9 }) }),
    )
    // The schedule has its one home on the Discovery page: this card never writes it.
    expect(put.mock.calls[0][1]).not.toHaveProperty('schedule')
    // Saved share now equals the share, so the suffix goes away.
    expect(row('Recency').title).toHaveTextContent(/^Recency\s*share 58%$/)
  })
})
