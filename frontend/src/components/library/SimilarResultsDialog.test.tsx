import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import { SimilarResultsDialog } from './SimilarResultsDialog'

const DOWN = [
  { name: 'openalex_related', fetched: 0, skipped_as_existing: 0, error: 'no answer for 1 of 1 seed(s)' },
  { name: 'semantic_scholar_recommend', fetched: 0, skipped_as_existing: 0, error: null },
]

describe('SimilarResultsDialog', () => {
  it('names a source that did not answer instead of saying nothing was found', () => {
    render(
      <SimilarResultsDialog
        open
        onOpenChange={vi.fn()}
        data={{ results: [], cached: false, seed_count: 1, channels: DOWN }}
        isLoading={false}
        onRefresh={vi.fn()}
        onSave={vi.fn()}
      />,
    )

    expect(screen.getByText('openalex_related did not answer')).toBeTruthy()
    expect(screen.queryByText('semantic_scholar_recommend did not answer')).toBeNull()
    expect(screen.queryByText('No similar papers found.')).toBeNull()
  })
})
