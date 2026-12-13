import { fireEvent, render, screen, within } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'

import { importIdentifierText, waitForActionJob } from '@/api/client'

import { IdentifierImportTab } from './IdentifierImportTab'

// Owner, 2026-12-13: paste or upload identifiers, one per line; the server
// reads them, reports the lines it refused, and runs one job whose result
// says what happened to each identifier.
vi.mock('@/api/client', async (original) => ({
  ...(await original<typeof import('@/api/client')>()),
  importIdentifierText: vi.fn(),
  waitForActionJob: vi.fn(),
}))

beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(importIdentifierText).mockResolvedValue({
    status: 'queued',
    job_id: 'import_identifiers_1',
    total: 2,
    duplicates: 0,
    rejected: [{ line: 3, text: 'a title', reason: 'More than one word' }],
  })
  vi.mocked(waitForActionJob).mockResolvedValue({
    total: 2,
    counts: { imported: 1, already_in_library: 0, not_resolved: 1, failed: 0 },
    outcomes: [
      { line: 1, text: '10.1000/a', kind: 'doi', value: '10.1000/a', outcome: 'imported', paper_id: 'p1' },
      {
        line: 2, text: '10.1000/b', kind: 'doi', value: '10.1000/b', outcome: 'not_resolved',
        reason: 'Could not resolve the paper',
      },
    ],
    rejected: [],
    duplicates: 0,
    message: '',
  })
})

it('sends the pasted lines with the chosen options and shows each outcome', async () => {
  const onImportComplete = vi.fn()
  render(<IdentifierImportTab onImportComplete={onImportComplete} />)

  fireEvent.change(screen.getByLabelText('Identifiers, one per line'), {
    target: { value: '10.1000/a\n10.1000/b\na title' },
  })
  fireEvent.click(screen.getByRole('radio', { name: 'Love' }))
  fireEvent.click(screen.getByRole('radio', { name: 'Reading list' }))
  fireEvent.click(screen.getByRole('button', { name: /Import identifiers/ }))

  const result = await screen.findByTestId('identifier-import-result')
  expect(importIdentifierText).toHaveBeenCalledWith('10.1000/a\n10.1000/b\na title', {
    action: 'love',
    collection_name: undefined,
    reading_status: 'reading',
  })
  expect(waitForActionJob).toHaveBeenCalledWith('import_identifiers_1', expect.anything())
  expect(within(result).getByText('1 imported')).toBeInTheDocument()
  expect(within(result).getByText('1 not resolved')).toBeInTheDocument()
  expect(within(result).getByText(/Could not resolve the paper/)).toBeInTheDocument()
  // The refused line is reported, not dropped.
  expect(screen.getByText(/Line 3:/)).toBeInTheDocument()
  expect(onImportComplete).toHaveBeenCalledTimes(1)
})

it('refuses an empty paste without calling the server', async () => {
  render(<IdentifierImportTab />)

  fireEvent.click(screen.getByRole('button', { name: /Import identifiers/ }))

  expect(await screen.findByText('Please paste at least one identifier')).toBeInTheDocument()
  expect(importIdentifierText).not.toHaveBeenCalled()
})
