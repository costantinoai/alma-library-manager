import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'

import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { addPaperToCollections, applyPaperAction, onlineImportSave, updateReadingStatus } from '@/api/client'
import { ActionablePaperCard } from './ActionablePaperCard'

/* Andrea 2027-01-02: "overall any place where papers are shown, should have all buttons
 * (including the add to reading list, which now is not there in e.g. search)". */

vi.mock('@/api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/client')>()),
  listCollections: vi.fn().mockResolvedValue([]),
  applyPaperAction: vi.fn(),
  addPaperToCollections: vi.fn(),
  onlineImportSave: vi.fn(),
  updateReadingStatus: vi.fn(),
}))

const QUEUE = 'Add to reading list — decide later'
const QUEUED = 'Remove from reading list'
const button = (name: string) => screen.getByRole('button', { name })

type CardProps = React.ComponentProps<typeof ActionablePaperCard>
function renderCard(props: CardProps) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const ui = (next: CardProps) => (
    <QueryClientProvider client={client}>
      <ActionablePaperCard {...next} />
    </QueryClientProvider>
  )
  const view = render(ui(props))
  return { ...view, show: (next: CardProps) => view.rerender(ui(next)) }
}

const HELD = { id: 'p1', title: 'A paper in ALMa', status: 'tracked', rating: 0 }
const FOUND = {
  paper: { id: 'W1', title: 'A paper found online' },
  target: { title: 'A paper found online', openalexId: 'W1', doi: '10.1/x' },
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(updateReadingStatus).mockResolvedValue(undefined as never)
  vi.mocked(applyPaperAction).mockImplementation(async (paperId, action) => ({
    paper_id: paperId,
    action,
    surface: 'papers',
    status: action === 'add' ? 'library' : 'tracked',
    rating: null,
    surface_result: null,
  }))
})

describe('ActionablePaperCard', () => {
  it('shows every paper button', () => {
    renderCard({ paper: HELD })
    for (const name of [QUEUE, 'Save to library', 'Save to Library and add to collections']) {
      expect(screen.getByTitle(name)).toBeInTheDocument()
    }
    for (const verb of [/^Like/, /^Love/, /^Negative signal/]) {
      expect(screen.getByRole('button', { name: verb })).toBeEnabled()
    }
  })

  it('queues a paper ALMa holds without giving it a verdict', async () => {
    renderCard({ paper: HELD })
    fireEvent.click(button(QUEUE))
    await waitFor(() => expect(button(QUEUED)).toBeInTheDocument())
    expect(updateReadingStatus).toHaveBeenCalledWith('p1', 'reading')
    expect(applyPaperAction).not.toHaveBeenCalled()
  })

  it('brings in a paper found online when it is queued, unsaved and unrated, and can take it off again', async () => {
    vi.mocked(onlineImportSave).mockResolvedValue({
      paper_id: 'new', action: 'track', rating: 0, status: 'tracked', match_source: 'openalex',
      added_from: 'online_search', title: 'A paper found online',
    })
    renderCard(FOUND)
    fireEvent.click(button(QUEUE))
    await waitFor(() => expect(button(QUEUED)).toBeInTheDocument())
    expect(onlineImportSave).toHaveBeenCalledWith(
      expect.objectContaining({ action: 'track', reading_status: 'reading', openalex_id: 'W1', doi: '10.1/x' }),
    )
    expect(button('Save to library')).toBeInTheDocument() // queued is not saved

    fireEvent.click(button(QUEUED))
    await waitFor(() => expect(button(QUEUE)).toBeInTheDocument())
    expect(updateReadingStatus).toHaveBeenCalledWith('new', null)
  })

  it('a later action on a paper it brought in uses the paper, not a second import', async () => {
    vi.mocked(onlineImportSave).mockResolvedValue({
      paper_id: 'new', action: 'like', rating: 4, status: 'tracked', match_source: 'openalex',
      added_from: 'online_search', title: 'A paper found online',
    })
    renderCard(FOUND)
    fireEvent.click(screen.getByRole('button', { name: /^Like/ }))
    await waitFor(() => expect(screen.getByRole('button', { name: /^Like/ })).toHaveAttribute('aria-pressed', 'true'))
    fireEvent.click(button('Save to library'))
    await waitFor(() => expect(button('Remove from library')).toBeInTheDocument())
    expect(onlineImportSave).toHaveBeenCalledTimes(1)
    expect(applyPaperAction).toHaveBeenCalledWith('new', 'add', expect.anything())
  })

  it('a failed action leaves the card as it was', async () => {
    vi.mocked(applyPaperAction).mockRejectedValue(new Error('database busy'))
    renderCard({ paper: HELD })
    fireEvent.click(button('Save to library'))
    await waitFor(() => expect(button('Save to library')).toBeEnabled())
    expect(screen.queryByRole('button', { name: 'Remove from library' })).toBeNull()
  })

  it("the surface's own data wins once it changes", async () => {
    const view = renderCard({ paper: HELD })
    fireEvent.click(button('Save to library'))
    await waitFor(() => expect(button('Remove from library')).toBeInTheDocument())
    view.show({ paper: { ...HELD, status: 'library' } }) // the list loaded again
    expect(button('Remove from library')).toBeInTheDocument()
    view.show({ paper: HELD }) // removed on another page, and the list loaded again
    expect(button('Save to library')).toBeInTheDocument()
  })

  it('files a saved paper without saving it again', async () => {
    const { usePaperActions } = await import('@/hooks/usePaperActions')
    let actions: ReturnType<typeof usePaperActions> | undefined
    function Probe() {
      actions = usePaperActions({ paperId: 'p1', title: 'Saved', status: 'library' })
      return null
    }
    render(
      <QueryClientProvider client={new QueryClient()}>
        <Probe />
      </QueryClientProvider>,
    )
    await actions!.onAddToCollections(['c1'])
    expect(addPaperToCollections).toHaveBeenCalledWith('p1', ['c1'])
    expect(applyPaperAction).not.toHaveBeenCalled()
  })
})

describe('no place lists papers without the reading list', () => {
  const files = (dir: string): string[] =>
    readdirSync(dir).flatMap((name) => {
      const path = join(dir, name)
      if (statSync(path).isDirectory()) return files(path)
      return /\.tsx$/.test(name) && !/\.test\./.test(name) ? [path] : []
    })

  it('every bare PaperCard and PaperActionBar wires Queue', () => {
    const missing: string[] = []
    for (const path of files(join(process.cwd(), 'src'))) {
      if (/shared\/(PaperCard|ActionablePaperCard|PaperActions)\.tsx$/.test(path)) continue // the owners
      const source = readFileSync(path, 'utf8')
      for (const match of source.matchAll(/^\s*<(PaperCard|PaperActionBar)$/gm)) {
        const block = source.slice(match.index, source.indexOf('\n' + match[0].match(/\s*/)![0].replace('\n', '') + '/>', match.index!))
        if (!block.includes('onQueue=')) missing.push(`${path}: <${match[1]}>`)
      }
    }
    expect(missing).toEqual([])
  })
})
