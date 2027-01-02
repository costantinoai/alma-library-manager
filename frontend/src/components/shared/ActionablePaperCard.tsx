import type { ComponentProps } from 'react'

import { PaperCard, type PaperCardPaper } from './PaperCard'
import { usePaperActions, type PaperActionOptions, type PaperTarget } from '@/hooks/usePaperActions'

type WiredProps = keyof ReturnType<typeof usePaperActions>

interface ActionablePaperCardProps
  extends Omit<ComponentProps<typeof PaperCard>, WiredProps>,
    PaperActionOptions {
  paper: PaperCardPaper & { reading_status?: string | null }
  /** Only for a paper that may not be in ALMa: its identifiers and state. Default: `paper`, by its id. */
  target?: PaperTarget
  /** Replaces what Save does (a staged import is confirmed, not saved again). */
  onAdd?: () => void
}

/**
 * A PaperCard with every paper button working: reading list, Save, collections,
 * Dislike, Like, Love (`usePaperActions`). Use this card wherever papers are
 * listed. Feed and Discovery decks, whose actions settle their own row, wire a
 * bare `PaperCard`.
 */
export function ActionablePaperCard({
  paper,
  target,
  surface,
  collectionName,
  onChanged,
  onAdd,
  ...card
}: ActionablePaperCardProps) {
  const actions = usePaperActions(
    target ?? {
      paperId: paper.id,
      title: paper.title,
      status: paper.status,
      rating: paper.rating,
      readingStatus: paper.reading_status,
    },
    { surface, collectionName, onChanged },
  )
  return <PaperCard paper={paper} {...card} {...actions} onAdd={onAdd ?? actions.onAdd} />
}
