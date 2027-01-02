import type { ComponentProps } from 'react'

import { AddToCollectionMenu } from '@/components/discovery/AddToCollectionMenu'
import { PaperActionBar } from '@/components/discovery/PaperActionBar'
import { usePaperActions, type PaperActionOptions, type PaperTarget } from '@/hooks/usePaperActions'

interface PaperActionsProps
  extends Pick<ComponentProps<typeof PaperActionBar>, 'compact' | 'showLabels' | 'savedReadOnly'>,
    PaperActionOptions {
  target: PaperTarget
}

/** The full button row for a paper that is not shown as a card (a dialog, a tile). */
export function PaperActions({ target, surface, onChanged, ...bar }: PaperActionsProps) {
  const { actionDisabled, onAddToCollections, ...actions } = usePaperActions(target, { surface, onChanged })
  return (
    <PaperActionBar
      {...bar}
      {...actions}
      disabled={actionDisabled}
      collectionAction={
        <AddToCollectionMenu
          onConfirm={onAddToCollections}
          disabled={actionDisabled}
          compact={bar.compact}
          isSaved={actions.isSaved}
        />
      }
    />
  )
}
