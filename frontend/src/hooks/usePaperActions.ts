import { useEffect, useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'

import {
  addPaperToCollections,
  applyPaperAction,
  getApiErrorMessage,
  isStillRunning,
  onlineImportSave,
  updateReadingStatus,
  type OnlineSearchItem,
  type PaperActionSurface,
} from '@/api/client'
import type { PaperReaction } from '@/components/discovery/PaperActionBar'
import { readingListToast, useOfferUndo, usePaperUndo } from '@/hooks/usePaperUndo'
import { errorToast, stillRunningToast, toast } from '@/hooks/useToast'
import { invalidatePaperLists } from '@/lib/queryHelpers'
import { reactionFromRating } from '@/lib/reactions'

/** The paper a set of buttons acts on, and its state as the surface knows it. */
export interface PaperTarget {
  /** `papers.id`; empty for a paper ALMa does not hold yet, which the first action brings in. */
  paperId?: string | null
  title: string
  openalexId?: string | null
  doi?: string | null
  url?: string | null
  /** The whole search result: what a save falls back on when OpenAlex does not know the paper. */
  candidate?: OnlineSearchItem
  status?: string | null
  rating?: number | null
  readingStatus?: string | null
}

export interface PaperActionOptions {
  /** The page the user acts on, recorded with the action. */
  surface?: PaperActionSurface
  /** Every Save also files the paper in this collection, made if it is new (Find & add). */
  collectionName?: string
  onChanged?: () => void
}

interface PaperState {
  isSaved: boolean
  isQueued: boolean
  reaction: PaperReaction
}

type Verb = 'add' | 'like' | 'love' | 'dislike'

const DONE: Record<Verb, string> = {
  add: 'Saved to Library',
  like: 'Liked',
  love: 'Loved',
  dislike: 'Disliked',
}

/**
 * What every paper button does, for any paper on any page: THE owner.
 *
 * Save, Like, Love, Dislike, the reading list and collections, with their
 * toasts and Undo. Each page used to wire its own subset by hand, which is why
 * search had no reading list and the "similar papers" dialog only a heart.
 * Feed and Discovery keep their own wiring: an action there settles the page's
 * own row (D6).
 *
 * A paper ALMa holds goes through the one action route. A paper it does not
 * hold goes through the online save, which brings it in; the reading list alone
 * brings it in without a verdict and without saving it (D2).
 *
 * The state comes from the surface's own data. What an action changed is kept
 * here until that data changes, because some lists do not load again.
 */
export function usePaperActions(target: PaperTarget, options: PaperActionOptions = {}) {
  const queryClient = useQueryClient()
  const { offerUndo, offerReadingUndo } = useOfferUndo()
  const undo = usePaperUndo()

  const known: PaperState = {
    isSaved: target.status === 'library',
    isQueued: target.readingStatus === 'reading',
    reaction: reactionFromRating(target.rating),
  }
  const [changed, setChanged] = useState<Partial<PaperState>>({})
  const [broughtInId, setBroughtInId] = useState<string | null>(null)
  useEffect(() => {
    setChanged((previous) => (Object.keys(previous).length > 0 ? {} : previous))
  }, [known.isSaved, known.isQueued, known.reaction])
  const state: PaperState = { ...known, ...changed }
  const paperId = target.paperId || broughtInId

  /** Bring a paper in from its identifiers (a background job ALMa waits for). */
  const bringIn = (request: { action: Verb | 'track'; reading_status?: 'reading'; collectionIds?: string[] }) =>
    onlineImportSave({
      action: request.action,
      reading_status: request.reading_status,
      openalex_id: target.openalexId || undefined,
      doi: target.doi || undefined,
      link: target.url || undefined,
      title: target.title || undefined,
      candidate: target.candidate,
      collection_name: request.action === 'add' ? options.collectionName?.trim() || undefined : undefined,
      collection_ids: request.collectionIds,
    })

  /** After any change: what this card shows, and every list that holds the paper. */
  const settle = (next: Partial<PaperState>, id?: string | null) => {
    if (id) setBroughtInId(id)
    setChanged((previous) => ({ ...previous, ...next }))
    void invalidatePaperLists(queryClient)
    options.onChanged?.()
  }
  /** An Undo button that also gives this card its earlier state back. */
  const undoTo = (before: PaperState, offer: { label: string; onClick: () => void }) => ({
    label: offer.label,
    onClick: () => {
      offer.onClick()
      setChanged(before)
    },
  })

  const verdict = useMutation({
    mutationFn: async ({ action, collectionIds }: { action: Verb; collectionIds?: string[] }) => {
      if (paperId && state.isSaved && collectionIds) {
        await addPaperToCollections(paperId, collectionIds)
        return { paper_id: paperId, status: 'library' }
      }
      // A named collection is made by the online save alone.
      if (paperId && !(action === 'add' && options.collectionName?.trim())) {
        return applyPaperAction(paperId, action, { surface: options.surface, collectionIds })
      }
      return bringIn({ action, collectionIds })
    },
    onSuccess: (result, { action, collectionIds }) => {
      if (isStillRunning(result)) {
        // The job goes on: nothing is claimed here, its result lands in Activity.
        stillRunningToast('Save still running')
        return
      }
      const before = state
      settle(
        { isSaved: result.status === 'library', ...(action === 'add' ? {} : { reaction: action }) },
        result.paper_id,
      )
      if (collectionIds) return // the collection menu confirms its own save
      toast({
        title: DONE[action],
        description: target.title,
        action: result.paper_id ? undoTo(before, offerUndo(result.paper_id)) : undefined,
      })
    },
    onError: (error, { collectionIds }) => {
      if (!collectionIds) errorToast("Couldn't apply that", getApiErrorMessage(error))
    },
  })

  const reading = useMutation({
    mutationFn: async (queued: boolean) => {
      if (!paperId) return bringIn({ action: 'track', reading_status: 'reading' })
      await updateReadingStatus(paperId, queued ? 'reading' : null)
      return { paper_id: paperId }
    },
    onSuccess: (result, queued) => {
      if (isStillRunning(result)) {
        stillRunningToast('Still adding to the reading list')
        return
      }
      const before = state
      settle({ isQueued: queued }, result.paper_id)
      toast(
        readingListToast(
          queued,
          undoTo(before, offerReadingUndo(result.paper_id, queued ? (target.readingStatus ?? null) : 'reading')),
        ),
      )
    },
    onError: (error) => errorToast('Reading list update failed', getApiErrorMessage(error)),
  })

  const give = (action: Verb) => () => verdict.mutate({ action })
  return {
    ...state,
    actionDisabled: verdict.isPending || reading.isPending || undo.isPending,
    onAdd: give('add'),
    onLike: give('like'),
    onLove: give('love'),
    onDislike: give('dislike'),
    onQueue: () => reading.mutate(!state.isQueued),
    onAddToCollections: async (collectionIds: string[]) => {
      await verdict.mutateAsync({ action: 'add', collectionIds })
    },
    /** A second press on a lit button takes back that button's effect alone. */
    onUndo: (aspect: 'membership' | 'rating' | 'reading') => {
      if (aspect === 'reading') {
        reading.mutate(false)
        return
      }
      if (!paperId) return
      undo.mutate(
        { paperId, aspect },
        { onSuccess: () => settle(aspect === 'membership' ? { isSaved: false } : { reaction: null }) },
      )
    },
  }
}
