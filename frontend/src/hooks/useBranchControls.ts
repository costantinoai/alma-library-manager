import { useMutation, useQueryClient } from '@tanstack/react-query'

import { updateLens, type Lens } from '@/api/client'
import { errorToast } from '@/hooks/useToast'
import { invalidateQueries } from '@/lib/queryHelpers'

export type BranchState = 'normal' | 'pinned' | 'muted'

/** The lens's saved branch controls, with every field defaulted. */
export interface ResolvedBranchControls {
  resolution: number
  pinned: string[]
  muted: string[]
}

export const BRANCH_RESOLUTION_DEFAULT = 1.0

export function resolveBranchControls(lens: Lens | null | undefined): ResolvedBranchControls {
  const c = lens?.branch_controls ?? null
  return {
    resolution: c?.resolution ?? BRANCH_RESOLUTION_DEFAULT,
    pinned: c?.pinned ?? [],
    muted: c?.muted ?? [],
  }
}

/**
 * THE single writer for `lens.branch_controls`.
 *
 * The backend accepts the WHOLE control object on every write, so a partial
 * write would silently wipe whatever it left out. Routing every write through
 * `saveControls` means the merge over the saved controls happens once, here,
 * and no caller can forget a field.
 */
export function useBranchControls(lens: Lens | null | undefined) {
  const queryClient = useQueryClient()
  const controls = resolveBranchControls(lens)

  const saveControls = useMutation({
    mutationFn: (patch: Partial<ResolvedBranchControls>) => {
      if (!lens?.id) throw new Error('No lens')
      // Merge over the CURRENT saved controls, never over defaults: a pin must
      // not store the default Cluster detail as if someone had chosen it.
      return updateLens(lens.id, { branch_controls: { ...lens.branch_controls, ...patch } })
    },
    onSuccess: (updated) => {
      queryClient.setQueryData<Lens[]>(['lenses'], (prev) =>
        (prev ?? []).map((item) => (item.id === updated.id ? updated : item)),
      )
      void invalidateQueries(queryClient, ['lenses'], ['lens-branches', updated.id])
    },
    onError: () => errorToast('Branch controls failed', 'Could not save branch controls.'),
  })

  /** Which bucket a branch currently sits in. */
  const stateOf = (branchId: string): BranchState => {
    if (controls.muted.includes(branchId)) return 'muted'
    if (controls.pinned.includes(branchId)) return 'pinned'
    return 'normal'
  }

  /** Move a branch to exactly one bucket (or none) and persist immediately. */
  const setBranchState = (branchId: string, state: BranchState) => {
    const pinned = controls.pinned.filter((v) => v !== branchId)
    const muted = controls.muted.filter((v) => v !== branchId)
    if (state === 'pinned') pinned.push(branchId)
    if (state === 'muted') muted.push(branchId)
    saveControls.mutate({ pinned, muted })
  }

  return {
    controls,
    stateOf,
    setBranchState,
    saveControls,
    isPending: saveControls.isPending,
  }
}
