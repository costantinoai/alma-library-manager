import { useMutation, useQueryClient } from '@tanstack/react-query'

import { getApiErrorMessage, updateReadingStatus } from '@/api/client'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { useOfferUndo } from '@/hooks/usePaperUndo'
import { errorToast, toast } from '@/hooks/useToast'
import { invalidatePaperLists } from '@/lib/queryHelpers'

const OFF_LIST = '__none__' // a Select item cannot have an empty value

/** The full reading state of a paper in ALMa; the card's Queue button only puts it on the list or takes it off. */
export function ReadingStatusSelect({ paperId, value }: { paperId: string; value?: string | null }) {
  const queryClient = useQueryClient()
  const { offerReadingUndo } = useOfferUndo()
  const change = useMutation({
    mutationFn: (next: string) =>
      updateReadingStatus(paperId, next === OFF_LIST ? null : (next as 'reading' | 'done' | 'excluded')),
    onSuccess: () => {
      void invalidatePaperLists(queryClient)
      toast({ title: 'Reading status updated', action: offerReadingUndo(paperId, value) })
    },
    onError: (error) => errorToast('Reading status update failed', getApiErrorMessage(error)),
  })
  return (
    <Select value={value || OFF_LIST} onValueChange={(next) => change.mutate(next)} disabled={change.isPending}>
      <SelectTrigger className="h-7 w-[130px] text-xs" aria-label="Reading status">
        <SelectValue />
      </SelectTrigger>
      <SelectContent>
        <SelectItem value={OFF_LIST}>Not on list</SelectItem>
        <SelectItem value="reading">Reading</SelectItem>
        <SelectItem value="done">Done</SelectItem>
        <SelectItem value="excluded">Excluded</SelectItem>
      </SelectContent>
    </Select>
  )
}
