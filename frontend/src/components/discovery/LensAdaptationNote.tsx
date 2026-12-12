import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Loader2, SlidersHorizontal } from 'lucide-react'

import { getApiErrorMessage, getLensAdaptation, resetLensAdaptation } from '@/api/client'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { useToast } from '@/hooks/useToast'

/**
 * Says when a lens ranks with weights its branches learned from your verdicts,
 * and offers the one way back: Reset to the configured weights.
 */
export function LensAdaptationNote({ lensId }: { lensId: string | null }) {
  const { toast } = useToast()
  const queryClient = useQueryClient()
  const adaptation = useQuery({
    queryKey: ['lens-adaptation', lensId],
    queryFn: () => getLensAdaptation(lensId as string),
    enabled: Boolean(lensId),
  })
  const reset = useMutation({
    mutationFn: () => resetLensAdaptation(lensId as string),
    onSuccess: () => {
      toast({
        title: 'Ranking weights reset',
        description: 'The next refresh ranks this lens with your configured weights.',
      })
      void queryClient.invalidateQueries({ queryKey: ['lens-adaptation', lensId] })
    },
    onError: (error) =>
      toast({ title: 'Reset failed', description: getApiErrorMessage(error) }),
  })

  const units = adaptation.data?.units ?? []
  if (!lensId || units.length === 0) return null
  const names = units.map((unit) => unit.label).join(', ')
  return (
    <Alert variant="info" layout="row">
      <SlidersHorizontal className="h-4 w-4 shrink-0" />
      <AlertDescription className="flex-1">
        Ranking adapted to your verdicts in {units.length === 1 ? '1 branch' : `${units.length} branches`} ({names}).
      </AlertDescription>
      <Button
        type="button"
        size="sm"
        variant="outline"
        className="shrink-0"
        onClick={() => reset.mutate()}
        disabled={reset.isPending}
      >
        {reset.isPending ? <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" /> : null}
        Reset
      </Button>
    </Alert>
  )
}
