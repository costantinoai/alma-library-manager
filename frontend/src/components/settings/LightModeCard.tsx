import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Feather } from 'lucide-react'

import { getComputeProfile, updateComputeProfile } from '@/api/client'
import { SettingsCard, ToggleRow } from '@/components/settings/primitives'
import { Switch } from '@/components/ui/switch'
import { errorToast, useToast } from '@/hooks/useToast'
import { invalidateQueries } from '@/lib/queryHelpers'

/**
 * Light mode (task 101): one switch for a quiet CPU on a small machine. No AI
 * and no heavy computation run, and background jobs run less often. The core
 * keeps working on metadata, words, authors, citations and stored vectors.
 * When the server's environment decides (the lite image), the switch is
 * locked and says so, instead of storing a choice that would do nothing.
 */
export function LightModeCard() {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  const profileQuery = useQuery({
    queryKey: ['compute-profile'],
    queryFn: getComputeProfile,
    staleTime: 60_000,
    retry: 1,
  })
  const mutation = useMutation({
    mutationFn: (light: boolean) => updateComputeProfile(light ? 'light' : 'full'),
    onSuccess: (next) => {
      queryClient.setQueryData(['compute-profile'], next)
      // `useLightMode` reads the bootstrap payload: refetch it now, or the AI
      // surfaces stay shown (or hidden) until its next poll, minutes later.
      void invalidateQueries(queryClient, ['bootstrap'], ['ai-status'], ['home-brief'])
      toast({
        title: next.profile === 'light' ? 'Light mode on' : 'Light mode off',
        description:
          next.profile === 'light'
            ? 'No AI or heavy computation; background jobs run less often.'
            : 'Full compute: AI and heavy computation run as configured.',
      })
    },
    onError: (error) => errorToast('Could not change light mode', error instanceof Error ? error.message : undefined),
  })

  const status = profileQuery.data
  const light = status?.profile === 'light'
  const locked = Boolean(status?.forced_by_env)
  return (
    <SettingsCard
      icon={Feather}
      title="Light mode"
      description="For a small machine such as a Raspberry Pi: keep the CPU quiet without losing the core."
    >
      <ToggleRow
        title="Light mode (no AI, no heavy compute)"
        description={
          locked
            ? `Set by the server (${light ? 'light' : 'full'}): this installation decides, not this switch.`
            : light
              ? 'On: no local AI, no clustering or vector search, background jobs less often. Feed, Library, search and Discovery keep working with metadata, words, authors, citations and stored vectors.'
              : 'Off: AI and heavy computation run as configured.'
        }
        control={
          <Switch
            checked={light}
            disabled={!status || locked || mutation.isPending}
            onCheckedChange={(checked) => mutation.mutate(checked)}
            aria-label="Light mode"
          />
        }
      />
    </SettingsCard>
  )
}
