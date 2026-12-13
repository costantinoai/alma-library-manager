import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { CalendarRange } from 'lucide-react'

import {
  getDiscoverySettings,
  updateDiscoverySettings,
  type DiscoveryMonitorDefaults,
} from '@/api/client'
import { ErrorState } from '@/components/ui/ErrorState'
import { Input } from '@/components/ui/input'
import { PageSection } from '@/components/ui/page-section'
import { Switch } from '@/components/ui/switch'
import { errorToast, useToast } from '@/hooks/useToast'
import { DISCOVERY_SETTING_BOUNDS } from '@/lib/discoverySettingBounds'
import { invalidateQueries } from '@/lib/queryHelpers'

const YEARS = DISCOVERY_SETTING_BOUNDS['monitor_defaults.recency_years']

/**
 * What the Feed shows: how far back its papers go, and whether preprints are
 * included. The preprint switch is the only one: it decides whether Feed
 * monitors and Discovery searches ask arXiv and bioRxiv. Hosted by Feed > Tune monitors, next to
 * the Feed it changes. Each change saves at
 * once and names only its own field, so it never resets a refresh limit the
 * Settings card holds.
 */
export function FeedWindowSettings() {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  const query = useQuery({
    queryKey: ['discovery-settings'],
    queryFn: getDiscoverySettings,
    staleTime: 30_000,
    retry: 1,
  })
  const saved = query.data?.monitor_defaults
  // The typed number of years while it is edited; null shows the saved one.
  const [years, setYears] = useState<string | null>(null)

  const mutation = useMutation({
    mutationFn: (patch: Partial<DiscoveryMonitorDefaults>) =>
      updateDiscoverySettings({ monitor_defaults: patch }),
    onSuccess: async (result) => {
      await invalidateQueries(queryClient, ['discovery-settings'])
      const window = result.monitor_defaults
      toast({
        title: 'Feed updated',
        description: `The next refresh keeps papers from the last ${window.recency_years} year(s)${
          window.include_preprints ? ', preprints included' : ', without preprints'
        }.`,
      })
    },
    onError: () => errorToast('Could not update the Feed window'),
  })

  const commitYears = () => {
    if (!saved || years === null) return
    const value = Number.parseInt(years, 10)
    setYears(null)
    // Out of range or not a number: the saved window stays.
    if (!Number.isFinite(value) || value < YEARS.min || value > YEARS.max) return
    if (value !== saved.recency_years) mutation.mutate({ recency_years: value })
  }

  return (
    <PageSection id="feed-window" title="What the Feed shows" icon={CalendarRange}>
      {query.isError && (
        <ErrorState
          message="The Feed window could not be loaded."
          actionLabel="Retry"
          onAction={() => {
            void query.refetch()
          }}
        />
      )}
      <div className="flex flex-wrap items-center gap-x-6 gap-y-3 text-sm text-alma-800">
        <label className="inline-flex items-center gap-2">
          Show papers from the last
          <Input
            aria-label="Years of papers the Feed shows"
            type="number"
            className="w-20"
            min={YEARS.min}
            max={YEARS.max}
            value={years ?? (saved ? String(saved.recency_years) : '')}
            disabled={!saved || mutation.isPending}
            onChange={(event) => setYears(event.target.value)}
            onBlur={commitYears}
            onKeyDown={(event) => {
              if (event.key === 'Enter') commitYears()
            }}
          />
          years
        </label>
        <label className="inline-flex items-center gap-2">
          <Switch
            checked={!!saved?.include_preprints}
            disabled={!saved || mutation.isPending}
            onCheckedChange={(include_preprints) => mutation.mutate({ include_preprints })}
            aria-label="Include preprints in the Feed and Discovery"
          />
          Include preprints (arXiv, bioRxiv) in the Feed and Discovery
        </label>
      </div>
    </PageSection>
  )
}
