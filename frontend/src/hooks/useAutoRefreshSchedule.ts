import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import {
  getDiscoverySettings,
  getFeedSettings,
  updateDiscoverySettings,
  updateFeedSettings,
  type DiscoverySettings,
  type FeedSettings,
} from '@/api/client'
import { errorToast, toast } from '@/hooks/useToast'
import { invalidateQueries } from '@/lib/queryHelpers'

/** Which background refresh: the Feed inbox or the Discovery lenses. */
export type AutoRefreshKind = 'feed' | 'discovery'

export interface AutoRefreshSchedule {
  enabled: boolean
  intervalHours: number
}

/** The interval a schedule switched on with no usable interval gets (the shipped default). */
export const AUTO_REFRESH_FALLBACK_HOURS = 6

const LABEL: Record<AutoRefreshKind, string> = { feed: 'Feed', discovery: 'Discovery' }

/**
 * THE reader and writer of one auto-refresh schedule.
 *
 * Each schedule has one home on its page (Feed header, Discovery header) and
 * onboarding asks about both once; all three go through this hook, so the
 * endpoint, the 6 h fallback and the toast exist once (`quiet` drops the
 * success toast for a caller that reports several saves itself). The Discovery write is
 * a partial update that names only `schedule`, so toggling it never resends
 * the ranking weights.
 */
export function useAutoRefreshSchedule(
  kind: AutoRefreshKind,
  { quiet = false }: { quiet?: boolean } = {},
) {
  const queryClient = useQueryClient()
  const queryKey = kind === 'feed' ? ['feed-settings'] : ['discovery-settings']

  const query = useQuery({
    queryKey,
    // The same cache entries the pages read: the Feed settings, or the whole
    // Discovery settings (the schedule is one section of them).
    queryFn: (): Promise<FeedSettings | DiscoverySettings> =>
      kind === 'feed' ? getFeedSettings() : getDiscoverySettings(),
    staleTime: 30_000,
    retry: 1,
  })

  const data = query.data
  const schedule: AutoRefreshSchedule | null = !data
    ? null
    : 'auto_refresh_enabled' in data
      ? { enabled: data.auto_refresh_enabled, intervalHours: data.refresh_interval_hours }
      : { enabled: data.schedule.refresh_enabled, intervalHours: data.schedule.refresh_interval_hours }

  const mutation = useMutation({
    mutationFn: async (next: AutoRefreshSchedule) => {
      // Switching on with no interval would register no job.
      const intervalHours =
        next.enabled && next.intervalHours <= 0 ? AUTO_REFRESH_FALLBACK_HOURS : next.intervalHours
      if (kind === 'feed') {
        const saved = await updateFeedSettings({
          auto_refresh_enabled: next.enabled,
          refresh_interval_hours: intervalHours,
        })
        return {
          enabled: saved.auto_refresh_enabled,
          intervalHours: saved.refresh_interval_hours,
          rescheduleError: saved.reschedule_error,
        }
      }
      const saved = await updateDiscoverySettings({
        schedule: { refresh_enabled: next.enabled, refresh_interval_hours: intervalHours },
      })
      return {
        enabled: saved.schedule.refresh_enabled,
        intervalHours: saved.schedule.refresh_interval_hours,
        rescheduleError: saved.reschedule_error,
      }
    },
    onSuccess: async (saved) => {
      await invalidateQueries(queryClient, queryKey, ['activity-operations'])
      if (saved.rescheduleError) {
        errorToast('Saved, but the schedule did not change', saved.rescheduleError)
        return
      }
      // Onboarding saves several choices at once and says so itself.
      if (quiet) return
      toast({
        title: saved.enabled ? `${LABEL[kind]} auto-refresh on` : `${LABEL[kind]} auto-refresh off`,
        description: saved.enabled
          ? `${LABEL[kind]} refreshes in the background every ${saved.intervalHours}h.`
          : `${LABEL[kind]} refreshes only when you ask.`,
      })
    },
    onError: () => errorToast(`Could not update ${LABEL[kind]} auto-refresh`),
  })

  return {
    schedule,
    isError: query.isError,
    save: mutation.mutate,
    saveAsync: mutation.mutateAsync,
    isPending: mutation.isPending,
  }
}
