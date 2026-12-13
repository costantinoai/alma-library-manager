import { useState } from 'react'

import { JargonHint } from '@/components/shared/JargonHint'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { useAutoRefreshSchedule, type AutoRefreshKind } from '@/hooks/useAutoRefreshSchedule'
import { DISCOVERY_SETTING_BOUNDS } from '@/lib/discoverySettingBounds'

const HINT: Record<AutoRefreshKind, string> = {
  feed: 'Checks your monitors in the background on this interval, so new papers arrive without a click. Off by default.',
  discovery:
    'Refreshes every lens in the background on this interval. It never blocks the page; new suggestions appear when it ends. Off by default.',
}

/**
 * The one auto-refresh control of a page header: a switch, and the interval
 * beside it while the switch is on. The Feed and Discovery pages each host one;
 * the schedule has no other control in the app (settings audit 2026-12-13, G3).
 */
export function AutoRefreshControl({ kind }: { kind: AutoRefreshKind }) {
  const { schedule, save, isPending } = useAutoRefreshSchedule(kind)
  // At least 1 h while the switch is on (0 is the backend's "off"); the ceiling
  // is the setting's own bound.
  const maxHours =
    DISCOVERY_SETTING_BOUNDS[
      kind === 'feed' ? 'schedule.feed_refresh_interval_hours' : 'schedule.refresh_interval_hours'
    ].max
  // The typed interval while it is edited; null shows the saved one.
  const [draft, setDraft] = useState<string | null>(null)

  const commitInterval = () => {
    if (!schedule || draft === null) return
    const hours = Number.parseInt(draft, 10)
    setDraft(null)
    // Out of range or not a number: the saved interval stays.
    if (!Number.isFinite(hours) || hours < 1 || hours > maxHours) return
    if (hours !== schedule.intervalHours) save({ enabled: schedule.enabled, intervalHours: hours })
  }

  const label = kind === 'feed' ? 'Feed auto-refresh' : 'Discovery auto-refresh'
  return (
    <div className="flex flex-wrap items-center gap-2 text-xs text-slate-500">
      <Switch
        checked={!!schedule?.enabled}
        disabled={!schedule || isPending}
        onCheckedChange={(enabled) => schedule && save({ enabled, intervalHours: schedule.intervalHours })}
        aria-label={`Toggle ${label}`}
      />
      {schedule?.enabled ? (
        <label className="inline-flex items-center gap-1.5">
          Auto-refresh every
          <Input
            aria-label={`${label} interval in hours`}
            type="number"
            className="h-7 w-16 px-2 text-xs"
            min={1}
            max={maxHours}
            value={draft ?? String(schedule.intervalHours)}
            disabled={isPending}
            onChange={(event) => setDraft(event.target.value)}
            onBlur={commitInterval}
            onKeyDown={(event) => {
              if (event.key === 'Enter') commitInterval()
            }}
          />
          h
        </label>
      ) : (
        <span>Auto-refresh off</span>
      )}
      <JargonHint title="Auto-refresh" description={HINT[kind]} />
    </div>
  )
}
