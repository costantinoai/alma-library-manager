/**
 * RepairCard — the single, self-contained Health card: one maintenance
 * operation rendered as **its status AND its action together**. It merges
 * what used to be split across two tabs:
 *   - the data-health *status* (which gaps it repairs, their severity + counts,
 *     drilldown to the affected papers) — formerly `HealthDimensionCard`;
 *   - the *operation* itself (pending count, ETA, run / auto-repair / daily-cap
 *     / scope / dry-run controls, last run) — formerly `MaintenanceOperationCard`.
 *
 * The card unit is the OPERATION, not the dimension, because the mapping is
 * many-to-many (e.g. `corpus_metadata` repairs seven dimensions). The op's
 * dimensions render as clickable status rows; the controls render once in the
 * footer — so one backend config is never shown seven times.
 *
 * Surface: warm `alma-content-elev` — the lightest committed tone, so the card
 * sits clearly forefront of the parchment desk ("more forefront = lighter").
 * Inner status rows + the pending tile recess to the cooler `alma-chrome-elev`
 * (distinct on hue AND lightness). The only saturated element is the severity
 * badge — the triage signal — everything else is alma-grey, per the "saturated
 * tones inside an off-white card read as alarms" lesson.
 */
import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { AlertTriangle, Eye, History, Loader2, Play } from 'lucide-react'

import { DisclosurePanel } from '@/components/ui/disclosure-panel'
import { StatusBadge } from '@/components/ui/status-badge'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { MetricTile } from '@/components/shared/MetricTile'
import { AsyncButton, SettingsNumberField } from '@/components/settings/primitives'
import { EtaHint } from '@/components/shared/EtaHint'
import { JargonHint } from '@/components/shared/JargonHint'
import { runDisplayStatus } from '@/lib/activity'
import { formatRelativeShort, formatTimestamp } from '@/lib/utils'
import {
  estimateMaintenanceOperation,
  type HealthDimension,
  type MaintenanceConfigBody,
  type MaintenanceOperation,
  type MaintenanceRunRequest,
} from '@/api/client'
import {
  COST_LABEL,
  dimensionBadgeTone,
  opSeverity,
  runStatusTone,
  severityLabel,
  severityMetricTone,
  sortBySeverity,
} from './healthFormat'
import { DimensionStatusRow } from './DimensionStatusRow'
import { RepairConfirmDialog } from './RepairConfirmDialog'
import { Button } from '@/components/ui/button'
import { Alert } from '@/components/ui/alert'

interface RepairCardProps {
  op: MaintenanceOperation
  /** The health dimensions this op repairs (op.repairs ∩ snapshot.dimensions). */
  dims: HealthDimension[]
  onRun: (key: string, request: MaintenanceRunRequest) => void
  onConfig: (
    key: string,
    body: MaintenanceConfigBody,
  ) => void
  /** Lift the cooldown a manual stop put on this task. */
  onResume: (key: string) => void
  /** Open the affected-papers drilldown for one dimension. */
  onOpenDim: (dim: HealthDimension) => void
  running: boolean
  /** H-11: this op's auto-config write is in flight — show a "Saving…" hint so
   *  the post-save snap to server truth isn't surprising. */
  savingConfig?: boolean
}

/** Whether this repair runs on its own, and what decides it. */
function autoRepairLabel(op: MaintenanceOperation): string {
  if (op.auto_override !== null) return op.auto_override ? 'on for this repair' : 'off for this repair'
  if (!op.follows_auto_repair) return 'off until turned on here'
  return op.auto_enabled ? 'on' : 'off'
}

/** "followed_plus_library" → "Followed + library" for the scope dropdown. */
function prettyScope(value: string): string {
  const spaced = value.replace(/_plus_/g, ' + ').replace(/_/g, ' ')
  return spaced.charAt(0).toUpperCase() + spaced.slice(1)
}

export function RepairCard({
  op,
  dims,
  onRun,
  onConfig,
  onResume,
  onOpenDim,
  running,
  savingConfig,
}: RepairCardProps) {
  // A manual stop of a BACKGROUND run holds automation off this task for a
  // cooldown window. `auto_enabled` is untouched, so the switch alone would
  // claim "on" while nothing runs — say the pause out loud instead. The
  // backend already nulls an expired stamp, so this is purely a render.
  const pausedUntil = op.paused_by_user_until
  const [autoCap, setAutoCap] = useState(op.auto_daily_cap)
  useEffect(() => setAutoCap(op.auto_daily_cap), [op.auto_daily_cap])
  const [manualLimit, setManualLimit] = useState(op.manual_limit)
  useEffect(() => setManualLimit(op.manual_limit), [op.manual_limit])

  const scopeSpec = op.params_spec?.scope
  const hasDryRun = op.params_spec?.dry_run != null
  const defaultScope =
    typeof scopeSpec?.default === 'string' ? scopeSpec.default : scopeSpec?.options?.[0] ?? ''
  const [scope, setScope] = useState<string>(defaultScope)

  // Destructive ops route their Run through an explicit review dialog that
  // carries the backend confirmation token; safe ops run on the single click.
  const [confirmOpen, setConfirmOpen] = useState(false)

  // "Dirty" = the chosen scope/limit differs from what the polled op row reflects,
  // so re-query a live count + ETA instead of using the (cached) row values.
  const scopeDirty = !!scopeSpec && scope !== defaultScope
  const limitDirty = manualLimit !== op.manual_limit
  const dirty = scopeDirty || limitDirty
  const assessmentFailed = op.candidates_pending == null || !!op.assessment_error
  const prerequisiteUnknown = op.blocked_by.some((item) => item.pending == null)
  const estimateQuery = useQuery({
    queryKey: ['health', 'estimate', op.key, scope, manualLimit],
    queryFn: () =>
      estimateMaintenanceOperation(op.key, {
        scope: scopeSpec ? scope : undefined,
        max_items: manualLimit,
      }),
    enabled: dirty && !assessmentFailed && !prerequisiteUnknown,
    staleTime: 30_000,
  })
  const estimate = dirty && !assessmentFailed && !estimateQuery.isError ? estimateQuery.data : undefined
  const pending = assessmentFailed || (dirty && estimateQuery.isError) ? null : estimate ? estimate.candidates_pending : op.candidates_pending
  const eta = estimate ? estimate.eta : op.eta
  const quota = estimate ? estimate.quota : op.quota
  const quotaBlocked = quota?.sufficient === false
  const availabilityBlocked = op.availability_blocker != null
  const noEligibleWork = pending === 0 && op.unit !== 'operation'
  const runBlocked = availabilityBlocked || quotaBlocked || pending == null || prerequisiteUnknown || noEligibleWork || (dirty && estimateQuery.isFetching)

  const runRequest = (extra?: Partial<MaintenanceRunRequest>): MaintenanceRunRequest => ({
    max_items: manualLimit,
    scope: scopeSpec ? scope : undefined,
    ...extra,
  })

  // Rolled-up severity = worst across the op's dimensions (null = dimension-less
  // cleanup op, which shows no severity badge — just its pending count).
  const severity = assessmentFailed ? 'warning' : opSeverity(dims)
  const attentionDims = sortBySeverity(dims.filter((d) => d.severity !== 'ok'))
  const healthyCount = dims.length - attentionDims.length
  const last = op.last_run
  const lastStatus = last ? runDisplayStatus(last.status, last.batch) : null

  // A thin severity-tinted left spine turns a stack of cards into an instantly
  // scannable triage column — an index tab at the frame, not a saturated fill.
  const spine =
    severity === 'critical'
      ? 'border-l-2 border-l-critical-500'
      : severity === 'warning'
        ? 'border-l-2 border-l-warning-500'
        : severity === 'info'
          ? 'border-l-2 border-l-alma-folio'
          : ''

  return (
    <div
      className={`space-y-3 rounded-card border border-divider bg-surface-2 p-4 shadow-paper ${spine}`}
    >
      {/* Head: what it is · cost · rolled-up severity · pending · ETA */}
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="font-medium text-alma-800">{op.label}</h3>
            {op.recommended ? <StatusBadge tone="info" size="sm">Recommended next</StatusBadge> : null}
            {op.routine ? <StatusBadge tone="neutral" size="sm">Routine</StatusBadge> : null}
            {op.optional ? <StatusBadge tone="neutral" size="sm">Optional</StatusBadge> : null}
            {op.manual_gate ? <StatusBadge tone="warning" size="sm">Manual gate</StatusBadge> : null}
            <StatusBadge tone="neutral" size="sm" className="uppercase tracking-wide">
              {COST_LABEL[op.cost] ?? op.cost}
            </StatusBadge>
            {severity ? (
              <StatusBadge tone={dimensionBadgeTone(severity)} size="sm" className="capitalize">
                {severityLabel(severity)}
              </StatusBadge>
            ) : null}
          </div>
          <p className="mt-1 text-sm text-slate-500">{op.description}</p>
        </div>
        <div className="flex shrink-0 flex-col items-end gap-1">
          <MetricTile
            label="pending"
            value={pending ?? 'Unknown'}
            tone={severity ? severityMetricTone(severity) : 'neutral'}
            align="center"
            className="w-36"
            labelSuffix={
              <JargonHint
                title="Pending"
                description="How many items this task would address right now, for the selected scope."
              />
            }
          />
          {pending != null ? <EtaHint eta={eta} /> : null}
        </div>
      </div>

      {assessmentFailed ? (
        <div role="alert" className="text-sm text-warning-800">
          <p>{op.assessment_error?.message ?? 'Could not measure pending work.'}</p>
          {op.assessment_error ? <p>Cause: {op.assessment_error.cause}</p> : null}
          <p>{op.assessment_error?.recovery ?? 'Re-assess Health before running this repair.'}</p>
        </div>
      ) : dirty && estimateQuery.isError ? (
        <p role="alert" className="text-sm text-warning-800">{estimateQuery.error.message}</p>
      ) : null}

      {noEligibleWork ? <p className="text-xs text-slate-500">No eligible work for this repair in the selected scope.</p> : null}

      {op.blocked_by.length > 0 ? (
        <Alert variant="warning" layout="row" className="block px-3 py-2 text-xs">
          Prerequisites unresolved:{' '}
          {op.blocked_by.map((item) => `${item.label} (${item.pending ?? 'unknown'})${item.assessment_error ? `: ${item.assessment_error.message} Cause: ${item.assessment_error.cause}. ${item.assessment_error.recovery}` : ''}`).join(', ')}
          {prerequisiteUnknown
            ? ' — re-assess Health before running this repair.'
            : ' — you can run this now, but results may be incomplete until it finishes.'}
        </Alert>
      ) : null}

      {quotaBlocked ? (
        <Alert variant="negative" layout="row" className="items-start px-3 py-2 text-xs">
          <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden />
          <span>{quota?.reason ?? 'Provider quota cannot cover this run.'}</span>
        </Alert>
      ) : quota && pending != null ? (
        <p className="text-xs text-slate-500">
          Planned cost: {quota.required.toLocaleString()} {quota.provider === 'openalex' ? 'OpenAlex credits' : quota.unit}
          {quota.available != null ? ` · ${quota.available.toLocaleString()} available` : ' · available quota not measured yet'}
        </p>
      ) : null}

      {op.availability_blocker ? (
        <Alert variant="negative" layout="row" className="items-start px-3 py-2 text-xs">
          <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden />
          <span>
            {op.availability_blocker.message}{' '}
            <a className="font-medium underline underline-offset-2" href={op.availability_blocker.href}>
              {op.availability_blocker.action}
            </a>
            {' '}Owner: {op.availability_blocker.owner}.
          </span>
        </Alert>
      ) : null}

      {/* Status rows — the gaps this op repairs (click → affected papers). */}
      {attentionDims.length > 0 ? (
        <div className="space-y-1.5">
          {attentionDims.map((dim) => (
            <DimensionStatusRow key={dim.key} dim={dim} onOpen={() => onOpenDim(dim)} />
          ))}
          {healthyCount > 0 ? (
            <p className="pl-1 text-caption text-slate-400">+{healthyCount} healthy</p>
          ) : null}
        </div>
      ) : dims.length > 0 && !assessmentFailed ? (
        <p className="text-xs text-success-700">All {dims.length} repaired dimensions healthy.</p>
      ) : null}

      {/* Last run */}
      <div className="flex flex-wrap items-center gap-2 text-xs text-slate-500">
        <span className="inline-flex items-center gap-1.5 font-medium text-slate-600">
          <History className="h-3.5 w-3.5" aria-hidden />
          Last run
        </span>
        {last ? (
          <>
            <StatusBadge tone={runStatusTone(lastStatus)} size="sm" className="capitalize">
              {lastStatus}
            </StatusBadge>
            {lastStatus === 'partial' && last.batch ? (
              <span>
                {last.batch.failed} of {last.batch.attempted} {last.batch.noun} failed
                {last.batch.incomplete ? `, ${last.batch.incomplete} incomplete` : ''}
              </span>
            ) : null}
            <span>{formatRelativeShort(last.finished_at ?? last.updated_at)}</span>
            {last.duration_seconds != null ? <span>· {last.duration_seconds}s</span> : null}
            {last.trigger_source ? <span>· {last.trigger_source}</span> : null}
          </>
        ) : (
          <span>never run</span>
        )}
      </div>

      {/* Controls footer: auto-repair · scope/cap · preview · run */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-divider pt-3">
        <div className="flex items-center gap-2">
          {!op.destructive ? (
            <span className="inline-flex items-center gap-1 text-sm text-slate-700">
              Auto-repair
              <span className="text-xs text-slate-400">({pausedUntil ? 'paused' : autoRepairLabel(op)})</span>
            </span>
          ) : (
            <span className="text-xs font-medium text-warning-700">Never runs automatically</span>
          )}
          {pausedUntil ? (
            <span className="inline-flex items-center gap-1 text-xs text-warning-700">
              Paused by you until {formatTimestamp(pausedUntil)}
              <Button variant="link-ink" size="inline"
                className=""
                onClick={() => onResume(op.key)}
              >
                Resume
              </Button>
            </span>
          ) : null}
          {/* H-11: config write in flight — the controls will snap to server
              truth on success, so name the save rather than let it look like a bug. */}
          {savingConfig ? (
            <span className="inline-flex items-center gap-1 text-xs text-slate-400" aria-live="polite">
              <Loader2 className="h-3 w-3 animate-spin" aria-hidden /> Saving…
            </span>
          ) : null}
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {scopeSpec ? (
            <label className="flex items-center gap-1.5 text-xs text-slate-600">
              Scope
              <Select value={scope} onValueChange={setScope}>
                <SelectTrigger className="h-8 min-w-[9rem] text-xs">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {(scopeSpec.options ?? []).map((opt) => (
                    <SelectItem key={opt} value={opt} className="text-xs">
                      {prettyScope(opt)}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </label>
          ) : null}

          {hasDryRun ? (
            <AsyncButton
              size="sm"
              variant="ghost"
              icon={<Eye className="h-4 w-4" />}
              pending={running}
              disabled={runBlocked}
              className="text-alma-700 hover:bg-control-quiet"
              onClick={() => onRun(op.key, runRequest({ dry_run: true }))}
            >
              Preview
            </AsyncButton>
          ) : null}
          <AsyncButton
            size="sm"
            variant="outline"
            icon={<Play className="h-4 w-4" />}
            pending={running}
            disabled={runBlocked}
            className="border-control-edge text-alma-700 hover:bg-control-quiet"
            onClick={() =>
              op.destructive
                ? setConfirmOpen(true)
                : onRun(op.key, runRequest(hasDryRun ? { dry_run: false } : undefined))
            }
          >
            {op.destructive ? 'Review & run…' : 'Run now'}
          </AsyncButton>
        </div>
      </div>

      {/* What a power user tunes sits behind one fold: this repair's own
          auto-repair choice over "Keep my data repaired", the remembered Run
          limit (sent with Run now) and the unattended daily cap. */}
      <DisclosurePanel
        title="Advanced"
        description="Whether this repair runs on its own, how many units one Run now processes, and how many unattended repair may process a day."
        meta={
          <span className="text-xs tabular-nums text-slate-500">
            Run limit {manualLimit}
            {!op.destructive ? ` · daily cap ${autoCap}` : ''}
          </span>
        }
        contentClassName="flex flex-wrap items-end gap-3 p-3"
      >
            {!op.destructive ? (
              <label className="flex flex-col gap-1 text-xs text-slate-600">
                <span className="inline-flex items-center gap-1">
                  Auto-repair
                  <JargonHint
                    title="Auto-repair"
                    description="Keep my data repaired, at the top of the page, decides for every repair. Turn this one on or off here when it fails or is not needed; that choice beats the switch."
                  />
                </span>
                <Select
                  value={op.auto_override === null ? 'follow' : op.auto_override ? 'on' : 'off'}
                  disabled={availabilityBlocked}
                  onValueChange={(value) =>
                    onConfig(op.key, { auto_override: value === 'follow' ? null : value === 'on' })
                  }
                >
                  <SelectTrigger className="h-8 min-w-[12rem] text-xs" aria-label="Auto-repair for this repair">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="follow" className="text-xs">
                      {op.follows_auto_repair ? 'Follow Keep my data repaired' : 'Off unless turned on here'}
                    </SelectItem>
                    <SelectItem value="on" className="text-xs">On for this repair</SelectItem>
                    <SelectItem value="off" className="text-xs">Off for this repair</SelectItem>
                  </SelectContent>
                </Select>
              </label>
            ) : null}
            <SettingsNumberField
              label={<span className="inline-flex items-center gap-1">Run limit<JargonHint title="Run limit" description={`Maximum ${op.unit.replace(/_/g, ' ')} units for this manual run. This exact visible value is sent atomically with Run.`} /></span>}
              value={manualLimit}
              min={1}
              max={op.max_manual_limit}
              onChange={setManualLimit}
              onBlur={() => {
                if (manualLimit !== op.manual_limit) onConfig(op.key, { remembered_manual_limit: manualLimit })
              }}
              className="min-w-0"
            />

            {!op.destructive ? (
              <SettingsNumberField
                label={<span className="inline-flex items-center gap-1">Auto daily cap<JargonHint title="Auto daily cap" description="Maximum units unattended repair may process per UTC day. It does not change the manual Run limit." /></span>}
                value={autoCap}
                min={1}
                max={op.max_auto_daily_cap}
                onChange={setAutoCap}
                onBlur={() => {
                  if (autoCap !== op.auto_daily_cap) onConfig(op.key, { auto_daily_cap: autoCap })
                }}
                className="min-w-0"
              />
            ) : null}
      </DisclosurePanel>

      {op.destructive ? (
        <RepairConfirmDialog
          op={op}
          open={confirmOpen}
          onOpenChange={setConfirmOpen}
          request={runRequest()}
          running={running}
          onConfirm={(req) => {
            setConfirmOpen(false)
            onRun(op.key, req)
          }}
        />
      ) : null}
    </div>
  )
}
