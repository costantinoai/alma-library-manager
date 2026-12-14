/**
 * HealthPage — the single front door for "is my data healthy, and what do I do
 * about it?"
 *
 * A PERSISTENT band (vitals ribbon + system-status chips + API budget) answers
 * "is everything OK?" without making you pick a tab. Two tabs below carry the
 * WORK, most actionable first (task 47 Phase 5):
 *   - Repairs   — recommended next + op cards (worst-first) + observed gaps
 *                 with no automatic fix. What you can DO.
 *   - Activity  — what already ran: failed background ops with step logs,
 *                 quality scorecards, latest Feed/Discovery refreshes.
 *                 Deep-link target `#/health?tab=activity&focus=failed`.
 *
 * Status and the operation that repairs it still live in the SAME card (a
 * `RepairCard`) — the tabs separate kinds of work, never a status from its fix.
 *
 * The card unit is the maintenance OPERATION (not the dimension) because the
 * mapping is many-to-many — `corpus_metadata` alone repairs seven dimensions.
 * Each op lists the gaps it heals as status rows (drilldown to the papers) and
 * carries its run / auto-repair / cap / scope / batch controls once. Every
 * number reads the canonical endpoints (/insights/health + /health/operations).
 */
import { useEffect, useRef, useState } from 'react'
import { AlertTriangle, RefreshCw, Stethoscope } from 'lucide-react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import {
  getHealthOperations,
  getHealthSnapshot,
  getJobStatus,
  refreshHealthSnapshots,
  runMaintenanceOperation,
  resumeMaintenanceTask,
  setNetworkPolicy,
  setAutoRepair,
  setMaintenanceConfig,
  type HealthDimension,
  type MaintenanceConfigBody,
  type MaintenanceOperation,
  type MaintenanceRunRequest,
} from '@/api/client'
import { MetaLine, PageIntro } from '@/components/ui/page-intro'
import { Button } from '@/components/ui/button'
import { JargonHint } from '@/components/shared/JargonHint'
import { HealthVitals } from '@/components/health/HealthVitals'
import { RepairGroup } from '@/components/health/RepairGroup'
import { DiagnosticsSection } from '@/components/health/DiagnosticsSection'
import { ErrorState } from '@/components/ui/ErrorState'
import { SystemStatusCards } from '@/components/health/SystemStatusCards'
import { ApiBudgetCard } from '@/components/health/ApiBudgetCard'
import { SectionLabel } from '@/components/health/SectionLabel'
import { ActivitySection } from '@/components/health/ActivitySection'
import { useDiagnosticsSections } from '@/components/insights/useDiagnosticsSections'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { buildHashRoute, useHashRoute } from '@/lib/hashRoute'
import { HealthDimensionDrilldown } from '@/components/health/HealthDimensionDrilldown'
import { invalidateQueries } from '@/lib/queryHelpers'
import { describeMaintenanceLaunch } from '@/lib/maintenance'
import { freshnessNote } from '@/components/health/healthFormat'
import { formatRelativeShort } from '@/lib/utils'
import { useToast, errorToast } from '@/hooks/useToast'
import { Alert } from '@/components/ui/alert'
import { SubPanel } from '@/components/ui/sub-panel'
import { ToggleRow } from '@/components/settings/primitives'

const SNAPSHOT_KEY = ['health', 'snapshot']
const OPERATIONS_KEY = ['health', 'operations']

export function HealthPage() {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  const [openDim, setOpenDim] = useState<HealthDimension | null>(null)
  // Operational telemetry for the Activity tab. Same query keys the
  // System-status band already uses, so React Query serves both from one fetch.
  const diagnosticsSections = useDiagnosticsSections()
  // Tabbed detail under a persistent vitals ribbon. `?tab=` is the deep-link
  // contract: Health popups link `#/health?tab=activity&focus=failed`.
  const route = useHashRoute()
  const activeTab = route.params.get('tab')?.trim() || 'repairs'
  // "Run recommended sequence" state (H-4). The sequence is driven by the DURABLE
  // terminal state of the launched background job — never by a blind poll of
  // `recommended_next`. `watchedJob` is the step we fired and are waiting on; we
  // advance only after it COMPLETES, stop on failed/cancelled, and stop (instead
  // of looping forever) if the same op is still recommended after it finished.
  const [sequenceActive, setSequenceActive] = useState(false)
  // `pendingBefore` (42.5) is the op's pending count at launch — the sequence
  // loops the SAME op while its pending strictly decreases, and stops truthfully
  // when it doesn't. A ref mirrors `sequenceActive` so a mid-poll "Stop" is
  // honoured even inside the async post-repair freshness wait (42.4).
  const [watchedJob, setWatchedJob] = useState<{ jobId: string; opKey: string; pendingBefore: number } | null>(null)
  const sequenceActiveRef = useRef(false)
  useEffect(() => {
    sequenceActiveRef.current = sequenceActive
  }, [sequenceActive])

  const snapshotQuery = useQuery({
    queryKey: SNAPSHOT_KEY,
    queryFn: getHealthSnapshot,
    staleTime: 30_000,
    refetchInterval: query => query.state.data && !query.state.data.generated_at ? 1500 : false,
    retry: 1,
  })
  const operationsQuery = useQuery({
    queryKey: OPERATIONS_KEY,
    queryFn: getHealthOperations,
    staleTime: 30_000,
    refetchInterval: query => query.state.data && !query.state.data.generated_at ? 1500 : false,
    retry: 1,
  })
  const networkPolicyMutation = useMutation({
    mutationFn: setNetworkPolicy,
    onSuccess: async (policy) => {
      queryClient.setQueryData(['network-policy'], policy)
      await invalidateQueries(
        queryClient,
        ['network-policy'],
        ['settings'],
        OPERATIONS_KEY,
      )
      toast({
        title: policy.enabled
          ? 'External network access enabled'
          : 'External network access disabled',
        description: policy.enabled
          ? 'Network repair operations and integrations may connect again.'
          : 'Outbound API and integration calls are now blocked.',
      })
    },
    onError: (err) => errorToast('Could not update network access', String(err)),
  })

  // Poll the launched step's Activity status until it reaches a terminal state.
  // refetch stops the moment it's terminal, so this isn't a perpetual loop.
  const jobStatusQuery = useQuery({
    queryKey: ['activity', watchedJob?.jobId],
    queryFn: () => getJobStatus(watchedJob!.jobId),
    enabled: !!watchedJob,
    refetchInterval: (query) => {
      const st = query.state.data?.status
      return st && ['completed', 'failed', 'cancelled'].includes(st) ? false : 1500
    },
  })

  // Stop the auto-advance sequence and clear the watched job. NOTE: this never
  // cancels an already-running background job — it only stops launching the NEXT
  // step (H-4: "Stop auto-advance" ≠ cancel). The control is labelled to match.
  const stopSequence = (message?: string, tone: 'info' | 'error' = 'info') => {
    setSequenceActive(false)
    sequenceActiveRef.current = false
    setWatchedJob(null)
    if (message) {
      if (tone === 'error') errorToast('Recommended sequence stopped', message)
      else toast({ title: 'Recommended sequence', description: message })
    }
  }

  const runMutation = useMutation({
    // The atomic Run spec travels with the click (RepairCard builds it from its
    // visible controls). A bare `{ key }` — e.g. a drilldown "fix all" — sends no
    // max_items, so the backend applies the task's remembered manual limit.
    // `sequence` marks a step fired by the auto-advance runner (H-4): on success
    // we WATCH the job to terminal state instead of toasting and forgetting it.
    mutationFn: ({ key, request }: { key: string; request?: MaintenanceRunRequest; sequence?: boolean }) =>
      runMaintenanceOperation(key, request ?? {}),
    onSuccess: async (result, variables) => {
      await invalidateQueries(queryClient, OPERATIONS_KEY, SNAPSHOT_KEY)
      const launched = result.status !== 'noop' && !!result.job_id
      // Provider daily-cap block: the op didn't run because the external API's
      // daily quota is exhausted. Surface the backend's clear message instead of
      // the generic "nothing to run".
      const capSkipped = result.status === 'skipped_daily_cap'
      const networkBlocked = result.status === 'blocked_external'
      const dependencyMissing = result.status === 'blocked_unavailable'
      if (variables.sequence) {
        // Enqueue succeeded, but a background FAILURE is not this mutation's
        // onError — so we can't trust "started" as "will finish". If nothing was
        // eligible, the step can't make progress → stop truthfully. Otherwise
        // hand off to the job watcher, which advances only on COMPLETED.
        if (!launched) {
          stopSequence(
            (capSkipped || networkBlocked || dependencyMissing) && result.message
              ? result.message
              : 'The recommended step had nothing eligible to run — auto-advance stopped.',
          )
        } else {
          const before = (operationsQuery.data?.operations ?? []).find((o) => o.key === result.key)
          setWatchedJob({
            jobId: result.job_id as string,
            opKey: result.key,
            pendingBefore: Number(before?.candidates_pending ?? Number.POSITIVE_INFINITY),
          })
        }
        return
      }
      toast(describeMaintenanceLaunch(result, 'Maintenance'))
    },
    onError: (err, variables) => {
      // A failed enqueue stops the sequence (don't loop on a broken step).
      if (variables?.sequence) stopSequence(String(err), 'error')
      else errorToast('Could not start maintenance', String(err))
    },
  })

  const configMutation = useMutation({
    mutationFn: ({
      key,
      body,
    }: {
      key: string
      body: MaintenanceConfigBody
    }) => setMaintenanceConfig(key, body),
    onSuccess: async () => {
      await invalidateQueries(queryClient, OPERATIONS_KEY)
    },
    onError: (err) => errorToast('Could not update setting', String(err)),
  })

  // Re-arm a task a manual stop put on cooldown. Separate from configMutation:
  // the pause is not one of the four persisted config controls, it's a
  // temporary hold that Resume lifts.
  const resumeMutation = useMutation({
    mutationFn: (key: string) => resumeMaintenanceTask(key),
    onSuccess: async () => {
      await invalidateQueries(queryClient, OPERATIONS_KEY)
    },
    onError: (err) => errorToast('Could not resume automation', String(err)),
  })

  // "Keep my data repaired": the master switch every repair without an
  // override follows.
  const autoRepairMutation = useMutation({
    mutationFn: (enabled: boolean) => setAutoRepair(enabled),
    onSuccess: async () => {
      await invalidateQueries(queryClient, OPERATIONS_KEY)
    },
    onError: (err) => errorToast('Could not change Keep my data repaired', String(err)),
  })

  // Explicit reassessment is Activity-backed: the POST only enqueues, then the
  // UI waits for the durable terminal result before reading the new snapshots.
  const refreshMutation = useMutation({
    mutationFn: async () => {
      const queued = await refreshHealthSnapshots()
      if (!queued.job_id) throw new Error('Health refresh did not return a job id')
      for (;;) {
        const status = await getJobStatus(queued.job_id)
        if (status.status === 'completed') return status
        if (status.status === 'failed' || status.status === 'cancelled') {
          throw new Error(status.error || status.message || `Health refresh ${status.status}`)
        }
        await new Promise((resolve) => setTimeout(resolve, 500))
      }
    },
    onSuccess: async () => {
      await invalidateQueries(queryClient, SNAPSHOT_KEY, OPERATIONS_KEY, ['insights-diag'])
    },
    onError: (err) => errorToast('Could not refresh Health', String(err)),
  })
  const runningKey = runMutation.isPending ? (runMutation.variables?.key ?? null) : null
  // H-11: the op whose auto-config write is in flight (shows a "Saving…" hint so
  // the post-save snap to server truth doesn't look like a glitch).
  const configSavingKey = configMutation.isPending ? (configMutation.variables?.key ?? null) : null

  const snapshot = snapshotQuery.data
  const operations = operationsQuery.data?.operations ?? []

  // Resolve the dimensions one op repairs (op.repairs ∩ snapshot.dimensions).
  const dimByKey = new Map(
    (snapshot?.dimensions ?? []).map((d): [string, HealthDimension] => [d.key, d]),
  )
  const dimsOf = (op: MaintenanceOperation): HealthDimension[] =>
    op.repairs.map((k) => dimByKey.get(k)).filter((d): d is HealthDimension => !!d)

  // Dimensions with no repair op at all → the "Observed" diagnostics section.
  const repairedKeys = new Set(operations.flatMap((op) => op.repairs))
  const orphanDims = (snapshot?.dimensions ?? []).filter((d) => !repairedKeys.has(d.key))

  // Grouping + order come ONLY from the backend plan (Checkpoint G): render each
  // stage in registry order with its label, populated by its operation_keys. No
  // hard-coded task-key arrays — a registry addition appears in its stage
  // automatically. Empty stages (nothing pending/applicable) are dropped.
  const opByKey = new Map(operations.map((op): [string, MaintenanceOperation] => [op.key, op]))
  const stageGroups = (operationsQuery.data?.stages ?? [])
    .map((stage) => ({
      key: stage.key,
      label: stage.label,
      ops: stage.operation_keys
        .map((k) => opByKey.get(k))
        .filter((o): o is MaintenanceOperation => !!o),
    }))
    .filter((group) => group.ops.length > 0)
  const recommended = operationsQuery.data?.recommended_next ?? null

  // H-4: advance the sequence off the watched job's DURABLE terminal state.
  //   - failed / cancelled → stop and surface it (a background failure never
  //     reached the mutation's onError, so this is the only place it's caught);
  //   - completed → re-plan, then either fire the NEXT op (progress) or stop if
  //     the SAME op is still recommended (a bounded batch reduced but didn't
  //     clear the backlog, or only a manual gate remains) — never an infinite loop.
  useEffect(() => {
    if (!watchedJob) return
    const status = jobStatusQuery.data?.status
    if (status === 'failed' || status === 'cancelled') {
      stopSequence(`Step "${watchedJob.opKey}" ${status} — see Activity. Auto-advance stopped.`, 'error')
      return
    }
    if (status !== 'completed') return

    const completedKey = watchedJob.opKey
    const pendingBefore = watchedJob.pendingBefore
    setWatchedJob(null) // consume this completion exactly once
    if (!sequenceActive) return // user stopped while it ran — leave the job's results in place
    void advanceSequence(completedKey, pendingBefore)
    // eslint-disable-next-line react-hooks/exhaustive-deps -- driven by the job status + identity
  }, [jobStatusQuery.data?.status, watchedJob])

  // Advance the recommended sequence off FRESH counts (42.4 + 42.5). A repair
  // job's terminal state fires this; the materialized health view rebuilds
  // asynchronously (SWR), so evaluating immediately reads yesterday's counts and
  // stops a working repair. We (1) refetch until the snapshot is no longer
  // stale/rebuilding — bounded so a stuck rebuild can't hang the sequence — then
  // (2) LOOP the same op while its pending strictly decreased and is > 0, else
  // advance to the next recommended op, else stop truthfully.
  const advanceSequence = async (completedKey: string, pendingBefore: number) => {
    let opsData = operationsQuery.data
    let fresh = false
    for (let i = 0; i < 10; i++) {
      if (!sequenceActiveRef.current) return // user stopped during the wait
      const [snap, ops] = await Promise.all([snapshotQuery.refetch(), operationsQuery.refetch()])
      opsData = ops.data
      const s = snap.data
      if (s && s.stale !== true && s.rebuilding !== true) {
        fresh = true
        break
      }
      await new Promise((r) => setTimeout(r, 3000))
    }
    if (!sequenceActiveRef.current) return
    if (!fresh) {
      toast({ title: 'Health', description: 'Diagnostics are still refreshing — counts may lag briefly.' })
    }
    const opNow = (opsData?.operations ?? []).find((o) => o.key === completedKey)
    const pendingNow = opNow?.candidates_pending
    if (pendingNow == null || opNow?.assessment_error) {
      stopSequence(opNow?.assessment_error?.message ?? 'Pending work could not be measured — auto-advance stopped. Re-assess Health before continuing.')
      return
    }
    // 42.5: keep running the same op while it is genuinely draining the backlog.
    if (pendingNow > 0 && pendingNow < pendingBefore) {
      runMutation.mutate({ key: completedKey, sequence: true })
      return
    }
    const next = opsData?.recommended_next ?? null
    if (!next) {
      const unknown = opsData?.operations.filter((op) => op.candidates_pending == null) ?? []
      stopSequence(unknown.length
        ? `Sequence stopped: could not assess ${unknown.map((op) => op.label).join(', ')}. Re-assess Health before continuing.`
        : 'Recommended sequence finished — no further safe steps (any manual-review gates remain for you).')
    } else if (next.key === completedKey) {
      // Same op still recommended but pending did NOT drop → truthful no-progress stop.
      stopSequence(
        `"${next.label}" made no progress this run (${pendingNow.toLocaleString()} still pending) — ` +
          'it may be throttled or blocked; retry later or review. Auto-advance stopped.',
      )
    } else {
      runMutation.mutate({ key: next.key, sequence: true })
    }
  }

  const onRun = (key: string, request: MaintenanceRunRequest) =>
    runMutation.mutate({ key, request })
  const onConfig = (
    key: string,
    body: MaintenanceConfigBody,
  ) => configMutation.mutate({ key, body })
  const onResume = (key: string) => resumeMutation.mutate(key)

  const groupProps = {
    dimsOf,
    onRun,
    onConfig,
    onResume,
    onOpenDim: setOpenDim,
    runningKey,
    configSavingKey,
  }

  return (
    <div className="space-y-6">
      <PageIntro
        icon={Stethoscope}
        lede="What's incomplete, and the button that fixes it."
        detail="ALMa watches your corpus for gaps it can repair — missing abstracts, unresolved identities, embedding coverage — and tells you what each repair will cost."
        meta={
          snapshot ? (
            <MetaLine
              items={[
                <span>
                  {snapshot.generated_at
                    ? `Last assessed ${formatRelativeShort(snapshot.generated_at)}`
                    : 'Assessment pending'}
                </span>,
                freshnessNote(snapshot),
              ]}
            />
          ) : undefined
        }
        actions={
          <Button
            size="sm"
            variant="ghost"
            onClick={() => refreshMutation.mutate()}
            disabled={
              refreshMutation.isPending || snapshotQuery.isFetching || operationsQuery.isFetching
            }
          >
            <RefreshCw
              className={`h-4 w-4 ${refreshMutation.isPending ? 'animate-spin' : ''}`}
            />
            {refreshMutation.isPending ? 'Assessing…' : 'Re-assess'}
          </Button>
        }
        guide={{
          summary:
            'ALMa watches your corpus for fixable gaps and repairs them — one-click or automatically.',
          children: (
            <>
              <p>
                Each card is one <strong>repair operation</strong>. It shows the gaps it fixes — missing
                abstracts, embedding{' '}
                <JargonHint
                  title="Coverage"
                  description="The share of papers that have an embedding vector for the active model. Discovery's semantic ranking depends on it."
                  className="inline-flex"
                />{' '}
                coverage, unresolved identities — each with a severity and the affected papers, and the
                controls to act: <strong>Run now</strong> processes a batch, <strong>Auto-repair</strong>{' '}
                is opt-in within a daily cap. Network tasks show an <strong>ETA</strong> for how long they
                take at the source API's rate limit. Cost tags: <em>local</em> (your database)
                , <em>network</em> (OpenAlex / Crossref / Semantic Scholar), or <em>compute</em> (local
                SPECTER2).
              </p>
              <p>
                <strong>System status</strong> below is what's degraded or failing right now —
                monitors, sources, plugins, background jobs. After it, <strong>Repairs</strong> is
                what you can fix, and <strong>Activity</strong> is what already ran: failed background
                operations with their step logs, quality scorecards, and the latest Feed / Discovery
                refreshes. Corpus <em>analytics</em> live in the <strong>Analytics</strong> fold on Library.
              </p>
            </>
          ),
        }}
      />

      {/* Vitals + System status — ONE panel, PERSISTENT above the tabs. Together
          they ARE the at-a-glance "is everything OK?": the colored data-health
          ribbon, then a strip of clickable system-component chips. That question
          must be answerable without picking a tab first, so it never moves into
          one; the tabs below carry the WORK (what to fix / what already ran). */}
      <SubPanel variant="flat" padded={false}  className="space-y-4 p-4 shadow-paper-sm sm:p-5">
        {snapshotQuery.isError ? (
          <Alert variant="negative" layout="row" className="justify-between gap-3">
            <div className="flex items-center gap-3">
              <AlertTriangle className="h-5 w-5 shrink-0 text-critical-600" />
              <p className="text-sm text-critical-700">Couldn't load the health snapshot.</p>
            </div>
            <Button size="sm" variant="outline" onClick={() => snapshotQuery.refetch()}>
              Retry
            </Button>
          </Alert>
        ) : snapshotQuery.isLoading ? (
          <div className="h-24 animate-pulse rounded-control bg-control-quiet" />
        ) : snapshot ? (
          <HealthVitals snapshot={snapshot} />
        ) : null}

        <div className="border-t border-divider pt-4">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <SectionLabel>System status</SectionLabel>
            <Button variant="outline" size="sm" onClick={diagnosticsSections.refresh} disabled={diagnosticsSections.building}>
              {diagnosticsSections.building ? 'Refreshing diagnostics…' : 'Refresh diagnostics'}
            </Button>
          </div>
          {diagnosticsSections.refreshError && (
            <ErrorState message={diagnosticsSections.refreshError} actionLabel="Retry diagnostics" onAction={diagnosticsSections.refresh} actionPending={diagnosticsSections.building} />
          )}
          {diagnosticsSections.building && <p role="status" className="text-sm text-slate-500">Refreshing diagnostics. Existing snapshots stay visible.</p>}
          <div className="mt-2">
            <SystemStatusCards sections={diagnosticsSections} onRefresh={diagnosticsSections.refresh} />
          </div>
          {/* External-API budget + last credit-limit abort (task 37 B/C). */}
          <div className="mt-3">
            <ApiBudgetCard
              budget={operationsQuery.data?.api_budget}
              networkChangePending={networkPolicyMutation.isPending}
              onNetworkChange={(enabled) => networkPolicyMutation.mutate(enabled)}
            />
          </div>
        </div>
      </SubPanel>

      {/* The affected-papers drilldown, opened by any status row on the page. */}
      <HealthDimensionDrilldown
        dim={openDim}
        open={openDim != null}
        onOpenChange={(o) => {
          if (!o) setOpenDim(null)
        }}
        onRun={(key) => runMutation.mutate({ key })}
        runningKey={runningKey}
      />

      {/* Tabs carry the WORK, most actionable first: what you can fix, then what
          already ran. (Status stays out of the tabs, in the persistent band
          above — it's the page's at-a-glance answer, not a task.) `?tab=` is the
          deep-link contract: Health popups link `#/health?tab=activity`. */}
      <Tabs
        value={activeTab}
        onValueChange={(value) => {
          window.location.hash = buildHashRoute('health', { tab: value })
        }}
      >
        <TabsList>
          <TabsTrigger value="repairs">Repairs</TabsTrigger>
          <TabsTrigger value="activity">Activity</TabsTrigger>
        </TabsList>

        <TabsContent value="repairs" className="mt-4 space-y-4">
      {/* Recommended next — the safe one-click sequence driver. The backend points
          this at the first actionable, non-blocked, non-destructive, non-manual op
          in dependency order. "Run sequence" walks the steps, advancing only when
          each launched job actually COMPLETES (H-4), and stops at a manual gate, a
          failure, or a step that can't make further progress. Shown whenever there
          IS a recommended op OR a sequence is mid-flight (so its controls/status
          stay visible even as the recommended op changes underneath it). */}
      {recommended || sequenceActive ? (
        <SubPanel variant="flat" padded={false}  className="flex flex-wrap items-center justify-between gap-3 p-4">
          <div>
            <SectionLabel>Recommended next</SectionLabel>
            {recommended ? (
              <p className="mt-1 text-sm text-alma-900">
                <strong>{recommended.label}</strong>
                <span className="text-slate-500"> — {recommended.reason}</span>
              </p>
            ) : (
              <p className="mt-1 text-sm text-slate-500">Re-planning…</p>
            )}
            {sequenceActive ? (
              <p className="mt-1 text-xs text-slate-500">
                {watchedJob
                  ? `Running "${watchedJob.opKey}" (${jobStatusQuery.data?.status ?? 'starting'}) — the next step waits for it to finish.`
                  : 'Running the recommended sequence — advancing as each step completes, stopping at any manual-review gate.'}
              </p>
            ) : null}
          </div>
          <div className="flex items-center gap-2">
            {sequenceActive ? (
              <Button size="sm" variant="outline" onClick={() => stopSequence()}>
                Stop auto-advance
              </Button>
            ) : recommended ? (
              <>
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => runMutation.mutate({ key: recommended.key })}
                  disabled={runningKey === recommended.key}
                >
                  {runningKey === recommended.key ? 'Starting…' : 'Run step'}
                </Button>
                <Button
                  size="sm"
                  onClick={() => {
                    setSequenceActive(true)
                    runMutation.mutate({ key: recommended.key, sequence: true })
                  }}
                >
                  Run sequence
                </Button>
              </>
            ) : null}
          </div>
        </SubPanel>
      ) : null}

      {operationsQuery.data ? (
        <ToggleRow
          title="Keep my data repaired"
          description="Runs the safe repairs while you are idle, within each one's daily cap. A repair you turn on or off on its own card (under Advanced) keeps that choice."
          checked={operationsQuery.data.auto_repair_enabled}
          disabled={autoRepairMutation.isPending}
          onCheckedChange={(enabled) => autoRepairMutation.mutate(enabled)}
        />
      ) : null}

      {/* Repair groups — status + action in one card, in backend stage order.
          H-5: a FAILED operations plan must be distinct from "loading" and from
          "healthy / no repairs". The read-only diagnostics above still render —
          a broken repair plan never blocks the snapshot. */}
      {operationsQuery.isError ? (
        <Alert variant="negative" layout="row" className="flex-wrap justify-between gap-3 p-4">
          <div className="flex items-center gap-3">
            <AlertTriangle className="h-5 w-5 shrink-0 text-critical-600" />
            <div>
              <p className="text-sm font-medium text-critical-700">
                Couldn't load the repair plan.
              </p>
              <p className="text-xs text-critical-600">
                Diagnostics above are still current — only the repair operations failed to load.
              </p>
            </div>
          </div>
          <Button size="sm" variant="outline" onClick={() => operationsQuery.refetch()}>
            Retry
          </Button>
        </Alert>
      ) : operations.length > 0 ? (
        stageGroups.map((group) => (
          <RepairGroup key={group.key} title={group.label} ops={group.ops} {...groupProps} />
        ))
      ) : operationsQuery.isLoading ? (
        <p className="text-sm text-slate-500">Loading repair operations…</p>
      ) : (
        <p className="text-sm text-success-700">No repair operations pending — everything's clear.</p>
      )}

          {/* Observed dimensions with no repair op — last, because nothing here
              is actionable; it's the honest "we see it, we can't auto-fix it". */}
          <DiagnosticsSection dims={orphanDims} onOpenDim={setOpenDim} />
        </TabsContent>

        <TabsContent value="activity" className="mt-4">
          {/* What the system has already DONE (task 47 Phase 5). Re-homed from
              the retired Insights → Diagnostics tab: operational telemetry
              belongs with the health surface, not in an analytics page. The
              "Open in Activity" popups deep-link to
              `#/health?tab=activity&focus=failed`. */}
          <ActivitySection sections={diagnosticsSections} />
        </TabsContent>
      </Tabs>
    </div>
  )
}
