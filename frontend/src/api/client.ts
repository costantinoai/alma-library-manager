import type { BatchOutcome } from '@/lib/activity'
import { appUrl } from '@/lib/appUrl'
import { repairDisplayText } from '@/lib/utils'

// Relative to wherever the app is mounted (`/` or e.g. `/alma/`), see appUrl.
const BASE_URL = appUrl('api/v1')

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

/**
 * Extract a human-readable message from a caught error for toast surfaces.
 * For an {@link ApiError} this is the backend `detail` plus the HTTP status,
 * so a failed mutation shows *why* it failed instead of a bare "X failed".
 */
export function getApiErrorMessage(err: unknown): string {
  if (err instanceof ApiError) {
    return err.status ? `${err.message} (HTTP ${err.status})` : err.message
  }
  if (err instanceof Error && err.message) return err.message
  return 'Unexpected error — see server logs.'
}

/**
 * True for errors worth retrying automatically: the backend maps transient
 * SQLite write-lock contention to 503 + Retry-After, so a blip under a
 * write burst should be retried quietly instead of surfacing a fatal toast.
 * Use as a React Query mutation `retry` predicate together with
 * {@link retryDelayMs}.
 */
export function isRetryableApiError(err: unknown): boolean {
  return err instanceof ApiError && err.status === 503
}

/** Exponential backoff companion to {@link isRetryableApiError}:
 *  0.5s → 1s → 2s, capped at 4s. */
export function retryDelayMs(attempt: number): number {
  return Math.min(500 * 2 ** attempt, 4000)
}

/**
 * Field names whose values may carry LaTeX-leaked `dotless-ı + combining
 * accent` sequences (see `repairDisplayText`). We normalise every match in
 * place during JSON deserialisation so individual rendering sites can stay
 * naïve about the upstream-data quirk.
 *
 * Limited to known-text fields so we never accidentally rewrite IDs, URLs,
 * keys, or other ASCII metadata. Backend-side fix lives in Phase 2 author
 * hydration; this is the belt that closes the visible bug today.
 */
const REPAIRABLE_FIELDS: ReadonlySet<string> = new Set([
  'title',
  'authors',
  'display_name',
  'name',
  'affiliation',
])

function repairDeep(value: unknown): unknown {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) value[i] = repairDeep(value[i])
    return value
  }
  if (value && typeof value === 'object') {
    const obj = value as Record<string, unknown>
    for (const key of Object.keys(obj)) {
      const v = obj[key]
      if (typeof v === 'string' && REPAIRABLE_FIELDS.has(key)) {
        obj[key] = repairDisplayText(v)
      } else if (v && typeof v === 'object') {
        obj[key] = repairDeep(v)
      }
    }
  }
  return value
}

// `background: true` marks a timer-driven poll (not user presence). It sends
// `X-Alma-Poll: 1` so the backend idle clock ignores the request (41.1) — an
// open-but-untouched tab must not pin the app "active" and starve background
// enrichment. User-initiated fetches (navigation, clicks, mutations) omit it.
type RequestOptions = RequestInit & { background?: boolean }

async function request<T>(path: string, options?: RequestOptions): Promise<T> {
  const { background, headers: optHeaders, ...rest } = options ?? {}
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    ...(optHeaders as Record<string, string> | undefined),
  }
  if (background) headers['X-Alma-Poll'] = '1'
  const response = await fetch(`${BASE_URL}${path}`, { ...rest, headers })
  if (!response.ok) {
    const errorType = response.headers.get('content-type') || ''
    let message = response.statusText
    if (errorType.includes('application/json')) {
      const error = await response.json().catch(() => ({ detail: response.statusText }))
      // A structured detail (`{message, ...}`, e.g. the rejected lines of an
      // identifier import) still reads as its message.
      message =
        (typeof error?.detail === 'object' && error.detail !== null ? error.detail.message : error?.detail) ||
        error?.message ||
        (Array.isArray(error?.errors) ? error.errors.join(', ') : '') ||
        response.statusText
    } else {
      const text = await response.text().catch(() => '')
      if (text) message = text
    }
    throw new ApiError(response.status, message)
  }

  if (response.status === 204 || response.status === 205) {
    return undefined as T
  }

  const contentType = response.headers.get('content-type') || ''
  if (contentType.includes('application/json')) {
    const data = await response.json()
    return repairDeep(data) as T
  }

  const text = await response.text()
  return (text ? (text as unknown as T) : (undefined as T))
}

export const api = {
  baseURL: BASE_URL,
  get: <T>(path: string, opts?: { background?: boolean }) =>
    request<T>(path, opts?.background ? { background: true } : undefined),
  post: <T>(path: string, body?: unknown) =>
    request<T>(path, { method: 'POST', body: body ? JSON.stringify(body) : undefined }),
  put: <T>(path: string, body?: unknown) =>
    request<T>(path, { method: 'PUT', body: body ? JSON.stringify(body) : undefined }),
  patch: <T>(path: string, body?: unknown) =>
    request<T>(path, { method: 'PATCH', body: body ? JSON.stringify(body) : undefined }),
  delete: <T>(path: string) => request<T>(path, { method: 'DELETE' }),
  /** POST a file as the raw request body (e.g. a PDF), not multipart. */
  postFile: <T>(path: string, file: Blob, contentType: string) =>
    request<T>(path, { method: 'POST', body: file, headers: { 'Content-Type': contentType } }),
}

// ── Activity job polling ──

/**
 * Response envelope returned by Activity-backed endpoints.
 * Matches `alma.api.scheduler.activity_envelope` on the backend.
 */
/** Every saved paper, a page at a time: a picker must not stop at a page size. */
export async function listAllSavedPapers(): Promise<Publication[]> {
  const pageSize = 500
  const papers: Publication[] = []
  for (;;) {
    const page = await api.get<Publication[]>(`/library/saved?limit=${pageSize}&offset=${papers.length}`)
    papers.push(...page)
    if (page.length < pageSize) return papers
  }
}

export interface JobEnvelope {
  status: 'queued' | 'scheduled' | 'running' | 'cancelling' | 'completed' | 'failed' | 'cancelled' | 'already_running'
  job_id: string
  operation_id?: string
  operation_key?: string
  activity_url?: string
  message?: string
  total?: number
  [extra: string]: unknown
}

/** Status envelope returned by `GET /activity/{job_id}`. */
export interface JobStatus<TResult = unknown> {
  job_id: string
  status: JobEnvelope['status']
  operation_key?: string
  message?: string
  error?: string
  started_at?: string
  finished_at?: string
  processed?: number
  total?: number
  result?: TResult
}

/** Return true when the response looks like a queued-job envelope (has a job_id + status). */
export function isJobEnvelope(value: unknown): value is JobEnvelope {
  const v = value as Partial<JobEnvelope> | null | undefined
  return typeof v?.job_id === 'string' && v.job_id.length > 0 && typeof v.status === 'string'
}

export interface WaitForJobOptions {
  intervalMs?: number
  timeoutMs?: number
  signal?: AbortSignal
  /** Called with every non-terminal poll, so a UI can show the job's live
   *  step message ("Asking Unpaywall…") while it waits. */
  onProgress?: (status: JobStatus) => void
}

/**
 * `waitForJob` stopped waiting, the job did not stop: it may still be running
 * and succeed. A timeout is not a failure, so callers can say so
 * (`authorActionFailed`), instead of "Could not …".
 */
export class JobWaitTimeout extends Error {
  readonly jobId: string

  constructor(jobId: string) {
    super(`Job ${jobId} is still running; its result will show in Activity`)
    this.name = 'JobWaitTimeout'
    this.jobId = jobId
  }
}

/**
 * Poll `GET /activity/{job_id}` until the job reaches a terminal state and
 * return its `result` payload. Rejects on `failed` / `cancelled`, and with a
 * `JobWaitTimeout` when the wait runs out while the job is still going.
 *
 * The default poll interval is 500ms (fast enough for interactive search,
 * cheap because each poll is a single indexed lookup) and the default timeout
 * is 120s (covers slow OpenAlex searches + discovery engine runs).
 */
export async function waitForJob<T>(jobId: string, opts: WaitForJobOptions = {}): Promise<T> {
  const intervalMs = Math.max(100, opts.intervalMs ?? 500)
  const timeoutMs = Math.max(1_000, opts.timeoutMs ?? 120_000)
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (opts.signal?.aborted) throw new Error('Aborted')
    const st = await api.get<JobStatus<T>>(`/activity/${encodeURIComponent(jobId)}`)
    if (st.status === 'completed') {
      if (st.result === undefined || st.result === null) {
        throw new Error(`Job ${jobId} completed with no result payload`)
      }
      return st.result
    }
    if (st.status === 'failed' || st.status === 'cancelled') {
      throw new Error(st.error || st.message || `Job ${jobId} ${st.status}`)
    }
    opts.onProgress?.(st)
    await new Promise<void>((resolve) => setTimeout(resolve, intervalMs))
  }
  throw new JobWaitTimeout(jobId)
}

/**
 * A user action's job outlived the wait: it is still queued or running and may
 * still succeed. An outcome, not an error: the UI says "still running, see
 * Activity" instead of "Could not …".
 */
export interface JobStillRunning {
  still_running: true
  job_id: string
  message: string
}

export function isStillRunning(value: unknown): value is JobStillRunning {
  return typeof value === 'object' && value !== null && (value as JobStillRunning).still_running === true
}

/**
 * The one wait for a job a user action started (Find & add save, capture
 * retry): like `waitForJob`, but a wait that runs out resolves with a
 * `JobStillRunning` outcome. A failed or cancelled job still rejects with its
 * reason.
 */
export async function waitForActionJob<T>(
  jobId: string,
  opts: WaitForJobOptions = {},
): Promise<T | JobStillRunning> {
  try {
    return await waitForJob<T>(jobId, opts)
  } catch (err) {
    if (err instanceof JobWaitTimeout) {
      return { still_running: true, job_id: err.jobId, message: err.message }
    }
    throw err
  }
}

/**
 * Single non-throwing poll of a job's durable Activity status. Unlike
 * `waitForJob` (which rejects on terminal failure and resolves with a result),
 * this returns the raw status envelope every call — so a UI can DRIVE itself off
 * the real terminal state (completed vs failed vs cancelled), e.g. the Health
 * recommended-sequence runner (H-4).
 */
export function getJobStatus<T = unknown>(jobId: string): Promise<JobStatus<T>> {
  return api.get<JobStatus<T>>(`/activity/${encodeURIComponent(jobId)}`)
}

// ── Health layer (task 24) ──

/** A fix/mitigation attached to a health dimension. `operation_key` is the
 * maintenance-task key; `target` is its run-now endpoint. */
export interface HealthAction {
  label: string
  kind: 'run_now' | 'auto_toggle' | 'link'
  operation_key: string
  target: string
  /** Whether the backing maintenance task honours a per-paper target list. When
   *  false the drilldown must NOT offer "Fix selected" — the run would ignore the
   *  selection and process a bulk batch instead. */
  supports_targets?: boolean
}

/** One explained sub-class of a compound gap (e.g. each paper-group defect kind):
 *  what is broken, how many, and what the repair does about it. */
export interface HealthDimensionDefect {
  key: string
  label: string
  count: number
  explanation: string
}

/** One canonical health dimension (problem + metric + how to fix). */
export interface HealthDimension {
  key: string
  entity: string
  label: string
  /** null when `state === 'error'` — the assessor failed, so the count is
   *  UNKNOWN (render "couldn't measure", never a misleading 0). */
  count: number | null
  total: number | null
  coverage_pct: number | null
  severity: 'ok' | 'info' | 'warning' | 'critical'
  /** H-7: one-line justification for the severity (impact-aware, not a flat %). */
  severity_reason?: string
  /** H-7: impact tier driving the thresholds — 'integrity' | 'high' | 'medium' | 'low'. */
  impact_tier?: string | null
  explanation: string
  impact: string
  /** Explained sub-classes of a compound gap, worst-first. Null for the simple
   *  single-cause dimensions (a missing abstract is just missing). */
  breakdown?: HealthDimensionDefect[] | null
  repair_task: string | null
  actions: HealthAction[]
  /** True when the API exposes affected-item rows for this dimension. */
  has_drilldown: boolean
  scope: 'corpus' | 'library' | string
  /** Subset of the gap that no op can fix (tried + terminal), or null if N/A. */
  exhausted: number | null
  /** 41.3: subset of the gap that is enqueued-but-never-attempted background work
   *  ("N queued — runs when idle"), or null if N/A. Doesn't count against severity. */
  queued?: number | null
  /** Measurement state (H-2 / H-7 / 41.3): 'measured' normally; 'error' when the
   *  assessor raised (count null); 'not_applicable' when the feature is off;
   *  'insufficient_data' when the universe is empty; 'queued' when the gap is
   *  (nearly) all background work the pipeline simply hasn't reached yet. */
  state?: 'measured' | 'error' | 'not_applicable' | 'insufficient_data' | 'queued'
}

/** Per-view freshness for the unified health snapshot (H-8): corpus and authors
 *  are separate materialized views, so each carries its own timestamp/flags. */
export interface HealthViewFreshness {
  computed_at?: string | null
  generated_at?: string | null
  stale: boolean
  rebuilding: boolean
}

/** H-10: author totals — issue sum vs DISTINCT affected head count (not the same). */
export interface HealthAuthorTotals {
  authors_total: number
  issue_count: number
  unique_affected_authors: number
  attention_total: number
  dimensions_by_severity?: Record<string, number>
}

/** GET /insights/health — flattened MV envelope (payload fields + SWR flags). */
export interface HealthSnapshot {
  generated_at: string | null
  totals: {
    papers_total: number
    with_openalex_id: number
    without_openalex_id: number
    eligible_now: number
    embedding_coverage_pct: number
    embeddings_ready: boolean
    dimensions_by_severity: Record<string, number>
    /** H-10: author-side counts, nested so they're never read as paper counts. */
    authors?: HealthAuthorTotals
  }
  dimensions: HealthDimension[]
  stale?: boolean
  rebuilding?: boolean
  computed_at?: string | null
  /** H-8: per-view freshness — `generated_at`/`stale`/`rebuilding` are the
   *  OLDEST/OR aggregate across these, so the headline never hides a stale part. */
  views?: {
    corpus: HealthViewFreshness
    authors: HealthViewFreshness
  }
}

export interface MaintenanceLastRun {
  job_id: string
  status: string
  message?: string | null
  error?: string | null
  started_at?: string | null
  finished_at?: string | null
  updated_at?: string | null
  trigger_source?: string | null
  processed?: number | null
  total?: number | null
  duration_seconds?: number | null
  batch?: BatchOutcome | null
}

/** Estimated time to drain a network-bound op's backlog at the endpoint's rate. */
export interface MaintenanceEta {
  items: number
  requests: number
  batch_size: number
  seconds: number
  /** Short friendly label, e.g. "~3 min" / "~1.9 hr". */
  label: string
  /** Human source label, e.g. "OpenAlex" / "Semantic Scholar". */
  source: string
  authenticated: boolean
  /** Whether having an API key changes the *rate* (vs only reliability). */
  auth_affects_rate: boolean
  /** One-line explanation of the math (request count, rate, key effect). */
  basis: string
}

export interface ProviderQuotaForecast {
  provider: string
  unit: string
  requests: number
  required: number
  remaining: number | null
  reserve: number
  available: number | null
  sufficient: boolean
  known: boolean
  network_enabled: boolean
  reason: string | null
}

/** A run-time control a maintenance op exposes (e.g. scope select / dry-run). */
export interface MaintenanceParamSpec {
  options?: string[]
  default?: string | boolean
}
export type MaintenanceParamsSpec = Record<string, MaintenanceParamSpec>

export interface MaintenanceAssessmentError {
  task_key: string
  cause: string
  message: string
  recovery: string
}

export interface MaintenanceDependency {
  key: string
  label: string
  pending: number | null
  required: boolean
  assessment_error?: MaintenanceAssessmentError | null
}

/** One maintenance task in GET /health/operations. */
export interface MaintenanceOperation {
  key: string
  label: string
  description: string
  cost: 'cheap' | 'network' | 'compute' | string
  sources: string[]
  local_compute: boolean
  destructive: boolean
  stage: string
  order: number
  unit: string
  target_kind: string
  supports_targets: boolean
  prerequisites: string[]
  dependencies: MaintenanceDependency[]
  blocked_by: MaintenanceDependency[]
  unlocks: string[]
  optional: boolean
  manual_gate: boolean
  /** Routine pipeline work stays available but does not become a Health alarm. */
  routine: boolean
  /** Backend-owned verdict used to decide whether this repair needs a full card. */
  attention_required: boolean
  attention_reason: string
  availability_blocker: {
    code: string
    message: string
    owner: string
    href: string
    action: string
  } | null
  readiness: 'healthy' | 'blocked' | 'blocked_external' | 'manual_review' | 'optional' | 'ready' | 'assessment_failed'
  recommended: boolean
  repairs: string[]
  operation_key: string
  candidates_pending: number | null
  assessment_error?: MaintenanceAssessmentError | null
  /** ETA to drain the backlog at the API's rate (null for local / nothing pending). */
  eta: MaintenanceEta | null
  quota: ProviderQuotaForecast | null
  /** Run-time controls the card should render (scope select / dry-run preview). */
  params_spec: MaintenanceParamsSpec | null
  auto_enabled: boolean
  default_auto_enabled: boolean
  /**
   * ISO timestamp until which automation skips this task because YOU stopped a
   * background run of it by hand — a cooldown, not a policy change, so
   * `auto_enabled` stays as configured. Null when the task may run.
   * Cleared by `resumeMaintenanceTask`, by running the task manually, or by
   * the stamp lapsing.
   */
  paused_by_user_until: string | null
  auto_daily_cap: number
  max_auto_daily_cap: number
  manual_limit: number
  default_manual_limit: number
  max_manual_limit: number
  last_run: MaintenanceLastRun | null
  /** Finished-at of the most recent *successful* run (any trigger), or null. */
  last_success_at: string | null
}

/** Response of GET /health/operations/{key}/estimate — count + ETA for chosen params. */
export interface MaintenancePlan {
  task_key: string
  spec: MaintenanceRunRequest
  candidates_pending: number
  selected_items: number
  unit: string
  dependencies: Array<{ key: string; label: string; pending: number | null; required: boolean; assessment_error?: MaintenanceAssessmentError | null }>
  expected_requests: Record<string, number>
  quota: ProviderQuotaForecast | null
  plan_fingerprint: string
  confirmation_token: string | null
}

export interface MaintenanceEstimate extends MaintenancePlan {
  key: string
  eta: MaintenanceEta | null
}

export interface MaintenanceRunRequest {
  target_ids?: string[]
  /** Omit to let the backend apply the task's remembered manual limit (e.g. a
   *  drilldown "fix all"); set it for the exact visible Run-now limit. */
  max_items?: number
  scope?: string | null
  dry_run?: boolean
  force?: boolean
  confirmation_token?: string | null
  plan_fingerprint?: string | null
}

export interface HealthOperationsResponse {
  generated_at: string | null
  recommended_next: { key: string; label: string; readiness: string; reason: string } | null
  // Backend-owned ordered stage groups (Checkpoint G): the UI renders these
  // verbatim with their labels — no hard-coded task-key grouping/order.
  stages: Array<{ key: string; label: string; order: number; operation_keys: string[] }>
  operations: MaintenanceOperation[]
  // Task 37 B/C: live external-API budget + the last credit-limit abort (if any),
  // so the Health card can show remaining OpenAlex credits and report a
  // background sweep that stopped to preserve the user's reserve.
  api_budget?: {
    openalex_credits_remaining: number | null
    reserved_user_calls: number
    network_policy?: NetworkPolicyStatus
    last_credit_abort: {
      job_id: string
      operation_key: string | null
      message: string | null
      finished_at: string | null
      openalex_credits_remaining: number | null
    } | null
    // 42.6: the most recent background op that yielded to user activity, so a
    // paused system reads as "paused, resumes when idle", not dead.
    last_pause?: {
      job_id: string
      operation_key: string | null
      message: string | null
      finished_at: string | null
      openalex_credits_remaining: number | null
    } | null
  }
}

export interface RunMaintenanceResponse {
  key: string
  status: string
  job_id: string | null
  /** Non-launch explanation (e.g. status='skipped_daily_cap' — provider daily
      API quota exhausted). Present only when the backend has something to say. */
  message?: string | null
  plan: MaintenancePlan
}

export function getHealthSnapshot(): Promise<HealthSnapshot> {
  return api.get<HealthSnapshot>('/insights/health')
}

export function getHealthOperations(): Promise<HealthOperationsResponse> {
  return api.get<HealthOperationsResponse>('/health/operations')
}

export function refreshHealthSnapshots(): Promise<JobEnvelope> {
  return api.post<JobEnvelope>('/health/refresh')
}

/** One paper flagged by a health dimension (drilldown row). */
export interface HealthDimensionItem {
  paper_id: string
  title: string
  publication_date: string | null
  authors: string | null
  status: string
  doi: string | null
  openalex_id: string | null
  detail: string
}

export interface HealthDimensionItemsResponse {
  key: string
  limit: number
  offset: number
  items: HealthDimensionItem[]
  /** H-11: true when a row exists beyond this page — drives "Load more" honestly
   *  (never shown on an exact final page). */
  has_more: boolean
}

export function getHealthDimensionItems(
  key: string,
  limit = 20,
  offset = 0,
): Promise<HealthDimensionItemsResponse> {
  return api.get<HealthDimensionItemsResponse>(
    `/health/dimensions/${encodeURIComponent(key)}/items?limit=${limit}&offset=${offset}`,
  )
}

// I-19: one parameterized drilldown behind every Insights figure (a graph
// cluster, or a topic / journal / institution / year / source bar). Rows are
// the standard Publication shape; `total` is the honest denominator.
export type InsightsDrilldownFilter =
  | 'cluster'
  | 'topic'
  | 'journal'
  | 'institution'
  | 'country'
  | 'year'
  | 'source'
  // Whole-library list behind the overview summary tiles (filter_value ignored).
  | 'all'

export interface InsightsPapersResponse {
  filter_type: string
  filter_value: string
  scope: string
  total: number
  limit: number
  offset: number
  items: Publication[]
}

export function getInsightsPapers(
  filterType: InsightsDrilldownFilter,
  filterValue: string,
  { scope = 'library', limit = 30, offset = 0 }: { scope?: string; limit?: number; offset?: number } = {},
): Promise<InsightsPapersResponse> {
  const params = new URLSearchParams({
    filter_type: filterType,
    filter_value: filterValue,
    scope,
    limit: String(limit),
    offset: String(offset),
  })
  return api.get<InsightsPapersResponse>(`/insights/papers?${params.toString()}`)
}

export function runMaintenanceOperation(
  key: string,
  request: MaintenanceRunRequest,
): Promise<RunMaintenanceResponse> {
  return api.post<RunMaintenanceResponse>(
    `/health/operations/${encodeURIComponent(key)}/run`,
    request,
  )
}

/** One pending author merge pair (the review queue the scan records). */
export interface MergeCandidate {
  id: string
  primary_author_id: string
  primary_name: string
  primary_oid: string | null
  alt_author_id: string
  alt_name: string
  alt_openalex_id: string | null
  shared_orcid: string | null
  papers_estimate: number
  /** How it was flagged: 'orcid' (authoritative) or 'name' (heuristic). */
  source: 'orcid' | 'name' | string
  /** Name-match strength when source==='name'. */
  confidence: 'high' | 'medium' | 'low' | null
  discovered_at: string | null
}

/** The exact "who would be merged" list for the Merge duplicate authors review. */
export function listMergeCandidates(limit = 200): Promise<{ candidates: MergeCandidate[] }> {
  return api.get<{ candidates: MergeCandidate[] }>(`/authors/merge-candidates?limit=${limit}`)
}

/** Permanently reject one merge suggestion — the pair is never resurfaced. */
export function rejectMergeCandidate(id: string): Promise<{ success: boolean }> {
  return api.post<{ success: boolean }>(
    `/authors/merge-candidates/${encodeURIComponent(id)}/reject`,
    {},
  )
}

/** Apply one merge suggestion (the per-row ✓). */
export function mergeOneCandidate(id: string): Promise<{ success: boolean; papers_reassigned?: number }> {
  return api.post<{ success: boolean; papers_reassigned?: number }>(
    `/authors/merge-candidates/${encodeURIComponent(id)}/merge`,
    {},
  )
}

/** Recompute just the pending count + ETA for chosen params (e.g. a new scope). */
export function estimateMaintenanceOperation(
  key: string,
  params?: { scope?: string; dry_run?: boolean; max_items?: number },
): Promise<MaintenanceEstimate> {
  const qs = new URLSearchParams()
  if (params?.scope != null) qs.set('scope', params.scope)
  if (params?.dry_run != null) qs.set('dry_run', String(params.dry_run))
  if (params?.max_items != null) qs.set('max_items', String(params.max_items))
  const query = qs.toString()
  return api.get<MaintenanceEstimate>(
    `/health/operations/${encodeURIComponent(key)}/estimate${query ? `?${query}` : ''}`,
  )
}

/** Re-arm automation for a task a manual stop put on cooldown. */
export function resumeMaintenanceTask(key: string): Promise<MaintenanceOperation> {
  return api.post<MaintenanceOperation>(
    `/health/operations/${encodeURIComponent(key)}/resume`,
    {},
  )
}

export function setMaintenanceConfig(
  key: string,
  body: {
    auto_enabled?: boolean
    auto_daily_cap?: number
    remembered_manual_limit?: number
  },
): Promise<MaintenanceOperation> {
  return api.post<MaintenanceOperation>(
    `/health/operations/${encodeURIComponent(key)}/config`,
    body,
  )
}

// ── Type definitions for API responses ──

export interface Author {
  id: string
  name: string
  added_at?: string
  author_type?: 'followed' | 'background' | string
  publication_count?: number
  affiliation?: string
  email_domain?: string
  citedby?: number
  h_index?: number
  interests?: string[]
  url_picture?: string
  works_count?: number
  last_fetched_at?: string
  orcid?: string
  openalex_id?: string
  scholar_id?: string
  id_resolution_status?: string
  id_resolution_reason?: string
  id_resolution_updated_at?: string
  id_resolution_method?: string | null
  id_resolution_confidence?: number | null
  monitor_health?: 'ready' | 'degraded' | 'disabled' | string | null
  monitor_health_reason?: string | null
  monitor_last_checked_at?: string | null
  monitor_last_success_at?: string | null
  monitor_last_status?: string | null
  monitor_last_error?: string | null
  monitor_last_result?: Record<string, unknown> | null
  monitor_papers_found?: number | null
  monitor_items_created?: number | null
  background_corpus_state?: string | null
  background_corpus_detail?: string | null
  background_corpus_last_success_at?: string | null
  background_corpus_age_days?: number | null
  background_corpus_publications?: number | null
  background_corpus_coverage_ratio?: number | null
}

/**
 * T7: one piece of evidence backing an author suggestion. Examples:
 *   {kind: 'specter_cosine', label: 'SPECTER 0.83', value: 0.83}
 *   {kind: 'cited_in_saved', label: 'cited in 4 saved', count: 4}
 *   {kind: 'coauthor', label: 'co-author of Andrea C.', subject: 'Andrea C.'}
 */
export interface AuthorSuggestionSignal {
  kind: string
  label: string
  count?: number | null
  value?: number | null
  subject?: string | null
}

/** The followed author a suggestion is a likely name-duplicate of. */
export interface AuthorMergeMatch {
  author_id: string
  name: string
  confidence: 'high' | 'medium' | 'low' | string
}

export interface AuthorSuggestion {
  key: string
  name: string
  suggestion_type: 'library_core' | 'collaborator' | 'adjacent' | string
  score: number
  openalex_id?: string | null
  existing_author_id?: string | null
  known_author_type?: string | null
  /** Set when this suggestion's name matches an author you already follow — the
   *  UI offers "merge into them" instead of "follow as new". */
  duplicate_of?: AuthorMergeMatch | null
  shared_paper_count: number
  shared_followed_count: number
  local_paper_count: number
  recent_paper_count: number
  shared_followed_authors: string[]
  shared_topics: string[]
  shared_venues: string[]
  sample_titles: string[]
  /** T7: priority-ordered evidence chips (backend-computed). Up to 4
   *  entries. Absent on legacy cached rows that pre-date the rollout. */
  signals?: AuthorSuggestionSignal[]
  /** Same-human dedup: when the backend collapses multiple OpenAlex
   *  IDs that share a normalized display name (split profiles after a
   *  name spelling change, institution move, or ORCID drift), the
   *  surviving row carries the dropped IDs here so the dossier can
   *  surface a "this person has N OpenAlex profiles" hint. */
  alt_openalex_ids?: string[]
  negative_signal?: number
  last_removed_at?: string | null
  /** Number of independent buckets that surfaced this author. Drives
   *  the band-relative consensus bonus (+12 / +17 / +21 / +24 for
   *  2 / 3 / 4 / 5 buckets) on the per-bucket score. */
  consensus_count?: number
  consensus_buckets?: string[]
  /** Signed score adjustment from projected paper feedback (saves /
   *  ratings / removals fanned out via the projection layer). */
  paper_signal_adjustment?: number
  /** Per-bucket outcome-calibration multiplier (1.0 = neutral / fresh
   *  DB). Provenance only — already folded into `score`. */
  bucket_calibration_multiplier?: number
}

export interface AuthorFollowFromPaperResult {
  /** Null when the paper does not identify the author yet: `lookup` runs the follow in the background. */
  author: Author | null
  created: boolean
  already_followed: boolean
  matched_via?: string | null
  lookup?: JobEnvelope | null
}

/** What the one background identity job concluded (its result's `identity`). */
export interface IdentityLookupOutcome {
  /** The author's name as stored after the lookup (a typed ORCID placeholder is replaced). */
  name?: string | null
  status: string
  method?: string | null
  confidence?: number | null
  reason?: string | null
  openalex_id?: string | null
  orcid?: string | null
  semantic_scholar_id?: string | null
}

export interface IdentityLookupResult {
  author_id?: string
  identity?: IdentityLookupOutcome
}

/**
 * Wait for an author lookup job (the identity job, or a background follow) and
 * return its result; null without a job. After 180 s it rejects with a
 * `JobWaitTimeout`: the lookup keeps running, `authorActionFailed` says so.
 */
export function waitForAuthorLookup<T = IdentityLookupResult>(
  lookup: { job_id?: string | null } | null | undefined,
): Promise<T | null> {
  const jobId = lookup?.job_id
  if (!jobId) return Promise.resolve(null)
  return waitForJob<T>(jobId, { intervalMs: 1000, timeoutMs: 180_000 })
}

export interface Publication {
  id: string
  title: string
  authors: string
  year: number | null
  journal?: string
  cited_by_count: number
  abstract?: string
  url?: string
  doi?: string
  rating?: number
  notes?: string
  status?: string
  added_at?: string
  updated_at?: string
  added_from?: string
  reading_status?: string | null
  openalex_id?: string
  work_type?: string
  language?: string
  is_oa?: boolean
  oa_status?: string
  oa_url?: string
  fwci?: number
  keywords?: string[]
  publication_date?: string
  openalex_resolution_status?: string
  openalex_resolution_reason?: string
  openalex_resolution_updated_at?: string
  /** paper_signal composite ranking (0..1) — blends rating + topic
   *  alignment + SPECTER2 similarity + author alignment + feedback
   *  learning + recency. Populated lazily when Library is sorted by
   *  "Ranking"; `0` means "not yet scored" (not "zero signal"). */
  global_signal_score?: number
  /** S2's 1-2 sentence AI summary of the paper. Dense coverage in CS
   *  + biomedicine, sparse elsewhere. PaperCard renders it italic
   *  under the abstract when present; hidden when absent (no
   *  placeholder, matches sparse-field policy). */
  tldr?: string | null
  /** S2's learned "this citation mattered" count — supplements
   *  `cited_by_count`. 0 means either genuinely zero influential
   *  citations or S2 hasn't classified the paper yet. */
  influential_citation_count?: number
}

/** A part-of-a-paper child (figure / supporting-info / dataset / author
 *  response). Returned by `GET /papers/{id}/details` as `components`; hidden
 *  from Feed + Discovery and shown only inside the parent's popup. */
export interface PaperComponent {
  id: string
  title?: string | null
  doi?: string | null
  url?: string | null
  component_type: 'figure' | 'supplementary' | 'peer_review' | 'dataset' | 'correction'
  work_type?: string | null
}

/** A preprint↔journal dedup twin absorbed into this published paper (the
 *  preprint stamped with `canonical_paper_id` = this paper). Returned by
 *  `GET /papers/{id}/details` as `preprint_versions`; hidden everywhere else
 *  and surfaced inside the parent's popup. Distinct from `PaperComponent`
 *  (part-of): a preprint is the SAME work at an earlier stage. */
export interface PreprintVersion {
  id: string
  title?: string | null
  doi?: string | null
  url?: string | null
  year?: number | null
  preprint_source?: string | null
  /** What this row is to the paper shown. */
  kind?: 'preprint' | 'deposit' | 'abstract' | 'duplicate'
}

/** A paper the user said is not this one. */
export interface KeptSeparatePaper {
  id: string
  title?: string | null
  doi?: string | null
  kind: 'not_same' | 'not_component'
}

export interface Settings {
  backend: 'scholar' | 'openalex'
  network_access_enabled: boolean
  openalex_email?: string
  openalex_api_key?: string
  semantic_scholar_api_key?: string
  /** How far back author fetches go: null = the current year, a year = that
   *  year onward, 'all' = the full history (OpenAlex only). */
  from_year?: number | 'all' | null
  id_resolution_semantic_scholar_enabled?: boolean
  id_resolution_scholar_scrape_auto_enabled?: boolean
  id_resolution_scholar_scrape_manual_enabled?: boolean
}

export interface NetworkPolicyStatus {
  enabled: boolean
  settings_enabled: boolean
  forced_off_by_env: boolean
  /** May the scheduler start network work on its own on this profile? Off by
   *  default everywhere but prod: every profile shares one provider key. */
  unattended_enabled: boolean
  profile: string
}

export function getNetworkPolicy(): Promise<NetworkPolicyStatus> {
  return api.get<NetworkPolicyStatus>('/settings/network-policy')
}

export function setNetworkPolicy(enabled: boolean): Promise<NetworkPolicyStatus> {
  return api.put<NetworkPolicyStatus>('/settings/network-policy', { enabled })
}

export interface OpenAlexUsage {
  source?: string
  request_count: number
  retry_count?: number | null
  rate_limited_events?: number | null
  calls_saved_by_cache?: number | null
  credits_used?: number | null
  credits_remaining?: number | null
  credits_limit?: number | null
  resets_in_seconds?: number | null
  reset_at?: string | null
  summary: string
}

/** Live validity of the OpenAlex API key (Settings → Connections).
 *  Same contract as {@link SemanticScholarStatus}: `valid===true` → green
 *  dot; `false` → key rejected; `null` → set but unverified or not
 *  configured. */
/** Live validity of the Semantic Scholar API key (Settings → Connections).
 *  `valid===true` → green dot; `false` → key rejected; `null` → set but
 *  unverified (probe couldn't complete) or not configured. */
// ── Library types ──

export interface Collection {
  id: string
  name: string
  description?: string
  color: string
  created_at: string
  item_count: number
  last_added_at?: string | null
  avg_citations?: number | null
  avg_rating?: number | null
  activity_status?: 'fresh' | 'active' | 'stale' | 'dormant' | null
}

export interface Tag {
  id: string
  name: string
  color: string
}

export interface TopicSummary {
  canonical: string
  paper_count: number
  aliases: string[]
}

export interface TopicHierarchyNode {
  name: string
  paper_count: number
}

export interface TopicFieldNode extends TopicHierarchyNode {
  subfields: TopicHierarchyNode[]
}

export interface TopicDomainNode extends TopicHierarchyNode {
  fields: TopicFieldNode[]
}

export interface TopicHierarchyResponse {
  domains: TopicDomainNode[]
}

export interface FollowedAuthor {
  author_id: string
  followed_at: string
  notify_new_papers: boolean
  is_owner?: boolean
  name?: string
}

// ── Library API helpers ──

export function listSavedPapers(params?: {
  search?: string
  order?: 'date' | 'rating' | 'signal' | 'title' | 'authors' | 'journal' | 'citations' | 'added_at'
  orderDir?: 'asc' | 'desc'
  limit?: number
  offset?: number
}): Promise<Publication[]> {
  const qs = new URLSearchParams()
  if (params?.search) qs.set('search', params.search)
  if (params?.order) qs.set('order', params.order)
  if (params?.orderDir) qs.set('order_dir', params.orderDir)
  if (params?.limit != null) qs.set('limit', String(params.limit))
  if (params?.offset != null) qs.set('offset', String(params.offset))
  const q = qs.toString()
  return api.get<Publication[]>(`/library/saved${q ? `?${q}` : ''}`)
}

export function removeFromLibrary(paperId: string): Promise<void> {
  return api.delete<void>(`/library/saved/${paperId}`)
}

/**
 * T6: one row in the Prior / Derivative Works panel on
 * PaperDetailPanel. Trimmed projection of `papers` — the dialog
 * doesn't need the full Publication shape for the compact list rows.
 * `paper_id` is the local UUID when the related work lives in our
 * corpus; `null` for S2 rows that haven't been imported.
 * `is_influential` is meaningful on derivative rows; always false on
 * prior rows (MVP).
 */
export interface RelatedWork {
  paper_id?: string | null
  title: string
  authors?: string | null
  year?: number | null
  doi?: string | null
  url?: string | null
  journal?: string | null
  abstract?: string | null
  tldr?: string | null
  cited_by_count?: number
  influential_citation_count?: number
  openalex_id?: string | null
  semantic_scholar_id?: string | null
  status?: string | null
  rating?: number | null
  is_influential?: boolean
  source?: 'local' | 's2_remote'
}

export interface RelatedWorksResponse {
  direction: 'prior' | 'derivative'
  source_paper_id: string
  works: RelatedWork[]
  /** What the stored list is: `fresh`, `stale` (served, refresh due), `missing`
   *  (never fetched) or `no_openalex_id` (nothing to fetch). */
  status: 'fresh' | 'stale' | 'missing' | 'no_openalex_id'
  fetched_at: string | null
  remote_count?: number
  in_library_count?: number
}

/** Pure read of the stored references (prior) or citers (derivative). */
export function getPriorWorks(paperId: string, limit = 30): Promise<RelatedWorksResponse> {
  return api.get<RelatedWorksResponse>(
    `/papers/${encodeURIComponent(paperId)}/prior-works?limit=${limit}`,
  )
}

export function getDerivativeWorks(paperId: string, limit = 30): Promise<RelatedWorksResponse> {
  return api.get<RelatedWorksResponse>(
    `/papers/${encodeURIComponent(paperId)}/derivative-works?limit=${limit}`,
  )
}

/** Fetch a network tab's list from OpenAlex as a background job. `job_id` is
 *  null when the stored list is still fresh (and `force` is false). */
export function refreshPaperNetwork(
  paperId: string,
  kind: 'prior' | 'derivative',
  force = false,
): Promise<{ job_id: string | null; status: string }> {
  return api.post<{ job_id: string | null; status: string }>(
    `/papers/${encodeURIComponent(paperId)}/network-refresh?kind=${kind}&force=${force}`,
  )
}

export function updateSavedPaper(
  paperId: string,
  body: {
    notes?: string
    rating?: number
    /** Soft-edit fields used by the PaperDetailPanel `...` menu —
     *  fix malformed imports without re-resolving from OpenAlex. */
    title?: string
    authors?: string
    abstract?: string
  },
): Promise<Publication> {
  const qs = new URLSearchParams()
  if (body.notes !== undefined) qs.set('notes', body.notes)
  if (body.rating !== undefined) qs.set('rating', String(body.rating))
  if (body.title !== undefined) qs.set('title', body.title)
  if (body.authors !== undefined) qs.set('authors', body.authors)
  if (body.abstract !== undefined) qs.set('abstract', body.abstract)
  const q = qs.toString()
  return api.put<Publication>(`/library/saved/${paperId}${q ? `?${q}` : ''}`)
}

// Bulk operations
export function bulkClearRating(paperIds: string[]): Promise<{ affected: number }> {
  return api.post('/library/bulk/clear-rating', { paper_ids: paperIds })
}

export function bulkRemoveFromLibrary(paperIds: string[]): Promise<{ affected: number }> {
  return api.post('/library/bulk/remove', { paper_ids: paperIds })
}

export function bulkAddToCollection(paperIds: string[], collectionId: string): Promise<{ affected: number }> {
  return api.post('/library/bulk/add-to-collection', { paper_ids: paperIds, collection_id: collectionId })
}

export function listCollections(): Promise<Collection[]> {
  return api.get<Collection[]>('/library/collections')
}

export function createCollection(body: {
  name: string
  description?: string
  color?: string
}): Promise<Collection> {
  return api.post<Collection>('/library/collections', body)
}

export function listFollowedAuthors(): Promise<FollowedAuthor[]> {
  return api.get<FollowedAuthor[]>('/library/followed-authors')
}

/** Canonical author signals for every followed author, keyed by author_id.
 *  Split from the list endpoint so the (slow) signal compute never blocks the
 *  (fast) followed-author list that drives the grid. */
export function getFollowedAuthorSignals(): Promise<Record<string, AuthorSignal | null>> {
  return api.get<Record<string, AuthorSignal | null>>('/library/followed-authors/signals')
}

/** Follow an author — the ONE canonical entry point for every follow flow.
 *  `authorId` may be a local `authors.id` OR an OpenAlex author id: the
 *  backend resolves/creates the row, applies follow state, and schedules
 *  the historical backfill, all in one idempotent call (re-following is a
 *  success no-op, never an error). Pass `name` so a row created from an
 *  OpenAlex id gets a human name immediately instead of waiting on the
 *  backfill. Do NOT pre-create rows via POST /authors before following —
 *  that route auto-follows, and chaining the two produced spurious
 *  "already following" failures. */
export function followAuthor(
  authorId: string,
  notifyNewPapers = true,
  name?: string | null,
): Promise<FollowedAuthor> {
  return api.post<FollowedAuthor>('/library/followed-authors', {
    author_id: authorId,
    notify_new_papers: notifyNewPapers,
    name: name ?? undefined,
  })
}

export function followAuthorFromPaper(body: {
  paper_id: string
  author_name: string
}): Promise<AuthorFollowFromPaperResult> {
  return api.post<AuthorFollowFromPaperResult>('/authors/follow-from-paper', body)
}

export function unfollowAuthor(authorId: string): Promise<void> {
  return api.delete<void>(`/library/followed-authors/${encodeURIComponent(authorId)}`)
}

export function listAuthorSuggestions(limit = 5): Promise<AuthorSuggestion[]> {
  return api.get<AuthorSuggestion[]>(`/authors/suggestions?limit=${limit}`)
}

export function rejectAuthorSuggestion(
  openalexId: string,
  suggestionBucket?: string | null,
): Promise<void> {
  return api.post<void>('/authors/suggestions/reject', {
    openalex_id: openalexId,
    suggestion_bucket: suggestionBucket ?? null,
  })
}

/** Import a `duplicate_of` suggestion into the followed author it matches (fold
 *  the external profile in, instead of following it as a new person). */
export function mergeSuggestionInto(
  openalexId: string,
  primaryAuthorId: string,
): Promise<{ success: boolean; papers_reassigned?: number }> {
  return api.post('/authors/suggestions/merge-into', {
    openalex_id: openalexId,
    primary_author_id: primaryAuthorId,
  })
}

/** Mark a flagged duplicate suggestion as NOT a duplicate — it returns to the
 *  normal "follow a new author" rail instead of being suppressed. */
export function markSuggestionNotDuplicate(openalexId: string): Promise<void> {
  return api.post<void>('/authors/suggestions/not-duplicate', { openalex_id: openalexId })
}

/** Soft-remove an author (status='removed', D3) — reversible; the row +
 *  provenance stay for the Corpus explorer / Discovery negative signal. Used by
 *  the author-detail Delete instead of the hard DELETE (which is purge-only). */
export function softRemoveAuthor(
  authorId: string,
): Promise<{ author_id: string; status: string }> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/remove`)
}

/** Fire-and-forget log for outcome calibration: records that the user
 *  followed an author surfaced by the rail. The actual follow write
 *  goes through `followAuthor` / `POST /authors`; this is the
 *  attribution log only. */
export function trackFollowedAuthorSuggestion(
  openalexId: string,
  suggestionBucket?: string | null,
): Promise<void> {
  return api.post<void>('/authors/suggestions/track-follow', {
    openalex_id: openalexId,
    suggestion_bucket: suggestionBucket ?? null,
  })
}

/** One named contributor to an author's signal. `score` is the display
 *  magnitude (0..100); `tone` carries the sign so the bar renders length +
 *  colour without re-deriving either. Mirrors
 *  `alma.application.author_signal.AuthorSignalComponent`. */
export interface AuthorSignalComponent {
  key: string
  label: string
  score: number
  tone: 'positive' | 'negative' | 'neutral'
  detail?: string | null
}

/** The canonical author signal — one definition shared by the Authors page,
 *  the detail popup, suggestions, rankings, and the discovery ranker. See
 *  `alma.application.author_signal`. `affinity` is the signed (-1..1)
 *  discovery scalar; `score` is its 0..100 display projection. */
export interface AuthorSignal {
  score: number
  affinity: number
  library_papers: number
  total_papers: number
  avg_rating: number | null
  components: AuthorSignalComponent[]
}

export interface AuthorTopTopic {
  term: string
  papers: number
}

export interface AuthorBackfillState {
  state?: string | null
  detail?: string | null
  last_success_at?: string | null
  coverage_ratio?: number | null
  works_count?: number | null
}

export interface AuthorDetail {
  author: Author
  signal: AuthorSignal | null
  top_topics: AuthorTopTopic[]
  backfill: AuthorBackfillState | null
}

export function getAuthorDetail(authorId: string): Promise<AuthorDetail> {
  return api.get<AuthorDetail>(`/authors/${encodeURIComponent(authorId)}/detail`)
}


export interface OpenAlexWork {
  openalex_id?: string
  id?: string
  title?: string
  authors?: string | string[]
  year?: number | null
  publication_date?: string | null
  journal?: string
  doi?: string
  url?: string | null
  cited_by_count?: number | null
  abstract?: string
  already_in_db: boolean
  local_paper_id?: string
  local_status?: string
  local_rating?: number
}

export interface AuthorOpenAlexWorksPage {
  results: OpenAlexWork[]
  next_cursor: string | null
  total: number | null
  openalex_id: string
}

export function listAuthorOpenAlexWorks(
  authorId: string,
  opts?: { cursor?: string; perPage?: number },
): Promise<AuthorOpenAlexWorksPage> {
  const qs = new URLSearchParams()
  qs.set('cursor', opts?.cursor ?? '*')
  if (opts?.perPage) qs.set('per_page', String(opts.perPage))
  return api.get<AuthorOpenAlexWorksPage>(
    `/authors/${encodeURIComponent(authorId)}/openalex-works?${qs.toString()}`,
  )
}

export function lookupAuthorByName(name: string): Promise<Author> {
  return api.get<Author>(`/authors/lookup?name=${encodeURIComponent(name)}`)
}

// ── Reading Status ──

export interface ReadingQueueResponse {
  reading: Publication[]
  done: Publication[]
  excluded: Publication[]
}

/** A single actionable reason why a paper is in the "Needs Attention" list.
 *  `code` is a stable enum the UI switches on for icons / button copy;
 *  `label` is the human-readable description; `action` is the suggested
 *  fix verb (or null when there's no canonical action). */
export interface AttentionReason {
  code: 'enrichment_stuck' | 'no_identifier' | 'no_abstract' | 'no_authors'
  label: string
  /** Concrete second-line context — actual failing field value, status
   *  string, or measured length. Renders muted under `label` so the user
   *  knows *what* is wrong (e.g. "Resolution status: not_openalex_resolved",
   *  "Missing: DOI + OpenAlex ID", "Abstract is only 8 chars"). */
  detail?: string | null
  action: 'rerun_enrichment' | 'find_identifier' | null
}

/** A paper in the Needs Attention list, augmented with the per-row
 *  attention_reasons array so the UI can render WHY each paper is
 *  flagged + an actionable fix verb. */
export interface NeedsAttentionPaper extends Publication {
  attention_reasons: AttentionReason[]
}

export interface LibraryWorkflowSummary {
  summary: {
    total_library: number
    avg_rating: number
    reading_count: number
    done_count: number
    excluded_count: number
    reading_list_count?: number
    collections_total: number
    uncollected_count: number
  }
  acquisition: {
    from_feed: number
    from_discovery: number
    from_import: number
    from_manual_or_other: number
  }
  source_mix: Array<{ source: string; count: number }>
  reading_mix: Array<{ status: string; count: number }>
  recent_additions: Publication[]
  next_up: Publication[]
  /** Library papers with concrete metadata gaps (no canonical identifier,
   *  missing abstract / authors, or OpenAlex enrichment stuck). Each
   *  paper carries its own `attention_reasons` array so the UI can show
   *  WHY it needs attention and offer an action button. */
  needs_attention: NeedsAttentionPaper[]
  needs_attention_count: number
  health?: {
    collection_coverage_pct: number
    tag_coverage_pct: number
    topic_coverage_pct: number
    rated_pct: number
    cleanup_flags: {
      uncollected: number
      untagged: number
      untopiced: number
    }
  }
  cleanup_guidance?: string[]
  structure?: {
    top_collections: Array<{ name: string; count: number }>
    top_tags: Array<{ name: string; count: number }>
    top_topics: Array<{ term: string; count: number }>
  }
}

export function updateReadingStatus(
  paperId: string,
  readingStatus: 'reading' | 'done' | 'excluded' | null
): Promise<Publication> {
  return api.patch<Publication>(`/library/papers/${paperId}/reading-status`, {
    reading_status: readingStatus,
  })
}

export function getReadingQueue(): Promise<ReadingQueueResponse> {
  return api.get<ReadingQueueResponse>('/library/reading-queue')
}

export function getLibraryWorkflowSummary(): Promise<LibraryWorkflowSummary> {
  return api.get<LibraryWorkflowSummary>('/library/workflow-summary')
}

export function queueAuthorHistoryBackfill(authorId: string): Promise<{ status?: string; job_id?: string; message?: string }> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/history-backfill`)
}

/**
 * Hydrate a single paper by id. Used by deep links (e.g. global search →
 * `#/library?paper=<id>`) where the caller only has the id and needs a full
 * `Publication` to open `PaperDetailPanel`. Hits the same `/papers/{id}/details`
 * the panel itself reads (the response is a superset of `Publication`).
 */
export function getPaperById(paperId: string): Promise<Publication> {
  return api.get<Publication>(`/papers/${encodeURIComponent(paperId)}/details`)
}

/** Result of promoting a merged duplicate / component back to standalone. */
export interface DetachPaperResult {
  detached: boolean
  was_duplicate: boolean
  was_component: boolean
}

/**
 * Promote a merged duplicate / part-of component back to a standalone paper —
 * the "Not a duplicate" / "Not a child" action in the paper detail popup. Clears
 * canonical_paper_id (duplicate twin) and parent_paper_id + component_type
 * (component) so the row is a first-class paper again.
 */
export function detachPaper(paperId: string): Promise<DetachPaperResult> {
  return api.post<DetachPaperResult>(`/papers/${encodeURIComponent(paperId)}/detach`, {})
}

/** Take back a split, so a repair may join the two again. */
export function removeKeptSeparate(paperId: string, otherId: string): Promise<{ removed: boolean }> {
  return api.delete<{ removed: boolean }>(
    `/papers/${encodeURIComponent(paperId)}/kept-separate/${encodeURIComponent(otherId)}`,
  )
}

/** The user says these two rows are one work. */
export function joinPapers(paperId: string, otherId: string): Promise<{ joined: boolean; root_id: string }> {
  return api.post(`/papers/${encodeURIComponent(paperId)}/same-as`, { other_id: otherId })
}

export interface AuthorMerge {
  id: string
  alt_author_id: string | null
  alt_openalex_id: string | null
  alt_name: string | null
  papers_moved: number
  merged_at: string
  undone_at: string | null
}

export function listAuthorMerges(authorId: string): Promise<{ merges: AuthorMerge[] }> {
  return api.get<{ merges: AuthorMerge[] }>(`/authors/${encodeURIComponent(authorId)}/merges`)
}

export function undoAuthorMerge(mergeId: string): Promise<{ papers_returned: number }> {
  return api.post(`/authors/merges/${encodeURIComponent(mergeId)}/undo`, {})
}

export function listPapers(params?: {
  scope?: 'all' | 'library' | 'background' | 'followed_corpus'
  status?: 'tracked' | 'library' | 'dismissed' | 'removed'
  addedFrom?: string
  openalexResolutionStatus?: string
  hasTopics?: boolean
  hasTags?: boolean
  authorId?: string
  search?: string
  year?: number
  minYear?: number
  maxYear?: number
  minCitations?: number
  order?: 'citations' | 'recent' | 'title' | 'rating' | 'authors' | 'journal' | 'status' | 'added_at'
  orderDir?: 'asc' | 'desc'
  limit?: number
  offset?: number
}): Promise<Publication[]> {
  const qs = new URLSearchParams()
  if (params?.scope) qs.set('scope', params.scope)
  if (params?.status) qs.set('status', params.status)
  if (params?.addedFrom) qs.set('added_from', params.addedFrom)
  if (params?.openalexResolutionStatus) qs.set('openalex_resolution_status', params.openalexResolutionStatus)
  if (params?.hasTopics != null) qs.set('has_topics', String(params.hasTopics))
  if (params?.hasTags != null) qs.set('has_tags', String(params.hasTags))
  if (params?.authorId) qs.set('author_id', params.authorId)
  if (params?.search) qs.set('search', params.search)
  if (params?.year != null) qs.set('year', String(params.year))
  if (params?.minYear != null) qs.set('min_year', String(params.minYear))
  if (params?.maxYear != null) qs.set('max_year', String(params.maxYear))
  if (params?.minCitations != null) qs.set('min_citations', String(params.minCitations))
  if (params?.order) qs.set('order', params.order)
  if (params?.orderDir) qs.set('order_dir', params.orderDir)
  if (params?.limit != null) qs.set('limit', String(params.limit))
  if (params?.offset != null) qs.set('offset', String(params.offset))
  const q = qs.toString()
  return api.get<Publication[]>(`/papers${q ? `?${q}` : ''}`)
}

// ── Global Search ──

export interface SearchResult {
  id: string
  name: string
  type: 'paper' | 'author' | 'collection' | 'topic'
  url: string
  subtitle?: string
  status?: string
}

export interface GlobalSearchResponse {
  papers: SearchResult[]
  authors: SearchResult[]
  collections: SearchResult[]
  topics: SearchResult[]
}

export function globalSearch(query: string): Promise<GlobalSearchResponse> {
  return api.get<GlobalSearchResponse>(`/search?q=${encodeURIComponent(query)}`)
}

export interface FeedInboxPaper {
  id: string
  title: string
  authors?: string | null
  year?: number | null
  journal?: string | null
  abstract?: string | null
  url?: string | null
  doi?: string | null
  publication_date?: string | null
  status?: string
  rating?: number
  notes?: string | null
  added_at?: string | null
  added_from?: string | null
  reading_status?: string | null
  openalex_id?: string | null
  cited_by_count?: number
  tldr?: string | null
  influential_citation_count?: number
}

export interface FeedMatchedMonitor {
  monitor_id?: string | null
  monitor_type?: 'author' | 'query' | 'topic' | 'venue' | 'preprint' | 'branch' | string | null
  monitor_label?: string | null
}

export type FeedItemStatus = 'new' | 'add' | 'like' | 'love' | 'dislike' | 'dismissed'
export type FeedAction = 'add' | 'like' | 'love' | 'dislike' | 'dismiss'

export interface FeedInboxItem {
  id: string
  paper_id: string
  author_id: string
  author_name?: string | null
  matched_author_ids?: string[]
  matched_authors?: string[]
  matched_monitors?: FeedMatchedMonitor[]
  monitor_id?: string | null
  monitor_type?: 'author' | 'query' | 'topic' | 'venue' | 'preprint' | 'branch' | string | null
  monitor_label?: string | null
  fetched_at: string
  status: FeedItemStatus
  is_new?: boolean
  signal_value: number
  score_breakdown?: ScoreBreakdown | null
  paper?: FeedInboxPaper | null
}

export interface FeedMonitor {
  id: string
  monitor_type: 'author' | 'query' | 'topic' | 'venue' | 'preprint' | 'branch' | string
  monitor_key: string
  label: string
  enabled: boolean
  author_id?: string | null
  author_name?: string | null
  openalex_id?: string | null
  scholar_id?: string | null
  orcid?: string | null
  config?: Record<string, unknown> | null
  position?: number
  created_at?: string | null
  updated_at?: string | null
  last_checked_at?: string | null
  last_success_at?: string | null
  last_status?: string | null
  last_error?: string | null
  last_result?: Record<string, unknown> | null
  health: 'ready' | 'degraded' | 'disabled' | string
  health_reason?: string | null
}

// ── Discovery types ──

/** One measured input to a ranking family.
 *
 *  `role` mirrors the backend combinator: `sum` adds its weighted value,
 *  `max` competes inside `group` (only the winner is paid), `penalty`
 *  subtracts its weight times what its value exceeds the family's reward
 *  reading. `available: false` means NOT MEASURED — never "measured zero". */
export interface ScoreAtom {
  key: string
  label: string
  value: number
  weight: number
  role: 'sum' | 'max' | 'penalty'
  group: string | null
  available: boolean
  /** Did this atom's value actually reach the score?
   *
   *  Grouped (`max`-role) atoms share one payment, and how the group settles it
   *  is the family's decision: some groups pay only their strongest member
   *  (several views of one fact), others pay every measured member
   *  sub-additively (different facts corroborating each other). The backend
   *  publishes the answer rather than leaving the UI to re-derive a rule that
   *  now varies per group. Absent on rows from an older ranker. */
  counted?: boolean
}

/** One ranking family: `points` is its exact contribution to the final score. */
export interface ScoreFamily {
  key: string
  label: string
  description: string
  value: number
  weight: number
  points: number
  /** False when this family could not be measured for this paper. */
  available: boolean
  /** True when `value` is the corpus prior rather than an observation. */
  imputed?: boolean
  /** What this family scores on a typical paper. */
  prior_mean?: number
  atoms: ScoreAtom[]
}

/** One signed input to a post-family adjustment.
 *
 *  `value` is the head's signed reading in [-1, 1], `weight` the points
 *  ceiling from Settings, and `points = weight × value`. `available: false`
 *  means NOT MEASURED — never "measured zero". */
export interface ScoreAdjustmentAtom {
  key: string
  label: string
  description: string
  value: number
  weight: number
  points: number
  available: boolean
}

/** A bounded, SIGNED post-family adjustment in score points.
 *
 *  One row exists: `retraction` (points ≤ 0, no atoms)
 *  (either sign — the Lab heads can lift a paper as well as sink it; its
 *  atoms are the region and utility heads). `atoms` is optional only because
 *  rows persisted by older rankers lack it; current rows always carry it. */
export interface ScoreAdjustment {
  key: string
  label: string
  description: string
  points: number
  available: boolean
  atoms?: ScoreAdjustmentAtom[]
}

/** The complete, closed decomposition of a paper's score.
 *
 *  Invariant guaranteed by the backend (`ranker.repaired_prior_score`):
 *
 *      Σ families.points + Σ adjustments.points + clipped === final_score
 *
 *  Everything that moves the score is here, and nothing that does not. */
export interface ScoreExplanation {
  ranker_version: string
  final_score: number
  /** What a paper that is average on every family scores under the same
   *  weights — the point `final_score` should be read against. The scale is
   *  0–100 but "average" is not 50: at the shipped weights it is about 60.
   *  Absent on rows persisted by an older ranker. */
  reference_score?: number
  families: ScoreFamily[]
  adjustments: ScoreAdjustment[]
  /** Correction applied when the raw total left the 0..100 band. */
  clipped: number
}

/** One measured signal. A measurement only — what it is WORTH is decided by
 *  the ranking families in `ScoreBreakdown.explanation`, never here. */
export interface ScoreSignalDetail {
  value: number
}

export interface ScoreBreakdown {
  /** The score decomposition. Present on everything ranked by the current
   *  ranker; absent only on rows persisted by an older one. */
  explanation?: ScoreExplanation
  final_score?: number
  ranker_version?: string
  source_relevance?: ScoreSignalDetail
  topic_score?: ScoreSignalDetail
  text_similarity?: ScoreSignalDetail
  author_affinity?: ScoreSignalDetail
  journal_affinity?: ScoreSignalDetail
  recency_boost?: ScoreSignalDetail
  citation_quality?: ScoreSignalDetail
  feedback_adj?: ScoreSignalDetail
  preference_affinity?: ScoreSignalDetail
  source_type?: string
  source_key?: string
  text_similarity_mode?: 'none' | 'semantic' | 'lexical' | 'hybrid'
  semantic_similarity_raw?: number
  lexical_similarity_raw?: number
  topic_match_mode?: 'none' | 'semantic' | 'keyword'
  /** Retrieval evidence — why the paper surfaced, not what it scored. */
  provenance?: {
    specter_cosine?: number | null
    lexical_similarity?: number | null
    negative_hit?: number | null
    shared_authors_count?: number | null
    shared_authors_sample?: string | null
  }
  matched_query?: string
  branch_core_topics?: string[]
  branch_explore_topics?: string[]
  coupling_count?: number
  coupling_partner_title?: string
  cocitation_count?: number
  cocitation_partner_title?: string
  projected_feedback_raw?: number
}

export interface Recommendation {
  id: string
  source_type: string
  source_key: string
  source_label?: string
  /** Source bucket for a sampled feedback-learning candidate. */
  source_bucket?: 'suggestion' | 'library' | 'corpus'
  source_api?: string | null
  paper_id?: string
  lens_id?: string
  branch_id?: string | null
  branch_label?: string | null
  branch_mode?: string | null
  recommended_title: string
  recommended_authors?: string
  recommended_abstract?: string
  recommended_url?: string
  recommended_doi?: string
  recommended_year?: number | null
  recommended_journal?: string
  score: number
  score_breakdown?: ScoreBreakdown | null
  seen: boolean
  liked: boolean
  dismissed: boolean
  created_at: string
}

export interface Lens {
  id: string
  name: string
  /** Set on create when this collection already had its lens. */
  already_existed?: boolean
  context_type: 'library_global' | 'collection' | 'topic_keyword' | 'tag'
  context_config?: Record<string, unknown> | null
  weights?: Record<string, number> | null
  branch_controls?: {
    temperature?: number | null
    resolution?: number | null
    pinned?: string[]
    muted?: string[]
    boosted?: string[]
    custom_directions?: CustomDirection[]
  } | null
  created_at: string
  last_refreshed_at?: string | null
  is_active: boolean
  position?: number
  recommendation_count: number
  last_suggestion_set_id?: string | null
  last_ranker_version?: string | null
  last_retrieval_summary?: Record<string, unknown> | null
}

export interface LensRecommendation {
  id: string
  suggestion_set_id?: string | null
  lens_id?: string | null
  paper_id: string
  rank?: number | null
  score: number
  /** Already a saved Library paper — only appears for a collection lens,
   *  meaning "in the Library but not in this lens's collection". */
  in_library?: boolean
  score_breakdown?: ScoreBreakdown | null
  /** HISTORY, not state: what was done to this row and when. Only an undo of
   *  a save clears it; removing from the Library, leaving the reading list or
   *  marking it done elsewhere leave it stamped. Read live membership /
   *  reading state from `paper.status` and `paper.reading_status`. */
  user_action?: string | null
  action_at?: string | null
  source_type?: string | null
  source_api?: string | null
  source_key?: string | null
  branch_id?: string | null
  branch_label?: string | null
  branch_mode?: string | null
  created_at: string
  is_new?: boolean
  paper?: Publication | null
}

export interface DiscoveryImpression {
  recommendation_id: string
  position: number
  surface: 'discovery_card' | 'discovery_compact'
  sort_mode: 'relevance' | 'recent' | 'custom'
}

/** A Feed card that was seen: its paper leaves Feed New. */
export interface FeedImpression {
  feed_item_id: string
  position: number
  surface: 'feed_card'
}

export interface LensBranchSeedSample {
  paper_id?: string | null
  title: string
  year?: number | null
  rating: number
}

export interface LensBranchItem {
  id: string
  label: string
  seed_count: number
  branch_score: number
  core_topics: string[]
  explore_topics: string[]
  direction_hint?: string | null
  sample_papers: LensBranchSeedSample[]
  control_state?: 'normal' | 'pinned' | 'boosted' | 'muted' | null
  is_pinned?: boolean
  is_boosted?: boolean
  is_muted?: boolean
  is_active?: boolean
  recommendation_count?: number
  avg_score?: number
  positive_rate?: number
  dismiss_rate?: number
  engagement_rate?: number
  unseen?: number
  unique_sources?: number
  auto_weight?: number
  auto_weight_reason?: string | null
}

export interface BranchLineage {
  continued: string[]
  retired: { id: string; reason: string; successor_ids: string[] }[]
  controls_carried: Record<string, string>
  controls_dropped: { id: string; control: string }[]
}

export interface BranchStructure {
  revision: number | null
  built_at: string | null
  trigger: string | null
  seed_count_at_build: number | null
  /** Set when this plan reclusters; 'resolution' is a preview of a rebuild. */
  rebuild_reason: string | null
  lineage: BranchLineage | null
  joined: number
  left: number
  misfit: number
  turnover: number
  misfit_share: number
  rebuild_recommended: boolean
}

export interface RetiredBranch {
  id: string
  label: string
  reason: string
  successor_ids: string[]
  retired_at: string
  control_state: string | null
}

/** How far one branch got in a refresh (`retrieval_summary.branch_coverage`). */
export interface BranchCoverage {
  branch_id: string
  label?: string | null
  state: 'active' | 'probing' | 'muted'
  seed_count: number
  retrieved: number
  attributed: number
  eligible: number
  cards: number
  floor_cards: number
  /** The stage that lost the branch; null when it has a card. */
  reason: string | null
}

export interface LensBranchPreview {
  lens_id: string
  lens_name?: string | null
  context_type: Lens['context_type']
  seed_count: number
  temperature: number
  resolution?: number
  generated_at: string
  structure: BranchStructure | null
  retired_branches: RetiredBranch[]
  branches: LensBranchItem[]
}

// ── Discovery Settings types ──

export interface DiscoveryWeights {
  source_relevance: number
  topic_score: number
  text_similarity: number
  author_affinity: number
  journal_affinity: number
  recency_boost: number
  citation_quality: number
  feedback_adj: number
  preference_affinity: number
}

export interface DiscoveryLimits {
  min_score: number
  max_candidates_per_strategy: number
  recency_window_years: number
}

export interface DiscoverySchedule {
  refresh_enabled: boolean
  refresh_interval_hours: number
  graph_maintenance_interval_hours: number
}

export interface DiscoveryCache {
  similarity_ttl_hours: number
}

export interface DiscoverySourcePolicy {
  enabled: boolean
}

export interface DiscoverySources {
  openalex: DiscoverySourcePolicy
  semantic_scholar: DiscoverySourcePolicy
  crossref: DiscoverySourcePolicy
  arxiv: DiscoverySourcePolicy
  biorxiv: DiscoverySourcePolicy
  europe_pmc: DiscoverySourcePolicy
}

export interface DiscoveryBranchSettings {
  max_clusters: number
  max_active_for_retrieval: number
}

export interface DiscoveryMonitorDefaults {
  author_per_refresh: number
  search_limit: number
  search_temperature: number
  recency_years: number
  include_preprints: boolean
  semantic_scholar_bulk: boolean
}

export interface DiscoverySettings {
  weights: DiscoveryWeights
  limits: DiscoveryLimits
  schedule: DiscoverySchedule
  cache: DiscoveryCache
  sources: DiscoverySources
  branches: DiscoveryBranchSettings
  monitor_defaults: DiscoveryMonitorDefaults
  embedding_model: string
  recommendation_mode?: string
  /** What the ranker actually uses: sliders rescaled to sum to 1 with the
   *  mode's multipliers applied, keyed by ranking FAMILY (`text_similarity`
   *  drives both `semantic` and `lexical`). Read-only; ignored on save. */
  effective_weights?: Record<string, number>
  /** What an all-average paper scores under these weights. */
  reference_score?: number
}

// ── Insights types ──

export interface InsightsData {
  summary: {
    total_publications: number
    total_citations: number
    total_authors: number
    total_countries: number
    total_topics: number
    total_institutions: number
    avg_citations_per_paper: number
    /** Outlier-robust companion to the mean (a few mega-cited papers skew the mean). */
    median_citations_per_paper: number
    avg_papers_per_author: number
  }
  publications_by_year: Array<{
    year: number
    count: number
    citations: number
    avg_citations: number
    /** Outlier-robust centre — the timeline's default line. */
    median_citations?: number
    /** Papers that year inside the library-wide top citation decile. */
    seminal_count?: number
    top_paper_id?: string
    top_paper_title?: string
    top_paper_citations?: number
  }>
  /** The library's OWN cluster labels (c-TF-IDF over scope='library'), which
   *  replace the OpenAlex taxonomy as the Overview's "topics" (47-E). */
  cluster_topics?: Array<{
    cluster_id: number
    term: string
    count: number
    avg_citations: number
  }>
  countries: Array<{ country_code: string; count: number }>
  top_institutions: Array<{
    institution_name: string
    country_code: string
    count: number
  }>
  top_topics: Array<{
    term: string
    count: number
    avg_citations: number
  }>
  top_journals: Array<{
    journal: string
    count: number
    citations: number
    avg_citations: number
  }>
  authors: Array<{
    id: string
    name: string
    papers: number
    citations: number
    h_index: number
    top_topic: string | null
  }>
  recommendations: {
    total: number
    seen: number
    liked: number
    dismissed: number
    engagement_rate: number
    by_lens?: Array<{
      lens_id: string
      count: number
      avg_score?: number
    }>
    by_source_type: Array<{
      source_type: string
      count: number
      avg_score: number
    }>
  }
  embeddings: {
    total_vectors: number
    model: string
    coverage_pct: number
  }
  library: {
    total_saved: number
    avg_rating: number
    total_collections: number
    total_followed_authors: number
  }
  // Stale-while-revalidate envelope flags. Backed by the materialised-view
  // layer (alma.application.materialized_views): when the underlying data
  // changes, the next GET enqueues a background rebuild and returns the
  // prior payload with `stale: true`. The page can show a "Refreshing…"
  // hint without blocking on recomputation.
  stale?: boolean
  rebuilding?: boolean
  computed_at?: string | null
}

export interface InsightsDiagnostics {
  generated_at?: string | null
  feed: {
    summary: {
      total_monitors: number
      ready_monitors: number
      degraded_monitors: number
      disabled_monitors: number
      author_monitors: number
      topic_monitors: number
      query_monitors: number
    }
    monitors: Array<{
      id: string
      label: string
      monitor_type: string
      author_id?: string | null
      author_name?: string | null
      health: string
      health_reason?: string | null
      last_checked_at?: string | null
      last_success_at?: string | null
      last_status?: string | null
      last_error?: string | null
      papers_found: number
      items_created: number
      yield_rate?: number | null
    }>
    recent_refreshes: Array<{
      job_id: string
      status: string
      finished_at?: string | null
      items_created: number
      papers_found: number
      monitors_total: number
      monitors_degraded: number
    }>
    scorecards?: Array<{
      id: string
      label: string
      score: number
      status: string
      summary: string
      detail: string
    }>
  }
  discovery: {
    summary: {
      total: number
      active_unseen: number
    }
    source_quality: Array<{
      source_type: string
      source_api: string
      count: number
      avg_score: number
      liked: number
      dismissed: number
      seen: number
      engagement_rate: number
    }>
    branch_quality: Array<{
      branch_id?: string | null
      branch_label: string
      count: number
      avg_score: number
      liked: number
      saved: number
      dismissed: number
      unseen: number
      engagement_rate: number
      positive_rate: number
      dismiss_rate: number
      recent_share: number
      dominant_mode: 'core' | 'explore' | string
      core_count: number
      explore_count: number
      unique_sources: number
      source_mix: Array<{
        source_type: string
        count: number
      }>
      quality_state: 'strong' | 'cool' | 'underexplored' | 'narrow' | 'monitor' | string
      tuning_hint: string
    }>
    branch_trends: Array<{
      branch_id?: string | null
      branch_label: string
      recent_7d_total: number
      prior_7d_total: number
      recent_7d_positive_rate: number
      prior_7d_positive_rate: number
      delta_positive_rate: number
      daily: Array<{
        date: string
        total: number
        positive: number
        dismissed: number
        positive_rate: number
      }>
    }>
    cold_start_topic_validation?: {
      total_runs: number
      validated_runs: number
      state_counts: Record<string, number>
      recent: Array<{
        lens_id: string
        lens_name: string
        created_at: string
        state: string
        seed_count: number
        external_results: number
        query?: string | null
      }>
    }
    source_diagnostics: Array<{
      source: string
      operations: number
      requests: number
      ok: number
      http_errors: number
      transport_errors: number
      retries: number
      avg_latency_ms: number
      status_counts: Record<string, number>
      top_endpoints: Array<{ path: string; count: number }>
      last_error?: string | null
      // Op timestamps bounding this source's window; last_error_at is the
      // newest op in which the source had errors (staleness signal).
      first_seen?: string | null
      last_seen?: string | null
      last_error_at?: string | null
    }>
    openalex_usage: {
      refreshes: number
      request_count: number
      retry_count: number
      rate_limited_events: number
      calls_saved_by_cache: number
      credits_used: number
      credits_remaining?: number | null
    }
    recent_refreshes: Array<{
      job_id: string
      status: string
      finished_at?: string | null
      new_recommendations: number
      total_recommendations: number
    }>
    scorecards?: Array<{
      id: string
      label: string
      score: number
      status: string
      summary: string
      detail: string
    }>
  }
  library: {
    workflow: {
      total_library: number
      reading_count: number
      done_count: number
      excluded_count: number
    }
    scorecards?: Array<{
      id: string
      label: string
      score: number
      status: string
      summary: string
      detail: string
    }>
  }
  authors: {
    summary: {
      total_rows: number
      tracked_authors: number
      provenance_only_authors: number
      ready_tracked: number
      degraded_tracked: number
      disabled_tracked: number
      bridge_gap_count: number
      background_corpus_papers?: number
      fresh_backfills?: number
      running_backfills?: number
      pending_backfills?: number
      stale_backfills?: number
      thin_backfills?: number
      failed_backfills?: number
      unverified_backfills?: number
    }
    degraded: Array<{
      author_id?: string | null
      author_name?: string | null
      health_reason?: string | null
      last_error?: string | null
      last_checked_at?: string | null
    }>
    suggestions: Array<{
      key: string
      name: string
      suggestion_type: string
      score: number
      shared_followed_count: number
      negative_signal: number
    }>
    corpus_health?: Array<{
      author_id?: string | null
      author_name?: string | null
      state: string
      detail?: string | null
      background_publications: number
      coverage_ratio?: number | null
      last_success_at?: string | null
    }>
  }
  feedback_learning: {
    summary: {
      total_interactions: number
      week_interactions: number
      topic_coverage: number
      source_diversity_7d: number
      recommendation_engagement_rate: number
      background_corpus_papers?: number
      background_corpus_authors?: number
    }
    top_topics: Array<{ name?: string; topic?: string; score?: number; weight?: number; count?: number }>
    top_authors: Array<{ name?: string; author?: string; score?: number; weight?: number; count?: number }>
    next_actions: string[]
  }
  ai: {
    summary: {
      total_papers: number
      embeddings_ready: boolean
      embedding_provider: string
      embedding_model: string
      dominant_embedding_dimension: number
      embedding_dimension_variants: number
      embedding_coverage_pct: number
      missing_embeddings: number
      stale_embeddings: number
      up_to_date_embeddings: number
      recent_recommendations_analyzed: number
      hybrid_text_rate: number
      semantic_only_rate: number
      lexical_only_rate: number
      embedding_candidate_ready_rate: number
      low_similarity_rate: number
      compressed_similarity_rate: number
      avg_text_similarity: number
      avg_semantic_raw: number
      avg_semantic_support_raw: number
      avg_lexical_raw: number
      avg_lexical_term_raw: number
    }
    mode_breakdown: Record<string, number>
    capabilities: Array<{
      id: string
      label: string
      enabled: boolean
      ready: boolean
      usage_rate?: number | null
    }>
    recommendations: Array<{
      id: string
      label: string
      detail: string
      severity: string
    }>
  }
  operational: {
    summary: {
      issues_total: number
      critical_count: number
      warning_count: number
      healthy_checks: number
      embeddings_ready: boolean
      degraded_monitors: number
      disabled_sources: number
      misconfigured_channels: number
      recent_failed_operations_24h: number
    }
    states: Array<{
      id: string
      label: string
      severity: 'critical' | 'warning' | 'info' | string
      detail: string
      page?: string
      params?: Record<string, string>
      /** Set on a check an add-on reports. */
      addon?: string
      href?: string
      targets?: Array<{
        id: string
        label: string
        kind: 'author' | 'monitor' | 'source' | 'plugin' | string
        action: 'repair_author' | 'backfill_author' | 'refresh_monitor' | 'enable_source' | 'test_plugin' | 'compute_embeddings' | 'compute_stale_embeddings' | 'clear_similarity_cache' | string
        author_id?: string | null
        monitor_id?: string | null
        source?: string | null
        plugin_name?: string | null
      }>
    }>
    plugins: Array<{
      name: string
      display_name: string
      /** Directions this channel supports: 'send' and/or 'receive'. */
      capabilities?: string[]
      is_configured: boolean
      can_send?: boolean
      can_receive?: boolean
      /** Configured, but a direction it supports cannot run (e.g. a Slack
       *  token with no channel to post into). */
      half_configured?: boolean
      is_healthy?: boolean | null
    }>
    disabled_sources: string[]
    /** The last-24h failed operations themselves (capped, newest first) —
     *  the Activity tab names each failure instead of dead-ending on the
     *  `recent_failed_operations_24h` count. */
    failed_operations?: Array<{
      job_id: string
      operation_key: string
      message?: string | null
      error?: string | null
      trigger_source?: string | null
      finished_at?: string | null
      /** Chronological tail of the run's step log — the recorded WHY. */
      log_tail?: Array<{
        timestamp?: string | null
        level?: string | null
        step?: string | null
        message: string
      }>
    }>
  }
  trends: {
    window_days: number
    feed_refresh_daily: Array<{
      date: string
      runs: number
      items_created: number
      papers_found: number
    }>
    discovery_refresh_daily: Array<{
      date: string
      runs: number
      new_recommendations: number
      total_recommendations: number
    }>
    recommendation_actions_daily: Array<{
      date: string
      seen: number
      liked: number
      dismissed: number
      saved: number
    }>
    author_follows_daily?: Array<{
      date: string
      follows: number
    }>
    feedback_learning_daily?: Array<{
      date: string
      interactions: number
      feed_actions: number
      topic_tunes: number
      ratings: number
    }>
  }
  evaluation: {
    scorecards: Array<{
      id: string
      label: string
      // I-23/I-26: score is null for an "insufficient_data" card (empty
      // population) or an "observed" measures-only card (e.g. AI Retrieval
      // Quality, which reports `measures` instead of a single composite grade).
      score: number | null
      // 'good' | 'attention' | 'critical' | 'insufficient_data' | 'observed'
      status: string
      summary: string
      detail: string
      sample_size?: number
      measures?: Array<{
        key: string
        label: string
        value: number
        unit: string
        sample_size: number
        sufficient: boolean
        detail: string
      }>
    }>
    recommended_actions: Array<{
      id: string
      title: string
      detail: string
      page: string
      params?: Record<string, string>
      priority: 'high' | 'medium' | 'low' | string
    }>
  }
}

// ── Library Management types ──

export interface DbInfo {
  path: string
  size_bytes: number
  authors_count?: number
  publications_count?: number
  topics_count?: number
  institutions_count?: number
}

export interface BackupInfo {
  name: string
  created_at: string
  size_bytes: number
}

export interface LibraryInfo {
  database: DbInfo
  backups: BackupInfo[]
}

// ── AI types ──

export interface LocalModelInfo {
  key: string
  display_name: string
  description: string
  dimension: number
  hf_id: string
}

export interface AIProviderInfo {
  /** Set when this provider needs a key; Settings then asks for one. */
  name: string
  display_name?: string
  model_display_name?: string
  provider_type?: string
  icon?: string
  description?: string
  canonical_model?: string
  dimension: number
  available: boolean
  active: boolean
  reason?: string
  local_models?: LocalModelInfo[]
  selected_model?: string
  /** Where the loaded model runs; null until the first vector is computed in this process. */
  device?: 'cuda' | 'cpu' | null
  /** The encoder local vectors are computed with (e.g. `specter2-onnx-fp32`); null when it cannot run here. */
  encoder?: string | null
}

export function getInsightsDiagnostics(): Promise<InsightsDiagnostics | null> {
  return api.get<InsightsDiagnostics | null>('/insights/diagnostics')
}

// ── Per-section diagnostics endpoints ────────────────────────────────────
//
// The Diagnostics tab is split into eight cached sections on the
// backend (see `alma.api.routes.insights_diagnostics`). Each section
// is a fingerprint-based materialised view: a cache hit returns in
// ~1 ms, and the SWR envelope adds `stale` / `rebuilding` /
// `computed_at` so the UI can show a "Refreshing…" indicator while a
// background rebuild completes.
//
// The legacy `getInsightsDiagnostics()` is kept for callers that still
// want the full payload at once (Settings → Operational status,
// Alerts → automation chips). The Diagnostics tab itself uses these
// section fetchers so each card streams in independently with its
// own skeleton.

export const DIAGNOSTICS_SECTION_KEYS = [
  'feed',
  'discovery',
  'ai',
  'authors',
  'feedback',
  'operational',
  'evaluation',
] as const

export type DiagnosticsSectionKey = (typeof DIAGNOSTICS_SECTION_KEYS)[number]

/** SWR metadata appended to every section payload by the MV layer. */
export type DiagnosticsSectionMeta = {
  stale?: boolean
  rebuilding?: boolean
  computed_at?: string | null
}

export type DiagnosticsFeedSection = DiagnosticsSectionMeta & {
  summary: InsightsDiagnostics['feed']['summary']
  monitors: InsightsDiagnostics['feed']['monitors']
  recent_refreshes: InsightsDiagnostics['feed']['recent_refreshes']
  feed_refresh_trend: InsightsDiagnostics['trends']['feed_refresh_daily']
}

export type DiagnosticsDiscoverySection = DiagnosticsSectionMeta & {
  summary: InsightsDiagnostics['discovery']['summary']
  source_quality: InsightsDiagnostics['discovery']['source_quality']
  branch_quality: InsightsDiagnostics['discovery']['branch_quality']
  branch_trends: InsightsDiagnostics['discovery']['branch_trends']
  cold_start_topic_validation?: InsightsDiagnostics['discovery']['cold_start_topic_validation']
  source_diagnostics: InsightsDiagnostics['discovery']['source_diagnostics']
  openalex_usage: InsightsDiagnostics['discovery']['openalex_usage']
  recent_refreshes: InsightsDiagnostics['discovery']['recent_refreshes']
  discovery_refresh_trend: InsightsDiagnostics['trends']['discovery_refresh_daily']
  recommendation_action_trend: InsightsDiagnostics['trends']['recommendation_actions_daily']
}

export type DiagnosticsAiSection = DiagnosticsSectionMeta & InsightsDiagnostics['ai']

export type DiagnosticsAuthorsSection = DiagnosticsSectionMeta & {
  summary: InsightsDiagnostics['authors']['summary']
  degraded: InsightsDiagnostics['authors']['degraded']
  suggestions: InsightsDiagnostics['authors']['suggestions']
  corpus_health?: InsightsDiagnostics['authors']['corpus_health']
  author_follow_trend: NonNullable<InsightsDiagnostics['trends']['author_follows_daily']>
  // Identity-resolution attention rows (consumed by Health System-status
  // popups, cast to IdentityRow at the call site). Optional: absent on older
  // section payloads.
  identity_attention?: unknown[]
}

export type DiagnosticsFeedbackSection = DiagnosticsSectionMeta & {
  summary: InsightsDiagnostics['feedback_learning']['summary']
  top_topics: InsightsDiagnostics['feedback_learning']['top_topics']
  top_authors: InsightsDiagnostics['feedback_learning']['top_authors']
  next_actions: InsightsDiagnostics['feedback_learning']['next_actions']
  feedback_learning_trend: NonNullable<InsightsDiagnostics['trends']['feedback_learning_daily']>
}

export type DiagnosticsOperationalSection =
  DiagnosticsSectionMeta & InsightsDiagnostics['operational']

export type DiagnosticsEvaluationSection = DiagnosticsSectionMeta & {
  scorecards: InsightsDiagnostics['evaluation']['scorecards']
  recommended_actions: InsightsDiagnostics['evaluation']['recommended_actions']
  library_workflow: InsightsDiagnostics['library']['workflow']
}

export type DiagnosticsSectionPayload = {
  feed: DiagnosticsFeedSection
  discovery: DiagnosticsDiscoverySection
  ai: DiagnosticsAiSection
  authors: DiagnosticsAuthorsSection
  feedback: DiagnosticsFeedbackSection
  operational: DiagnosticsOperationalSection
  evaluation: DiagnosticsEvaluationSection
}

export function getDiagnosticsSection<K extends DiagnosticsSectionKey>(
  section: K,
): Promise<DiagnosticsSectionPayload[K] | null> {
  return api.get<DiagnosticsSectionPayload[K] | null>(
    `/insights/diagnostics/sections/${section}`,
  )
}

export function refreshDiagnostics(force = false): Promise<{ job_id: string | null }> {
  return api.post(`/insights/diagnostics/refresh?force=${force}`)
}

export interface PluginSchemaProperty {
  title?: string
  description?: string
  type?: 'string' | 'number' | 'integer' | 'boolean'
  default?: unknown
  minimum?: number
  maximum?: number
  exclusiveMinimum?: number
  pattern?: string
  'x-alma-secret'?: boolean
  'x-alma-order'?: number
  'x-alma-step'?: number
  'x-alma-advanced'?: boolean
  /** Help links under the field; a `/…` url is a path on the docs site. */
  'x-alma-links'?: { label: string; url: string }[]
}

export interface PluginInfo {
  id: string
  display_name: string
  version: string
  description: string
  kind: 'integration'
  capabilities: string[]
  enabled: boolean
  configured: boolean
  can_send: boolean
  can_receive: boolean
  /** A `pdf_source` plugin that is configured to find PDFs. */
  can_fetch?: boolean
  config_schema: {
    title?: string
    properties?: Record<string, PluginSchemaProperty>
    required?: string[]
    additionalProperties?: boolean
  }
  status: Record<string, unknown>
  actions: string[]
  docs_path: string
}

export interface PluginConfigResponse {
  plugin_id: string
  config: Record<string, unknown>
}

export function listPlugins(): Promise<PluginInfo[]> {
  return api.get<PluginInfo[]>('/plugins')
}

export function getPluginConfig(pluginId: string): Promise<PluginConfigResponse> {
  return api.get<PluginConfigResponse>(`/plugins/${encodeURIComponent(pluginId)}/config`)
}

export function updatePluginConfig(
  pluginId: string,
  config: Record<string, unknown>,
): Promise<PluginConfigResponse> {
  return api.put<PluginConfigResponse>(
    `/plugins/${encodeURIComponent(pluginId)}/config`,
    config,
  )
}

export function setPluginEnabled(pluginId: string, enabled: boolean): Promise<PluginInfo> {
  return api.put<PluginInfo>(`/plugins/${encodeURIComponent(pluginId)}/enabled`, { enabled })
}

/** Backend-owned answer to "is this set, and does it work?" (`connection_status`). */
export type ConnectionState =
  | 'missing_required'
  | 'missing_optional'
  | 'unverified'
  | 'working'
  | 'failing'
  | 'checking'
  | 'cannot_check'
  | 'off'
  | 'last_used'
  | 'not_seen'

export interface ConnectionField {
  name: string
  label: string
  is_set: boolean
  required: boolean
  adds: string
}

export interface ConnectionRecord {
  id: string
  label: string
  section: string
  state: ConnectionState
  severity: string
  status_label: string
  detail: string
  action: string | null
  required: boolean
  source: 'saved' | 'environment' | null
  /** A check exists, there is a value to test, and it can run right now. */
  checkable: boolean
  checked_at: string | null
  last_worked_at: string | null
  /** When it last delivered. A passive row has nothing else to say. */
  last_used_at: string | null
  /** What in ALMa relies on it. */
  used_by: string[]
  /** One line per address a check tried (PDF sources); `severity` is lib/severity's. */
  results: { address: string; state: string; severity?: string; source?: string }[]
  fields: ConnectionField[]
}

export interface ConnectionsResponse {
  connections: ConnectionRecord[]
  sections: Record<string, { state: ConnectionState; severity: string; status_label: string }>
}

export interface ConnectionCheckResult {
  ok: boolean | null
  message: string
}

export function getConnections(): Promise<ConnectionsResponse> {
  return api.get<ConnectionsResponse>('/settings/connections')
}

/**
 * Run one real, read-only check through Activity and wait for it. `ok` is null
 * when the check got no answer, which is not a failure of the setting. A PDF
 * source's check fetches a paper through every address, at the mirrors' own
 * pace, so it can take a couple of minutes.
 */
export async function checkConnection(id: string): Promise<ConnectionCheckResult> {
  const envelope = await api.post<JobEnvelope>(
    `/settings/connections/${encodeURIComponent(id)}/check`,
  )
  return waitForJob<ConnectionCheckResult>(envelope.job_id, { timeoutMs: 180_000 })
}

// ── Paper PDFs (task 81) ──
// Every PDF operation is an Activity job: these calls return its envelope,
// and callers poll `/activity/{job_id}` (`waitForJob`). The PDF's state rides
// the paper's `/details` payload; the file itself is `GET /papers/{id}/pdf`.

export type PdfVerification = 'doi' | 'title' | 'unverified' | 'mismatch'

export interface PaperPdfStored {
  filename: string
  sha256: string
  bytes: number
  pages: number | null
  origin: 'fetched' | 'uploaded' | 'imported'
  verification: PdfVerification
  source_id: string | null
  source_plugin: string | null
  source_url: string | null
  version: string | null
  license: string | null
  stored_at: string
}

export interface PaperPdfAttempt {
  source_id: string
  outcome: string
  http_status: number | null
  detail: string | null
  candidate_url: string | null
  job_id: string | null
  attempted_at: string
}

export interface PaperPdfState {
  stored: PaperPdfStored | null
  file_missing: boolean
  url: string | null
  attempts: PaperPdfAttempt[]
}

/** Result of a finished `pdf.fetch` job. */
export interface PdfFetchResult {
  found: boolean
  paper_id: string
  title: string
  source?: string
  verification?: PdfVerification
  filename?: string
  tried?: string[]
}

/** Result of a finished `pdf.import` job. */
export interface PdfImportResult {
  outcome: 'imported' | 'attached' | 'already_stored' | 'unresolved'
  paper_id?: string
  title?: string
  verification?: PdfVerification
  filename?: string
  upload_id?: string
  hints?: string[]
}

/** The stored PDF, served inline (the browser's own viewer opens it). */
export function paperPdfUrl(paperId: string): string {
  return `${BASE_URL}/papers/${encodeURIComponent(paperId)}/pdf`
}

/** The paper's PDF state, read from its `/details` payload (one owner). */
export function getPaperPdfDetails(paperId: string): Promise<{ title: string; pdf: PaperPdfState }> {
  return api.get(`/papers/${encodeURIComponent(paperId)}/details`)
}

/** Every paper with a kept PDF on disk: one read for a whole page of cards. */
export function getHeldPdfIds(): Promise<{ paper_ids: string[] }> {
  return api.get('/papers/pdfs/held')
}

export function fetchPaperPdf(paperId: string): Promise<JobEnvelope> {
  return api.post<JobEnvelope>(`/papers/${encodeURIComponent(paperId)}/pdf/fetch`)
}

export function uploadPaperPdf(paperId: string, file: File): Promise<JobEnvelope> {
  const name = encodeURIComponent(file.name || 'upload.pdf')
  return api.postFile<JobEnvelope>(`/papers/${encodeURIComponent(paperId)}/pdf?filename=${name}`, file, 'application/pdf')
}

export function deletePaperPdf(paperId: string, reject = false): Promise<{ status: string; job_id: string }> {
  return api.delete(`/papers/${encodeURIComponent(paperId)}/pdf${reject ? '?reject=true' : ''}`)
}

export function importPdf(file: File): Promise<JobEnvelope> {
  const name = encodeURIComponent(file.name || 'upload.pdf')
  return api.postFile<JobEnvelope>(`/library/import/pdf?filename=${name}`, file, 'application/pdf')
}

export function retryPdfImport(uploadId: string, hint: { doi?: string; title?: string }): Promise<JobEnvelope> {
  return api.post<JobEnvelope>(`/library/import/pdf/uploads/${encodeURIComponent(uploadId)}`, hint)
}

/** A dropped PDF ALMa could not identify, kept server-side until it is retried or given up. */
export interface PendingPdfUpload {
  upload_id: string
  filename: string
  sha256: string
  bytes: number
  staged_at: string
}

/** The unresolved uploads still waiting for a DOI or title (newest first). */
export async function listPendingPdfUploads(): Promise<PendingPdfUpload[]> {
  const resp = await api.get<{ uploads: PendingPdfUpload[] }>('/library/import/pdf/uploads')
  return resp.uploads ?? []
}

/** Give up on an unresolved upload: the staged file and its sidecar go. */
export function discardPdfUpload(uploadId: string): Promise<{ status: string; upload_id: string }> {
  return api.delete(`/library/import/pdf/uploads/${encodeURIComponent(uploadId)}`)
}


export interface AuthorAlternateProfile {
  author_id: string
  openalex_id: string
  display_name: string
}

export interface AuthorNeedsAttentionRow {
  author_id: string
  author_name: string
  openalex_id?: string | null
  status: string
  method?: string | null
  confidence: number
  reason_code: string
  reason: string
  /** Concrete second-line context — which resolver step ran, with what
   *  confidence, and whether at least an OpenAlex ID exists. Renders
   *  muted under `reason` so the user understands *why* manual help is
   *  needed before clicking the action. */
  reason_detail?: string | null
  /** For `reason_code='split_profiles'`: the alternate OpenAlex
   *  profiles the user has already followed for the same canonical
   *  name. The Review-profiles dialog renders these as a list with
   *  external links + merge / not-duplicate actions. */
  alt_profiles?: AuthorAlternateProfile[]
  /** For `reason_code='merge_conflict'`: opaque conflict-row id,
   *  the disagreeing field, and both candidate values. The
   *  resolution dialog reads these to render a "pick which value
   *  is correct" prompt. */
  conflict_id?: string
  conflict_field?: string
  conflict_primary_value?: string
  conflict_alt_value?: string
  /** The author already holding that value: using it cannot succeed. */
  conflict_alt_owner?: string | null
  alt_openalex_id?: string
  /** For `reason_code='degraded_monitor'`: the feed monitor to refresh. */
  monitor_id?: string | null
  suggested_action: { code: string; label: string; hint: string }
  /** ALMa can run this row's action unattended; the rest wait for a person. */
  auto_fixable: boolean
  updated_at?: string | null
}

/** Record that these authors, who share a name, are different people. Permanent
 *  (D17): the warning and every dedup detector skip the pair from now on. */
export function rejectAuthorPair(
  authorId: string,
  altAuthorIds: string[],
): Promise<{ author_id: string; rejected: string[] }> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/not-same-person`, {
    alt_author_ids: altAuthorIds,
  })
}

/** The authors this one was marked as a different person from. */
export function listRejectedAuthors(authorId: string): Promise<{ rejected: string[] }> {
  return api.get(`/authors/${encodeURIComponent(authorId)}/not-same-person`)
}

/** Undo `rejectAuthorPair`: the pair can be merged, and may be asked about, again. */
export function undoRejectAuthorPair(authorId: string, altAuthorId: string): Promise<unknown> {
  return api.delete(
    `/authors/${encodeURIComponent(authorId)}/not-same-person/${encodeURIComponent(altAuthorId)}`,
  )
}

/** Merge alt OpenAlex profiles into a primary author. Each entry in
 *  `altAuthorIds` is an `authors.id` value (matches the
 *  `alt_profiles[].author_id` shape from /authors/needs-attention).
 *  Backend reassigns publication_authors, drops alt followed/monitor
 *  rows, soft-removes the alts, and records aliases so suggestion
 *  rail dedup never resurfaces them. */
export interface MergeProfilesResponse {
  primary_author_id: string
  primary_openalex_id: string
  alts_processed: number
  alts_skipped: number
  papers_reassigned: number
  papers_dropped_as_dup: number
  alt_openalex_ids: string[]
  alt_author_ids: string[]
}

export type AuthorMergeFieldChoice = 'primary' | 'alt'
export type AuthorMergeFieldChoices = Record<string, Record<string, AuthorMergeFieldChoice>>

export function mergeAuthorProfiles(
  primaryAuthorId: string,
  altAuthorIds: string[],
  fieldChoices?: AuthorMergeFieldChoices,
  /** OpenAlex ids with NO local `authors` row (a suggestion-rail duplicate):
   *  papers reattach + the id is recorded as an alias of the primary —
   *  no throwaway row is created server-side. */
  altOpenAlexIds?: string[],
): Promise<MergeProfilesResponse> {
  return api.post(
    `/authors/${encodeURIComponent(primaryAuthorId)}/merge-profiles`,
    {
      alt_author_ids: altAuthorIds,
      alt_openalex_ids: altOpenAlexIds ?? [],
      field_choices: fieldChoices ?? {},
    },
  )
}

/** ORCID-driven preventive alias discovery. Looks up the primary's
 *  ORCID on OpenAlex, queries every author profile sharing it, and
 *  returns the alias list so the user can review + merge. Read-only;
 *  no DB writes. Empty `aliases[]` when the primary has no ORCID or
 *  the ORCID is uniquely held. */
export interface DiscoverAliasesResponse {
  primary_author_id: string
  primary_display_name: string
  primary_openalex_id: string
  orcid: string | null
  aliases: Array<{
    openalex_id: string
    display_name: string
    institution: string
    works_count: number
    /** An active local author: merges by row, never by OpenAlex id. */
    local_author_id: string | null
    /** You said this is not the same person: it cannot be merged. */
    rejected: boolean
  }>
}

/**
 * Look for the author's split OpenAlex profiles: a background job (one per
 * author). Wait on it with `waitForAuthorLookup<DiscoverAliasesResponse>`; a
 * failed OpenAlex lookup fails the job with the reason.
 */
export function discoverAuthorAliases(authorId: string): Promise<JobEnvelope> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/discover-aliases`)
}

/** Resolve a merge-conflict row by picking primary, alt, or dismissing.
 *  Picking 'alt' overwrites the primary author's hard-identifier
 *  column (orcid / scholar_id / semantic_scholar_id) with the alt's
 *  value. */
export function resolveMergeConflict(
  conflictId: string,
  choice: 'primary' | 'alt' | 'dismiss',
): Promise<{ conflict_id: string; status: string; primary_author_id: string }> {
  return api.post(`/authors/conflicts/${encodeURIComponent(conflictId)}/resolve`, { choice })
}

/** Manual paste of authoritative identifiers — used by the
 *  Authors Needs-Attention 'Add identifier' dialog when the
 *  automatic resolver can't pick a canonical OpenAlex profile. */
export function setAuthorIdentifiers(
  authorId: string,
  body: { orcid?: string; openalex_id?: string; scholar_id?: string },
): Promise<{
  author_id: string
  openalex_id: string | null
  orcid: string | null
  scholar_id: string | null
  id_resolution_status: string
  /** THE identity job that checks the saved ids and fills the rest; wait on it with `waitForAuthorLookup`. */
  lookup: JobEnvelope | null
}> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/identifiers`, body)
}

export interface AuthorAffiliationItem {
  id: number
  source: string
  institution_name: string
  institution_openalex_id?: string | null
  institution_ror?: string | null
  role?: string | null
  is_current?: number
  confidence?: number | null
  score?: number
}

export interface AuthorAffiliationsResponse {
  author_id: string
  author_name: string
  display_affiliation: string | null
  items: AuthorAffiliationItem[]
}

/** Read-only scored affiliation evidence used to populate the picker. */
export function getAuthorAffiliations(authorId: string): Promise<AuthorAffiliationsResponse> {
  return api.get(`/authors/${encodeURIComponent(authorId)}/affiliations`)
}

/** Lock an author's display affiliation to a chosen institution (terminal
 *  resolution of the "affiliation evidence disagrees" needs-attention flag). */
export function pickAuthorAffiliation(
  authorId: string,
  body: { institution_name: string; institution_openalex_id?: string; institution_ror?: string },
): Promise<{ author_id: string; affiliation: string | null; conflict: boolean }> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/affiliation`, body)
}

/** Terminal acknowledgment: mark an author as unidentifiable so it stops
 *  surfacing in needs-attention / author-health (without inventing an id). */
export function acceptAuthorUnidentified(
  authorId: string,
): Promise<{ author_id: string; id_resolution_status: string }> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/accept-unidentified`)
}

/** Hard-delete an author: the author row, their follow, and any plain corpus
 *  paper no other author covers. Library papers and papers the user touched stay.
 *  Also records a durable "don't suggest this person again" signal, so the network
 *  rails stop re-discovering them. */
export function deleteAuthor(authorId: string): Promise<void> {
  return api.delete<void>(`/authors/${encodeURIComponent(authorId)}`)
}

/** Undo "can't identify": the author is an open identity gap again. */
export function reopenAuthorIdentity(
  authorId: string,
): Promise<{ author_id: string; id_resolution_status: string }> {
  return api.delete(`/authors/${encodeURIComponent(authorId)}/accept-unidentified`)
}

export function listAuthorsNeedsAttention(
  limit: number = 50,
): Promise<{ total: number; items: AuthorNeedsAttentionRow[] }> {
  return api.get(`/authors/needs-attention?limit=${limit}`)
}

export function clearDiscoverySimilarityCache(): Promise<{ success: boolean; deleted: number; operation?: Record<string, unknown> }> {
  return api.post('/discovery/similarity-cache/clear')
}

export interface ActivityOperationResponse {
  status?: string
  job_id?: string
  operation_id?: string
  operation_key?: string
  activity_url?: string
  message?: string
  operation?: Record<string, unknown>
  result?: Record<string, unknown>
  total?: number
  processed?: number
}

/** Repair one author's identifiers: always a background job; Activity shows its result. */
export function repairAuthor(authorId: string): Promise<JobEnvelope> {
  return api.post(`/authors/${encodeURIComponent(authorId)}/repair`)
}

export function refreshFeedMonitor(monitorId: string): Promise<ActivityOperationResponse> {
  return api.post(`/feed/monitors/${encodeURIComponent(monitorId)}/refresh`)
}

export function getDiscoverySettings(): Promise<DiscoverySettings> {
  return api.get<DiscoverySettings>('/discovery/settings')
}

/** The stored settings; `reschedule_error` says the live schedule did not follow them. */
export interface DiscoverySettingsUpdate extends DiscoverySettings {
  reschedule_error: string | null
}

export function updateDiscoverySettings(body: DiscoverySettings): Promise<DiscoverySettingsUpdate> {
  return api.put<DiscoverySettingsUpdate>('/discovery/settings', body)
}

/** One bar of the ranker outcome evaluation: AUC of kept papers vs a group. */
export interface RankerOutcomeBar {
  auc: number
  ci95: [number, number]
  verdict: 'predicts' | 'anti_predicts' | 'inconclusive'
  n_pos: number
  n_neg: number
}

/** Stored summary of "does the ranker's order predict what you kept?". */
export interface RankerOutcome {
  state: 'not_built' | 'not_ready' | 'ready'
  rebuilding: boolean
  /** False when weights / Library / calibration moved since the stored run. */
  current?: boolean
  computed_at?: string | null
  reason?: string | null
  cutoff?: string | null
  bars?: Partial<Record<'negative' | 'random_corpus', RankerOutcomeBar>>
}

export function getRankerOutcome(): Promise<RankerOutcome> {
  return api.get<RankerOutcome>('/discovery/outcome-evaluation')
}

export function refreshRankerOutcome(force = false): Promise<{ job_id: string | null }> {
  return api.post(`/discovery/outcome-evaluation/refresh?force=${force}`)
}

export interface AIDependency {
  installed: boolean
  version: string | null
  selected_installed?: boolean
  selected_version?: string | null
  runtime_importable?: boolean
  runtime_version?: string | null
  runtime_matches_selected?: boolean
}

export interface AIDependencyEnvironment {
  type: 'system' | 'venv' | 'uv' | 'conda' | 'miniconda' | 'miniforge' | string
  path: string
  valid: boolean
  message?: string | null
  detected_type?: string | null
  resolved_path?: string | null
  selected_python_executable?: string | null
  selected_python_version?: string | null
  using_fallback?: boolean
  fallback_reason?: string | null
  effective_python_executable?: string | null
  effective_python_version?: string | null
  backend_python_executable?: string | null
  backend_python_version?: string | null
  selected_site_packages?: string[]
  active_site_packages?: string[]
  python_version_match?: boolean
}

export interface AIFeatureStatus {
  id: string
  group: string
  label: string
  status: 'ready' | 'available' | 'fallback' | 'blocked' | 'empty' | 'off' | string
  dependency: string
  detail: string
  action?: string | null
}

export interface AIFeatureGroup {
  id: string
  label: string
  items: AIFeatureStatus[]
}

export interface AIStatus {
  providers: AIProviderInfo[]
  /** The chosen provider's name while its add-on is off or gone. */
  embeddings: {
    total: number
    coverage_pct: number
    model: string
    configured_model?: string
    up_to_date?: number
    up_to_date_pct?: number
    missing?: number
    stale?: number
    canonical_model?: string
    canonical_total?: number
    canonical_coverage_pct?: number
    downloaded_total?: number
    downloaded_coverage_pct?: number
    local_total?: number
    local_coverage_pct?: number
    unknown_total?: number
    unknown_coverage_pct?: number
    coverage_scope?: 'corpus' | string
    coverage_by_status?: Record<string, {
      total: number
      up_to_date: number
      missing: number
      canonical_total: number
      downloaded_total: number
      local_total: number
      unknown_total: number
    }>
    models?: Array<{
      model: string
      vectors: number
      coverage_pct: number
      last_created_at?: string | null
      stale?: number
      active?: boolean
      source?: 'semantic_scholar' | 'local' | 'unknown' | 'mixed' | string
      sources?: Record<string, number>
    }>
    s2_backfill?: {
      model: string
      total_missing: number
      eligible_missing: number
      ineligible_missing: number
      terminal_unmatched?: number
      terminal_missing_vector?: number
      terminal_lookup_error?: number
      terminal_error?: number
      local_compute_candidates?: number
      local_compute_blocked_missing_text?: number
      by_status?: Record<string, {
        total_missing: number
        eligible_missing: number
        ineligible_missing: number
      }>
    }
  }
  capability_tiers?: {
    tier1_embeddings: {
      enabled: boolean
      ready: boolean
      available: boolean
      active_provider: string
      active_model?: string
    }
  }
  features?: {
    summary: Record<string, number>
    groups: AIFeatureGroup[]
    items: AIFeatureStatus[]
  }
  local_model: string
  dependencies: Record<string, AIDependency>
  dependency_environment: AIDependencyEnvironment
  dependency_check_warning?: string | null
  dependency_setup_suggestions?: string[]
}

export interface AIConfig {
  provider?: string
  local_model?: string
  python_env_type?: 'system' | 'venv' | 'uv' | 'conda' | 'miniconda' | 'miniforge' | string
  python_env_path?: string
}

// ── Graph types ──

/** An adopted map region on a lens (task 47 §8). Member IDS are stored, not
 * vectors, so the centroid is recomputed live at every refresh. */
export interface CustomDirection {
  id: string
  label: string
  terms: string[]
  member_paper_ids: string[]
  mode: 'boost' | 'pin'
  created_at?: string
}
// ── Import types ──

export interface ImportPreflight {
  source: string
  total_entries: number
  valid_entries: number
  parse_errors: number
  errors: string[]
  identifiers: {
    doi: number
    url_only: number
    title_search_needed: number
  }
  metadata: {
    with_abstract: number
    rich_enough_to_skip_most_hydration: number
  }
  dedup: {
    existing_matches: number
    /** Existing matches already saved to Library — these are the ones that
     *  will actually be skipped. */
    already_in_library?: number
    /** Existing matches that are tracked (not yet Library) — import promotes
     *  these into the Library (counted as imported, not skipped). */
    promotable_to_library?: number
    likely_new_rows: number
    parse_duplicates?: number
  }
  likely_source_calls: {
    openalex: number
    semantic_scholar_title_search: number
    semantic_scholar_vector_batch_candidates: number
  }
  quota: ProviderQuotaForecast
  eta: {
    openalex: MaintenanceEta | null
    title_resolution: MaintenanceEta | null
    s2_vector: MaintenanceEta | null
  }
}

/**
 * Activity envelope returned when an import is queued as a background job.
 * Matches the Feed/Authors background-job contract in `docs/BACKGROUND_JOBS.md`.
 */
export interface ImportOperationEnvelope {
  status: 'queued' | 'running' | 'already_running' | 'scheduled'
  job_id: string
  operation_id?: string
  operation_key?: string
  activity_url?: string
  message?: string
  total?: number
}

export interface ZoteroCollection {
  key: string
  name: string
  num_items: number
  parent?: string | null
}

export interface UnresolvedImportedPublication {
  id: string
  title: string
  status?: string
  added_from?: string
  doi?: string
  url?: string
  openalex_id?: string
  year?: number | null
  authors?: string
  fetched_at?: string | null
  /**
   * Paper-level OpenAlex-resolution state. Phase C (P6) requires the
   * UI to distinguish "never tried" (`pending` / `pending_enrichment`
   * / empty) from "tried and no canonical OpenAlex hit"
   * (`not_openalex_resolved`). Per P1.5 the `failed` state is also
   * possible. Friendly mapping lives in `ImportsTab.tsx`.
   */
  openalex_resolution_status?:
    | ''
    | 'pending'
    | 'pending_enrichment'
    | 'unresolved'
    | 'not_openalex_resolved'
    | 'failed'
    | string  // tolerate unknown legacy values
  openalex_resolution_reason?: string
  openalex_resolution_updated_at?: string
}

export interface UnresolvedImportedListResponse {
  total: number
  items: UnresolvedImportedPublication[]
}

export interface ResolveImportedOpenAlexResponse {
  status: string
  job_id?: string
  total?: number
  message?: string
  summary?: Record<string, unknown>
}

export interface ConfirmStagedImportResponse {
  status: string
  paper_id: string
}

// ── Similarity types ──

export interface SimilarityResultItem {
  /** Real `papers.id` when the candidate matches a local corpus row
   *  (corpus neighbour). Absent for network-sourced candidates. */
  paper_id?: string | null
  /** Which retrieval lane surfaced the candidate. Always present on
   *  post-T2 responses; may be absent on legacy cached rows. */
  source_type?: string
  source_key?: string
  title: string
  authors?: string
  url?: string
  doi?: string
  score: number
  score_breakdown?: ScoreBreakdown | null
  year?: number
}

export interface SimilarityChannelStat {
  name: string
  fetched: number
  skipped_as_existing: number
  error?: string | null
}

export interface SimilarityResponse {
  results: SimilarityResultItem[]
  cached: boolean
  cache_key?: string
  seed_count: number
  /** Per-channel retrieval stats (OpenAlex related / OpenAlex citing /
   *  Semantic Scholar recommend-for-paper). Empty for cached responses
   *  older than the T2 rollout. */
  channels?: SimilarityChannelStat[]
  /** How many results are the seeds' nearest papers from the corpus. */
  corpus_neighbours?: number
}

export interface ResetFeedbackLearningResponse {
  success: boolean
  cleared: Record<string, number>
  total_rows_cleared: number
}

export function resetFeedbackLearning(): Promise<ResetFeedbackLearningResponse> {
  return api.post('/feedback/reset')
}

export interface ResetEmbeddingsResponse {
  success: boolean
  cleared: Record<string, number>
  total_rows_cleared: number
}

/** Wipes every cached SPECTER2 vector so the next AI run / S2 backfill
 *  repopulates from scratch. Library papers and feedback survive — only
 *  the embedding tables and their per-paper fetch markers are cleared. */
export function resetEmbeddings(): Promise<ResetEmbeddingsResponse> {
  return api.post('/library-mgmt/embeddings/reset')
}

/** Engagement with a paper that the backend records (and does not score). */
export type EngagementEvent = 'paper_open' | 'external_link_click' | 'abstract_engagement'

/**
 * Record engagement with a paper (fire-and-forget): `POST /feedback/track`.
 * Only the paper id, where it happened and, for abstract dwell, the time
 * spent are sent; the backend keeps one event of a kind per paper per window
 * and no score reads them.
 */
export function trackInteraction(
  eventType: EngagementEvent,
  paperId: string,
  detail: { surface?: PaperActionSurface; durationMs?: number } = {},
): void {
  api.post('/feedback/track', {
    event_type: eventType,
    paper_id: paperId,
    surface: detail.surface ?? null,
    duration_ms: detail.durationMs ?? null,
    // Tracking failures must never affect UX — but we DO want them in the
    // browser console so dev sees if the backend feedback endpoint is
    // down. Silent .catch(() => {}) used to mask outages entirely.
  }).catch((err: unknown) => {
    if (typeof console !== 'undefined' && console.warn) {
      console.warn('[trackInteraction] failed to record event', eventType, paperId, err)
    }
  })
}

// ── Tag merge ──

export interface TagMergeSuggestion {
  source_tag_id: string
  source_tag: string
  target_tag_id: string
  target_tag: string
  confidence: number
  reason: string
}

export function getTagMergeSuggestions(
  limit = 25,
  minConfidence = 0.8,
): Promise<TagMergeSuggestion[]> {
  const qs = new URLSearchParams()
  qs.set('limit', String(limit))
  qs.set('min_confidence', String(minConfidence))
  return api.get<TagMergeSuggestion[]>(`/tags/merge-suggestions?${qs.toString()}`)
}

export function mergeTags(
  sourceTagId: string,
  targetTagId: string,
): Promise<{
  success: boolean
  source_tag_id: string
  source_tag: string
  target_tag_id: string
  target_tag: string
}> {
  return api.post('/tags/merge', {
    source_tag_id: sourceTagId,
    target_tag_id: targetTagId,
  })
}

/**
 * Discover papers similar to a set of paper IDs.
 *
 * Cached results are returned inline from the backend; a cache miss returns a
 * job envelope which we auto-resolve via `waitForJob` so callers see a uniform
 * `SimilarityResponse` either way.
 */
export async function discoverSimilar(
  paperIds: string[],
  limit = 20,
  force = false,
): Promise<SimilarityResponse> {
  const resp = await api.post<SimilarityResponse | JobEnvelope>('/discovery/similar', {
    paper_ids: paperIds,
    limit,
    force,
  })
  if (isJobEnvelope(resp)) {
    const result = await waitForJob<{ similarity: SimilarityResponse }>(resp.job_id)
    return result.similarity
  }
  return resp
}

export function listLenses(): Promise<Lens[]> {
  return api.get<Lens[]>('/lenses')
}

export function markLensSeen(lensId: string): Promise<{ lens_id: string; last_seen_at: string }> {
  return api.post<{ lens_id: string; last_seen_at: string }>(
    `/lenses/${encodeURIComponent(lensId)}/seen`,
    {},
  )
}

/** One branch (or the lens-wide unit) whose ranking weights moved with its verdicts. */
export interface LensAdaptationUnit {
  unit: string
  label: string
  weights: Record<string, number>
  baseline: Record<string, number>
  deployed_at: string | null
  decision: Record<string, unknown> | null
}

export interface LensAdaptation {
  lens_id: string
  adapted_units: number
  units: LensAdaptationUnit[]
}

export function getLensAdaptation(lensId: string): Promise<LensAdaptation> {
  return api.get<LensAdaptation>(`/lenses/${encodeURIComponent(lensId)}/adaptation`)
}

export function resetLensAdaptation(lensId: string): Promise<{ lens_id: string; reset_units: number }> {
  return api.post<{ lens_id: string; reset_units: number }>(
    `/lenses/${encodeURIComponent(lensId)}/adaptation/reset`,
    {},
  )
}

export function recordDiscoveryImpressions(
  items: DiscoveryImpression[],
): Promise<{ received: number; inserted: number }> {
  return api.post('/discovery/impressions', { items })
}

export function recordFeedImpressions(
  items: FeedImpression[],
): Promise<{ received: number; inserted: number }> {
  return api.post('/feed/impressions', { items })
}

export function createLens(body: {
  name: string
  context_type: Lens['context_type']
  context_config?: Record<string, unknown>
  weights?: Record<string, number>
}): Promise<Lens> {
  return api.post<Lens>('/lenses', body)
}

export function updateLens(
  lensId: string,
  body: {
    name?: string
    context_config?: Record<string, unknown>
    weights?: Record<string, number>
    branch_controls?: {
      temperature?: number | null
      resolution?: number | null
      pinned?: string[]
      muted?: string[]
      boosted?: string[]
      custom_directions?: CustomDirection[]
    }
    is_active?: boolean
  },
): Promise<Lens> {
  return api.put<Lens>(`/lenses/${encodeURIComponent(lensId)}`, body)
}

export function deleteLens(lensId: string): Promise<{ success: boolean }> {
  return api.delete<{ success: boolean }>(`/lenses/${encodeURIComponent(lensId)}`)
}

/** Persist a new lens display order (drag-to-reorder). */
export function reorderLenses(orderedIds: string[]): Promise<{ success: boolean; count: number }> {
  return api.put('/lenses/order', { ordered_ids: orderedIds })
}

export function refreshLens(
  lensId: string,
  limit = 50,
  options?: { rebuildBranches?: boolean },
): Promise<JobEnvelope> {
  const rebuild = options?.rebuildBranches ? '&rebuild_branches=true' : ''
  return api.post<JobEnvelope>(
    `/lenses/${encodeURIComponent(lensId)}/refresh?limit=${encodeURIComponent(String(limit))}${rebuild}`,
  )
}

export function listLensRecommendations(
  lensId: string,
  params?: {
    limit?: number
    offset?: number
    /** Hide papers already saved to the Library or on the reading list —
     *  including the ones this deck keeps visible right after you save them. */
    hide_library?: boolean
  },
): Promise<LensRecommendation[]> {
  const qs = new URLSearchParams()
  if (params?.limit != null) qs.set('limit', String(params.limit))
  if (params?.offset != null) qs.set('offset', String(params.offset))
  if (params?.hide_library) qs.set('hide_library', 'true')
  const q = qs.toString()
  return api.get<LensRecommendation[]>(`/lenses/${encodeURIComponent(lensId)}/recommendations${q ? `?${q}` : ''}`)
}

export interface BranchPreviewOptions {
  max_branches?: number
  temperature?: number
  resolution?: number
}

function branchPreviewPath(lensId: string, params?: BranchPreviewOptions, refresh = false, force = false): string {
  const qs = new URLSearchParams()
  for (const [key, value] of Object.entries(params ?? {})) {
    if (value != null) qs.set(key, String(value))
  }
  if (force) qs.set('force', 'true')
  const query = qs.toString()
  return `/lenses/${encodeURIComponent(lensId)}/branches${refresh ? '/refresh' : ''}${query ? `?${query}` : ''}`
}

export function previewLensBranches(lensId: string, params?: BranchPreviewOptions): Promise<LensBranchPreview | null> {
  return api.get(branchPreviewPath(lensId, params))
}

export function refreshLensBranches(lensId: string, params: BranchPreviewOptions, force = false): Promise<{ job_id: string | null }> {
  return api.post(branchPreviewPath(lensId, params, true, force), {})
}

export function explainRecommendation(recId: string): Promise<{
  id: string
  title: string
  score: number
  explanation?: string | null
  breakdown?: Record<string, unknown> | null
}> {
  return api.get(`/discovery/recommendations/${encodeURIComponent(recId)}/explain`)
}

// ── Import Phase C: online source search ──

export interface OnlineSearchItem {
  openalex_id: string
  title: string
  authors: string
  abstract: string
  year: number | null
  publication_date: string | null
  journal: string
  doi: string
  url: string
  cited_by_count: number
  paper_id: string | null
  paper_status: string | null
  in_library: boolean
  /** Query-relevance score (0–1): cross-source RRF + query-text match.
   *  This is what orders the default ("Best match") result list —
   *  search-engine semantics. */
  relevance?: number
  /** Personal-fit score (0–100) against the user's library profile.
   *  Chip data + the optional "Personal fit" sort; it does NOT drive
   *  the default ranking. */
  like_score?: number
  /** Per-signal contributions to `like_score`, computed by the same
   *  `score_candidate` path Discovery uses. Same shape as
   *  `ScoreBreakdown`. Used by the Find & Add results to render the
   *  per-result inline "why" chip row. */
  score_breakdown?: ScoreBreakdown | null
  /** External sources that returned this paper (e.g. ["openalex", "semantic_scholar"]). */
  sources?: string[]
  /** Topics array passed through for scoring + display. */
  topics?: unknown[]
}

export interface OnlineSearchSaveResponse {
  paper_id: string
  action: 'add' | 'like' | 'love' | 'dislike'
  rating: number
  status: string
  match_source: string
  added_from: string
  title: string
}

/**
 * One author candidate from `/library/import/search/authors` — used by
 * the Find & Add author scope (when the query starts with `author:`).
 * Lightweight summary so the UI can render the result list without
 * fetching the full dossier; the dossier is resolved on follow.
 */
export interface OnlineAuthorSearchResult {
  openalex_id: string
  name: string
  orcid?: string | null
  institution?: string | null
  works_count: number
  cited_by_count: number
  h_index: number
  i10_index: number
  top_topics: string[]
  already_followed: boolean
  /** Canonical local `authors.id` when this human already has a row
   *  (followed OR background), resolved via the same dedup union the
   *  suggestion rail uses (direct OpenAlex id / merged alt ids / ORCID).
   *  When set, the search card opens the FULL author detail; when null,
   *  it opens the OpenAlex-only suggestion view. */
  existing_author_id?: string | null
  existing_author_type?: 'followed' | 'background' | string | null
  /** Titles of the author's two most-cited works (from OpenAlex), shown on
   *  the search card to help recognise the right person. */
  top_cited_titles?: string[]
}

export function onlineAuthorSearch(body: {
  query: string
  limit?: number
}): Promise<OnlineAuthorSearchResult[]> {
  return api.post('/library/import/search/authors', body)
}

/**
 * The two most-cited paper titles per author, keyed by lowercased OpenAlex
 * id. Split from `onlineAuthorSearch` so it can be fetched non-blocking
 * (each author needs its own OpenAlex /works call, which would otherwise
 * double the author search's time-to-display).
 */
export function fetchAuthorTopCitedWorks(
  openalexIds: string[],
): Promise<Record<string, string[]>> {
  return api.post('/library/import/search/authors/top-works', {
    openalex_ids: openalexIds,
  })
}

/** Why a Find & add source gave no answer; the backend's `failure_kind` words. */
export type SourceFailureKind =
  | 'unreachable'
  | 'timeout'
  | 'rate_limited'
  | 'http_error'
  | 'malformed'
  | 'refused'
  | 'skipped'
  | 'internal'

/**
 * Streamed Find & Add events from `/library/import/search/stream`.
 * Backend emits NDJSON; the consumer reads them in order:
 *
 * 1. `source_pending` for each enabled source → render skeletons.
 * 2. `source_partial` per source as its lane returns → swap that
 *    skeleton for cheap library-state-decorated cards.
 * 3. `source_timeout` / `source_error` for lanes that didn't make
 *    the 15 s Find & Add deadline (errors include fail-fast S2
 *    rate-limiting).
 * 4. `final` once all lanes resolved → swap the union of partials
 *    for the query-relevance-ranked + dedup'd list.
 * 5. `personal_fit` → the same items in the same order with
 *    `like_score` / `score_breakdown` for the "why" chips, or
 *    `personal_fit_error` when scoring failed (the list stands).
 */
export type FindAndAddStreamEvent =
  | { type: 'source_pending'; source: string }
  | { type: 'source_partial'; source: string; items: OnlineSearchItem[]; ms?: number }
  | { type: 'source_timeout'; source: string; ms?: number }
  /** `kind` is the backend's one-word failure class (`core/fetch_outcome.failure_kind`,
   *  or `skipped` for a source not asked); `error` is the detail. */
  | { type: 'source_error'; source: string; kind?: SourceFailureKind; error: string; ms?: number }
  | { type: 'final'; items: OnlineSearchItem[]; total: number }
  | { type: 'personal_fit'; items: OnlineSearchItem[] }
  | { type: 'personal_fit_error'; error: string }
  | { type: 'error'; error: string }

export async function* onlineImportSearchStream(
  body: {
    query: string
    limit?: number
    year_min?: number
    year_max?: number
  },
  signal?: AbortSignal,
): AsyncGenerator<FindAndAddStreamEvent, void, void> {
  const response = await fetch(`${BASE_URL}/library/import/search/stream`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  })
  if (!response.ok || !response.body) {
    throw new ApiError(response.status, response.statusText)
  }
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  while (true) {
    const { value, done } = await reader.read()
    if (done) break
    buffer += decoder.decode(value, { stream: true })
    let nl: number
    while ((nl = buffer.indexOf('\n')) !== -1) {
      const line = buffer.slice(0, nl).trim()
      buffer = buffer.slice(nl + 1)
      if (!line) continue
      try {
        yield JSON.parse(line) as FindAndAddStreamEvent
      } catch (err) {
        console.warn('Failed to parse stream event line:', line, err)
      }
    }
  }
  // Flush any tail line that didn't end in a newline.
  const tail = buffer.trim()
  if (tail) {
    try {
      yield JSON.parse(tail) as FindAndAddStreamEvent
    } catch (err) {
      console.warn('Failed to parse tail stream event:', tail, err)
    }
  }
}

export function onlineImportSave(body: {
  action: 'add' | 'like' | 'love' | 'dislike'
  openalex_id?: string
  doi?: string
  link?: string
  title?: string
  query?: string
  /** Full candidate dict — fallback when OpenAlex alone cannot resolve the paper
   *  (e.g. a Semantic Scholar-only result). Pass the item as returned by
   *  `onlineImportSearchStream`. */
  candidate?: OnlineSearchItem
  /** Optional local collection name. When set and the paper lands in Library
   *  (add/like/love), the collection is created/found and the paper added to
   *  it. Ignored for dislike. */
  collection_name?: string
  collection_ids?: string[]
}): Promise<OnlineSearchSaveResponse | JobStillRunning> {
  // The save resolves the paper upstream, so it runs as a background job
  // (Activity): the POST answers with the job envelope and the saved row is
  // the job's result. Every caller awaits this one promise, so its pending
  // state covers the whole job and a failed job rejects with its reason; a
  // job still going when the wait runs out resolves as `JobStillRunning`.
  return api
    .post<JobEnvelope>('/library/import/search/save', body)
    .then((job) => waitForActionJob<OnlineSearchSaveResponse>(job.job_id, { intervalMs: 750 }))
}






export function listFeedInbox(params?: {
  status?: FeedItemStatus
  sort?: 'chronological' | 'relevance'
  limit?: number
  offset?: number
  /** Restrict to items within the last N days. Defaults to 60 server-side. */
  since_days?: number
  /** Split by monitor type: 'inbox' hides journals, 'journals' shows only them. */
  monitor_scope?: 'inbox' | 'journals' | 'all'
  /** Hide papers already saved to the Library or on the reading list. */
  hide_library?: boolean
}): Promise<{ items: FeedInboxItem[]; total: number }> {
  const qs = new URLSearchParams()
  if (params?.status) qs.set('status', params.status)
  if (params?.sort) qs.set('sort', params.sort)
  if (params?.limit != null) qs.set('limit', String(params.limit))
  if (params?.offset != null) qs.set('offset', String(params.offset))
  if (params?.since_days != null) qs.set('since_days', String(params.since_days))
  if (params?.monitor_scope && params.monitor_scope !== 'all') {
    qs.set('monitor_scope', params.monitor_scope)
  }
  // Only sent when on — an absent param keeps the default (show everything).
  if (params?.hide_library) qs.set('hide_library', 'true')
  const q = qs.toString()
  return api.get(`/feed${q ? `?${q}` : ''}`)
}

export function refreshFeedInbox(): Promise<ActivityOperationResponse> {
  return api.post('/feed/refresh')
}

export interface FeedSettings {
  auto_refresh_enabled: boolean
  refresh_interval_hours: number
}

export function getFeedSettings(): Promise<FeedSettings> {
  return api.get<FeedSettings>('/feed/settings')
}

/** The stored settings; `reschedule_error` says the live schedule did not follow them. */
export interface FeedSettingsUpdate extends FeedSettings {
  reschedule_error: string | null
}

export function updateFeedSettings(body: FeedSettings): Promise<FeedSettingsUpdate> {
  return api.put<FeedSettingsUpdate>('/feed/settings', body)
}

/** Background-ops governance knobs (task 37): GET/PUT /health/governance. */
export interface GovernanceSettings {
  idle_wait_minutes: number
  reserved_api_calls: number
}

export function getGovernanceSettings(): Promise<GovernanceSettings> {
  return api.get<GovernanceSettings>('/health/governance')
}

export function updateGovernanceSettings(body: GovernanceSettings): Promise<GovernanceSettings> {
  return api.put<GovernanceSettings>('/health/governance', body)
}

export interface FeedStatusResponse {
  last_refresh_at: string | null
  new_count?: number
}

export function getFeedStatus(opts?: { background?: boolean }): Promise<FeedStatusResponse> {
  return api.get('/feed/status', opts)
}

export function listFeedMonitors(): Promise<FeedMonitor[]> {
  return api.get('/feed/monitors')
}

export interface VenueSearchResult {
  source_id: string
  display_name: string
  works_count: number
  issn_l?: string | null
  type?: string | null
  summary_stats?: {
    '2yr_mean_citedness'?: number
    h_index?: number
    i10_index?: number
  } | null
}

/** Autocomplete OpenAlex journals/venues by name (paid ?search class — call
 * only from interactive follow UI, never a loop). */
export function venueSearch(q: string): Promise<{ results: VenueSearchResult[] }> {
  return api.get<{ results: VenueSearchResult[] }>(
    `/feed/monitors/venue-search?q=${encodeURIComponent(q)}`,
  )
}

export function createFeedMonitor(body: {
  monitor_type: 'query' | 'topic' | 'venue' | 'preprint' | 'branch'
  query: string
  label?: string
  config?: Record<string, unknown>
  source_id?: string
  filter_keywords?: string[]
}): Promise<FeedMonitor> {
  return api.post('/feed/monitors', body)
}

export function updateFeedMonitor(
  monitorId: string,
  body: {
    query?: string
    label?: string
    enabled?: boolean
    config?: Record<string, unknown>
  },
): Promise<FeedMonitor> {
  return api.put(`/feed/monitors/${encodeURIComponent(monitorId)}`, body)
}

/** Persist a new feed-monitor display order (journal drag-to-reorder). */
export function reorderFeedMonitors(orderedIds: string[]): Promise<{ success: boolean; count: number }> {
  return api.put('/feed/monitors/order', { ordered_ids: orderedIds })
}

export function deleteFeedMonitor(monitorId: string): Promise<{ success: boolean; monitor_id: string }> {
  return api.delete(`/feed/monitors/${encodeURIComponent(monitorId)}`)
}


export function addPaperToCollections(
  paperId: string,
  collectionIds: string[],
): Promise<{ paper_id: string; collection_ids: string[] }> {
  return api.post(`/library/papers/${encodeURIComponent(paperId)}/collections`, {
    collection_ids: collectionIds,
  })
}






export function feedBulkAction(
  feedItemIds: string[],
  action: FeedAction,
): Promise<{
  affected: number
  results: Array<{ feed_item_id: string; item: FeedInboxItem | null }>
  failed: Array<{ feed_item_id: string; error: string }>
}> {
  return api.post('/feed/bulk-action', {
    feed_item_ids: feedItemIds,
    action,
  })
}

// ── Import API helpers ──

/** Preview a .bib file without writing rows, returning enrichment cost signals. */
export async function preflightBibtexFile(file: File): Promise<ImportPreflight> {
  const form = new FormData()
  form.append('file', file)

  const response = await fetch(`${BASE_URL}/library/import/preflight/bibtex`, {
    method: 'POST',
    body: form,
  })
  if (!response.ok) {
    const error = await response.json().catch(() => ({ detail: response.statusText }))
    throw new ApiError(response.status, error.detail || response.statusText)
  }
  return response.json()
}

/** Preview pasted BibTeX without writing rows. */
export function preflightBibtexText(content: string): Promise<ImportPreflight> {
  return api.post<ImportPreflight>('/library/import/preflight/bibtex/text', {
    content,
  })
}

/** Preview a Zotero RDF export without writing rows. */
export async function preflightZoteroRdfFile(file: File): Promise<ImportPreflight> {
  const form = new FormData()
  form.append('file', file)

  const response = await fetch(`${BASE_URL}/library/import/preflight/zotero/rdf`, {
    method: 'POST',
    body: form,
  })
  if (!response.ok) {
    const error = await response.json().catch(() => ({ detail: response.statusText }))
    throw new ApiError(response.status, error.detail || response.statusText)
  }
  return response.json()
}

/**
 * Preview a Zotero Web API import without writing rows.
 *
 * Paging through the Zotero library runs as an Activity job; this waits for
 * it and returns the job's result, the preview.
 */
export async function preflightZotero(params: {
  library_id: string
  api_key?: string
  library_type?: string
  collection_key?: string | null
  collection_name?: string
}): Promise<ImportPreflight> {
  const envelope = await api.post<JobEnvelope>('/library/import/preflight/zotero', params)
  return waitForJob<ImportPreflight>(envelope.job_id, { timeoutMs: 300_000 })
}

/**
 * Upload a .bib file for import.
 *
 * Always a background job: the request returns a queued envelope at once and
 * Activity tracks progress; the job's result carries the counts.
 * Uses multipart/form-data so we bypass the default JSON headers.
 */
export async function importBibtexFile(
  file: File,
  collectionName?: string,
): Promise<ImportOperationEnvelope> {
  const form = new FormData()
  form.append('file', file)
  if (collectionName) form.append('collection_name', collectionName)

  const response = await fetch(
    `${BASE_URL}/library/import/bibtex`,
    {
      method: 'POST',
      body: form,
      // Do NOT set Content-Type -- browser sets multipart boundary automatically
    },
  )
  if (!response.ok) {
    const error = await response.json().catch(() => ({ detail: response.statusText }))
    throw new ApiError(response.status, error.detail || response.statusText)
  }
  return response.json()
}

/** Import BibTeX from a pasted text string (a background job, as above). */
export function importBibtexText(
  content: string,
  collectionName?: string,
): Promise<ImportOperationEnvelope> {
  return api.post<ImportOperationEnvelope>(
    '/library/import/bibtex/text',
    {
      content,
      collection_name: collectionName,
    },
  )
}

export type IdentifierImportAction = 'add' | 'like' | 'love' | 'track'

/** The options of a batch import by identifier: those of `/import/search/save`. */
export interface IdentifierImportOptions {
  action: IdentifierImportAction
  collection_name?: string
  collection_ids?: string[]
  reading_status?: 'reading' | null
}

/** A line the identifier reader refused, with why. */
export interface RejectedIdentifierLine {
  line: number
  text: string
  reason: string
}

export interface IdentifierImportEnvelope extends ImportOperationEnvelope {
  total: number
  duplicates: number
  rejected: RejectedIdentifierLine[]
}

export type IdentifierImportOutcome = 'imported' | 'already_in_library' | 'not_resolved' | 'failed'

/** What happened to one identifier of the batch. */
export interface IdentifierImportItem {
  line: number
  text: string
  kind: 'doi' | 'arxiv' | 'openalex'
  value: string
  outcome: IdentifierImportOutcome
  reason?: string
  paper_id?: string
  title?: string
}

/** The batch job's result. */
export interface IdentifierImportResult {
  total: number
  counts: Record<IdentifierImportOutcome, number>
  outcomes: IdentifierImportItem[]
  rejected: RejectedIdentifierLine[]
  duplicates: number
  message: string
}

/** Import pasted text or a .txt file's content, one DOI / arXiv id / OpenAlex id
 *  per line. The server reads the lines (rejected ones come back in the
 *  envelope) and runs one background job; wait on it with `waitForActionJob`. */
export function importIdentifierText(
  content: string,
  options: IdentifierImportOptions,
): Promise<IdentifierImportEnvelope> {
  return api.post<IdentifierImportEnvelope>('/library/import/identifiers/text', { content, ...options })
}

/** Import papers from a Zotero library (a background job: Zotero is never
 *  asked inside the request). */
export function importZotero(params: {
  library_id: string
  api_key?: string
  library_type?: string
  collection_key?: string | null
  collection_name?: string
}): Promise<ImportOperationEnvelope> {
  return api.post<ImportOperationEnvelope>('/library/import/zotero', params)
}

/** List collections in a Zotero library (for the UI picker). */
export function listZoteroCollections(params: {
  library_id: string
  api_key?: string
  library_type?: string
}): Promise<ZoteroCollection[]> {
  return api.post<ZoteroCollection[]>('/library/import/zotero/collections', {
    library_id: params.library_id,
    api_key: params.api_key,
    library_type: params.library_type || 'user',
  })
}

/** Upload a Zotero RDF export file for import (a background job). */
export async function importZoteroRdfFile(
  file: File,
  collectionName?: string,
): Promise<ImportOperationEnvelope> {
  const form = new FormData()
  form.append('file', file)
  if (collectionName) form.append('collection_name', collectionName)

  const response = await fetch(
    `${BASE_URL}/library/import/zotero/rdf`,
    {
      method: 'POST',
      body: form,
    },
  )
  if (!response.ok) {
    const error = await response.json().catch(() => ({ detail: response.statusText }))
    throw new ApiError(response.status, error.detail || response.statusText)
  }
  return response.json()
}

/** List imported publications that are not OpenAlex-resolved yet. */
export function listUnresolvedImportedPublications(limit = 200): Promise<UnresolvedImportedListResponse> {
  return api.get<UnresolvedImportedListResponse>(`/library/import/unresolved?limit=${limit}`)
}

/** Save a reviewed low-confidence imported publication to Library. */
export function confirmStagedImport(paperId: string): Promise<ConfirmStagedImportResponse> {
  return api.post<ConfirmStagedImportResponse>(
    `/library/import/staged/${encodeURIComponent(paperId)}/confirm`,
    {},
  )
}

/**
 * Resolve imported publications via OpenAlex. Always a background job.
 * `wait: true` (single-paper actions) waits for the job and returns its summary;
 * otherwise the queued envelope comes back at once (bulk runs, tracked in Activity).
 */
export async function resolveImportedPublicationsOpenAlex(params?: {
  unresolved_only?: boolean
  limit?: number
  wait?: boolean
  items?: Array<{ paper_id: string }>
}): Promise<ResolveImportedOpenAlexResponse> {
  const envelope = await api.post<ResolveImportedOpenAlexResponse>('/library/import/resolve-openalex', {
    unresolved_only: params?.unresolved_only ?? true,
    limit: params?.limit ?? 1000,
    items: params?.items ?? [],
  })
  if (!params?.wait || !envelope.job_id) return envelope
  const summary = await waitForJob<Record<string, unknown>>(envelope.job_id)
  return { ...envelope, status: 'completed', summary }
}

/** Enrich unresolved imported publications via OpenAlex metadata. Always a
 *  background Activity job; the response is its envelope. */
export function enrichImportedPublications(): Promise<JobEnvelope> {
  return api.post<JobEnvelope>('/library/import/enrich')
}

// ── Reports types ──

export interface WeeklyBriefData {
  report_type: 'weekly_brief'
  period: { from: string; to: string }
  new_papers: number
  total_library: number
  rated_this_week: number
  trending_topics: Array<{ topic: string; papers: number }>
  active_authors: Array<{ name: string; new_papers: number }>
  recommendations: { total: number; liked: number; dismissed: number }
}

export interface CollectionIntelligenceData {
  report_type: 'collection_intelligence'
  total_collections: number
  // I-29: every figure is scoped to Library papers (D5).
  scope: string
  collections: Array<{
    id: string
    name: string
    color: string
    paper_count: number
    avg_citations: number
    avg_rating: number
    last_added: string | null
    top_topics: Array<{ topic: string; papers: number }>
    year_range: { min: number | null; max: number | null }
    // I-29: normalized Shannon evenness (0..1) over the full topic
    // distribution, not len(top5). `distinct_topics` is the raw count.
    topic_diversity: number
    distinct_topics: number
  }>
}

// I-30: emerging/fading are now objects carrying the normalized prevalence
// change (effect size), not bare topic strings from a top-15 set difference.
export interface TopicDriftEntry {
  topic: string
  recent_prevalence: number
  early_prevalence: number
  delta: number
}

export interface TopicDriftData {
  report_type: 'topic_drift'
  windows: Array<{
    label: string
    from_year: number
    to_year: number
    // I-30: paper count (denominator) + per-topic normalized prevalence +
    // whether the window is large enough to compare.
    paper_count: number
    sufficient: boolean
    top_topics: Array<{ topic: string; papers: number; prevalence: number }>
  }>
  emerging_topics: TopicDriftEntry[]
  fading_topics: TopicDriftEntry[]
  insufficient: boolean
  note: string | null
}

export interface SignalImpactData {
  report_type: 'signal_impact'
  // I-31: descriptive association, explicitly not causal.
  method: string
  note: string
  liked_count: number
  dismissed_count: number
  cohort: { positive: number; negative: number; neutral: number; total: number }
  sufficient: boolean
  signals: Array<{
    signal: string
    liked_avg: number
    dismissed_avg: number
    liked_n: number
    dismissed_n: number
    delta: number
    ci_low: number
    ci_high: number
    effect_size: number
    sufficient: boolean
    direction: 'higher' | 'lower' | 'inconclusive'
    impact: 'positive' | 'negative' | 'neutral'
  }>
}

export function getWeeklyBrief(): Promise<WeeklyBriefData> {
  return api.get<WeeklyBriefData>('/reports/weekly-brief')
}

export function getCollectionIntelligence(): Promise<CollectionIntelligenceData> {
  return api.get<CollectionIntelligenceData>('/reports/collection-intelligence')
}

export function getTopicDrift(): Promise<TopicDriftData> {
  return api.get<TopicDriftData>('/reports/topic-drift')
}

export function getSignalImpact(): Promise<SignalImpactData> {
  return api.get<SignalImpactData>('/reports/signal-impact')
}

// ── Add-ons ──

/** What the shell needs on every page load. */
export interface AddonState {
  id: string
  enabled: boolean
  badge: number
}

export interface AddonInfo {
  id: string
  name: string
  description: string
  docs_path: string
  default_enabled: boolean
  requires: string[]
  enabled: boolean
  blocked: string | null
  has_data: boolean
  /** What switching off costs right now. Set, it needs a confirmation. */
  disable_warning: string | null
}

export interface AddonFootprint {
  tables: { name: string; rows: number }[]
  rows: number
  /** Rows it owns inside core tables, named for the dialog. */
  core_rows: { label: string; table: string; rows: number }[]
  files: number
  bytes: number
  settings: string[]
  secrets: string[]
}

export const listAddons = () => api.get<AddonInfo[]>('/addons')

export const getAddon = (id: string) =>
  api.get<AddonInfo & { footprint: AddonFootprint }>(`/addons/${encodeURIComponent(id)}`)

export const setAddonEnabled = (id: string, enabled: boolean) =>
  api.put<AddonInfo & { still_finishing?: string[] }>(
    `/addons/${encodeURIComponent(id)}/enabled`,
    { enabled },
  )

export const removeAddon = (id: string) =>
  api.post<JobEnvelope>(`/addons/${encodeURIComponent(id)}/remove`, { confirm: id })

// ── Bootstrap ──

export interface BootstrapData {
  library: {
    papers: number
    candidates: number
    authors: number
    followed_authors: number
    collections: number
    tags: number
  }
  feed: { unread: number }
  discovery: { active_lenses: number; pending_recommendations: number; new_recommendations: number }
  addons: AddonState[]
  app: { version: string }
  onboarding: { has_owner: boolean }
}

export function getBootstrap(opts?: { background?: boolean }): Promise<BootstrapData> {
  return api.get<BootstrapData>('/bootstrap', opts)
}

// ── Onboarding (first-run flow) ──
// Thin wrappers over /api/v1/onboarding/*. Everything else the flow needs
// (follow, suggestions, monitors, lenses, recommendations, key settings,
// search-to-save) reuses the existing client functions above.

export interface OnboardingStatus {
  completed: boolean
  has_owner: boolean
  library_count: number
  followed_count: number
  user_name: string | null
}

export interface OwnerProfile {
  openalex_id: string
  name: string | null
  institution: string | null
  works_count: number
  cited_by_count: number
  orcid: string | null
}

export interface IngestOwnerResult {
  author_id: string
  openalex_id: string
  job_id: string | null
}

/** `defer` is the Inbox X button: leaves the Inbox with no rating and no
 *  feedback event. Distinct from `dismiss`, which is the global hide. */
export type OnboardingPaperAction =
  | 'add'
  | 'like'
  | 'love'
  | 'dislike'
  | 'dismiss'
  | 'defer'
  | 'undo'

export function getOnboardingStatus(): Promise<OnboardingStatus> {
  return api.get<OnboardingStatus>('/onboarding/status')
}

export function setOnboardingProfile(name: string): Promise<void> {
  return api.post<void>('/onboarding/profile', { name })
}

export interface OwnerIdentity {
  author_id: string
  name: string | null
  openalex_id: string | null
  orcid: string | null
}

export interface UserProfile {
  name: string | null
  owner: OwnerIdentity | null
}

/** Who ALMa thinks you are. Settings reads this so the name and the "this is
 *  me" author set during onboarding stay editable afterwards. */
export function getUserProfile(): Promise<UserProfile> {
  return api.get<UserProfile>('/onboarding/user-profile')
}

/** Un-claim the owner author. Deliberately does NOT unfollow them — "I am not
 *  this person" and "I do not want their papers" are different statements. */
export function clearOwnerIdentity(): Promise<void> {
  return api.post<void>('/onboarding/clear-owner', {})
}

export function resolveOwnerIdentity(body: {
  orcid?: string
  openalex_id?: string
}): Promise<OwnerProfile> {
  return api.post<OwnerProfile>('/onboarding/resolve-owner', body)
}

export function ingestOwner(body: {
  openalex_id: string
  name?: string
}): Promise<IngestOwnerResult> {
  return api.post<IngestOwnerResult>('/onboarding/ingest-owner', body)
}

export function promoteOwnerPapers(): Promise<{ promoted: number }> {
  return api.post<{ promoted: number }>('/onboarding/promote-owner-papers')
}


/** THE paper-action client. Every surface goes through `POST /papers/{id}/action`.
 *
 * `surface` records where the user acted, so feedback provenance is honest.
 * `feed` and `discovery` MUST pass `scopeRef` — their own row id — because they
 * settle that row rather than the paper globally: dismissing in one lens must
 * not mute the paper in another. See docs/concepts/paper-lifecycle.md.
 */
export type PaperActionSurface =
  | 'feed'
  | 'discovery'
  | 'inbox'
  | 'papers'
  | 'library'
  | 'onboarding'

export interface PaperActionResult {
  paper_id: string | null
  action: string
  surface: string
  status: string | null
  rating: number | null
  surface_result: Record<string, unknown> | null
}

export function applyPaperAction(
  paperId: string,
  action: OnboardingPaperAction | 'save' | 'read' | 'seen',
  options: {
    surface?: PaperActionSurface
    scopeRef?: string
    collectionIds?: string[]
    undoAspect?: UndoAspect
  } = {},
): Promise<PaperActionResult> {
  return api.post<PaperActionResult>(
    `/papers/${encodeURIComponent(paperId)}/action`,
    {
      action,
      surface: options.surface ?? 'papers',
      scope_ref: options.scopeRef ?? null,
      collection_ids: options.collectionIds ?? null,
      undo_aspect: options.undoAspect ?? 'all',
    },
  )
}

export interface CaptureAttentionMessage {
  id: string
  channel: string
  external_id: string
  received_at: string
  raw_text: string
  extracted: {
    doi?: string
    arxiv_id?: string
    openalex_id?: string
    url?: string
    title?: string
  }
  outcome: 'unresolved' | 'error'
  error: string | null
  created_at: string
  archived_at: string | null
  retry_input: string | null
  updated_at: string | null
}

/** The durable capture records that still need a human decision. Pure read. */
export function getCaptureAttentionMessages(): Promise<CaptureAttentionMessage[]> {
  return api.get<CaptureAttentionMessage[]>('/inbox/messages')
}

export interface CaptureMessageActionResult {
  id: string
  action: 'archive' | 'retry'
  status?: 'archived'
  outcome?: 'resolved' | 'duplicate' | 'unresolved' | 'error'
  paper_id?: string | null
  title?: string | null
  error?: string | null
  archived_at?: string
}

/** One canonical mutation route for a failed capture record. Archive answers
 *  at once; retry resolves the link upstream in a background Activity job, so
 *  the POST returns the job envelope and this waits for the job's result. A
 *  link that still resolves to nothing fails the job, and the promise rejects
 *  with that reason; a job still going when the wait runs out resolves as
 *  `JobStillRunning`. */
export async function applyCaptureMessageAction(
  messageId: string,
  action:
    | { action: 'archive' }
    | { action: 'retry'; replacement_link: string },
): Promise<CaptureMessageActionResult | JobStillRunning> {
  const path = `/inbox/messages/${encodeURIComponent(messageId)}/action`
  if (action.action === 'archive') return api.post<CaptureMessageActionResult>(path, action)
  const job = await api.post<JobEnvelope>(path, action)
  return waitForActionJob<CaptureMessageActionResult>(job.job_id, { intervalMs: 750 })
}

/** Poll the capture channels now instead of waiting for the scheduled tick.
 *  Idempotent — messages already captured are skipped on their
 *  `(channel, external_id)` key, so pressing twice cannot duplicate a paper. */
/** One channel's sweep outcome. `reachable` is the connectivity proof: it is
 *  true whenever the fetch returned, so a sweep that captured nothing can still
 *  confirm the token, scopes, channel and bot membership all work. */
export interface InboxSweepChannel {
  channel: string
  /** Which channel was actually read, for display. */
  target?: string
  reachable?: boolean
  fetched?: number
  resolved?: number
  duplicate?: number
  unresolved?: number
  error?: number
  skipped_already_seen?: number
  fetch_error?: string
}

export interface InboxSweepResult {
  captured: number
  channels: InboxSweepChannel[]
  errors?: { channel: string; error: string }[]
  /** The job's verdict line ("Connected to #alma-inbox. No new links to capture."). */
  message?: string
}

/**
 * Check the capture channels now. The sweep runs as an Activity job; this
 * waits for it. A channel that could not be read fails the job, so the
 * promise rejects with the action that fixes it; a sweep still running when
 * the wait ends resolves as `JobStillRunning`.
 */
export async function sweepInboxNow(): Promise<InboxSweepResult | JobStillRunning> {
  const envelope = await api.post<JobEnvelope>('/inbox/sweep')
  return waitForActionJob<InboxSweepResult>(envelope.job_id, { timeoutMs: 120_000 })
}

export type UndoAspect = 'membership' | 'rating' | 'reading' | 'all' | 'last' | 'inbox'

/**
 * Per-aspect toggle-off: each PaperCard action button undoes only its own
 * effect. `membership` removes from library, `rating` clears the
 * like/love/dislike rating, `reading` clears the reading-list state, `all` is a
 * full neutral reset. Each deletes the matching signal events (the paper signal
 * is one store across surfaces, so this clears it everywhere).
 */
export function undoPaperFeedback(
  paperId: string,
  aspect: UndoAspect = 'all',
): Promise<{
  paper_id: string
  aspect: UndoAspect
  status: string | null
  rating: number | null
  reading_status: string
}> {
  return api.post(
    `/papers/${encodeURIComponent(paperId)}/undo-feedback?aspect=${aspect}`,
  )
}

export function completeOnboarding(outcome: WalkthroughCloseOutcome): Promise<void> {
  return api.post<void>('/onboarding/complete', { outcome })
}

export function resetOnboarding(): Promise<void> {
  return api.post<void>('/onboarding/reset')
}

/** How a walkthrough was closed: 'done' finished it, 'skipped' dismissed it. */
export type WalkthroughCloseOutcome = 'done' | 'skipped'

/** One walkthrough's stored state. `pending` alone decides whether it shows. */
export interface WalkthroughState {
  id: string
  current_version: number
  pending: boolean
  outcome: string | null
  recorded_version: number | null
  at: string | null
  source: string | null
}

export function getWalkthroughs(): Promise<{ walkthroughs: WalkthroughState[] }> {
  return api.get<{ walkthroughs: WalkthroughState[] }>('/onboarding/walkthroughs')
}

export function recordWalkthroughOutcome(
  id: string,
  outcome: WalkthroughCloseOutcome,
): Promise<WalkthroughState> {
  return api.post<WalkthroughState>(`/onboarding/walkthroughs/${encodeURIComponent(id)}/outcome`, { outcome })
}

export function replayWalkthrough(id: string): Promise<WalkthroughState> {
  return api.post<WalkthroughState>(`/onboarding/walkthroughs/${encodeURIComponent(id)}/replay`)
}

export function importWalkthroughFlags(ids: string[]): Promise<{ imported: string[]; ignored: string[] }> {
  return api.post<{ imported: string[]; ignored: string[] }>('/onboarding/walkthroughs/import', { ids })
}

// ── Home ──
export interface HomePaper {
  id: string
  title: string
  authors?: string | null
  year?: number | null
  journal?: string | null
  abstract?: string | null
  tldr?: string | null
  url?: string | null
  doi?: string | null
  status?: string | null
  rating?: number | null
  /** The reading axis (D2): 'reading' means on the reading list. */
  reading_status?: string | null
  /** Best available timestamp for reading-list ordering. */
  added_at?: string | null
  /** Capture provenance — Inbox items only, `null` for a paper that reached
   *  the Inbox by some route other than a capture channel. */
  capture_channel?: string | null
  captured_at?: string | null
}

/** One day of inflow in the Home sparkline. Oldest first. */
export interface HomeTrendPoint {
  /** Local calendar date, `YYYY-MM-DD`. */
  date: string
  feed: number
  discovery: number
}

/**
 * One subsystem on Home's status line: is it working, and how recently did it
 * do its job.
 *
 * Derived from local state, not a live probe — so `checked_at` is load-bearing:
 * a pill claims "last time we used this, it worked", never "it works now".
 *
 * `tier` is decided by the BACKEND and the frontend renders whatever arrives:
 *   `always`  — present even when green (the subsystems behind Home's figures)
 *   `plugin`  — an activated channel; absent entirely when deactivated
 *   `problem` — only sent when actually degraded
 * Healthy `problem` pills never reach the client at all, so the line is exactly
 * as long as it needs to be.
 */
export interface HomeStatusPill {
  key: string
  label: string
  state: 'ok' | 'warning' | 'failed' | 'running' | 'unknown' | 'off'
  /** The shared severity vocabulary — drives the dot colour. */
  severity: string
  /** The glanceable half: "96 monitors · 2d ago", "84% covered". */
  metric: string
  /** The sentence behind it, on hover. */
  detail: string
  tier: 'always' | 'problem'
  checked_at?: string | null
  href: string
}

/** The read-only daily research desk. One request powers the whole page. */
export interface HomeBrief {
  generated_at: string
  day_start: string
  timezone: string
  user_name: string | null
  activity: {
    feed: {
      today: number
      carryover: number
      by_monitor_type: {
        authors: number
        journals: number
        other: number
      }
    }
    discovery: {
      today: number
      carryover: number
      lenses_today: number
    }
    /** One figure per add-on that reports one. */
    addons: { id: string; label: string; hint: string; today: number; href: string }[]
    /** Daily inflow across the last 7 local days, oldest first. */
    trend: HomeTrendPoint[]
  }
  /** The status line under the figures — one pill per subsystem. */
  status: HomeStatusPill[]
  reading: {
    total: number
    items: HomePaper[]
  }
  /** Papers you sent yourself from another device (Slack, …) awaiting triage.
   *  The section hides itself when `total` is 0 — a capture queue notifies,
   *  it does not nag. See docs/concepts/inbox.md. */
  inbox: {
    total: number
    items: HomePaper[]
  }
  attention: {
    imports_pending: number
    monitors_need_resolution: number
    author_decisions: number
    /** `null` when the stored Health snapshots could not be READ — which is not
     *  zero. Home hides a zero-count chip, so an unreadable snapshot must say
     *  so rather than let Home imply nothing needs you. */
    critical_health: number | null
    /** Captures that reached ALMa but resolved to no paper (a link with no
     *  DOI, or an upstream failure). Recorded rather than dropped, so this is
     *  where they ask for a human. See docs/concepts/inbox.md. */
    inbox_unresolved: number
  }
}

export function getHomeBrief(timezone = Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC'): Promise<HomeBrief> {
  return api.get<HomeBrief>(`/home/brief?timezone=${encodeURIComponent(timezone)}`)
}

/** Stamp Feed owner review state for Home carryover after the inbox renders.
 * Feed's own New markers remain the union of latest refresh and last 24h. */
export function markFeedSeen(): Promise<{ last_seen_at: string }> {
  return api.post<{ last_seen_at: string }>('/feed/seen', {})
}
