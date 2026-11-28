/**
 * Activity / operation classification shared by the Activity pane and the
 * operation-toast hook.
 *
 * ALMa runs two kinds of jobs:
 *  - **User-meaningful operations** — something the user explicitly started
 *    (a lens refresh, a feed refresh, following an author, an import). These
 *    show normally in the Activity pane and raise exactly one outcome toast.
 *  - **Background plumbing** — work ALMa schedules for itself: cache
 *    materialization (`materialize_*`, trigger `auto`), per-paper/author
 *    hydration (`auto:paper_insert`, `auto:author_follow`), scheduled sweeps
 *    (`scheduler`), and retrieval lane subtasks (`subtask`). These are muted
 *    in the pane and never toast — surfacing them as first-class activity was
 *    the source of the "76 entries/toasts per refresh" noise.
 *
 * Classification keys off `trigger_source`, the single field every job stamps
 * (see `set_job_status` in src/alma/api/scheduler.py).
 */
/** How a batch job went, from `alma/core/operations/batch_outcome.py`. */
export interface BatchOutcome {
  attempted: number
  succeeded: number
  failed: number
  incomplete: number
  noun: string
  state: 'clean' | 'partial' | 'failed'
}

/**
 * The word to show for a run. A partial sweep is `completed` in the ledger on
 * purpose, so Health stays quiet about a routine retry; only its badge says
 * "partial". Nothing else may branch on this: the status stays the truth for
 * every reader that needs a verdict.
 */
export function runDisplayStatus(status: string, batch?: unknown): string {
  const partial =
    status === 'completed' && (batch as BatchOutcome | null | undefined)?.state === 'partial'
  return partial ? 'partial' : status
}

/**
 * A background run that found nothing to do (`noop`): every periodic job leaves
 * one such row per tick (task 113), so they fold away unless asked for. They
 * stay in the data: `GET /api/v1/activity?status=running` and the status
 * filter still see every run.
 */
export function isIdleBackgroundRun(op: { status?: string | null; trigger_source?: string | null }): boolean {
  return op.status === 'noop' && isBackgroundTriggerSource(op.trigger_source)
}

export function isBackgroundTriggerSource(src?: string | null): boolean {
  if (!src) return false // null/unknown → treat as foreground (user-meaningful)
  return (
    src === 'auto' ||
    src.startsWith('auto:') ||
    // A follow-on of a user's action (`user:<reason>`, the hydration a save or
    // follow starts) runs to its end as part of that action, but it is still
    // plumbing under it: no toast or top-level row of its own.
    src.startsWith('user:') ||
    src === 'scheduler' ||
    src === 'subtask'
  )
}

export interface LaunchMessage {
  title: string
  description: string
}

/**
 * Toast for a request that ENQUEUED a background job — the ONE wording for
 * "started / already running / nothing to do", whatever surface launched it.
 *
 * Eight components used to spell this themselves ("Refresh queued", "Resolve
 * started", "Smart tagging started", "Already running" …), each with its own
 * idea of what to say about the job. `label` names the operation; the
 * backend's `message`, when it sends one, is the most specific thing to show
 * and wins; `startedDetail` replaces the generic Activity pointer for a
 * surface with something better to say. Takes any envelope-shaped response
 * (`JobEnvelope`, `RunMaintenanceResponse`, …).
 */
export function describeJobLaunch(
  envelope: { status?: string | null; job_id?: string | null; message?: string | null } | null | undefined,
  label: string,
  { startedDetail }: { startedDetail?: string } = {},
): LaunchMessage {
  const status = String(envelope?.status ?? '')
  const jobId = envelope?.job_id
  const message = envelope?.message || undefined
  if (status === 'already_running') {
    return {
      title: `${label} already running`,
      description: message ?? (jobId ? `Job ${jobId} is still going. Track it in Activity.` : 'Track it in Activity.'),
    }
  }
  if (status === 'noop') {
    return { title: 'Nothing to run', description: message ?? 'No eligible items.' }
  }
  return {
    title: `${label} started`,
    description: message ?? startedDetail ?? (jobId ? `Job ${jobId} — track it in Activity.` : 'Track it in Activity.'),
  }
}

/**
 * Toast for what an author lookup concluded (the one background identity job),
 * the ONE wording wherever a person waited for it: Add author, the identifier
 * saves, the candidates tab's "Look again".
 */
export interface IdentityOutcomeMessage extends LaunchMessage {
  /** Alert tone for an inline display: confirmed, needs a person, or failed. */
  tone: 'success' | 'warning' | 'negative' | 'info'
}

/** How the identity lookup confirmed an author, one sentence each (keys: `author_identity.METHOD_CONFIDENCE`). */
const IDENTITY_METHOD_SENTENCES: Record<string, string> = {
  orcid_direct: 'ORCID and OpenAlex agree.',
  openalex_provided: 'OpenAlex knows the id it already had.',
  scholar_bridge: 'Found through the Google Scholar profile.',
  title_overlap: 'Its paper titles match one OpenAlex profile.',
  local_authorship: 'Found in the author lists of your papers.',
  name_search: 'Found by a name search.',
}

export function describeIdentityOutcome(
  fallbackName: string,
  identity:
    | { name?: string | null; status?: string | null; method?: string | null; reason?: string | null }
    | null
    | undefined,
): IdentityOutcomeMessage {
  // The lookup's stored name wins: Add author by ORCID starts with the ORCID as a placeholder name.
  const name = identity?.name || fallbackName
  const status = String(identity?.status ?? '')
  const reason = identity?.reason || undefined
  if (status === 'resolved_auto' || status === 'resolved_manual') {
    const method = identity?.method && identity.method !== 'none' ? identity.method : ''
    const sentence = method ? (IDENTITY_METHOD_SENTENCES[method] ?? `Confirmed via ${method.replace(/_/g, ' ')}.`) : 'Confirmed.'
    return { title: `${name}: identity confirmed`, description: sentence, tone: 'success' }
  }
  if (status === 'needs_manual_review') {
    return {
      title: `${name}: needs your review`,
      description: reason ?? 'More than one profile fits. Pick one in Authors.',
      tone: 'warning',
    }
  }
  if (status === 'error') {
    return { title: `${name}: identity problem`, description: reason ?? 'The lookup could not confirm this author.', tone: 'negative' }
  }
  if (status === 'no_match') {
    return { title: `${name}: no profile found`, description: reason ?? 'No source knows this author.', tone: 'warning' }
  }
  return { title: `${name}: looked up`, description: reason ?? 'See the author for details.', tone: 'info' }
}

