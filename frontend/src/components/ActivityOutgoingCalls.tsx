import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Globe } from 'lucide-react'

import { api } from '@/api/client'
import { DisclosurePanel } from '@/components/ui/disclosure-panel'
import { StatusBadge, type StatusBadgeTone } from '@/components/ui/status-badge'
import { formatBytes, formatDayTime, plural } from '@/lib/format'
import { parseAlmaTimestamp } from '@/lib/utils'

/** One HTTP attempt to an outside service (`GET /activity/{job_id}/calls`). */
interface OutgoingCall {
  id: number
  at: string
  source: string
  method: string
  host: string | null
  endpoint: string
  attempt: number
  status: number | null
  error: string | null
  latency_ms: number
  response_bytes: number | null
  retry_after: string | null
  key_sent: boolean
  key_accepted: boolean | null
  excerpt: string | null
}

/** One source's counts for a job (`GET /activity/{job_id}/calls/summary`). */
interface OutgoingCallCount {
  source: string
  calls: number
  failed: number
  retries: number
  rate_limited: number
  key_sent: number
  key_rejected: number
  total_ms: number
  response_bytes: number
}

/** Calls listed when the fold opens; the summary counts every call. */
const CALL_PAGE = 200

/** A 2xx is plumbing (neutral), a 429 a warning, anything else, no answer, or a 2xx
 *  that carries an error in its body (Slack's `ok: false`), a failure. */
function statusTone(call: OutgoingCall): StatusBadgeTone {
  if (call.status === 429) return 'warning'
  if (call.status != null && call.status >= 200 && call.status < 300 && !call.error) return 'neutral'
  return 'negative'
}

/** Whether a key went out and what the service made of it; null when none was sent. */
function keyVerdict(call: OutgoingCall): { label: string; tone: StatusBadgeTone } | null {
  if (!call.key_sent) return null
  if (call.key_accepted === true) return { label: 'key accepted', tone: 'positive' }
  if (call.key_accepted === false) return { label: 'key refused', tone: 'negative' }
  return { label: 'key sent', tone: 'neutral' }
}

function callTime(at: string): string {
  try {
    return formatDayTime(parseAlmaTimestamp(at))
  } catch {
    return at
  }
}

/**
 * Activity → operation detail: every request the operation sent to an outside
 * service (one row per attempt, `core.call_log`). Hidden when the operation
 * made none. The counts per source show without opening; the rows load when the
 * fold opens.
 */
export function ActivityOutgoingCalls({ jobId, active }: { jobId: string; active: boolean }) {
  const [open, setOpen] = useState(false)
  const path = `/activity/${encodeURIComponent(jobId)}/calls`
  const summaryQuery = useQuery({
    queryKey: ['activity-operation-calls-summary', jobId],
    queryFn: () => api.get<OutgoingCallCount[]>(`${path}/summary`),
    refetchInterval: active ? 5000 : false,
  })
  const callsQuery = useQuery({
    queryKey: ['activity-operation-calls', jobId],
    queryFn: () => api.get<OutgoingCall[]>(`${path}?limit=${CALL_PAGE}`),
    enabled: open,
    refetchInterval: open && active ? 5000 : false,
  })

  if (summaryQuery.error instanceof Error) {
    return (
      <div className="border-b border-slate-100 px-4 py-3 text-xs text-critical-700">
        Outgoing calls could not be loaded: {summaryQuery.error.message}
      </div>
    )
  }
  const sources = summaryQuery.data ?? []
  const total = sources.reduce((sum, row) => sum + row.calls, 0)
  if (total === 0) return null
  const failed = sources.reduce((sum, row) => sum + row.failed, 0)
  const refused = sources.reduce((sum, row) => sum + row.key_rejected, 0)
  const calls = callsQuery.data ?? []

  return (
    <div className="border-b border-slate-100 px-4 py-3">
      <DisclosurePanel
        title="Outgoing calls"
        description="Every request this operation sent to an outside service, one row per attempt."
        icon={Globe}
        open={open}
        onOpenChange={setOpen}
        contentClassName="px-4 pb-3"
        meta={
          <div className="flex flex-wrap gap-1.5">
            {sources.map((row) => (
              <StatusBadge key={row.source} tone="neutral" size="sm" className="normal-case tracking-normal">
                {row.source}
                <span className="font-mono">{row.calls}</span>
              </StatusBadge>
            ))}
            {failed > 0 && (
              <StatusBadge tone="negative" size="sm">
                {failed} failed
              </StatusBadge>
            )}
            {refused > 0 && (
              <StatusBadge tone="negative" size="sm">
                {plural(refused, 'key refused', 'keys refused')}
              </StatusBadge>
            )}
          </div>
        }
      >
        {callsQuery.error instanceof Error ? (
          <p className="text-xs text-critical-700">Could not load the calls: {callsQuery.error.message}</p>
        ) : callsQuery.isLoading ? (
          <p className="text-xs text-slate-400">Loading calls…</p>
        ) : (
          <div className="divide-y divide-slate-100">
            {calls.map((call) => {
              const key = keyVerdict(call)
              return (
                <div key={call.id} className="py-2 text-xs">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <StatusBadge tone={statusTone(call)} size="sm" className="font-mono">
                      {call.status ?? 'no answer'}
                    </StatusBadge>
                    <span className="font-medium text-slate-700">{call.source}</span>
                    {call.attempt > 1 && (
                      <StatusBadge tone="neutral" size="sm">
                        attempt {call.attempt}
                      </StatusBadge>
                    )}
                    {key && (
                      <StatusBadge tone={key.tone} size="sm">
                        {key.label}
                      </StatusBadge>
                    )}
                    {call.retry_after && (
                      <StatusBadge tone="warning" size="sm">
                        Retry-After {call.retry_after}
                      </StatusBadge>
                    )}
                    <span className="ml-auto tabular-nums text-slate-500">
                      {call.latency_ms} ms
                      {call.response_bytes != null && ` · ${formatBytes(call.response_bytes)}`}
                      {` · ${callTime(call.at)}`}
                    </span>
                  </div>
                  <p className="mt-1 break-all font-mono text-2xs text-slate-600">
                    {call.method} {call.host ?? ''}
                    {call.endpoint}
                  </p>
                  {call.error && <p className="mt-1 break-words text-critical-700">{call.error}</p>}
                  {call.excerpt && (
                    <pre className="mt-1 max-h-40 overflow-auto whitespace-pre-wrap break-all border-l-2 border-critical-500 pl-2 font-mono text-2xs text-slate-600">
                      {call.excerpt}
                    </pre>
                  )}
                </div>
              )
            })}
            {total > calls.length && calls.length > 0 && (
              <p className="pt-2 text-2xs text-slate-400">
                Showing the first {calls.length} of {total} calls.
              </p>
            )}
          </div>
        )}
      </DisclosurePanel>
    </div>
  )
}
