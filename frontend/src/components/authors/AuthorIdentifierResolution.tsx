import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Loader2, Search } from 'lucide-react'

import {
  api,
  getApiErrorMessage,
  setAuthorIdentifiers,
  waitForAuthorLookup,
  type Author,
  type JobEnvelope,
} from '@/api/client'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { useAcceptUnidentified } from '@/components/authors/useAcceptUnidentified'
import { useToast, errorToast } from '@/hooks/useToast'
import { describeIdentityOutcome, type IdentityOutcomeMessage } from '@/lib/activity'
import { authorActionFailed } from '@/lib/authorActions'
import { formatDayTime } from '@/lib/format'
import { parseAlmaTimestamp } from '@/lib/utils'
import { invalidateAfterAuthorChange } from '@/lib/queryHelpers'
import { Alert } from '@/components/ui/alert'

interface OpenAlexCandidate {
  openalex_id: string
  display_name: string
  score: number
  institution?: string
}

interface ScholarCandidate {
  scholar_id: string
  display_name: string
  score: number
  affiliation?: string
  source?: string
  scholar_url?: string
}

interface CandidatesResponse {
  openalex: OpenAlexCandidate[]
  resolved?: { orcid?: string | null } | null
  /** When the stored candidates were looked up; null: never (offer "Look up"). */
  looked_up_at?: string | null
  /** A lookup still running for this author (the tab polls until it ends). */
  lookup_job_id?: string | null
  /** Sources the last lookup could not ask (an empty column then means "not asked"). */
  source_errors?: string[]
  scholar_manual_search_enabled?: boolean
  scholar_auto_scrape_enabled?: boolean
}

interface AuthorIdentifierResolutionProps {
  author: Author
  /** The verdict is in and nothing is left to do here: the panel closes. */
  onAccepted?: () => void
}

/**
 * Identifier diagnostics for one author — OpenAlex & Scholar candidate
 * lookup, manual Google Scholar scrape, and confirm. Formerly lived inline
 * on the Authors page as a separate dialog; now it's a tab inside
 * ``AuthorDetailPanel`` per the Authors page rehaul (decision 3).
 */
export function AuthorIdentifierResolution({ author, onAccepted }: AuthorIdentifierResolutionProps) {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  const [openalexId, setOpenalexId] = useState(author.openalex_id ?? '')
  const [scholarId, setScholarId] = useState(author.scholar_id ?? '')
  const [orcid, setOrcid] = useState(author.orcid ?? '')
  // A background lookup can store new ids while this tab is open (the panel refetches the
  // author): a field the person has not edited follows the stored value; an edit is kept.
  const stored = { openalex: author.openalex_id ?? '', scholar: author.scholar_id ?? '', orcid: author.orcid ?? '' }
  const [seenStored, setSeenStored] = useState(stored)
  if (seenStored.openalex !== stored.openalex || seenStored.scholar !== stored.scholar || seenStored.orcid !== stored.orcid) {
    setSeenStored(stored)
    if (openalexId === seenStored.openalex) setOpenalexId(stored.openalex)
    if (scholarId === seenStored.scholar) setScholarId(stored.scholar)
    if (orcid === seenStored.orcid) setOrcid(stored.orcid)
  }
  const [manualScholarCandidates, setManualScholarCandidates] = useState<ScholarCandidate[]>([])

  const [outcome, setOutcome] = useState<IdentityOutcomeMessage | null>(null)

  // A pure read of what the last identity lookup stored; polls while one runs.
  const candidateQuery = useQuery({
    queryKey: ['author-id-candidates', author.id],
    queryFn: () =>
      api.get<CandidatesResponse>(
        `/authors/${encodeURIComponent(author.id)}/id-candidates`,
      ),
    refetchInterval: (query) => (query.state.data?.lookup_job_id ? 2000 : false),
  })

  // "Look up" / "Look again": THE identity job, then read what it stored.
  const lookupMutation = useMutation({
    mutationFn: async () => {
      const envelope = await api.post<JobEnvelope>(
        `/authors/${encodeURIComponent(author.id)}/identity-profile-refresh`,
      )
      return waitForAuthorLookup(envelope)
    },
    onSuccess: (result) => {
      void invalidateAfterAuthorChange(queryClient, author.id)
      void candidateQuery.refetch()
      if (result) setOutcome(describeIdentityOutcome(author.name, result.identity))
    },
    onError: (err) => authorActionFailed(queryClient, 'Could not look up this author', err),
  })

  // The Scholar scrape runs as a background job (opt-in setting); wait for its result.
  const manualScholarSearchMutation = useMutation({
    mutationFn: async () => {
      const envelope = await api.post<JobEnvelope>(
        `/authors/${encodeURIComponent(author.id)}/search-scholar`,
      )
      return (await waitForAuthorLookup<{ candidates: ScholarCandidate[] }>(envelope)) ?? { candidates: [] }
    },
    onSuccess: (data) => {
      setManualScholarCandidates(data.candidates ?? [])
      if ((data.candidates ?? []).length === 0) {
        toast({
          title: 'No Scholar candidates found',
          description: 'Manual Google Scholar search did not return matches.',
        })
      }
    },
    onError: () =>
      errorToast(
        'Manual Scholar search failed',
        'Google Scholar scraping failed or is disabled in settings.',
      ),
  })

  // The one identifier save; the identity job checks what was typed and the tab
  // waits for its verdict (a mistyped id is flagged, not refused in the request).
  const confirmMutation = useMutation({
    mutationFn: async (payload: { openalex_id?: string; scholar_id?: string; orcid?: string }) => {
      const saved = await setAuthorIdentifiers(author.id, payload)
      return waitForAuthorLookup(saved.lookup)
    },
    onSuccess: (result) => {
      void invalidateAfterAuthorChange(queryClient, author.id)
      void candidateQuery.refetch()
      setOutcome(
        result
          ? describeIdentityOutcome(author.name, result.identity)
          : { title: 'Identifiers saved', description: 'Author identifiers saved.', tone: 'success' },
      )
    },
    onError: (err) => authorActionFailed(queryClient, 'Could not save identifiers', err),
  })

  // No candidate is right: the same terminal exit the Resolve identity dialog has.
  const acceptMutation = useAcceptUnidentified(onAccepted)
  const needsVerdict = ['error', 'no_match', 'needs_manual_review', 'unresolved'].includes(
    author.id_resolution_status ?? '',
  )
  const hasIdentifier = !!(openalexId.trim() || scholarId.trim() || orcid.trim())

  return (
    <div className="space-y-4">
      {candidateQuery.isError ? (
        <Alert variant="negative" className="flex items-center justify-between gap-3 px-3 py-2">
          <p className="min-w-0 text-xs">
            Candidate search failed: {getApiErrorMessage(candidateQuery.error)}. You can still paste
            an identifier below.
          </p>
          <Button size="sm" variant="outline" className="shrink-0" onClick={() => candidateQuery.refetch()}>
            Retry
          </Button>
        </Alert>
      ) : null}
      {outcome ? (
        <Alert variant={outcome.tone} className="px-3 py-2">
          <p className="text-xs font-medium">{outcome.title}</p>
          <p className="text-xs">{outcome.description}</p>
        </Alert>
      ) : null}
      <div className="flex items-center justify-between gap-3">
        <p className="text-xs text-slate-500">
          {candidateQuery.data?.lookup_job_id || lookupMutation.isPending
            ? 'Looking this author up…'
            : candidateQuery.data?.looked_up_at
              ? `Candidates from the lookup of ${formatDayTime(parseAlmaTimestamp(candidateQuery.data.looked_up_at))}.`
              : 'Not looked up yet.'}
          {(candidateQuery.data?.source_errors ?? []).length > 0
            ? ` Could not ask: ${(candidateQuery.data?.source_errors ?? []).join('; ')}.`
            : ''}
        </p>
        <Button
          size="sm"
          variant="outline"
          className="shrink-0"
          onClick={() => lookupMutation.mutate()}
          disabled={lookupMutation.isPending || !!candidateQuery.data?.lookup_job_id}
        >
          {lookupMutation.isPending || candidateQuery.data?.lookup_job_id ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin" />
          ) : (
            <Search className="h-3.5 w-3.5" />
          )}
          {candidateQuery.data?.looked_up_at ? 'Look again' : 'Look up'}
        </Button>
      </div>
      <section>
        <p className="mb-2 text-xs font-medium uppercase tracking-wide text-slate-500">
          OpenAlex candidates
        </p>
        {candidateQuery.isLoading ? (
          <p className="text-xs text-slate-400">Loading candidates...</p>
        ) : (
          <div className="space-y-2">
            {(candidateQuery.data?.openalex ?? []).slice(0, 3).map((c) => (
              <div
                key={c.openalex_id}
                className="flex items-center justify-between gap-3 rounded-control border border-divider px-2 py-1.5"
              >
                <div className="min-w-0">
                  <p className="truncate text-xs font-medium text-slate-700">{c.display_name}</p>
                  <p className="truncate text-caption text-slate-500">
                    {c.openalex_id} · score {c.score}
                  </p>
                </div>
                <Button size="sm" variant="outline" onClick={() => setOpenalexId(c.openalex_id)}>
                  Use
                </Button>
              </div>
            ))}
            {candidateQuery.data?.looked_up_at && candidateQuery.data.openalex.length === 0 ? (
              <p className="text-xs text-slate-400">
                No OpenAlex candidates. Paste an identifier, merge a duplicate, or choose
                Can&apos;t identify.
              </p>
            ) : null}
          </div>
        )}
      </section>

      <section>
        <div className="mb-2 flex items-center justify-between">
          <p className="text-xs font-medium uppercase tracking-wide text-slate-500">
            Google Scholar
          </p>
          {candidateQuery.data?.scholar_manual_search_enabled ? (
            <Button
              size="sm"
              variant="outline"
              onClick={() => manualScholarSearchMutation.mutate()}
              disabled={manualScholarSearchMutation.isPending}
            >
              {manualScholarSearchMutation.isPending ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <Search className="h-3.5 w-3.5" />
              )}
              Search Google Scholar
            </Button>
          ) : null}
        </div>
        <div className="space-y-2">
          {manualScholarCandidates.length > 0 ? (
            <>
              <p className="pt-1 text-xs font-medium text-warning-700">Manual scrape results</p>
              {manualScholarCandidates.slice(0, 3).map((c) => (
                <Alert variant="warning" layout="row"
                  key={`manual-${c.scholar_id}`}
                  className="justify-between gap-3 px-2 py-1.5"
                >
                  <div className="min-w-0">
                    <p className="truncate text-xs font-medium text-slate-700">
                      {c.display_name || c.scholar_id}
                    </p>
                    <p className="truncate text-caption text-slate-500">
                      {c.scholar_id} · score {c.score}
                    </p>
                  </div>
                  <Button size="sm" variant="outline" onClick={() => setScholarId(c.scholar_id)}>
                    Use
                  </Button>
                </Alert>
              ))}
            </>
          ) : null}
          {manualScholarCandidates.length === 0 ? (
            <p className="text-xs text-slate-400">
              A Google Scholar id comes from the author&apos;s ORCID profile links, or paste one below.
            </p>
          ) : null}
        </div>
        {candidateQuery.data?.scholar_manual_search_enabled ? (
          <p className="mt-1 text-caption text-slate-500">
            Manual search uses scraping and may fail due to rate limits.
          </p>
        ) : null}
      </section>

      <div className="grid gap-2 sm:grid-cols-3">
        <Input
          placeholder="OpenAlex ID (A...)"
          value={openalexId}
          onChange={(e) => setOpenalexId(e.target.value)}
        />
        <Input
          placeholder="Scholar ID"
          value={scholarId}
          onChange={(e) => setScholarId(e.target.value)}
        />
        <Input
          placeholder="ORCID (0000-0000-0000-0000)"
          value={orcid}
          onChange={(e) => setOrcid(e.target.value)}
        />
      </div>

      {author.id_resolution_reason ? (
        <p className="text-xs text-slate-500">Last reason: {author.id_resolution_reason}</p>
      ) : null}

      <div className="flex justify-end gap-2">
        {needsVerdict ? (
          <Button
            size="sm"
            variant="ghost"
            onClick={() => acceptMutation.mutate({ id: author.id, name: author.name })}
            disabled={acceptMutation.isPending || confirmMutation.isPending}
            title="No candidate is this person. They stay, and stop being flagged."
          >
            {acceptMutation.isPending ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
            Can&apos;t identify
          </Button>
        ) : null}
        <Button
          size="sm"
          onClick={() =>
            confirmMutation.mutate({
              openalex_id: openalexId.trim() || undefined,
              scholar_id: scholarId.trim() || undefined,
              orcid: orcid.trim() || undefined,
            })
          }
          disabled={confirmMutation.isPending || acceptMutation.isPending || !hasIdentifier}
        >
          {confirmMutation.isPending ? <Loader2 className="h-4 w-4 animate-spin" /> : null}
          Save identifiers
        </Button>
      </div>
    </div>
  )
}
