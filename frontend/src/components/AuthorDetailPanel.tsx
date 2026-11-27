import { useEffect, type ComponentType, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertCircle,
  BookOpen,
  Compass,
  Database,
  ExternalLink,
  GitMerge,
  Loader2,
  Newspaper,
  RefreshCw,
  Trash2,
  UserMinus,
  UserPlus,
} from 'lucide-react'

import {
  api,
  applyPaperAction,
  followAuthor,
  getApiErrorMessage,
  getAuthorDetail,
  listAuthorOpenAlexWorks,
  rejectAuthorSuggestion,
  isStillRunning,
  onlineImportSave,
  softRemoveAuthor,
  unfollowAuthor,
  updateReadingStatus,
  type Author,
  type AuthorDetail,
  type AuthorSuggestion,
  type OpenAlexWork,
  type Publication,
} from '@/api/client'
import { PaperActionBar, type PaperReaction } from '@/components/discovery/PaperActionBar'
import { PaperCard, type PaperCardPaper } from '@/components/shared'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { LoadingState } from '@/components/ui/LoadingState'
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { StatusBadge } from '@/components/ui/status-badge'
import { monitorHealthTone } from '@/components/ui/status-badge-tones'
import { AuthorMergeDialog } from '@/components/authors/AuthorMergeDialog'
import { AuthorMergeHistory } from '@/components/authors/AuthorMergeHistory'
import { ConfirmDialog } from '@/components/library'
import { AuthorSignalBar } from '@/components/authors/AuthorSignalBar'
import { AuthorIdentifierResolution } from '@/components/authors/AuthorIdentifierResolution'
import { useToast, errorToast, stillRunningToast } from '@/hooks/useToast'
import { useOfferUndo, usePaperUndo } from '@/hooks/usePaperUndo'
import { navigateTo } from '@/lib/hashRoute'
import { describeJobLaunch } from '@/lib/activity'
import { reactionFromRating } from '@/lib/reactions'
import {
  invalidateAfterAuthorChange,
  invalidateAfterPaperMutation,
  invalidateQueries,
} from '@/lib/queryHelpers'
import { formatDate, formatNumber, truncate } from '@/lib/utils'
import { formatPercent, formatYearMonth } from '@/lib/format'
import { SubPanel } from '@/components/ui/sub-panel'

interface AuthorDetailPanelProps {
  author: Author | null
  open: boolean
  onOpenChange: (open: boolean) => void
  /**
   * When the dialog is opened from the Suggested rail, no local author row
   * exists in the DB yet, so the detail fetch will 404. Passing the
   * originating suggestion lets the overview stay populated (sample titles,
   * shared topics) and hides the error state.
   */
  suggestion?: AuthorSuggestion | null
  /**
   * Invoked after a destructive action (delete) resolves. The parent is
   * expected to close the dialog and invalidate its author queries.
   */
  onDeleted?: (author: Author) => void
  /** The tab to open on. A Needs attention review starts on Identifiers. */
  initialTab?: 'identifiers'
  /** Marks the user's own author profile (set during onboarding). */
  isOwner?: boolean
}

type Scope = 'all' | 'library' | 'background' | 'openalex'

function MetricCard({
  label,
  value,
  icon: Icon,
}: {
  label: string
  value: string | number
  icon: ComponentType<{ className?: string }>
}) {
  return (
    <Card className="p-3">
      <div className="flex items-center gap-2 text-xs font-medium uppercase tracking-wide text-slate-500">
        <Icon className="h-3.5 w-3.5" />
        {label}
      </div>
      <p className="mt-2 text-xl font-semibold text-alma-800">{value}</p>
    </Card>
  )
}

/** Toast title after an Add / Like / Love lands — local-row and OpenAlex saves alike. */
const SAVED_ACTION_LABELS: Record<'add' | 'like' | 'love', string> = {
  add: 'Saved to Library',
  like: 'Liked',
  love: 'Loved',
}

function scopeDescription(scope: Scope): string {
  if (scope === 'library') return 'Curated library papers only.'
  if (scope === 'background') return 'Tracked background corpus outside the curated library.'
  if (scope === 'openalex')
    return "Full bibliography pulled live from OpenAlex. Save individual works to add them to your local DB."
  return 'All papers in your local DB for this author.'
}

function PublicationRow({
  publication,
  onAction,
  onReading,
  onUndo,
}: {
  publication: Publication
  onAction: (paperId: string, action: 'add' | 'like' | 'love') => void
  onReading: (paperId: string, status: 'reading' | 'done' | 'excluded' | null) => void
  onUndo: (paperId: string, aspect: 'membership' | 'rating' | 'reading') => void
}) {
  const isSaved = publication.status === 'library'
  const reaction = reactionFromRating(publication.rating)
  const cardPaper: PaperCardPaper = {
    id: publication.id,
    title: publication.title,
    authors: publication.authors,
    year: publication.year ?? null,
    journal: publication.journal ?? undefined,
    url: publication.url ?? undefined,
    doi: publication.doi ?? undefined,
    publication_date: publication.publication_date ?? undefined,
    cited_by_count: publication.cited_by_count ?? 0,
    rating: publication.rating ?? undefined,
    tldr: publication.tldr ?? null,
    influential_citation_count: publication.influential_citation_count ?? 0,
    global_signal_score: publication.global_signal_score ?? 0,
    status: publication.status ?? undefined,
  }
  const readingStatusSlot = (
    <Select
      value={publication.reading_status ?? '__none__'}
      onValueChange={(v) =>
        onReading(
          publication.id,
          v === '__none__' ? null : (v as 'reading' | 'done' | 'excluded'),
        )
      }
    >
      <SelectTrigger className="h-7 w-[130px] text-xs">
        <SelectValue placeholder="Reading" />
      </SelectTrigger>
      <SelectContent>
        <SelectItem value="__none__">Not on list</SelectItem>
        <SelectItem value="reading">Reading</SelectItem>
        <SelectItem value="done">Done</SelectItem>
        <SelectItem value="excluded">Excluded</SelectItem>
      </SelectContent>
    </Select>
  )
  return (
    <PaperCard
      paper={cardPaper}
      size="compact"
      isSaved={isSaved}
      reaction={reaction}
      readingStatusSlot={readingStatusSlot}
      onAdd={() => onAction(publication.id, 'add')}
      onLike={() => onAction(publication.id, 'like')}
      onLove={() => onAction(publication.id, 'love')}
      onUndo={(aspect) => onUndo(publication.id, aspect)}
    />
  )
}

function OpenAlexWorkRow({
  work,
  onSave,
  pending,
}: {
  work: OpenAlexWork
  onSave: (action: 'add' | 'like' | 'love') => void
  pending: boolean
}) {
  const savedReaction: PaperReaction = work.already_in_db
    ? reactionFromRating(work.local_rating)
    : null
  const savedInLibrary = work.already_in_db && work.local_status === 'library'

  return (
    <SubPanel variant="flat" padded={false}  className="space-y-2 p-3 shadow-paper-sm">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0 flex-1">
          <p className="text-sm font-medium text-alma-800">
            {truncate(work.title ?? 'Untitled', 140)}
          </p>
          <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-slate-500">
            {/* Date renders as inline text (same shape as PaperCard's
                meta line: "Feb 2024" via en-GB short month). Dropping
                the date Badge keeps the meta strip flat — bubbles in
                this row are reserved for membership state, not
                metadata. */}
            {(() => {
              const pubDate = (work.publication_date || '').trim()
              const formatted = formatYearMonth(pubDate)
              if (formatted) {
                return (
                  <span className="tabular-nums" title={pubDate}>
                    {formatted}
                  </span>
                )
              }
              if (work.year != null) return <span className="tabular-nums">{work.year}</span>
              return null
            })()}
            {work.journal ? <span>{truncate(work.journal, 40)}</span> : null}
            {(work.cited_by_count ?? 0) > 0 ? (
              <span>{formatNumber(work.cited_by_count ?? 0)} cited</span>
            ) : null}
            {/* Membership chips ride the brand Folio-blue translucent
                tone (`info`) so they read as "metadata stamp" against
                the off-white row, consistent with the rest of the
                Authors / Suggestions surfaces. */}
            {work.already_in_db ? (
              <StatusBadge tone="info" size="sm">
                In DB{work.local_status === 'library' ? ' · Library' : ''}
              </StatusBadge>
            ) : (
              <StatusBadge tone="info" size="sm">
                OpenAlex
              </StatusBadge>
            )}
          </div>
        </div>
        {work.url ? (
          <a
            href={work.url}
            target="_blank"
            rel="noopener noreferrer"
            className="shrink-0 rounded-control p-1 text-slate-400 hover:text-alma-600"
            aria-label="Open work on OpenAlex"
          >
            <ExternalLink className="h-3.5 w-3.5" />
          </a>
        ) : null}
      </div>
      <div className="flex items-center justify-between gap-2 pt-1">
        <PaperActionBar
          compact
          isSaved={savedInLibrary}
          reaction={savedReaction}
          onAdd={() => onSave('add')}
          onLike={() => onSave('like')}
          onLove={() => onSave('love')}
          disabled={pending}
        />
      </div>
    </SubPanel>
  )
}

/**
 * Author detail primitive — the single place every Authors surface
 * (Suggested / Followed / Corpus) opens on row click. Mirrors
 * `PaperDetailPanel`: controlled open state, lazy fetch on open, graceful
 * fallback to the caller-provided Author record if the detail request
 * fails.
 *
 * Three tabs:
 *   Overview      — profile metrics, signal bar, top topics, monitor state
 *   Publications  — existing publications list with scope filter
 *   Identifiers   — OpenAlex / Scholar candidate resolution diagnostics
 */
export function AuthorDetailPanel({
  author,
  open,
  onOpenChange,
  suggestion,
  onDeleted,
  initialTab,
  isOwner,
}: AuthorDetailPanelProps) {
  const queryClient = useQueryClient()
  const undoMutation = usePaperUndo()
  const { offerUndo, offerReadingUndo } = useOfferUndo()
  const { toast } = useToast()
  const [confirmingDelete, setConfirmingDelete] = useState(false)

  // If this dialog was opened from a Suggested card, the `author` object is
  // synthesized from the suggestion and has no row in the local DB — the
  // detail and publications endpoints will 404. Skip those fetches but
  // keep the OpenAlex bibliography scope accessible so the user can
  // browse their work before following.
  const isSuggestionOnly = !!suggestion && !author?.added_at
  // Whether `resolved` is a real `authors` row (vs. a pure OpenAlex candidate
  // synthesized from a suggestion). Soft-remove needs a row; merge works for
  // BOTH — a row-less candidate is absorbed by its OpenAlex id (recorded as
  // an alias of the surviving author, papers reattached — no throwaway row).
  // Non-suggestion opens always have a row.
  const hasAuthorRow = !suggestion || !!suggestion.existing_author_id
  const canMerge = hasAuthorRow || !!suggestion?.openalex_id
  const [scope, setScope] = useState<Scope>(isSuggestionOnly ? 'openalex' : 'all')
  const [mergeOpen, setMergeOpen] = useState(false)
  const [activeTab, setActiveTab] = useState<string>(initialTab ?? 'overview')
  // The panel stays mounted between authors: each opening starts on its own tab.
  useEffect(() => {
    if (open) setActiveTab(initialTab ?? 'overview')
  }, [open, author?.id, initialTab])

  const detailQuery = useQuery({
    queryKey: ['author-detail', author?.id],
    queryFn: () => getAuthorDetail(author!.id),
    enabled: open && !!author?.id && !isSuggestionOnly,
    retry: false,
  })

  const pubsQuery = useQuery({
    queryKey: ['author-publications', author?.id, scope],
    queryFn: () =>
      api.get<Publication[]>(
        `/authors/${encodeURIComponent(author!.id)}/publications?scope=${scope}&order=recent`,
      ),
    // Only fetch local publications for the three local scopes; 'openalex'
    // has its own query below and suggestion-opened dialogs have no local
    // author row at all.
    enabled: open && !!author?.id && !isSuggestionOnly && scope !== 'openalex',
    retry: false,
  })

  const openalexQuery = useQuery({
    queryKey: ['author-openalex-works', author?.id],
    queryFn: () => listAuthorOpenAlexWorks(author!.id, { perPage: 50 }),
    // OpenAlex lookup works from a bare author OpenAlex id too, so we
    // allow suggestion-opened dialogs to fetch it (unlike the local
    // /publications endpoint).
    enabled: open && !!author?.id && scope === 'openalex',
    retry: false,
    staleTime: 60_000,
  })

  const fallbackAuthor = author
  const detail: AuthorDetail | null = detailQuery.data ?? null
  const resolved: Author = detail?.author ?? (fallbackAuthor as Author)
  const isFollowed = resolved?.author_type === 'followed'

  const followMutation = useMutation({
    // `resolved.id` may be a bare OpenAlex id for suggestion-only opens —
    // the follow endpoint resolves/creates the row; passing the name keeps
    // a freshly created row human-readable.
    mutationFn: () => followAuthor(resolved.id, true, resolved.name),
    onSuccess: () => {
      void invalidateQueries(
        queryClient,
        ['authors'],
        ['library-followed-authors'],
        ['author-suggestions'],
        ['author-detail', resolved.id],
      )
      toast({ title: 'Followed', description: `${resolved.name} is now followed.` })
    },
    onError: () => errorToast('Error', 'Failed to follow author.'),
  })

  const unfollowMutation = useMutation({
    mutationFn: () => unfollowAuthor(resolved.id),
    onSuccess: () => {
      void invalidateQueries(
        queryClient,
        ['authors'],
        ['library-followed-authors'],
        ['author-detail', resolved.id],
      )
      toast({ title: 'Unfollowed', description: `${resolved.name} is no longer followed.` })
    },
    onError: () => errorToast('Error', 'Failed to unfollow author.'),
  })

  // Deep refresh consolidation (2026-04-24): `deep-refresh` and
  // `history-backfill` now share the same backend operation_key
  // (`authors.deep_refresh:{id}`) and route through the modern
  // OpenAlex-backed backfill. One button, one job per author.
  const refreshMutation = useMutation({
    mutationFn: () =>
      api.post<{ status?: string; job_id?: string }>(
        `/authors/${encodeURIComponent(resolved.id)}/deep-refresh`,
      ),
    onSuccess: (data) => {
      void invalidateAfterAuthorChange(queryClient, resolved.id)
      toast(describeJobLaunch(data, `Refresh of ${resolved.name}`))
    },
    onError: () => errorToast('Error', 'Failed to start author refresh.'),
  })

  // Remove = dismiss the suggestion (so it stops resurfacing) + soft-remove the
  // author row (D3 — reversible, provenance kept). The word stays apart from the
  // hard "Delete author" in needs-attention. A suggestion-only candidate
  // has no row, so the dismiss is the whole action.
  const deleteMutation = useMutation({
    mutationFn: async () => {
      if (suggestion?.openalex_id) {
        await rejectAuthorSuggestion(suggestion.openalex_id, suggestion.suggestion_type)
      }
      if (hasAuthorRow) {
        await softRemoveAuthor(resolved.id)
      }
    },
    onSuccess: () => {
      void invalidateAfterAuthorChange(queryClient)
      void invalidateQueries(queryClient, ['author-suggestions'])
      toast({
        title: hasAuthorRow ? 'Author removed' : 'Suggestion dismissed',
        description: hasAuthorRow
          ? `${resolved.name} was removed${suggestion ? ' and the suggestion dismissed' : ''}.`
          : `Dismissed ${resolved.name} — it won't resurface.`,
      })
      setConfirmingDelete(false)
      onDeleted?.(resolved)
      onOpenChange(false)
    },
    onError: (err) => errorToast('Could not remove the author', getApiErrorMessage(err)),
  })

  // Add / Like / Love on an author's paper: the ONE paper-action route, so it
  // means what it means everywhere — rating per the backend contract AND the
  // feedback signal. It used `POST /library/saved` with a hand-picked star
  // value, which set a rating but recorded no signal: a Like here never reached
  // Discovery.
  const paperActionMutation = useMutation({
    mutationFn: ({ paperId, action }: { paperId: string; action: 'add' | 'like' | 'love' }) =>
      applyPaperAction(paperId, action, { surface: 'papers' }),
    onSuccess: (_data, { paperId, action }) => {
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['author-publications', resolved?.id], ['likes'])
      toast({ title: SAVED_ACTION_LABELS[action], action: offerUndo(paperId) })
    },
    onError: (err) => errorToast('Could not apply that', getApiErrorMessage(err)),
  })

  const saveOpenAlexMutation = useMutation({
    mutationFn: ({
      work,
      action,
    }: {
      work: OpenAlexWork
      action: 'add' | 'like' | 'love'
    }) =>
      onlineImportSave({
        action,
        openalex_id: work.openalex_id ?? work.id ?? undefined,
        doi: work.doi ?? undefined,
      }),
    onSuccess: (data, { action }) => {
      if (isStillRunning(data)) {
        stillRunningToast('Save still running')
        return
      }
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(
        queryClient,
        ['author-openalex-works', resolved?.id],
        ['author-publications', resolved?.id],
        ['likes'],
      )
      toast({
        title: SAVED_ACTION_LABELS[action],
        action: data.paper_id ? offerUndo(data.paper_id) : undefined,
      })
    },
    onError: () => errorToast('Error', 'Failed to save from OpenAlex.'),
  })

  const readingMutation = useMutation({
    mutationFn: ({
      paperId,
      status,
    }: {
      paperId: string
      status: 'reading' | 'done' | 'excluded' | null
      previous: string | null
    }) => updateReadingStatus(paperId, status),
    onSuccess: (_data, { paperId, previous }) => {
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['author-publications', resolved?.id])
      toast({ title: 'Reading status updated', action: offerReadingUndo(paperId, previous) })
    },
    onError: () => errorToast('Error', 'Failed to update reading status.'),
  })

  if (!author) return null

  const monitorHealth = resolved.monitor_health ?? (isFollowed ? 'degraded' : undefined)
  const topTopics = detail?.top_topics ?? []
  const publications = pubsQuery.data ?? []
  const backfill = detail?.backfill ?? null

  return (
    <>
    <Dialog open={open} onOpenChange={onOpenChange}>
      {/* Flex column capped at the viewport: header + footer stay put while the
          active tab is the one scrolling region. `w-[calc(100vw-2rem)]` keeps
          the dialog inside narrow windows (the primitive centres it), and
          `overflow-hidden` clips the rounded-card corners around the scroll area. */}
      <DialogContent className="flex max-h-[90dvh] w-[calc(100vw-2rem)] max-w-3xl flex-col overflow-hidden">
        <DialogHeader className="shrink-0">
          {/* `pr-12` on the inner row leaves clearance for the Dialog
              primitive's auto-injected close (X) button at right-4 top-4
              — without it the Follow / Unfollow chip overlaps the X. */}
          <div className="flex items-start justify-between gap-4 pr-12">
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2">
                <DialogTitle className="text-lg leading-tight">{resolved.name}</DialogTitle>
                {isOwner ? (
                  <StatusBadge tone="accent" size="sm" className="shrink-0">
                    This is you
                  </StatusBadge>
                ) : null}
              </div>
              <p className="mt-1 text-sm text-slate-500">
                {resolved.affiliation ?? 'No affiliation on record'}
              </p>
            </div>
            <div className="shrink-0">
              {isFollowed ? (
                // Unfollow is a reversible toggle (stops monitoring), NOT
                // destructive — neutral outline. Critical is reserved for the
                // one dangerous action (Delete) so its colour stays meaningful.
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => unfollowMutation.mutate()}
                  disabled={unfollowMutation.isPending}
                >
                  {unfollowMutation.isPending ? (
                    <Loader2 className="h-4 w-4 animate-spin" />
                  ) : (
                    <UserMinus className="h-4 w-4" />
                  )}
                  Unfollow
                </Button>
              ) : (
                // Follow is a filled primary action → `default` (navy), the
                // one heavy button fill. Folio stays the interactive identity
                // (links, active nav, selected states), never a second fill.
                <Button
                  size="sm"
                  variant="default"
                  onClick={() => followMutation.mutate()}
                  disabled={followMutation.isPending}
                >
                  {followMutation.isPending ? (
                    <Loader2 className="h-4 w-4 animate-spin" />
                  ) : (
                    <UserPlus className="h-4 w-4" />
                  )}
                  Follow
                </Button>
              )}
            </div>
          </div>
        </DialogHeader>

        <Tabs value={activeTab} onValueChange={setActiveTab} className="flex min-h-0 flex-1 flex-col">
          <TabsList className={isSuggestionOnly ? 'grid w-full shrink-0 grid-cols-2' : 'grid w-full shrink-0 grid-cols-3'}>
            <TabsTrigger value="overview">Overview</TabsTrigger>
            <TabsTrigger value="publications">Publications</TabsTrigger>
            {!isSuggestionOnly ? <TabsTrigger value="identifiers">Identifiers</TabsTrigger> : null}
          </TabsList>

          <TabsContent value="overview" className="mt-4 min-h-0 flex-1 space-y-4 overflow-y-auto pr-1">
            {detailQuery.isLoading ? (
              <LoadingState message="Loading detail..." />
            ) : (
              <>
                {isSuggestionOnly ? (
                  <Alert variant="info" className="px-3 py-2">
                    <AlertDescription className="text-xs">
                      Not yet in your DB — shown from the suggestion payload. Follow to pull the full profile and publications.
                    </AlertDescription>
                  </Alert>
                ) : null}
                <Card className="p-4">
                  <div className="flex items-center justify-between gap-3">
                    <p className="text-xs font-medium uppercase tracking-wide text-slate-500">
                      Author signal
                    </p>
                    {monitorHealth ? (
                      <StatusBadge tone={monitorHealthTone(monitorHealth)} size="sm">
                        Monitor {monitorHealth}
                      </StatusBadge>
                    ) : null}
                  </div>
                  <AuthorSignalBar signal={detail?.signal ?? null} className="mt-3" breakdown="inline" />
                </Card>

                <div className="grid gap-3 md:grid-cols-4">
                  <MetricCard label="h-index" value={resolved.h_index ?? '—'} icon={Database} />
                  <MetricCard
                    label="Citations"
                    value={resolved.citedby != null ? formatNumber(resolved.citedby) : '—'}
                    icon={BookOpen}
                  />
                  <MetricCard
                    label="Works"
                    value={resolved.works_count != null ? formatNumber(resolved.works_count) : '—'}
                    icon={Newspaper}
                  />
                  <MetricCard
                    label="In DB"
                    value={resolved.publication_count ?? 0}
                    icon={Database}
                  />
                </div>

                <Card className="p-4">
                  <p className="text-xs font-medium uppercase tracking-wide text-slate-500">
                    {isSuggestionOnly ? 'Shared topics' : 'Top topics'}
                  </p>
                  <div className="mt-3 flex flex-wrap gap-1.5">
                    {topTopics.length > 0 ? (
                      topTopics.map((t) => (
                        <StatusBadge key={t.term} tone="outline">
                          {t.term} · {t.papers}
                        </StatusBadge>
                      ))
                    ) : isSuggestionOnly && suggestion && suggestion.shared_topics.length > 0 ? (
                      suggestion.shared_topics.map((t) => (
                        <StatusBadge key={t} tone="outline">
                          {t}
                        </StatusBadge>
                      ))
                    ) : (
                      <span className="text-sm text-slate-400">No topic profile yet.</span>
                    )}
                  </div>
                </Card>

                {isSuggestionOnly && suggestion && suggestion.sample_titles.length > 0 ? (
                  <Card className="p-4">
                    <p className="text-xs font-medium uppercase tracking-wide text-slate-500">
                      Sample titles
                    </p>
                    <ul className="mt-3 space-y-1.5 text-sm text-slate-700">
                      {suggestion.sample_titles.slice(0, 5).map((title) => (
                        <li key={title} className="line-clamp-2">
                          {title}
                        </li>
                      ))}
                    </ul>
                  </Card>
                ) : null}

                {backfill ? (
                  <Card className="p-4">
                    <div className="flex items-center justify-between gap-3">
                      <p className="text-xs font-medium uppercase tracking-wide text-slate-500">
                        Background corpus
                      </p>
                      {backfill.state ? (
                        <StatusBadge
                          tone={
                            backfill.state === 'fresh'
                              ? 'positive'
                              : backfill.state === 'running'
                                ? 'info'
                                : 'warning'
                          }
                          size="sm"
                        >
                          {backfill.state.replace(/_/g, ' ')}
                        </StatusBadge>
                      ) : null}
                    </div>
                    {backfill.detail ? (
                      <p className="mt-2 text-sm text-slate-600">{backfill.detail}</p>
                    ) : null}
                    <div className="mt-2 flex flex-wrap gap-3 text-xs text-slate-500">
                      {backfill.last_success_at ? (
                        <span>Last success: {formatDate(backfill.last_success_at)}</span>
                      ) : null}
                      {backfill.coverage_ratio != null ? (
                        <span>Coverage: {formatPercent(backfill.coverage_ratio, 0)}</span>
                      ) : null}
                    </div>
                  </Card>
                ) : null}

                <div className="flex flex-wrap gap-2">
                  {resolved.scholar_id ? (
                    <Button asChild variant="outline" size="xs">
                      <a
                        href={`https://scholar.google.com/citations?user=${resolved.scholar_id}`}
                        target="_blank"
                        rel="noopener noreferrer"
                      >
                        Google Scholar <ExternalLink className="h-3 w-3" />
                      </a>
                    </Button>
                  ) : null}
                  {resolved.openalex_id ? (
                    <Button asChild variant="outline" size="xs">
                      <a
                        href={`https://openalex.org/${resolved.openalex_id}`}
                        target="_blank"
                        rel="noopener noreferrer"
                      >
                        OpenAlex <ExternalLink className="h-3 w-3" />
                      </a>
                    </Button>
                  ) : null}
                </div>
              </>
            )}
          </TabsContent>

          <TabsContent value="publications" className="mt-4 min-h-0 flex-1 overflow-y-auto pr-1">
            <div className="mb-3 space-y-2">
              <p className="text-xs text-slate-500">{scopeDescription(scope)}</p>
              <div className="flex flex-wrap gap-2">
                {(['all', 'library', 'background', 'openalex'] as Scope[]).map((value) => {
                  // Suggestion-opened dialogs have no local author row, so
                  // the local scopes would always return empty. Keep only
                  // the OpenAlex button active.
                  const disabled = isSuggestionOnly && value !== 'openalex'
                  return (
                    <Button
                      key={value}
                      size="sm"
                      // Selected filter = accent (the one active or
                      // selected colour); the rest are neutral outlines.
                      variant={scope === value ? 'default' : 'outline'}
                      onClick={() => setScope(value)}
                      disabled={disabled}
                      title={disabled ? 'Not in your DB yet — follow first, or use OpenAlex' : undefined}
                    >
                      {value === 'openalex' ? 'OpenAlex (all)' : value}
                    </Button>
                  )
                })}
              </div>
              {openalexQuery.data?.total != null && scope === 'openalex' ? (
                <p className="text-caption text-slate-500">
                  Showing {openalexQuery.data.results.length} of {formatNumber(openalexQuery.data.total)}
                  {' '}works from OpenAlex
                </p>
              ) : null}
            </div>

            {scope === 'openalex' ? (
              openalexQuery.isLoading ? (
                <div className="flex items-center justify-center py-6">
                  <Loader2 className="h-5 w-5 animate-spin text-alma-600" />
                  <span className="ml-2 text-sm text-slate-500">Fetching from OpenAlex...</span>
                </div>
              ) : openalexQuery.isError ? (
                <Alert variant="negative" layout="row" className="px-3 py-4">
                  <AlertCircle className="h-4 w-4 text-critical-500" />
                  <span className="text-sm text-critical-700">
                    Failed to fetch OpenAlex bibliography. This author may not have an OpenAlex ID.
                  </span>
                </Alert>
              ) : (openalexQuery.data?.results ?? []).length === 0 ? (
                <div className="py-6 text-center">
                  <BookOpen className="mx-auto h-8 w-8 text-slate-300" />
                  <p className="mt-2 text-sm text-slate-400">
                    OpenAlex returned no works for this author.
                  </p>
                </div>
              ) : (
                <div className="max-h-[60vh] space-y-2">
                  {(openalexQuery.data?.results ?? []).map((work, idx) => (
                    <OpenAlexWorkRow
                      key={work.openalex_id ?? work.id ?? work.doi ?? idx}
                      work={work}
                      pending={
                        saveOpenAlexMutation.isPending &&
                        saveOpenAlexMutation.variables?.work.openalex_id ===
                          (work.openalex_id ?? work.id)
                      }
                      onSave={(action) => saveOpenAlexMutation.mutate({ work, action })}
                    />
                  ))}
                </div>
              )
            ) : pubsQuery.isLoading ? (
              <div className="flex items-center justify-center py-6">
                <Loader2 className="h-5 w-5 animate-spin text-alma-600" />
                <span className="ml-2 text-sm text-slate-500">Loading publications...</span>
              </div>
            ) : pubsQuery.isError ? (
              <Alert variant="negative" layout="row" className="px-3 py-4">
                <AlertCircle className="h-4 w-4 text-critical-500" />
                <span className="text-sm text-critical-700">Failed to load publications.</span>
              </Alert>
            ) : publications.length === 0 ? (
              <div className="py-6 text-center">
                <BookOpen className="mx-auto h-8 w-8 text-slate-300" />
                <p className="mt-2 text-sm text-slate-400">
                  No publications found for this author in this scope.
                </p>
              </div>
            ) : (
              <div className="max-h-[60vh] space-y-2">
                {publications.map((pub) => (
                  <PublicationRow
                    key={pub.id}
                    publication={pub}
                    onAction={(paperId, action) => paperActionMutation.mutate({ paperId, action })}
                    onReading={(paperId, status) =>
                      readingMutation.mutate({ paperId, status, previous: pub.reading_status ?? null })
                    }
                    onUndo={(paperId, aspect) => undoMutation.mutate({ paperId, aspect })}
                  />
                ))}
              </div>
            )}
          </TabsContent>

          <TabsContent value="identifiers" className="mt-4 min-h-0 flex-1 overflow-y-auto pr-1">
            <AuthorIdentifierResolution author={resolved} onAccepted={() => onOpenChange(false)} />
            <AuthorMergeHistory authorId={resolved.id} />
          </TabsContent>
        </Tabs>

        {/* Footer reads left→right by emphasis: Refresh is the primary
            maintenance action (navy fill); Discovery is navigation (ghost);
            Merge is a structural secondary (outline); Delete is the lone
            destructive, pushed right and kept low-weight to avoid mis-clicks. */}
        <DialogFooter className="mt-2 flex shrink-0 flex-wrap items-center gap-2">
          <Button
            size="sm"
            variant="default"
            onClick={() => refreshMutation.mutate()}
            disabled={refreshMutation.isPending}
            title="Re-fetch profile + publications from OpenAlex; backfills missing SPECTER2 vectors and recomputes the author centroid."
          >
            {refreshMutation.isPending ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <RefreshCw className="h-4 w-4" />
            )}
            Refresh author
          </Button>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => navigateTo('discovery', { query: `author:${resolved.name}` })}
          >
            <Compass className="h-4 w-4" />
            Open in Discovery
          </Button>
          <Button
            size="sm"
            variant="outline"
            onClick={() => setMergeOpen(true)}
            disabled={!canMerge}
            title={
              canMerge
                ? suggestion
                  ? 'Merge this suggestion into one of your existing authors — that author survives, this folds in.'
                  : 'Merge another author into this one — pick the duplicate and which fields win.'
                : 'This suggestion has no OpenAlex ID, so it cannot be merged — follow or add the author manually instead.'
            }
          >
            <GitMerge className="h-4 w-4" />
            Merge with author
          </Button>
          <div className="ml-auto">
            <Button
              size="sm"
              variant="danger-quiet"
              onClick={() => setConfirmingDelete(true)}
              disabled={deleteMutation.isPending}
            >
              {deleteMutation.isPending ? (
                <Loader2 className="h-4 w-4 animate-spin" />
              ) : (
                <Trash2 className="h-4 w-4" />
              )}
              {hasAuthorRow ? 'Remove' : 'Dismiss'}
            </Button>
          </div>
        </DialogFooter>
      </DialogContent>
    </Dialog>
    <ConfirmDialog
      open={confirmingDelete}
      onOpenChange={setConfirmingDelete}
      title={hasAuthorRow ? `Remove ${resolved.name}?` : `Dismiss ${resolved.name}?`}
      description={
        hasAuthorRow
          ? 'This removes the author from your authors. Their papers stay in the corpus.'
          : 'This suggestion will not come back.'
      }
      isPending={deleteMutation.isPending}
      onConfirm={() => deleteMutation.mutate()}
    />
    <AuthorMergeDialog
      open={mergeOpen}
      onOpenChange={setMergeOpen}
      // From a suggestion: ABSORB it (the suggestion folds into the author you
      // pick, which survives + keeps its follow). From a normal author detail:
      // that author is the survivor and you pick the duplicate to absorb.
      // A row-less suggestion is absorbed by OpenAlex id (alias record) —
      // the dialog skips field choices for it.
      {...(suggestion ? { absorbAuthor: resolved } : { primaryAuthor: resolved })}
      absorbOpenAlexOnly={!!suggestion && !hasAuthorRow}
      onMerged={() => {
        // The suggestion is resolved by the merge — close the panel and let the
        // dialog's own ['author-suggestions'] invalidation refresh the rail.
        onOpenChange(false)
      }}
    />
    </>
  )
}
