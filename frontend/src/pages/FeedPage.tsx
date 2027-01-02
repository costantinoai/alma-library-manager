import { Suspense, lazy, useEffect, useMemo, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  BookOpen,
  ChevronRight,
  FileText,
  GitBranch,
  Inbox,
  LayoutList,
  Loader2,
  RefreshCw,
  Eye,
  EyeOff,
  Search,
  Settings2,
  Tag,
  UserRound,
} from 'lucide-react'

import {
  applyPaperAction,
  feedBulkAction,
  getApiErrorMessage,
  getFeedStatus,
  getPaperById,
  listFeedMonitors,
  listFeedInbox,
  markFeedSeen,
  recordFeedImpressions,
  refreshFeedInbox,
  removeFromLibrary,
  type FeedAction,
  type FeedInboxItem,
  type FeedItemStatus,
  type FeedSource,
  type Publication,
  type ScoreBreakdown,
} from '@/api/client'
import { PaperDetailPanel } from '@/components/discovery'
import { PageTour, FEED_TOUR } from '@/components/onboarding'
import type { PaperReaction } from '@/components/discovery/PaperActionBar'
import { IdentityChip, ListControlBar, PaperCard, RefreshRunningBanner } from '@/components/shared'
import { DisclosurePanel } from '@/components/ui/disclosure-panel'
import { Switch } from '@/components/ui/switch'
import { RevealList, RevealItem } from '@/components/ui/reveal'
import { Button } from '@/components/ui/button'
import { EmptyState } from '@/components/ui/empty-state'
import { ErrorState } from '@/components/ui/ErrorState'
import { SkeletonList } from '@/components/shared'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import { AutoRefreshControl } from '@/components/shared/AutoRefreshControl'
import { MetaLine, PageIntro } from '@/components/ui/page-intro'
import { useToast, errorToast} from '@/hooks/useToast'
import { useImpressions } from '@/hooks/useImpressions'
import { usePaperAuthorFollow } from '@/hooks/usePaperAuthorFollow'
import { usePaperVenueFollow } from '@/hooks/usePaperVenueFollow'
import { useOfferUndo, usePaperUndo, useReadingListToggle } from '@/hooks/usePaperUndo'
import { describeJobLaunch } from '@/lib/activity'
import { buildHashRoute, navigateTo, useHashRoute } from '@/lib/hashRoute'
import {
  invalidateAfterPaperMutation,
  invalidateQueries,
} from '@/lib/queryHelpers'
import { cn, formatMonitorTypeLabel, formatRelativeShort, formatTimestamp } from '@/lib/utils'
import { MONITOR_TYPE_CHIP, MONITOR_TYPE_CHIP_FALLBACK } from '@/lib/palette'
import { StatusBadge } from '@/components/ui/status-badge'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { RowButton } from '@/components/ui/row-button'
import { Toggle } from '@/components/ui/toggle'
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { SubPanel } from '@/components/ui/sub-panel'

const FeedWindowSettings = lazy(() => import('@/components/settings/FeedWindowSettings').then(m => ({ default: m.FeedWindowSettings })))
const FeedMonitorTermsCard = lazy(() => import('@/components/settings/FeedMonitorTermsCard').then(m => ({ default: m.FeedMonitorTermsCard })))

type FeedFilter = 'all' | 'new'
type FeedSort = 'chronological' | 'relevance'

/** What can bring a paper to the Inbox, each with its show/hide toggle. The
 *  Journals tab shows journal papers whatever these say. */
const FEED_SOURCES: ReadonlyArray<{ source: FeedSource; label: string; what: string; Icon: typeof Search }> = [
  { source: 'authors', label: 'Authors', what: 'papers by authors you follow', Icon: UserRound },
  { source: 'keywords', label: 'Keywords', what: 'papers your keyword and topic rules found', Icon: Search },
  { source: 'journals', label: 'Journals', what: 'papers from journals you follow', Icon: BookOpen },
]
/** Journals are busy, so they stay on their own tab until asked for here. */
const DEFAULT_SOURCES: readonly FeedSource[] = ['authors', 'keywords']
const SOURCES_KEY = 'alma.feed.sources'

function storedSources(): FeedSource[] {
  const stored = window.localStorage.getItem(SOURCES_KEY)
  if (stored === null) return [...DEFAULT_SOURCES]
  const chosen = stored.split(',')
  return FEED_SOURCES.map(({ source }) => source).filter((source) => chosen.includes(source))
}

/**
 * Feed is chronological and truthful: `feed_items.status` holds whichever
 * reaction the user last applied (apply_feed_action always overwrites), so we
 * can treat it as the single source of truth. `add` is "saved without a
 * preference signal" — it toggles the Save button into "Saved" state but is
 * not itself a like/love/dislike reaction.
 */
function deriveFeedReaction(status?: string | null): PaperReaction {
  if (status === 'like' || status === 'love' || status === 'dislike') return status
  return null
}

function deriveFeedIsSaved(itemStatus?: string | null, paperStatus?: string | null): boolean {
  // Resolved library membership is authoritative: a paper just removed from
  // the Library (status 'removed') reads as not-saved even though the feed
  // item still carries its old 'add' action — that's what lets the Save button
  // toggle off. Like and Love rate only, so they never read as saved. Fall back
  // to the feed action only while the paper row is still unresolved.
  if (paperStatus === 'library') return true
  if (paperStatus === 'removed') return false
  return itemStatus === 'add'
}

const FEED_STATUS_LABELS: Record<FeedItemStatus, string> = {
  new: 'New',
  add: 'Saved',
  like: 'Liked',
  love: 'Loved',
  dislike: 'Disliked',
  // Dismissed items never appear in the inbox (the list query excludes them),
  // but the label keeps the status map exhaustive over FeedItemStatus.
  dismissed: 'Dismissed',
}

// Show the full chronological record by default. "New" is the latest arrival
// batch: the papers the most recent refresh that brought any added. They stay
// New until a later refresh brings new papers. Action state does not remove
// that marker; only Dismiss hides a paper.
const FEED_FILTERS: readonly FeedFilter[] = ['all', 'new'] as const
const FEED_FILTER_LABELS: Record<FeedFilter, string> = {
  new: FEED_STATUS_LABELS.new,
  all: 'Show all',
}

function toPublication(item: FeedInboxItem): Publication | null {
  const paper = item.paper
  if (!paper) return null
  return {
    id: paper.id,
    title: paper.title,
    authors: paper.authors ?? '',
    year: paper.year ?? null,
    journal: paper.journal ?? undefined,
    abstract: paper.abstract ?? undefined,
    url: paper.url ?? undefined,
    doi: paper.doi ?? undefined,
    publication_date: paper.publication_date ?? undefined,
    cited_by_count: paper.cited_by_count ?? 0,
    rating: paper.rating ?? 0,
    notes: paper.notes ?? undefined,
    status: paper.status ?? 'tracked',
    added_at: paper.added_at ?? undefined,
    added_from: paper.added_from ?? undefined,
    reading_status: paper.reading_status ?? null,
    openalex_id: paper.openalex_id ?? undefined,
  }
}

function parseBreakdown(raw: unknown): ScoreBreakdown | null {
  if (!raw) return null
  if (typeof raw === 'object' && !Array.isArray(raw)) return raw as ScoreBreakdown
  if (typeof raw === 'string') {
    try {
      const parsed: unknown = JSON.parse(raw)
      return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
        ? parsed as ScoreBreakdown
        : null
    } catch {
      return null
    }
  }
  return null
}

function actionLabel(action: FeedAction): string {
  switch (action) {
    case 'add': return 'Saved to Library with a baseline positive signal'
    case 'like': return 'Recorded a +1 preference signal'
    case 'love': return 'Recorded a +2 preference signal'
    case 'dislike': return 'Recorded a -1 signal and kept the paper out of Library'
    case 'dismiss': return 'Hidden from Feed'
  }
}

function formatWhyMonitorLabel(monitor: { monitor_label?: string | null; monitor_type?: string | null }): string {
  const label = monitor.monitor_label?.trim() || 'Unnamed monitor'
  const type = formatMonitorTypeLabel(monitor.monitor_type)
  return `${label} (${type})`
}

/** Icon per monitor type — the color lives in `MONITOR_TYPE_CHIP` (palette). */
const MONITOR_TYPE_ICON: Record<string, typeof Search> = {
  author: UserRound,
  topic: Tag,
  venue: BookOpen,
  preprint: FileText,
  query: Search,
  branch: GitBranch,
}

/** The "why this surfaced" pill: a type-colored, type-iconed monitor chip.
 * Icon + hue encode the monitor TYPE (so the redundant "(Type)" suffix is
 * dropped); the label is the monitor's own name. Type is spelled out in the
 * hover title for accessibility. */
function MonitorBadge({
  monitorType,
  label,
}: {
  monitorType?: string | null
  label: string
}) {
  const type = (monitorType || 'query').toLowerCase()
  // Monitor chips are an IDENTITY chip, the documented exception to the
  // valence colour contract (see SignalChip): the hue answers *which monitor
  // matched*, not how good the match is. `IdentityChip` owns that exception's
  // one shell; the hues live in `MONITOR_TYPE_CHIP` (lib/palette.ts).
  return (
    <IdentityChip
      icon={MONITOR_TYPE_ICON[type] ?? Search}
      chipClassName={MONITOR_TYPE_CHIP[type] ?? MONITOR_TYPE_CHIP_FALLBACK}
      title={formatMonitorTypeLabel(monitorType)}
    >
      {label}
    </IdentityChip>
  )
}

function joinWhyParts(parts: string[]): string {
  if (parts.length <= 1) return parts[0] || ''
  if (parts.length === 2) return `${parts[0]} and ${parts[1]}`
  return `${parts.slice(0, -1).join(', ')}, and ${parts[parts.length - 1]}`
}

function buildFeedExplanation(item: FeedInboxItem): string | null {
  const reasons: string[] = []
  const matchedAuthors = (item.matched_authors ?? []).filter((name) => name.trim().length > 0)
  const matchedMonitors = item.matched_monitors ?? []

  if (matchedAuthors.length > 0) {
    reasons.push(`matched followed author${matchedAuthors.length === 1 ? '' : 's'} ${joinWhyParts(matchedAuthors)}`)
  }
  if (matchedMonitors.length > 0) {
    reasons.push(`matched ${joinWhyParts(matchedMonitors.map((monitor) => formatWhyMonitorLabel(monitor)))}`)
  }
  if (reasons.length === 0 && item.author_name) {
    reasons.push(`came from followed author ${item.author_name}`)
  }
  if (reasons.length === 0) return null
  return `Included in Feed because it ${joinWhyParts(reasons)}.`
}

export function FeedPage() {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  const { followedAuthorNames, pendingAuthorName, followAuthor } = usePaperAuthorFollow()
  const { followedVenueKeys, pendingVenueName, followVenue } = usePaperVenueFollow()
  const route = useHashRoute()
  const authorFilter = route.params.get('author')?.trim() ?? ''
  const monitorFilter = route.params.get('monitor')?.trim() ?? ''
  const routePaperId = route.params.get('paper')?.trim() ?? ''
  const routeScope = route.params.get('scope')?.trim()

  // The full 60-day chronological Feed is the landing view.
  // Keep the canonical editors mounted after first opening so unsaved edits survive folding.
  // Their lightweight queries share the page's summary keys; no separate hidden fetch.
  const [tuneOpen, setTuneOpen] = useState(route.params.get('tune') === 'monitors')
  const [tuneOpened, setTuneOpened] = useState(tuneOpen)
  useEffect(() => {
    if (route.params.get('tune') === 'monitors') {
      setTuneOpen(true); setTuneOpened(true)
      document.querySelector('[data-tour="feed-monitors"]')?.scrollIntoView({ block: 'start' })
    } else if (route.params.has('monitor') || route.params.has('author')) {
      setTuneOpen(false)
    }
  }, [route.params])
  const [filter, setFilter] = useState<FeedFilter>('all')
  // Journal (venue) monitors are noisy → their own surface. 'inbox' hides
  // them from the author/topic/keyword feed; 'journals' shows only them.
  const [feedScope, setFeedScope] = useState<'inbox' | 'journals'>(
    routeScope === 'journals' ? 'journals' : 'inbox',
  )
  // Journals surface: group by journal (collapsed by default) vs one merged
  // flat stream; which groups are expanded.
  const [mergeJournals, setMergeJournals] = useState(false)
  const [openJournals, setOpenJournals] = useState<Set<string>>(new Set())
  const toggleJournalOpen = (journal: string) =>
    setOpenJournals((prev) => {
      const next = new Set(prev)
      if (next.has(journal)) next.delete(journal)
      else next.add(journal)
      return next
    })
  const [sort, setSort] = useState<FeedSort>('chronological')
  const [selectedPaper, setSelectedPaper] = useState<Publication | null>(null)
  const [detailOpen, setDetailOpen] = useState(false)
  const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set())
  // U-12: grows by a page on "Load more" so the inbox isn't hard-capped at 60.
  const [feedLimit, setFeedLimit] = useState(60)
  // Persisted view preference: a stable choice about what the inbox shows, not
  // a transient filter, so it should survive a reload.
  const [hideLibrary, setHideLibrary] = useState(
    () => window.localStorage.getItem('alma.feed.hideLibrary') === '1',
  )
  useEffect(() => {
    window.localStorage.setItem('alma.feed.hideLibrary', hideLibrary ? '1' : '0')
  }, [hideLibrary])
  // Which sources the Inbox shows: a lasting choice too.
  const [sources, setSources] = useState<FeedSource[]>(storedSources)
  useEffect(() => {
    window.localStorage.setItem(SOURCES_KEY, sources.join(','))
  }, [sources])
  const [hideWeak, setHideWeak] = useState(
    () => window.localStorage.getItem('alma.feed.hideWeak') === '1',
  )
  useEffect(() => {
    window.localStorage.setItem('alma.feed.hideWeak', hideWeak ? '1' : '0')
  }, [hideWeak])
  // A link to one author's or one rule's papers shows them whatever is hidden.
  const sourceLinked = Boolean(authorFilter || monitorFilter)
  const shownSources: readonly FeedSource[] =
    feedScope === 'journals' ? ['journals'] : sourceLinked ? DEFAULT_SOURCES : sources
  const weakHidden = hideWeak && !sourceLinked && shownSources.includes('keywords')

  useEffect(() => {
    if (routeScope === 'journals' || routeScope === 'inbox') {
      setFeedScope(routeScope)
    }
  }, [routeScope])

  const deepLinkPaperQuery = useQuery({
    queryKey: ['feed-deeplink-paper', routePaperId],
    queryFn: () => getPaperById(routePaperId),
    enabled: Boolean(routePaperId),
    staleTime: 30_000,
    retry: 1,
  })
  const handledPaperParam = useRef<string | null>(null)
  useEffect(() => {
    if (!routePaperId) {
      handledPaperParam.current = null
      return
    }
    if (handledPaperParam.current === routePaperId) return
    if (deepLinkPaperQuery.isError) {
      handledPaperParam.current = routePaperId
      errorToast('Paper not found', 'The linked Feed paper could not be loaded.')
      return
    }
    if (!deepLinkPaperQuery.data) return
    handledPaperParam.current = routePaperId
    setSelectedPaper(deepLinkPaperQuery.data)
    setDetailOpen(true)
  }, [deepLinkPaperQuery.data, deepLinkPaperQuery.isError, routePaperId])

  const feedQuery = useQuery({
    queryKey: ['feed-inbox', shownSources, weakHidden, filter, sort, feedLimit, hideLibrary],
    queryFn: () =>
      listFeedInbox({
        status: filter === 'all' ? undefined : filter,
        sort,
        // First fold is 60; "Load more" grows feedLimit by a page (U-12).
        limit: feedLimit,
        offset: 0,
        since_days: 60,
        sources: shownSources,
        hide_weak: weakHidden,
        hide_library: hideLibrary,
      }),
    enabled: shownSources.length > 0,
    retry: 1,
    placeholderData: (previous) => previous,
    // The inbox only gains rows on an explicit refresh (which invalidates this
    // key); a short staleTime stops a full refetch on every filter toggle /
    // window refocus while keeping it fresh enough.
    staleTime: 30_000,
  })

  // Start the Feed visit ONCE, after the inbox renders: the backend decides the
  // skips of papers seen during earlier visits (seen and left with no action).
  // It does not clear New; only a card on screen does (`observeFeedCard`).
  // The ref guards React 18 double-invoke.
  const feedSeenStamped = useRef(false)
  const markSeenMutation = useMutation({
    mutationFn: markFeedSeen,
    onSuccess: () => {
      void invalidateQueries(queryClient, ['bootstrap'], ['feed-status'])
    },
  })
  useEffect(() => {
    if (feedSeenStamped.current || !feedQuery.data) return
    feedSeenStamped.current = true
    markSeenMutation.mutate()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [feedQuery.data])

  // A Feed card counts as seen once it was half visible for 500 ms: its paper
  // leaves New. The badge on screen stays until the next load of the list.
  const observeFeedCard = useImpressions(recordFeedImpressions)

  const monitorQueryState = useQuery({
    queryKey: ['feed-monitors', 'settings'],
    queryFn: listFeedMonitors,
    retry: 1,
  })

  const feedStatusQuery = useQuery({
    queryKey: ['feed-status'],
    // Timer-driven poll → mark background so an open Feed tab doesn't pin the
    // app "active" and starve background enrichment (41.1).
    queryFn: () => getFeedStatus({ background: true }),
    retry: 1,
    refetchInterval: 60_000,
  })

  // Scope invalidation narrowly to avoid cascading refetches on unrelated pages.
  // Triage *actions* also mutate library state.
  // Background-job completion handlers (useOperationToasts) own insights-diagnostics etc.

  const invalidateFeedAction = async () => {
    // ['bootstrap'] is intentionally NOT invalidated here — per-action
    // invalidation fired a sidebar-badge refetch on every save / like /
    // love / dislike. The feed-unread badge now refreshes via the
    // Sidebar's 5-min interval and after explicit feed-refresh,
    // which is plenty for a personal
    // tool. Tradeoff: badge can lag up to 5 min after a feed action.
    await Promise.all([
      invalidateAfterPaperMutation(queryClient),
      invalidateQueries(queryClient, ['feed-status'], ['feed-monitors']),
    ])
  }

  const invalidateFeedWorkflowAction = () =>
    Promise.all([
      invalidateAfterPaperMutation(queryClient),
      invalidateQueries(queryClient, ['feed-status']),
    ])

  // Reverses a single dismiss (restores the card). Wired to the transient
  // "Undo" button on the dismiss toast.
  const undoDismissMutation = useMutation({
    // `scopeRef` is the feed item — undo restores THAT row's visibility.
    mutationFn: ({ id, paperId }: { id: string; paperId: string }) =>
      applyPaperAction(paperId, 'undo', { surface: 'feed', scopeRef: id }),
    onSuccess: async () => {
      await invalidateFeedAction()
      toast({ title: 'Dismissal undone', description: 'The paper is back in your Feed.' })
    },
    onError: (err) => errorToast('Undo failed', getApiErrorMessage(err)),
  })

  const undoMutation = usePaperUndo()
  const { offerUndo } = useOfferUndo()

  const actionMutation = useMutation({
    // One route for every Feed action. `scopeRef` is the feed item id: Feed
    // settles THAT row, so a dismiss here hides the card without touching the
    // paper's standing anywhere else.
    mutationFn: async ({
      id,
      paperId,
      action,
      collectionIds,
    }: {
      id: string
      paperId: string
      action: FeedAction
      collectionIds?: string[]
    }) =>
      applyPaperAction(paperId, action, {
        surface: 'feed',
        scopeRef: id,
        collectionIds,
      }),
    onSuccess: async (_data, vars) => {
      await invalidateFeedAction()
      // Dismiss settles the Feed row, so its Undo goes through the row; every
      // other action takes back the paper's newest action.
      if (vars.action === 'dismiss') {
        toast({
          title: 'Dismissed from Feed',
          description: 'Hidden from your Feed. Your preference signal is unchanged.',
          action: { label: 'Undo', onClick: () => undoDismissMutation.mutate({ id: vars.id, paperId: vars.paperId }) },
        })
        return
      }
      toast({
        title: 'Feed updated',
        description: actionLabel(vars.action),
        action: offerUndo(vars.paperId),
      })
    },
    onError: (err) => {
      errorToast('Action failed', getApiErrorMessage(err))
    },
  })

  // Reading list is orthogonal to library membership (D2 v3). Toggle
  // adds the paper to the reading list (reading_status='reading'); a
  // second click removes it. Writes no feedback signal — purely workflow.
  const queueMutation = useReadingListToggle({ onChanged: invalidateFeedWorkflowAction })

  // Library membership toggle (D2/D3): the Feed Save button adds to Library;
  // clicking it again removes the paper (soft transition to 'removed', which
  // also writes the small negative signal that Remove-from-Library always
  // carries — same as removing elsewhere).
  const removeFromLibraryMutation = useMutation({
    mutationFn: ({ paperId }: { paperId: string }) => removeFromLibrary(paperId),
    onSuccess: async (_data, { paperId }) => {
      await invalidateFeedAction()
      toast({
        title: 'Removed from library',
        description: 'The paper is no longer in your Library.',
        action: offerUndo(paperId),
      })
    },
    onError: (err) => errorToast('Remove failed', getApiErrorMessage(err)),
  })

  const bulkMutation = useMutation({
    mutationFn: ({ action }: { action: FeedAction }) => feedBulkAction(Array.from(selectedIds), action),
    onSuccess: async (data) => {
      await invalidateFeedAction()
      setSelectedIds(new Set())
      if (data.failed.length > 0) {
        // Items that could not be applied are named, never counted as done.
        errorToast(
          `${data.failed.length} of ${data.affected + data.failed.length} feed items not updated`,
          data.failed[0].error,
        )
        return
      }
      toast({ title: 'Bulk action applied', description: `${data.affected} feed items updated.` })
    },
    onError: (err) => {
      errorToast('Bulk action failed', getApiErrorMessage(err))
    },
  })

  const refreshMutation = useMutation({
    mutationFn: refreshFeedInbox,
    onSuccess: async (data) => {
      // The refresh always runs as an Activity job; the Feed reloads when it ends.
      await invalidateQueries(queryClient, ['activity-operations'])
      toast(describeJobLaunch(data, 'Feed refresh', {
        startedDetail: 'Feed will refresh automatically when the job completes.',
      }))
    },
    onError: (err) => errorToast('Refresh failed', getApiErrorMessage(err)),
  })

  const items = useMemo(() => {
    // With every source off nothing is asked, and the last answer is not shown.
    const baseItems = shownSources.length > 0 ? (feedQuery.data?.items ?? []) : []
    if (!authorFilter && !monitorFilter) return baseItems
    return baseItems.filter((item) => {
      const matchedAuthorIds = item.matched_author_ids ?? []
      const authorMatches =
        !authorFilter || item.author_id === authorFilter || matchedAuthorIds.includes(authorFilter)
      const monitorMatches =
        !monitorFilter ||
        item.monitor_id === monitorFilter ||
        (item.matched_monitors ?? []).some((monitor) => monitor.monitor_id === monitorFilter)
      return authorMatches && monitorMatches
    })
  }, [authorFilter, feedQuery.data, monitorFilter, shownSources.length])

  const total =
    authorFilter || monitorFilter || shownSources.length === 0 ? items.length : (feedQuery.data?.total ?? 0)
  const filteredAuthorLabel = items[0]?.author_name || authorFilter
  const monitors = useMemo(
    () => monitorQueryState.data ?? [],
    [monitorQueryState.data],
  )
  const journalMonitorCount = monitors.filter(
    (monitor) => monitor.monitor_type === 'venue' && monitor.enabled,
  ).length

  // Journal display order comes from the venue monitor's saved position
  // (drag-to-reorder), keyed by the journal's display name.
  const journalOrderIndex = useMemo(() => {
    const map = new Map<string, number>()
    for (const monitor of monitors) {
      if (monitor.monitor_type !== 'venue') continue
      const name = String((monitor.config?.query as string | undefined) ?? monitor.label ?? '')
        .trim()
        .toLowerCase()
      if (name) map.set(name, monitor.position ?? 9999)
    }
    return map
  }, [monitors])

  // In the Journals scope we group papers under their journal (each group
  // collapsed by default) so a noisy venue reads as one block. "Merge journals"
  // flattens back to a single stream. We emit [header, item, …] so the existing
  // single card map renders it with one extra branch — item entries carry their
  // journal so a collapsed group can hide them.
  type FeedRenderEntry =
    | { type: 'header'; journal: string; count: number; newCount: number }
    | { type: 'item'; item: FeedInboxItem; journal?: string }
  const feedRenderList = useMemo<FeedRenderEntry[]>(() => {
    if (feedScope !== 'journals' || mergeJournals) {
      return items.map((item) => ({ type: 'item' as const, item }))
    }
    const groups = new Map<string, FeedInboxItem[]>()
    // Seed a group for EVERY followed journal so the tab groups match the
    // "journals followed" badge and a just-followed journal appears at once
    // (empty until its first Refresh Inbox brings papers).
    for (const monitor of monitors) {
      if (monitor.monitor_type !== 'venue' || !monitor.enabled) continue
      const name = String((monitor.config?.query as string | undefined) ?? monitor.label ?? '').trim()
      if (name && !groups.has(name)) groups.set(name, [])
    }
    for (const item of items) {
      const journal = (toPublication(item)?.journal || item.monitor_label || 'Unknown journal').trim()
      if (!groups.has(journal)) groups.set(journal, [])
      groups.get(journal)!.push(item)
    }
    const sortedJournals = Array.from(groups.keys()).sort((a, b) => {
      const pa = journalOrderIndex.get(a.toLowerCase()) ?? 9999
      const pb = journalOrderIndex.get(b.toLowerCase()) ?? 9999
      return pa - pb || a.localeCompare(b)
    })
    const out: FeedRenderEntry[] = []
    for (const journal of sortedJournals) {
      const groupItems = groups.get(journal)!
      out.push({
        type: 'header',
        journal,
        count: groupItems.length,
        newCount: groupItems.filter((it) => it.is_new).length,
      })
      for (const item of groupItems) out.push({ type: 'item', item, journal })
    }
    return out
  }, [feedScope, mergeJournals, items, monitors, journalOrderIndex])
  const readyMonitors = monitors.filter((monitor) => monitor.enabled && monitor.health === 'ready').length
  const degradedMonitorList = monitors.filter((monitor) => monitor.enabled && monitor.health === 'degraded')
  const degradedMonitors = degradedMonitorList.length
  const allVisibleSelected = items.length > 0 && items.every((item) => selectedIds.has(item.id))

  const toggleSelection = (feedItemId: string) => {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (next.has(feedItemId)) next.delete(feedItemId)
      else next.add(feedItemId)
      return next
    })
  }

  const toggleSelectAllVisible = () => {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (allVisibleSelected) {
        for (const item of items) next.delete(item.id)
      } else {
        for (const item of items) next.add(item.id)
      }
      return next
    })
  }

  return (
    <div className="space-y-6">
      <PageIntro
        data-tour="feed-hero"
        icon={Inbox}
        lede="Everything new from what you monitor."
        detail="Authors, journals, and queries you follow — newest first. Save what interests you; Like and Dislike teach Discovery."
        tour={<PageTour pageKey="feed" steps={FEED_TOUR} />}
        meta={
          <MetaLine
            items={[
              <span>{feedQuery.data ? `${total} papers` : 'Loading papers…'}</span>,
              <span>Last 60 days</span>,
              degradedMonitors > 0 && (
                /* U-4: surface WHICH monitors are degraded + why, not just a count. */
                <Tooltip>
                  <TooltipTrigger asChild>
                    <span className="cursor-help tabular-nums text-warning-700 underline decoration-dotted underline-offset-2">
                      {degradedMonitors} degraded
                    </span>
                  </TooltipTrigger>
                  <TooltipContent side="bottom" align="start" className="max-w-xs">
                    <p className="mb-1 text-caption font-semibold uppercase tracking-wide text-slate-400">
                      Degraded monitors
                    </p>
                    <ul className="space-y-1 text-xs">
                      {degradedMonitorList.slice(0, 8).map((monitor) => (
                        <li key={monitor.id} className="leading-snug">
                          <span className="font-medium text-slate-700">{monitor.label}</span>
                          {(monitor.health_reason || monitor.last_error) && (
                            <span className="text-slate-500"> — {monitor.health_reason || monitor.last_error}</span>
                          )}
                        </li>
                      ))}
                      {degradedMonitorList.length > 8 && (
                        <li className="text-slate-400">+{degradedMonitorList.length - 8} more — see Settings</li>
                      )}
                    </ul>
                  </TooltipContent>
                </Tooltip>
              ),
            ]}
          />
        }
        actions={
          <>
            <Button
              type="button"
              variant="default"
              onClick={() => refreshMutation.mutate()}
              disabled={refreshMutation.isPending}
              className="h-10 px-5"
            >
              {refreshMutation.isPending ? (
                <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              ) : (
                <RefreshCw className="mr-2 h-4 w-4" />
              )}
              Refresh Inbox
            </Button>
            <AutoRefreshControl kind="feed" />
            <Tooltip>
              <TooltipTrigger asChild>
                <span className="cursor-default text-xs text-slate-500 md:text-right">
                  {feedStatusQuery.isError ? 'Refresh history unavailable' : !feedStatusQuery.data ? 'Loading refresh history…' : feedStatusQuery.data.last_refresh_at
                    ? `Last refresh ${formatRelativeShort(feedStatusQuery.data.last_refresh_at)}`
                    : 'No refresh on record yet'}
                </span>
              </TooltipTrigger>
              <TooltipContent side="bottom">
                {feedStatusQuery.data?.last_refresh_at
                  ? formatTimestamp(feedStatusQuery.data.last_refresh_at)
                  : 'Run Refresh Inbox to pull the latest papers.'}
              </TooltipContent>
            </Tooltip>

          </>
        }
        guide={{
          /* U-9: the four feed actions read very differently to Discovery's,
             and the dislike-vs-dismiss split (D6) is the easy one to get
             wrong. One quiet, folded explainer — not per-button tooltips. */
          summary:
            'Save keeps a paper; Dislike keeps it visible but down-weights Discovery; Dismiss hides it for good.',
          children: (
            <>
              <p className="mb-2">
                The Feed is a chronological inbox of new papers from your monitors (last 60 days).
                Each action sends a different signal:
              </p>
              <ul className="ml-4 list-disc space-y-1">
                <li><span className="font-medium text-alma-900">Add</span> — saves the paper to your Library.</li>
                <li><span className="font-medium text-alma-900">Like / Love</span> — a positive signal to Discovery (4★, 5★). The paper stays out of your Library until you Add it.</li>
                <li><span className="font-medium text-alma-900">Dislike</span> — a negative signal to Discovery, but the paper <span className="font-medium">stays in the Feed</span> so the inbox keeps its chronological record.</li>
                <li><span className="font-medium text-alma-900">Dismiss</span> — <span className="font-medium">hides the paper from the Feed for good</span> without changing your preference signal. You can undo it right after.</li>
              </ul>
            </>
          ),
        }}
      >
        {(authorFilter || monitorFilter) && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-alma-700">
            <span>
              {authorFilter && `Author: ${filteredAuthorLabel}. `}
              {monitorFilter && `Monitor: ${monitors.find(m => m.id === monitorFilter)?.label || monitorFilter}. `}
              {items.length} matches in {feedQuery.data?.items.length ?? 0} loaded papers.
            </span>
            <Button size="sm" variant="ghost" onClick={() => {
              const params = new URLSearchParams(route.params)
              params.delete('author'); params.delete('monitor')
              window.location.hash = buildHashRoute('feed', Object.fromEntries(params))
            }}>Clear source filter</Button>
          </div>
        )}
      </PageIntro>

      {/* U-1: visible while a feed refresh runs in the background. */}
      <RefreshRunningBanner domain="feed" label="Refreshing feed inbox…" />

      {(monitorQueryState.isError || feedStatusQuery.isError) && (
        <ErrorState message="Feed source status is unavailable." actionLabel="Retry" onAction={() => {
          void monitorQueryState.refetch(); void feedStatusQuery.refetch()
        }} />
      )}
      <DisclosurePanel
        data-tour="feed-monitors"
        title="Tune monitors"
        description="How far back the Feed goes, preprints, and the sources it watches."
        icon={Settings2}
        open={tuneOpen}
        onOpenChange={(open) => { setTuneOpen(open); if (open) setTuneOpened(true) }}
        meta={<span className="text-xs text-slate-500">
          {monitorQueryState.data ? `${readyMonitors} active sources ready` : 'Source status unavailable'}
          {degradedMonitors > 0 && ` · ${degradedMonitors} degraded`}
        </span>}
      >
        {tuneOpened && <Suspense fallback={<p>Loading monitor controls…</p>}>
          <div className="space-y-6"><FeedWindowSettings /><FeedMonitorTermsCard /></div>
        </Suspense>}
      </DisclosurePanel>

      {/* ── Scope tabs ─────────────────────────────────────────────────────
          Journal (venue) monitors are high-volume and can be noisy, so they
          get their own surface instead of drowning the author/topic/keyword
          inbox. The active tab and the source toggles drive the `sources` query param.
      ──────────────────────────────────────────────────────────────────── */}
      <Tabs
        value={feedScope}
        onValueChange={(value) => {
          setFeedScope(value as typeof feedScope)
          setSelectedIds(new Set())
        }}
      >
        <TabsList
          variant="underline"
          data-tour="feed-scope"
          className="border-b border-divider"
          aria-label="Feed scope"
        >
          {([
            { scope: 'inbox' as const, label: 'Inbox', Icon: LayoutList },
            { scope: 'journals' as const, label: 'Journals', Icon: BookOpen },
          ]).map(({ scope, label, Icon }) => (
            <TabsTrigger key={scope} value={scope}>
              <Icon className="h-4 w-4" aria-hidden />
              {label}
              {scope === 'journals' && journalMonitorCount > 0 && (
                <StatusBadge tone="neutral" size="sm" className="ml-0.5 font-semibold tabular-nums">
                  {journalMonitorCount}
                </StatusBadge>
              )}
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      {/* Journals sub-controls: expand/collapse the groups, or merge them into
          one flat stream. Only shown on the Journals surface. */}
      {feedScope === 'journals' && items.length > 0 && (
        <div className="flex flex-wrap items-center gap-x-4 gap-y-2 text-xs">
          {!mergeJournals && (
            <div className="flex items-center gap-2 text-slate-500">
              <Button variant="link-ink" size="inline"
                onClick={() =>
                  setOpenJournals(
                    new Set(feedRenderList.flatMap((e) => (e.type === 'header' ? [e.journal] : []))),
                  )
                }
                className=""
              >
                Expand all
              </Button>
              <span className="text-slate-300" aria-hidden>·</span>
              <Button variant="link-ink" size="inline"
                onClick={() => setOpenJournals(new Set())}
                className=""
              >
                Collapse all
              </Button>
            </div>
          )}
          <label className="ml-auto inline-flex cursor-pointer items-center gap-2 text-slate-600">
            <Switch checked={mergeJournals} onCheckedChange={(v) => setMergeJournals(v === true)} />
            Merge journals
          </label>
        </div>
      )}

      {/* ── Control bar ────────────────────────────────────────────────────
          Single horizontal strip with three zones separated by dividers:
          [filter] · [sort]  …  [counter + select-all] · [view mode]
          Segmented controls for the binary / ternary toggles, a pill
          button for sort. Nothing here mutates data — all controls are
          local view state.
      ──────────────────────────────────────────────────────────────────── */}
      <ListControlBar
        leading={
          <>
            {/* Filter segmented control — only "All" / "New". */}
            <ToggleGroup
              type="single"
              value={filter}
              onValueChange={(value) => {
                // Radix allows deselecting the active item; we require one always active.
                if (value) setFilter(value as FeedFilter)
              }}
              aria-label="Feed filter"
              variant="segment"
            >
              {FEED_FILTERS.map((value) => (
                <ToggleGroupItem
                  key={value}
                  value={value}
                  className="h-7 min-w-0 px-3 text-xs font-medium"
                >
                  {FEED_FILTER_LABELS[value]}
                </ToggleGroupItem>
              ))}
            </ToggleGroup>
            <div className="h-5 w-px bg-control-edge" aria-hidden />
            {/* "Only what I haven't dealt with." Feed is a chronological
                record, so saved papers stay by default — hiding what you kept
                would make the record dishonest. This is the opt-in view. */}
            <Toggle
              size="chip"
              pressed={hideLibrary}
              onPressedChange={setHideLibrary}
              title={
                hideLibrary
                  ? 'Showing only papers you have not saved or queued'
                  : 'Hide papers already in your Library or reading list'
              }
              className="text-slate-600"
            >
              {hideLibrary ? <EyeOff className="h-3.5 w-3.5" /> : <Eye className="h-3.5 w-3.5" />}
              Not saved or queued
            </Toggle>
            <div className="h-5 w-px bg-control-edge" aria-hidden />
            {/* Show or hide what each kind of source brought. A paper that two
                of them found stays while either one is on. */}
            {feedScope === 'inbox' && !sourceLinked && (
              <>
                <div role="group" aria-label="Show papers from" className="flex items-center gap-1" data-tour="feed-sources">
                  {FEED_SOURCES.map(({ source, label, what, Icon }) => {
                    const on = sources.includes(source)
                    return (
                      <Toggle
                        key={source}
                        size="chip"
                        pressed={on}
                        onPressedChange={(next) => {
                          setSources(
                            FEED_SOURCES.map((entry) => entry.source).filter((entry) =>
                              entry === source ? next : sources.includes(entry),
                            ),
                          )
                          setSelectedIds(new Set())
                        }}
                        title={`${on ? 'Hide' : 'Show'} ${what}`}
                        className="text-slate-600"
                      >
                        <Icon className="h-3.5 w-3.5" aria-hidden />
                        {label}
                      </Toggle>
                    )
                  })}
                  {sources.includes('keywords') && (
                    <Toggle
                      size="chip"
                      pressed={hideWeak}
                      onPressedChange={setHideWeak}
                      title={
                        hideWeak
                          ? 'Show keyword papers that score low for you'
                          : 'Hide keyword papers that score low for you: the word is there, but the subject is probably another'
                      }
                      className="text-slate-600"
                    >
                      {hideWeak ? <EyeOff className="h-3.5 w-3.5" aria-hidden /> : <Eye className="h-3.5 w-3.5" aria-hidden />}
                      Hide weak matches
                    </Toggle>
                  )}
                </div>
                <div className="h-5 w-px bg-control-edge" aria-hidden />
              </>
            )}
          </>
        }
        sort={{
          label: sort === 'relevance' ? 'Relevance' : 'Recent',
          title:
            sort === 'chronological'
              ? 'Currently sorted chronologically — switch to relevance'
              : 'Currently sorted by relevance — switch to chronological',
          ariaLabel: `Sort by ${sort === 'chronological' ? 'relevance' : 'recent'}`,
          onToggle: () => setSort(sort === 'chronological' ? 'relevance' : 'chronological'),
        }}
        count={total}
        selectAll={{
          allSelected: allVisibleSelected,
          onToggle: toggleSelectAllVisible,
          show: items.length > 0,
        }}
      />

      {/* ── Bulk workflow bar ──────────────────────────────────────────────
          Appears only when at least one card is selected. Visually
          distinct alma tint so the "temporary selection mode" reads
          differently from the permanent control bar above.
      ──────────────────────────────────────────────────────────────────── */}
      {selectedIds.size > 0 && (
        <section
          role="region"
          aria-label="Bulk actions"
          className="flex flex-wrap items-center gap-3 rounded-card border border-accent-edge bg-accent-soft px-4 py-2.5 shadow-paper-sm"
        >
          <div className="flex items-center gap-2.5 text-sm">
            <span className="inline-flex h-6 min-w-[1.5rem] items-center justify-center rounded-full bg-alma-600 px-1.5 text-caption font-semibold tabular-nums text-on-fill shadow-paper-sm">
              {selectedIds.size}
            </span>
            <span className="text-slate-700">
              selected
              <span className="mx-1.5 text-slate-300" aria-hidden>·</span>
              <Button variant="link-ink" size="inline"
                onClick={toggleSelectAllVisible}
                className="text-xs"
              >
                {allVisibleSelected ? 'Clear visible' : 'Select all visible'}
              </Button>
            </span>
          </div>
          <div className="ml-auto flex flex-wrap items-center gap-1.5">
            <Button size="sm" variant="outline" onClick={() => bulkMutation.mutate({ action: 'add' })} disabled={bulkMutation.isPending}>Save</Button>
            <Button size="sm" variant="outline" onClick={() => bulkMutation.mutate({ action: 'like' })} disabled={bulkMutation.isPending}>Like</Button>
            <Button size="sm" variant="outline" onClick={() => bulkMutation.mutate({ action: 'love' })} disabled={bulkMutation.isPending}>Love</Button>
            <Button size="sm" variant="outline" onClick={() => bulkMutation.mutate({ action: 'dislike' })} disabled={bulkMutation.isPending}>Dislike</Button>
            <Button size="sm" variant="outline" onClick={() => bulkMutation.mutate({ action: 'dismiss' })} disabled={bulkMutation.isPending}>Dismiss</Button>
            <span className="mx-1 h-5 w-px bg-control-edge" aria-hidden />
            <Button size="sm" variant="ghost" onClick={() => setSelectedIds(new Set())} disabled={bulkMutation.isPending}>
              Clear
            </Button>
          </div>
        </section>
      )}

      {feedQuery.isLoading ? (
        <SkeletonList count={5} />
      ) : feedQuery.isError ? (
        <ErrorState message="Failed to load feed inbox." />
      ) : shownSources.length === 0 ? (
        <EmptyState
          icon={EyeOff}
          title="Every source is hidden"
          description="Turn on Authors, Keywords or Journals above to see their papers."
        />
      ) : items.length === 0 ? (
        feedScope === 'journals' ? (
          <EmptyState
            icon={BookOpen}
            title={
              journalMonitorCount === 0
                ? 'No journals followed yet'
                : filter === 'new'
                  ? 'Nothing new from your journals'
                  : 'No journal papers in the last 60 days'
            }
            description={
              journalMonitorCount === 0
                ? 'Follow a journal from any paper’s venue, or add one under Settings → Feed Monitor Controls. New papers from that journal will collect here, out of your main inbox.'
                : filter === 'new'
                  ? 'Every journal paper here has been on screen. Switch to Show all for the full 60-day window, or run Refresh Inbox.'
                  : 'No papers from your followed journals in the last 60 days. Add a keyword filter to a busy journal here, or run Refresh Inbox.'
            }
          />
        ) : (
          <EmptyState
            icon={Search}
            title={filter === 'new' ? 'Nothing new from the last refresh' : 'No papers published in the last 60 days'}
            description={
              filter === 'new'
                ? 'New shows the papers the latest refresh brought. They stay New until a later refresh brings more. Switch to Show all for your full 60-day inbox, or run Refresh Inbox.'
                : 'The Feed only shows papers from the last 60 days by publication date. Run Refresh Inbox to pull new papers, or follow more authors and add monitors on this page.'
            }
          />
        )
      ) : (
        <RevealList className="space-y-3">
          {feedRenderList.map((entry, i) => {
            if (entry.type === 'header') {
              // A followed journal with no papers yet: a quiet, non-collapsible
              // row so the tab groups still match the "journals followed" badge.
              if (entry.count === 0) {
                return (
                  <RevealItem key={`journal-header-${entry.journal}`} index={i}>
                    <SubPanel variant="flat" padded={false}  className="flex w-full items-center gap-2 border-dashed px-3 py-2 text-slate-400">
                      <BookOpen className="ml-6 h-4 w-4 shrink-0" aria-hidden />
                      <span className="min-w-0 flex-1 truncate text-sm font-medium">{entry.journal}</span>
                      <span className="text-xs">no papers yet · Refresh to fetch</span>
                    </SubPanel>
                  </RevealItem>
                )
              }
              const open = openJournals.has(entry.journal)
              return (
                <RevealItem key={`journal-header-${entry.journal}`} index={i}>
                  <RowButton
                    onClick={() => toggleJournalOpen(entry.journal)}
                    aria-expanded={open}
                    className="rounded-control border border-control-edge bg-control-well px-3 py-2 hover:bg-control-quiet"
                  >
                    <ChevronRight
                      className={cn(
                        'h-4 w-4 shrink-0 text-slate-400 transition-transform',
                        open && 'rotate-90',
                      )}
                      aria-hidden
                    />
                    <BookOpen className="h-4 w-4 shrink-0 text-alma-folio" aria-hidden />
                    <span className="min-w-0 flex-1 truncate text-sm font-semibold text-alma-800">
                      {entry.journal}
                    </span>
                    {entry.newCount > 0 && (
                      <StatusBadge tone="info" className="px-2 text-caption font-semibold">
                        {entry.newCount} new
                      </StatusBadge>
                    )}
                    <span className="text-xs tabular-nums text-slate-400">{entry.count}</span>
                  </RowButton>
                </RevealItem>
              )
            }
            // A collapsed group hides its papers (grouped mode only; inbox and
            // merged entries carry no journal so they always render).
            if (entry.journal && !openJournals.has(entry.journal)) return null
            const item = entry.item
            const paper = toPublication(item)
            const matchedAuthors = item.matched_authors ?? []
            const matchedMonitors = item.matched_monitors ?? []
            const cardPaper = {
              id: item.paper_id,
              title: paper?.title || item.paper_id,
              authors: paper?.authors || 'Unknown authors',
              year: paper?.year,
              journal: paper?.journal,
              url: paper?.url,
              doi: paper?.doi,
              publication_date: paper?.publication_date,
              cited_by_count: paper?.cited_by_count,
              rating: paper?.rating,
              status: paper?.status,
              abstract: paper?.abstract,
              // T5 + T15 — surface S2 TLDR + influential count + the
              // paper_signal ranking on Feed cards. Falsy values hide
              // their chips (sparse-field policy).
              tldr: paper?.tldr ?? null,
              influential_citation_count: paper?.influential_citation_count ?? 0,
              global_signal_score: paper?.global_signal_score ?? 0,
            }
            const breakdown = parseBreakdown(item.score_breakdown)
            const explanation = buildFeedExplanation(item)
            const isSelected = selectedIds.has(item.id)
            const reaction = deriveFeedReaction(item.status)
            const isSaved = deriveFeedIsSaved(item.status, paper?.status)
            const isQueued = paper?.reading_status === 'reading'
            const isNew = Boolean(item.is_new)
            return (
              <RevealItem key={item.id} index={i}>
              <div
                ref={(element) =>
                  observeFeedCard(element, item.id, {
                    feed_item_id: item.id,
                    position: i + 1,
                    surface: 'feed_card',
                  })
                }
                className="relative rounded-control"
                data-tour={i === 0 ? 'feed-card' : undefined}
              >
                <PaperCard
                  selection={{
                    checked: isSelected,
                    onCheckedChange: () => toggleSelection(item.id),
                    ariaLabel: 'Select feed item',
                  }}
                  paper={cardPaper}
                  score={item.signal_value}
                  scoreBreakdown={breakdown}
                  explanation={explanation}
                  followedAuthorNames={followedAuthorNames}
                  followAuthorPendingName={pendingAuthorName}
                  onFollowAuthor={followAuthor}
                  followedVenueKeys={followedVenueKeys}
                  venueFollowPending={pendingVenueName}
                  onFollowVenue={followVenue}
                  onDetails={() => {
                    setSelectedPaper(paper)
                    setDetailOpen(true)
                  }}
                  onQueue={() =>
                    item.paper_id && queueMutation.mutate({ paperId: item.paper_id, nextQueued: !isQueued })
                  }
                  onAdd={() =>
                    isSaved && item.paper_id
                      ? removeFromLibraryMutation.mutate({ paperId: item.paper_id })
                      : actionMutation.mutate({ id: item.id, paperId: item.paper_id, action: 'add' })
                  }
                  onLike={() => actionMutation.mutate({ id: item.id, paperId: item.paper_id, action: 'like' })}
                  onLove={() => actionMutation.mutate({ id: item.id, paperId: item.paper_id, action: 'love' })}
                  onDislike={() => actionMutation.mutate({ id: item.id, paperId: item.paper_id, action: 'dislike' })}
                  onDismiss={() => actionMutation.mutate({ id: item.id, paperId: item.paper_id, action: 'dismiss' })}
                  onUndo={(aspect) => item.paper_id && undoMutation.mutate({ paperId: item.paper_id, aspect })}
                  onAddToCollections={async (collectionIds) => {
                    await actionMutation.mutateAsync({ id: item.id, paperId: item.paper_id, action: 'add', collectionIds })
                  }}
                  dismissLabel="Dismiss"
                  dismissTitle="Dismiss — hide from Feed forever"
                  dislikeTitle="Negative signal — keeps the paper visible in Feed"
                  actionDisabled={
                    /* U-6: disable only THIS card while its own action is
                       in-flight — not every card in the inbox. */
                    (actionMutation.isPending && actionMutation.variables?.id === item.id) ||
                    (queueMutation.isPending && queueMutation.variables?.paperId === item.paper_id) ||
                    (removeFromLibraryMutation.isPending && removeFromLibraryMutation.variables?.paperId === item.paper_id)
                  }
                  reaction={reaction}
                  isSaved={isSaved}
                  savedClickRemoves
                  isQueued={isQueued}
                  trailingHeader={isNew ? <StatusBadge tone="positive" size="sm">New</StatusBadge> : undefined}
                  compactActions
                  // Discover-similar pivot — sends the user to Discovery
                  // with this paper as the seed. Hidden when the row has
                  // no resolved paper_id (Feed entries occasionally arrive
                  // before paper resolution finishes).
                  onPivot={item.paper_id ? () => navigateTo('discovery', {
                    seed: item.paper_id!,
                    seedTitle: cardPaper.title,
                  }) : undefined}
                  // The Feed "why" — which followed authors / monitors surfaced
                  // this paper — rides the card's signal row next to the score
                  // bar and the Why toggle instead of costing its own line. The
                  // publication date that used to sit under it is gone: the
                  // card already prints it inline after the authors.
                  metaSlot={
                    (matchedAuthors.length > 0 || matchedMonitors.length > 0 || item.author_name) ? (
                      <>
                        {matchedAuthors.length > 0 ? (
                          <span className="flex flex-wrap items-center gap-1.5">
                            <span className="inline-flex items-center gap-1 text-slate-500">
                              <UserRound className="h-3.5 w-3.5" />
                              Matches
                            </span>
                            {matchedAuthors.map((authorName) => (
                              <StatusBadge key={`${item.id}-${authorName}`} tone="info" size="sm">
                                {authorName}
                              </StatusBadge>
                            ))}
                          </span>
                        ) : item.author_name ? (
                          <span className="inline-flex items-center gap-1">
                            <UserRound className="h-3.5 w-3.5" />
                            {item.author_name}
                          </span>
                        ) : null}
                        {matchedMonitors.length > 0 && (
                          <span className="flex flex-wrap items-center gap-1.5">
                            <span className="inline-flex items-center gap-1 text-slate-500">
                              <Search className="h-3.5 w-3.5" />
                              Monitors
                            </span>
                            {matchedMonitors.map((monitor) => (
                              <MonitorBadge
                                key={`${item.id}-${monitor.monitor_id ?? monitor.monitor_label}-${monitor.monitor_type ?? 'monitor'}`}
                                monitorType={monitor.monitor_type}
                                label={monitor.monitor_label?.trim() || formatMonitorTypeLabel(monitor.monitor_type)}
                              />
                            ))}
                          </span>
                        )}
                        {matchedMonitors.length === 0 && item.monitor_type && item.monitor_type !== 'author' && item.monitor_label && (
                          <MonitorBadge monitorType={item.monitor_type} label={item.monitor_label} />
                        )}
                      </>
                    ) : undefined
                  }
                >
                  {/* U-6: the "applying" spinner belongs to the in-flight card only. */}
                  {((actionMutation.isPending && actionMutation.variables?.id === item.id) ||
                    (queueMutation.isPending && queueMutation.variables?.paperId === item.paper_id)) && (
                    <div className="mt-2 flex items-center gap-1 text-xs text-slate-500">
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                      Applying action...
                    </div>
                  )}
                </PaperCard>
              </div>
              </RevealItem>
            )
          })}
        </RevealList>
      )}

      {/* U-12: page beyond the first 60 (within the 60-day window). Hidden when
          an author filter is active (that view is already the full filtered set). */}
      {shownSources.length > 0 && (feedQuery.data?.items.length ?? 0) < (feedQuery.data?.total ?? 0) && (
        <div className="mt-4 flex justify-center">
          <Button
            variant="outline"
            size="sm"
            onClick={() => setFeedLimit((n) => n + 60)}
            disabled={feedQuery.isFetching}
          >
            {feedQuery.isFetching ? (
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
            ) : null}
            Load more · {feedQuery.data?.items.length} of {feedQuery.data?.total}
          </Button>
        </div>
      )}

      <PaperDetailPanel paper={selectedPaper} open={detailOpen} onOpenChange={setDetailOpen} surface="feed" />
    </div>
  )
}
