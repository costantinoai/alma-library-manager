import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertTriangle,
  ChevronDown,
  Database,
  Edit3,
  ExternalLink,
  FileText,
  GitBranch,
  Image as ImageIcon,
  Loader2,
  MessageSquare,
  MoreHorizontal,
  RefreshCw,
  Star,
  Trash2,
  Unlock,
} from 'lucide-react'

import { Button } from '@/components/ui/button'
import { RowButton } from '@/components/ui/row-button'
import { Card } from '@/components/ui/card'
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible'
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { EyebrowLabel } from '@/components/ui/eyebrow-label'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { StatusBadge } from '@/components/ui/status-badge'
import { Textarea } from '@/components/ui/textarea'
import {
  api,
  detachPaper,
  getDerivativeWorks,
  joinPapers,
  listPapers,
  removeKeptSeparate,
  getApiErrorMessage,
  getPriorWorks,
  isStillRunning,
  onlineImportSave,
  refreshPaperNetwork,
  removeFromLibrary,
  resolveImportedPublicationsOpenAlex,
  trackInteraction,
  updateReadingStatus,
  updateSavedPaper,
  type KeptSeparatePaper,
  type PaperActionSurface,
  type PaperComponent,
  type PreprintVersion,
  type Publication,
  type RelatedWork,
} from '@/api/client'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import type { PaperReaction } from '@/components/discovery/PaperActionBar'
import { PaperCard, SignalChip, type PaperCardPaper } from '@/components/shared'
import { AuthorHoverCard } from '@/components/authors/AuthorHoverCard'
import { PaperPdfSection } from '@/components/pdf/PaperPdfSection'
import type { PaperPdfState } from '@/api/client'
import { useAsyncRefresh } from '@/hooks/useAsyncRefresh'
import { errorToast, stillRunningToast, useToast } from '@/hooks/useToast'
import { useOfferUndo, usePaperUndo } from '@/hooks/usePaperUndo'
import { parseAuthorNames } from '@/lib/authorNames'
import { buildHashRoute, navigateTo } from '@/lib/hashRoute'
import { reactionFromRating } from '@/lib/reactions'
import {
  invalidateAfterPaperMutation,
  invalidateQueries,
} from '@/lib/queryHelpers'
import { cn, formatPublicationDate } from '@/lib/utils'

/** The reading select's "none" option is `__none__`, the API's is null. */
function readingFromSelect(value: string): 'reading' | 'done' | 'excluded' | null {
  return value === '__none__' ? null : (value as 'reading' | 'done' | 'excluded')
}

interface PaperTopic {
  term: string
  score?: number | null
  domain?: string | null
  field?: string | null
  subfield?: string | null
  topic_id?: string | null
}

interface PaperDetails extends Publication {
  topics?: PaperTopic[] | null
  is_retracted?: boolean
  referenced_works_count?: number
  components?: PaperComponent[] | null
  preprint_versions?: PreprintVersion[] | null
  kept_separate?: KeptSeparatePaper[] | null
  pdf?: PaperPdfState | null
}

// Render order + presentation for the "Related items" section. Each group is
// one component_type the backend classifier emits (alma.core.components).
const COMPONENT_GROUPS: ReadonlyArray<{
  key: PaperComponent['component_type']
  label: string
  icon: typeof ImageIcon
}> = [
  { key: 'figure', label: 'Figures', icon: ImageIcon },
  { key: 'supplementary', label: 'Supplementary', icon: FileText },
  { key: 'dataset', label: 'Data', icon: Database },
  { key: 'peer_review', label: 'Peer review', icon: MessageSquare },
  { key: 'correction', label: 'Corrections', icon: AlertTriangle },
]

const VERSION_KIND_LABEL: Record<NonNullable<PreprintVersion['kind']>, string> = {
  preprint: 'Preprint',
  deposit: 'Repository copy',
  abstract: 'Meeting abstract',
  duplicate: 'Duplicate',
}

interface PaperDetailPanelProps {
  paper: Publication | null
  open: boolean
  onOpenChange: (open: boolean) => void
  /** The page the popup opens on, recorded with the open and link clicks. */
  surface: PaperActionSurface
}

/**
 * Paper details primitive.
 *
 * Every surface that renders a paper card (Feed, Discovery, Library) opens
 * this dialog on row click. When the dialog opens it lazily pulls the full
 * paper record from `/api/v1/papers/{id}/details` (which includes the
 * semantic topics from `publication_topics`). If the fetch fails or 404s,
 * the dialog still renders the fields already present on the `Publication`
 * handed in by the caller, so the popup never goes blank.
 *
 * Notes are editable inline for papers with `status='library'` — per D5 the
 * organization primitives (notes, ratings, tags, collections) are scoped to
 * saved Library papers. Candidates render notes read-only when present.
 */
export function PaperDetailPanel({ paper, open, onOpenChange, surface }: PaperDetailPanelProps) {
  const [details, setDetails] = useState<PaperDetails | null>(null)
  const [loading, setLoading] = useState(false)
  const [notesDraft, setNotesDraft] = useState('')
  const [priorOpen, setPriorOpen] = useState(false)
  const [derivativeOpen, setDerivativeOpen] = useState(false)
  const queryClient = useQueryClient()
  const { toast } = useToast()

  // T6: read prior / derivative works only when their collapsible is
  // expanded. The read is the stored list; a missing or stale one is fetched
  // from OpenAlex by a background job the section waits on.
  const priorWorks = useNetworkWorks(paper?.id, 'prior', open && priorOpen)
  const derivativeWorks = useNetworkWorks(paper?.id, 'derivative', open && derivativeOpen)

  // Reset collapsed state + cancel fetches when the dialog closes or
  // switches to a different paper. Prevents stale "Extended by" counts
  // from flashing when the user hops between papers.
  useEffect(() => {
    if (!open) {
      setPriorOpen(false)
      setDerivativeOpen(false)
    }
  }, [open, paper?.id])

  useEffect(() => {
    if (!open || !paper?.id) {
      setDetails(null)
      return
    }
    let cancelled = false
    setLoading(true)
    api
      .get<PaperDetails>(`/papers/${encodeURIComponent(paper.id)}/details`)
      .then((data) => { if (!cancelled) setDetails(data) })
      .catch((err: unknown) => {
        // Setting details=null silently strips the panel back to the
        // caller-provided paper record (so the dialog still renders).
        // Log the error so devs see backend failures vs. legitimate
        // "no extended details" responses.
        if (!cancelled) {
          console.warn('[PaperDetailPanel] details fetch failed', paper.id, err)
          setDetails(null)
        }
      })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
  }, [open, paper?.id])

  // Opening the popup is engagement with the paper: recorded, never scored.
  // The backend keeps one open per paper per window, so a re-render or a
  // quick reopen adds nothing.
  useEffect(() => {
    if (open && paper?.id) trackInteraction('paper_open', paper.id, { surface })
  }, [open, paper?.id, surface])

  // Prefer the freshly fetched record; fall back to the caller-provided one.
  const p: PaperDetails | null = details ?? (paper as PaperDetails | null)

  // Sync the draft whenever the source record changes. The draft is the
  // single source of truth while the dialog is open — saves flow back into
  // `details` so a re-open stays in sync without a refetch.
  useEffect(() => {
    setNotesDraft(p?.notes ?? '')
  }, [p?.id, p?.notes])

  const trackLinkClick = () => {
    if (p?.id) trackInteraction('external_link_click', p.id, { surface })
  }
  const doiUrl = p?.doi ? `https://doi.org/${p.doi.replace(/^https?:\/\/doi\.org\//, '')}` : null
  const publishedLabel = formatPublicationDate(p) || null
  const topics = (details?.topics ?? []).filter((t) => t && t.term)
  const keywords = Array.isArray(p?.keywords) ? (p?.keywords as string[]).filter(Boolean) : []
  const components = (details?.components ?? []).filter((c) => c && c.id)
  const preprintVersions = (details?.preprint_versions ?? []).filter((p) => p && p.id)
  const keptSeparate = (details?.kept_separate ?? []).filter((p) => p && p.id)
  const isCorrected = components.some((c) => c.component_type === 'correction')
  const isLibraryPaper = p?.status === 'library'
  const hasUnsavedNotes = (p?.notes ?? '') !== notesDraft

  const notesMutation = useMutation({
    mutationFn: ({ paperId, notes }: { paperId: string; notes: string }) =>
      updateSavedPaper(paperId, { notes }),
    onSuccess: (_updated, vars) => {
      setDetails((prev) => (prev ? { ...prev, notes: vars.notes } : prev))
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['likes'])
      toast({ title: 'Notes saved', description: 'Your notes have been updated.' })
    },
    onError: () => {
      toast({
        title: 'Failed to save notes',
        description: 'Check your connection and try again.',
        variant: 'destructive',
      })
    },
  })

  // ── ... advanced menu state ─────────────────────────────────────
  // Soft edit + add-abstract share one inline editor; the submenu
  // command flag says which fields are visible. Soft remove + re-fetch
  // each have their own AlertDialog confirm.
  const [editMode, setEditMode] = useState<null | 'soft' | 'abstract'>(null)
  const [editTitle, setEditTitle] = useState('')
  const [editAuthors, setEditAuthors] = useState('')
  const [editAbstract, setEditAbstract] = useState('')
  const [removeConfirmOpen, setRemoveConfirmOpen] = useState(false)
  const [refetchConfirmOpen, setRefetchConfirmOpen] = useState(false)

  const openSoftEdit = () => {
    setEditTitle(p?.title ?? '')
    setEditAuthors(p?.authors ?? '')
    setEditAbstract(p?.abstract ?? '')
    setEditMode('soft')
  }
  const openAddAbstract = () => {
    setEditAbstract(p?.abstract ?? '')
    setEditMode('abstract')
  }

  const editMutation = useMutation({
    mutationFn: (body: { title?: string; authors?: string; abstract?: string }) =>
      updateSavedPaper(p!.id, body),
    onSuccess: (updated) => {
      setDetails((prev) => (prev ? { ...prev, ...updated } as PaperDetails : updated as PaperDetails))
      void invalidateAfterPaperMutation(queryClient)
      toast({ title: 'Paper updated' })
      setEditMode(null)
    },
    onError: () => errorToast('Error', 'Could not save edits.'),
  })

  const { offerUndo } = useOfferUndo()

  const removeMutation = useMutation({
    mutationFn: () => removeFromLibrary(p!.id),
    onSuccess: () => {
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['library-info'])
      toast({
        title: 'Removed',
        description: 'Paper soft-removed from Library.',
        action: offerUndo(p!.id),
      })
      setRemoveConfirmOpen(false)
      onOpenChange(false)
    },
    onError: () => errorToast('Error', 'Could not remove paper.'),
  })

  // "Not a duplicate" / "Not a child": promote a merged twin / component back to
  // a standalone paper. Refetches THIS (parent) paper's details so the list it
  // was removed from updates in place, and invalidates the Library/corpus views
  // where the now-standalone paper reappears.
  const detachMutation = useMutation({
    mutationFn: (childId: string) => detachPaper(childId),
    onSuccess: (result) => {
      if (p?.id) {
        api
          .get<PaperDetails>(`/papers/${encodeURIComponent(p.id)}/details`)
          .then((data) => setDetails(data))
          .catch(() => {})
      }
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['library-info'])
      toast({
        title: result.was_component ? 'Detached' : 'Split out',
        description: result.was_component
          ? 'Promoted to a standalone paper. It stays separate.'
          : 'It is its own paper now, and repairs will leave it separate.',
      })
    },
    onError: () => errorToast('Error', 'Could not detach the paper.'),
  })

  const refreshGroup = () => {
    if (p?.id) {
      api
        .get<PaperDetails>(`/papers/${encodeURIComponent(p.id)}/details`)
        .then((data) => setDetails(data))
        .catch(() => {})
    }
    void invalidateAfterPaperMutation(queryClient)
    void invalidateQueries(queryClient, ['library-info'])
  }

  const allowMergeMutation = useMutation({
    mutationFn: (otherId: string) => removeKeptSeparate(p!.id, otherId),
    onSuccess: () => {
      refreshGroup()
      toast({ title: 'Allowed', description: 'A repair may join these two again.' })
    },
    onError: () => errorToast('Error', 'Could not change this.'),
  })

  const [sameSearch, setSameSearch] = useState('')
  const sameResults = useQuery({
    queryKey: ['paper-same-as', sameSearch.trim()],
    queryFn: () => listPapers({ scope: 'all', search: sameSearch.trim(), limit: 5 }),
    enabled: sameSearch.trim().length >= 4,
  })
  const joinMutation = useMutation({
    mutationFn: (otherId: string) => joinPapers(p!.id, otherId),
    onSuccess: () => {
      setSameSearch('')
      refreshGroup()
      toast({ title: 'Joined', description: 'These are one paper now.' })
    },
    onError: () => errorToast('Error', 'Could not join these papers.'),
  })

  const refetchMutation = useMutation({
    // Re-runs OpenAlex enrichment for this single paper. We pass the
    // explicit `items` list so the backend re-resolves regardless of
    // the row's current `openalex_resolution_status` (the
    // `unresolved_only=false` flag means "yes, even if you already
    // think this is resolved").
    mutationFn: () =>
      resolveImportedPublicationsOpenAlex({
        items: [{ paper_id: p!.id }],
        unresolved_only: false,
        wait: true,
      }),
    onSuccess: () => {
      void invalidateAfterPaperMutation(queryClient)
      toast({
        title: 'Re-fetch queued',
        description: 'OpenAlex enrichment will run for this paper.',
      })
      setRefetchConfirmOpen(false)
    },
    onError: () => errorToast('Error', 'Could not queue re-fetch.'),
  })

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-3xl">
        <DialogHeader>
          <div className="flex items-start justify-between gap-3 pr-12">
            <DialogTitle className="text-base leading-snug">
              {p?.title || 'Paper details'}
            </DialogTitle>
            {/* Advanced ... menu — sits next to the title (with pr-12
                to clear the Dialog primitive's auto X close button).
                All four actions only make sense for an actual paper
                row, so the trigger is hidden when `p` is null. */}
            {p ? (
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button
                    type="button"
                    size="icon-sm"
                    variant="muted"
                    aria-label="More actions"
                    className="shrink-0"
                  >
                    <MoreHorizontal className="h-4 w-4" />
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end" className="w-56">
                  <DropdownMenuItem onClick={openSoftEdit} disabled={!isLibraryPaper}>
                    <Edit3 className="mr-2 h-4 w-4" />
                    Edit (title / authors / abstract)
                  </DropdownMenuItem>
                  <DropdownMenuItem onClick={openAddAbstract} disabled={!isLibraryPaper}>
                    <FileText className="mr-2 h-4 w-4" />
                    {p.abstract ? 'Edit abstract' : 'Add abstract'}
                  </DropdownMenuItem>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onClick={() => setRefetchConfirmOpen(true)}>
                    <RefreshCw className="mr-2 h-4 w-4" />
                    Re-fetch metadata
                  </DropdownMenuItem>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem
                    onClick={() => setRemoveConfirmOpen(true)}
                    disabled={!isLibraryPaper}
                    className="text-critical-700 focus:bg-critical-700/10 focus:text-critical-700"
                  >
                    <Trash2 className="mr-2 h-4 w-4" />
                    Remove from Library
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            ) : null}
          </div>
        </DialogHeader>
        {p ? (
          <div className="max-h-[75vh] space-y-4 overflow-y-auto pr-1 text-sm">
            {p.authors && (
              // Each author name is a clickable button wrapped in
              // AuthorHoverCard — same primitive PaperCard uses in
              // Library / Feed / Discovery rows. Click navigates to
               // the Authors page filtered by the name; hover shows
              // the dossier (h-index, citations, top topics) with a
              // Follow button.
              <div className="flex flex-wrap gap-x-1 gap-y-0.5 text-slate-700">
                {parseAuthorNames(p.authors).map((name, idx, arr) => (
                    <span key={`${name}-${idx}`} className="inline-flex items-center">
                      <AuthorHoverCard name={name} paperId={p.id}>
                        <a
                          href={buildHashRoute('authors', { q: name })}
                          className="rounded-control px-0.5 transition-colors hover:bg-alma-folio/10 hover:text-alma-folio"
                          onClick={(e) => e.stopPropagation()}
                        >
                          {name}
                        </a>
                      </AuthorHoverCard>
                      {idx < arr.length - 1 && <span className="text-slate-400">,</span>}
                    </span>
                  ))}
              </div>
            )}

            {/* Venue + publishing facets.
                These are DESCRIPTION, not signal, so they ride the quiet
                `neutral` family via the shared registry and let the coloured
                chips elsewhere carry meaning. (They were all Folio-blue
                `info` before, which made blue mean "any fact at all".) Two
                stay coloured because they genuinely carry valence: `Open
                access` is good news for the reader, and `Retracted` is a true
                alarm that must never read as ordinary chrome. */}
            <div className="flex flex-wrap items-center gap-2">
              {p.journal && (
                <SignalChip kind="venue" size="default">{p.journal}</SignalChip>
              )}
              {publishedLabel && (
                <SignalChip kind="year" size="default">Published {publishedLabel}</SignalChip>
              )}
              {p.cited_by_count != null && p.cited_by_count > 0 && (
                <SignalChip kind="trending" size="default" title="Times cited (OpenAlex)">
                  {p.cited_by_count.toLocaleString()} citations
                </SignalChip>
              )}
              {p.fwci != null && (
                <SignalChip kind="trending" size="default" title="Field-Weighted Citation Impact">
                  FWCI {p.fwci.toFixed(2)}
                </SignalChip>
              )}
              {p.work_type && (
                <SignalChip kind="work-type" size="default">{p.work_type}</SignalChip>
              )}
              {p.language && (
                <SignalChip kind="language" size="default">{p.language.toUpperCase()}</SignalChip>
              )}
              {p.is_oa && (
                <StatusBadge tone="positive" icon={Unlock} title="Freely readable">
                  Open access{p.oa_status ? ` · ${p.oa_status}` : ''}
                </StatusBadge>
              )}
              {isCorrected && <StatusBadge tone="warning" size="sm">Corrected</StatusBadge>}
              {p.is_retracted && (
                <StatusBadge tone="negative" icon={AlertTriangle}>Retracted</StatusBadge>
              )}
              {p.status && (
                <SignalChip kind="meta" size="default" className="capitalize">{p.status}</SignalChip>
              )}
            </div>

            {/* External links */}
            <div className="flex flex-wrap items-center gap-3 text-xs">
              {p.url && (
                <a
                  href={p.url}
                  onClick={trackLinkClick}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 text-alma-700 hover:text-alma-800 hover:underline"
                >
                  <ExternalLink className="h-3 w-3" />
                  Open source
                </a>
              )}
              {p.oa_url && p.oa_url !== p.url && (
                <a
                  href={p.oa_url}
                  onClick={trackLinkClick}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 text-alma-700 hover:text-alma-800 hover:underline"
                >
                  <ExternalLink className="h-3 w-3" />
                  Open access copy
                </a>
              )}
              {doiUrl && (
                <a
                  href={doiUrl}
                  onClick={trackLinkClick}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 text-alma-700 hover:text-alma-800 hover:underline"
                >
                  <ExternalLink className="h-3 w-3" />
                  DOI: {p.doi}
                </a>
              )}
              {p.openalex_id && (
                <span className="text-slate-500">OpenAlex: {p.openalex_id}</span>
              )}
              {p.referenced_works_count != null && p.referenced_works_count > 0 && (
                <span className="text-slate-500">{p.referenced_works_count} references</span>
              )}
            </div>

            {/* The kept PDF: open it, or find / attach one (task 81). */}
            <PaperPdfSection paperId={p.id} pdf={details?.pdf} />

            {/* Abstract */}
            <section>
              <EyebrowLabel tone="muted" className="mb-1 inline-flex items-center gap-2">
                Abstract
                {loading && <Loader2 className="h-3 w-3 animate-spin text-slate-400" />}
              </EyebrowLabel>
              {p.abstract ? (
                // Abstract sits on a lifted Card (one rung above the dialog
                // body on the neutral ladder) so it reads as "the work itself"
                // — paper-with-ink-on-it — distinct from the chrome around it.
                <Card className="max-h-96 overflow-auto whitespace-pre-wrap p-4 leading-relaxed text-alma-900">
                  {p.abstract.length > 200 && (
                    <span
                      className="float-left mr-2 mt-1 font-brand text-figure-lg font-semibold leading-none text-alma-800"
                      aria-hidden
                    >
                      {p.abstract[0]}
                    </span>
                  )}
                  {p.abstract.length > 200 ? p.abstract.slice(1) : p.abstract}
                </Card>
              ) : (
                <div className="text-xs italic text-slate-400">
                  No abstract available for this paper.
                </div>
              )}
            </section>

            {/* T6 — Prior Works ("Builds on") */}
            <RelatedWorksSection
              direction="prior"
              open={priorOpen}
              onOpenChange={setPriorOpen}
              onPaperClick={(childId, childTitle) => {
                onOpenChange(false)
                navigateTo('discovery', { seed: childId, seedTitle: childTitle })
              }}
              isLoading={priorWorks.isLoading}
              works={priorWorks.works}
              error={priorWorks.error}
            />

            {/* T6 — Derivative Works ("Extended by") */}
            <RelatedWorksSection
              direction="derivative"
              open={derivativeOpen}
              onOpenChange={setDerivativeOpen}
              onPaperClick={(childId, childTitle) => {
                onOpenChange(false)
                navigateTo('discovery', { seed: childId, seedTitle: childTitle })
              }}
              isLoading={derivativeWorks.isLoading}
              works={derivativeWorks.works}
              error={derivativeWorks.error}
            />

            {/* Semantic topics (OpenAlex) */}
            {topics.length > 0 && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">Topics</EyebrowLabel>
                <div className="flex flex-wrap gap-1.5">
                  {topics.map((t) => {
                    const hierarchy = [t.domain, t.field, t.subfield].filter(Boolean).join(' › ')
                    const title = hierarchy
                      ? `${hierarchy}${t.score != null ? ` · score ${Number(t.score).toFixed(2)}` : ''}`
                      : t.term
                    return (
                      <StatusBadge
                        key={`${t.term}-${t.topic_id ?? ''}`}
                        tone="info"
                        size="sm"
                        title={title}
                      >
                        {t.term}
                        {t.score != null && (
                          <span className="ml-1 text-2xs tabular-nums opacity-70">
                            {(Number(t.score) * 100).toFixed(0)}
                          </span>
                        )}
                      </StatusBadge>
                    )
                  })}
                </div>
              </section>
            )}

            {/* Keywords (OpenAlex) */}
            {keywords.length > 0 && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">Keywords</EyebrowLabel>
                <div className="flex flex-wrap gap-1.5">
                  {keywords.map((kw) => (
                    <StatusBadge key={kw} tone="info" size="sm">{kw}</StatusBadge>
                  ))}
                </div>
              </section>
            )}

            {/* Related items — figures / supplementary / data / peer review
                that belong to this paper. They're hidden from the Feed inbox
                and surfaced here instead (alma.core.components). */}
            {components.length > 0 && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">Related items</EyebrowLabel>
                <div className="space-y-3">
                  {COMPONENT_GROUPS.map((group) => {
                    const items = components.filter((c) => c.component_type === group.key)
                    if (items.length === 0) return null
                    const Icon = group.icon
                    return (
                      <div key={group.key}>
                        <div className="mb-1 flex items-center gap-1.5 text-xs font-medium text-slate-500">
                          <Icon className="h-3.5 w-3.5" />
                          {group.label}
                          <StatusBadge tone="neutral" size="sm">{items.length}</StatusBadge>
                        </div>
                        <ul className="space-y-1 text-xs">
                          {items.map((c) => {
                            const label = c.title || c.doi || 'Untitled item'
                            return (
                              <li key={c.id} className="flex items-start justify-between gap-2">
                                {c.url ? (
                                  <a
                                    href={c.url}
                                    target="_blank"
                                    rel="noopener noreferrer"
                                    className="inline-flex min-w-0 items-start gap-1 text-alma-700 hover:text-alma-800 hover:underline"
                                  >
                                    <ExternalLink className="mt-0.5 h-3 w-3 shrink-0" />
                                    <span className="truncate">{label}</span>
                                  </a>
                                ) : (
                                  <span className="min-w-0 truncate text-slate-600">{label}</span>
                                )}
                                <Button
                                  variant="muted"
                                  size="sm"
                                  className="h-6 shrink-0 px-1.5 text-caption"
                                  disabled={detachMutation.isPending}
                                  onClick={() => detachMutation.mutate(c.id)}
                                  title="This is not a part of this paper — make it a standalone paper"
                                >
                                  Not a child
                                </Button>
                              </li>
                            )
                          })}
                        </ul>
                      </div>
                    )
                  })}
                </div>
              </section>
            )}

            {/* Preprint version(s) — the preprint twin absorbed into this
                published paper (alma.application.preprint_dedup). Hidden
                everywhere else; surfaced here so the absorbed preprint stays
                visible + openable under its published parent. Distinct from
                "Related items" (part-of): a preprint is the same work earlier. */}
            {preprintVersions.length > 0 && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">
                  {preprintVersions.length > 1 ? 'Versions' : 'Version'}
                </EyebrowLabel>
                <ul className="space-y-1 text-xs">
                  {preprintVersions.map((pre) => {
                    const label = pre.title || pre.doi || 'Untitled preprint'
                    const source = pre.kind ? VERSION_KIND_LABEL[pre.kind] : ''
                    return (
                      <li key={pre.id} className="flex items-start justify-between gap-2">
                        <span className="flex min-w-0 items-start gap-1.5">
                          <GitBranch className="mt-0.5 h-3.5 w-3.5 shrink-0 text-slate-500" />
                          <span className="min-w-0">
                            {pre.url ? (
                              <a
                                href={pre.url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="text-alma-700 hover:text-alma-800 hover:underline"
                              >
                                {label}
                              </a>
                            ) : (
                              <span className="text-slate-600">{label}</span>
                            )}
                            {source && (
                              <StatusBadge tone="neutral" size="sm" className="ml-1.5 align-middle">
                                {source}
                              </StatusBadge>
                            )}
                          </span>
                        </span>
                        <Button
                          variant="muted"
                          size="sm"
                          className="h-6 shrink-0 px-1.5 text-caption"
                          disabled={detachMutation.isPending}
                          onClick={() => detachMutation.mutate(pre.id)}
                          title="This is a different paper, not a duplicate — split it back out as its own item"
                        >
                          Not a duplicate
                        </Button>
                      </li>
                    )
                  })}
                </ul>
              </section>
            )}

            {keptSeparate.length > 0 && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">Kept separate</EyebrowLabel>
                <ul className="space-y-1 text-xs">
                  {keptSeparate.map((other) => (
                    <li key={other.id} className="flex items-start justify-between gap-2">
                      <span className="min-w-0 truncate text-slate-600">{other.title || other.doi}</span>
                      <Button
                        variant="muted"
                        size="sm"
                        className="h-6 shrink-0 px-1.5 text-caption"
                        disabled={allowMergeMutation.isPending}
                        onClick={() => allowMergeMutation.mutate(other.id)}
                        title="Let a repair join these two again"
                      >
                        Allow merge
                      </Button>
                    </li>
                  ))}
                </ul>
              </section>
            )}

            {p?.id && (
              <section>
                <EyebrowLabel tone="muted" className="mb-1">Same paper as</EyebrowLabel>
                <Input
                  value={sameSearch}
                  onChange={(event) => setSameSearch(event.target.value)}
                  placeholder="Search by title or DOI"
                  aria-label="Find the same paper by title or DOI"
                />
                {(sameResults.data ?? [])
                  .filter((match) => match.id !== p.id)
                  .map((match) => (
                    <div key={match.id} className="mt-1 flex items-start justify-between gap-2 text-xs">
                      <span className="min-w-0 truncate text-slate-600">
                        {match.title} {match.year ? `(${match.year})` : ''}
                      </span>
                      <Button
                        variant="muted"
                        size="sm"
                        className="h-6 shrink-0 px-1.5 text-caption"
                        disabled={joinMutation.isPending}
                        onClick={() => joinMutation.mutate(match.id)}
                      >
                        Same paper
                      </Button>
                    </div>
                  ))}
              </section>
            )}

            {/* Notes — editable for Library papers, read-only elsewhere */}
            {isLibraryPaper ? (
              <section>
                <div className="mb-1 flex items-center justify-between">
                  <EyebrowLabel tone="muted">Notes</EyebrowLabel>
                  {hasUnsavedNotes && <span className="text-2xs font-normal italic text-warning-600">Unsaved changes</span>}
                </div>
                <Textarea
                  value={notesDraft}
                  onChange={(e) => setNotesDraft(e.target.value)}
                  placeholder="Add personal notes about this paper…"
                  rows={4}
                  // Override the default warm Textarea bg with a cool
                  // grayish off-white so the notes box reads as a
                  // neutral input field, distinct from the warm paper
                  // surfaces around it.
                  className="text-sm text-slate-700"
                />
                <div className="mt-2 flex items-center justify-end gap-2">
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => setNotesDraft(p.notes ?? '')}
                    disabled={!hasUnsavedNotes || notesMutation.isPending}
                  >
                    Reset
                  </Button>
                  <Button
                    size="sm"
                    onClick={() => notesMutation.mutate({ paperId: p.id, notes: notesDraft })}
                    disabled={!hasUnsavedNotes || notesMutation.isPending}
                  >
                    {notesMutation.isPending && <Loader2 className="h-3 w-3 animate-spin" />}
                    Save notes
                  </Button>
                </div>
              </section>
            ) : (
              p.notes && (
                <section>
                  <div className="mb-1 text-caption font-semibold uppercase tracking-wide text-slate-500">
                    Notes
                  </div>
                  <Card className="p-3 text-slate-700 whitespace-pre-wrap">
                    {p.notes}
                  </Card>
                </section>
              )
            )}
          </div>
        ) : (
          <div className="text-sm text-slate-500">No paper selected.</div>
        )}
      </DialogContent>

      {/* Soft-edit / add-abstract sub-dialog. Shares one inline editor;
          `editMode` says which field set is visible. The library
          backend's PUT /library/saved/{id} accepts any subset of
          {title, authors, abstract, notes, rating} so partial edits
          don't clobber sibling fields. */}
      <Dialog open={editMode !== null} onOpenChange={(o) => !o && setEditMode(null)}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>
              {editMode === 'abstract' ? 'Add / edit abstract' : 'Edit paper metadata'}
            </DialogTitle>
          </DialogHeader>
          <div className="space-y-3">
            {editMode === 'soft' ? (
              <>
                <div className="space-y-1">
                  <Label htmlFor="paper-edit-title">Title</Label>
                  <Input
                    id="paper-edit-title"
                    value={editTitle}
                    onChange={(e) => setEditTitle(e.target.value)}
                  />
                </div>
                <div className="space-y-1">
                  <Label htmlFor="paper-edit-authors">Authors</Label>
                  <Input
                    id="paper-edit-authors"
                    value={editAuthors}
                    onChange={(e) => setEditAuthors(e.target.value)}
                    placeholder="e.g. Smith J, Doe A, Lee K"
                  />
                </div>
                <div className="space-y-1">
                  <Label htmlFor="paper-edit-abstract">Abstract</Label>
                  <Textarea
                    id="paper-edit-abstract"
                    rows={6}
                    value={editAbstract}
                    onChange={(e) => setEditAbstract(e.target.value)}
                    className="text-sm text-slate-700"
                  />
                </div>
              </>
            ) : (
              <div className="space-y-1">
                <Label htmlFor="paper-edit-abstract-only">Abstract</Label>
                <Textarea
                  id="paper-edit-abstract-only"
                  rows={10}
                  value={editAbstract}
                  onChange={(e) => setEditAbstract(e.target.value)}
                  placeholder="Paste the paper's abstract here…"
                  className="text-sm text-slate-700"
                />
              </div>
            )}
          </div>
          <DialogFooter>
            <Button variant="ghost" onClick={() => setEditMode(null)} disabled={editMutation.isPending}>
              Cancel
            </Button>
            <Button
              onClick={() => {
                if (editMode === 'abstract') {
                  editMutation.mutate({ abstract: editAbstract })
                } else {
                  editMutation.mutate({
                    title: editTitle,
                    authors: editAuthors,
                    abstract: editAbstract,
                  })
                }
              }}
              disabled={editMutation.isPending}
            >
              {editMutation.isPending && <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />}
              Save
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Soft-remove confirm — D3 lifecycle: row stays in `papers` with
          status='removed' so Discovery can read it as a negative
          signal. The user-facing copy says "Remove" rather than
          "Delete" because nothing is hard-deleted. */}
      <AlertDialog open={removeConfirmOpen} onOpenChange={setRemoveConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Remove this paper from your Library?</AlertDialogTitle>
            <AlertDialogDescription>
              The paper stays in the corpus (Discovery uses it as a negative signal —
              it won't be re-suggested). You can re-add it from the Corpus explorer
              at any time. Notes, rating, and tags will be preserved.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={removeMutation.isPending}>Cancel</AlertDialogCancel>
            <AlertDialogAction
              onClick={(e) => {
                e.preventDefault()
                removeMutation.mutate()
              }}
              variant="destructive"
              disabled={removeMutation.isPending}
            >
              {removeMutation.isPending && <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />}
              Remove
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      {/* Re-fetch confirm — re-runs the OpenAlex enrichment pipeline
          for this single paper. Uses the existing
          /library/import/resolve-openalex endpoint with an explicit
          items list + unresolved_only=false so the row gets re-resolved
          regardless of its current status. */}
      <AlertDialog open={refetchConfirmOpen} onOpenChange={setRefetchConfirmOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Re-fetch metadata from OpenAlex?</AlertDialogTitle>
            <AlertDialogDescription>
              Re-runs the OpenAlex enrichment pipeline for this paper.
              Title, authors, abstract, journal, and OpenAlex ID will
              be overwritten with the latest from OpenAlex if the
              lookup succeeds. Manual edits via "Edit" will be lost.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={refetchMutation.isPending}>Cancel</AlertDialogCancel>
            <AlertDialogAction
              variant="default"
              onClick={(e) => {
                e.preventDefault()
                refetchMutation.mutate()
              }}
              disabled={refetchMutation.isPending}
            >
              {refetchMutation.isPending && <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />}
              Re-fetch
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </Dialog>
  )
}


// ============================================================================
// T6 — Prior / Derivative Works section
// ============================================================================

/**
 * One network tab's list: the stored read, plus the OpenAlex fetch job when
 * the stored list is missing or stale (`useAsyncRefresh`: POST, wait for the
 * job, invalidate the read). A stale list stays on screen while it refreshes.
 */
function useNetworkWorks(
  paperId: string | undefined,
  kind: 'prior' | 'derivative',
  enabled: boolean,
) {
  const queryKey = [kind === 'prior' ? 'paper-prior-works' : 'paper-derivative-works', paperId]
  const query = useQuery({
    queryKey,
    queryFn: () => (kind === 'prior' ? getPriorWorks(paperId!, 30) : getDerivativeWorks(paperId!, 30)),
    enabled: !!paperId && enabled,
    staleTime: 5 * 60_000,
  })
  const due = query.data?.status === 'missing' || query.data?.status === 'stale'
  const { building, buildError } = useAsyncRefresh({
    queryKey,
    enabled: !!paperId && enabled && due,
    request: (force) => refreshPaperNetwork(paperId!, kind, force),
  })
  const works = query.data?.works ?? []
  return {
    works,
    isLoading: query.isLoading || (building && works.length === 0),
    error: buildError ?? (query.isError ? getApiErrorMessage(query.error) : null),
  }
}

function RelatedWorksSection({
  direction,
  open,
  onOpenChange,
  onPaperClick,
  isLoading,
  works,
  error,
}: {
  direction: 'prior' | 'derivative'
  open: boolean
  onOpenChange: (value: boolean) => void
  onPaperClick: (paperId: string, title: string) => void
  isLoading: boolean
  works: RelatedWork[]
  error: string | null
}) {
  const heading = direction === 'prior' ? 'Builds on' : 'Extended by'
  const sublabel = direction === 'prior'
    ? 'Papers this one cites (from your corpus)'
    : 'Papers in your corpus that cite this one'
  const emptyCopy = direction === 'prior'
    ? 'No referenced papers from this one are in your corpus yet. Refresh the lens that surfaced it, or import references manually.'
    : 'Nothing in your corpus cites this paper yet. Papers saved or tracked later may fill this in.'
  const count = works.length

  return (
    <Collapsible open={open} onOpenChange={onOpenChange}>
      <CollapsibleTrigger asChild>
        <RowButton className="group/rel justify-between rounded-control border border-control-edge bg-control-well px-3 py-2 hover:border-control-edge-strong hover:bg-control-quiet"
        >
          <div className="flex min-w-0 items-center gap-2">
            <span className="text-caption font-semibold uppercase tracking-wide text-slate-500">
              {heading}
            </span>
            {(isLoading || count > 0) && (
              <StatusBadge tone="neutral">
                {isLoading ? 'loading…' : String(count)}
              </StatusBadge>
            )}
            <span className="truncate text-caption text-slate-400">{sublabel}</span>
          </div>
          <ChevronDown
            className={cn(
              'h-4 w-4 shrink-0 text-slate-400 transition-transform duration-150',
              open && 'rotate-180',
            )}
          />
        </RowButton>
      </CollapsibleTrigger>
      <CollapsibleContent className="mt-2 space-y-2">
        {error && (
          <div className="text-xs text-critical-600">
            Could not fetch from OpenAlex: {error}
          </div>
        )}
        {isLoading ? (
          <div className="flex items-center justify-center py-4 text-xs text-slate-400">
            <Loader2 className="mr-2 h-3 w-3 animate-spin" /> Loading…
          </div>
        ) : works.length === 0 ? (
          <div className="text-xs italic text-slate-400">
            {emptyCopy}
          </div>
        ) : (
          works.map((work, idx) => (
            <RelatedWorkRow
              key={work.paper_id || `${direction}-${idx}`}
              work={work}
              direction={direction}
              onPivotClick={onPaperClick}
            />
          ))
        )}
      </CollapsibleContent>
    </Collapsible>
  )
}


/**
 * Single row in a related-works section. Renders the canonical
 * `<PaperCard size="compact">` so Builds-on / Extended-by reads in
 * the exact same shape and tone as Library / Feed / Discovery rows.
 * Click-to-open opens the parent dialog on this paper; the brand
 * Discover-similar Compass icon (PaperCard's `onPivot` slot) takes
 * over what this surface used to call "Pivot" — the word is gone.
 *
 * Action contract is the canonical Add / Like / Love / Dislike
 * (3/4/5/1) wired through `onlineImportSave` — same path Find &
 * Add uses, which means non-local rows (only an OpenAlex ID +
 * title) get auto-resolved + saved on first action without a
 * separate "import then save" step. Local rows route through the
 * same endpoint; the backend dedupes by openalex_id / paper_id.
 *
 * Local rows additionally get the reading-status select via
 * PaperCard's `quickActions` slot (parity with Library landing /
 * AuthorDetailPanel publications tab).
 */
function RelatedWorkRow({
  work,
  direction,
  onPivotClick,
}: {
  work: RelatedWork
  direction: 'prior' | 'derivative'
  onPivotClick: (paperId: string, title: string) => void
}) {
  const queryClient = useQueryClient()
  const { toast } = useToast()
  // Per-row reaction + saved state. The backend response from
  // onlineImportSave is authoritative — we mirror its `status`
  // (library vs other) and the reaction from the action that fired.
  const [reaction, setReaction] = useState<PaperReaction>(reactionFromRating(work.rating))
  const [isSaved, setIsSaved] = useState<boolean>(!!work.paper_id && work.rating != null)
  const [readingStatus, setReadingStatus] = useState<string>('__none__')
  const hasLocal = !!work.paper_id
  // Project the trimmed RelatedWork shape onto the canonical
  // PaperCardPaper shape. Use the RelatedWork's openalex_id as the
  // card id when there's no local row, so the key stays stable.
  const cardPaper: PaperCardPaper = {
    id: work.paper_id || `related-${work.title}`,
    title: work.title,
    authors: work.authors ?? '',
    year: work.year ?? null,
    journal: work.journal ?? undefined,
    doi: work.doi ?? undefined,
    url: work.url ?? undefined,
    cited_by_count: work.cited_by_count ?? 0,
    influential_citation_count: work.influential_citation_count ?? 0,
    rating: work.rating ?? undefined,
    tldr: work.tldr ?? null,
    status: isSaved ? 'library' : undefined,
  }

  const { offerUndo, offerReadingUndo } = useOfferUndo()

  const actionMutation = useMutation({
    mutationFn: (action: 'add' | 'like' | 'love' | 'dislike') =>
      onlineImportSave({
        action,
        openalex_id: (work as { openalex_id?: string }).openalex_id ?? undefined,
        doi: work.doi ?? undefined,
        title: work.title,
      }),
    onSuccess: (resp, action) => {
      if (isStillRunning(resp)) {
        stillRunningToast('Save still running')
        return
      }
      const wasSaved = isSaved
      const wasReaction = reaction
      setIsSaved(resp.status === 'library')
      setReaction(action === 'add' ? null : action)
      void invalidateAfterPaperMutation(queryClient)
      void invalidateQueries(queryClient, ['paper-prior-works'], ['paper-derivative-works'])
      toast({
        title:
          action === 'dislike'
            ? resp.status === 'library'
              ? 'Signal recorded'
              : 'Dismissed'
            : action === 'like'
              ? 'Liked'
              : action === 'love'
                ? 'Loved'
                : 'Saved to Library',
        description: resp.title || work.title,
        action: resp.paper_id
          ? {
              label: 'Undo',
              onClick: () => {
                offerUndo(resp.paper_id!).onClick()
                setIsSaved(wasSaved)
                setReaction(wasReaction)
              },
            }
          : undefined,
      })
    },
    onError: () => errorToast('Error', 'Action failed'),
  })

  const undoMutation = usePaperUndo()

  const readingMutation = useMutation({
    mutationFn: ({ status }: { status: string; previous: string }) =>
      updateReadingStatus(work.paper_id!, readingFromSelect(status)),
    onSuccess: (_data, { previous }) => {
      void invalidateAfterPaperMutation(queryClient)
      toast({
        title: 'Reading status updated',
        action: {
          label: 'Undo',
          onClick: () => {
            offerReadingUndo(work.paper_id!, readingFromSelect(previous)).onClick()
            setReadingStatus(previous)
          },
        },
      })
    },
    onError: () => errorToast('Error', 'Could not update reading status'),
  })

  const readingStatusSlot = hasLocal ? (
    <Select
      value={readingStatus}
      onValueChange={(v) => {
        readingMutation.mutate({ status: v, previous: readingStatus })
        setReadingStatus(v)
      }}
    >
      <SelectTrigger className="h-7 w-[120px] text-xs">
        <SelectValue placeholder="Reading" />
      </SelectTrigger>
      <SelectContent>
        <SelectItem value="__none__">Not on list</SelectItem>
        <SelectItem value="reading">Reading</SelectItem>
        <SelectItem value="done">Done</SelectItem>
        <SelectItem value="excluded">Excluded</SelectItem>
      </SelectContent>
    </Select>
  ) : undefined

  return (
    <PaperCard
      paper={cardPaper}
      size="compact"
      // Lighter shade than the dialog body — matches the "more
      // forefront = lighter" rule (the dialog body now sits on warm
      // parchment, the cards inside lift to off-white).
      className="bg-surface-2"
      isSaved={isSaved}
      reaction={reaction}
      actionDisabled={actionMutation.isPending}
      onAdd={() => actionMutation.mutate('add')}
      onLike={() => actionMutation.mutate('like')}
      onLove={() => actionMutation.mutate('love')}
      onDislike={() => actionMutation.mutate('dislike')}
      onUndo={(aspect) => {
        if (!work.paper_id) return
        undoMutation.mutate({ paperId: work.paper_id, aspect })
        if (aspect === 'membership') {
          setIsSaved(false)
          setReaction(null)
        } else if (aspect === 'rating') {
          setReaction(null)
        }
      }}
      readingStatusSlot={readingStatusSlot}
      // Click-to-open re-seeds the parent dialog with this paper
      // (only when the row is in the local corpus — non-local
      // rows have no detail page to open, so the click is no-op).
      onDetails={hasLocal ? () => onPivotClick(work.paper_id!, work.title) : undefined}
      // Discover-similar Compass action — same primitive PaperCard
      // exposes everywhere (Feed / Discovery / Library). No
      // "Pivot" word in the UI; the icon + tooltip carries the
      // affordance.
      onPivot={
        hasLocal ? () => onPivotClick(work.paper_id!, work.title) : undefined
      }
      // Influential-citation gold star is a derivative-only signal;
      // surface it via PaperCard's trailingHeader slot so it sits at
      // the top-right of the card instead of inline with the title.
      trailingHeader={
        direction === 'derivative' && work.is_influential ? (
          <span
            className="inline-flex shrink-0"
            title="S2 classified this citation as influential"
            aria-label="Influential citation"
          >
            <Star className="h-3.5 w-3.5 fill-warning-500 text-warning-500" />
          </span>
        ) : undefined
      }
    />
  )
}
