import { useMemo, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useOfferUndo } from '@/hooks/usePaperUndo'
import { BookOpen, Search } from 'lucide-react'

import {
  getReadingQueue,
  type Publication,
  updateReadingStatus,
} from '@/api/client'
import { ErrorState } from '@/components/ui/ErrorState'
import { LoadingState } from '@/components/ui/LoadingState'
import { StatusBadge } from '@/components/ui/status-badge'
import { Input } from '@/components/ui/input'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { ActionablePaperCard, MetricTile } from '@/components/shared'
import { useToast, errorToast} from '@/hooks/useToast'
import { navigateTo } from '@/lib/hashRoute'
import { invalidateAfterPaperMutation } from '@/lib/queryHelpers'
import { formatPaperSource } from '@/lib/format'
import { formatDate } from '@/lib/utils'
import { SubPanel } from '@/components/ui/sub-panel'

type ReadingStatusValue = 'clear' | 'reading' | 'done' | 'excluded'

const STATUS_OPTIONS: Array<{ value: ReadingStatusValue; label: string }> = [
  { value: 'reading', label: 'Reading' },
  { value: 'done', label: 'Done' },
  { value: 'excluded', label: 'Excluded' },
  { value: 'clear', label: 'Remove from Reading List' },
]

const SECTION_ORDER: Array<{
  key: 'reading' | 'done' | 'excluded'
  title: string
  description: string
}> = [
  {
    key: 'reading',
    title: 'Reading',
    description: 'Papers on the reading list.',
  },
  {
    key: 'done',
    title: 'Done',
    description: 'Papers you have already finished.',
  },
  {
    key: 'excluded',
    title: 'Excluded',
    description: 'Papers you decided not to pursue.',
  },
]

function readingListStatusLabel(paper: Publication): string {
  return paper.status === 'library' ? 'Saved' : 'Tracked only'
}

function includesSearch(paper: Publication, query: string): boolean {
  const haystack = [
    paper.title,
    paper.authors,
    paper.journal,
    paper.added_from,
    paper.reading_status,
  ]
    .filter(Boolean)
    .join(' ')
    .toLowerCase()
  return haystack.includes(query)
}

export function ReadingListTab() {
  const [search, setSearch] = useState('')
  const queryClient = useQueryClient()
  const { toast } = useToast()

  const readingQueueQuery = useQuery({
    queryKey: ['reading-queue'],
    queryFn: getReadingQueue,
    staleTime: 30_000,
    retry: 1,
  })

  const { offerReadingUndo } = useOfferUndo()

  const updateReadingMutation = useMutation({
    mutationFn: ({ paperId, nextStatus }: {
      paperId: string
      nextStatus: Exclude<ReadingStatusValue, 'clear'> | null
      previous: string | null
    }) => updateReadingStatus(paperId, nextStatus),
    onSuccess: async (_data, { paperId, previous }) => {
      await invalidateAfterPaperMutation(queryClient)
      toast({ title: 'Reading status updated', action: offerReadingUndo(paperId, previous) })
    },
    onError: () => {
      errorToast('Error', 'Failed to update reading status.')
    },
  })

  const normalizedSearch = search.trim().toLowerCase()
  const sections = useMemo(() => {
    const queue = readingQueueQuery.data
    const buckets = {
      reading: queue?.reading ?? [],
      done: queue?.done ?? [],
      excluded: queue?.excluded ?? [],
    }
    return SECTION_ORDER.map((section) => ({
      ...section,
      items: normalizedSearch
        ? buckets[section.key].filter((paper) => includesSearch(paper, normalizedSearch))
        : buckets[section.key],
      total: buckets[section.key].length,
    }))
  }, [normalizedSearch, readingQueueQuery.data])

  const totalVisible = sections.reduce((sum, section) => sum + section.items.length, 0)
  const totalTracked = sections.reduce((sum, section) => sum + section.total, 0)

  if (readingQueueQuery.isLoading) {
    return <LoadingState message="Loading reading list..." />
  }

  if (readingQueueQuery.isError) {
    return <ErrorState message="Failed to load the reading list." />
  }

  return (
    <div className="space-y-4">
      {/* Bucket scoreboard — three MetricTile align="center" tiles for
          parity with the Library landing's metadata strip. Reading uses
          the Folio-blue accent when > 0 so the active workload reads as
          the eye-catch of this tab; Done is success-emerald (a small,
          satisfying green); Excluded stays neutral. */}
      <div className="grid gap-2 sm:grid-cols-3">
        {sections.map((section) => {
          const tone =
            section.key === 'reading'
              ? section.total > 0
                ? 'accent'
                : 'neutral'
              : section.key === 'done'
                ? 'success'
                : 'neutral'
          return (
            <MetricTile
              key={section.key}
              align="center"
              tone={tone}
              label={section.title}
              value={section.total}
              hint={section.description}
            />
          )
        })}
      </div>

      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative max-w-md flex-1">
          <Search className="absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-slate-400" />
          <Input
            value={search}
            onChange={(event) => setSearch(event.target.value)}
            placeholder="Search reading-list papers..."
            className="pl-9"
          />
        </div>
        <p className="text-sm text-slate-500">
          {normalizedSearch
            ? `Showing ${totalVisible} of ${totalTracked} reading-list papers`
            : `${totalTracked} reading-list papers`}
        </p>
      </div>

      {totalVisible === 0 ? (
        <SubPanel variant="flat" padded={false}  className="px-6 py-12 text-center">
          <BookOpen className="mx-auto h-10 w-10 text-slate-300" />
          <p className="mt-4 text-sm font-medium text-slate-600">No reading-list papers match this view.</p>
          <p className="mt-1 text-xs text-slate-500">
            Queue papers from Saved Library or Corpus to turn reading status into a real workflow.
          </p>
        </SubPanel>
      ) : (
        <div className="space-y-6">
          {sections.map((section) => (
            <div key={section.key} className="space-y-3">
              <div className="flex items-end justify-between gap-3">
                <div>
                  <h3 className="text-lg font-semibold text-alma-800">{section.title}</h3>
                  <p className="text-sm text-slate-500">{section.description}</p>
                </div>
                <StatusBadge tone="outline">{section.items.length}</StatusBadge>
              </div>

              {section.items.length === 0 ? (
                <div className="rounded-card border border-dashed border-divider px-4 py-6 text-sm text-slate-400">
                  No papers in this bucket.
                </div>
              ) : (
                <div className="space-y-3">
                  {section.items.map((paper) => {
                    const readingStatusSlot = (
                      <div className="flex flex-wrap items-center gap-2">
                        <StatusBadge tone="neutral">
                          {readingListStatusLabel(paper)}
                        </StatusBadge>
                        {paper.added_from && <StatusBadge tone="outline">{formatPaperSource(paper.added_from)}</StatusBadge>}
                        {paper.added_at && <StatusBadge tone="outline">Added {formatDate(paper.added_at)}</StatusBadge>}
                        <Select
                          value={(paper.reading_status as ReadingStatusValue | null) ?? 'clear'}
                          onValueChange={(value) => {
                            const nextStatus = value === 'clear' ? null : (value as Exclude<ReadingStatusValue, 'clear'>)
                            updateReadingMutation.mutate({ paperId: paper.id, nextStatus, previous: paper.reading_status ?? null })
                          }}
                        >
                          <SelectTrigger className="h-8 w-40 text-xs">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent>
                            {STATUS_OPTIONS.map((option) => (
                              <SelectItem key={option.value} value={option.value}>
                                {option.label}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>
                    )
                    return (
                      <ActionablePaperCard
                        key={paper.id}
                        paper={paper}
                        surface="library"
                        savedReadOnly={paper.status === 'library'}
                        readingStatusSlot={readingStatusSlot}
                        onPivot={() => navigateTo('discovery', {
                          seed: paper.id,
                          seedTitle: paper.title,
                        })}
                      />
                    )
                  })}
                </div>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
