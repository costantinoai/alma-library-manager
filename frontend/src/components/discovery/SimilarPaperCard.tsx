import type { SimilarityResultItem } from '@/api/client'
import { ActionablePaperCard } from '@/components/shared'
import { StatusBadge } from '@/components/ui/status-badge'
import { navigateTo } from '@/lib/hashRoute'

/** One "similar papers" result, in Discovery's anchored view and in the Library's dialog. */
export function SimilarPaperCard({ item }: { item: SimilarityResultItem }) {
  return (
    <ActionablePaperCard
      paper={{
        // Only a corpus paper has an id of ours; the card needs some id for its key.
        id: item.paper_id ?? item.source_key ?? item.title,
        title: item.title,
        authors: item.authors ?? '',
        year: item.year ?? null,
        url: item.url ?? undefined,
        doi: item.doi ?? undefined,
      }}
      target={{
        paperId: item.paper_id,
        title: item.title,
        doi: item.doi,
        url: item.url,
        status: item.status,
        rating: item.rating,
        readingStatus: item.reading_status,
      }}
      score={item.score}
      scoreBreakdown={item.score_breakdown}
      size="compact"
      onPivot={
        item.paper_id
          ? () => navigateTo('discovery', { seed: item.paper_id!, seedTitle: item.title })
          : undefined
      }
    >
      <div className="mt-2 flex flex-wrap gap-1.5">
        <StatusBadge tone="outline" size="sm">
          {(item.source_type ?? 'similar').replace(/_/g, ' ')}
        </StatusBadge>
      </div>
    </ActionablePaperCard>
  )
}
