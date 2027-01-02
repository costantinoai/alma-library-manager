import {
  Loader2,
  Sparkles,
  RefreshCw,
  Database,
} from 'lucide-react'
import { DiscoverIcon } from '@/components/ui/brand-icons'
import { type SimilarityResponse } from '@/api/client'
import { SimilarPaperCard } from '@/components/discovery/SimilarPaperCard'
import { Button } from '@/components/ui/button'
import { StatusBadge } from '@/components/ui/status-badge'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { EmptyState } from '@/components/ui/empty-state'
import { LoadingState } from '@/components/ui/LoadingState'

interface SimilarResultsDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  data: SimilarityResponse | null
  isLoading: boolean
  onRefresh: () => void
}

export function SimilarResultsDialog({
  open,
  onOpenChange,
  data,
  isLoading,
  onRefresh,
}: SimilarResultsDialogProps) {
  // A source that gave no answer is an error, never "no results".
  const unanswered = (data?.channels ?? []).filter((channel) => channel.error)

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-2xl max-h-[80vh] flex flex-col">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Sparkles className="h-5 w-5 text-accent" />
            Similar Papers
            {data && (
              <StatusBadge tone="neutral" className="ml-2">
                {data.results.length} found
              </StatusBadge>
            )}
            {data?.cached && (
              <StatusBadge tone="outline" className="ml-1 text-xs">
                <Database className="mr-1 h-3 w-3" />
                Cached
              </StatusBadge>
            )}
          </DialogTitle>
          <DialogDescription>
            Papers related to your {data?.seed_count ?? 0} selected publication{(data?.seed_count ?? 0) !== 1 ? 's' : ''}.
          </DialogDescription>
          {unanswered.length > 0 && (
            <div className="flex flex-wrap gap-1">
              {unanswered.map((channel) => (
                <StatusBadge key={channel.name} tone="warning" title={channel.error ?? undefined}>
                  {channel.name} did not answer
                </StatusBadge>
              ))}
            </div>
          )}
        </DialogHeader>

        <div className="flex-1 overflow-y-auto space-y-3 py-2">
          {isLoading ? (
            <LoadingState message="Searching for similar papers..." />
          ) : !data || data.results.length === 0 ? (
            unanswered.length > 0 ? (
              <EmptyState
                icon={DiscoverIcon}
                title="The sources did not answer."
                description="Nothing came back from the sources marked above. Refresh to ask them again."
              />
            ) : (
              <EmptyState
                icon={DiscoverIcon}
                title="No similar papers found."
                description="Try selecting different papers or adjusting your discovery settings."
              />
            )
          ) : (
            data.results.map((item) => (
              <SimilarPaperCard key={item.paper_id ?? `${item.source_key}:${item.title}`} item={item} />
            ))
          )}
        </div>

        <DialogFooter className="border-t pt-3">
          <Button variant="outline" onClick={onRefresh} disabled={isLoading}>
            {isLoading ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <RefreshCw className="h-4 w-4" />
            )}
            Refresh
          </Button>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Close
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
