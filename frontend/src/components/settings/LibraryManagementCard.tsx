import { useCallback, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Archive, Database, Eye, HardDrive, Layers, Loader2, RotateCcw, ShieldAlert, Trash2, UploadCloud } from 'lucide-react'

import {
  api,
  getApiErrorMessage,
  type ActivityOperationResponse,
  resetEmbeddings,
  resetFeedbackLearning,
  runMaintenanceOperation,
  type BackupInfo,
  type LibraryInfo,
} from '@/api/client'
import { Checkbox } from '@/components/ui/checkbox'
import { Label } from '@/components/ui/label'
import { ImportDialog } from '@/components/ImportDialog'
import { AsyncButton, SettingsCard, StatTile, SettingsActionRow, SettingsSection } from '@/components/settings/primitives'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from '@/components/ui/alert-dialog'
import { Button } from '@/components/ui/button'
import { useToast, errorToast } from '@/hooks/useToast'
import { formatBytes } from '@/lib/format'
import { invalidateQueries } from '@/lib/queryHelpers'
import { describeJobLaunch } from '@/lib/activity'
import { describeMaintenanceLaunch } from '@/lib/maintenance'
import { parseAlmaTimestamp } from '@/lib/utils'
import { DisclosurePanel } from '@/components/ui/disclosure-panel'
import { Alert } from '@/components/ui/alert'

export function LibraryManagementCard() {
  const queryClient = useQueryClient()
  const { toast } = useToast()

  const libraryInfoQuery = useQuery({
    queryKey: ['library-info'],
    queryFn: () => api.get<LibraryInfo>('/library-mgmt/info'),
    retry: 1,
  })
  const libraryDatabase = libraryInfoQuery.data?.database

  const backupMutation = useMutation({
    // The backup runs as an Activity job; the list reloads when it completes.
    mutationFn: () => api.post<ActivityOperationResponse>('/library-mgmt/backup'),
    onSuccess: (data) => {
      void invalidateQueries(queryClient, ['activity-operations'])
      toast(describeJobLaunch(data, 'Database backup'))
    },
    onError: (err) => errorToast('Backup failed', getApiErrorMessage(err)),
  })

  const deleteBackupMutation = useMutation({
    mutationFn: (name: string) => api.delete(`/library-mgmt/backup/${encodeURIComponent(name)}`),
    onSuccess: () => {
      void invalidateQueries(queryClient, ['library-info'])
      toast({ title: 'Backup Deleted', description: 'Backup deleted successfully.' })
    },
  })

  // The reset confirm dialog is controlled (rather than uncontrolled
  // via ConfirmAction) so it can host the optional feedback-learning
  // reset in the same destructive flow.
  const [resetDialogOpen, setResetDialogOpen] = useState(false)
  const [alsoResetSignal, setAlsoResetSignal] = useState(false)

  const resetMutation = useMutation({
    mutationFn: async ({ alsoSignal }: { alsoSignal: boolean }) => {
      const dbResult = await api.delete<{ job_id: string }>('/library-mgmt/reset')
      // Feedback reset is synchronous and small (≤low thousands of rows
      // across the feedback tables) — runs in parallel with the queued
      // Activity job and returns its own counts. Both writes are
      // intentionally destructive so doing them in either order is
      // safe; the Activity job will not race the feedback wipe because
      // the two operate on disjoint tables.
      const signalResult = alsoSignal ? await resetFeedbackLearning() : null
      return { dbResult, signalResult }
    },
    onSuccess: ({ dbResult, signalResult }) => {
      toast({
        title: 'Reset queued',
        description: signalResult
          ? `DB reset job ${dbResult.job_id} queued · cleared ${signalResult.total_rows_cleared.toLocaleString()} feedback-learning rows.`
          : `Job ${dbResult.job_id} is running in Activity.`,
      })
      void invalidateQueries(
        queryClient,
        ['activity-operations'],
        ['library-info'],
        ['author-suggestions'],
      )
      setResetDialogOpen(false)
      setAlsoResetSignal(false)
    },
    onError: () => errorToast('Error', 'Failed to queue library reset.'),
  })

  // Standalone feedback reset — independent of the DB reset above.
  // Users sometimes want to restart the learned ranking state without
  // touching their corpus.
  const resetFeedbackLearningMutation = useMutation({
    mutationFn: () => resetFeedbackLearning(),
    onSuccess: (data) => {
      toast({
        title: 'Feedback learning reset',
        description:
          data.total_rows_cleared === 0
            ? 'No feedback-learning rows to clear.'
            : `Cleared ${data.total_rows_cleared.toLocaleString()} rows across ${
                Object.keys(data.cleared).length
              } tables.`,
      })
      void invalidateQueries(
        queryClient,
        ['author-suggestions'],
        ['lens-signals'],
        ['recommendations'],
        ['discovery-recommendations'],
      )
    },
    onError: () => errorToast('Error', 'Failed to reset learned feedback.'),
  })

  const resetEmbeddingsMutation = useMutation({
    mutationFn: () => resetEmbeddings(),
    onSuccess: (data) => {
      toast({
        title: 'Embeddings deleted',
        description:
          data.total_rows_cleared === 0
            ? 'No saved embeddings were present.'
            : `Deleted ${data.total_rows_cleared.toLocaleString()} rows across ${
                Object.keys(data.cleared).length
              } embedding tables.`,
      })
      void invalidateQueries(
        queryClient,
        ['ai-status'],
        ['insights'],
        ['insights-diagnostics'],
        ['activity-operations'],
      )
    },
    onError: () => errorToast('Error', 'Failed to delete saved embeddings.'),
  })

  const deduplicateMutation = useMutation({
    mutationFn: () => api.post<{ job_id: string }>('/library-mgmt/deduplicate'),
    onSuccess: (data) => {
      toast({
        title: 'Deduplication started',
        description: `Job ${data.job_id} is now visible in Activity.`,
      })
      void invalidateQueries(queryClient, ['activity-operations'])
    },
    onError: () => errorToast('Error', 'Failed to start deduplication.'),
  })

  // Reconcile paper groups: published rows win over preprints, components point
  // at their root paper, and subordinate rows lose independent app sidecars.
  // Runs the SAME maintenance task as Health's "Reconcile paper groups" card —
  // one operation, one route, one short write transaction per group. A private route
  // used to run the whole pass in a single write transaction, stalling every
  // other write in the app until it finished.
  const reconcileGroupsMutation = useMutation({
    mutationFn: () => runMaintenanceOperation('paper_group_reconcile', { dry_run: false }),
    onSuccess: (result) => {
      toast(describeMaintenanceLaunch(result, 'Paper-group reconcile'))
      void invalidateQueries(queryClient, ['activity-operations'])
    },
    onError: (err) => errorToast('Failed to start paper-group reconcile', getApiErrorMessage(err)),
  })

  // Preview first (task 45.8): the same operation with `dry_run`, which reads
  // the selectors a pass would act on and writes nothing. Same button pair as
  // Health's repair card, so "preview then run" means one thing in the app.
  const previewGroupsMutation = useMutation({
    mutationFn: () => runMaintenanceOperation('paper_group_reconcile', { dry_run: true }),
    onSuccess: (result) => {
      toast(describeMaintenanceLaunch(result, 'Paper-group preview'))
      void invalidateQueries(queryClient, ['activity-operations'])
    },
    onError: (err) => errorToast('Failed to start paper-group preview', getApiErrorMessage(err)),
  })

  const [importDialogOpen, setImportDialogOpen] = useState(false)

  const handleImportComplete = useCallback(() => {
    void invalidateQueries(
      queryClient,
      ['library-info'],
      ['papers'],
      ['library-collections'],
      ['library-tags'],
    )
    toast({ title: 'Import complete', description: 'Library data has been updated.' })
  }, [queryClient, toast])

  return (
    <>
      <SettingsCard
        icon={HardDrive}
        title="Library Management"
        description="Back up or fully reset your library data."
        roomy
      >
        {libraryInfoQuery.isLoading && (
          <div className="flex items-center gap-2 text-sm text-slate-500">
            <Loader2 className="h-4 w-4 animate-spin" /> Loading library info...
          </div>
        )}
        {libraryInfoQuery.isError && (
          <p className="text-sm text-critical-600">Failed to load library info.</p>
        )}
        {libraryInfoQuery.data && libraryDatabase && (
          <>
            {/* Database info */}
            <div className="space-y-3">
              <div className="space-y-0.5">
                <h4 className="text-xs font-semibold text-slate-700">Unified Database</h4>
                <p className="truncate font-mono text-caption text-slate-500" title={libraryDatabase.path}>
                  {libraryDatabase.path}
                </p>
              </div>
              <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                <StatTile label="Size" value={formatBytes(libraryDatabase.size_bytes)} />
                {libraryDatabase.publications_count != null && (
                  <StatTile label="Publications" value={libraryDatabase.publications_count} />
                )}
                {libraryDatabase.authors_count != null && (
                  <StatTile label="Authors" value={libraryDatabase.authors_count} />
                )}
                {libraryDatabase.topics_count != null && (
                  <StatTile label="Topics" value={libraryDatabase.topics_count} />
                )}
              </div>
            </div>

            <SettingsSection title="Papers">
              <SettingsActionRow
                title="Import papers"
                description="Add papers to your Library from BibTeX or Zotero."
                action={
              <AsyncButton
                variant="outline"
                size="sm"
                icon={<UploadCloud className="h-4 w-4" />}
                onClick={() => setImportDialogOpen(true)}
              >
                Import Papers (BibTeX/Zotero)
              </AsyncButton>
                }
              />
              <SettingsActionRow
                title="Find duplicates"
                description="Merges duplicate authors and papers and refreshes stable ids, as a job in Activity."
                action={
              <AsyncButton
                variant="outline"
                size="sm"
                icon={<Database className="h-4 w-4" />}
                pending={deduplicateMutation.isPending}
                onClick={() => deduplicateMutation.mutate()}
              >
                Deduplicate Database
              </AsyncButton>
                }
              />
            </SettingsSection>

            <SettingsSection
              title="Paper groups"
              description="Repair keeps published versions together and removes child state. Ambiguous matches stay separate. Both actions report in Activity."
            >
              <SettingsActionRow
                title="Preview"
                description="Reports what a repair would change, touching nothing."
                action={
              <AsyncButton
                variant="outline"
                size="sm"
                icon={<Eye className="h-4 w-4" />}
                pending={previewGroupsMutation.isPending}
                onClick={() => previewGroupsMutation.mutate()}
              >
                Preview Paper Groups
              </AsyncButton>
                }
              />
              <SettingsActionRow
                title="Reconcile"
                description="Runs the repair."
                action={
              <AsyncButton
                variant="outline"
                size="sm"
                icon={<Layers className="h-4 w-4" />}
                pending={reconcileGroupsMutation.isPending}
                onClick={() => reconcileGroupsMutation.mutate()}
              >
                Reconcile Paper Groups
              </AsyncButton>
                }
              />
            </SettingsSection>

            <SettingsSection
              title="Backups"
              description="To restore one, stop ALMa first: a running ALMa cannot replace its own database. The Backups guide in the docs has the steps."
            >
              <SettingsActionRow
                title="New backup"
                description="Saves a copy of the database to the list below."
                action={
              <AsyncButton
                variant="outline"
                size="sm"
                icon={<Archive className="h-4 w-4" />}
                pending={backupMutation.isPending}
                onClick={() => backupMutation.mutate()}
              >
                Create Backup
              </AsyncButton>
                }
              />
              <div className="border-t border-divider pt-3">
              {libraryInfoQuery.data.backups.length === 0 ? (
                <p className="text-sm text-slate-500">No backups yet.</p>
              ) : (
                <div className="space-y-2">
                  {libraryInfoQuery.data.backups.map((backup: BackupInfo) => (
                    <div
                      key={backup.name}
                      className="flex items-center justify-between "
                    >
                      <div className="space-y-0.5">
                        <p className="text-sm font-medium text-slate-700">{backup.name}</p>
                        <p className="text-xs text-slate-500">
                          {parseAlmaTimestamp(backup.created_at).toLocaleString()} ·{' '}
                          {formatBytes(backup.size_bytes)}
                        </p>
                      </div>
                      <div className="ml-auto flex items-center gap-1">
                        <ConfirmAction
                          trigger={
                            <Button
                              variant="destructive"
                              size="icon-sm"
                              title="Delete backup"
                              disabled={deleteBackupMutation.isPending}
                            >
                              {deleteBackupMutation.isPending ? (
                                <Loader2 className="h-3 w-3 animate-spin" />
                              ) : (
                                <Trash2 className="h-3 w-3" />
                              )}
                            </Button>
                          }
                          title={`Delete backup "${backup.name}"?`}
                          description="This cannot be undone."
                          confirmLabel="Delete backup"
                          destructive
                          onConfirm={() => deleteBackupMutation.mutate(backup.name)}
                        />
                      </div>
                    </div>
                  ))}
                </div>
              )}
              </div>
            </SettingsSection>

            {/* Danger zone — collapsed by default so the destructive
                actions don't dominate the card. Two side-by-side rows
                of (description, button) keep the buttons aligned to
                the right edge instead of stacking under the prose. */}
            <DisclosurePanel
              tone="danger"
              title="Danger Zone"
              icon={ShieldAlert}
              contentClassName="space-y-1"
            >
                <p className="pb-2 text-xs leading-relaxed text-slate-700">
                  Destructive actions here are queued in Activity so you can track the job, but they
                  rewrite the database in place. Take a fresh backup first if you're not sure.
                </p>
                <SettingsActionRow
                  tone="danger"
                  title="Reset all feedback learning"
                  description="Wipes feedback events, author dismissals, author centroids, suggestion cache, and recommendation actions. Library, followed authors, lenses, and corpus stay."
                  action={
                  <><ConfirmAction
                    trigger={
                      <Button variant="destructive" size="sm" disabled={resetFeedbackLearningMutation.isPending}>
                        {resetFeedbackLearningMutation.isPending ? (
                          <Loader2 className="h-4 w-4 animate-spin" />
                        ) : (
                          <RotateCcw className="h-4 w-4" />
                        )}
                        Reset feedback learning
                      </Button>
                    }
                    title="Reset all learned feedback?"
                    description="Wipes feedback events, author dismissals, author centroids, suggestion cache, and recommendation actions. Library, followed authors, lenses, and the corpus are preserved. The ranker starts from zero. This cannot be undone."
                    confirmLabel="Reset feedback"
                    destructive
                    onConfirm={() => resetFeedbackLearningMutation.mutate()}
                  /></>
                  }
                />
                <SettingsActionRow
                  tone="danger"
                  title="Delete saved embeddings"
                  description="Wipes cached paper vectors, author centroids, and per-paper vector fetch markers only. Papers, Library state, feedback, tags, collections, monitors, and sources stay."
                  action={
                  <><ConfirmAction
                    trigger={
                      <Button variant="destructive" size="sm" disabled={resetEmbeddingsMutation.isPending}>
                        {resetEmbeddingsMutation.isPending ? (
                          <Loader2 className="h-4 w-4 animate-spin" />
                        ) : (
                          <Trash2 className="h-4 w-4" />
                        )}
                        Delete embeddings
                      </Button>
                    }
                    title="Delete every saved embedding?"
                    description="Wipes cached paper vectors, author centroids, and per-paper vector fetch markers only. Papers, Library state, feedback, tags, collections, monitors, and sources are preserved. Re-run S2 vector fetch or AI compute to repopulate them."
                    confirmLabel="Delete embeddings"
                    destructive
                    onConfirm={() => resetEmbeddingsMutation.mutate()}
                  /></>
                  }
                />
                <SettingsActionRow
                  tone="danger"
                  title="Reset publications database"
                  description="Deletes every paper, author, and feed item. Saved collections, tags, and topics are kept. Backups are not touched. Optional: also reset learned feedback in the same step."
                  action={
                  <><AlertDialog open={resetDialogOpen} onOpenChange={setResetDialogOpen}>
                <AlertDialogTrigger asChild>
                  <Button variant="destructive" size="sm" disabled={resetMutation.isPending}>
                    {resetMutation.isPending ? (
                      <Loader2 className="h-4 w-4 animate-spin" />
                    ) : (
                      <Trash2 className="h-4 w-4" />
                    )}
                    Reset Publications Database
                  </Button>
                </AlertDialogTrigger>
                <AlertDialogContent>
                  <AlertDialogHeader>
                    <AlertDialogTitle>Reset publications database?</AlertDialogTitle>
                    <AlertDialogDescription>
                      Deletes every paper, author, and feed item. Saved
                      collections, tags, and topics are kept. Backups
                      are not touched.
                    </AlertDialogDescription>
                  </AlertDialogHeader>
                  <Alert variant="negative" layout="row" className="items-start">
                    <Checkbox
                      id="reset-also-feedback"
                      checked={alsoResetSignal}
                      onCheckedChange={(v) => setAlsoResetSignal(v === true)}
                      className="mt-0.5"
                    />
                    <div className="space-y-0.5">
                      <Label
                        htmlFor="reset-also-feedback"
                        className="text-sm font-medium text-critical-700"
                      >
                        Also reset learned feedback
                      </Label>
                      <p className="text-caption leading-snug text-critical-700/80">
                        Wipes feedback events, author
                        dismissals, author centroids, suggestion cache,
                        and recommendation actions. The ranker starts
                        from zero. Followed authors and lenses are
                        preserved.
                      </p>
                    </div>
                  </Alert>
                  <AlertDialogFooter>
                    <AlertDialogCancel>Cancel</AlertDialogCancel>
                    <AlertDialogAction
                      onClick={() => resetMutation.mutate({ alsoSignal: alsoResetSignal })}
                      variant="destructive"
                    >
                      {alsoResetSignal ? 'Reset DB + feedback' : 'Yes, reset DB only'}
                    </AlertDialogAction>
                  </AlertDialogFooter>
                </AlertDialogContent>
              </AlertDialog></>
                  }
                />
              
            </DisclosurePanel>
          </>
        )}
      </SettingsCard>
      <ImportDialog
        open={importDialogOpen}
        onOpenChange={setImportDialogOpen}
        onImportComplete={handleImportComplete}
      />
    </>
  )
}

/**
 * Local helper that wraps shadcn `AlertDialog` with the minimum API surface
 * we need: a trigger, a title/description, a destructive-or-default confirm
 * button, and a callback. Keeps the settings card from juggling open-state
 * for every destructive action in its body.
 */
function ConfirmAction({
  trigger,
  title,
  description,
  confirmLabel,
  destructive = false,
  onConfirm,
}: {
  trigger: React.ReactNode
  title: React.ReactNode
  description?: React.ReactNode
  confirmLabel: string
  destructive?: boolean
  onConfirm: () => void
}) {
  return (
    <AlertDialog>
      <AlertDialogTrigger asChild>{trigger}</AlertDialogTrigger>
      <AlertDialogContent>
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          {description ? (
            <AlertDialogDescription>{description}</AlertDialogDescription>
          ) : null}
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction
            onClick={onConfirm}
            variant={destructive ? 'destructive' : 'default'}
          >
            {confirmLabel}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  )
}
