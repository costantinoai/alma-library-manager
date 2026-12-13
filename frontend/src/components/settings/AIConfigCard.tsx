import { useEffect, useMemo } from 'react'
import { useForm } from 'react-hook-form'
import { zodResolver } from '@hookform/resolvers/zod'
import { z } from 'zod'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  AlertCircle,
  Brain,
  CheckCircle2,
  Cloud,
  Cpu,
  Globe,
  HeartPulse,
  Info,
  Loader2,
  Package,
  RefreshCw,
  Save,
  Trash2,
  type LucideIcon,
} from 'lucide-react'

import { api, type AIConfig, type AIStatus } from '@/api/client'
import { navigateTo } from '@/lib/hashRoute'
import { ConnectionLine } from '@/components/settings/ConnectionStatus'
import {
  AsyncButton,
  KeyValueRow,
  OptionCard,
  PackageChip,
  SettingsCard,
  SettingsSection,
  SettingsSections,
  StatTile,
} from '@/components/settings/primitives'
import { ConceptCallout } from '@/components/ui/concept-callout'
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
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import { RadioGroup } from '@/components/ui/radio-group'
import {
  StatusBadge,
  type StatusBadgeTone,
} from '@/components/ui/status-badge'
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import { useToast, errorToast } from '@/hooks/useToast'
import { invalidateQueries } from '@/lib/queryHelpers'
import { SubPanel } from '@/components/ui/sub-panel'

// ---------------------------------------------------------------------------
// Form schema — only fields the user can edit live here. Display-only state
// (capability tiers, feature readiness, dependencies) stays on the AI status
// query and is not part of the form.
// ---------------------------------------------------------------------------

const aiConfigSchema = z.object({
  provider: z.string(),
})

type AIConfigForm = z.infer<typeof aiConfigSchema>

const DEFAULT_FORM: AIConfigForm = {
  provider: 'none',
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function featureStatusTone(status: string): StatusBadgeTone {
  if (status === 'ready') return 'positive'
  if (status === 'available') return 'info'
  if (status === 'fallback') return 'warning'
  if (status === 'blocked') return 'negative'
  return 'neutral'
}

function ProviderIcon({ icon, className = 'h-4 w-4 text-slate-500' }: { icon?: string; className?: string }) {
  if (icon === 'cpu') return <Cpu className={className} />
  if (icon === 'cloud') return <Cloud className={className} />
  if (icon === 'globe') return <Globe className={className} />
  return <Brain className={className} />
}

function TierHint({ items }: { items: string[] }) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <Button variant="muted" size="inline"
          aria-label="What does this enable?"
        >
          <Info className="h-3 w-3" />
        </Button>
      </TooltipTrigger>
      <TooltipContent side="top" tone="paper" className="max-w-xs p-2.5">
        <p className="mb-1 text-xs font-semibold text-slate-700">Enables:</p>
        <ul className="list-inside list-disc space-y-0.5 text-xs text-slate-600">
          {items.map((item) => (
            <li key={item}>{item}</li>
          ))}
        </ul>
      </TooltipContent>
    </Tooltip>
  )
}

// ---------------------------------------------------------------------------
// Dependency verdict
//
// One banner for the Advanced fold, and a tone its closed header echoes, so
// the header still tells the truth while the fold is shut. The AI packages
// come from the backend's own Python only (the environment selector was
// retired, ASK-6), so the verdict is one question: can it import them all?
// ---------------------------------------------------------------------------

type EnvVerdictTone = 'success' | 'negative'

interface EnvVerdict {
  tone: EnvVerdictTone
  /** Section-trailing badge tone — echoed in the closed-section header. */
  badgeTone: StatusBadgeTone
  /** Short label for the section-trailing badge. */
  badgeLabel: string
  icon: LucideIcon
  title: string
  description: string
}

function computeEnvVerdict(missingCount: number, totalCount: number): EnvVerdict {
  if (missingCount > 0) {
    return {
      tone: 'negative',
      badgeTone: 'negative',
      badgeLabel: `${missingCount} missing`,
      icon: AlertCircle,
      title:
        missingCount === 1
          ? '1 package missing in the backend\'s Python'
          : `${missingCount} of ${totalCount} packages missing`,
      description:
        'AI features that need these are off. Install them into the environment the backend runs from, then Recheck.',
    }
  }
  return {
    tone: 'success',
    badgeTone: 'positive',
    badgeLabel: 'Ready',
    icon: CheckCircle2,
    title: 'AI dependencies are ready',
    description: "The backend's own Python imports every AI package.",
  }
}

function EnvVerdictAlert({ verdict }: { verdict: EnvVerdict }) {
  const Icon = verdict.icon
  return (
    <Alert variant={verdict.tone}>
      <Icon className="h-4 w-4" />
      <AlertTitle className="text-sm">{verdict.title}</AlertTitle>
      <AlertDescription className="text-xs">{verdict.description}</AlertDescription>
    </Alert>
  )
}

// ---------------------------------------------------------------------------
// Card
// ---------------------------------------------------------------------------

export function AIConfigCard() {
  const queryClient = useQueryClient()
  const { toast } = useToast()

  // Coverage repairs (fetch S2 vectors / resolve identity / compute embeddings)
  // moved to the Health → Maintenance tab, where they run with ETAs + caps. This
  // card now only *configures* the provider and shows read-only coverage; the
  // only embedding write left here is the model-cleanup "Delete Inactive".
  const aiStatusQuery = useQuery({
    queryKey: ['ai-status'],
    queryFn: () => api.get<AIStatus>('/ai/status'),
    staleTime: 0,
  })

  const form = useForm<AIConfigForm>({
    resolver: zodResolver(aiConfigSchema),
    defaultValues: DEFAULT_FORM,
    mode: 'onBlur',
  })
  const values = form.watch()

  // Hydrate form state from the server once the AI status arrives. We skip
  // hydrating secrets (API keys) because the backend never echoes them back,
  // and overwriting user input with "" would wipe a just-typed key.
  useEffect(() => {
    const status = aiStatusQuery.data
    if (!status) return
    const activeProvider = status.providers.find((p) => p.active)
    const tierProvider = status.capability_tiers?.tier1_embeddings?.active_provider
    form.reset({
      provider: activeProvider?.name ?? tierProvider ?? 'none',
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [aiStatusQuery.data])

  // ── Mutations ───────────────────────────────────────────────────────────

  const aiConfigMutation = useMutation({
    mutationFn: (config: AIConfig) => api.post<AIStatus>('/ai/configure', config),
    onSuccess: () => {
      void invalidateQueries(queryClient, ['ai-status'], ['connections'])
      toast({ title: 'AI settings updated' })
    },
    onError: () => errorToast('Failed to update AI settings'),
  })

  const recheckEnvironmentMutation = useMutation({
    mutationFn: () => api.post<AIStatus>('/ai/recheck-environment'),
    onSuccess: async () => {
      await invalidateQueries(queryClient, ['ai-status'], ['connections'])
      toast({ title: 'AI environment rechecked' })
    },
    onError: () => errorToast('Failed to recheck AI environment'),
  })

  const deleteInactiveEmbeddingsMutation = useMutation({
    mutationFn: () =>
      api.delete<{ status: string; active_model: string; deleted: number; message: string }>(
        '/ai/embeddings/inactive',
      ),
    onSuccess: async (data) => {
      await invalidateQueries(queryClient, ['ai-status'], ['insights'], ['insights-diagnostics'])
      toast({ title: 'Inactive vectors deleted', description: data.message })
    },
    onError: () => errorToast('Failed to delete inactive vectors'),
  })

  const missingDependencies = useMemo(() => {
    if (!aiStatusQuery.data) return []
    return Object.entries(aiStatusQuery.data.dependencies)
      .filter(([, info]) => !info.installed)
      .map(([pkg]) => pkg)
  }, [aiStatusQuery.data])

  const totalPackageCount = useMemo(
    () => Object.keys(aiStatusQuery.data?.dependencies ?? {}).length,
    [aiStatusQuery.data],
  )
  const readyPackageCount = totalPackageCount - missingDependencies.length

  const runtime = aiStatusQuery.data?.dependency_environment

  // Single derived verdict for the Advanced fold, mirrored into its trailing
  // badge so the header still tells the truth while the fold is closed.
  const envVerdict = useMemo(
    () => computeEnvVerdict(missingDependencies.length, totalPackageCount),
    [missingDependencies.length, totalPackageCount],
  )

  const onSubmit = form.handleSubmit((data) => {
    aiConfigMutation.mutate({
      provider: data.provider,
    })
  })

  if (aiStatusQuery.isLoading) {
    return (
      <SettingsCard icon={Brain} title="AI & Embeddings">
        <p className="flex items-center gap-2 text-sm text-slate-500">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading AI status...
        </p>
      </SettingsCard>
    )
  }

  if (aiStatusQuery.isError || !aiStatusQuery.data) {
    return (
      <SettingsCard icon={Brain} title="AI & Embeddings">
        <p className="flex items-center gap-2 text-sm text-critical-600">
          <AlertCircle className="h-4 w-4" /> AI endpoints not available.
        </p>
      </SettingsCard>
    )
  }

  const status = aiStatusQuery.data
  const coveragePct = status.embeddings.coverage_pct ?? 0
  // The status line names the provider that is configured AND can run.
  const activeLocal = status.providers.find((p) => p.name === 'local' && p.active)

  return (
    <TooltipProvider>
      <SettingsCard
        icon={Brain}
        title="AI & Embeddings"
        description="Semantic ranking and clustering. Status below; the provider choice is under Advanced."
        roomy
      >
        <form className="space-y-6" onSubmit={onSubmit}>
          {/* Status first: what runs, where, and how much of the corpus has a
              vector. Every choice sits in a closed fold below. */}
          <SubPanel variant="flat" padded={false} className="space-y-1.5 p-3">
            <div className="flex flex-wrap items-center gap-2 text-sm text-slate-700">
              <span className="font-medium text-alma-800">
                {activeLocal ? 'Local SPECTER2' : 'Local embeddings off'}
              </span>
              {activeLocal?.available && activeLocal.device ? (
                <StatusBadge tone={activeLocal.device === 'cuda' ? 'accent' : 'neutral'} size="sm">
                  {activeLocal.device === 'cuda' ? 'GPU (CUDA)' : 'CPU'}
                </StatusBadge>
              ) : null}
              <TierHint items={['Discovery vector channel', 'Semantic ranking']} />
              <span className="text-xs text-slate-500">
                · {coveragePct.toFixed(1)}% of {status.embeddings.total} papers have a vector
              </span>
            </div>
            <ConnectionLine id="ai" />
          </SubPanel>

          <SettingsSections>

            {/* AI feature map */}
            <SettingsSection
              title="AI Feature Map"
              trailing={
                status.features?.summary ? (
                  <span className="text-xs text-slate-500">
                    {status.features.summary.ready ?? 0}/{status.features.summary.total ?? 0} ready
                  </span>
                ) : null
              }
              defaultOpen={false}
            >
              <div className="grid gap-2 lg:grid-cols-2">
                {(status.features?.groups ?? []).map((group) => (
                  <SubPanel variant="flat" padded={false} key={group.id} className="p-3 shadow-paper-sm">
                    <p className="text-xs font-semibold uppercase tracking-wide text-slate-500">
                      {group.label}
                    </p>
                    <div className="mt-2 space-y-2">
                      {group.items.map((feature) => (
                        <div key={feature.id} className="grid grid-cols-[1fr_auto] gap-2">
                          <div className="min-w-0">
                            <p className="truncate text-sm font-medium text-slate-800">
                              {feature.label}
                            </p>
                            <p className="line-clamp-2 text-xs text-slate-500">{feature.detail}</p>
                          </div>
                          <StatusBadge tone={featureStatusTone(feature.status)} size="sm">
                            {feature.status}
                          </StatusBadge>
                        </div>
                      ))}
                    </div>
                  </SubPanel>
                ))}
              </div>
            </SettingsSection>

            {/* Embedding coverage */}
            <SettingsSection title="Embedding Coverage" defaultOpen={false}>
              <div className="space-y-3">
                <Alert variant="info" className="px-3 py-2">
                  <Package className="h-4 w-4" />
                  <AlertTitle className="text-xs">Downloaded vectors</AlertTitle>
                  <AlertDescription className="text-xs">
                  <p className="mt-1">
                    Semantic Scholar: {status.embeddings.downloaded_total ?? 0} papers (
                    {(status.embeddings.downloaded_coverage_pct ?? 0).toFixed(1)}%)
                  </p>
                  <p className="mt-1">
                    Local SPECTER2 fill: {status.embeddings.local_total ?? 0} papers (
                    {(status.embeddings.local_coverage_pct ?? 0).toFixed(1)}%)
                  </p>
                  {(status.embeddings.unknown_total ?? 0) > 0 ? (
                    <p className="mt-1">
                      Unknown provenance: {status.embeddings.unknown_total ?? 0} papers (
                      {(status.embeddings.unknown_coverage_pct ?? 0).toFixed(1)}%)
                    </p>
                  ) : null}
                  <p className="mt-1">
                    Canonical SPECTER2 coverage: {status.embeddings.canonical_total ?? 0} papers (
                    {(status.embeddings.canonical_coverage_pct ?? 0).toFixed(1)}%)
                  </p>
                  </AlertDescription>
                </Alert>

                <Alert variant="info" className="px-3 py-2">
                  <HeartPulse className="h-4 w-4" />
                  <AlertTitle className="text-xs">Fixing coverage gaps</AlertTitle>
                  <AlertDescription className="text-xs">
                    Missing S2 vectors, unresolved identity, and uncomputed embeddings are repaired
                    from{' '}
                    <Button variant="link-ink" size="inline"
                      onClick={() => navigateTo('health', { tab: 'repairs' })}
                    >
                      Health → Repairs
                    </Button>
                    , where each repair shows an ETA and a daily cap. This card only configures the
                    provider and shows read-only coverage.
                  </AlertDescription>
                </Alert>

                <div className="flex items-center gap-3">
                  <Progress
                    value={coveragePct}
                    className="h-2 flex-1"
                  />
                  <span className="font-mono text-xs text-slate-600">
                    {status.embeddings.total} papers ({coveragePct.toFixed(1)}%)
                  </span>
                </div>

                <div className="grid grid-cols-2 gap-2 sm:grid-cols-3">
                  <StatTile
                    label="Corpus up-to-date"
                    value={status.embeddings.up_to_date ?? 0}
                    tone="positive"
                  />
                  <StatTile
                    label="Corpus missing"
                    value={status.embeddings.missing ?? 0}
                    tone="warning"
                  />
                  <StatTile label="Stale" value={status.embeddings.stale ?? 0} />
                </div>
                {status.embeddings.coverage_by_status?.library ? (
                  <SubPanel variant="flat" padded={false}  className="px-2 py-1.5 text-xs text-slate-600">
                    Library: {status.embeddings.coverage_by_status.library.up_to_date}/
                    {status.embeddings.coverage_by_status.library.total} active-model vectors (
                    {status.embeddings.coverage_by_status.library.missing} missing)
                  </SubPanel>
                ) : null}
                {(status.embeddings.models ?? []).length > 0 ? (
                  <div className="space-y-1">
                    {(status.embeddings.models ?? []).map((row) => (
                      <div
                        key={row.model}
                        className="grid grid-cols-[1fr_auto_auto_auto] items-center gap-2 rounded-control border border-divider px-2 py-1.5 text-xs"
                      >
                        <span className="truncate font-mono text-slate-700">{row.model}</span>
                        <span className="text-slate-600">{row.vectors} vectors</span>
                        <span className="text-slate-500">{row.stale ?? 0} stale</span>
                        <span
                          className={row.active ? 'font-semibold text-alma-700' : 'text-slate-500'}
                        >
                          {row.active ? 'active' : `${row.coverage_pct.toFixed(1)}%`}
                        </span>
                      </div>
                    ))}
                  </div>
                ) : null}

                <div className="flex flex-wrap items-center gap-3">
                  <AlertDialog>
                    <AlertDialogTrigger asChild>
                      <Button
                        variant="outline"
                        size="sm"
                        disabled={deleteInactiveEmbeddingsMutation.isPending}
                      >
                        {deleteInactiveEmbeddingsMutation.isPending ? (
                          <Loader2 className="h-4 w-4 animate-spin" />
                        ) : (
                          <Trash2 className="h-4 w-4" />
                        )}
                        Delete Inactive
                      </Button>
                    </AlertDialogTrigger>
                    <AlertDialogContent>
                      <AlertDialogHeader>
                        <AlertDialogTitle>Delete vectors for inactive models?</AlertDialogTitle>
                        <AlertDialogDescription>
                          Removes stored embeddings for every model except the currently active
                          provider. You can recompute them later from Health → Repairs.
                        </AlertDialogDescription>
                      </AlertDialogHeader>
                      <AlertDialogFooter>
                        <AlertDialogCancel>Cancel</AlertDialogCancel>
                        <AlertDialogAction
                          onClick={() => deleteInactiveEmbeddingsMutation.mutate()}
                          variant="destructive"
                        >
                          Delete inactive
                        </AlertDialogAction>
                      </AlertDialogFooter>
                    </AlertDialogContent>
                  </AlertDialog>
                </div>
              </div>
            </SettingsSection>

            {/* Dependencies: read-only. What the backend's own Python can import,
                a verdict, and Recheck after an install. The trailing badge
                mirrors the verdict so the closed header still tells the truth. */}
            <SettingsSection
              title="Advanced"
              description="The embedding provider, and what the backend's Python can import."
              defaultOpen={false}
              trailing={
                <StatusBadge tone={envVerdict.badgeTone} size="sm">
                  {envVerdict.badgeLabel}
                </StatusBadge>
              }
            >
              <div className="space-y-4">
                <div className="space-y-2">
                  <h5 className="text-2xs font-bold uppercase tracking-[0.14em] text-slate-500">
                    Embedding provider
                  </h5>
                <RadioGroup
                  value={values.provider}
                  onValueChange={(value) => form.setValue('provider', value, { shouldDirty: true })}
                  className="grid gap-2"
                >
                  <OptionCard
                    value="none"
                    selected={values.provider === 'none'}
                    title="Disabled"
                    description="No live embedding compute. Downloaded vectors and lexical ranking still work."
                  />
                  {status.providers.map((p) => {
                    const dimension = `${p.dimension}d`
                    return (
                      <OptionCard
                        key={p.name}
                        value={p.name}
                        selected={values.provider === p.name}
                        disabled={!p.available}
                        icon={<ProviderIcon icon={p.icon} />}
                        title={p.display_name ?? p.name}
                        meta={
                          <>
                            <span className="text-xs text-slate-400">{dimension}</span>
                            <StatusBadge tone={p.available ? 'positive' : 'negative'} size="sm">
                              {p.available ? 'Available' : 'Not available'}
                            </StatusBadge>
                            {p.name === 'local' && p.available && p.device && (
                              <StatusBadge
                                tone={p.device === 'cuda' ? 'accent' : 'neutral'}
                                size="sm"
                                title={
                                  p.device === 'cuda'
                                    ? 'Local SPECTER2 runs on the GPU (ONNX Runtime, CUDA).'
                                    : 'Local SPECTER2 runs on the CPU. For the GPU: the -gpu image with --gpus all.'
                                }
                              >
                                {p.device === 'cuda' ? 'GPU (CUDA)' : 'CPU'}
                              </StatusBadge>
                            )}
                            {p.name === 'local' && p.available && p.encoder && (
                              <StatusBadge
                                tone="neutral"
                                size="sm"
                                title="SPECTER2 on ONNX Runtime at full precision: the same vectors as Semantic Scholar's."
                              >
                                Full precision
                              </StatusBadge>
                            )}
                          </>
                        }
                        description={p.description ?? undefined}
                      >
                        {p.model_display_name && (
                          <span className="mt-1 block text-xs text-slate-400">
                            Model: {p.model_display_name}
                            {p.name === 'local' && p.available && !p.device && ' · device shown once the first vector is computed'}
                          </span>
                        )}
                        {!p.available && p.reason && (
                          <span className="mt-1 block text-xs text-slate-500">{p.reason}</span>
                        )}
                      </OptionCard>
                    )
                  })}
                </RadioGroup>
                </div>

                <ConceptCallout
                  eyebrow="How does this work?"
                  summary="Local SPECTER2 runs on ONNX Runtime, from the Python environment the backend itself runs in."
                >
                  <p>
                    ALMa computes SPECTER2 embeddings with{' '}
                    <code className="font-mono text-caption">onnxruntime</code> and{' '}
                    <code className="font-mono text-caption">tokenizers</code> (ONNX Runtime, no
                    PyTorch), and clusters with{' '}
                    <code className="font-mono text-caption">scikit-learn</code> and{' '}
                    <code className="font-mono text-caption">umap-learn</code>.
                  </p>
                  <p>
                    All of them are imported from the one environment the backend runs in: the
                    repository <code className="font-mono text-caption">.venv</code> on a source
                    install, or the image&apos;s own environment in Docker. To add a missing package,
                    install it there and press Recheck.
                  </p>
                </ConceptCallout>

                <EnvVerdictAlert verdict={envVerdict} />

                {runtime && (
                  <div className="space-y-1 text-xs">
                    <KeyValueRow
                      label="Backend Python"
                      value={
                        <span className="break-all font-mono text-caption">
                          {runtime.python_executable} ({runtime.python_version})
                        </span>
                      }
                    />
                  </div>
                )}

                <div className="space-y-1.5">
                  <div className="flex items-baseline justify-between gap-2">
                    <h5 className="text-2xs font-bold uppercase tracking-[0.14em] text-slate-500">
                      Packages
                    </h5>
                    <div className="flex items-center gap-2">
                      <span className="text-xs text-slate-500">
                        {readyPackageCount}/{totalPackageCount} ready
                      </span>
                      <AsyncButton
                        type="button"
                        variant="outline"
                        size="sm"
                        icon={<RefreshCw className="h-4 w-4" />}
                        pending={recheckEnvironmentMutation.isPending}
                        onClick={() => recheckEnvironmentMutation.mutate()}
                      >
                        Recheck
                      </AsyncButton>
                    </div>
                  </div>
                  <div className="flex flex-wrap gap-2">
                    {Object.entries(status.dependencies).map(([pkg, info]) => (
                      <PackageChip
                        key={pkg}
                        tone={info.installed ? 'positive' : 'neutral'}
                        icon={<Package className="h-3 w-3" />}
                        label={pkg}
                        suffix={info.version ? `v${info.version}` : null}
                      />
                    ))}
                  </div>
                  {status.dependency_setup_suggestions &&
                    status.dependency_setup_suggestions.length > 0 && (
                      <ol className="mt-2 list-inside list-decimal space-y-1 border-control-edge text-xs text-alma-900">
                        {status.dependency_setup_suggestions.map((step, idx) => (
                          <li key={`${idx}-${step}`} className="font-mono text-caption">
                            {step}
                          </li>
                        ))}
                      </ol>
                    )}
                </div>
              </div>
            </SettingsSection>
          </SettingsSections>

          {/* Save */}
          <div className="flex justify-end">
            <AsyncButton
              type="submit"
              icon={<Save className="h-4 w-4" />}
              pending={aiConfigMutation.isPending}
            >
              Save AI Settings
            </AsyncButton>
          </div>
        </form>
      </SettingsCard>
    </TooltipProvider>
  )
}
