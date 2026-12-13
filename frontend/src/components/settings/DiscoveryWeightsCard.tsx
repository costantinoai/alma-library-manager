import { useCallback, useEffect } from 'react'
import { useForm } from 'react-hook-form'
import { zodResolver } from '@hookform/resolvers/zod'
import { z } from 'zod'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertCircle, RotateCcw, Save, Sparkles } from 'lucide-react'

import {
  api,
  type DiscoverySettings,
  type DiscoverySettingsUpdate,
  type DiscoveryWeights,
} from '@/api/client'
import {
  AsyncButton,
  SettingsCard,
  SettingsNumberField,
  SettingsSection,
  SettingsSections,
  OptionCard,
  ToggleRow,
} from '@/components/settings/primitives'
import { RANKER_OUTCOME_KEY, RankerOutcomeLine } from '@/components/settings/RankerOutcomeLine'
import { Checkbox } from '@/components/ui/checkbox'
import { Form } from '@/components/ui/form'
import { Input } from '@/components/ui/input'
import { RadioGroup } from '@/components/ui/radio-group'
import { Slider } from '@/components/ui/slider'
import { StatusBadge } from '@/components/ui/status-badge'
import { useToast, errorToast } from '@/hooks/useToast'

// ---------------------------------------------------------------------------
// Label tables — one slider per ranking family, named for the family it drives.
//
// Each slider sets a weight in the ONE ranker (`ranker.FAMILY_SPECS`), whose
// families are what the paper card's score breakdown shows. The names match
// the panel's rows on purpose: a control should be findable from the thing it
// changed. `text_similarity` is the one slider that drives two families —
// stated in its description rather than left for the user to infer.
// ---------------------------------------------------------------------------

const WEIGHT_LABELS: {
  key: keyof DiscoveryWeights
  label: string
  description: string
  /** The ranking families this slider drives (`ranker.FAMILY_SPECS.weight_setting`). */
  families: string[]
}[] = [
  { key: 'text_similarity', label: 'Semantic + Lexical', families: ['semantic', 'lexical'], description: 'Drives two families: embedding similarity to what you keep (87%) and terminology overlap (13%).' },
  { key: 'topic_score', label: 'Topic', families: ['topic'], description: 'Overlap with the topics your rated papers cluster on.' },
  { key: 'source_relevance', label: 'Retrieval', families: ['retrieval'], description: 'How strongly the search channels surfaced it, and how many agreed.' },
  { key: 'author_affinity', label: 'Author', families: ['author'], description: 'Authors you follow or repeatedly save.' },
  { key: 'recency_boost', label: 'Recency', families: ['recency'], description: 'How recently it was published.' },
  { key: 'citation_quality', label: 'Citation', families: ['citation'], description: 'Citation weight, and citation-graph proximity to your library.' },
  { key: 'feedback_adj', label: 'Feedback', families: ['feedback'], description: 'Your explicit verdicts on similar papers.' },
  { key: 'preference_affinity', label: 'Preference', families: ['preference'], description: 'Your verdicts, carried to the topics and authors of the papers you judged.' },
  { key: 'journal_affinity', label: 'Venue', families: ['venue'], description: 'Journals and conferences you read.' },
]

const SOURCE_LABELS: Array<{ key: keyof DiscoverySettings['sources']; label: string; description: string }> = [
  { key: 'openalex', label: 'OpenAlex', description: 'Primary scholarly metadata and graph source.' },
  { key: 'semantic_scholar', label: 'Semantic Scholar', description: 'Alternative discovery index and metadata enrichment.' },
  { key: 'crossref', label: 'Crossref', description: 'Broad DOI-oriented metadata fallback.' },
  { key: 'arxiv', label: 'arXiv', description: 'Preprint lane for arXiv.' },
  { key: 'biorxiv', label: 'bioRxiv', description: 'Preprint lane for bioRxiv and medRxiv-style freshness.' },
  { key: 'europe_pmc', label: 'Europe PMC', description: 'Biomedical articles, preprints, and full abstracts.' },
]

const RECOMMENDATION_MODES: Array<{ value: string; label: string; description: string }> = [
  { value: 'explore', label: 'Explore', description: 'About 40% of the deck are edge papers: moderately close to a branch and tied to its seeds by citations. Widest branch spread.' },
  { value: 'balanced', label: 'Balanced', description: 'About 18% edge papers, the rest core papers closest to each branch. Medium branch spread.' },
  { value: 'exploit', label: 'Exploit', description: 'Core papers closest to each branch, with about 4% edge papers. Narrowest branch spread.' },
]

// Zod schema — tight enough to validate numeric bounds, loose enough to
// mirror the backend contract (extra keys are passed through). Used as the
// resolver so the global save button is guarded by the same rules as the
// per-field number inputs.
const weightShape = z.number().min(0).max(1)
const sourcePolicy = z.object({ enabled: z.boolean() })
const discoverySchema = z.object({
  weights: z.object({
    source_relevance: weightShape,
    topic_score: weightShape,
    text_similarity: weightShape,
    author_affinity: weightShape,
    journal_affinity: weightShape,
    recency_boost: weightShape,
    citation_quality: weightShape,
    feedback_adj: weightShape,
    preference_affinity: weightShape,
  }),
  limits: z.object({
    min_score: z.number().min(0).max(100),
  }),
  schedule: z.object({
    refresh_enabled: z.boolean(),
    refresh_interval_hours: z.number().int().min(0).max(168),
  }),
  sources: z.object({
    openalex: sourcePolicy,
    semantic_scholar: sourcePolicy,
    crossref: sourcePolicy,
    arxiv: sourcePolicy,
    biorxiv: sourcePolicy,
    europe_pmc: sourcePolicy,
  }),
  monitor_defaults: z.object({
    author_per_refresh: z.number().int().min(1).max(100),
    search_limit: z.number().int().min(1).max(50),
    recency_years: z.number().int().min(0).max(10),
    include_preprints: z.boolean(),
  }),
  embedding_model: z.string(),
  recommendation_mode: z.string(),
})

type DiscoveryForm = z.infer<typeof discoverySchema>

// ---------------------------------------------------------------------------
// Card
// ---------------------------------------------------------------------------

export function DiscoveryWeightsCard() {
  const discoveryQuery = useQuery({
    queryKey: ['discovery-settings'],
    queryFn: () => api.get<DiscoverySettings>('/discovery/settings'),
    retry: 1,
  })

  if (discoveryQuery.isLoading) {
    return (
      <SettingsCard icon={Sparkles} title="Discovery Settings">
        <p className="text-sm text-slate-500">Loading discovery settings...</p>
      </SettingsCard>
    )
  }

  if (discoveryQuery.isError || !discoveryQuery.data) {
    return (
      <SettingsCard icon={Sparkles} title="Discovery Settings">
        <p className="flex items-center gap-2 text-sm text-critical-600">
          <AlertCircle className="h-4 w-4" /> Failed to load discovery settings.
        </p>
      </SettingsCard>
    )
  }

  return <DiscoverySettingsForm saved={discoveryQuery.data} />
}

/** The form over the settings the API answered. The backend's
 * DISCOVERY_SETTINGS_DEFAULTS is the only default table: this card keeps no
 * copy, so it renders only once GET /discovery/settings has answered. */
function DiscoverySettingsForm({ saved }: { saved: DiscoverySettings }) {
  const queryClient = useQueryClient()
  const { toast } = useToast()

  const form = useForm<DiscoveryForm>({
    resolver: zodResolver(discoverySchema),
    defaultValues: saved,
  })

  useEffect(() => {
    form.reset(saved)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [saved])

  const values = form.watch()
  // Not memoised on purpose: react-hook-form mutates `values.weights` in place,
  // so its reference never changes and a memo keyed on it kept the PRE-edit
  // total. Every slider's live "share" was then wrong until the next save
  // (0.9 over the old 1.1 read 82% instead of 47%). Nine numbers: just add.
  const weightSum = Object.values(values.weights).reduce((s, v) => s + (v ?? 0), 0)

  const discSaveMutation = useMutation({
    mutationFn: (data: DiscoveryForm) => api.put<DiscoverySettingsUpdate>('/discovery/settings', data),
    onSuccess: (data) => {
      queryClient.setQueryData(['discovery-settings'], data)
      // The backend re-measures after a weights change; show that, not the old number.
      void queryClient.invalidateQueries({ queryKey: RANKER_OUTCOME_KEY })
      form.reset(data)
      if (data.reschedule_error) {
        errorToast('Saved, but the schedule did not change', data.reschedule_error)
        return
      }
      toast({ title: 'Saved', description: 'Discovery settings saved.' })
    },
    onError: () => errorToast('Error', 'Failed to save discovery settings.'),
  })

  const discResetMutation = useMutation({
    mutationFn: () => api.post<DiscoverySettings>('/discovery/settings/reset'),
    onSuccess: (data) => {
      queryClient.setQueryData(['discovery-settings'], data)
      // The backend re-measures after a weights change; show that, not the old number.
      void queryClient.invalidateQueries({ queryKey: RANKER_OUTCOME_KEY })
      form.reset(data)
      toast({ title: 'Reset', description: 'Discovery settings restored to defaults.' })
    },
    onError: () => errorToast('Error', 'Failed to reset discovery settings.'),
  })

  const setValue = form.setValue
  const setWeight = useCallback(
    (key: keyof DiscoveryWeights, val: number) => {
      setValue(`weights.${key}` as const, Math.round(val * 100) / 100, { shouldDirty: true })
    },
    [setValue],
  )

  // The sliders are RELATIVE: the ranker rescales them to sum to 1 before any
  // score is computed; the recommendation mode does not change them. This
  // badge used to warn whenever the raw numbers did not add to 1 — a rule the
  // backend never had. It now shows the one number a reader needs to interpret
  // any score: what an all-average paper scores under the saved weights.
  const savedReference = saved.reference_score
  const effective = saved.effective_weights ?? {}
  const headerStat = (
    <StatusBadge tone="neutral" size="sm" title="A paper that is average on every signal scores this under the saved weights. Read every score against it.">
      {savedReference != null ? `Typical paper scores ${Math.round(savedReference)}` : `Sum ${weightSum.toFixed(2)}`}
    </StatusBadge>
  )

  return (
    <SettingsCard
      icon={Sparkles}
      title="Discovery Settings"
      description="The defaults work out of the box. Everything here is an advanced override of how Discovery ranks and searches, and of how much each Feed refresh fetches."
      roomy
    >
      <Form {...form}>
        <form
          className="space-y-6"
          onSubmit={form.handleSubmit((data) => discSaveMutation.mutate(data))}
        >
          <SettingsSections>
            {/* Source control: few users should switch a source off. */}
            <SettingsSection title="Sources (Advanced)" defaultOpen={false}>
              <div className="grid gap-3">
                {SOURCE_LABELS.map((source) => (
                  <div key={source.key} className="">
                    <div className="flex flex-col gap-3 lg:flex-row lg:items-center lg:justify-between">
                      <div>
                        <p className="text-sm font-medium text-alma-800">{source.label}</p>
                        <p className="text-xs text-slate-500">{source.description}</p>
                      </div>
                      <div className="flex items-center gap-4">
                        <label className="flex items-center gap-2 text-sm text-slate-700">
                          <Checkbox
                            checked={values.sources[source.key].enabled}
                            onCheckedChange={(value) =>
                              form.setValue(
                                `sources.${source.key}.enabled` as const,
                                value === true,
                                { shouldDirty: true },
                              )
                            }
                          />
                          Enabled
                        </label>
                      </div>
                    </div>
                  </div>
                ))}
              </div>
            </SettingsSection>

            {/* Signal weights: an Advanced override, closed by default. The
                learner adapts the family weights per lens branch from the
                user's verdicts; these sliders replace the shipped defaults it
                starts from. Sliders so the 0-1 budget is visual. */}
            <SettingsSection
              title="Signal Weights (Advanced)"
              trailing={headerStat}
              defaultOpen={false}
              description="Override. The learner adapts these weights for each lens branch from your verdicts; set the sliders only to override the shipped defaults it starts from."
            >
              <RankerOutcomeLine />
              <div className="grid gap-4 lg:grid-cols-2">
                {WEIGHT_LABELS.map((item) => (
                  <WeightSlider
                    key={item.key}
                    label={item.label}
                    description={item.description}
                    value={values.weights[item.key] ?? 0}
                    share={
                      weightSum > 0
                        ? (values.weights[item.key] ?? 0) / weightSum
                        : undefined
                    }
                    savedShare={item.families.reduce(
                      (sum, family) => sum + (effective[family] ?? 0),
                      0,
                    )}
                    onChange={(v) => setWeight(item.key, v)}
                  />
                ))}
              </div>
              <p className="mt-3 text-xs text-slate-500">
                These are the baseline weights. Each branch starts from them and moves a
                bounded step away only when its own verdicts show a better order; a lens
                note says when that happened, and Reset returns it here.
              </p>
              <p className="mt-2 text-xs text-slate-500">
                Weights are relative: the ranker rescales them to sum to 1. "Share"
                is what each slider actually gets. Changes apply the next time a lens is
                refreshed — already-ranked decks keep the scores they were given.
              </p>
              <p className="mt-2 text-xs text-slate-500">
                The defaults are fitted to outcomes: they are the weights that best
                ranked papers later kept above papers rejected and above the rest of
                the corpus. Topic, Author and Recency start at 0 because they did not
                help there — most of a monitored corpus is already by authors you
                follow. Raise them if your library behaves differently.
              </p>
            </SettingsSection>

            {/* Recommendation mode: how much of each deck goes to edge papers,
                and how far branches spread. Advanced: Balanced is the default
                and the weights do not depend on it. */}
            <SettingsSection title="Recommendation Mode (Advanced)" defaultOpen={false}>
              <RadioGroup
                value={values.recommendation_mode}
                onValueChange={(value) => form.setValue('recommendation_mode', value, { shouldDirty: true })}
                className="grid gap-2 lg:grid-cols-3"
              >
                {RECOMMENDATION_MODES.map((option) => (
                  <OptionCard
                    key={option.value}
                    value={option.value}
                    selected={values.recommendation_mode === option.value}
                    title={option.label}
                    description={option.description}
                  />
                ))}
              </RadioGroup>
              <p className="mt-3 text-xs text-slate-500">
                Edge papers are moderately close to a branch and cited by, citing
                with or co-cited with its seeds. Core papers are the closest to
                each branch. Papers far from every branch are never suggested.
              </p>
            </SettingsSection>

            {/* How much each Feed refresh fetches. Power-user tuning; closed. */}
            <SettingsSection title="Feed Refresh Limits (Advanced)" defaultOpen={false}>
              <div className="space-y-3">
                <SettingsNumberField
                  label="Papers per author check"
                  description="How many of each followed author's newest papers a Feed refresh fetches."
                  value={values.monitor_defaults.author_per_refresh}
                  min={1}
                  max={100}
                  onChange={(v) =>
                    form.setValue('monitor_defaults.author_per_refresh', v, { shouldDirty: true })
                  }
                />
                <SettingsNumberField
                  label="Papers per topic or journal check"
                  description="How many of the newest matches a Feed refresh fetches for each topic, keyword or journal monitor."
                  value={values.monitor_defaults.search_limit}
                  min={1}
                  max={50}
                  onChange={(v) =>
                    form.setValue('monitor_defaults.search_limit', v, { shouldDirty: true })
                  }
                />
                <SettingsNumberField
                  label="Feed Recency Window (Years)"
                  description="Maximum paper age for Feed monitor refreshes. Feed stays recent even if full-history fetching is enabled elsewhere."
                  value={values.monitor_defaults.recency_years}
                  min={0}
                  max={10}
                  onChange={(v) =>
                    form.setValue('monitor_defaults.recency_years', v, { shouldDirty: true })
                  }
                />
                <ToggleRow
                  title="Include Preprints"
                  description="Allow arXiv and bioRxiv in topic and keyword monitor refreshes."
                  checked={!!values.monitor_defaults.include_preprints}
                  onCheckedChange={(value) =>
                    form.setValue('monitor_defaults.include_preprints', value, { shouldDirty: true })
                  }
                />
              </div>
            </SettingsSection>

            {/* Limits + schedule */}
            <SettingsSection title="Limits & Refresh (Advanced)" defaultOpen={false}>
              <div className="grid gap-6 lg:grid-cols-2">
                <div className="space-y-3">
                  <h5 className="text-xs font-semibold uppercase tracking-wide text-slate-500">
                    Limits
                  </h5>
                  <SettingsNumberField
                    label="Hide suggestions scoring below"
                    description="Discovery drops suggestions under this score (0-100). 0 keeps everything; raise it to hide weak, off-topic matches at the end of the deck."
                    value={values.limits.min_score}
                    min={0}
                    max={100}
                    step={5}
                    onChange={(v) => form.setValue('limits.min_score', v, { shouldDirty: true })}
                  />
                </div>
                <div className="space-y-3">
                  <h5 className="text-xs font-semibold uppercase tracking-wide text-slate-500">
                    Refresh
                  </h5>
                  <ToggleRow
                    title="Auto-refresh recommendations"
                    description="Opt in to refresh Discovery in the background on the interval below. Off by default; runs without blocking the page."
                    checked={!!values.schedule.refresh_enabled}
                    onCheckedChange={(value) =>
                      form.setValue('schedule.refresh_enabled', value, { shouldDirty: true })
                    }
                  />
                  <SettingsNumberField
                    label="Auto-refresh Interval (Hours)"
                    description="How often to refresh Discovery when auto-refresh is enabled."
                    value={values.schedule.refresh_interval_hours}
                    min={0}
                    max={168}
                    onChange={(v) =>
                      form.setValue('schedule.refresh_interval_hours', v, { shouldDirty: true })
                    }
                  />
                </div>
              </div>
            </SettingsSection>
          </SettingsSections>

          {/* Footer */}
          <div className="flex flex-wrap items-center justify-between gap-3 border-t border-divider pt-4">
            <p className="text-sm text-slate-500">
              Discovery settings affect Discovery refresh and Feed monitor intake.
            </p>
            <div className="flex flex-wrap items-center gap-2">
              <AsyncButton
                type="button"
                variant="outline"
                icon={<RotateCcw className="h-4 w-4" />}
                pending={discResetMutation.isPending}
                disabled={discSaveMutation.isPending}
                onClick={() => discResetMutation.mutate()}
              >
                Reset Defaults
              </AsyncButton>
              <AsyncButton
                type="submit"
                icon={<Save className="h-4 w-4" />}
                pending={discSaveMutation.isPending}
                disabled={discResetMutation.isPending}
              >
                Save Discovery Settings
              </AsyncButton>
            </div>
          </div>
        </form>
      </Form>
    </SettingsCard>
  )
}

/**
 * Signal-weight row — slider for visual budgeting plus a right-aligned number
 * readout so power users can still type exact values. The slider/number pair
 * stays in lockstep because both drive the same `onChange` callback.
 */
function WeightSlider({
  label,
  description,
  value,
  share,
  savedShare,
  onChange,
}: {
  label: string
  description?: string
  value: number
  /** This slider's fraction of the current (unsaved) slider total. */
  share?: number
  /** The fraction the ranker gives it under the SAVED settings. */
  savedShare?: number
  onChange: (value: number) => void
}) {
  const safeValue = Number.isFinite(value) ? value : 0
  const pct = (v: number | undefined) => (v == null ? null : `${Math.round(v * 100)}%`)
  return (
    <div className="space-y-1.5 ">
      <div className="flex items-center justify-between gap-3">
        <div className="min-w-0">
          <p className="text-sm font-medium text-slate-800">
            {label}
            {share != null && (
              <span className="ml-2 font-mono text-caption font-normal text-slate-500" title="Share of the ranking this slider gets once all sliders are rescaled to sum to 1.">
                share {pct(share)}
                {savedShare != null && Math.abs(savedShare - share) > 0.005 && (
                  <span className="text-slate-400"> · saved {pct(savedShare)}</span>
                )}
              </span>
            )}
          </p>
          {description ? <p className="text-xs text-slate-500">{description}</p> : null}
        </div>
        <Input
          type="number"
          className="h-8 w-20 text-right"
          min={0}
          max={1}
          step="0.01"
          value={safeValue}
          onChange={(event) => onChange(Number(event.target.value))}
        />
      </div>
      <Slider
        value={[safeValue]}
        min={0}
        max={1}
        step={0.01}
        onValueChange={(next) => onChange(next[0] ?? 0)}
      />
    </div>
  )
}
