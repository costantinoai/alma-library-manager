import { useEffect, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertCircle, CheckCircle, Cable, Database, HeartPulse, PlugZap, Puzzle, Save, SlidersHorizontal, Sparkles, UserRound } from 'lucide-react'
import { PageIntro } from '@/components/ui/page-intro'

import { api, getApiErrorMessage, resetOnboarding, type Settings } from '@/api/client'
import { SectionStatus } from '@/components/settings/ConnectionStatus'
import { useCheckAfterSave } from '@/components/settings/useConnections'
import { AsyncButton, SettingsCard, ToggleRow } from '@/components/settings/primitives'
import { DisclosurePanel } from '@/components/ui/disclosure-panel'
import { Switch } from '@/components/ui/switch'
import { Button } from '@/components/ui/button'
import { navigateTo, useHashRoute } from '@/lib/hashRoute'
import { EyebrowLabel } from '@/components/ui/eyebrow-label'
import { Separator } from '@/components/ui/separator'
import { Skeleton } from '@/components/ui/skeleton'
import { BackendCard } from '@/components/settings/BackendCard'
import { BackgroundOpsCard } from '@/components/settings/BackgroundOpsCard'
import { ExternalApisCard } from '@/components/settings/ExternalApisCard'
import { IdentifierResolutionCard } from '@/components/settings/IdentifierResolutionCard'
import { AddonsSection } from '@/components/settings/AddonsSection'
import { PluginsSection } from '@/components/settings/PluginsSection'
import { UserProfileCard } from '@/components/settings/UserProfileCard'
import { DiscoveryWeightsCard } from '@/components/settings/DiscoveryWeightsCard'
import { AIConfigCard } from '@/components/settings/AIConfigCard'
import { DataManagementCard } from '@/components/settings/DataManagementCard'
import { LibraryManagementCard } from '@/components/settings/LibraryManagementCard'
import { CorpusExplorerCard } from '@/components/settings/CorpusExplorerCard'
import { AboutCard } from '@/components/settings/AboutCard'
import { clearPersistedOnboardingState } from '@/components/onboarding/useOnboardingState'
import { WALKTHROUGHS_QUERY_KEY } from '@/components/onboarding'
import { errorToast } from '@/hooks/useToast'
import { invalidateQueries } from '@/lib/queryHelpers'
import { cn } from '@/lib/utils'
import { RowButton } from '@/components/ui/row-button'
import { Alert } from '@/components/ui/alert'
import { SubPanel } from '@/components/ui/sub-panel'

/**
 * Settings page — two-column layout (sticky TOC + scroll-spy on the left,
 * grouped cards on the right).
 *
 * The cards split into three intents:
 *   - **Connections**        — upstream data sources and destinations. The
 *                              External APIs panel (OpenAlex + Semantic
 *                              Scholar as collapsible sub-sections) lives
 *                              here. The global "Save connection settings"
 *                              button at the bottom of this group only
 *                              persists the settings those cards bind to.
 *   - **Intelligence tuning** — discovery weights / monitor terms / AI
 *                              provider. These cards self-save.
 *   - **Data & system**      — ops, import/export, about. Informational
 *                              or destructive utilities.
 *
 * Keeping the groups small (3–4 cards each) prevents the "endless settings
 * scroll" and makes the scope of the save button legible.
 */

type SectionId = 'you' | 'connections' | 'addons' | 'plugins' | 'intelligence' | 'system'
type AnchorId =
  | 'user-profile'
  | 'external-apis'
  | 'advanced-sources'
  | 'addons'
  | 'plugins'
  | 'discovery-weights'
  | 'feed-monitors'
  | 'ai-config'
  | 'background-ops'
  | 'data-management'
  | 'library-management'
  | 'corpus-explorer'
  | 'about'

interface TocEntry {
  id: AnchorId
  label: string
  section: SectionId
}

const SECTIONS: { id: SectionId; label: string; caption: string; icon: typeof Cable }[] = [
  { id: 'you', label: 'You', caption: 'Your name and author profile', icon: UserRound },
  { id: 'connections', label: 'Connections', caption: 'Upstream publication sources', icon: Cable },
  { id: 'addons', label: 'Add-ons', caption: 'Optional features you can switch on', icon: Puzzle },
  { id: 'plugins', label: 'Optional connections', caption: 'Outside services you can switch on', icon: PlugZap },
  { id: 'intelligence', label: 'Intelligence', caption: 'Discovery weights, monitor terms, AI provider', icon: Sparkles },
  { id: 'system', label: 'Data & system', caption: 'Import/export, maintenance, about', icon: Database },
]

const TOC: TocEntry[] = [
  { id: 'user-profile', label: 'Your profile', section: 'you' },
  { id: 'external-apis', label: 'External APIs', section: 'connections' },
  { id: 'advanced-sources', label: 'Advanced: sources', section: 'connections' },
  { id: 'addons', label: 'Add-ons', section: 'addons' },
  { id: 'plugins', label: 'Optional connections', section: 'plugins' },
  { id: 'discovery-weights', label: 'Discovery weights', section: 'intelligence' },
  { id: 'feed-monitors', label: 'Feed monitors', section: 'intelligence' },
  { id: 'ai-config', label: 'AI provider', section: 'intelligence' },
  { id: 'background-ops', label: 'Background operations', section: 'system' },
  { id: 'data-management', label: 'Data management', section: 'system' },
  { id: 'library-management', label: 'Library maintenance', section: 'system' },
  { id: 'corpus-explorer', label: 'Corpus explorer', section: 'system' },
  { id: 'about', label: 'About', section: 'system' },
]

const TOC_BY_SECTION = new Map<SectionId, TocEntry[]>()
for (const entry of TOC) {
  TOC_BY_SECTION.set(entry.section, [...(TOC_BY_SECTION.get(entry.section) ?? []), entry])
}

export function SettingsPage() {
  const queryClient = useQueryClient()

  const settingsQuery = useQuery({
    queryKey: ['settings'],
    queryFn: () => api.get<Settings>('/settings'),
    retry: 1,
  })

  const [formData, setFormData] = useState<Settings>({
    backend: 'openalex',
    network_access_enabled: true,
    openalex_email: '',
    openalex_api_key: '',
    semantic_scholar_api_key: '',
    id_resolution_scholar_scrape_auto_enabled: false,
    id_resolution_scholar_scrape_manual_enabled: false,
  })

  const [saveSuccess, setSaveSuccess] = useState(false)
  const [activeAnchor, setActiveAnchor] = useState<AnchorId>('user-profile')
  const contentRef = useRef<HTMLDivElement | null>(null)
  const route = useHashRoute()
  const anchorParam = route.params.get('anchor')
  const didJumpToAnchorRef = useRef(false)

  useEffect(() => {
    if (settingsQuery.data) setFormData(settingsQuery.data)
  }, [settingsQuery.data])

  const checkAfterSave = useCheckAfterSave()
  const saveMutation = useMutation({
    mutationFn: (data: Settings) => api.put<Settings>('/settings', data),
    onSuccess: async () => {
      await invalidateQueries(queryClient, ['settings'], ['network-policy'], ['openalex-usage'], ['connections'])
      void checkAfterSave(['openalex', 'semantic_scholar'])
      setSaveSuccess(true)
      setTimeout(() => setSaveSuccess(false), 3000)
    },
  })

  // ── Scroll-spy: keep TOC in sync with the card currently in view ─────
  useEffect(() => {
    if (!contentRef.current) return
    const observer = new IntersectionObserver(
      (entries) => {
        const visible = entries
          .filter((e) => e.isIntersecting)
          .sort((a, b) => (a.target.getBoundingClientRect().top - b.target.getBoundingClientRect().top))
        if (visible[0]) {
          const id = visible[0].target.getAttribute('data-anchor') as AnchorId | null
          if (id) setActiveAnchor(id)
        }
      },
      { rootMargin: '-15% 0px -70% 0px', threshold: [0, 1] },
    )
    const nodes = contentRef.current.querySelectorAll<HTMLElement>('[data-anchor]')
    nodes.forEach((n) => observer.observe(n))
    return () => observer.disconnect()
  }, [settingsQuery.data])


  function handleSave(): void {
    saveMutation.mutate(formData)
  }

  function jumpTo(id: AnchorId) {
    const node = contentRef.current?.querySelector<HTMLElement>(`[data-anchor="${id}"]`)
    if (!node) return
    node.scrollIntoView({ behavior: 'smooth', block: 'start' })
    setActiveAnchor(id)
  }

  // Deep-link reader: `#/settings?anchor=<id>` (e.g. Health → "Open in Settings",
  // which targets external-apis / ai-config / plugins) scrolls to that card once
  // settings + its anchors have rendered. Previously SettingsPage read NO URL
  // param, so every deep link dead-ended at the top of the page. Guarded by a ref
  // so the scroll-spy doesn't re-fire it on subsequent scrolls.
  useEffect(() => {
    if (didJumpToAnchorRef.current || !settingsQuery.data || !anchorParam) return
    const raf = requestAnimationFrame(() => {
      const node = contentRef.current?.querySelector<HTMLElement>(`[data-anchor="${anchorParam}"]`)
      if (!node) return
      node.scrollIntoView({ behavior: 'smooth', block: 'start' })
      setActiveAnchor(anchorParam as AnchorId)
      didJumpToAnchorRef.current = true
    })
    return () => cancelAnimationFrame(raf)
  }, [anchorParam, settingsQuery.data])

  // ── Loading / error ──
  if (settingsQuery.isLoading) {
    return (
      <div className="mx-auto max-w-6xl space-y-4">
        {Array.from({ length: 4 }, (_, i) => (
          <SubPanel variant="flat" padded={false} key={i} className="p-4 shadow-paper-sm">
            <Skeleton className="h-4 w-1/3" />
            <Skeleton className="mt-3 h-3 w-2/3" />
            <Skeleton className="mt-4 h-10 w-full" />
          </SubPanel>
        ))}
      </div>
    )
  }
  if (settingsQuery.isError) {
    return (
      <Alert variant="negative" layout="row" className="justify-center px-4 py-8">
        <AlertCircle className="h-5 w-5 text-critical-500" />
        <span className="text-sm text-critical-700">Failed to load settings. Is the backend running?</span>
      </Alert>
    )
  }

  return (
    <div className="mx-auto max-w-6xl space-y-6">
      <PageIntro
        icon={SlidersHorizontal}
        lede="How ALMa runs."
        detail="Where papers come from, what the AI does, when background work happens, and where your data lives. Changes apply as soon as you save them."
      />
      <div className="grid grid-cols-1 gap-8 lg:grid-cols-[220px_minmax(0,1fr)]">
        {/* ── Sticky TOC ─────────────────────────────────────────────── */}
        <aside className="hidden lg:block">
          <nav className="sticky top-6 space-y-5" aria-label="Settings sections">
            {SECTIONS.map((section) => {
              const entries = TOC_BY_SECTION.get(section.id) ?? []
              return (
                <div key={section.id}>
                  <EyebrowLabel tone="muted" className="mb-2 flex items-center gap-1.5">
                    <section.icon className="h-3.5 w-3.5" />
                    {section.label}
                  </EyebrowLabel>
                  <ul className="space-y-0.5 border-l border-divider pl-2">
                    {entries.map((entry) => {
                      const active = activeAnchor === entry.id
                      return (
                        <li key={entry.id}>
                          <RowButton
                            onClick={() => jumpTo(entry.id)}
                            className={cn(
                              '-ml-[calc(0.5rem+1px)] gap-0 rounded-r-control border-l-2 py-1 pl-3 pr-2 text-sm',
                              active
                                ? 'border-alma-folio bg-accent-soft font-medium text-alma-folio'
                                : 'border-transparent text-slate-600 hover:border-divider hover:text-alma-800',
                            )}
                          >
                            {entry.label}
                          </RowButton>
                        </li>
                      )
                    })}
                  </ul>
                </div>
              )
            })}
          </nav>
        </aside>

        {/* ── Grouped content ───────────────────────────────────────── */}
        <div ref={contentRef} className="min-w-0 space-y-10">
          {/* -- You -- ALMa puts a person at the centre of a literature, so
              the person is the first thing Settings talks about. */}
          <SettingsSection
            id="you"
            title="You"
            caption="Who ALMa is working for. Set during onboarding — changeable here."
          >
            <Anchor id="user-profile"><UserProfileCard /></Anchor>
          </SettingsSection>

          {/* -- Connections -- */}
          <SettingsSection id="connections" title="Connections" caption="Upstream publication and identity sources.">
            <Anchor id="external-apis">
              <ExternalApisCard formData={formData} onFormDataChange={setFormData} />
            </Anchor>
            {/* What a new user has no reason to touch, in one closed fold:
                network access (Health hosts the operational switch too), the
                data backend, how far back author fetches go, and the Google
                Scholar opt-ins (D14, off by default). */}
            <Anchor id="advanced-sources">
              <DisclosurePanel
                title="Advanced: sources"
                description="Network access, the data backend, how far back author fetches go, and the Google Scholar opt-ins."
                meta={
                  <span className="text-xs text-slate-500">
                    {formData.network_access_enabled ? 'Network on' : 'Network off'} ·{' '}
                    {formData.backend === 'openalex' ? 'OpenAlex' : 'Google Scholar'} ·{' '}
                    {formData.from_year === 'all'
                      ? 'All years'
                      : typeof formData.from_year === 'number'
                        ? `From ${formData.from_year}`
                        : 'This year'}
                  </span>
                }
              >
                <div className="space-y-5">
                  <ToggleRow
                    title="External network access"
                    description={
                      formData.network_access_enabled
                        ? 'On — ALMa may contact configured publication APIs and integration transports.'
                        : 'Off — outbound API and Slack calls are blocked at their transports.'
                    }
                    control={
                      <Switch
                        checked={formData.network_access_enabled}
                        onCheckedChange={(checked) =>
                          setFormData((prev) => ({ ...prev, network_access_enabled: checked }))
                        }
                        aria-label="Allow external network access"
                      />
                    }
                  />
                  <BackendCard
                    backend={formData.backend}
                    onBackendChange={(backend) => setFormData((prev) => ({ ...prev, backend }))}
                    fromYear={formData.from_year ?? null}
                    onFromYearChange={(from_year) => setFormData((prev) => ({ ...prev, from_year }))}
                  />
                  <IdentifierResolutionCard formData={formData} onFormDataChange={setFormData} />
                </div>
              </DisclosurePanel>
            </Anchor>
            {/* The ONE save of the Connections section: it persists the
                External APIs and Advanced: sources fields. The other cards
                (Discovery, AI) self-save. */}
            <div className="flex flex-wrap items-center justify-end gap-3 pt-1">
              {saveSuccess && (
                <span className="inline-flex items-center gap-1.5 text-sm text-success-600">
                  <CheckCircle className="h-4 w-4" />
                  Connection settings saved
                </span>
              )}
              {saveMutation.isError && (
                <span className="inline-flex items-center gap-1.5 text-sm text-critical-600">
                  <AlertCircle className="h-4 w-4" />
                  {getApiErrorMessage(saveMutation.error)}
                </span>
              )}
              <AsyncButton
                icon={<Save className="h-4 w-4" />}
                pending={saveMutation.isPending}
                onClick={handleSave}
              >
                Save connection settings
              </AsyncButton>
            </div>
          </SettingsSection>

          <SettingsSection id="addons" title="Add-ons" caption="Optional features. Switching one off keeps its data.">
            <Anchor id="addons"><AddonsSection /></Anchor>
          </SettingsSection>

          <SettingsSection id="plugins" title="Optional connections" caption="Outside services ALMa talks to once you switch them on: Inbox capture, digest delivery and PDF finding. Switching one off keeps its credentials and configuration.">
            <Anchor id="plugins"><PluginsSection /></Anchor>
          </SettingsSection>

          {/* -- Intelligence -- */}
          <SettingsSection id="intelligence" title="Intelligence" caption="Discovery weights, monitor terms and AI provider. Each card has its own Save.">
            <Anchor id="discovery-weights"><DiscoveryWeightsCard /></Anchor>
            <Anchor id="feed-monitors">
              <div className="flex flex-wrap items-center gap-3">
                <Button variant="outline" className="h-auto whitespace-normal py-2" onClick={() => navigateTo('feed', { tune: 'monitors' })}>
                  Tune Feed monitors — add, edit, or remove sources
                </Button>
                <p className="text-sm text-slate-500">
                  Refresh schedules live on the Feed and Discovery pages, next to what they refresh.
                </p>
              </div>
            </Anchor>
            <Anchor id="ai-config"><AIConfigCard /></Anchor>
          </SettingsSection>

          {/* -- Data & system -- */}
          <SettingsSection id="system" title="Data & system" caption="Data import/export, maintenance, about.">
            {/* Status + all diagnose-and-repair now live on the Health page (one
                home for "what's wrong and how do I fix it"). This is just a pointer —
                the old Operational status + Corpus maintenance cards moved there. */}
            <SettingsCard
              icon={HeartPulse}
              title="Health: status, data quality & maintenance"
              description="Degraded monitors / sources / jobs, data-health gaps, and the corpus & author maintenance jobs (rehydrate, refresh authors, dedup, garbage-collect) all live on the Health page now — each repair showing an ETA."
              action={
                <div className="flex flex-wrap gap-2">
                  <Button variant="outline" size="sm" onClick={() => navigateTo('health', { tab: 'repairs' })}>
                    Open Repairs
                  </Button>
                  <Button variant="outline" size="sm" onClick={() => navigateTo('health', { tab: 'activity' })}>
                    Open Activity
                  </Button>
                </div>
              }
            >
              <p className="text-sm text-slate-500">
                Health is the single place to see what's degraded and act on it. Settings is now just
                configuration.
              </p>
            </SettingsCard>
            <Anchor id="background-ops"><BackgroundOpsCard /></Anchor>
            <SettingsCard
              icon={Sparkles}
              title="First-run setup"
              description="Replay the guided welcome — re-introduce ALMa and revisit your identity, monitors, and lens. Nothing is deleted; your existing data is kept."
              action={
                <Button
                  variant="outline"
                  size="sm"
                  onClick={async () => {
                    clearPersistedOnboardingState()
                    // The server re-arms the wizard AND every page tour: the
                    // page tours are the half that explains the surfaces you
                    // actually work in.
                    try {
                      await resetOnboarding()
                      invalidateQueries(queryClient, WALKTHROUGHS_QUERY_KEY, ['onboarding-status'])
                    } catch (err) {
                      errorToast('Could not restart onboarding', getApiErrorMessage(err))
                    }
                  }}
                >
                  Restart onboarding
                </Button>
              }
            >
              <p className="text-sm text-slate-500">
                This just replays the setup so you can adjust anything you skipped the first time.
              </p>
            </SettingsCard>
            <Anchor id="data-management"><DataManagementCard /></Anchor>
            <Anchor id="library-management"><LibraryManagementCard /></Anchor>
            <Anchor id="corpus-explorer"><CorpusExplorerCard /></Anchor>
            <Anchor id="about"><AboutCard /></Anchor>
          </SettingsSection>
        </div>
      </div>
    </div>
  )
}

function SettingsSection({
  id,
  title,
  caption,
  children,
}: {
  id: SectionId
  title: string
  caption: string
  children: React.ReactNode
}) {
  return (
    <section aria-labelledby={`section-${id}`} className="space-y-4">
      <div className="pb-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 id={`section-${id}`} className="font-brand text-lg font-semibold tracking-tight text-alma-800">
            {title}
          </h2>
          <SectionStatus section={id} />
        </div>
        <p className="mt-0.5 text-sm text-slate-500">{caption}</p>
        <Separator className="mt-3" />
      </div>
      <div className="space-y-5">{children}</div>
    </section>
  )
}

/** Wrap each card so the scroll-spy IntersectionObserver has a target. */
function Anchor({ id, children }: { id: AnchorId; children: React.ReactNode }) {
  return (
    <div data-anchor={id} id={id} className="scroll-mt-6">
      {children}
    </div>
  )
}
