import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'

import { getHealthOperations, listPlugins, setMaintenanceConfig, setPluginEnabled } from '@/api/client'
import { ToggleRow } from '@/components/settings/primitives'
import { Switch } from '@/components/ui/switch'
import { useAutoRefreshSchedule, AUTO_REFRESH_FALLBACK_HOURS } from '@/hooks/useAutoRefreshSchedule'
import { errorToast } from '@/hooks/useToast'
import { StepShell, StepNav } from '../StepShell'
import type { StepContext } from '../types'

/** The four choices, as asked; nothing is written until Continue. */
interface BackgroundChoice {
  feed: boolean
  discovery: boolean
  repairs: boolean
  openAccess: boolean
}

/**
 * What ALMa may do on its own — asked once (owner decisions 2026-12-13, ASK-2
 * and ASK-8). Every default in the app stays off; this step pre-fills the
 * choices most people want: check the Feed, keep the data repaired, find
 * open-access PDFs. Discovery stays manual: a refresh is heavier and the deck
 * should not change under the reader. Continue writes the choices through the
 * same owners the pages use; Skip writes nothing.
 */
export function StepBackground({ next, back }: StepContext) {
  const feed = useAutoRefreshSchedule('feed', { quiet: true })
  const discovery = useAutoRefreshSchedule('discovery', { quiet: true })
  const operations = useQuery({ queryKey: ['onboarding', 'operations'], queryFn: getHealthOperations })
  const plugins = useQuery({ queryKey: ['plugins'], queryFn: listPlugins })
  const openAccessOn = plugins.data?.find((plugin) => plugin.id === 'open_access')?.enabled ?? true
  const [choice, setChoice] = useState<BackgroundChoice>({
    feed: true,
    discovery: false,
    repairs: true,
    openAccess: true,
  })
  const [saving, setSaving] = useState(false)
  const ready = !!feed.schedule && !!discovery.schedule && !!operations.data && !!plugins.data

  const apply = async () => {
    if (!feed.schedule || !discovery.schedule || !operations.data) return
    setSaving(true)
    try {
      await feed.saveAsync({
        enabled: choice.feed,
        intervalHours: feed.schedule.intervalHours || AUTO_REFRESH_FALLBACK_HOURS,
      })
      await discovery.saveAsync({
        enabled: choice.discovery,
        intervalHours: discovery.schedule.intervalHours || AUTO_REFRESH_FALLBACK_HOURS,
      })
      // One answer for every repair that may run unattended; a destructive
      // repair never runs on its own, whatever is chosen here.
      for (const op of operations.data.operations) {
        if (!op.destructive && op.auto_enabled !== choice.repairs) {
          await setMaintenanceConfig(op.key, { auto_enabled: choice.repairs })
        }
      }
      if (openAccessOn !== choice.openAccess) await setPluginEnabled('open_access', choice.openAccess)
      next()
    } catch {
      errorToast('Could not save these choices', 'Each one is also on its page: Feed, Discovery, Health and Settings.')
    } finally {
      setSaving(false)
    }
  }

  const row = (key: keyof BackgroundChoice, title: string, description: string) => (
    <ToggleRow
      title={title}
      description={description}
      control={
        <Switch
          checked={choice[key]}
          onCheckedChange={(value) => setChoice((prev) => ({ ...prev, [key]: value }))}
          aria-label={title}
        />
      }
    />
  )

  return (
    <StepShell
      eyebrow="While you are away"
      title="What may ALMa do on its own?"
      lead="Nothing runs by itself until you say so. These are the usual choices; change any of them now or later on its own page."
      footer={
        <StepNav
          onBack={back}
          onSkip={next}
          skipLabel="Skip — keep everything manual"
          onContinue={apply}
          continueLabel="Continue"
          continueDisabled={!ready}
          continueLoading={saving}
        />
      }
    >
      <div className="max-w-xl divide-y divide-divider">
        {row('feed', 'Check my Feed for new papers', 'Every 6 hours in the background. On the Feed page, next to Refresh Inbox.')}
        {row(
          'discovery',
          'Refresh Discovery suggestions',
          'Every 6 hours. Off is usual: a refresh is heavier, and you may prefer the deck to change only when you ask.',
        )}
        {row(
          'repairs',
          'Keep my library data repaired',
          'Fills missing abstracts, identifiers and vectors while you are idle, within daily caps. Per repair on the Health page.',
        )}
        {row(
          'openAccess',
          'Find open-access PDFs',
          'Asks free, legal sources when you open a paper without a PDF. In Settings, under Optional connections.',
        )}
      </div>
    </StepShell>
  )
}
