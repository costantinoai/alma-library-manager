import { Globe } from 'lucide-react'

import { type Settings } from '@/api/client'
import { ConnectionLine } from '@/components/settings/ConnectionStatus'
import { SettingsCard, SettingsSections } from '@/components/settings/primitives'
import { OpenAlexSection } from '@/components/settings/OpenAlexSection'
import { SemanticScholarSection } from '@/components/settings/SemanticScholarSection'

interface ExternalApisCardProps {
  formData: Settings
  onFormDataChange: (updater: (prev: Settings) => Settings) => void
}

/**
 * External APIs panel — the single home for the upstream metadata sources
 * ALMa queries. Each is a collapsible `SettingsSection`, saved by the one
 * "Save connection settings" button of the Connections section. The OpenAlex
 * section opens by itself while its key or contact address is missing: that is
 * the one input a new user must not miss.
 *
 * The OpenAlex section hides itself when the active backend isn't OpenAlex
 * (see `OpenAlexSection`), so this panel collapses to just Semantic Scholar
 * in that case. Network access lives in the Advanced fold and on Health.
 */
export function ExternalApisCard({ formData, onFormDataChange }: ExternalApisCardProps) {
  return (
    <SettingsCard
      icon={Globe}
      title="External APIs"
      description="Upstream metadata sources ALMa queries. OpenAlex is the primary source; Semantic Scholar adds SPECTER2 vectors and paper/author recommendations. Both are always on."
    >
      <SettingsSections>
        <OpenAlexSection formData={formData} onFormDataChange={onFormDataChange} />
        <SemanticScholarSection formData={formData} onFormDataChange={onFormDataChange} />
      </SettingsSections>
      <div className="space-y-3">
        <ConnectionLine id="crossref" named />
        <ConnectionLine id="zotero" named />
        <ConnectionLine id="browser_connector" named />
      </div>
    </SettingsCard>
  )
}
