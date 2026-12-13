import { useEffect } from 'react'
import { useForm } from 'react-hook-form'
import { zodResolver } from '@hookform/resolvers/zod'
import { z } from 'zod'
import { Search } from 'lucide-react'

import type { Settings } from '@/api/client'
import { ConnectionLine } from '@/components/settings/ConnectionStatus'
import { SettingsCard, ToggleRow } from '@/components/settings/primitives'
import { Checkbox } from '@/components/ui/checkbox'
import { Form, FormControl, FormField, FormItem } from '@/components/ui/form'
import { SubPanel } from '@/components/ui/sub-panel'

const identifierSchema = z.object({
  id_resolution_scholar_scrape_auto_enabled: z.boolean(),
  id_resolution_scholar_scrape_manual_enabled: z.boolean(),
})

type IdentifierForm = z.infer<typeof identifierSchema>

interface IdentifierResolutionCardProps {
  formData: Settings
  onFormDataChange: (updater: (prev: Settings) => Settings) => void
}

interface Toggle {
  name: keyof IdentifierForm
  title: string
  description: string
  tone: 'default' | 'warning'
}

const TOGGLES: Toggle[] = [
  {
    name: 'id_resolution_scholar_scrape_auto_enabled',
    title: 'Scrape Google Scholar in the background',
    description:
      'When an author cannot be found on OpenAlex, Semantic Scholar or ORCID, background lookups may read their Google Scholar page.',
    tone: 'warning',
  },
  {
    name: 'id_resolution_scholar_scrape_manual_enabled',
    title: 'Search Google Scholar from the Authors page',
    description: 'Shows a "Search Google Scholar" button on an author, for a lookup you start yourself.',
    tone: 'default',
  },
]

/**
 * The two Google Scholar opt-ins (D14: both off by default), saved by the
 * Connections section's one button. The Semantic Scholar author-id step of
 * the identity lookup has no switch: it always runs (settings schema 8).
 */
export function IdentifierResolutionCard({ formData, onFormDataChange }: IdentifierResolutionCardProps) {
  const form = useForm<IdentifierForm>({
    resolver: zodResolver(identifierSchema),
    defaultValues: {
      id_resolution_scholar_scrape_auto_enabled: !!formData.id_resolution_scholar_scrape_auto_enabled,
      id_resolution_scholar_scrape_manual_enabled: !!formData.id_resolution_scholar_scrape_manual_enabled,
    },
  })

  useEffect(() => {
    form.reset({
      id_resolution_scholar_scrape_auto_enabled: !!formData.id_resolution_scholar_scrape_auto_enabled,
      id_resolution_scholar_scrape_manual_enabled: !!formData.id_resolution_scholar_scrape_manual_enabled,
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [formData.id_resolution_scholar_scrape_auto_enabled, formData.id_resolution_scholar_scrape_manual_enabled])

  useEffect(() => {
    const sub = form.watch((values) => {
      onFormDataChange((prev) => ({
        ...prev,
        id_resolution_scholar_scrape_auto_enabled: !!values.id_resolution_scholar_scrape_auto_enabled,
        id_resolution_scholar_scrape_manual_enabled: !!values.id_resolution_scholar_scrape_manual_enabled,
      }))
    })
    return () => sub.unsubscribe()
  }, [form, onFormDataChange])

  return (
    <SettingsCard
      icon={Search}
      title="Google Scholar (opt-in)"
      description="ALMa finds authors through OpenAlex, Semantic Scholar and ORCID. Google Scholar scraping is off unless you switch it on here."
    >
      <Form {...form}>
        <form className="space-y-3" onSubmit={(e) => e.preventDefault()}>
          {TOGGLES.map((toggle) => (
            <FormField
              key={toggle.name}
              control={form.control}
              name={toggle.name}
              render={({ field }) => (
                <FormItem className="m-0">
                  <ToggleRow
                    tone={toggle.tone}
                    title={toggle.title}
                    description={toggle.description}
                    control={
                      <FormControl>
                        <Checkbox
                          checked={!!field.value}
                          onCheckedChange={(checked) => field.onChange(checked === true)}
                        />
                      </FormControl>
                    }
                  />
                </FormItem>
              )}
            />
          ))}

          <ConnectionLine id="google_scholar" />

          <SubPanel variant="flat" padded={false} className="px-3 py-2 text-xs text-slate-600">
            By default ALMa never scrapes Google Scholar: both switches above start off.
          </SubPanel>
        </form>
      </Form>
    </SettingsCard>
  )
}
