import { Server } from 'lucide-react'

import type { Settings } from '@/api/client'
import { OptionCard, SettingsCard } from '@/components/settings/primitives'
import { Input } from '@/components/ui/input'
import { RadioGroup } from '@/components/ui/radio-group'

interface BackendCardProps {
  backend: Settings['backend']
  onBackendChange: (backend: Settings['backend']) => void
  fromYear: Settings['from_year']
  onFromYearChange: (fromYear: Settings['from_year']) => void
}

/** The three choices one `from_year` value encodes (null / a year / "all"). */
type FetchRange = 'current' | 'year' | 'all'

function fetchRangeOf(fromYear: Settings['from_year']): FetchRange {
  if (fromYear === 'all') return 'all'
  return typeof fromYear === 'number' ? 'year' : 'current'
}

export function BackendCard({ backend, onBackendChange, fromYear, onFromYearChange }: BackendCardProps) {
  const range = fetchRangeOf(fromYear)
  const thisYear = new Date().getFullYear()

  function handleRangeChange(value: string) {
    if (value === 'all') onFromYearChange('all')
    else if (value === 'year') onFromYearChange(typeof fromYear === 'number' ? fromYear : thisYear)
    else onFromYearChange(null)
  }

  return (
    <SettingsCard
      icon={Server}
      title="Data Backend"
      description="Choose which service to use for fetching publication data, and how far back author fetches go."
    >
      <RadioGroup
        value={backend}
        onValueChange={(value) => onBackendChange(value as Settings['backend'])}
        className="grid grid-cols-1 gap-3 sm:grid-cols-2"
      >
        <OptionCard
          value="openalex"
          selected={backend === 'openalex'}
          title="OpenAlex"
          description="Primary — open API with credits tracking."
        />
        <OptionCard
          value="scholar"
          selected={backend === 'scholar'}
          title="Google Scholar"
          description="Fallback — direct scraping."
        />
      </RadioGroup>
      <RadioGroup
        aria-label="How far back author fetches go"
        value={range}
        onValueChange={handleRangeChange}
        className="grid grid-cols-1 gap-3 sm:grid-cols-3"
      >
        <OptionCard
          value="current"
          selected={range === 'current'}
          title="This year"
          description="Papers from the current year onward."
        />
        <OptionCard
          value="year"
          selected={range === 'year'}
          title="From a year"
          description="Papers from the year you set onward."
        >
          {range === 'year' ? (
            <Input
              aria-label="First year of author fetches"
              type="number"
              className="mt-2 w-24"
              min={1900}
              max={thisYear}
              value={typeof fromYear === 'number' ? fromYear : thisYear}
              onChange={(event) => {
                const year = Number.parseInt(event.target.value, 10)
                if (Number.isFinite(year)) onFromYearChange(year)
              }}
            />
          ) : null}
        </OptionCard>
        <OptionCard
          value="all"
          selected={range === 'all'}
          title="All years"
          description="The full history. OpenAlex only; Google Scholar fetches the current year."
        />
      </RadioGroup>
    </SettingsCard>
  )
}
