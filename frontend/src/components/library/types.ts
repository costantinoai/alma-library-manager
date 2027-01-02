import { type LucideIcon } from 'lucide-react'

export type TabId = 'saved' | 'reading' | 'collections' | 'tags' | 'topics' | 'imports' | 'analytics'

export interface TabDefinition {
  id: TabId
  label: string
  icon: LucideIcon
}

export { PRESET_COLORS } from '@/lib/palette'
