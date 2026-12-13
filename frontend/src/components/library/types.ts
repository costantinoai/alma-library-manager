import { type LucideIcon } from 'lucide-react'

export type TabId = 'saved' | 'reading' | 'collections' | 'tags' | 'topics' | 'imports' | 'analytics'

export interface CollectionItemData {
  id: string
  added_at: string
  title?: string
  authors?: string
  year?: number
  url?: string
  cited_by_count?: number
}

export interface TabDefinition {
  id: TabId
  label: string
  icon: LucideIcon
}

export { PRESET_COLORS } from '@/lib/palette'
