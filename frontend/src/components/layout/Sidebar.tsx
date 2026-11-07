import type { ComponentType } from 'react'
import { appUrl } from '@/lib/appUrl'
import {
  House,
  Newspaper,
  Users,
  Settings,
  Library,
  X,
  Sparkles,
  HeartPulse,
  PanelLeftClose,
  PanelLeftOpen,
} from 'lucide-react'
import { ADDON_PAGES, type AddonUi } from '@/addons/registry'
import { useBootstrap } from '@/hooks/useBootstrap'
import { SCRIM } from '@/components/ui/scrim'
import { cn } from '@/lib/utils'
import { BrandRule } from '@/components/ui/brand-rule'
import { EyebrowLabel } from '@/components/ui/eyebrow-label'
import { DOCS_BASE_URL } from '@/lib/docs'
import { getNavBadgeCount } from './navBadgeCounts'
import { SIDEBAR_RAIL_WIDTH, sidebarInset } from './sidebarMetrics'
import { Button } from '@/components/ui/button'

export type Page =
  | 'home'
  | 'feed'
  | 'discovery'
  | 'authors'
  | 'library'
  | 'insights'
  | 'health'
  | 'settings'

interface NavItem {
  id: Page
  label: string
  icon: ComponentType<{ className?: string }>
}

/** A row in the rail: a core page, or an add-on that is on. */
type NavEntry = NavItem | (AddonUi & { addon: true })

function isAddonEntry(entry: NavEntry): entry is AddonUi & { addon: true } {
  return 'addon' in entry
}

interface NavGroup {
  label: string
  items: NavItem[]
}

// Home is the landing page — the desk every group is read FROM, not one
// surface among the Explore siblings. It sits above the grouped nav, outside
// any section, so "go back to the desk" is always the first row.
const homeItem: NavItem = { id: 'home', label: 'Home', icon: House }

const navGroups: NavGroup[] = [
  {
    label: 'Explore',
    items: [
      { id: 'feed', label: 'Feed', icon: Newspaper },
      { id: 'discovery', label: 'Discovery', icon: Sparkles },
      // Task 50 M3 (50-A): the corpus map is a first-class Explore surface.
    ],
  },
  {
    label: 'Manage',
    items: [
      { id: 'authors', label: 'Authors', icon: Users },
      { id: 'library', label: 'Library', icon: Library },
    ],
  },
  {
    // Insights retired into Library › Analytics (task 47 Phase 4); Health moved
    // here so operational/diagnostic surfaces sit together under Control.
    label: 'Control',
    items: [
      { id: 'health', label: 'Health', icon: HeartPulse },
      { id: 'settings', label: 'Settings', icon: Settings },
    ],
  },
]

interface NavRowProps {
  item: NavEntry
  isActive: boolean
  badge: number
  collapsed: boolean
  onActivate: (entry: NavEntry) => void
  onPrefetch?: (entry: NavEntry) => void
}

/** One navigation row. Shared by the ungrouped Home row and every group item
 *  so the two can never drift in chrome, badge, or active treatment. */
function NavRow({ item, isActive, badge, collapsed, onActivate, onPrefetch }: NavRowProps) {
  return (
    <button
      onPointerEnter={() => onPrefetch?.(item)}
      onFocus={() => onPrefetch?.(item)}
      onClick={() => onActivate(item)}
      title={collapsed ? item.label : undefined}
      aria-label={collapsed ? item.label : undefined}
      className={cn(
        // Base row sits on the cardstock cover. Hover lifts a faint white
        // tint (cardstock catching light); active state uses a Folio-blue
        // overlay so the cardstock fibre reads through the tint, and a 3px
        // Folio-blue ribbon on the left echoes the bookmark in the mark.
        'group focus-ring relative flex w-full items-center rounded-control py-2.5 text-sm font-medium transition-colors',
        collapsed ? 'lg:justify-center lg:gap-0 lg:px-2 gap-3 px-3' : 'gap-3 px-3',
        isActive
          ? 'bg-alma-folio/[0.32] text-alma-cream'
          : 'text-alma-200 hover:bg-surface-4/[0.04] hover:text-alma-cream',
      )}
    >
      {isActive && (
        <span
          className="absolute left-0 top-1.5 bottom-1.5 w-[3px] rounded-r-control bg-alma-folio"
          aria-hidden
        />
      )}
      <item.icon className="h-5 w-5 shrink-0" />
      <span className={cn(collapsed && 'lg:hidden')}>{item.label}</span>
      {badge > 0 && !collapsed && (
        <span className="ml-auto rounded-full bg-alma-folio px-1.5 py-0.5 text-2xs font-medium text-alma-cream">
          {badge}
        </span>
      )}
      {badge > 0 && collapsed && (
        // Collapsed: badge becomes a tiny dot top-right of the icon so the
        // count cue isn't lost.
        <span
          className="absolute right-1.5 top-1.5 hidden h-1.5 w-1.5 rounded-full bg-alma-folio lg:block"
          aria-label={`${badge} new papers`}
        />
      )}
    </button>
  )
}

interface SidebarProps {
  currentPage: Page
  /** The add-on page on screen, if any. */
  currentAddon?: AddonUi | null
  onNavigate: (page: Page) => void
  /** Warm a route chunk/query when navigation intent is visible. */
  onPrefetch?: (page: Page) => void
  isOpen: boolean
  onClose: () => void
  /** Desktop-only: collapse to icon-rail width (~72px) when true. */
  collapsed: boolean
  /** Desktop-only: toggle between collapsed and expanded. */
  onToggleCollapsed: () => void
}

export function Sidebar({
  currentPage,
  currentAddon = null,
  onNavigate,
  onPrefetch,
  isOpen,
  onClose,
  collapsed,
  onToggleCollapsed,
}: SidebarProps) {
  const { data: bootstrap } = useBootstrap()

  // Add-on rows follow the core rows of their group, and only while on.
  const groups = navGroups.map((group) => ({
    label: group.label,
    items: [
      ...group.items,
      ...ADDON_PAGES.filter(
        (addon) =>
          addon.navGroup === group.label &&
          bootstrap?.addons.some((state) => state.id === addon.id && state.enabled),
      ).map((addon) => ({ ...addon, addon: true as const })),
    ] as NavEntry[],
  }))

  const isActive = (entry: NavEntry) =>
    isAddonEntry(entry)
      ? currentAddon?.id === entry.id
      : !currentAddon && currentPage === entry.id

  // Navigating always closes the mobile drawer — one behaviour for every row.
  const handleActivate = (entry: NavEntry) => {
    if (isAddonEntry(entry)) window.location.hash = `#/${entry.id}`
    else onNavigate(entry.id)
    onClose()
  }

  const handlePrefetch = (entry: NavEntry) => {
    if (isAddonEntry(entry)) void entry.load()
    else onPrefetch?.(entry.id)
  }

  return (
    <>
      {/* Mobile overlay */}
      {isOpen && (
        <div
          className={cn(SCRIM, 'z-nav-scrim lg:hidden')}
          onClick={onClose}
        />
      )}

      <aside
        className={cn(
          // Cardstock cover — the sidebar reads as a small piece of
          // dyed carton paper: matte navy (alma-800 = #14233A), faint
          // fibre grain, gentle inner vignette so the corners settle.
          // Quiet and honest, not corporate-glossy. The Folio-blue accent on
          // active items is the only warm note; everything else stays
          // in the navy/cream pairing per branding/docs/accessibility.md.
          // Texture + shadow recipe lives in .alma-cardstock-cover
          // (index.css) — keep this class in sync when tweaking.
          'alma-cardstock-cover',
          'fixed inset-y-0 left-0 z-nav flex flex-col transition-[transform,width] duration-200 lg:translate-x-0',
          // Width is responsive to `collapsed` — but only on desktop.
          // On mobile the off-canvas drawer always uses the full width.
          // The literal widths live in `sidebarMetrics` so the main column
          // and the Activity dock inset by exactly this much.
          sidebarInset(SIDEBAR_RAIL_WIDTH, collapsed),
          isOpen ? 'translate-x-0' : '-translate-x-full',
        )}
      >
        {/*
         * Brand header — chrome "title plate" at the top of the sidebar
         * spine. Off-white (alma-chrome) bg makes it read as page-shell
         * trim, distinct from the navy cardstock cover below AND from
         * the warm canvas in the content area. When collapsed (desktop
         * icon-rail mode) the wordmark + subtitle hide and just the
         * brand mark survives, centered.
         */}
        <div
          className={cn(
            'relative flex flex-col items-center border-b border-divider bg-surface-1 shadow-paper-sm transition-[padding] duration-200',
            collapsed ? 'px-2 pb-2 pt-2 lg:px-1.5' : 'px-4 pb-2.5 pt-2.5',
          )}
        >
          <Button variant="ghost" size="icon-xs"
            onClick={onClose}
            className="absolute right-3 top-3 lg:hidden"
            aria-label="Close navigation"
          >
            <X className="h-5 w-5" />
          </Button>
          <div className={cn('flex items-center', collapsed ? 'lg:gap-0' : 'gap-2.5')}>
            <img
              src={appUrl('brand/alma-mark-source.svg')}
              alt=""
              aria-hidden
              className={cn(
                'shrink-0 transition-[height,width] duration-200',
                collapsed ? 'h-[68px] w-[68px] lg:h-[44px] lg:w-[44px]' : 'h-[68px] w-[68px]',
              )}
            />
            <span
              className={cn(
                'font-brand text-figure-md font-semibold leading-none tracking-[0.01em] text-alma-800',
                collapsed && 'lg:hidden',
              )}
            >
              ALMa
            </span>
          </div>
          {!collapsed && (
            <>
              <BrandRule center="dot" tone="gold" className="-mt-2 w-[160px]" />
              {/* Subtitle with the acronym letters (A · L · Ma) highlighted in
                  the title navy, the rest in Folio-blue — so the eye picks up
                  "ALMa" inside "Another Library Manager". */}
              <span className="mt-0.5 text-2xs font-bold uppercase leading-none tracking-[0.16em] text-alma-folio">
                <span className="text-alma-800">A</span>nother{' '}
                <span className="text-alma-800">L</span>ibrary{' '}
                <span className="text-alma-800">Ma</span>nager
              </span>
            </>
          )}
        </div>

        {/* Navigation */}
        <nav className={cn('flex-1 overflow-y-auto py-4 transition-[padding] duration-200', collapsed ? 'px-2 lg:px-2' : 'px-3')}>
          {/* Ungrouped landing row, separated from the groups by the same
              inner-binding hairline the footer uses. */}
          <div className="mb-4 space-y-1 border-b border-alma-700/70 pb-4">
            <NavRow
              item={homeItem}
              isActive={isActive(homeItem)}
              badge={bootstrap ? getNavBadgeCount(homeItem.id, bootstrap) : 0}
              collapsed={collapsed}
              onActivate={handleActivate}
              onPrefetch={handlePrefetch}
            />
          </div>
          <div className="space-y-5">
            {groups.map((group) => (
              <div key={group.label} className="space-y-1">
                <EyebrowLabel
                  tone="muted"
                  className={cn('px-3 !text-alma-400', collapsed && 'lg:hidden')}
                >
                  {group.label}
                </EyebrowLabel>
                {group.items.map((item) => (
                  <NavRow
                    key={item.id}
                    item={item}
                    isActive={isActive(item)}
                    badge={bootstrap ? getNavBadgeCount(item.id, bootstrap) : 0}
                    collapsed={collapsed}
                    onActivate={handleActivate}
                    onPrefetch={handlePrefetch}
                  />
                ))}
              </div>
            ))}
          </div>
        </nav>

        {/* Footer — the cardstock cover ends with a thin inner-binding
            hairline (alma-700 on the navy). Carries the wordmark line
            when expanded and the desktop-only collapse toggle. */}
        <div
          className={cn(
            'border-t border-alma-700/70 transition-[padding] duration-200',
            collapsed ? 'px-2 py-3 lg:px-2' : 'p-4',
          )}
        >
          {!collapsed && (
            <>
              <div className="font-brand text-caption uppercase tracking-[0.18em] text-alma-300">
                <span className="text-alma-100">A</span>·<span className="text-alma-100">L</span>·<span className="text-alma-100">Ma</span>
                {bootstrap?.app?.version && (
                  <span className="ml-1.5 text-alma-400 normal-case tracking-normal">v{bootstrap.app.version}</span>
                )}
              </div>
              <div className="mt-0.5 text-2xs text-alma-400">Another Library Manager</div>
              <a
                href={DOCS_BASE_URL}
                target="_blank"
                rel="noreferrer"
                className="mt-2 inline-flex items-center gap-1 text-2xs text-alma-400 hover:text-alma-cream"
              >
                Documentation ↗
              </a>
            </>
          )}
          <button
            type="button"
            onClick={onToggleCollapsed}
            title={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            className={cn(
              'focus-ring hidden items-center justify-center gap-2 rounded-control py-1.5 text-caption font-medium uppercase tracking-[0.16em] text-alma-300 transition-colors hover:bg-surface-4/[0.04] hover:text-alma-cream lg:flex',
              collapsed ? 'lg:w-full' : 'mt-3 w-full',
            )}
          >
            {collapsed ? (
              <PanelLeftOpen className="h-4 w-4" />
            ) : (
              <>
                <PanelLeftClose className="h-4 w-4" />
                <span>Collapse</span>
              </>
            )}
          </button>
        </div>
      </aside>
    </>
  )
}
