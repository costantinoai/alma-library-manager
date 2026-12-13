import { useQuery } from '@tanstack/react-query'
import { Compass, Loader2, Volume2 } from 'lucide-react'
import { ConceptCallout } from '@/components/ui/concept-callout'
import { SubPanel } from '@/components/ui/sub-panel'
import { listLenses, type Lens } from '@/api/client'
import { resolveBranchControls } from '@/hooks/useBranchControls'
import { useBranchPreview } from '@/hooks/useBranchPreview'
import { BRANCH_COLORS } from '@/lib/palette'
import { StepShell, StepNav } from '../StepShell'
import type { StepContext } from '../types'

export function StepBranches({ state, next, back }: StepContext) {
  const { data: lenses } = useQuery({ queryKey: ['lenses'], queryFn: listLenses, staleTime: 10_000 })
  const lens = (lenses ?? []).find((l) => l.id === state.lensId) ?? (lenses ?? [])[0] ?? null

  return (
    <StepShell
      eyebrow="How discovery thinks"
      title="Your lens grows branches."
      lead="A lens isn't one flat search — ALMa carves your library into branches, each a cluster of related work. Here's what they look like and how they steer Discovery."
      footer={<StepNav onBack={back} onContinue={next} continueLabel="Continue" />}
    >
      <div className="space-y-5">
        <ConceptCallout
          eyebrow="What is a branch?"
          summary="The lens is the trunk; branches are clusters of your papers. Each branch steers what Discovery looks for."
          defaultOpen
        >
          <p>
            The lens is the <span className="font-medium text-alma-800">trunk</span>. From it, ALMa grows{' '}
            <span className="font-medium text-alma-800">branches</span> — clusters it finds by grouping your
            library's papers by similarity (their embeddings, or their distinctive terms when embeddings
            aren't ready). A focused library grows one or two branches; a wide-ranging one grows several.
          </p>
          <p>
            Each branch pulls in two directions:{' '}
            <span className="inline-flex items-center gap-1 font-medium text-alma-folio">
              <Volume2 className="h-3.5 w-3.5" /> core pull
            </span>{' '}
            stays on the topics every paper in the cluster shares, while{' '}
            <span className="inline-flex items-center gap-1 font-medium text-gold-600">
              <Compass className="h-3.5 w-3.5" /> explore push
            </span>{' '}
            reaches toward neighbouring topics for fresh angles.
          </p>
          <p>
            Branches tune themselves from your reactions: ones you save from get{' '}
            <span className="font-medium text-alma-800">pushed</span> (more of Discovery's effort), ones you
            dismiss get <span className="font-medium text-alma-800">pruned</span> back — and a branch that
            keeps missing is eventually muted. The defaults are usually right; you can always pin or mute
            a branch from the Branch Studio in Discovery.
          </p>
        </ConceptCallout>

        {lens ? (
          <BranchList lens={lens} />
        ) : (
          <SubPanel className="text-sm text-slate-600">
            No lens yet — go back a step to create your library lens, and your branches will appear here.
          </SubPanel>
        )}
      </div>
    </StepShell>
  )
}


/**
 * The lens's branches, read-only: a first-run user sees what they are before
 * meeting any control. Steering (pin, mute, Cluster detail) lives in Branch
 * Studio on the Discovery page.
 */
function BranchList({ lens }: { lens: Lens }) {
  const preview = useBranchPreview(lens, resolveBranchControls(lens).resolution, true)
  const branches = preview.data?.branches ?? []

  if (preview.isLoading || (preview.building && !preview.data)) {
    return (
      <SubPanel className="flex items-center gap-2 text-sm text-slate-600">
        <Loader2 className="h-4 w-4 animate-spin" /> Finding your branches…
      </SubPanel>
    )
  }
  if (branches.length === 0) {
    return (
      <SubPanel className="text-sm text-slate-600">
        No branches yet: they appear once your library papers have embeddings or enough
        distinctive terms. Branch Studio on the Discovery page shows them as they grow.
      </SubPanel>
    )
  }
  return (
    <div className="space-y-2">
      <ul className="space-y-1.5">
        {branches.map((branch, idx) => (
          <li key={branch.id} className="flex items-start gap-3 text-sm">
            <span
              className="mt-1.5 h-2.5 w-2.5 shrink-0 rounded-full ring-1 ring-divider"
              style={{ backgroundColor: BRANCH_COLORS[idx % BRANCH_COLORS.length] }}
              aria-hidden
            />
            <span className="min-w-0">
              <span className="font-medium text-alma-800">{branch.label}</span>
              {branch.core_topics.length > 0 && (
                <span className="text-slate-500"> · {branch.core_topics.slice(0, 3).join(', ')}</span>
              )}
            </span>
          </li>
        ))}
      </ul>
      <p className="text-xs text-slate-500">
        To pin or mute a branch later, open Branch Studio on the Discovery page.
      </p>
    </div>
  )
}
