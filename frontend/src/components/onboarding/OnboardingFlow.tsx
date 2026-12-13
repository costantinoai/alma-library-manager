import { useCallback, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { navigateTo } from '@/lib/hashRoute'
import { invalidateQueries } from '@/lib/queryHelpers'
import { errorToast } from '@/hooks/useToast'
import {
  completeOnboarding,
  getApiErrorMessage,
  type OnboardingStatus,
  type WalkthroughCloseOutcome,
} from '@/api/client'
import { OnboardingShell } from './OnboardingShell'
import { useOnboardingState } from './useOnboardingState'
import { markWalkthroughClosed, WALKTHROUGHS_QUERY_KEY, WELCOME_WALKTHROUGH } from './useWalkthrough'
import type { StepComponent, StepContext } from './types'
import { StepWelcome } from './steps/StepWelcome'
import { StepVision } from './steps/StepVision'
import { StepName } from './steps/StepName'
import { StepConnect } from './steps/StepConnect'
import { StepBackground } from './steps/StepBackground'
import { StepIdentity } from './steps/StepIdentity'
import { StepFollow } from './steps/StepFollow'
import { StepReact } from './steps/StepReact'
import { StepKeywords } from './steps/StepKeywords'
import { StepLens } from './steps/StepLens'
import { StepBranches } from './steps/StepBranches'
import { StepDiscovery } from './steps/StepDiscovery'
import { StepTriage } from './steps/StepTriage'
import { StepDone } from './steps/StepDone'

const STEPS: StepComponent[] = [
  StepWelcome,
  StepVision,
  StepName,
  StepConnect,
  StepBackground,
  StepIdentity,
  StepFollow,
  StepReact,
  StepKeywords,
  StepLens,
  StepBranches,
  StepDiscovery,
  StepTriage,
  StepDone,
]

/**
 * OnboardingFlow — the step machine. Owns persisted state + navigation, renders
 * the active step inside the OnboardingShell. Closing records the outcome on the
 * server (finishing the last step is `done`, the header close is `skipped`), so
 * the gate stops showing, then clears local state and drops the user on Home.
 */
export function OnboardingFlow() {
  const qc = useQueryClient()
  const { state, patch, reset } = useOnboardingState()
  const [finishing, setFinishing] = useState(false)
  const finishingRef = useRef(false)

  const step = Math.min(Math.max(state.step, 0), STEPS.length - 1)

  const next = useCallback(
    () => patch({ step: Math.min(step + 1, STEPS.length - 1) }),
    [patch, step],
  )
  const back = useCallback(() => patch({ step: Math.max(step - 1, 0) }), [patch, step])

  const close = useCallback(async (outcome: WalkthroughCloseOutcome) => {
    if (finishingRef.current) return
    finishingRef.current = true
    setFinishing(true)
    try {
      await completeOnboarding(outcome)
      markWalkthroughClosed(qc, WELCOME_WALKTHROUGH, outcome)
      qc.setQueryData<OnboardingStatus>(['onboarding-status'], (prev) =>
        prev ? { ...prev, completed: true } : prev,
      )
      reset()
      void invalidateQueries(qc, WALKTHROUGHS_QUERY_KEY, ['onboarding-status'])
      // Land on Home, the daily brief and the app's default route (task 47).
      // The flow used to drop straight into Discovery, which skipped the page
      // the user will open every day afterwards — and its first-visit tour.
      navigateTo('home')
    } catch (err) {
      finishingRef.current = false
      setFinishing(false)
      errorToast('Could not finish onboarding', getApiErrorMessage(err))
    }
  }, [qc, reset])

  const finish = useCallback(() => void close('done'), [close])
  const skip = useCallback(() => void close('skipped'), [close])

  const ctx: StepContext = { state, patch, next, back, finish, finishing, total: STEPS.length }
  const Active = STEPS[step]

  return (
    <OnboardingShell step={step} total={STEPS.length} onClose={skip} closeDisabled={finishing}>
      <Active {...ctx} />
    </OnboardingShell>
  )
}
