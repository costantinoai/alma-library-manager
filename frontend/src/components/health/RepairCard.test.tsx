import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import type { MaintenanceOperation } from '@/api/client'
import { RepairCard } from './RepairCard'
import { isOpAttention } from './healthFormat'

const operation: MaintenanceOperation = {
  key: 'repair', label: 'Repair metadata', description: 'Fill missing metadata',
  cost: 'cheap', sources: [], local_compute: false, destructive: false,
  availability_blocker: null,
  stage: 'metadata', order: 1, unit: 'papers', target_kind: 'paper',
  supports_targets: false, prerequisites: [], dependencies: [], blocked_by: [],
  unlocks: [], optional: false, manual_gate: false, readiness: 'healthy',
  recommended: false, repairs: [], operation_key: 'repair', candidates_pending: 0,
  routine: false, attention_required: false, attention_reason: 'No work pending',
  eta: null, quota: null, params_spec: { dry_run: { default: true } },
  auto_enabled: false, auto_override: null, follows_auto_repair: true,
  paused_by_user_until: null, auto_daily_cap: 10, max_auto_daily_cap: 100,
  manual_limit: 10, default_manual_limit: 10, max_manual_limit: 100,
  last_run: null, last_success_at: null,
}

const assessmentError = {
  task_key: 'repair', cause: 'OperationalError',
  message: 'Pending work could not be measured.',
  recovery: 'Re-assess Health after the database becomes available.',
}

describe('unknown maintenance assessments', () => {
  it('disables empty item repairs while explaining that no work is eligible', () => {
    const client = new QueryClient()
    render(
      <QueryClientProvider client={client}>
        <RepairCard op={operation} dims={[]} onRun={vi.fn()} onConfig={vi.fn()}
          onResume={vi.fn()} onOpenDim={vi.fn()} running={false} />
      </QueryClientProvider>,
    )
    expect(screen.getByText(/No eligible work/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run now' })).toBeDisabled()
  })
  it('keeps unknown counts visible for attention while measured zero is all clear', () => {
    expect(isOpAttention(operation, [])).toBe(false)
    expect(isOpAttention({ ...operation, candidates_pending: null, attention_required: true }, [])).toBe(true)
    expect(isOpAttention({ ...operation, candidates_pending: 90, routine: true }, [])).toBe(false)
  })

  it('shows unknown and recovery instead of zero and disables both run paths', () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(
      <QueryClientProvider client={client}>
        <RepairCard
          op={{ ...operation, candidates_pending: null, readiness: 'assessment_failed', assessment_error: assessmentError }}
          dims={[]} onRun={vi.fn()} onConfig={vi.fn()} onResume={vi.fn()}
          onOpenDim={vi.fn()} running={false}
        />
      </QueryClientProvider>,
    )
    expect(screen.getByText('Unknown')).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent(assessmentError.message)
    expect(screen.getByRole('alert')).toHaveTextContent(assessmentError.cause)
    expect(screen.getByRole('alert')).toHaveTextContent(assessmentError.recovery)
    expect(screen.getByRole('button', { name: 'Run now' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Preview' })).toBeDisabled()
  })

  it('prevents running when a required prerequisite cannot be measured', () => {
    const client = new QueryClient()
    render(
      <QueryClientProvider client={client}>
        <RepairCard
          op={{ ...operation, candidates_pending: 5, readiness: 'blocked', blocked_by: [{ key: 'upstream', label: 'Upstream repair', pending: null, required: true, assessment_error: assessmentError }] }}
          dims={[]} onRun={vi.fn()} onConfig={vi.fn()} onResume={vi.fn()}
          onOpenDim={vi.fn()} running={false}
        />
      </QueryClientProvider>,
    )
    expect(screen.getByText(/Upstream repair \(unknown\)/)).toHaveTextContent(assessmentError.recovery)
    expect(screen.getByRole('button', { name: 'Run now' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Preview' })).toBeDisabled()
  })

  it('shows the owning fix and blocks runs when a runtime dependency is unavailable', () => {
    const client = new QueryClient()
    render(
      <QueryClientProvider client={client}>
        <RepairCard
          op={{
            ...operation,
            candidates_pending: 3,
            readiness: 'blocked_external',
            availability_blocker: {
              code: 'embedding_provider_unavailable',
              message: 'No active embedding provider is available.',
              owner: 'AI settings',
              href: '#/settings?anchor=ai-config',
              action: 'Open AI settings',
            },
          }}
          dims={[]} onRun={vi.fn()} onConfig={vi.fn()} onResume={vi.fn()}
          onOpenDim={vi.fn()} running={false}
        />
      </QueryClientProvider>,
    )
    expect(screen.getByText(/No active embedding provider/)).toHaveTextContent('Owner: AI settings')
    expect(screen.getByRole('link', { name: 'Open AI settings' })).toHaveAttribute(
      'href', '#/settings?anchor=ai-config',
    )
    expect(screen.getByRole('button', { name: 'Run now' })).toBeDisabled()
    expect(screen.getByRole('combobox', { name: 'Auto-repair for this repair' })).toBeDisabled()
  })

  it('keeps the auto-repair override, Run limit and Auto daily cap behind a closed Advanced fold', () => {
    const client = new QueryClient()
    render(
      <QueryClientProvider client={client}>
        <RepairCard op={operation} dims={[]} onRun={vi.fn()} onConfig={vi.fn()}
          onResume={vi.fn()} onOpenDim={vi.fn()} running={false} />
      </QueryClientProvider>,
    )
    const fold = screen.getByText('Advanced').closest('details')
    expect(fold).not.toBeNull()
    expect(fold).not.toHaveAttribute('open')
    expect(fold).toHaveTextContent('Follow Keep my data repaired')
    expect(fold).toHaveTextContent('Run limit')
    expect(fold).toHaveTextContent('Auto daily cap')
  })

  it('says what decides auto-repair: the master switch or an override of its own', () => {
    const client = new QueryClient()
    const { rerender } = render(
      <QueryClientProvider client={client}>
        <RepairCard op={{ ...operation, auto_enabled: true }} dims={[]} onRun={vi.fn()}
          onConfig={vi.fn()} onResume={vi.fn()} onOpenDim={vi.fn()} running={false} />
      </QueryClientProvider>,
    )
    expect(screen.getByText('(on)')).toBeInTheDocument()
    rerender(
      <QueryClientProvider client={client}>
        <RepairCard op={{ ...operation, auto_enabled: false, auto_override: false }} dims={[]}
          onRun={vi.fn()} onConfig={vi.fn()} onResume={vi.fn()} onOpenDim={vi.fn()} running={false} />
      </QueryClientProvider>,
    )
    expect(screen.getByText('(off for this repair)')).toBeInTheDocument()
  })
})
