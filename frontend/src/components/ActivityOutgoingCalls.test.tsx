import { fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, expect, it, vi } from 'vitest'

import { api } from '@/api/client'
import { ActivityOutgoingCalls } from './ActivityOutgoingCalls'

const SUMMARY = [
  { source: 'openalex', calls: 2, failed: 1, retries: 0, rate_limited: 0, key_sent: 2, key_rejected: 1, total_ms: 90, response_bytes: 300 },
  { source: 'semantic_scholar', calls: 1, failed: 0, retries: 0, rate_limited: 0, key_sent: 1, key_rejected: 0, total_ms: 40, response_bytes: 120 },
]
const CALLS = [
  {
    id: 1, at: '2026-11-08T10:00:00', source: 'openalex', method: 'GET', host: 'api.openalex.org',
    endpoint: '/works?filter=author.id%3AA1', attempt: 1, status: 403, error: 'HTTP 403', latency_ms: 50,
    response_bytes: 200, retry_after: null, key_sent: true, key_accepted: false,
    excerpt: 'Invalid or missing API key: [REDACTED]',
  },
  {
    id: 2, at: '2026-11-08T10:00:01', source: 'semantic_scholar', method: 'GET', host: 'api.semanticscholar.org',
    endpoint: '/graph/v1/paper/x', attempt: 2, status: 200, error: null, latency_ms: 40,
    response_bytes: 120, retry_after: null, key_sent: true, key_accepted: true, excerpt: null,
  },
]

let summary: unknown[] = SUMMARY

beforeEach(() => {
  summary = SUMMARY
  vi.spyOn(api, 'get').mockImplementation(async (path: string) =>
    (path.includes('/calls/summary') ? summary : CALLS) as never,
  )
})

function renderSection() {
  return render(
    <QueryClientProvider client={new QueryClient()}>
      <ActivityOutgoingCalls jobId="job-1" active={false} />
    </QueryClientProvider>,
  )
}

it('shows the per-source counts closed, and every attempt once opened', async () => {
  renderSection()
  expect(await screen.findByText('Outgoing calls')).toBeInTheDocument()
  expect(screen.getByText('1 failed')).toBeInTheDocument()
  expect(screen.getByText('1 key refused')).toBeInTheDocument()

  fireEvent.click(screen.getByText('Outgoing calls'))
  expect(await screen.findByText('key refused')).toBeInTheDocument()
  expect(screen.getByText('key accepted')).toBeInTheDocument()
  expect(screen.getByText('attempt 2')).toBeInTheDocument()
  expect(screen.getByText('Invalid or missing API key: [REDACTED]')).toBeInTheDocument()
  expect(screen.getByText(/api\.openalex\.org\/works\?filter/)).toBeInTheDocument()
})

it('is absent for an operation that made no outgoing call', async () => {
  summary = []
  const { container } = renderSection()
  await vi.waitFor(() => expect(api.get).toHaveBeenCalled())
  expect(container).toBeEmptyDOMElement()
})
