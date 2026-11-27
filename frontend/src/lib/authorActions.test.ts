import { QueryClient } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { JobWaitTimeout } from '@/api/client'
import { errorToast, stillRunningToast } from '@/hooks/useToast'
import { authorActionFailed } from './authorActions'

vi.mock('@/hooks/useToast', () => ({ stillRunningToast: vi.fn(), errorToast: vi.fn() }))

beforeEach(() => vi.clearAllMocks())

describe('authorActionFailed', () => {
  // Release audit F18: after 180 s the wait gave up and the UI said "Could not
  // follow author: Timeout waiting for job …" while the lookup went on and
  // could still succeed.
  it('says a lookup that outlasted the wait is still running, not that it failed', () => {
    authorActionFailed(new QueryClient(), 'Could not follow author', new JobWaitTimeout('author_follow_1'))

    expect(errorToast).not.toHaveBeenCalled()
    // The one still-running toast (it names Activity) — no local copy of its text.
    expect(stillRunningToast).toHaveBeenCalledWith('Lookup still running')
  })

  it('still reports a real failure as one', () => {
    authorActionFailed(new QueryClient(), 'Could not follow author', new Error('OpenAlex returned 503'))

    expect(errorToast).toHaveBeenCalledWith('Could not follow author', 'OpenAlex returned 503')
    expect(stillRunningToast).not.toHaveBeenCalled()
  })
})
