import { QueryClient } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { JobWaitTimeout } from '@/api/client'
import { errorToast, toast } from '@/hooks/useToast'
import { authorActionFailed } from './authorActions'

vi.mock('@/hooks/useToast', () => ({ toast: vi.fn(), errorToast: vi.fn() }))

beforeEach(() => vi.clearAllMocks())

describe('authorActionFailed', () => {
  // Release audit F18: after 180 s the wait gave up and the UI said "Could not
  // follow author: Timeout waiting for job …" while the lookup went on and
  // could still succeed.
  it('says a lookup that outlasted the wait is still running, not that it failed', () => {
    authorActionFailed(new QueryClient(), 'Could not follow author', new JobWaitTimeout('author_follow_1'))

    expect(errorToast).not.toHaveBeenCalled()
    expect(toast).toHaveBeenCalledTimes(1)
    const shown = vi.mocked(toast).mock.calls[0][0] as { title: string; description: string }
    expect(shown.title).toMatch(/still running/i)
    expect(shown.description).toMatch(/Activity/)
  })

  it('still reports a real failure as one', () => {
    authorActionFailed(new QueryClient(), 'Could not follow author', new Error('OpenAlex returned 503'))

    expect(errorToast).toHaveBeenCalledWith('Could not follow author', 'OpenAlex returned 503')
    expect(toast).not.toHaveBeenCalled()
  })
})
