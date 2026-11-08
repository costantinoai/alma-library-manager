import type { QueryClient } from '@tanstack/react-query'

import { ApiError, JobWaitTimeout, getApiErrorMessage } from '@/api/client'
import { errorToast, toast } from '@/hooks/useToast'
import { invalidateAfterAuthorChange } from '@/lib/queryHelpers'

/**
 * A failed author action says why, and when the server refused it the list is
 * refetched: another tab or a finished job may have changed the row, and what
 * the user sees should catch up rather than offer the same dead button again.
 *
 * A wait that ran out is not a failure: the background lookup keeps running
 * and may still succeed, so the toast says it is still running and where its
 * result will show.
 */
export function authorActionFailed(qc: QueryClient, title: string, err: unknown): void {
  if (err instanceof JobWaitTimeout) {
    toast({
      title: 'Lookup still running',
      description: 'This is taking longer than usual. It keeps running; its result will show in Activity.',
    })
    return
  }
  errorToast(title, getApiErrorMessage(err))
  if (err instanceof ApiError && err.status >= 400 && err.status < 500) {
    void invalidateAfterAuthorChange(qc)
  }
}
