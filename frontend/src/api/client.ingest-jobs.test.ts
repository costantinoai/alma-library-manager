/** Find & add save and the capture retry are background jobs (ledger 116 step 5).
 *
 * The POST answers with the job envelope; the client function waits for the
 * job and resolves with its result, so every caller's pending state covers the
 * whole job and a failed job rejects with its reason. Only `fetch` is stubbed:
 * the real request / waitForJob code runs.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { applyCaptureMessageAction, isStillRunning, onlineImportSave } from './client'

type Route = (url: string, init?: RequestInit) => unknown

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
}

let calls: Array<{ method: string; url: string }>

function serve(routes: Record<string, Route>) {
  vi.stubGlobal('fetch', vi.fn(async (input: string, init?: RequestInit) => {
    const url = String(input)
    const method = (init?.method ?? 'GET').toUpperCase()
    calls.push({ method, url })
    const key = Object.keys(routes).find((k) => `${method} ${url}`.includes(k))
    if (!key) return json({ detail: `unrouted ${method} ${url}` }, 404)
    return json(routes[key](url, init))
  }))
}

const ENVELOPE = { status: 'queued', job_id: 'job_1', operation_key: 'imports.online_save:paper:x' }
const SAVED = { paper_id: 'p1', action: 'add', rating: 3, status: 'library', match_source: 'doi', added_from: 'online_search', title: 'A paper' }

beforeEach(() => { calls = [] })
afterEach(() => { vi.unstubAllGlobals() })

describe('onlineImportSave', () => {
  it('waits for the save job and returns the saved row from its result', async () => {
    serve({
      'POST /api/v1/library/import/search/save': () => ENVELOPE,
      'GET /api/v1/activity/job_1': () => ({ job_id: 'job_1', status: 'completed', result: SAVED }),
    })

    await expect(onlineImportSave({ action: 'add', doi: '10.1/x' })).resolves.toEqual(SAVED)
    expect(calls.map((c) => c.method)).toEqual(['POST', 'GET'])
  })

  it('rejects with the job error when the save fails', async () => {
    serve({
      'POST /api/v1/library/import/search/save': () => ENVELOPE,
      'GET /api/v1/activity/job_1': () => ({ job_id: 'job_1', status: 'failed', error: 'Could not resolve the paper' }),
    })

    await expect(onlineImportSave({ action: 'add', doi: '10.1/x' })).rejects.toThrow('Could not resolve the paper')
  })
})

describe('applyCaptureMessageAction', () => {
  it('waits for the retry job and returns its outcome', async () => {
    const outcome = { id: 'm1', action: 'retry', outcome: 'resolved', paper_id: 'p1', title: 'A paper', error: null }
    serve({
      'POST /api/v1/inbox/messages/m1/action': () => ({ ...ENVELOPE, operation_key: 'inbox.capture.retry:m1' }),
      'GET /api/v1/activity/job_1': () => ({ job_id: 'job_1', status: 'completed', result: outcome }),
    })

    await expect(
      applyCaptureMessageAction('m1', { action: 'retry', replacement_link: 'https://doi.org/10.1234/abc' }),
    ).resolves.toEqual(outcome)
  })

  it('answers an archive at once, without polling a job', async () => {
    serve({ 'POST /api/v1/inbox/messages/m1/action': () => ({ action: 'archive', status: 'archived' }) })

    await expect(applyCaptureMessageAction('m1', { action: 'archive' })).resolves.toEqual({ action: 'archive', status: 'archived' })
    expect(calls).toHaveLength(1)
  })
})

/** Review 117 #5: a wait that runs out is not a failure. The job keeps running
 *  and may still save, so the caller gets a "still running" outcome naming the
 *  job, never a rejection the UI would show as "Could not save". */
describe('a wait that runs out', () => {
  beforeEach(() => { vi.useFakeTimers() })
  afterEach(() => { vi.useRealTimers() })

  it('resolves the save with a still-running outcome', async () => {
    serve({
      'POST /api/v1/library/import/search/save': () => ENVELOPE,
      'GET /api/v1/activity/job_1': () => ({ job_id: 'job_1', status: 'running' }),
    })
    const pending = onlineImportSave({ action: 'add', doi: '10.1/x' })
    await vi.advanceTimersByTimeAsync(200_000)
    const outcome = await pending
    expect(isStillRunning(outcome)).toBe(true)
    expect(outcome).toMatchObject({ still_running: true, job_id: 'job_1' })
  })

  it('resolves the capture retry with a still-running outcome', async () => {
    serve({
      'POST /api/v1/inbox/messages/m1/action': () => ENVELOPE,
      'GET /api/v1/activity/job_1': () => ({ job_id: 'job_1', status: 'queued' }),
    })
    const pending = applyCaptureMessageAction('m1', { action: 'retry', replacement_link: 'https://doi.org/10.1/x' })
    await vi.advanceTimersByTimeAsync(200_000)
    expect(isStillRunning(await pending)).toBe(true)
  })
})
