import { renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { useImpressions } from '@/hooks/useImpressions'

type Callback = (entries: Array<Partial<IntersectionObserverEntry>>) => void

let callback: Callback | null = null

class FakeObserver {
  constructor(cb: Callback) {
    callback = cb
  }
  observe = vi.fn()
  unobserve = vi.fn()
  disconnect = vi.fn()
}

function show(target: Element, ratio: number) {
  callback?.([{ target, isIntersecting: ratio > 0, intersectionRatio: ratio }])
}

describe('useImpressions', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.stubGlobal('IntersectionObserver', FakeObserver)
  })
  afterEach(() => {
    vi.useRealTimers()
    vi.unstubAllGlobals()
    callback = null
  })

  it('records a card once, after it was half visible for 500 ms, with its own payload', async () => {
    const record = vi.fn(async () => ({}))
    const { result } = renderHook(() => useImpressions<{ feed_item_id: string; position: number }>(record))
    const card = document.createElement('div')
    result.current(card, 'f1', { feed_item_id: 'f1', position: 3 })

    show(card, 0.6)
    vi.advanceTimersByTime(499)
    expect(record).not.toHaveBeenCalled()
    vi.advanceTimersByTime(1 + 250)
    expect(record).toHaveBeenCalledTimes(1)
    expect(record).toHaveBeenCalledWith([{ feed_item_id: 'f1', position: 3 }])

    // Seen once is seen: no second record for the same card.
    result.current(card, 'f1', { feed_item_id: 'f1', position: 3 })
    show(card, 1)
    vi.advanceTimersByTime(1_000)
    expect(record).toHaveBeenCalledTimes(1)
  })

  it('does not record a card that left the screen before 500 ms', () => {
    const record = vi.fn(async () => ({}))
    const { result } = renderHook(() => useImpressions<{ id: string }>(record))
    const card = document.createElement('div')
    result.current(card, 'r1', { id: 'r1' })

    show(card, 0.6)
    vi.advanceTimersByTime(300)
    show(card, 0)
    vi.advanceTimersByTime(2_000)
    expect(record).not.toHaveBeenCalled()
  })
})
