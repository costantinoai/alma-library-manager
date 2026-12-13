import { useCallback, useEffect, useRef } from 'react'

const VISIBILITY_THRESHOLD = 0.5
const VISIBILITY_DWELL_MS = 500
const BATCH_DELAY_MS = 250

/**
 * The one owner of "a card was seen", for every surface (Discovery, Feed).
 *
 * A card counts once it has been at least half visible for 500 ms; nothing is
 * inferred from rendering. Each card is recorded once, in batches, and a
 * failed batch is retried. `record` sends a batch to the surface's endpoint;
 * the returned callback is a card's ref: `(element, itemId, item)`, where
 * `item` is the payload that surface records for it.
 */
export function useImpressions<T>(record: (items: T[]) => Promise<unknown>) {
  const recordRef = useRef(record)
  recordRef.current = record
  const observerRef = useRef<IntersectionObserver | null>(null)
  const metadataRef = useRef(new WeakMap<Element, { itemId: string; item: T }>())
  const elementsByIdRef = useRef(new Map<string, Element>())
  const dwellTimersRef = useRef(new Map<Element, number>())
  const observedIdsRef = useRef(new Set<string>())
  const pendingRef = useRef(new Map<string, T>())
  const flushTimerRef = useRef<number | null>(null)
  const flushRef = useRef<() => void>(() => undefined)
  const activeRef = useRef(true)

  const flush = useCallback(() => {
    if (flushTimerRef.current != null) {
      window.clearTimeout(flushTimerRef.current)
      flushTimerRef.current = null
    }
    const batch = Array.from(pendingRef.current.entries())
    if (batch.length === 0) return
    pendingRef.current.clear()
    void recordRef.current(batch.map(([, item]) => item)).catch(() => {
      batch.forEach(([itemId, item]) => pendingRef.current.set(itemId, item))
      if (activeRef.current && flushTimerRef.current == null) {
        flushTimerRef.current = window.setTimeout(
          () => flushRef.current(),
          1_000,
        )
      }
    })
  }, [])
  flushRef.current = flush

  const enqueue = useCallback((itemId: string, item: T) => {
    if (observedIdsRef.current.has(itemId)) return
    observedIdsRef.current.add(itemId)
    pendingRef.current.set(itemId, item)
    if (flushTimerRef.current == null) {
      flushTimerRef.current = window.setTimeout(flush, BATCH_DELAY_MS)
    }
  }, [flush])

  useEffect(() => {
    activeRef.current = true
    const dwellTimers = dwellTimersRef.current
    const observer = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          const metadata = metadataRef.current.get(entry.target)
          if (!metadata) return
          if (entry.isIntersecting && entry.intersectionRatio >= VISIBILITY_THRESHOLD) {
            if (dwellTimers.has(entry.target)) return
            const timer = window.setTimeout(() => {
              dwellTimers.delete(entry.target)
              const current = metadataRef.current.get(entry.target) ?? metadata
              enqueue(current.itemId, current.item)
              observer.unobserve(entry.target)
            }, VISIBILITY_DWELL_MS)
            dwellTimers.set(entry.target, timer)
          } else {
            const timer = dwellTimers.get(entry.target)
            if (timer != null) window.clearTimeout(timer)
            dwellTimers.delete(entry.target)
          }
        })
      },
      { threshold: VISIBILITY_THRESHOLD },
    )
    observerRef.current = observer
    elementsByIdRef.current.forEach((element) => observer.observe(element))
    return () => {
      activeRef.current = false
      observer.disconnect()
      observerRef.current = null
      dwellTimers.forEach((timer) => window.clearTimeout(timer))
      dwellTimers.clear()
      flush()
    }
  }, [enqueue, flush])

  return useCallback((element: Element | null, itemId: string, item: T) => {
    const previous = elementsByIdRef.current.get(itemId)
    if (previous && previous !== element) {
      observerRef.current?.unobserve(previous)
      const timer = dwellTimersRef.current.get(previous)
      if (timer != null) window.clearTimeout(timer)
      dwellTimersRef.current.delete(previous)
      metadataRef.current.delete(previous)
      elementsByIdRef.current.delete(itemId)
    }
    if (!element || observedIdsRef.current.has(itemId)) return
    elementsByIdRef.current.set(itemId, element)
    metadataRef.current.set(element, { itemId, item })
    observerRef.current?.observe(element)
  }, [])
}
