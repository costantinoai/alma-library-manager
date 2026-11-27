import { describe, it, expect } from 'vitest'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join, relative, sep } from 'node:path'

/**
 * reading-list-toggle-guard — every card surface puts a paper on the reading
 * list (or takes it off) through ONE owner, `useReadingListToggle` in
 * `hooks/usePaperUndo.ts`. Feed and Home each grew their own copy of the
 * mutation, toast and Undo; a third copy would drift (Home's copy would not
 * refresh the brief, Feed's would). Discovery is the one exception: its Queue
 * is a recommendation action (`recAction(..., 'read')`), which also stamps the
 * recommendation, so it stays on its own route.
 */
const ROOT = join(process.cwd(), 'src')
const ALLOWED = new Set(['hooks/usePaperUndo.ts', 'pages/DiscoveryPage.tsx'])

function walk(dir: string, acc: string[] = []): string[] {
  for (const entry of readdirSync(dir)) {
    const full = join(dir, entry)
    if (statSync(full).isDirectory()) walk(full, acc)
    else if (/\.(ts|tsx)$/.test(full) && !/\.test\.tsx?$/.test(full)) acc.push(full)
  }
  return acc
}

describe('reading-list-toggle-guard', () => {
  it('only the shared hook toggles the reading list and announces it', () => {
    const offenders: string[] = []
    for (const file of walk(ROOT)) {
      const rel = relative(ROOT, file).split(sep).join('/')
      if (ALLOWED.has(rel)) continue
      readFileSync(file, 'utf8')
        .split('\n')
        .forEach((line, i) => {
          if (/'Added to reading list'|nextQueued \? 'reading'/.test(line)) offenders.push(`${rel}:${i + 1}`)
        })
    }
    expect(offenders, `use useReadingListToggle: ${offenders.join(', ')}`).toEqual([])
  })
})
