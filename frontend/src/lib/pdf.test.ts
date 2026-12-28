import { describe, expect, it } from 'vitest'

import type { PaperPdfAttempt, PaperPdfStored } from '@/api/client'

import { buildReaderHref, parseHashRoute, parseReaderRoute } from './hashRoute'
import { attemptPlaces, describeAttempt, hasUnreachableAttempt, pdfChip, pdfSourceLabel } from './pdf'

describe('PDF reader route', () => {
  it('round-trips a paper id and is not a page', () => {
    const href = buildReaderHref('a b/c')
    expect(href).toBe('#/read?paper=a%20b%2Fc')
    expect(parseReaderRoute(href)).toEqual({ paperId: 'a b/c' })
    expect(parseHashRoute(href).found).toBe(false)
  })

  it('ignores other routes and a missing paper', () => {
    expect(parseReaderRoute('#/library?paper=x')).toBeNull()
    expect(parseReaderRoute('#/read')).toBeNull()
    expect(parseReaderRoute('#/read?paper=%20')).toBeNull()
  })
})

const stored = (over: Partial<PaperPdfStored> = {}): PaperPdfStored => ({
  filename: 'Doe 2020 - Title.pdf',
  sha256: 'x',
  bytes: 2_500_000,
  pages: 12,
  origin: 'fetched',
  verification: 'doi',
  source_id: 'unpaywall',
  source_plugin: 'open_access',
  source_url: null,
  version: 'publishedVersion',
  license: 'cc-by',
  stored_at: '2026-09-19T00:00:00',
  ...over,
})

describe('PDF vocabulary', () => {
  it('picks the chip by what the file proves', () => {
    expect(pdfChip(stored())).toEqual({ kind: 'pdf', label: 'PDF · 12 pp · 2.4 MB' })
    expect(pdfChip(stored({ verification: 'unverified', pages: null })).kind).toBe('pdf-unverified')
    expect(pdfChip(stored({ verification: 'mismatch' }))).toEqual({
      kind: 'pdf-mismatch',
      label: 'PDF names another paper',
    })
  })

  it('describes attempts in plain words', () => {
    const attempt = (outcome: string, detail: string | null = null): PaperPdfAttempt => ({
      source_id: 'unpaywall',
      outcome,
      http_status: null,
      detail,
      candidate_url: null,
      job_id: null,
      attempted_at: '',
    })
    expect(describeAttempt(attempt('no_candidate'))).toBe('Unpaywall: no copy listed')
    expect(describeAttempt(attempt('skipped', 'needs a contact email'))).toBe(
      'Unpaywall: needs a contact email',
    )
    expect(describeAttempt(attempt('skipped'))).toBe('Unpaywall: not set up')
    expect(pdfSourceLabel('pmc')).toBe('PubMed Central')
    expect(pdfSourceLabel(null)).toBe('your upload')

    // A source that tried several mirrors lists what each said; one place does not.
    const mirrors = attempt(
      'blocked',
      "repo-a.example: Sent to the site's home page — it does not have this paper; repo-b.example: Bot check page",
    )
    expect(attemptPlaces(mirrors)).toEqual([
      "repo-a.example: Sent to the site's home page — it does not have this paper",
      'repo-b.example: Bot check page',
    ])
    expect(attemptPlaces(attempt('not_pdf', 'Page advertises no PDF'))).toEqual([])
    expect(attemptPlaces(attempt('skipped', 'a; b'))).toEqual([])

    // An unreachable source at one place says why; with several places the
    // row keeps the plain word and each place's reason is listed under it.
    expect(
      describeAttempt(attempt('error', 'refused — the address is private or not allowed (an unusual port)')),
    ).toBe('Unpaywall: refused — the address is private or not allowed (an unusual port)')
    expect(describeAttempt(attempt('error'))).toBe('Unpaywall: unreachable')
    const twoPlaces = attempt('error', 'a.org: timed out; b.org: connection refused or dropped')
    expect(describeAttempt(twoPlaces)).toBe('Unpaywall: unreachable')
    expect(attemptPlaces(twoPlaces)).toEqual(['a.org: timed out', 'b.org: connection refused or dropped'])
    // A non-error miss keeps its plain word (the reason shows only for errors).
    expect(describeAttempt(attempt('not_pdf', 'Page advertises no PDF'))).toBe('Unpaywall: not a PDF')
    expect(hasUnreachableAttempt([attempt('no_candidate'), twoPlaces])).toBe(true)
    expect(hasUnreachableAttempt([attempt('no_candidate')])).toBe(false)
  })
})
