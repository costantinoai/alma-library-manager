import { useState } from 'react'
import { AlertCircle, CheckCircle, Loader2, Upload } from 'lucide-react'

import { CollectionNameField } from '@/components/shared/CollectionNameField'
import { FileDropZone } from '@/components/shared/FileDropZone'
import { Alert } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { DialogFooter } from '@/components/ui/dialog'
import { StatusBadge } from '@/components/ui/status-badge'
import { Textarea } from '@/components/ui/textarea'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import {
  type IdentifierImportAction,
  type IdentifierImportResult,
  type RejectedIdentifierLine,
  getApiErrorMessage,
  importIdentifierText,
  isStillRunning,
  waitForActionJob,
} from '@/api/client'

const ACTIONS: { value: IdentifierImportAction; label: string }[] = [
  { value: 'add', label: 'Add' },
  { value: 'like', label: 'Like' },
  { value: 'love', label: 'Love' },
  { value: 'track', label: 'Track' },
]

/**
 * Import by identifier: paste a list, or upload a .txt file, with one DOI,
 * arXiv id or OpenAlex work id per line. The server reads the lines (one
 * owner), returns the lines it refused, and runs ONE background job; this tab
 * waits on that job and shows its per-identifier outcome.
 */
export function IdentifierImportTab({ onImportComplete }: { onImportComplete?: () => void }) {
  const [mode, setMode] = useState<'text' | 'file'>('text')
  const [text, setText] = useState('')
  const [file, setFile] = useState<File | null>(null)
  const [action, setAction] = useState<IdentifierImportAction>('add')
  const [readingList, setReadingList] = useState(false)
  const [collectionName, setCollectionName] = useState('')
  const [running, setRunning] = useState(false)
  const [progress, setProgress] = useState<string | null>(null)
  const [rejected, setRejected] = useState<RejectedIdentifierLine[]>([])
  const [result, setResult] = useState<IdentifierImportResult | null>(null)
  const [stillRunning, setStillRunning] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const handleImport = async () => {
    setError(null)
    setResult(null)
    setRejected([])
    setStillRunning(null)
    const content = mode === 'file' ? (file ? await file.text() : '') : text
    if (!content.trim()) {
      setError(mode === 'file' ? 'Please select a .txt file' : 'Please paste at least one identifier')
      return
    }
    setRunning(true)
    try {
      const envelope = await importIdentifierText(content, {
        action,
        collection_name: collectionName.trim() || undefined,
        reading_status: readingList ? 'reading' : null,
      })
      setRejected(envelope.rejected)
      setProgress(`Importing ${envelope.total} identifiers…`)
      const outcome = await waitForActionJob<IdentifierImportResult>(envelope.job_id, {
        intervalMs: 1_000,
        timeoutMs: 600_000,
        onProgress: (st) => {
          if (st.total) setProgress(`${st.processed ?? 0} of ${st.total} identifiers…`)
        },
      })
      if (isStillRunning(outcome)) setStillRunning(outcome.message)
      else setResult(outcome)
      onImportComplete?.()
    } catch (err) {
      setError(getApiErrorMessage(err))
    } finally {
      setRunning(false)
      setProgress(null)
    }
  }

  const problems = result?.outcomes.filter((o) => o.outcome === 'not_resolved' || o.outcome === 'failed') ?? []

  return (
    <div className="space-y-4">
      <ToggleGroup
        type="single"
        value={mode}
        onValueChange={(v) => v && setMode(v as 'text' | 'file')}
        aria-label="Identifier source"
        className="justify-start"
      >
        <ToggleGroupItem value="text" variant="outline">Paste identifiers</ToggleGroupItem>
        <ToggleGroupItem value="file" variant="outline">Upload .txt</ToggleGroupItem>
      </ToggleGroup>

      {mode === 'file' ? (
        <FileDropZone
          accept=".txt,text/plain"
          isAccepted={(f) => f.name.toLowerCase().endsWith('.txt') || f.type === 'text/plain'}
          onFiles={([selected]) => setFile(selected)}
          onRejected={setError}
          rejectMessage="Please drop a .txt file"
          prompt="Drop a .txt file here or click to browse"
          hint="One DOI, arXiv id or OpenAlex work id per line; # starts a comment"
          file={file}
          onClear={() => setFile(null)}
        />
      ) : (
        <Textarea
          aria-label="Identifiers, one per line"
          className="h-48 resize-y font-mono"
          value={text}
          onChange={(e) => setText(e.target.value)}
          placeholder={'# one per line\n10.1038/s41586-020-2649-2\nhttps://doi.org/10.1126/science.aax2342\narXiv:1706.03762\nW2741809807'}
        />
      )}

      <div className="flex flex-wrap items-center gap-3">
        <ToggleGroup
          type="single"
          value={action}
          onValueChange={(v) => v && setAction(v as IdentifierImportAction)}
          aria-label="Action for every paper"
          className="justify-start"
        >
          {ACTIONS.map((a) => (
            <ToggleGroupItem key={a.value} value={a.value} variant="outline">{a.label}</ToggleGroupItem>
          ))}
        </ToggleGroup>
        <ToggleGroup
          type="single"
          value={readingList ? 'reading' : 'none'}
          onValueChange={(v) => v && setReadingList(v === 'reading')}
          aria-label="Reading list"
          className="justify-start"
        >
          <ToggleGroupItem value="none" variant="outline">Not on reading list</ToggleGroupItem>
          <ToggleGroupItem value="reading" variant="outline">Reading list</ToggleGroupItem>
        </ToggleGroup>
      </div>

      <CollectionNameField id="identifier-collection-name" value={collectionName} onChange={setCollectionName} />

      {error && (
        <Alert variant="negative" layout="row" className="px-4">
          <AlertCircle className="h-4 w-4 text-critical-500" />
          <span className="text-sm text-critical-700">{error}</span>
        </Alert>
      )}

      {rejected.length > 0 && (
        <Alert variant="warning" className="px-4">
          <AlertCircle className="h-4 w-4" />
          <div className="text-sm">
            <p className="font-medium">
              {rejected.length} line{rejected.length === 1 ? ' was' : 's were'} not read as an identifier
            </p>
            <ul className="mt-1 max-h-32 space-y-0.5 overflow-y-auto text-xs">
              {rejected.map((r) => (
                <li key={r.line}>
                  Line {r.line}: <span className="font-mono">{r.text}</span> ({r.reason})
                </li>
              ))}
            </ul>
          </div>
        </Alert>
      )}

      {progress && (
        <div className="flex items-center gap-2 text-sm text-slate-600" data-testid="identifier-import-progress">
          <Loader2 className="h-4 w-4 animate-spin text-alma-600" />
          {progress}
        </div>
      )}

      {stillRunning && (
        <p className="text-sm text-slate-600">{stillRunning}</p>
      )}

      {result && (
        <div className="rounded-card border border-accent-edge bg-accent-soft p-4" data-testid="identifier-import-result">
          <div className="mb-2 flex flex-wrap items-center gap-2">
            <CheckCircle className="h-5 w-5 text-alma-700" />
            <span className="font-medium text-alma-900">Import finished</span>
            <StatusBadge tone="positive">{result.counts.imported} imported</StatusBadge>
            <StatusBadge tone="neutral">{result.counts.already_in_library} already in Library</StatusBadge>
            {result.counts.not_resolved > 0 && (
              <StatusBadge tone="warning">{result.counts.not_resolved} not resolved</StatusBadge>
            )}
            {result.counts.failed > 0 && (
              <StatusBadge tone="negative">{result.counts.failed} failed</StatusBadge>
            )}
          </div>
          {problems.length > 0 && (
            <ul className="max-h-40 space-y-0.5 overflow-y-auto text-xs text-slate-700">
              {problems.map((o) => (
                <li key={o.value}>
                  <span className="font-mono">{o.text}</span>: {o.reason}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      <DialogFooter>
        <Button onClick={handleImport} disabled={running}>
          {running ? (
            <>
              <Loader2 className="mr-2 h-4 w-4 animate-spin" />
              Importing...
            </>
          ) : (
            <>
              <Upload className="mr-2 h-4 w-4" />
              Import identifiers
            </>
          )}
        </Button>
      </DialogFooter>
    </div>
  )
}
