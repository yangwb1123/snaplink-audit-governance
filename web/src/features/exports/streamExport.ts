import { ApiError } from '../../api/client'
import { loadRuntimeConfig } from '../../config'

const exportMediaType = 'application/x-ndjson'

type SavePicker = (options: {
  suggestedName: string
  types: { description: string; accept: Record<string, string[]> }[]
}) => Promise<FileSystemFileHandle>

type SavePickerWindow = Window & { showSaveFilePicker?: SavePicker }

function savePickerWindow(): SavePickerWindow | undefined {
  if (typeof window === 'undefined') return undefined
  const candidate = window as SavePickerWindow
  if (typeof candidate.showSaveFilePicker !== 'function') return undefined
  try {
    const base = new URL(loadRuntimeConfig().auditApiBaseUrl, candidate.location.href)
    return base.origin !== 'null' && base.origin === candidate.location.origin ? candidate : undefined
  } catch {
    return undefined
  }
}

export function supportsStreamExport(): boolean {
  return savePickerWindow() !== undefined
}

function isAbortError(cause: unknown): boolean {
  return (cause instanceof Error || cause instanceof DOMException) && cause.name === 'AbortError'
}

function saveFailure(): Error {
  return new Error('保存导出文件失败，请重试')
}

function requireActiveDownload(signal: AbortSignal): void {
  if (signal.aborted) throw saveFailure()
}

function exportLength(response: Response): number {
  // Cross-origin responses can conceal Content-Encoding from the caller.
  // The download route delivers a complete, raw NDJSON response.
  if (response.status !== 200 || (response.type !== 'basic' && response.type !== 'default')) throw saveFailure()
  const mediaType = response.headers.get('Content-Type')?.split(';', 1)[0].trim().toLowerCase()
  const encoding = response.headers.get('Content-Encoding')?.trim().toLowerCase()
  const declared = response.headers.get('Content-Length')
  if (mediaType !== exportMediaType || (encoding !== undefined && encoding !== 'identity') ||
      declared === null || !/^(0|[1-9][0-9]*)$/.test(declared)) throw saveFailure()
  const length = Number(declared)
  if (!Number.isSafeInteger(length)) throw saveFailure()
  return length
}

// Called directly from the user's click so the native picker can consume the
// gesture before an API request or any other asynchronous work starts.
export async function saveStreamExport(
  filename: string,
  source: () => Promise<Response>,
  signal: AbortSignal,
): Promise<'saved' | 'cancelled'> {
  if (signal.aborted) return 'cancelled'
  const browser = savePickerWindow()
  if (!browser?.showSaveFilePicker) throw saveFailure()
  let file: FileSystemFileHandle
  try {
    file = await browser.showSaveFilePicker({
      suggestedName: filename,
      types: [{ description: 'JSONL', accept: { [exportMediaType]: ['.jsonl'] } }],
    })
  } catch (cause) {
    if (signal.aborted || isAbortError(cause)) return 'cancelled'
    throw saveFailure()
  }
  if (signal.aborted) return 'cancelled'

  let response: Response
  try {
    response = await source()
  } catch (cause) {
    if (signal.aborted || isAbortError(cause)) return 'cancelled'
    if (cause instanceof ApiError) throw cause
    throw saveFailure()
  }
  return writeExportResponse(file, response, signal)
}

async function writeExportResponse(
  file: FileSystemFileHandle,
  response: Response,
  signal: AbortSignal,
): Promise<'saved' | 'cancelled'> {
  let reader: ReadableStreamDefaultReader<Uint8Array<ArrayBuffer>> | undefined
  let writable: FileSystemWritableFileStream | undefined
  let discarded: Promise<unknown> | undefined
  let committed = false
  const discard = () => discarded ??= Promise.allSettled([
    Promise.resolve().then(() => reader?.cancel()),
    Promise.resolve().then(() => writable?.abort()),
  ])
  const onAbort = () => { void discard() }

  try {
    reader = response.body?.getReader()
    requireActiveDownload(signal)
    if (!reader) throw saveFailure()
    const expected = exportLength(response)
    // The browser writes to a temporary file until close commits the save.
    writable = await file.createWritable()
    requireActiveDownload(signal)
    signal.addEventListener('abort', onAbort, { once: true })
    let received = 0
    for (;;) {
      requireActiveDownload(signal)
      const chunk = await reader.read()
      requireActiveDownload(signal)
      if (chunk.done) break
      const chunkBytes = chunk.value.byteLength
      if (chunkBytes > expected - received) throw saveFailure()
      await writable.write(chunk.value)
      requireActiveDownload(signal)
      received += chunkBytes
    }
    if (received !== expected) throw saveFailure()
    requireActiveDownload(signal)
    await writable.close()
    committed = true
    return signal.aborted ? 'cancelled' : 'saved'
  } catch {
    if (signal.aborted) return 'cancelled'
    throw saveFailure()
  } finally {
    signal.removeEventListener('abort', onAbort)
    if (!committed) await discard()
    reader?.releaseLock()
  }
}
