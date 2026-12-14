import { afterEach, describe, expect, it, vi } from 'vitest'
import { saveStreamExport, supportsStreamExport } from './streamExport'

const filename = 'export-fixture.jsonl'

function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>((done) => { resolve = done })
  return { promise, resolve }
}

function nativeWriter() {
  return {
    write: vi.fn((_chunk: Uint8Array) => Promise.resolve()),
    close: vi.fn(() => Promise.resolve()),
    abort: vi.fn(() => Promise.resolve()),
  }
}

function stubPicker(pick: () => Promise<unknown>, auditApiBaseUrl = '/audit-api') {
  const picker = vi.fn(pick)
  vi.stubGlobal('showSaveFilePicker', picker)
  vi.stubGlobal('isSecureContext', true)
  vi.stubGlobal('window', {
    showSaveFilePicker: picker,
    isSecureContext: true,
    location: new URL('https://console.example.test/'),
    __AUDIT_GOVERNANCE_CONFIG__: { auditApiBaseUrl },
  })
  return picker
}

function nativeSaveFixture() {
  const writer = nativeWriter()
  const createWritable = vi.fn(async () => writer)
  const picker = stubPicker(async () => ({ createWritable }))
  return { writer, createWritable, picker }
}

function streamOf(...chunks: Uint8Array[]) {
  const pull = vi.fn((controller: ReadableStreamDefaultController<Uint8Array>) => {
    const chunk = chunks.shift()
    if (chunk === undefined) controller.close()
    else controller.enqueue(chunk)
  })
  const cancel = vi.fn()
  return { body: new ReadableStream({ pull, cancel }, { highWaterMark: 0 }), pull, cancel }
}

function responseWith(body: ReadableStream<Uint8Array>, headers: HeadersInit, status = 200) {
  const values = new Headers(headers)
  if (!values.has('Content-Type')) values.set('Content-Type', 'application/x-ndjson')
  return new Response(body, { status, headers: values })
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
})

describe('native streaming export', () => {
  it('offers the native path only for the same-origin audit API', () => {
    stubPicker(async () => ({}))
    expect(supportsStreamExport()).toBe(true)
    stubPicker(async () => ({}), 'https://audit.example.test/api')
    expect(supportsStreamExport()).toBe(false)
  })

  it('opens the picker synchronously before fetching and writes ordered chunks with backpressure', async () => {
    const fileSelection = deferred<{ createWritable: () => Promise<ReturnType<typeof nativeWriter>> }>()
    const picker = stubPicker(() => fileSelection.promise)
    const first = Uint8Array.of(0, 250)
    const second = Uint8Array.of(10, 13, 255)
    const { body, pull } = streamOf(first, second)
    const response = responseWith(body, { 'Content-Length': '5' })
    const blob = vi.spyOn(response, 'blob').mockRejectedValue(new Error('Blob would buffer the export'))
    const arrayBuffer = vi.spyOn(response, 'arrayBuffer').mockRejectedValue(new Error('arrayBuffer would buffer the export'))
    const source = vi.fn(async () => response)
    const writer = nativeWriter()
    const firstWrite = deferred<void>()
    writer.write.mockImplementationOnce(() => firstWrite.promise)
    const createWritable = vi.fn(async () => writer)

    const saved = saveStreamExport(filename, source, new AbortController().signal)
    expect(picker).toHaveBeenCalledOnce()
    expect(picker).toHaveBeenCalledWith(expect.objectContaining({ suggestedName: filename }))
    expect(source).not.toHaveBeenCalled()
    fileSelection.resolve({ createWritable })
    await vi.waitFor(() => expect(writer.write).toHaveBeenCalledOnce())
    expect(source).toHaveBeenCalledOnce()
    expect(pull).toHaveBeenCalledOnce()
    expect(writer.close).not.toHaveBeenCalled()
    firstWrite.resolve(undefined)

    await expect(saved).resolves.toBe('saved')
    expect(writer.write.mock.calls).toEqual([[first], [second]])
    expect(writer.close).toHaveBeenCalledOnce()
    expect(writer.abort).not.toHaveBeenCalled()
    expect(blob).not.toHaveBeenCalled()
    expect(arrayBuffer).not.toHaveBeenCalled()
    expect(body.locked).toBe(false)
  })

  it('does not request export bytes when the user dismisses the picker', async () => {
    const picker = stubPicker(async () => { throw new DOMException('Picker dismissed', 'AbortError') })
    const source = vi.fn<() => Promise<Response>>()
    await expect(saveStreamExport(filename, source, new AbortController().signal)).resolves.toBe('cancelled')
    expect(picker).toHaveBeenCalledOnce()
    expect(source).not.toHaveBeenCalled()
  })

  it('does not use a file picked after the session changes', async () => {
    const writer = nativeWriter()
    const createWritable = vi.fn(async () => writer)
    const selection = deferred<{ createWritable: typeof createWritable }>()
    stubPicker(() => selection.promise)
    const source = vi.fn<() => Promise<Response>>()
    const controller = new AbortController()
    const result = saveStreamExport(filename, source, controller.signal)
    controller.abort()
    selection.resolve({ createWritable })
    await expect(result).resolves.toBe('cancelled')
    expect(source).not.toHaveBeenCalled()
    expect(createWritable).not.toHaveBeenCalled()
  })

  it('closes an empty save only after consuming an exact empty response', async () => {
    const { writer } = nativeSaveFixture()
    const { body, pull } = streamOf()
    await expect(saveStreamExport(filename, async () => responseWith(body, { 'Content-Length': '0' }), new AbortController().signal)).resolves.toBe('saved')
    expect(pull).toHaveBeenCalledOnce()
    expect(writer.write).not.toHaveBeenCalled()
    expect(writer.close).toHaveBeenCalledOnce()
    expect(writer.abort).not.toHaveBeenCalled()
  })

  it.each([
    { name: 'truncated response', declared: '3', actual: 2, written: 1 },
    { name: 'extra response bytes', declared: '1', actual: 2, written: 0 },
  ])('aborts the writer when the $name disagrees with Content-Length', async ({ declared, actual, written }) => {
    const { writer } = nativeSaveFixture()
    const { body } = streamOf(new Uint8Array(actual))
    await expect(saveStreamExport(filename, async () => responseWith(body, { 'Content-Length': declared }), new AbortController().signal)).rejects.toThrow()
    expect(writer.write).toHaveBeenCalledTimes(written)
    expect(writer.abort).toHaveBeenCalledOnce()
    expect(writer.close).not.toHaveBeenCalled()
    expect(body.locked).toBe(false)
  })

  it.each<{ name: string; headers: HeadersInit; status: number }>([
    { name: 'absent Content-Length', headers: {}, status: 200 },
    { name: 'fractional Content-Length', headers: { 'Content-Length': '1.5' }, status: 200 },
    { name: 'unsafe Content-Length', headers: { 'Content-Length': '9007199254740992' }, status: 200 },
    { name: 'repeated Content-Length', headers: { 'Content-Length': '1, 1' }, status: 200 },
    { name: 'encoded body', headers: { 'Content-Length': '1', 'Content-Encoding': 'gzip' }, status: 200 },
    { name: 'HTML media type', headers: { 'Content-Length': '1', 'Content-Type': 'text/html' }, status: 200 },
    { name: 'partial status', headers: { 'Content-Length': '1' }, status: 206 },
  ])('discards a response with $name before saving any data', async ({ headers, status }) => {
    const { writer, createWritable } = nativeSaveFixture()
    const { body, cancel } = streamOf(Uint8Array.of(1))
    await expect(saveStreamExport(filename, async () => responseWith(body, headers, status), new AbortController().signal)).rejects.toThrow()
    expect(createWritable).not.toHaveBeenCalled()
    expect(writer.write).not.toHaveBeenCalled()
    expect(writer.close).not.toHaveBeenCalled()
    expect(writer.abort).not.toHaveBeenCalled()
    expect(cancel).toHaveBeenCalledOnce()
  })

  it('aborts a partially written file when reading the next chunk fails', async () => {
    const { writer } = nativeSaveFixture()
    const failure = new Error('connection interrupted')
    const chunk = Uint8Array.of(42)
    let delivered = false
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (delivered) controller.error(failure)
        else controller.enqueue(chunk)
        delivered = true
      },
    }, { highWaterMark: 0 })
    await expect(saveStreamExport(filename, async () => responseWith(body, { 'Content-Length': '2' }), new AbortController().signal)).rejects.toThrow()
    expect(writer.write.mock.calls).toEqual([[chunk]])
    expect(writer.abort).toHaveBeenCalledOnce()
    expect(writer.close).not.toHaveBeenCalled()
    expect(body.locked).toBe(false)
  })

  it('cancels a pending read and leaves the file uncommitted when the session changes', async () => {
    const { writer } = nativeSaveFixture()
    const first = Uint8Array.of(7)
    const waitingForNext = deferred<void>()
    let delivered = false
    const cancel = vi.fn()
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (delivered) waitingForNext.resolve(undefined)
        else controller.enqueue(first)
        delivered = true
      },
      cancel,
    }, { highWaterMark: 0 })
    const controller = new AbortController()
    const outcome = saveStreamExport(filename, async () => responseWith(body, { 'Content-Length': '2' }), controller.signal)
    await waitingForNext.promise
    controller.abort()
    await expect(outcome).resolves.toBe('cancelled')
    expect(writer.write.mock.calls).toEqual([[first]])
    expect(cancel).toHaveBeenCalledOnce()
    expect(writer.abort).toHaveBeenCalledOnce()
    expect(writer.close).not.toHaveBeenCalled()
    expect(body.locked).toBe(false)
  })
})
