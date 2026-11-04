import { MAX_FACT_EXPECTATION_BYTES } from './factExpectation'

/** Abort retires the result; Blob.arrayBuffer itself cannot be forcibly stopped. */
export async function readFactExpectationFile(file: File, signal: AbortSignal): Promise<Uint8Array> {
  const size = file.size
  if (signal.aborted || !Number.isSafeInteger(size) || size <= 0 || size > MAX_FACT_EXPECTATION_BYTES) throw new Error('Local check unavailable')
  const buffer = await file.arrayBuffer()
  if (signal.aborted || buffer.byteLength !== size || buffer.byteLength === 0 || buffer.byteLength > MAX_FACT_EXPECTATION_BYTES) throw new Error('Local check unavailable')
  return new Uint8Array(buffer)
}
