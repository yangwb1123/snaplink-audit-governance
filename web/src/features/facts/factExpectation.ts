export const FACT_EXPECTATION_FORMAT = 'snaplink.audit.fact-expectation.v1'
export const MAX_FACT_EXPECTATION_BYTES = 65536
export const FACT_EXPECTATION_BOUNDARY = '只比较所选预期与当前事件/回执的观察字段；清单未签名，不证明外部业务操作、relay、签名或全链完整性。'
export const INCOMPLETE_OBSERVATION = '当前缺少完整且有效的事件与回执观察，无法进行本地核对。'

export interface FactExpectation {
  readonly format: typeof FACT_EXPECTATION_FORMAT
  readonly tenant_id: string
  readonly event_id: string
  readonly source_system: string
  readonly event_type: string
  readonly schema_id: string
  readonly schema_version: number
  readonly operation_id?: string
  readonly correlation_id?: string
  readonly fact_kind?: string
}

const required = ['format', 'tenant_id', 'event_id', 'source_system', 'event_type', 'schema_id', 'schema_version'] as const
const optional = ['operation_id', 'correlation_id', 'fact_kind'] as const
const keys = new Set<string>([...required, ...optional])
// Key/tenant charset rules only: no backend archive-length or time-window cap.
const identifiers = new Set(['tenant_id', 'event_id', 'source_system', 'schema_id', 'operation_id', 'correlation_id'])
const encoder = new TextEncoder()
const whiteSpace = /\p{White_Space}/u
const boundarySpace = /^\p{White_Space}|\p{White_Space}$/u
const control = /\p{Cc}/u
const jsonWhitespace = new Set([0x20, 0x09, 0x0a, 0x0d])

function invalid(): never { throw new Error('Invalid fact expectation') }
function scalarString(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i)
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(++i)
      if (!(next >= 0xdc00 && next <= 0xdfff)) return false
    } else if (code >= 0xdc00 && code <= 0xdfff) return false
  }
  return true
}
function validString(key: string, value: string): boolean {
  return value.length > 0 && scalarString(value) && !control.test(value) && !boundarySpace.test(value)
    && encoder.encode(value).byteLength <= 4096
    && (!identifiers.has(key) || (!whiteSpace.test(value) && !value.includes('/') && !value.includes('\\')))
    && (key !== 'tenant_id' || !value.includes(':'))
}

/** Parse original bytes, preserving duplicate-key and integer-token evidence.
 * JSON.parse is used only for individual quoted strings, never the object. */
export function parseFactExpectation(bytes: Uint8Array): FactExpectation {
  try {
    if (bytes.byteLength === 0 || bytes.byteLength > MAX_FACT_EXPECTATION_BYTES) invalid()
    // ignoreBOM=true retains BOMs, so exactly one leading BOM is removed here.
    let source = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes)
    if (source.charCodeAt(0) === 0xfeff) source = source.slice(1)
    let cursor = 0
    const space = () => { while (cursor < source.length && jsonWhitespace.has(source.charCodeAt(cursor))) cursor++ }
    const quoted = (): string => {
      if (source[cursor] !== '"') invalid()
      const start = cursor++
      while (cursor < source.length) {
        const character = source[cursor++]
        if (character === '"') {
          const value: unknown = JSON.parse(source.slice(start, cursor))
          if (typeof value !== 'string' || !scalarString(value)) invalid()
          return value
        }
        if (character === '\\') cursor++
      }
      return invalid()
    }
    space()
    if (source[cursor++] !== '{') invalid()
    space()
    const result: Record<string, string | number> = Object.create(null) as Record<string, string | number>
    const seen = new Set<string>()
    if (source[cursor] !== '}') {
      while (true) {
        const key = quoted()
        if (!keys.has(key) || seen.has(key)) invalid()
        seen.add(key)
        space()
        if (source[cursor++] !== ':') invalid()
        space()
        if (key === 'schema_version') {
          const token = /^[1-9][0-9]*/u.exec(source.slice(cursor))?.[0]
          if (!token) invalid()
          cursor += token.length
          const version = Number(token)
          if (!Number.isSafeInteger(version) || version <= 0) invalid()
          result[key] = version
        } else {
          const value = quoted()
          if (!validString(key, value)) invalid()
          result[key] = value
        }
        space()
        if (source[cursor] !== ',') break
        cursor++
        space()
      }
    }
    if (source[cursor++] !== '}') invalid()
    space()
    if (cursor !== source.length || required.some(key => !seen.has(key)) || result.format !== FACT_EXPECTATION_FORMAT) invalid()
    return Object.freeze(result) as unknown as FactExpectation
  } catch { return invalid() }
}

export type CheckStatus = 'match' | 'mismatch' | 'unavailable'
export interface FieldCheck { readonly label: string; readonly status: CheckStatus }
export interface FactComparison { readonly status: CheckStatus; readonly checks: readonly FieldCheck[] }
export interface FactTarget { readonly tenantId: string; readonly eventId: string }
function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : null
}
function nonempty(value: unknown): boolean { return typeof value === 'string' && value.length > 0 }
function positiveInteger(value: unknown): boolean { return typeof value === 'number' && Number.isSafeInteger(value) && value > 0 }

/** Only fixed labels and three closed statuses leave this pure comparator.
 * It reads fact_kind in place and never copies/returns payload or observations. */
export function compareFactExpectation(expected: FactExpectation, event: unknown, receipt: unknown, target: FactTarget): FactComparison {
  const observed = record(event), acknowledged = record(receipt)
  const checks: FieldCheck[] = []
  const check = (label: string, actual: unknown, wanted: unknown, valid = nonempty) => {
    checks.push({ label, status: !valid(actual) || !valid(wanted) ? 'unavailable' : actual === wanted ? 'match' : 'mismatch' })
  }
  for (const key of ['tenant_id', 'event_id', 'source_system', 'event_type', 'schema_id'] as const) check(key, observed?.[key], expected[key])
  check('schema_version', observed?.schema_version, expected.schema_version, positiveInteger)
  for (const key of optional) {
    if (!Object.hasOwn(expected, key)) continue
    const actual = key === 'fact_kind' ? record(observed?.payload)?.fact_kind : observed?.[key]
    check(key === 'fact_kind' ? 'payload.fact_kind' : key, actual, expected[key])
  }
  check('event.tenant_id / target', observed?.tenant_id, target.tenantId)
  check('event.event_id / target', observed?.event_id, target.eventId)
  check('receipt.tenant_id / target', acknowledged?.tenant_id, target.tenantId)
  check('receipt.event_id / target', acknowledged?.event_id, target.eventId)
  for (const key of ['tenant_id', 'event_id', 'stream_id', 'hash'] as const) check(`event / receipt.${key}`, observed?.[key], acknowledged?.[key])
  check('event / receipt.sequence', observed?.sequence, acknowledged?.sequence, positiveInteger)
  checks.push({ label: 'receipt.status', status: !nonempty(acknowledged?.status) ? 'unavailable' : ['ledgered', 'indexed', 'archived'].includes(acknowledged!.status as string) ? 'match' : 'mismatch' })
  checks.push({ label: 'receipt.ledgered_at 标记存在', status: nonempty(acknowledged?.ledgered_at) ? 'match' : 'unavailable' })
  return Object.freeze({ status: checks.some(item => item.status === 'unavailable') ? 'unavailable' : checks.some(item => item.status === 'mismatch') ? 'mismatch' : 'match', checks: Object.freeze(checks) })
}
