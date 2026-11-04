import { describe, expect, it, vi } from 'vitest'
import { readFactExpectationFile } from './fileRead'
import { compareFactExpectation, FACT_EXPECTATION_FORMAT, MAX_FACT_EXPECTATION_BYTES, parseFactExpectation } from './factExpectation'

const base = { format: FACT_EXPECTATION_FORMAT, tenant_id: 'platform-local', event_id: 'fixture-external-fact-1', source_system: 'fixture-external.source', event_type: 'fixture.external.security', schema_id: 'fixture.external.security', schema_version: 1, operation_id: 'fixture-operation-1', correlation_id: 'fixture-correlation-1', fact_kind: 'file.created' }
const encode = (source: string) => new TextEncoder().encode(source)
const parse = (value: unknown) => parseFactExpectation(encode(JSON.stringify(value)))
const identity = ['tenant_id', 'event_id', 'source_system', 'event_type', 'schema_id', 'schema_version'] as const
const strings = ['tenant_id', 'event_id', 'source_system', 'event_type', 'schema_id', 'operation_id', 'correlation_id', 'fact_kind'] as const
const idKeys = ['tenant_id', 'event_id', 'source_system', 'schema_id', 'operation_id', 'correlation_id'] as const
const whitespaces = ['\t', '\n', '\v', '\f', '\r', ' ', '\u0085', '\u00a0', '\u1680', '\u2000', '\u2001', '\u2002', '\u2003', '\u2004', '\u2005', '\u2006', '\u2007', '\u2008', '\u2009', '\u200a', '\u2028', '\u2029', '\u202f', '\u205f', '\u3000']

function observations() {
  const { format: _format, fact_kind, ...fields } = base
  return {
    event: { ...fields, stream_id: 'synthetic-stream', sequence: 1, hash: 'synthetic-hash', payload: { fact_kind, private: 'NEVER COPY PAYLOAD' } } as Record<string, unknown>,
    receipt: { tenant_id: base.tenant_id, event_id: base.event_id, stream_id: 'synthetic-stream', sequence: 1, hash: 'synthetic-hash', status: 'archived', ledgered_at: 'present-not-a-date' } as Record<string, unknown>,
    target: { tenantId: base.tenant_id, eventId: base.event_id },
  }
}

describe('strict original-byte fact expectation v1 format', () => {
  it('preserves independently supplied Unicode values and only the closed whitelist', () => {
    const value = { ...base, event_id: '事件:一', event_type: 'external fact', fact_kind: '文件 已创建', correlation_id: '相关:一', schema_version: Number.MAX_SAFE_INTEGER }
    expect(parse(value)).toEqual(value)
    expect(Object.isFrozen(parse(value))).toBe(true)
    expect(Object.getPrototypeOf(parse(value))).toBe(null)
  })
  it('allows JSON-standard whitespace and one initial UTF8 BOM, without normalizing strings', () => {
    const source = '\t\r\n ' + JSON.stringify({ ...base, fact_kind: '\ufefffile\ufeff.created\ufeff' }) + ' \t\r\n'
    expect(parseFactExpectation(encode('\ufeff' + source)).fact_kind).toBe('\ufefffile\ufeff.created\ufeff')
    expect(parseFactExpectation(encode(source))).toEqual({ ...base, fact_kind: '\ufefffile\ufeff.created\ufeff' })
  })
  it.each(['\ufeff\ufeff', ' \ufeff', '\t\ufeff'])('rejects repeated or misplaced BOM prefix %j', prefix => {
    expect(() => parseFactExpectation(encode(prefix + JSON.stringify(base)))).toThrow('Invalid fact expectation')
  })
  it.each(['\u00a0', '\u0085', '\v', '\f', '\u2028', '\u2029', '\ufeff'])('rejects non-JSON document whitespace %j', gap => {
    expect(() => parseFactExpectation(encode(JSON.stringify(base) + gap))).toThrow()
    expect(() => parseFactExpectation(encode(JSON.stringify(base).replace('{', '{' + gap)))).toThrow()
  })
  it('checks decoded keys, including escaped duplicate and escaped valid keys', () => {
    const source = JSON.stringify(base)
    expect(() => parseFactExpectation(encode(source.replace('"event_id":', '"ev\\u0065nt_id":"duplicate","event_id":')))).toThrow()
    expect(() => parseFactExpectation(encode(source.replace('"format":', '"format":"duplicate","for\\u006dat":')))).toThrow()
    expect(parseFactExpectation(encode(source.replace('"event_id":', '"ev\\u0065nt_id":')))).toEqual(base)
  })
  it.each(['payload', 'actor', 'targets', 'token', 'secret', 'accessToken', '__proto__', 'constructor', 'unknown'])('rejects unknown field %s', key => {
    expect(() => parse({ ...base, [key]: 'PRIVATE CANARY' })).toThrow('Invalid fact expectation')
  })
  it.each(['format', ...identity])('requires %s', key => {
    const value: Record<string, unknown> = { ...base }; delete value[key]
    expect(() => parse(value)).toThrow()
  })
  it.each([undefined, '', 'wrong', 1, null, true])('requires exact browser format: %j', format => {
    expect(() => parse({ ...base, format })).toThrow()
  })
  for (const key of strings) {
    it.each(['', ' leading', 'trailing ', null, false, 1, [], {}])(`rejects nonexact or empty ${key}: %j`, value => {
      expect(() => parse({ ...base, [key]: value })).toThrow()
    })
  }
  it.each(whitespaces)('rejects Unicode White_Space at string boundaries: %j', character => {
    expect(() => parse({ ...base, fact_kind: character + 'fact' })).toThrow()
    expect(() => parse({ ...base, fact_kind: 'fact' + character })).toThrow()
  })
  it('rejects every Unicode Cc code point, even when JSON escaped', () => {
    for (const code of [...Array.from({ length: 32 }, (_, i) => i), ...Array.from({ length: 33 }, (_, i) => i + 127)]) {
      expect(() => parse({ ...base, fact_kind: 'a' + String.fromCodePoint(code) + 'b' })).toThrow()
    }
  })
  for (const key of idKeys) {
    it.each(['a/b', 'a\\b', ...whitespaces.map(character => 'a' + character + 'b')])(`enforces key-component charset for ${key}: %j`, value => {
      expect(() => parse({ ...base, [key]: value })).toThrow()
    })
  }
  it('rejects tenant colon only, with no historical backend archive cap', () => {
    expect(() => parse({ ...base, tenant_id: 'tenant:other' })).toThrow()
    for (const key of idKeys.filter(key => key !== 'tenant_id')) expect(parse({ ...base, [key]: 'a:b' })[key]).toBe('a:b')
    expect(parse({ ...base, tenant_id: 'a'.repeat(4096) }).tenant_id).toHaveLength(4096)
    expect(parse({ ...base, fact_kind: 'a/b\\c:d' }).fact_kind).toBe('a/b\\c:d')
  })
  it('checks decoded Unicode scalar values and the 4096 UTF8-byte per-string boundary', () => {
    for (const value of ['\ud800', '\udbff', '\udc00', '\udfff', 'x\ud800y', '\udc00\ud800']) expect(() => parse({ ...base, fact_kind: value })).toThrow()
    expect(parse({ ...base, fact_kind: '😀'.repeat(1024) }).fact_kind).toBe('😀'.repeat(1024))
    expect(() => parse({ ...base, fact_kind: '😀'.repeat(1025) })).toThrow()
    expect(parse({ ...base, fact_kind: 'a'.repeat(4096) }).fact_kind).toHaveLength(4096)
    expect(() => parse({ ...base, fact_kind: 'a'.repeat(4097) })).toThrow()
    expect(() => parseFactExpectation(encode(JSON.stringify(base).replace('"format"', '"\\ud800"')))).toThrow()
  })
  it.each(['0', '-0', '-1', '1.0', '1e0', '1E+0', '9007199254740992', '99999999999999999999999999999', '"1"', 'true', 'false', 'null', '[]', '{}', '01', '+1', 'NaN', 'Infinity'])('rejects non-v1 integer token %s', token => {
    expect(() => parseFactExpectation(encode(JSON.stringify(base).replace('"schema_version":1', '"schema_version":' + token)))).toThrow()
  })
  it.each(['1', '42', '9007199254740991'])('accepts positive safe integer literal %s', token => {
    expect(parseFactExpectation(encode(JSON.stringify(base).replace('"schema_version":1', '"schema_version":' + token))).schema_version).toBe(Number(token))
  })
  it.each(['[]', '[{}]', 'null', 'true', '"object"', '1', '{}', '{', '{"format":', JSON.stringify(base) + '{}', JSON.stringify(base) + 'x', JSON.stringify(base).replace('}', ',}')])('rejects nonflat or malformed document %s', source => {
    expect(() => parseFactExpectation(encode(source))).toThrow('Invalid fact expectation')
  })
  it('rejects malformed UTF8 rather than decoding replacement characters', () => {
    const bytes = encode(JSON.stringify(base))
    for (const bad of [[0xc0, 0xaf], [0xed, 0xa0, 0x80], [0xf4, 0x90, 0x80, 0x80], [0x80], [0xe2, 0x82]]) {
      expect(() => parseFactExpectation(new Uint8Array([...bytes.slice(0, -1), ...bad, 0x7d]))).toThrow('Invalid fact expectation')
    }
  })
  it('bounds raw bytes at zero, exactly 65536, and one byte over, including BOM', () => {
    const source = JSON.stringify(base)
    const bounded = source + ' '.repeat(MAX_FACT_EXPECTATION_BYTES - encode(source).byteLength)
    expect(parseFactExpectation(encode(bounded))).toEqual(base)
    expect(() => parseFactExpectation(new Uint8Array())).toThrow()
    expect(() => parseFactExpectation(encode(bounded + ' '))).toThrow()
    expect(() => parseFactExpectation(encode('\ufeff' + bounded))).toThrow()
    expect(parseFactExpectation(encode('\ufeff' + bounded.slice(0, -3)))).toEqual(base)
  })
})

describe('original File byte read boundary', () => {
  it('reads the exact original UTF8 bytes, including BOM, without MIME/extension trust', async () => {
    const bytes = encode('\ufeff' + JSON.stringify(base))
    const file = new File([bytes], 'untrusted.bin', { type: 'text/plain' })
    expect(await readFactExpectationFile(file, new AbortController().signal)).toEqual(bytes)
  })
  it('rejects when actual bytes exceed the declared length or the raw limit', async () => {
    const file = new File([new Uint8Array(65537)], 'fixture')
    Object.defineProperty(file, 'size', { value: 65536 })
    await expect(readFactExpectationFile(file, new AbortController().signal)).rejects.toThrow('Local check unavailable')
  })
  it('does not read with an already aborted logical ticket', async () => {
    const file = new File([JSON.stringify(base)], 'fixture'), read = vi.spyOn(file, 'arrayBuffer')
    const controller = new AbortController(); controller.abort()
    await expect(readFactExpectationFile(file, controller.signal)).rejects.toThrow('Local check unavailable')
    expect(read).not.toHaveBeenCalled()
  })
})

describe('pure closed-label identity and receipt comparison', () => {
  const expected = parse(base)
  it('matches every required/optional field and coordinate without copying payload', () => {
    const { event, receipt, target } = observations()
    Object.defineProperty(event.payload, 'unknown', { get: () => { throw new Error('payload must not be copied') } })
    const before = JSON.stringify(event)
    const result = compareFactExpectation(expected, event, receipt, target)
    expect(result.status).toBe('match')
    expect(result.checks.every(check => check.status === 'match')).toBe(true)
    expect(result.checks.map(check => check.label)).toEqual(['tenant_id', 'event_id', 'source_system', 'event_type', 'schema_id', 'schema_version', 'operation_id', 'correlation_id', 'payload.fact_kind', 'event.tenant_id / target', 'event.event_id / target', 'receipt.tenant_id / target', 'receipt.event_id / target', 'event / receipt.tenant_id', 'event / receipt.event_id', 'event / receipt.stream_id', 'event / receipt.hash', 'event / receipt.sequence', 'receipt.status', 'receipt.ledgered_at 标记存在'])
    expect(JSON.stringify(result)).not.toContain('NEVER COPY PAYLOAD')
    expect(JSON.stringify(result)).not.toContain(base.event_id)
    expect(JSON.stringify(event)).toBe(before)
  })
  for (const key of [...identity, 'operation_id', 'correlation_id', 'fact_kind'] as const) {
    it(`compares exact ${key} and refuses missing/bad fields`, () => {
      const { event, receipt, target } = observations()
      const field = key === 'fact_kind' ? event.payload as Record<string, unknown> : event
      const actualKey = key === 'fact_kind' ? 'fact_kind' : key
      field[actualKey] = key === 'schema_version' ? 2 : 'different'
      expect(compareFactExpectation(expected, event, receipt, target).status).toBe('mismatch')
      for (const value of [undefined, null, false, '', [], {}]) {
        field[actualKey] = value
        expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
      }
    })
  }
  it('ignores optional fields only when absent from the independent expectation', () => {
    const { operation_id: _operation, correlation_id: _correlation, fact_kind: _fact, ...minimal } = base
    const { event, receipt, target } = observations()
    delete event.operation_id; event.correlation_id = false
    Object.defineProperty(event, 'payload', { get: () => { throw new Error('do not read payload unless requested') } })
    const result = compareFactExpectation(parse(minimal), event, receipt, target)
    expect(result.status).toBe('match')
    expect(result.checks).toHaveLength(17)
  })
  it.each([undefined, null, [], 'payload', 1, false, {}])('cannot invent missing or nonobject fact_kind: %j', payload => {
    const { event, receipt, target } = observations(); event.payload = payload
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
  })
  it.each(['tenant_id', 'event_id', 'stream_id', 'sequence', 'hash'])('requires exact event/receipt %s', key => {
    const { event, receipt, target } = observations()
    receipt[key] = key === 'sequence' ? 2 : 'different'
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('mismatch')
    for (const value of [undefined, null, false, '', [], {}]) {
      receipt[key] = value
      expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
    }
  })
  it.each([0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, '1', null, true])('refuses bad sequence on both observations: %j', sequence => {
    const { event, receipt, target } = observations()
    event.sequence = sequence; receipt.sequence = sequence
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
  })
  it.each([0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, '1', null, true])('refuses bad observed schema version: %j', version => {
    const { event, receipt, target } = observations(); event.schema_version = version
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
  })
  it.each(['stream_id', 'hash'])('refuses missing/bad event %s even if receipt has the same value', key => {
    for (const value of [undefined, '', 1, null, false]) {
      const { event, receipt, target } = observations(); event[key] = value; receipt[key] = value
      expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
    }
  })
  it.each(['ledgered', 'indexed', 'archived'])('accepts only the committed receipt status %s', status => {
    const { event, receipt, target } = observations(); receipt.status = status
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('match')
  })
  it.each(['accepted', 'ARCHIVED', 'unknown', '', null, false, 1, undefined])('cannot succeed with receipt status %j', status => {
    const { event, receipt, target } = observations(); receipt.status = status
    expect(compareFactExpectation(expected, event, receipt, target).status).not.toBe('match')
  })
  it.each(['not-a-date', ' ', '0000-00-00'])('checks only nonempty ledgered_at marker, not date authenticity: %s', ledgeredAt => {
    const { event, receipt, target } = observations(); receipt.ledgered_at = ledgeredAt
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('match')
  })
  it.each([undefined, null, '', 1, false])('requires a nonempty string ledgered_at marker: %j', ledgeredAt => {
    const { event, receipt, target } = observations(); receipt.ledgered_at = ledgeredAt
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('unavailable')
  })
  it.each(['tenantId', 'eventId'] as const)('binds observations to exact current target %s', key => {
    const { event, receipt, target } = observations(); target[key] = 'different'
    expect(compareFactExpectation(expected, event, receipt, target).status).toBe('mismatch')
  })
  it.each([null, undefined, [], 'observation', false])('does not treat a missing event or receipt as a complete observation: %j', value => {
    const { event, receipt, target } = observations()
    expect(compareFactExpectation(expected, value, receipt, target).status).toBe('unavailable')
    expect(compareFactExpectation(expected, event, value, target).status).toBe('unavailable')
  })
})
