import { describe, expect, it } from 'vitest'
import { ApiError } from '../api/client'
import {
  acknowledgesSchema, acknowledgesSource, definiteCatalogRejection, reviewSchemas, reviewSources,
  snapshotSchema, snapshotSource, validObservation, validSchema, validSource,
} from './catalogWrite'

const source = { tenant_id: 'tenant-a', id: 'source-a', name: 'Exact name', active: true, allowed_client_ids: ['client-z', 'client-a'] }
const schema = { tenant_id: 'tenant-a', schema_id: 'schema-a', version: 7, event_type: 'audit.changed', classification: 'internal', active: true,
  required_fields: ['actor.id', 'email'], allowed_fields: ['email', 'resource'], encrypted_fields: ['email'], searchable_fields: ['resource'] }
const list = (...items: unknown[]) => ({ items, count: items.length })

describe('catalog submission configuration snapshots', () => {
  it('copies and freezes every source/schema list and does not retain arbitrary row metadata', () => {
    const input = { ...source, allowed_client_ids: [...source.allowed_client_ids], created_at: 'not execution proof', extra: 'not retained' }
    const saved = snapshotSource('update', input)
    const policy = { ...schema, required_fields: [...schema.required_fields], allowed_fields: [...schema.allowed_fields], encrypted_fields: [...schema.encrypted_fields], searchable_fields: [...schema.searchable_fields] }
    const definition = snapshotSchema(policy)
    input.allowed_client_ids.push('later'); input.name = 'later'
    for (const key of ['required_fields', 'allowed_fields', 'encrypted_fields', 'searchable_fields'] as const) {
      policy[key].push('later')
      expect(definition.value[key]).toEqual(schema[key])
      expect(Object.isFrozen(definition.value[key])).toBe(true)
    }
    expect(saved.operation).toBe('update'); expect(definition.operation).toBe('register')
    expect(saved.value).toEqual(source); expect(saved.value).not.toHaveProperty('created_at'); expect(saved.value).not.toHaveProperty('extra')
    expect(Object.isFrozen(saved.value)).toBe(true); expect(Object.isFrozen(saved.value.allowed_client_ids)).toBe(true)
  })
  it('compares unordered arrays without mutating input and keeps exact nonempty strings', () => {
    const saved = snapshotSource('create', source), definition = snapshotSchema(schema)
    const sorted = { ...source, allowed_client_ids: [...source.allowed_client_ids].reverse() }
    expect(acknowledgesSource(saved, sorted)).toBe(true)
    expect(acknowledgesSchema(definition, { ...schema, required_fields: [...schema.required_fields].reverse(), allowed_fields: [...schema.allowed_fields].reverse() })).toBe(true)
    expect(sorted.allowed_client_ids).toEqual(['client-a', 'client-z'])
    expect(reviewSources(saved, list({ ...source, name: `${source.name} ` }))).toBe('different')
    expect(reviewSchemas(definition, list({ ...schema, searchable_fields: [' resource'] }))).toBe('different')
    expect(acknowledgesSource(saved, { ...source, allowed_client_ids: ['CLIENT-z', 'client-a'] })).toBe(false)
  })
  it('only normalizes existing empty/omitted defaults, not missing identity, active, null or arbitrary values', () => {
    const saved = snapshotSource('create', { ...source, allowed_client_ids: [] })
    const definition = snapshotSchema({ ...schema, classification: '', required_fields: [], allowed_fields: [], encrypted_fields: [], searchable_fields: [] })
    expect(acknowledgesSource(saved, { ...source, allowed_client_ids: undefined })).toBe(true)
    expect(acknowledgesSource(saved, { ...source, allowed_client_ids: [source.id] })).toBe(false)
    expect(acknowledgesSchema(definition, { ...schema, classification: undefined, required_fields: undefined, allowed_fields: undefined, encrypted_fields: undefined, searchable_fields: undefined })).toBe(true)
    for (const value of [null, {}, { ...source, active: undefined }, { ...source, tenant_id: undefined }, { ...source, allowed_client_ids: null }]) expect(acknowledgesSource(saved, value)).toBe(false)
  })
  it.each(['tenant_id', 'id', 'name', 'active', 'allowed_client_ids'] as const)('checks source ack %s', (field) => {
    const changed = { ...source, [field]: field === 'active' ? false : field === 'allowed_client_ids' ? [] : 'different' }
    expect(acknowledgesSource(snapshotSource('update', source), changed)).toBe(false)
  })
  it.each(['tenant_id', 'schema_id', 'version', 'event_type', 'classification', 'active', 'required_fields', 'allowed_fields', 'encrypted_fields', 'searchable_fields'] as const)('checks schema ack %s', (field) => {
    const changed = { ...schema, [field]: field === 'version' ? 8 : field === 'active' ? false : field.endsWith('_fields') ? [] : 'different' }
    expect(acknowledgesSchema(snapshotSchema(schema), changed)).toBe(false)
  })
})

describe('whole-directory runtime validation and configuration-only observations', () => {
  for (const kind of ['source', 'schema'] as const) {
    const row = kind === 'source' ? source : schema
    const review = (value: unknown) => kind === 'source' ? reviewSources(snapshotSource('create', source), value) : reviewSchemas(snapshotSchema(schema), value)
    it(`${kind}: supports matching, different, missing and Go nil-empty observations`, () => {
      expect(review(list(row))).toBe('matching')
      expect(review(list({ ...row, active: false }))).toBe('different')
      expect(review(list())).toBe('missing'); expect(review({ items: null, count: 0 })).toBe('missing')
      expect(review(list({ ...row, created_at: '0001-01-01T00:00:00Z', unrelated: 'never execution proof' }))).toBe('matching')
    })
    it(`${kind}: rejects every bad row, foreign tenant and duplicate identity, even after the matching target`, () => {
      for (const bad of [null, [], {}, { ...row, tenant_id: 'tenant-b' }, { ...row, active: 'true' }, { ...row, created_at: {} }, { ...row, tenant_id: '' }]) expect(review(list(row, bad))).toBe('unavailable')
      expect(review(list(row, row))).toBe('unavailable')
      const neighbor = kind === 'source' ? { ...source, id: 'neighbor' } : { ...schema, schema_id: 'neighbor' }
      expect(review(list(row, neighbor, neighbor))).toBe('unavailable')
    })
    it(`${kind}: rejects malformed and partial list envelopes without inferring absence`, () => {
      for (const invalid of [undefined, null, [], {}, { count: 0 }, { items: 'bad', count: 0 }, { items: [], count: -1 }, { items: [], count: 1 }, { items: [row], count: 0 }, { items: [], count: '0' }, { items: null, count: 1 }]) expect(review(invalid)).toBe('unavailable')
    })
  }
  it('locates Schema by id AND version; other historical versions are legitimate, not duplicate targets', () => {
    const saved = snapshotSchema(schema), historical = { ...schema, version: 1, active: false }
    expect(reviewSchemas(saved, list(historical))).toBe('missing')
    expect(reviewSchemas(saved, list(historical, schema, { ...schema, version: 2000000 }))).toBe('matching')
    expect(reviewSchemas(saved, list(historical, schema, schema))).toBe('unavailable')
    expect(reviewSchemas(saved, list({ ...schema, version: 1.5 }))).toBe('unavailable')
  })
  it('does not add historical row-count, field-length, per-list caps or date horizons', () => {
    const large = Array.from({ length: 300 }, (_, i) => `${i}-${'x'.repeat(8193)}`)
    const oldSource = { ...source, allowed_client_ids: large, created_at: '0001-01-01T00:00:00Z' }
    const oldSchema = { ...schema, required_fields: large, allowed_fields: large, encrypted_fields: large, searchable_fields: large }
    expect(validSource(oldSource)).toBe(true); expect(validSchema(oldSchema)).toBe(true)
    expect(reviewSources(snapshotSource('update', oldSource), list(oldSource))).toBe('matching')
    expect(reviewSchemas(snapshotSchema(oldSchema), list(oldSchema))).toBe('matching')
    const history = Array.from({ length: 1001 }, (_, version) => ({ ...schema, version: version + 1 }))
    expect(reviewSchemas(snapshotSchema(schema), list(...history))).toBe('matching')
  })
  it('does not filter malformed lists or silently deduplicate schema configuration', () => {
    for (const value of [null, 'email', [7], ['']]) {
      expect(validSource({ ...source, allowed_client_ids: value })).toBe(false)
      for (const field of ['required_fields', 'allowed_fields', 'encrypted_fields', 'searchable_fields']) expect(validSchema({ ...schema, [field]: value })).toBe(false)
    }
    expect(validSource({ ...source, allowed_client_ids: ['client-a', 'client-a'] })).toBe(false)
    expect(reviewSchemas(snapshotSchema(schema), list({ ...schema, required_fields: ['actor.id', 'email', 'email'] }))).toBe('different')
  })
  it.each(['matching', 'different', 'missing', 'idle', 'loading', 'unavailable'] as const)('only valid current observations can unlock: %s', (state) => {
    expect(validObservation(state)).toBe(['matching', 'different', 'missing'].includes(state))
  })
})

describe('controller independent precision and identifier compatibility', () => {
  it('rejects lossy schema version identity instead of reporting a matching acknowledgement', () => {
    const lossy = { ...schema, ...JSON.parse('{"version":9007199254740993}') }
    const requested = snapshotSchema({ ...schema, version: 9007199254740992 })
    expect(validSchema(lossy)).toBe(false)
    expect(acknowledgesSchema(requested, lossy)).toBe(false)
    expect(reviewSchemas(requested, list(lossy))).toBe('unavailable')
  })
  it('rejects C1 controls just as the canonical Go identifier rule does', () => {
    expect(validSource({ ...source, id: 'source\u0080id' })).toBe(false)
    expect(validSchema({ ...schema, schema_id: 'schema\u009fid' })).toBe(false)
  })
  it('keeps embedded BOM punctuation allowed by Go rather than adding ECMAScript trim rules', () => {
    expect(validSource({ ...source, id: 'source\ufeffid' })).toBe(true)
    expect(validSchema({ ...schema, schema_id: 'schema\ufeffid' })).toBe(true)
  })
})

describe('contract-confirmed status PLUS code rejection pairs', () => {
  const pairs = [[400, 'invalid_request'], [401, 'unauthorized'], [403, 'forbidden'], [404, 'not_found'], [409, 'conflict'], [422, 'occurred_at_out_of_range'], [422, 'schema_not_found'], [422, 'tenant_mismatch'], [429, 'quota_exceeded']] as const
  it.each(pairs)('accepts %s/%s, not an unverified lookalike', (status, code) => {
    expect(definiteCatalogRejection(new ApiError(status, code, 'fixed'))).toBe(true)
    expect(definiteCatalogRejection({ status, code })).toBe(false)
    expect(definiteCatalogRejection(new ApiError(status, 'unverified', 'fixed'))).toBe(false)
  })
  it.each([[400, 'internal_error'], [403, 'conflict'], [499, 'client_cancelled'], [499, 'client_deadline_exceeded'], [500, 'internal_error'], [503, 'snapshot_conflict'], [503, 'store_timeout'], [504, 'invalid_request'], [408, 'invalid_request']])('keeps %s/%s unknown', (status, code) => {
    expect(definiteCatalogRejection(new ApiError(Number(status), String(code), 'fixed'))).toBe(false)
  })
  it('keeps network, timeout, abort and unknown errors unknown', () => {
    for (const cause of [undefined, null, new Error('unknown'), new TypeError('network'), new DOMException('cancelled', 'AbortError')]) expect(definiteCatalogRejection(cause)).toBe(false)
  })
})
