// Runs the client against a real Elasticsearch: npm run test:elastic
// Set CORREL8_TEST_ELASTIC to an instance that may be written to, such as http://127.0.0.1:19200.
// Everything goes to indices named correl8-integration-<random>-*, which are removed at the end.
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import { after, test } from 'node:test'
import { Client } from '@elastic/elasticsearch'
import { buildDocument, Correl8 } from '../src/index.js'

const node = process.env.CORREL8_TEST_ELASTIC
if (!node) throw new Error('Set CORREL8_TEST_ELASTIC to the address of a test instance')

const base = `correl8-integration-${crypto.randomBytes(4).toString('hex')}`
const raw = new Client({ node })
const correl8 = new Correl8({ base, elastic: { node }, retryDelay: 50 })
const fields = { demo: { n: 'long', name: 'keyword', place: 'geo_point' } }
const doc = (start, data, original = data) => buildDocument({ start, module: 'demo', dataset: 'demo.demo', original, data: { demo: data } })
const refresh = () => raw.indices.refresh({ index: `${base}-*` })

after(async () => {
  const indices = Object.keys(await raw.indices.get({ index: `${base}-*` }))
  if (indices.length) await raw.indices.delete({ index: indices })
  await Promise.all([raw.close(), correl8.close()])
})

test('a new index takes documents, large originals included', async () => {
  assert.equal(await correl8.ensureIndex('demo', fields), 'created')
  assert.equal(await correl8.ensureIndex('demo', fields), 'unchanged')
  await correl8.indexAll('demo', [
    { id: 'a', source: doc('2026-12-25T13:07:00+02:00', { n: 1, name: 'ä'.repeat(20_000), place: { lat: 60, lon: 25 } }, 'x'.repeat(100_000)) },
    { id: 'b', source: doc('2026-12-26T13:07:00+02:00', { n: 2, place: [25, 60] }) },
  ])
  await refresh()
  const stored = await raw.get({ index: `${base}-demo`, id: 'a' })
  assert.equal(stored._source.event.original.length, 100_000)
  assert.equal((await correl8.newest('demo')).toISOString(), '2026-12-26T11:07:00.000Z')
  assert.equal((await correl8.newest('demo', { filter: { 'demo.n': 1 } })).toISOString(), '2026-12-25T11:07:00.000Z')
  assert.equal(await correl8.newest('missing'), undefined)
})

test('an object without fields yet, and numbers that begin round', async () => {
  const numbers = { demo: { empty: { '*': 'double' }, sizes: { name: 'keyword', '*': 'double' } } }
  assert.equal(await correl8.ensureIndex('numbers', numbers), 'created')
  await correl8.indexAll('numbers', [{ id: 'a', source: doc('2026-12-25T13:07:00+02:00', { empty: {}, sizes: { name: 'x', height: 3 } }) }])
  assert.equal(await correl8.ensureIndex('numbers', numbers), 'unchanged')
  const [{ mappings }] = Object.values(await raw.indices.getMapping({ index: `${base}-numbers` }))
  assert.equal(mappings.properties.demo.properties.sizes.properties.height.type, 'double')
})

test('an index with the old mapping, behind an alias, is extended', async () => {
  const old = `reindexed-v8-${base}-old`
  await raw.indices.create({
    index: old,
    aliases: { [`${base}-old`]: {} },
    mappings: { properties: {
      '@timestamp': { type: 'date', format: 'strict_date_optional_time||epoch_millis' },
      event: { properties: { original: { type: 'keyword' }, start: { type: 'date' }, duration: { type: 'long' } } },
      time_slice: { properties: { id: { type: 'integer' }, name: { type: 'keyword' } } },
      demo: { properties: { n: { type: 'integer' } } },
    } },
  })
  try {
    assert.equal(await correl8.ensureIndex('old', fields), 'extended')
    assert.equal(await correl8.ensureIndex('old', fields), 'unchanged')
    await correl8.indexAll('old', [{ id: 'long', source: doc('2026-12-25T13:07:00+02:00', { n: 1 }, 'x'.repeat(100_000)) }])
    await refresh()
    assert.equal((await raw.count({ index: `${base}-old` })).count, 1)
  } finally {
    await raw.indices.delete({ index: old })
  }
})

test('rejected documents are reported, the others stored', async () => {
  await correl8.ensureIndex('mixed', fields)
  await assert.rejects(correl8.indexAll('mixed', [
    { id: 'good', source: doc('2026-12-25', { n: 1 }) },
    { id: 'bad', source: doc('2026-12-25', { n: 'not a number' }) },
  ]), (error) => {
    assert.match(error.message, /1 of 2 documents were rejected: .*demo\.n/)
    assert.doesNotMatch(error.message, /not a number'|Preview/) // the value itself isn't told
    return true
  })
  await refresh()
  assert.equal((await raw.count({ index: `${base}-mixed` })).count, 1)
})

test('deleting by id, by field and by period', async () => {
  await correl8.ensureIndex('gone', fields)
  await correl8.indexAll('gone', [1, 2, 3, 4].map((n) => ({ id: n, source: doc(`2026-12-0${n}T12:00:00Z`, { n, name: `name-${n}` }) })))
  await refresh()
  await correl8.deleteAll('gone', [1, 99])
  await refresh()
  assert.equal(await correl8.deleteWhere('gone', { 'demo.name': ['name-2', 'nothing'] }), 1)
  await refresh()
  assert.equal(await correl8.deleteRange('gone', { gte: '2026-12-03', lt: '2026-12-04' }), 1)
  await refresh()
  assert.equal((await raw.count({ index: `${base}-gone` })).count, 1)
  await correl8.indexAll('gone', [5, 6].map((n) => ({ id: n, source: doc(`2026-12-0${n}T12:00:00Z`, { n }) })))
  assert.equal(await correl8.deleteOthers('gone', [4, 5, 6]), 0) // what was stored a moment ago is never in danger
  await refresh()
  assert.equal(await correl8.deleteOthers('gone', [5, 6]), 1)
  await refresh()
  assert.equal(await correl8.deleteOthers('gone', [5, 6]), 0)
  await assert.rejects(correl8.deleteOthers('gone', []), /2 of 2 documents/)
  assert.equal(await correl8.deleteOthers('gone', [], { gte: '2026-12-06', lt: '2026-12-07' }), 1)
})

test('more ids than Elasticsearch takes at once', async () => {
  const start = Date.parse('2026-01-01T00:00:00Z')
  const docs = Array.from({ length: 21_000 }, (_, n) => ({ id: n, source: { '@timestamp': new Date(start + n * 60e3).toISOString(), demo: { n } } }))
  await correl8.ensureIndex('many', fields)
  await correl8.indexAll('many', docs)
  await refresh()
  const ids = docs.map(({ id }) => id).filter((id) => id !== 5 && id !== 20_500)
  assert.equal(await correl8.deleteWhere('many', { 'demo.n': [5, 6, 7] }, { gte: docs[6].source['@timestamp'], except: ids }), 0)
  assert.equal(await correl8.deleteOthers('many', ids, { gte: docs[0].source['@timestamp'], lt: docs[20_000].source['@timestamp'] }), 1)
  await refresh()
  assert.equal(await correl8.deleteOthers('many', ids), 1)
  await refresh()
  assert.equal((await raw.count({ index: `${base}-many` })).count, 20_998)
})
