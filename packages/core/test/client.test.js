import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BulkError, Correl8 } from '../src/index.js'
import { createMapping, dynamicTemplates, missingFields } from '../src/mapping.js'
import { MemoryElastic } from '../src/testkit.js'

const setup = async (fields = { demo: { n: 'long' } }) => {
  const elastic = new MemoryElastic()
  const correl8 = new Correl8({ base: 'Correl8-Test', client: elastic, retryDelay: 1 })
  await correl8.ensureIndex('demo', fields)
  return { elastic, correl8, docs: elastic.stores.get('correl8-test-demo').docs }
}
const docs = (n, make = (i) => ({ n: i })) => Array.from({ length: n }, (_, i) => ({ id: `id-${i}`, source: make(i) }))

test('a mapping has the common fields and the adapter\'s own', () => {
  const mapping = createMapping({ demo: { place: 'geo_point', name: 'keyword', deep: { n: 'long' } } })
  assert.deepEqual(mapping.demo.properties.place, { type: 'geo_point' })
  assert.deepEqual(mapping.demo.properties.deep, { properties: { n: { type: 'long' } } })
  assert.equal(mapping.demo.properties.name.ignore_above, 8191)
  assert.equal(mapping['@timestamp'].type, 'date')
  assert.deepEqual(mapping.event.properties.original, { type: 'keyword', index: false, doc_values: false, ignore_above: 8191 })
})

test('an unknown field type is an error that names the field', () => {
  assert.throws(() => createMapping({ demo: { x: 'string' } }), /"string" for demo\.x/)
})

test('only missing fields are added to an existing index', () => {
  const wanted = createMapping({ demo: { a: 'long', b: 'keyword' } })
  const existing = { ...wanted, demo: { properties: { a: { type: 'float' } } } }
  assert.deepEqual(missingFields(wanted, existing), { demo: { properties: { b: wanted.demo.properties.b } } })
  assert.deepEqual(missingFields(wanted, wanted), {})
})

test('an object that has no fields yet is still an object', () => {
  const wanted = createMapping({ demo: { empty: { '*': 'double' }, later: { a: 'long' } } })
  const existing = structuredClone(wanted)
  existing.demo.properties.empty = { type: 'object' }
  assert.deepEqual(missingFields(wanted, existing), {})
  existing.demo.properties.later = { type: 'object' }
  assert.deepEqual(missingFields(wanted, existing), { demo: { properties: { later: { properties: { a: { type: 'long' } } } } } })
})

test('a field that is a value here and an object there is an error', () => {
  const [wanted, old] = [createMapping({ demo: { month: { number: 'long' } } }), createMapping({ demo: { month: 'long' } })]
  assert.throws(() => missingFields(wanted, old), /demo\.month is of type long in the index, but has to be an object/)
  assert.throws(() => missingFields(old, wanted), /demo\.month is an object in the index, but has to be of type long/)
})

test('old keyword fields get a length limit and keep their other options', () => {
  const wanted = createMapping({})
  const existing = structuredClone(wanted)
  existing.event.properties.original = { type: 'keyword', doc_values: true }
  assert.deepEqual(missingFields(wanted, existing), {
    event: { properties: { original: { type: 'keyword', doc_values: true, ignore_above: 8191 } } },
  })
})

test('fields named "*" get their type from a dynamic template', async () => {
  const fields = { demo: { name: 'keyword', numbers: { '*': 'double' }, texts: { '*': 'keyword' } } }
  assert.deepEqual(dynamicTemplates(fields), [
    { 'demo.numbers.*': { path_match: 'demo.numbers.*', mapping: { type: 'double' } } },
    { 'demo.texts.*': { path_match: 'demo.texts.*', mapping: { type: 'keyword', ignore_above: 8191 } } },
  ])
  assert.deepEqual(createMapping(fields).demo.properties.numbers, { properties: {} })
  assert.throws(() => dynamicTemplates({ '*': 'long' }), /inside an object/)
  assert.throws(() => dynamicTemplates({ demo: { '*': { n: 'long' } } }), /needs a type/)
  assert.throws(() => dynamicTemplates({ demo: { '*': 'string' } }), /"string" for demo\.\*/)

  const elastic = new MemoryElastic()
  const correl8 = new Correl8({ base: 'test', client: elastic })
  assert.equal(await correl8.ensureIndex('demo', fields), 'created')
  assert.equal(elastic.get('test-demo').templates.length, 2)
  assert.equal(await correl8.ensureIndex('demo', fields), 'unchanged')
  assert.equal(await correl8.ensureIndex('demo', { demo: { ...fields.demo, more: { '*': 'date' } } }), 'extended')
  assert.equal(elastic.get('test-demo').templates.length, 3)
})

test('ensureIndex creates, then extends, then leaves alone', async () => {
  const { correl8 } = await setup()
  assert.equal(await correl8.ensureIndex('demo', { demo: { n: 'long' } }), 'unchanged')
  assert.equal(await correl8.ensureIndex('demo', { demo: { n: 'long', extra: 'date' } }), 'extended')
  assert.equal(await correl8.ensureIndex('other', {}), 'created')
})

test('1,200 documents go in three requests, each document once', async () => {
  const { correl8, elastic, docs: stored } = await setup()
  assert.equal(await correl8.indexAll('demo', docs(1200)), 1200)
  assert.equal(stored.size, 1200)
  assert.deepEqual(elastic.bulkCalls.map((c) => c.count / 2), [500, 500, 200])
})

test('large documents are split by size', async () => {
  const { correl8, elastic } = await setup()
  await correl8.indexAll('demo', docs(5, () => ({ text: 'x'.repeat(2e6) })))
  assert.deepEqual(elastic.bulkCalls.map((c) => c.count / 2), [2, 2, 1])
})

test('rejected documents are reported after the others are stored', async () => {
  const { correl8, elastic, docs: stored } = await setup()
  elastic.failures.push(({ id }) => id === 'id-1' && { status: 400, reason: 'failed to parse' })
  await assert.rejects(correl8.indexAll('demo', docs(700)), (error) => {
    assert.ok(error instanceof BulkError)
    assert.deepEqual(error.rejected, [{ id: 'id-1', status: 400, reason: 'failed to parse' }])
    assert.match(error.message, /1 of 700 documents were rejected: failed to parse/)
    return true
  })
  assert.equal(stored.size, 699)
})

test('only the documents that Elasticsearch had no time for are sent again', async () => {
  const { correl8, elastic, docs: stored } = await setup()
  let times = 2
  elastic.failures.push(({ id }) => id === 'id-3' && times-- > 0 && { status: 429, reason: 'busy' })
  assert.equal(await correl8.indexAll('demo', docs(10)), 10)
  assert.equal(stored.size, 10)
  assert.deepEqual(elastic.bulkCalls.map((c) => c.count / 2), [10, 1, 1])
})

test('a busy cluster is an error in the end', async () => {
  const { correl8, elastic } = await setup()
  elastic.failures.push(() => ({ status: 429, reason: 'busy' }))
  await assert.rejects(correl8.indexAll('demo', docs(2)), /2 of 2 documents were rejected: busy/)
  assert.equal(elastic.bulkCalls.length, 5)
})

test('a request refused with 429 is sent again, other errors are not', async () => {
  const { correl8, elastic } = await setup()
  const bulk = elastic.bulk.bind(elastic)
  const refuse = (statusCode) => Object.assign(new Error('refused'), { meta: { statusCode } })
  let calls = 0
  elastic.bulk = async (params) => { if (calls++ === 0) throw refuse(429); return bulk(params) }
  assert.equal(await correl8.indexAll('demo', docs(2)), 2)
  elastic.bulk = async () => { calls++; throw refuse(403) }
  calls = 0
  await assert.rejects(correl8.indexAll('demo', docs(2)), /refused/)
  assert.equal(calls, 1)
})

test('deleting something that isn\'t there is fine', async () => {
  const { correl8, docs: stored } = await setup()
  await correl8.indexAll('demo', docs(3))
  await correl8.deleteAll('demo', ['id-0', 'nothing'])
  assert.deepEqual([...stored.keys()], ['id-1', 'id-2'])
})

test('newest looks at a field, a filter and a limit', async () => {
  const { correl8 } = await setup()
  assert.equal(await correl8.newest('demo'), undefined)
  assert.equal(await correl8.newest('never-created'), undefined)
  await correl8.indexAll('demo', [
    { id: 1, source: { '@timestamp': '2026-01-01T00:00:00Z', demo: { cal: 'a' } } },
    { id: 2, source: { '@timestamp': '2026-02-01T00:00:00Z', demo: { cal: 'b' } } },
  ])
  assert.equal((await correl8.newest('demo')).toISOString(), '2026-02-01T00:00:00.000Z')
  assert.equal((await correl8.newest('demo', { filter: { 'demo.cal': 'a' } })).toISOString(), '2026-01-01T00:00:00.000Z')
  assert.equal((await correl8.newest('demo', { before: '2026-01-15' })).toISOString(), '2026-01-01T00:00:00.000Z')
})

test('deleteRange needs a limit, and doesn\'t include the end', async () => {
  const { correl8, docs: stored } = await setup()
  await correl8.indexAll('demo', ['2026-01-01', '2026-01-02', '2026-01-03'].map((d) => ({ id: d, source: { '@timestamp': `${d}T00:00:00Z` } })))
  await assert.rejects(correl8.deleteRange('demo', {}), /needs a start or an end/)
  assert.equal(await correl8.deleteRange('demo', { gte: '2026-01-02', lt: '2026-01-03' }), 1)
  assert.deepEqual([...stored.keys()], ['2026-01-01', '2026-01-03'])
})
