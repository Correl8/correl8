// Needs an Elasticsearch that may be written to: CORREL8_TEST_ELASTIC=http://127.0.0.1:19200 node --test scripts/test/repair.elastic.js
import assert from 'node:assert/strict'
import { after, test } from 'node:test'
import { Correl8 } from 'correl8'
import { toEvents } from '../../adapters/op/index.js'
import { renumber } from '../repair/op-ids.js'
import { repairIndex } from '../repair/repair.js'
import { REPAIRS } from '../repair/repairs.js'

const node = process.env.CORREL8_TEST_ELASTIC
if (!node || !['127.0.0.1', 'localhost'].includes(new URL(node).hostname) || new URL(node).port === '9200') {
  throw new Error('Set CORREL8_TEST_ELASTIC to a throwaway Elasticsearch on this machine')
}
const correl8 = new Correl8({ base: `repair-test-${process.pid}`, elastic: { node } })
const index = correl8.indexName('overland')
after(async () => {
  for (const name of ['overland', 'op-transaction']) await correl8.client.indices.delete({ index: correl8.indexName(name) }, { ignore: [404] })
  await correl8.close()
})

test('three months of locations: counted, repaired, and right the second time', async () => {
  const N = 6000
  const operations = []
  for (let i = 0; i < N; i++) {
    const time = new Date(Date.UTC(2026, 0, 1) + i * 20 * 60e3).toISOString()
    operations.push({ index: { _id: time } }, {
      '@timestamp': time, event: { start: '2026-01-01T00:00:00Z', original: '{}', module: 'locations' },
      date_details: { year: Number(time.slice(0, 4)), month: { number: Number(time.slice(5, 7)) }, day_of_month: Number(time.slice(8, 10)), week_number: 1, day_of_year: 2525 },
      time_slice: { id: 1, name: '13:7', start_hour: '13' }, overland: { locations: { properties: { timestamp: time, n: i } } },
    })
  }
  await correl8.client.bulk({ index, operations, refresh: true })
  const run = async (options) => {
    const counts = await repairIndex(correl8.client, index, REPAIRS.overland, options)
    await correl8.client.indices.refresh({ index })
    return counts
  }

  const dry = await run()
  assert.deepEqual([dry.read, dry.wrong, dry.saved], [N, N, 0])
  assert.equal((await run()).wrong, N) // the first one changed nothing
  const february = await run({ write: true, from: '2026-02', to: '2026-02' })
  assert.ok(february.saved > 1900 && february.saved < 2100, String(february.saved))
  assert.equal((await run()).wrong, N - february.saved)
  assert.equal((await run({ write: true })).saved, N - february.saved)
  const last = await run()
  assert.deepEqual([last.read, last.wrong], [N, 0])

  const { count } = await correl8.client.count({ index })
  assert.equal(count, N)
  const { _source: doc } = await correl8.client.get({ index, id: '2026-01-01T00:20:00.000Z' })
  assert.equal(doc.event.module, 'locations') // the rest is untouched
  assert.equal(doc.overland.locations.properties.n, 1)
  assert.equal(JSON.parse(doc.event.original).properties.n, 1)
})

test('old transactions get the ids of the new adapter, also after a stop halfway', async () => {
  const name = correl8.indexName('op-transaction')
  const row = (day, amount, archive) => [`2026-01-${day}`, `2026-01-${day}`, amount, 'KORTTIOSTO', 'invented', 'Shop', '', '', '', '', archive]
  // more than a page, with two that look the same, and one that is in both files
  const january = [row('02', '-5,00', 'same'), row('02', '-5,00', 'same'), ...Array.from({ length: 1500 }, (_, i) => row('10', `-${i},50`, `a${i}`))]
  const files = { 'January.csv': january, 'Later 2.csv': [row('10', '-0,50', 'a0'), row('20', '-7,00', 'b')] }
  const operations = Object.entries(files).flatMap(([file, rows]) => rows.flatMap((cells, i) => [
    { index: { _id: `${file}-${i}` } }, { '@timestamp': cells[0], event: { original: JSON.stringify(cells) }, note: `${file} ${i}` },
  ]))
  await correl8.client.bulk({ index: name, operations, refresh: true })
  const run = async (options) => {
    const counts = await renumber(correl8, options)
    await correl8.client.indices.refresh({ index: name })
    return counts
  }
  assert.deepEqual(await run(), { files: 2, old: 1504, others: 0, changed: 0, different: 1503 })

  // Stopped after the new ones were stored and a part of the old ones was deleted
  const { deleteAll } = correl8
  let calls = 0
  correl8.deleteAll = function (...args) { if (++calls === 2) throw new Error('stopped'); return deleteAll.apply(this, args) }
  await assert.rejects(run({ write: true }), /stopped/)
  correl8.deleteAll = deleteAll
  await correl8.client.indices.refresh({ index: name })
  assert.equal((await run({ write: true })).others, 1502)

  const { hits: { hits } } = await correl8.client.search({ index: name, size: 5000, _source: ['note'] })
  const wanted = new Set(Object.values(files).flatMap((rows) => toEvents(rows).map(({ id }) => id)))
  assert.equal(hits.length, 1503)
  assert.ok(hits.every(({ _id }) => wanted.has(_id)))
  assert.equal((await run()).old, 0)
})
