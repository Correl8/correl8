// Needs an Elasticsearch that may be written to: CORREL8_TEST_ELASTIC=http://127.0.0.1:19200 node --test scripts/test/repair.elastic.js
import assert from 'node:assert/strict'
import { after, test } from 'node:test'
import { Correl8 } from 'correl8'
import { repairIndex } from '../repair/repair.js'
import { REPAIRS } from '../repair/repairs.js'

const node = process.env.CORREL8_TEST_ELASTIC
if (!node || !['127.0.0.1', 'localhost'].includes(new URL(node).hostname) || new URL(node).port === '9200') {
  throw new Error('Set CORREL8_TEST_ELASTIC to a throwaway Elasticsearch on this machine')
}
const correl8 = new Correl8({ base: `repair-test-${process.pid}`, elastic: { node } })
const index = correl8.indexName('overland')
after(async () => {
  await correl8.client.indices.delete({ index })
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
