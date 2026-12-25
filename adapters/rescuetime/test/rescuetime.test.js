import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter from '../index.js'

const API = 'https://www.rescuetime.com/anapi/data'
const settings = { key: 'invented-api-key' }
const rows = [
  ['2026-06-15T10:05:00', 120, 1, 'editor.example', 'Editing & IDEs', 2],
  ['2026-06-15T10:05:00', 30, 1, 'news.example', 'General News', -2],
]

test('rows become events with a duration and readable productivity', async () => {
  const run = await testRun(adapter, { settings, cursor: '2026-06-15T09:00:00+03:00', responses: [{ url: API, body: { rows } }] })
  assert.equal(run.status, 'ok')
  const doc = run.docs.rescuetime['2026-06-15T10:05:00-news.example']
  assert.equal(doc['@timestamp'], '2026-06-15T10:05:00+03:00')
  assert.equal(doc.event.duration, 30e9)
  assert.equal(doc.date_details.day_of_year, 166)
  assert.equal(doc.time_slice.name, '10:05')
  assert.deepEqual(doc.rescuetime, {
    spent: 30, people: 1, activity: 'news.example', category: 'General News',
    productivity: { id: -2, description: 'Very distracting' },
  })
})

test('two days are read again, for computers that were offline', async () => {
  const { requests } = await testRun(adapter, { settings, cursor: '2026-06-15T09:00:00+03:00', responses: [{ url: API, body: { rows: [] } }] })
  assert.equal(requests[0].query.restrict_begin, '2026-06-13')
  assert.equal(requests[0].query.restrict_end, '2026-06-15')
})

test('a wrong key is reported, without showing the key', async () => {
  const run = await testRun(adapter, { settings, responses: [{ url: API, body: { error: '# key not found', messages: 'key not found' } }] })
  assert.equal(run.status, 'failed')
  assert.match(run.errors[0].error.message, /RescueTime: key not found/)
  assert.equal(run.log.join('\n').includes('invented-api-key'), false)
})
