import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter from '../index.js'

const HEADINGS = [['Water'], ['Date', 'Reading', 'Used', '', '€/l', 'Fixed', 'Price']]
const run = (rows) => testRun(adapter, {
  settings: { sheetId: 'invented', range: 'Water!A:G' },
  responses: [{ url: 'https://sheets.googleapis.com/v4/spreadsheets/invented/values/', body: { values: [...HEADINGS, ...rows] } }],
})

test('a reading is dated by its day, and covers the three months before it', async () => {
  const { status, docs } = await run([['31.5.2026', 123.4, 5.6, '', 0.0045, 12, 37.2]])
  assert.equal(status, 'ok')
  assert.deepEqual(Object.keys(docs['googlesheets-water']), ['2026-05-30T21:00:00.000Z'])
  const doc = docs['googlesheets-water']['2026-05-30T21:00:00.000Z']
  assert.equal(doc['@timestamp'], '2026-05-31T00:00:00+03:00')
  assert.equal(doc.date_details.month.number, 5)
  assert.equal(doc.event.start, '2026-03-01T00:00:00+02:00') // 28 February and one day
  assert.equal(new Date(doc.event.end).toISOString(), '2026-05-31T20:59:59.999Z')
  assert.equal(doc.event.kind, 'metric')
  assert.equal('time_slice' in doc, false)
  assert.deepEqual(doc.sheet, { meterReading: 123.4, consumption: 5.6, pricePerLitre: 0.0045, fixedAmount: 12, price: 37.2 })
})

test('dates that are waiting for a reading are left out', async () => {
  const { docs } = await run([['1.3.2026', 0, 0], ['1.6.2026', 5, 5, '', '#N/A'], ['1.9.2026', ''], ['1.12.2026']])
  const stored = Object.values(docs['googlesheets-water'])
  assert.deepEqual(stored.map((doc) => doc.sheet.meterReading), [0, 5])
  assert.equal(stored[1].sheet.pricePerLitre, null) // the error of a formula mustn't cost the reading
})

test('two readings on one day are both stored', async () => {
  const { docs } = await run([['1.6.2026', 5], ['1.6.2026', 0.1]])
  assert.deepEqual(Object.keys(docs['googlesheets-water']), ['2026-05-31T21:00:00.000Z', '2026-05-31T21:00:00.000Z-2'])
})
