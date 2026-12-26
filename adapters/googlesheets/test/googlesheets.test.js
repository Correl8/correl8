import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { fieldNames, parseSheets, whenOf } from '../index.js'

const settings = { sheets: 'weight invented-sheet-1 Sheet1!A:D\n\n# a comment\nwalks invented-sheet-2 \'My walks\'!A:C' }
const WEIGHT = [['Date', 'Weight', 'Note', 'Pulse'], [46188, 80.5, 'after sauna', 61], [46189.375, 80.1, '', 58]]
const WALKS = [['Distance km', 'When'], [3.2, '15.6.2026 18:30'], [4, '2026-06-16']]
const responses = (weight = WEIGHT, walks = WALKS) => [
  { url: (url) => url.pathname.includes('invented-sheet-1'), body: { values: weight } },
  { url: (url) => url.pathname.includes('invented-sheet-2'), body: { values: walks } },
]
const run = (options = {}) => testRun(adapter, { settings, now: '2026-06-20T12:00:00+03:00', responses: responses(), ...options })

test('each sheet is a stream, and each row a document with its numbers and texts by heading', async () => {
  const { status, docs, requests } = await run()
  assert.equal(status, 'ok')
  const weight = docs.googlesheets['weight-2026-06-14T21:00:00.000Z']
  assert.deepEqual(weight.googlesheets, { sheet: 'weight', numbers: { Weight: 80.5, Pulse: 61 }, texts: { Note: 'after sauna' } })
  assert.equal(weight['@timestamp'], '2026-06-15T00:00:00+03:00')
  assert.equal(weight.time_slice, undefined, 'a date without a time has no time of day')
  assert.equal(weight.event.dataset, 'googlesheets.weight')
  assert.deepEqual(JSON.parse(weight.event.original), { Date: 46188, Weight: 80.5, Note: 'after sauna', Pulse: 61 })

  const morning = docs.googlesheets['weight-2026-06-16T06:00:00.000Z']
  assert.equal(morning['@timestamp'], '2026-06-16T09:00:00+03:00')
  assert.equal(morning.time_slice.name, '9:00')
  assert.deepEqual(morning.googlesheets.texts, {}, 'empty cells are left out')

  const walk = docs.googlesheets['walks-2026-06-15T15:30:00.000Z']
  assert.deepEqual(walk.googlesheets.numbers, { 'Distance km': 3.2 }, 'the column headed When gives the time')
  assert.ok(docs.googlesheets['walks-2026-06-15T21:00:00.000Z'])

  assert.equal(requests.length, 2)
  const asked = requests.find((r) => r.url.pathname.includes('invented-sheet-2'))
  assert.equal(asked.url.pathname, '/v4/spreadsheets/invented-sheet-2/values/\'My%20walks\'!A%3AC')
  assert.deepEqual(asked.query, { valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'SERIAL_NUMBER' })
})

test('rows deleted from a sheet go, and only from that sheet', async () => {
  const first = await run()
  const second = await run({ world: first.world, responses: responses(WEIGHT.slice(0, 2)) })
  assert.equal(second.status, 'ok')
  assert.deepEqual(Object.keys(second.docs.googlesheets).sort(), [
    'walks-2026-06-15T15:30:00.000Z', 'walks-2026-06-15T21:00:00.000Z', 'weight-2026-06-14T21:00:00.000Z',
  ])
})

test('an empty range deletes nothing, and the other sheet is still read', async () => {
  const first = await run()
  const second = await run({ world: first.world, responses: responses([WEIGHT[0]]) })
  assert.equal(second.status, 'partial')
  assert.match(second.errors[0].error.message, /weight: the range has no rows/)
  assert.equal(Object.keys(second.docs.googlesheets).length, 4)
})

test('rows without a valid date are skipped with a warning; rows with only a date quietly', async () => {
  const { docs, log } = await run({ responses: responses([WEIGHT[0], [46188, 80.5], ['soon', 81], ['31.2.2026', 82], [46190]]) })
  assert.equal(Object.keys(docs.googlesheets).filter((id) => id.startsWith('weight')).length, 1)
  assert.equal(log.filter((line) => line.includes('no valid date')).length, 2)
})

test('the same moment twice keeps both rows', async () => {
  const { docs } = await run({ responses: responses([WEIGHT[0], [46188, 80.5], [46188, 80.7]]) })
  assert.equal(docs.googlesheets['weight-2026-06-14T21:00:00.000Z-2'].googlesheets.numbers.Weight, 80.7)
})

test('the setting', () => {
  assert.deepEqual(parseSheets(settings.sheets).map(({ key, sheetId, range }) => [key, sheetId, range]), [
    ['weight', 'invented-sheet-1', 'Sheet1!A:D'], ['walks', 'invented-sheet-2', '\'My walks\'!A:C'],
  ])
  assert.throws(() => parseSheets('Weight x A:B'), /line 1: write a name/)
  assert.throws(() => parseSheets('weight x'), /line 1/)
  assert.throws(() => parseSheets('a x A:B\na y A:B'), /used twice/)
})

test('headings and dates', () => {
  assert.deepEqual(fieldNames(['Price €/l', 'a.b', '', 'Price €/l', null]), ['Price €/l', 'a b', undefined, 'Price €/l 2', undefined])
  assert.equal(whenOf(46188.5).time.format(), '2026-06-15T12:00:00+03:00')
  assert.equal(whenOf('2026-06-15T08:30').time.format(), '2026-06-15T08:30:00+03:00')
  assert.equal(whenOf('15.6.2026').hasTime, false)
  for (const bad of ['2026-02-30', '15.13.2026', '1.1.2026 25:00', 'tomorrow', '', null, NaN]) assert.equal(whenOf(bad), undefined, String(bad))
})
