import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter from '../index.js'

const HEADINGS = ['Model', 'Date', 'Odometer', 'Since last', 'Fuel €', 'Litres', 'Station', '€/l', 'l/100 km', 'Insurance', 'Maintenance', 'Other', 'What']
const settings = { sheetId: 'invented/sheet', range: 'My costs!A:M' }
const fuel = (date, cost = 80.5) => ['Model A', date, 12345, 678, cost, 40.25, 'Station X', 2, 5.9]
const everything = ['Model A', '2026-06-15', 12345, 678, 80.5, 40.25, 'Station X', 2, 5.9, 300, 150.5, 20, 'Parking']
const run = (rows, options) => testRun(adapter, {
  settings, responses: [{ url: 'https://sheets.googleapis.com/', body: { values: [HEADINGS, ...rows] } }], ...options,
})
// midnight on 15 June 2026 in Helsinki, written in the two ways that the stored documents have
const ROW_ID = '2026-06-14T21:00:00.000Z'
const COST_ID = '1781470800000'

test('a row gives a document, and one for each cost, all with their own module', async () => {
  const { status, docs, requests } = await run([everything])
  assert.equal(status, 'ok')
  assert.deepEqual(Object.keys(docs['googlesheets-car']), [ROW_ID])
  const main = docs['googlesheets-car'][ROW_ID]
  assert.equal(main.event.module, 'all')
  assert.equal(main.event.dataset, 'googlesheets.car')
  assert.equal(main['@timestamp'], '2026-06-15T00:00:00+03:00')
  assert.deepEqual(JSON.parse(main.event.original), everything)
  assert.equal(main.sheet.otherCostDescription, 'Parking')

  const costs = Object.entries(docs['googlesheets-car-cost'])
  assert.deepEqual(costs.map(([id, { event, sheet }]) => [id, event.module, sheet.type, sheet.cost]), [
    [`${COST_ID}-fuel`, 'fuel', 'Fuel', 80.5],
    [`${COST_ID}-insurance`, 'insurance', 'Insurance', 300],
    [`${COST_ID}-maintenance`, 'maintenance', 'Maintenance', 150.5],
    [`${COST_ID}-other`, 'other', 'Other', 20],
  ])
  assert.equal(costs[0][1].sheet.desc, '40.25 @ 2 (Station X)')

  assert.equal(requests.length, 1)
  assert.equal(requests[0].url.pathname, '/v4/spreadsheets/invented%2Fsheet/values/My%20costs!A%3AM')
  assert.deepEqual(requests[0].query, { valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'FORMATTED_STRING' })
})

test('rows on the same date are all stored, and the first keeps its id', async () => {
  const insurance = ['Model A', '2026-06-15', '', '', '', '', '', '', '', 300]
  const first = await run([fuel('2026-06-15', 50), insurance, fuel('2026-06-15', 60), fuel('2026-06-16', 70)])
  const { docs } = first
  assert.deepEqual(Object.keys(docs['googlesheets-car']), [ROW_ID, `${ROW_ID}-2`, `${ROW_ID}-3`, '2026-06-15T21:00:00.000Z'])
  // counted for each type: the insurance is the first one of that day, and is stored with that id already
  assert.deepEqual(Object.entries(docs['googlesheets-car-cost']).map(([id, { sheet }]) => [id, sheet.cost]), [
    [`${COST_ID}-fuel`, 50], [`${COST_ID}-insurance`, 300], [`${COST_ID}-fuel-2`, 60], ['1781557200000-fuel', 70],
  ])
  const again = await run([fuel('2026-06-15', 50), insurance, fuel('2026-06-15', 65), fuel('2026-06-16', 70)], { world: first.world })
  assert.equal(Object.keys(again.docs['googlesheets-car-cost']).length, 4)
  assert.equal(again.docs['googlesheets-car-cost'][`${COST_ID}-fuel-2`].sheet.cost, 65)
})

test('empty cells are null and give no costs', async () => {
  const { docs } = await run([['Model A', '2026-01-02', 12345, '', '', '', '', '', '', '', 0]])
  const { sheet, event } = docs['googlesheets-car']['2026-01-01T22:00:00.000Z']
  assert.equal(event.start, '2026-01-02T00:00:00+02:00')
  assert.equal(sheet.odometer, 12345)
  assert.equal(sheet.fuelCost, null)
  assert.equal(sheet.otherCost, null)
  assert.deepEqual(docs['googlesheets-car-cost'], {})
})

test('a number that was typed as text keeps its decimals', async () => {
  const { docs } = await run([fuel('2026-06-15', '80,5')])
  assert.equal(docs['googlesheets-car-cost'][`${COST_ID}-fuel`].sheet.cost, 80.5)
})

test('an impossible date is skipped with a warning, and an empty row without one', async () => {
  const { status, docs, log } = await run([fuel('2026-02-31'), fuel('soon'), fuel('2026-06-15'), [], fuel('2026-06-16')])
  assert.equal(status, 'ok')
  assert.deepEqual(Object.keys(docs['googlesheets-car']), [ROW_ID, '2026-06-15T21:00:00.000Z'])
  assert.deepEqual(log.filter((line) => line.startsWith('warn')), [
    'warn Row 2 has no valid date, skipped', 'warn Row 3 has no valid date, skipped',
  ])
})

test('an empty sheet is fine, a missing setting isn\'t', async () => {
  const empty = await testRun(adapter, { settings, responses: [{ url: 'https://', body: { range: 'A1:M999' } }] })
  assert.equal(empty.status, 'ok')
  const missing = await testRun(adapter, { settings: { range: 'A:M' } })
  assert.equal(missing.status, 'failed')
  assert.match(missing.errors[0].error.message, /Sheet ID/)
})
