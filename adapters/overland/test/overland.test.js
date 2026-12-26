import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MemoryElastic, testReceive } from 'correl8/testkit'
import adapter from '../index.js'

const settings = { token: 'invented-token' }
const headers = { authorization: 'Bearer invented-token' }
const place = (timestamp, more = {}) => ({
  type: 'Feature', geometry: { type: 'Point', coordinates: [24.9, 60.2] },
  properties: { timestamp, speed: 1, motion: ['walking'], ...more },
})
const send = (locations, options) => testReceive(adapter, [{ headers, body: { locations, trip: { mode: 'walk' } } }], { settings, ...options })

test('each location gets its own time, slice and original', async () => {
  const { answers, docs } = await send([place('2026-12-25T11:07:00Z'), place('2026-12-25T11:12:00Z')])
  assert.deepEqual(answers, [{ status: 200, body: { result: 'ok' } }])
  const first = docs.overland['2026-12-25T11:07:00.000Z']
  assert.equal(first.event.start, '2026-12-25T13:07:00+02:00')
  assert.equal(first.time_slice.name, '13:05')
  assert.equal(first.date_details.day_of_year, 359)
  assert.equal(first.date_details.week_number, 52)
  assert.equal(JSON.parse(first.event.original).properties.timestamp, '2026-12-25T11:07:00Z')
  assert.equal(first.overland.trip.mode, 'walk')
  assert.equal(docs.overland['2026-12-25T11:12:00.000Z'].time_slice.name, '13:10')
})

test('a trip, a visit and a location of the same second are all kept, also when they are sent again', async () => {
  const time = '2026-12-25T11:07:00Z'
  const locations = [place(time), place(time, { type: 'trip', mode: 'walking' }), place(time, { action: 'visit' })]
  const { docs } = await testReceive(adapter, [{ headers, body: { locations } }, { headers, body: { locations } }], { settings })
  assert.deepEqual(Object.keys(docs.overland), ['2026-12-25T11:07:00.000Z', '2026-12-25T11:07:00.000Z-trip', '2026-12-25T11:07:00.000Z-visit'])
})

test('1,000 locations take two requests to Elasticsearch', async () => {
  const start = Date.parse('2026-12-25T00:00:00Z')
  const { docs, elastic } = await send(Array.from({ length: 1000 }, (_, i) => place(new Date(start + i * 1000).toISOString())))
  assert.equal(Object.keys(docs.overland).length, 1000)
  assert.equal(elastic.bulkCalls.length, 2)
})

test('fields of newer app versions are kept', async () => {
  const { docs } = await send([place('2026-12-25T11:07:00Z', { brand_new: 1 })])
  assert.equal(docs.overland['2026-12-25T11:07:00.000Z'].overland.locations.properties.brand_new, 1)
})

test('without the right token nothing is stored', async () => {
  const body = { locations: [place('2026-12-25T11:07:00Z')] }
  const { answers, elastic } = await testReceive(adapter, [
    { body }, { body, query: { token: 'wrong' } }, { body, headers: { authorization: 'Bearer wrong' } },
    { body, headers: { authorization: 'Bearer invented-token' } },
  ], { settings })
  assert.deepEqual(answers.map((a) => a.status), [401, 401, 401, 200])
  assert.equal(elastic.bulkCalls.length, 1)
  await assert.rejects(testReceive(adapter, [{ body }]), /Missing settings: Token/)
})

test('a request without locations is refused, one with a broken location is not', async () => {
  const { answers, docs } = await testReceive(adapter, [
    { headers }, { headers, body: { locations: 'none' } },
    { headers, body: { locations: [place('not a time'), { type: 'Feature' }, place('2026-12-25T11:07:00Z')] } },
  ], { settings })
  assert.deepEqual(answers.map((a) => a.status), [400, 400, 200])
  assert.equal(Object.keys(docs.overland).length, 1)
})

test('if something can\'t be stored, the app isn\'t told that it was', async () => {
  const elastic = new MemoryElastic()
  elastic.failures.push(() => ({ status: 400, reason: 'mapping' }))
  await assert.rejects(send([place('2026-12-25T11:07:00Z')], { elastic }), /documents were rejected/)
})
