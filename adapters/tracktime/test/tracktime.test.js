import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { toEvents } from '../index.js'

const API = 'https://diary.example/api/times'
const settings = { url: API }
const NOW = '2026-06-15T12:00:00+03:00'
const id = (time) => String(Date.parse(time) + 5 * 60e3) // of the slice that starts then
const entry = (starttime, endtime, more = {}) => ({
  starttime, endtime, mainaction: '31', sideaction: '83', with: 1, location: 11, usecomputer: 0, ...more,
})
const run = (entries, options = {}) => testRun(adapter, {
  settings, now: NOW, cursor: '2026-06-15T09:00:00+03:00', responses: [{ url: API, body: entries }], ...options,
})

test('an entry becomes a document for every 5 minutes, with readable names', async () => {
  const { status, docs } = await run([entry('2026-06-15T10:00:00+03:00', '2026-06-15T10:15:00+03:00', { with: 10, usecomputer: 1 })])
  assert.equal(status, 'ok')
  // each id is the end of the slice
  assert.deepEqual(Object.keys(docs.tracktime), ['10:05', '10:10', '10:15'].map((time) => String(Date.parse(`2026-06-15T${time}:00+03:00`))))
  const doc = docs.tracktime[id('2026-06-15T10:05:00+03:00')]
  assert.equal(doc['@timestamp'], '2026-06-15T10:05:00+03:00')
  assert.equal(doc.event.end, '2026-06-15T10:10:00+03:00')
  assert.equal(doc.event.duration, 300e9)
  assert.equal(doc.event.dataset, 'tracktime.hetus')
  assert.equal(JSON.parse(doc.event.original).usecomputer, 1)
  assert.equal(doc.time_slice.name, '10:05')
  assert.deepEqual(doc.hetus, {
    activity: {
      main: { id: '31', name: 'Food management', category: 'Household and family care' },
      side: { id: '83', name: 'Radio and recordings', category: 'Mass media' },
    },
    with_whom: { id: 10, name: ['partner', 'kids'] },
    location: { id: 11, name: 'Home' },
    use_computer: true,
  })
})

test('every kind of activity is in its category', () => {
  const category = (mainaction) => [...toEvents(entry('2026-06-15T10:00', '2026-06-15T10:05', { mainaction }))][0].data.hetus.activity.main.category
  assert.deepEqual(['01', '12', '22', '30', '43', '53', '61', '73', '82', '90', '98', '99'].map(category), [
    'Personal care', 'Employment', 'Study', 'Household and family care', 'Voluntary work and meetings', 'Social life and entertainment',
    'Sports and outdoor activities', 'Hobbies', 'Mass media', 'Travel by purpose', 'Travel by purpose', 'Unspecified',
  ])
})

test('unknown and missing codes are stored without a name', async () => {
  const { status, docs } = await run([entry('2026-06-15T10:00:00+03:00', '2026-06-15T10:05:00+03:00', { mainaction: '97', sideaction: null, with: null, location: 88 })])
  assert.equal(status, 'ok')
  const { hetus } = Object.values(docs.tracktime)[0]
  assert.deepEqual(hetus.activity, { main: { id: '97' }, side: { id: null } })
  assert.deepEqual(hetus.with_whom, { id: null, name: [] })
  assert.deepEqual(hetus.location, { id: 88 })
})

test('over New Year, each slice has its own date, and an ISO week', async () => {
  const { docs } = await run([entry('2026-12-31T23:55:00+02:00', '2027-01-01T00:05:00+02:00')], { now: '2027-01-01T12:00:00+02:00', cursor: '2027-01-01T09:00:00+02:00' })
  assert.deepEqual(Object.values(docs.tracktime).map((doc) => doc.date_details.year).sort(), [2026, 2027])
  const { date_details: date, time_slice: slice } = docs.tracktime[id('2027-01-01T00:00:00+02:00')]
  assert.deepEqual([date.year, date.week_number, date.day_of_year, slice.id, slice.name], [2027, 53, 1, 240, '0:00'])
})

test('odd minutes: slices are counted from the start, and the last one is whole', () => {
  const times = [...toEvents(entry('2026-06-15T10:07:00+03:00', '2026-06-15T10:14:00+03:00'))].map(({ start, end }) => [start.format('HH:mm'), end.format('HH:mm')])
  assert.deepEqual(times, [['10:07', '10:12'], ['10:12', '10:17']])
})

test('when the clock is turned back, no slice is lost', () => {
  const events = [...toEvents(entry('2026-10-25T02:30:00+03:00', '2026-10-25T04:30:00+02:00'))]
  assert.equal(events.length, 36)
  assert.equal(new Set(events.map((event) => event.id)).size, 36)
})

test('an entry that has not ended is left for later', () => {
  assert.equal([...toEvents(entry('2026-06-15T10:00:00+03:00', null))].length, 0)
})

test('where entries overlap, the earlier one wins', async () => {
  const { docs } = await run([
    entry('2026-06-15T10:00:00+03:00', '2026-06-15T10:10:00+03:00', { mainaction: '02' }),
    entry('2026-06-15T10:05:00+03:00', '2026-06-15T10:15:00+03:00', { mainaction: '72' }),
  ])
  assert.deepEqual(Object.values(docs.tracktime).sort((a, b) => (a['@timestamp'] < b['@timestamp'] ? -1 : 1)).map((doc) => doc.hetus.activity.main.id), ['02', '02', '72'])
})

test('two weeks are read again, and a later edit replaces what was stored', async () => {
  const times = ['2026-06-03T10:00:00+03:00', '2026-06-03T10:10:00+03:00']
  const first = await run([entry(...times)])
  assert.equal(Number(first.requests[0].query.starttime), Date.parse('2026-06-01T09:00:00+03:00') / 1000)
  assert.equal(Number(first.requests[0].query.endtime), Date.parse(NOW) / 1000)
  const second = await run([entry(...times, { mainaction: '72' })], { world: first.world, cursor: undefined, now: '2026-06-15T13:00:00+03:00' })
  assert.deepEqual(Object.values(second.docs.tracktime).map((doc) => doc.hetus.activity.main.name), ['Computing', 'Computing'])
})

test('an entry that was made shorter leaves nothing behind, and one from before the period stays', async () => {
  const early = entry('2026-06-01T08:00:00+03:00', '2026-06-01T10:00:00+03:00') // begins before what is read again
  const long = entry('2026-06-10T10:00:00+03:00', '2026-06-10T12:00:00+03:00')
  const more = entry('2026-06-11T10:00:00+03:00', '2026-06-11T18:00:00+03:00')
  const first = await run([early, long, more], { from: '2026-05-20' })
  assert.equal(Object.keys(first.docs.tracktime).length, 24 + 24 + 96)
  const second = await run([entry('2026-06-10T10:00:00+03:00', '2026-06-10T10:30:00+03:00'), more], { world: first.world })
  assert.equal(second.status, 'ok')
  assert.equal(Object.keys(second.docs.tracktime).length, 24 + 6 + 96)
  const broken = await run([], { world: first.world })
  assert.match(broken.errors[0].error.message, /too many to delete/)
})

test('periods without entries are passed', async () => {
  for (const empty of [[], null]) {
    const { status, caughtUp, requests, world } = await run(empty, { cursor: '2026-01-01' })
    assert.deepEqual([status, caughtUp, requests.length], ['ok', true, 3])
    assert.equal(world.store.progress('tracktime', '').cursor.getTime(), Date.parse(NOW))
  }
})

test('if the diary fails or answers something else, the period is asked again', async () => {
  for (const response of [{ status: 404, body: 'gone' }, { body: { error: 'invented' } }, { body: '<html>' }]) {
    const { status, world } = await run(undefined, { responses: [{ url: API, ...response }] })
    assert.equal(status, 'failed')
    assert.equal(world.store.progress('tracktime', '').cursor.getTime(), Date.parse('2026-06-15T09:00:00+03:00'))
  }
})
