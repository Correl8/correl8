import assert from 'node:assert/strict'
import { test } from 'node:test'
import { difference, REPAIRS } from '../repair/repairs.js'

const DETAILS = { year: '2026', month: { number: '12' }, day_of_month: '25', week_number: 52, day_of_year: 2525 }
const patch = (index, doc) => difference(doc, REPAIRS[index].fix(doc))

test('week and day of the year are counted from the day in the document', () => {
  assert.deepEqual(patch('op-transaction', { date_details: DETAILS }), { date_details: { day_of_year: 359 } })
  // 1 January 2027 is in the ISO week 53, but in the American week 1
  const newYear = { year: 2027, month: { number: 1 }, day_of_month: 1, week_number: 1, day_of_year: 1 }
  assert.deepEqual(patch('oura-sleep', { date_details: newYear }), { date_details: { week_number: 53 } })
  assert.equal(patch('oura-sleep', { date_details: { ...newYear, week_number: '53' } }), undefined) // a string is no difference
  assert.equal(patch('oura-sleep', {}), undefined)
})

test('overland: everything that came from another location', () => {
  const locations = { type: 'Feature', properties: { timestamp: '2026-12-25T11:07:30Z' } }
  const doc = {
    '@timestamp': '2026-12-25T13:07:30+02:00', overland: { locations }, date_details: DETAILS,
    event: { start: '2026-12-25T14:00:00+02:00', original: '{"another":1}' }, time_slice: { id: 111, name: '13:7', start_hour: '13' },
  }
  const wrong = patch('overland', doc)
  assert.deepEqual(wrong, {
    event: { start: '2026-12-25T13:07:30+02:00', original: JSON.stringify(locations) },
    time_slice: { id: 109, name: '13:05' },
    date_details: { day_of_year: 359 },
  })
  const repaired = {
    ...doc, event: wrong.event, time_slice: { ...doc.time_slice, ...wrong.time_slice }, date_details: { ...DETAILS, ...wrong.date_details },
  }
  assert.equal(patch('overland', repaired), undefined)
  // the same moment, written in UTC, is right
  assert.equal(patch('overland', { ...repaired, event: { ...repaired.event, start: '2026-12-25T11:07:30.000Z' } }), undefined)
})

test('calendar durations, measure groups and the dates of RescueTime', () => {
  const event = { start: '2026-06-15T09:00:00+03:00', end: '2026-06-15T10:30:00+03:00', duration: 0 }
  assert.deepEqual(patch('googlecalendar-event', { event }), { event: { duration: 5400e9 } })
  assert.equal(patch('googlecalendar-event', { event: { start: event.start } }), undefined)
  assert.deepEqual(patch('withings-measure', { event: { original: '{"grpid":12}' } }), { withings: { group_id: 12 } })
  assert.equal(patch('withings-measure', { event: { original: '{"grpid":12}' }, withings: { group_id: 12 } }), undefined)
  const { date_details: details } = patch('rescuetime', { event })
  assert.deepEqual([details.year, details.month.name, details.week_number, details.day_of_year], [2026, 'June', 25, 166])
})
