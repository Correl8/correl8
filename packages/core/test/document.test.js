import assert from 'node:assert/strict'
import { test } from 'node:test'
import { buildDocument, dateDetails, timeSlice } from '../src/document.js'

test('runs in the time zone the expectations are written for', () => {
  assert.equal(process.env.TZ, 'Europe/Helsinki', 'use npm test')
})

test('25 December is day 359, in ISO week 52', () => {
  assert.deepEqual(dateDetails('2026-12-25T13:07:00+02:00'), {
    year: 2026,
    month: { number: 12, name: 'December' },
    week_number: 52,
    day_of_year: 359,
    day_of_month: 25,
    day_of_week: { number: 5, name: 'Friday' },
  })
})

test('weeks around New Year follow ISO 8601', () => {
  assert.equal(dateDetails('2027-01-01T12:00:00+02:00').week_number, 53)
  assert.equal(dateDetails('2024-12-30T12:00:00+02:00').week_number, 1)
  assert.equal(dateDetails('2023-01-01T12:00:00+02:00').week_number, 52)
  assert.equal(dateDetails('2024-12-31T12:00:00+02:00').day_of_year, 366)
})

test('dates are local: late evening UTC is the next day in Helsinki', () => {
  assert.equal(dateDetails('2026-06-30T22:30:00Z').day_of_month, 1)
})

test('slices are rounded down to 5 minutes and count from 4:00', () => {
  assert.deepEqual(timeSlice('2026-12-25T13:07:59+02:00'), { id: 109, name: '13:05', start_hour: 13 })
  assert.deepEqual(timeSlice('2026-12-25T04:00:00+02:00'), { id: 0, name: '4:00', start_hour: 4 })
  assert.deepEqual(timeSlice('2026-12-25T03:59:00+02:00'), { id: 287, name: '3:55', start_hour: 3 })
  assert.deepEqual(timeSlice('2026-12-25T00:00:00+02:00'), { id: 240, name: '0:00', start_hour: 0 })
})

test('a document has ECS fields, a duration in ns, and the adapter\'s own data', () => {
  const now = new Date('2026-06-15T09:00:00Z')
  const doc = buildDocument({
    start: '2026-06-15T10:00:00+03:00', end: '2026-06-15T11:00:00+03:00',
    module: 'demo', dataset: 'demo.thing', original: { a: 1 }, event: { sequence: 3 }, data: { demo: { a: 1 } },
  }, now)
  assert.equal(doc['@timestamp'], '2026-06-15T10:00:00+03:00')
  assert.deepEqual(doc.event, {
    created: '2026-06-15T10:00:00+03:00', dataset: 'demo.thing', ingested: '2026-06-15T09:00:00.000Z', kind: 'event',
    module: 'demo', start: '2026-06-15T10:00:00+03:00', sequence: 3, end: '2026-06-15T11:00:00+03:00',
    duration: 3.6e12, original: '{"a":1}',
  })
  assert.deepEqual(doc.demo, { a: 1 })
  assert.equal(doc.time_slice.name, '10:00')
})

test('durations are right on the days when the clocks change', () => {
  const day = (start, end) => buildDocument({ start, end, module: 'm', dataset: 'd', data: {} }).event.duration / 3.6e12
  assert.equal(day('2026-03-29T00:00:00+02:00', '2026-03-30T00:00:00+03:00'), 23)
  assert.equal(day('2026-10-25T00:00:00+03:00', '2026-10-26T00:00:00+02:00'), 25)
})

test('no slice without a time of day, no end without an end', () => {
  const doc = buildDocument({ start: '2026-06-15', slice: false, module: 'm', dataset: 'd', data: {} })
  assert.equal('time_slice' in doc, false)
  assert.equal('end' in doc.event, false)
  assert.equal('duration' in doc.event, false)
})

test('an invalid date is an error that shows the value', () => {
  assert.throws(() => buildDocument({ start: 'yesterday-ish', data: {} }), /Invalid start: "yesterday-ish"/)
  assert.throws(() => buildDocument({ start: undefined, data: {} }), /Invalid start/)
  assert.throws(() => buildDocument({ start: 0, end: null, created: 'x', data: {} }), /Invalid created/)
})
