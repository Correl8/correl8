// Builds the Elasticsearch document for one event. This is the only place that knows how dates,
// ISO weeks and time slices are written, so all adapters agree on them.
//
// Dates are in the time zone of the process (TZ), like in all documents stored so far.
import dayjs from 'dayjs'
import dayOfYear from 'dayjs/plugin/dayOfYear.js'
import isoWeek from 'dayjs/plugin/isoWeek.js'

dayjs.extend(dayOfYear)
dayjs.extend(isoWeek)

export const ECS_VERSION = '1.6.0'
const SLICE_MINUTES = 5
const DAY_STARTS_AT = 4 // slice 0 is 4:00, so a late evening belongs to the day it began

function parse(value, name) {
  const time = dayjs(value)
  if (value === null || value === undefined || !time.isValid()) {
    throw new TypeError(`Invalid ${name}: ${JSON.stringify(value)}`)
  }
  return time
}

export function dateDetails(value) {
  const t = parse(value, 'date')
  return {
    year: t.year(),
    month: { number: t.month() + 1, name: t.format('MMMM') },
    week_number: t.isoWeek(),
    day_of_year: t.dayOfYear(),
    day_of_month: t.date(),
    day_of_week: { number: t.day(), name: t.format('dddd') },
  }
}

/** The 5-minute slice of the day, 0–287, counted from 4:00. */
export function timeSlice(value) {
  const t = parse(value, 'date')
  const minute = Math.floor(t.minute() / SLICE_MINUTES) * SLICE_MINUTES
  const hoursIntoDay = (t.hour() - DAY_STARTS_AT + 24) % 24
  return {
    id: (hoursIntoDay * 60 + minute) / SLICE_MINUTES,
    name: `${t.hour()}:${String(minute).padStart(2, '0')}`,
    start_hour: t.hour(),
  }
}

/**
 * @param {object} event
 * @param {*} event.start when it happened: anything dayjs understands
 * @param {*} [event.end]
 * @param {*} [event.timestamp] @timestamp, if it isn't the start: a night's sleep belongs to the day it ends
 * @param {*} [event.created] when the source recorded it; default: start
 * @param {string} [event.kind] ECS event.kind: event, metric or state
 * @param {string} event.module
 * @param {string} event.dataset
 * @param {*} [event.original] the source's own record; objects are stored as JSON
 * @param {object} [event.event] further fields for `event`, such as sequence or timezone
 * @param {boolean} [event.slice] false for things without a time of day
 * @param {object} event.data the adapter's own fields
 * @param {Date} [now]
 */
export function buildDocument(event, now = new Date()) {
  const start = parse(event.start, 'start')
  const doc = {
    '@timestamp': (event.timestamp ? parse(event.timestamp, 'timestamp') : start).format(),
    ecs: { version: ECS_VERSION },
    event: {
      created: (event.created ? parse(event.created, 'created') : start).format(),
      dataset: event.dataset,
      ingested: now.toISOString(),
      kind: event.kind ?? 'event',
      module: event.module,
      start: start.format(),
      ...event.event,
    },
    date_details: dateDetails(start),
  }
  if (event.end !== undefined && event.end !== null) {
    const end = parse(event.end, 'end')
    doc.event.end = end.format()
    doc.event.duration = end.diff(start) * 1e6 // ms to ns
  }
  if (event.original !== undefined) {
    doc.event.original = typeof event.original === 'string' ? event.original : JSON.stringify(event.original)
  }
  if (event.slice !== false) doc.time_slice = timeSlice(start)
  return { ...doc, ...event.data }
}
