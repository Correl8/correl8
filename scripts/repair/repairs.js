// What is wrong in documents that the old adapters wrote, and how to put it right from the document itself.
// Each function gets a document and returns the fields as they should be; only those that differ are changed.
import { dateDetails, timeSlice } from 'correl8'
import dayjs from 'dayjs'

/**
 * Week numbers were American in some adapters, and day_of_year was written with a format that doesn't
 * exist (25 December gave 2525). The day itself is right: count again from it, so that no document
 * moves to another day.
 */
export function countedDates({ date_details: old }) {
  const day = dayOf(old)
  if (!day) return {}
  const { week_number, day_of_year } = dateDetails(day)
  return { date_details: { week_number, day_of_year } }
}

function dayOf(details) {
  const [year, month, date] = [details?.year, details?.month?.number, details?.day_of_month].map(Number)
  if (!year || !month || !date) return undefined
  const day = dayjs(new Date(year, month - 1, date))
  return day.month() === month - 1 ? day : undefined
}

const calendarDuration = ({ event }) => {
  const [start, end] = [dayjs(event?.start ?? null), dayjs(event?.end ?? null)]
  return start.isValid() && end.isValid() ? { event: { duration: end.diff(start) * 1e6 } } : {}
}

/** The id of the group was read by a wrong name, but the source's own record has it. */
const measureGroup = ({ event }) => {
  const group = JSON.parse(event?.original ?? '{}').grpid
  return group === undefined ? {} : { withings: { group_id: group } }
}

/** All locations of one request got the start, the slice and the record of the last one. */
const overland = (doc) => ({
  event: { start: dayjs(doc['@timestamp']).format(), original: JSON.stringify(doc.overland.locations) },
  time_slice: timeSlice(doc['@timestamp']),
  ...countedDates(doc),
})

const DATES = ['date_details.year', 'date_details.month.number', 'date_details.day_of_month', 'date_details.week_number', 'date_details.day_of_year']

/** @type {{[index: string]: {why: string, reads: string[], fix: (doc: object) => object}}} */
export const REPAIRS = {
  overland: {
    why: 'start, original and time slice of another location; day of the year; week',
    reads: ['@timestamp', 'event.start', 'event.original', 'overland.locations', 'time_slice', ...DATES],
    fix: overland,
  },
  'googlecalendar-event': {
    why: 'duration was always 0',
    reads: ['event.start', 'event.end', 'event.duration', ...DATES],
    fix: (doc) => ({ ...calendarDuration(doc), ...countedDates(doc) }),
  },
  'withings-measure': {
    why: 'group_id was missing',
    reads: ['event.original', 'withings.group_id', ...DATES],
    fix: (doc) => ({ ...measureGroup(doc), ...countedDates(doc) }),
  },
  rescuetime: {
    why: 'date details were missing',
    reads: ['event.start', 'date_details'],
    fix: (doc) => ({ date_details: dateDetails(doc.event.start) }),
  },
  tracktime: {
    why: 'American weeks; slices that began at odd minutes',
    reads: ['event.start', 'time_slice', ...DATES],
    fix: (doc) => ({ time_slice: timeSlice(doc.event.start), ...countedDates(doc) }),
  },
  'op-transaction': { why: 'day of the year; week', reads: DATES, fix: countedDates },
  ...Object.fromEntries([
    'expense', 'googlesheets-car', 'googlesheets-car-cost', 'googlesheets-water', 'googlefit-dataset', 'googlefit-session',
    'withings-activity', 'withings-sleep', 'withings-sleep-summary', 'neurio-samples', 'neurio-appliances',
    'oura-daily-activity', 'oura-daily-readiness', 'oura-daily-sleep', 'oura-daily-spo2', 'oura-heart-rate',
    'oura-session', 'oura-sleep', 'oura-tag', 'oura-workout',
  ].map((name) => [name, { why: 'day of the year; week', reads: DATES, fix: countedDates }])),
}

/** The part of `wanted` that `doc` has with another value. Old documents have numbers as strings: that is no difference. */
export function difference(doc, wanted) {
  const patch = {}
  for (const [name, value] of Object.entries(wanted)) {
    const old = doc?.[name]
    if (value && typeof value === 'object') {
      const inner = difference(old, value)
      if (inner) patch[name] = inner
    } else if (value !== undefined && !same(old, value)) patch[name] = value
  }
  return Object.keys(patch).length ? patch : undefined
}

function same(old, value) {
  if (old === undefined || old === null) return old === value
  if (String(old) === String(value)) return true
  // the same moment, written in another way
  return typeof value === 'string' && /^\d{4}-\d\d-\d\dT/.test(value) && dayjs(old).valueOf() === dayjs(value).valueOf()
}

export const paths = (patch, path = '') => Object.entries(patch).flatMap(([name, value]) => (
  value && typeof value === 'object' ? paths(value, `${path}${name}.`) : [`${path}${name}`]))
