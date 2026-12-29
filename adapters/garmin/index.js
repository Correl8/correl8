// Garmin: days, sleep, heart rate, Body Battery, VO2 max and activities from a watch.
// https://developer.garmin.com/gc-developer-program/personal/swagger-docs/
//
// The Personal API, with a key for the owner's own data. HRV, weight and some others are in the API but not here:
// what their records look like was not known when this was made.
import { setTimeout as sleep } from 'node:timers/promises'
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'
import { ACTIVITY, DAILY, select, SLEEP, timeOf, VO2_MAXES } from './fields.js'

const API = 'https://personal.connectapi.garmin.com'
const DATE = 'YYYY-MM-DD'
const PAGE = 100 // activities
const PAUSE = 250 // ms between requests for single days. Garmin has limits, but doesn't tell them

/** A day as a whole. Nothing for a day when no device was used. */
export function dailyEvent(record) {
  if (!record.includesWellnessData && !record.includesActivityData) return undefined
  return {
    id: record.calendarDate,
    start: dayjs(record.calendarDate),
    slice: false,
    kind: 'metric',
    dataset: 'garmin.daily',
    original: record,
    data: { garmin: { daily: select(record, DAILY) } },
  }
}

/** A night. It belongs to the day when it ends, as in Garmin's own application. */
export function sleepEvent(record) {
  const { calendarDate, sleepStartTimestampGMT: start, sleepEndTimestampGMT: end, sleepStartTimestampLocal: local } = record
  if (!start || !end) return undefined
  return {
    id: calendarDate,
    timestamp: dayjs(calendarDate),
    start: timeOf(start),
    end: timeOf(end),
    slice: false,
    dataset: 'garmin.sleep',
    event: zoneOf(local, start),
    original: record,
    data: { garmin: { sleep: select(record, SLEEP) } },
  }
}

export function vo2MaxEvent(record) {
  const day = record.generic?.calendarDate ?? record.cycling?.calendarDate
  if (!day) return undefined
  return {
    id: day,
    start: dayjs(day),
    slice: false,
    kind: 'metric',
    dataset: 'garmin.vo2max',
    original: record,
    data: { garmin: { vo2Max: select(record, VO2_MAXES) } },
  }
}

export function activityEvent(record) {
  const { activityId, startTimeGMT, startTimeLocal, endTimeGMT, elapsedDuration, startLatitude, startLongitude, endLatitude, endLongitude } = record
  if (!activityId || !startTimeGMT) return undefined
  const start = timeOf(startTimeGMT)
  const endLocation = placeOf(endLatitude, endLongitude)
  const location = placeOf(startLatitude, startLongitude)
  return {
    id: activityId,
    start,
    end: endTimeGMT ? timeOf(endTimeGMT) : elapsedDuration ? new Date(start.getTime() + elapsedDuration * 1000) : undefined,
    dataset: 'garmin.activity',
    event: zoneOf(startTimeLocal, startTimeGMT),
    original: record,
    data: {
      garmin: { activity: { ...select(record, ACTIVITY), ...(endLocation && { endLocation }) } },
      ...(location && { position: { geo: { location } } }),
    },
  }
}

/** Rows of [time, value]. Rows without a value are times when the watch wasn't worn. */
export function seriesEvents(rows, field) {
  return (rows ?? []).filter(([time, value]) => time && value > 0).map(([time, value]) => ({
    id: time,
    start: timeOf(time),
    kind: 'metric',
    dataset: `garmin.${field.toLowerCase()}`,
    original: [time, value],
    data: { garmin: { [field]: { value } } },
  }))
}

const placeOf = (latitude, longitude) => (Number.isFinite(latitude) && Number.isFinite(longitude) ? `${latitude},${longitude}` : undefined)

/** The time zone where the user was, as "+03:00". Garmin gives the same moment in local time and in UTC. */
function zoneOf(local, utc) {
  if (!local) return undefined
  const minutes = Math.round((timeOf(local) - timeOf(utc)) / 60e3)
  const pad = (number) => String(number).padStart(2, '0')
  return { timezone: `${minutes < 0 ? '-' : '+'}${pad(Math.floor(Math.abs(minutes) / 60))}:${pad(Math.abs(minutes) % 60)}` }
}

const readDays = async (ctx, from, to) => (await read(ctx, '/usersummary-service/v2/dailysummaries', { startDate: from, endDate: to }))?.data ?? []

// Garmin forgets the details of old days, so what it no longer has is never deleted here, except for activities.
const STREAMS = {
  daily: {
    title: 'Days',
    index: 'garmin-daily',
    import: async (ctx, from, to) => store(ctx, (await readDays(ctx, from, to)).map(dailyEvent)),
  },
  sleep: {
    title: 'Sleep',
    index: 'garmin-sleep',
    import: async (ctx, from, to) => store(ctx, (await readList(ctx, '/sleep-service/sleep/dailySleepSummariesByDate', { startDate: from, endDate: to })).map(sleepEvent)),
  },
  vo2max: {
    title: 'VO2 max',
    index: 'garmin-vo2max',
    import: async (ctx, from, to) => store(ctx, (await readList(ctx, `/metrics-service/metrics/maxmet/daily/${from}/${to}`)).map(vo2MaxEvent)),
  },
  activity: { title: 'Activities', index: 'garmin-activity', import: importActivities },
  bodybattery: {
    title: 'Body Battery',
    index: 'garmin-body-battery',
    async import(ctx, from, to) {
      const days = await readList(ctx, '/wellness-service/wellness/bodyBattery/reports/daily', { startDate: from, endDate: to })
      await store(ctx, days.flatMap((day) => seriesEvents(day.bodyBatteryValuesArray, 'bodyBattery')))
    },
  },
  // the most requests, so the last one
  heartrate: { title: 'Heart rate', index: 'garmin-heartrate', import: importHeartRates },
}

export default defineAdapter({
  id: 'garmin',
  title: 'Garmin',
  description: 'Days, sleep, heart rate, Body Battery, VO2 max and activities from your watch',
  connection: { provider: 'garmin', scopes: [] },
  indices: {
    'garmin-daily': { garmin: { daily: DAILY } },
    'garmin-sleep': { garmin: { sleep: SLEEP } },
    'garmin-vo2max': { garmin: { vo2Max: VO2_MAXES } },
    'garmin-activity': { garmin: { activity: { ...ACTIVITY, endLocation: 'geo_point' } }, position: { geo: { location: 'geo_point' } } },
    'garmin-body-battery': { garmin: { bodyBattery: { value: 'double' } } },
    'garmin-heartrate': { garmin: { heartRate: { value: 'double' } } },
  },
  streams: () => Object.entries(STREAMS).map(([key, { title }]) => ({ key, title })),
  // Some requests take 28 days at most, overlap included. The overlap is long because a watch may meet its
  // phone only after some days.
  window: { size: '14d', overlap: '7d', start: '2008-01-01' },
  resume: ({ key }) => ({ index: STREAMS[key].index }),
  schedule: '20 */3 * * *',
  staleAfter: '4d',

  import: (ctx) => STREAMS[ctx.stream.key].import(ctx, dayjs(ctx.from).format(DATE), dayjs(ctx.to).format(DATE)),
})

/** An activity that the user has deleted from Garmin goes away here too. */
async function importActivities(ctx) {
  const first = dayjs(ctx.from).startOf('day')
  const last = dayjs(ctx.to).startOf('day')
  // Garmin goes by the date where the user was. That can be another one than here, so a day more at both ends.
  const query = { startDate: first.subtract(1, 'day').format(DATE), endDate: last.add(1, 'day').format(DATE), limit: PAGE }
  const records = []
  for (let page; !page || page.length === PAGE;) {
    page = await readList(ctx, '/activitylist-service/activities/search/activities', { ...query, start: records.length })
    records.push(...page)
  }
  await ctx.replaceAll('garmin-activity', records.map(activityEvent).filter(Boolean), {
    gte: first.toISOString(), lt: last.add(1, 'day').toISOString(),
  })
}

/** Takes a request for each day, so first it is asked which days have any. */
async function importHeartRates(ctx, from, to) {
  const days = (await readDays(ctx, from, to)).filter((day) => day.heartRate?.maxValue)
  for (const { calendarDate } of days) {
    await sleep(PAUSE, undefined, { signal: ctx.signal })
    const day = await read(ctx, '/wellness-service/wellness/dailyHeartRate', { date: calendarDate })
    await store(ctx, seriesEvents(day?.heartRateValues, 'heartRate'))
  }
}

const store = (ctx, events) => ctx.index(STREAMS[ctx.stream.key].index, events.filter(Boolean))

/** Undefined when Garmin has nothing. */
const read = (ctx, path, query) => ctx.api(`${API}${path}${query ? `?${new URLSearchParams(query)}` : ''}`)

async function readList(ctx, path, query) {
  const answer = await read(ctx, path, query) ?? []
  // Not taken for "nothing": activities would be deleted
  if (!Array.isArray(answer)) throw new Error(`${path} didn't answer with a list`)
  return answer
}
