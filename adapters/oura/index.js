// Oura: sleep, activity, readiness, heart rate and tags from the ring. https://cloud.ouraring.com/v2/docs
//
// Every endpoint is a stream of its own, so one without data or permission doesn't hold back the others.
import { BusyError, ConnectError, defineAdapter } from 'correl8'
import dayjs from 'dayjs'
import { ENDPOINTS, SERIES } from './fields.js'

const API = 'https://api.ouraring.com/v2/usercollection'
const DATE = 'YYYY-MM-DD'

const indexOf = (endpoint) => `oura-${endpoint.replaceAll('_', '-')}`
const fieldOf = (endpoint) => endpoint.replace(/_(\w)/g, (_, letter) => letter.toUpperCase())
const idsOf = (events) => events.map((event) => event.id)
const timeOf = (value) => (value ? dayjs(value) : undefined)

function periodOf(record) {
  if (record.bedtime_start) return { start: dayjs(record.bedtime_start), end: timeOf(record.bedtime_end) }
  if (record.start_datetime) return { start: dayjs(record.start_datetime), end: timeOf(record.end_datetime) }
  if (record.start_time) return { start: dayjs(record.start_time), end: timeOf(record.end_time) }
  if (record.day && record.timestamp) {
    const start = dayjs(record.timestamp)
    return { start, end: start.add(1, 'day').subtract(1, 'second') }
  }
  // a heart rate, or a day as a whole
  return { start: dayjs(record.timestamp ?? record.day ?? record.start_day ?? null), slice: false }
}

/** @param {string} endpoint such as "daily_sleep". @param {object} record from the API */
export function toEvent(endpoint, record) {
  const { start, end, slice } = periodOf(record)
  const field = fieldOf(endpoint)
  const split = Object.keys(SERIES).filter((name) => record[name] && !SERIES[name].stays)
  return {
    id: start.valueOf(),
    start,
    end,
    slice,
    dataset: `oura.${field.toLowerCase()}`,
    event: { timezone: start.format('Z') },
    original: record,
    data: { [field]: Object.fromEntries(Object.entries(record).filter(([name]) => !split.includes(name))) },
  }
}

/** The series in a record, as [index, event] for each value. A value that is missing is stored as null. */
export function* seriesEvents(endpoint, record) {
  for (const [name, { index, every, dataset, data }] of Object.entries(SERIES)) {
    const series = record[name]
    if (!series) continue
    let start = every ? periodOf(record).start : dayjs(series.timestamp)
    for (const [sequence, value] of [...(every ? series : series.items ?? [])].entries()) {
      const end = start.add(every ?? series.interval, 'second')
      yield [index, {
        id: start.valueOf(),
        start,
        end,
        kind: every ? 'state' : 'metric',
        dataset: dataset ?? `oura.${fieldOf(endpoint).toLowerCase()}.${name}`,
        event: { timezone: start.format('Z'), sequence },
        original: JSON.stringify(value),
        data: data(value),
      }]
      start = end
    }
  }
}

/**
 * The id is the time of the start, but several tags can be given for the same moment. One of them
 * keeps the time as its id, always the same one, and the others get their own id added.
 */
export function toEvents(endpoint, records) {
  const keyOf = (record) => String(record.id ?? record.source)
  const owners = new Map()
  return records.toSorted((a, b) => keyOf(a).localeCompare(keyOf(b))).map((record) => {
    const event = toEvent(endpoint, record)
    const key = keyOf(record)
    if (!owners.has(event.id)) owners.set(event.id, key)
    return owners.get(event.id) === key ? event : { ...event, id: `${event.id}-${key}` }
  })
}

export default defineAdapter({
  id: 'oura',
  title: 'Oura',
  description: 'Sleep, activity, readiness, heart rate, workouts and tags from your ring',
  connection: {
    provider: 'oura',
    scopes: ['email', 'personal', 'daily', 'heartrate', 'workout', 'tag', 'session', 'spo2'],
  },
  indices: {
    ...Object.fromEntries(Object.entries(ENDPOINTS).map(([endpoint, { fields }]) => (
      [indexOf(endpoint), { [fieldOf(endpoint)]: fields }]))),
    ...Object.fromEntries(Object.values(SERIES).map(({ index, fields }) => [index, fields])),
  },
  // Heart rates can be asked for 30 days at a time, overlap included. The overlap is long because a
  // ring that hasn't met its phone for some days sends them all at once.
  window: { size: '22d', overlap: '7d', start: '2015-01-01' },
  resume: ({ key }) => ({ index: indexOf(key) }),
  schedule: '25 * * * *',
  timeout: '10m',

  /**
   * The endpoints that Oura gives us. Those it refuses are left out here, and not in import(): their
   * progress stays where it is, so nothing is missing when the permission or membership comes back.
   */
  async streams(ctx) {
    const allowed = []
    for (const endpoint of Object.keys(ENDPOINTS)) {
      const title = endpoint.replaceAll('_', ' ')
      try {
        await ctx.api(address(endpoint, ctx.now(), ctx.now()))
      } catch (error) {
        if (error instanceof ConnectError || error instanceof BusyError) throw error
        if (error.status === 403) {
          ctx.log.info(`${title}: Oura refuses it, skipped. The permission or the membership is missing.`)
          continue
        }
        // import() will meet the same error, and then it is counted for this endpoint alone
      }
      allowed.push({ key: endpoint, title })
    }
    if (!allowed.length) throw new Error('Oura refuses everything. Is the membership valid?')
    return allowed
  },

  async import(ctx) {
    const endpoint = ctx.stream.key
    const records = []
    let token
    do {
      const page = await ctx.api(address(endpoint, ctx.from, ctx.to, token))
      records.push(...page.data ?? [])
      token = page.next_token
    } while (token)

    const series = {}
    for (const record of records) {
      for (const [index, event] of seriesEvents(endpoint, record)) (series[index] ??= []).push(event)
    }
    for (const [index, events] of Object.entries(series)) await ctx.index(index, events)
    const events = toEvents(endpoint, records)
    await ctx.index(indexOf(endpoint), events)

    // The ids are made of the start. If that was corrected, what was stored before has to go.
    const ids = records.map((record) => record.id).filter(Boolean)
    const moved = ids.length && await ctx.remove(indexOf(endpoint), { [`${fieldOf(endpoint)}.id`]: ids }, { except: idsOf(events) })
    if (!moved) return
    for (const [index, values] of Object.entries(series)) {
      const times = values.flatMap(({ start, end }) => [start.valueOf(), end.valueOf()])
      await ctx.remove(index, { 'event.dataset': [...new Set(values.map((event) => event.dataset))] }, {
        gte: new Date(Math.min(...times)).toISOString(), lt: new Date(Math.max(...times)).toISOString(), except: idsOf(values),
      })
    }
  },
})

function address(endpoint, from, to, token) {
  const { lookBack = 0 } = ENDPOINTS[endpoint]
  const period = endpoint === 'heartrate'
    ? { start_datetime: from.toISOString(), end_datetime: to.toISOString() }
    // some endpoints leave out the end date, so one more day
    : { start_date: dayjs(from).subtract(lookBack, 'day').format(DATE), end_date: dayjs(to).add(1, 'day').format(DATE) }
  return `${API}/${endpoint}?${new URLSearchParams({ ...period, ...(token && { next_token: token }) })}`
}
