// Withings: scales, blood pressure monitors, thermometers and sleep sensors.
// https://developer.withings.com/api-reference/
//
// Both imports ask for what has changed since the last time, so data that a device sends late is
// found, and a year without data costs one request.
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'
import { MEASURES, NIGHT_FIELDS, SERIES, STATES, SUMMARY_FIELDS } from './fields.js'

const API = 'https://wbsapi.withings.net'
const MINUTES = 5
const NIGHTS = 100 // in one run: each takes a request, and Withings allows 120 in a minute
const NIGHTS_TIME = 5 * 60e3
const seconds = (date) => Math.floor(date.getTime() / 1000)
const fromSeconds = (value) => dayjs(value * 1000)

/** One weighing or measurement, with one or more values. */
export function measureEvent(group, updated) {
  // Some scales measure arms and legs one by one, and tell which with a position
  const named = Object.fromEntries(group.measures.map(({ type, value, unit, position }) => [
    (MEASURES[type] ?? `type_${type}`) + (position === undefined ? '' : `_${position}`), Number(`${value}e${unit}`),
  ]))
  return {
    id: `${group.date}-${group.grpid}-${group.category}`,
    start: fromSeconds(group.date),
    created: group.created ? fromSeconds(group.created) : undefined,
    kind: 'metric',
    dataset: 'withings.measure',
    original: group,
    data: {
      withings: {
        updatetime: fromSeconds(updated).toISOString(),
        category: group.category,
        group_id: group.grpid,
        measures: group.measures.map(({ type, value, unit, position }) => ({ type, value, unit, position })),
        ...(group.comment && { comment: group.comment }),
        ...named,
      },
    },
  }
}

export function summaryEvent(night) {
  const start = fromSeconds(night.startdate)
  const end = fromSeconds(night.enddate)
  const { data } = night
  const awake = [data.sleep_latency, data.waso, data.wakeup_latency].filter((value) => value !== undefined)
  return {
    id: night.id,
    timestamp: dayjs(night.date),
    start,
    end,
    created: night.modified ? fromSeconds(night.modified) : undefined,
    slice: false,
    dataset: 'withings.sleep.summary',
    original: night,
    data: {
      withings: {
        ...night,
        startdate: night.startdate * 1000, enddate: night.enddate * 1000,
        ...(night.modified && { modified: night.modified * 1000 }),
      },
      sleep: {
        summary_date: dayjs(night.date).format(),
        period_id: night.id,
        timezone: night.timezone,
        bedtime_start: start.format(),
        bedtime_end: end.format(),
        score: { value: data.sleep_score },
        duration_seconds: end.diff(start, 'second'),
        total_seconds: data.total_sleep_time,
        awake_seconds: awake.length ? awake.reduce((sum, value) => sum + value, 0) : undefined,
        light_seconds: data.lightsleepduration,
        rem_seconds: data.remsleepduration,
        deep_seconds: data.deepsleepduration,
        onset_latency_seconds: data.sleep_latency,
        hr_lowest: data.hr_min,
        hr_average: data.hr_average,
        breath_average: data.rr_average,
        breath_lowest: data.rr_min,
        wake_up_count: data.wakeupcount,
      },
    },
  }
}

/** A stretch in one sleep state: a document for every 5 minutes, and one for every value measured. */
export function* sleepEvents(series) {
  const period = { ...series, ...(series.modified && { modified: series.modified * 1000 }) }
  const created = series.modified ? fromSeconds(series.modified) : undefined
  for (const [field, name] of Object.entries(SERIES)) {
    delete period[field]
    for (const [time, value] of Object.entries(series[field] ?? {})) {
      if (value === null) continue
      yield {
        id: `${time}-${field}`,
        start: fromSeconds(Number(time)),
        created,
        kind: 'metric',
        dataset: `withings.sleep.${name}`,
        original: { [time]: value },
        data: { sleep: { [field]: value } },
      }
    }
  }

  const first = fromSeconds(series.startdate)
  const last = fromSeconds(series.enddate)
  for (let start = first, number = 1; start.isBefore(last); number++) {
    // the first one is shorter, so that the others begin at 0, 5, 10 … minutes past
    let end = start.add(MINUTES, 'minute')
    if (number === 1) end = end.subtract(end.minute() % MINUTES, 'minute')
    if (end.isAfter(last)) end = last
    yield {
      id: `${first.format()}-${number}`,
      start,
      end,
      created,
      kind: 'state',
      dataset: 'withings.sleep.state',
      original: period,
      data: {
        withings: { ...period, startdate: start.format(), enddate: end.format(), duration: end.diff(start, 'second') },
        sleep: { period_id: number, state: { id: series.state, name: STATES[series.state] } },
      },
    }
    start = end
  }
}

export default defineAdapter({
  id: 'withings',
  title: 'Withings',
  description: 'Weight, blood pressure, temperature and sleep',
  connection: { provider: 'withings', scopes: ['user.metrics', 'user.activity'] },
  indices: {
    'withings-measure': {
      withings: {
        updatetime: 'date', category: 'keyword', group_id: 'long', comment: 'keyword',
        measures: { value: 'float', type: 'integer', unit: 'integer', position: 'integer' },
        ...Object.fromEntries(Object.values(MEASURES).map((name) => [name, 'float'])),
      },
    },
    'withings-sleep-summary': {
      withings: {
        date: 'date', startdate: 'date', enddate: 'date', modified: 'date', model: 'keyword', timezone: 'keyword',
        totalsleepduration: 'float', data: Object.fromEntries(SUMMARY_FIELDS.map((name) => [name, 'float'])),
      },
      sleep: {
        summary_date: 'date', period_id: 'long', timezone: 'keyword', bedtime_start: 'date', bedtime_end: 'date',
        score: { value: 'float' }, duration_seconds: 'long', total_seconds: 'long', awake_seconds: 'long',
        light_seconds: 'long', rem_seconds: 'long', deep_seconds: 'long', onset_latency_seconds: 'long',
        hr_lowest: 'float', hr_average: 'float', breath_average: 'float', breath_lowest: 'float', wake_up_count: 'long',
      },
    },
    'withings-sleep': {
      withings: { startdate: 'date', enddate: 'date', state: 'long', duration: 'long', model: 'keyword' },
      sleep: { period_id: 'long', state: { id: 'integer', name: 'keyword' }, ...NIGHT_FIELDS },
    },
  },
  streams: () => [{ key: 'measure', title: 'Measurements' }, { key: 'sleep', title: 'Sleep' }],
  // Withings answers with everything since `from`, so one window has to reach until now.
  window: { size: '9999d', overlap: '1d', start: '2009-01-01' },
  resume: ({ key }) => (key === 'measure'
    ? { index: 'withings-measure', field: 'withings.updatetime' }
    : { index: 'withings-sleep-summary', field: 'withings.startdate' }),
  schedule: '40 * * * *',
  staleAfter: '14d',
  timeout: '10m',

  import: (ctx) => (ctx.stream.key === 'measure' ? importMeasures(ctx) : importSleep(ctx)),
})

async function importMeasures(ctx) {
  for await (const page of pages(ctx, '/measure', { action: 'getmeas', lastupdate: seconds(ctx.from) })) {
    await ctx.index('withings-measure', (page.measuregrps ?? []).map((group) => measureEvent(group, page.updatetime)))
  }
}

async function importSleep(ctx) {
  const query = { action: 'getsummary', lastupdate: seconds(ctx.from), data_fields: SUMMARY_FIELDS.join(',') }
  const nights = []
  for await (const page of pages(ctx, '/v2/sleep', query)) nights.push(...page.series ?? [])
  await ctx.index('withings-sleep-summary', nights.map(summaryEvent))

  // The details of the nights that there is no time for now wait for the next run
  const waiting = [...new Set([
    ...ctx.state.get()?.nights ?? [], ...nights.map(({ startdate, enddate }) => `${startdate}-${enddate}`),
  ])]
  const started = ctx.now()
  let done = 0
  while (done < Math.min(waiting.length, NIGHTS) && ctx.now() - started < NIGHTS_TIME) {
    try {
      await importNight(ctx, ...waiting[done].split('-').map(Number))
    } catch (error) {
      if (!(error instanceof BusyError) || !done) throw error
      break
    }
    done += 1
  }
  ctx.state.set({ nights: waiting.slice(done) })
  if (done < waiting.length) ctx.log.info(`${waiting.length - done} nights are left for the next run`)
  return done === waiting.length
}

async function importNight(ctx, startdate, enddate) {
  const { series } = await call(ctx, '/v2/sleep', {
    action: 'get', startdate, enddate, data_fields: Object.keys(SERIES).join(','),
  })
  const events = [series ?? []].flat().flatMap((part) => [...sleepEvents(part)])
  await ctx.index('withings-sleep', events)
  // Withings may look at a night again and move its states. Those stored before have to go, or the night would
  // be longer than it was. By model, because another device can have slept beside this one.
  const states = events.filter((event) => event.kind === 'state')
  const models = [...new Set(states.map((event) => event.data.withings.model).filter(Boolean))]
  if (models.length) {
    await ctx.remove('withings-sleep', { 'event.dataset': 'withings.sleep.state', 'withings.model': models }, {
      gte: fromSeconds(startdate).toISOString(), lt: fromSeconds(enddate).toISOString(), except: states.map((event) => event.id),
    })
  }
}

class BusyError extends Error {}

async function* pages(ctx, path, query) {
  let offset
  do {
    const page = await call(ctx, path, { ...query, ...(offset && { offset }) })
    yield page
    offset = page.more ? page.offset : undefined
  } while (offset)
}

async function call(ctx, path, query) {
  const answer = await ctx.api(`${API}${path}`, { method: 'POST', body: new URLSearchParams(query) })
  if (answer.status === 601) throw new BusyError('Withings: too many requests, will go on next time')
  if (answer.status !== 0) throw new Error(`Withings: status ${answer.status} ${answer.error ?? ''}`.trim())
  return answer.body
}
