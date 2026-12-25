// Google Fit: everything that phones, watches and other apps have saved there, and the sessions (workouts, sleep).
// https://developers.google.com/fit/rest/v1/reference
//
// Google closes this API during 2027, and gives no access to new projects. The sign-in needs a client
// from a Google Cloud project that has used the API before May 2024.
import { defineAdapter, HttpError } from 'correl8'
import dayjs from 'dayjs'
import { ACTIVITIES } from './activities.js'

const API = 'https://www.googleapis.com/fitness/v1/users/me'
const PAGE = 10000 // points
const SESSIONS = 'sessions'
const SCOPES = [
  'activity', 'blood_glucose', 'blood_pressure', 'body', 'body_temperature', 'heart_rate', 'location', 'nutrition',
  'oxygen_saturation', 'reproductive_health', 'sleep',
].map((name) => `https://www.googleapis.com/auth/fitness.${name}.read`)

// Times are in nanoseconds, as strings: they are too big for a number to be exact.
const toNanos = (date) => BigInt(date.getTime()) * 1_000_000n
const fromNanos = (nanos) => dayjs(Number(BigInt(nanos) / 1_000_000n))
const fromMillis = (millis) => (millis ? dayjs(Number(millis)) : undefined)

/** One measurement. @param {object} point @param {object} source the data source, as Google describes it */
export function toEvent(point, source) {
  const { startTimeNanos, endTimeNanos = startTimeNanos } = point
  const { dataStreamId, dataStreamName, name, type, dataType, device, application } = source
  const values = valuesOf(point, dataType.field)
  const { latitude, longitude } = values
  return {
    // Rounded to what a number can hold, because the ids have always been so
    id: `${Number(startTimeNanos)}-${dataStreamId}-${dataType.name}`,
    start: fromNanos(startTimeNanos),
    created: fromMillis(point.modifiedTimeMillis),
    module: dataStreamName,
    dataset: 'google.fit',
    original: point,
    event: {
      end: fromNanos(endTimeNanos).format(),
      duration: Number(BigInt(endTimeNanos) - BigInt(startTimeNanos)),
      provider: providerOf(source),
    },
    data: {
      fit: {
        ...values,
        shortName: dataStreamName?.replace(/^(.*?):.*:(.*?)$/, '$1...$2'),
        point,
        // Only what tells the sources apart. The rest of the description would be the same millions of times.
        dataSource: { dataStreamId, dataStreamName, name, type, dataType: { name: dataType.name }, device, application },
      },
      ...(Number.isFinite(latitude) && Number.isFinite(longitude) && {
        position: { geo: { location: `${latitude},${longitude}` } },
      }),
    },
  }
}

/** The values of a point come without names, in the order of the fields of the data type. */
function valuesOf(point, fields = []) {
  const values = {}
  fields.forEach(({ name }, i) => {
    const value = point.value?.[i]
    if (!value) return
    values[name] = plain(value)
    if (name === 'activity') {
      values.activityId = value.intVal
      values.activity = ACTIVITIES[value.intVal] ?? values.activity
    }
  })
  return values
}

function plain({ stringVal, fpVal, intVal, mapVal }) {
  const map = mapVal?.map(({ key, value }) => ({ [key]: value?.fpVal }))
  return stringVal || (fpVal ?? intVal ?? (map?.length ? map : null))
}

/** A workout, a night's sleep … */
export function sessionEvent({ application, ...session }) {
  return {
    id: session.id,
    start: fromMillis(session.startTimeMillis),
    end: fromMillis(session.endTimeMillis),
    created: fromMillis(session.modifiedTimeMillis),
    module: 'sessions',
    dataset: 'google.fit',
    original: session,
    event: { provider: providerOf({ application }) },
    data: {
      fit: { activity: ACTIVITIES[session.activityType], activityId: session.activityType, session, application },
    },
  }
}

function providerOf({ device, application }) {
  const parts = [
    device?.manufacturer, device?.model, device?.version,
    application?.packageName || application?.name, application?.version,
  ]
  return parts.filter(Boolean).join('.') || undefined
}

const APPLICATION = { detailsUrl: 'keyword', name: 'keyword', packageName: 'keyword', version: 'keyword' }
const POSITION = { geo: { location: 'geo_point' } }

export default defineAdapter({
  id: 'googlefit',
  title: 'Google Fit',
  description: 'Steps, heart rate, activities, sleep, places and whatever else has been saved in Google Fit',
  connection: { provider: 'google', scopes: SCOPES },
  indices: {
    'googlefit-dataset': {
      fit: {
        dataSource: {
          dataStreamId: 'keyword', dataStreamName: 'keyword', name: 'keyword', type: 'keyword', dataType: { name: 'keyword' },
          device: { uid: 'keyword', type: 'keyword', version: 'keyword', model: 'keyword', manufacturer: 'keyword' },
          application: APPLICATION,
        },
        point: {
          startTimeNanos: 'long', endTimeNanos: 'long', originDataSourceId: 'keyword', dataTypeName: 'keyword',
          modifiedTimeMillis: 'long', rawTimestampNanos: 'long', computationTimeMillis: 'long',
          value: { intVal: 'long', fpVal: 'double', stringVal: 'keyword' },
        },
        shortName: 'keyword', activityId: 'integer', activity: 'keyword',
        ...Object.fromEntries([
          'accuracy', 'altitude', 'average', 'bpm', 'calories', 'confidence', 'distance', 'grams', 'height', 'intensity', 'IU',
          'latitude', 'longitude', 'max', 'min', 'percentage', 'resistance', 'rpm', 'speed', 'steps', 'volume', 'watts', 'weight',
        ].map((name) => [name, 'float'])),
      },
      position: POSITION,
    },
    'googlefit-session': {
      fit: {
        application: APPLICATION,
        activity: 'keyword', activityId: 'integer',
        session: {
          id: 'keyword', name: 'text', description: 'text', activityType: 'long',
          startTimeMillis: 'long', endTimeMillis: 'long', modifiedTimeMillis: 'long',
        },
      },
      position: POSITION,
    },
  },

  // Each data source has its own progress: one may have been silent for years when another is full.
  async streams(ctx) {
    const { dataSource = [] } = await ctx.api(`${API}/dataSources`)
    return [
      { key: SESSIONS, title: 'Sessions' },
      ...dataSource.map((source) => ({
        key: source.dataStreamId, title: [source.dataType.name, providerOf(source)].filter(Boolean).join(', '), source,
      })),
    ]
  },
  resume: ({ key }) => (key === SESSIONS
    ? { index: 'googlefit-session' }
    : { index: 'googlefit-dataset', filter: { 'fit.dataSource.dataStreamId': key } }),
  // Years at a time: there can be over a thousand sources, most of them empty, and each window costs a
  // request. The points come in pages anyway. The overlap finds what is under way when a window ends,
  // and what a watch sends a day or two late.
  window: { size: '1500d', overlap: '3d', start: '2014-10-01' },
  schedule: '20 */3 * * *',
  staleAfter: '14d',
  timeout: '30m',

  import: (ctx) => (ctx.stream.key === SESSIONS ? importSessions(ctx) : importSource(ctx)),
})

async function importSessions(ctx) {
  // With both times given, this is the whole answer. Its nextPageToken is for asking about later changes.
  const query = new URLSearchParams({ startTime: ctx.from.toISOString(), endTime: ctx.to.toISOString() })
  const { session = [] } = await ctx.api(`${API}/sessions?${query}`)
  await ctx.index('googlefit-session', session.map(sessionEvent))
}

/** The points of one data source. If Google doesn't let us read it, that period is tried again on later runs. */
async function importSource(ctx) {
  const { unread } = ctx.state.get() ?? {}
  try {
    if (unread) await importPoints(ctx, new Date(unread.from), new Date(unread.to))
    await importPoints(ctx, ctx.from, ctx.to)
    if (unread) ctx.state.set({})
  } catch (error) {
    if (!isUnreadable(error)) throw error
    ctx.log[unread ? 'info' : 'warn'](`${ctx.stream.title}: can't be read (${error.status}), skipped`)
    const times = [ctx.from.toISOString(), ctx.to.toISOString(), ...(unread ? [unread.from, unread.to] : [])].sort()
    ctx.state.set({ unread: { from: times[0], to: times.at(-1) } })
  }
}

// Google also answers 403 to too many requests, but that passes.
function isUnreadable(error) {
  if (!(error instanceof HttpError)) return false
  return error.status === 404 || (error.status === 403 && !/rateLimit|dailyLimit|quota/i.test(error.body))
}

async function importPoints(ctx, from, to) {
  const { source } = ctx.stream
  const url = `${API}/dataSources/${encodeURIComponent(source.dataStreamId)}/datasets/${toNanos(from)}-${toNanos(to)}`
  let pageToken
  do {
    const page = await ctx.api(`${url}?${new URLSearchParams({ limit: PAGE, ...(pageToken && { pageToken }) })}`)
    const points = (page.point ?? []).filter((point) => point.startTimeNanos)
    await ctx.index('googlefit-dataset', points.map((point) => toEvent(point, source)))
    pageToken = page.nextPageToken
  } while (pageToken)
}
