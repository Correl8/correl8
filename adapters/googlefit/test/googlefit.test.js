import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { sessionEvent, toEvent } from '../index.js'

const API = 'https://www.googleapis.com/fitness/v1/users/me'
const NOW = '2026-06-15T12:00:00+03:00'
const DAY = 86400e3
const source = (name, type, fields, more = {}) => ({
  dataStreamId: `raw:${type}:com.example:${name}`, dataStreamName: name, type: 'raw',
  dataType: { name: type, field: fields.map((field) => ({ name: field, format: 'floatPoint' })) },
  dataQualityStandard: [], ...more,
})
const heart = source('heart', 'com.google.heart_rate.bpm', ['bpm'], {
  device: { uid: 'u1', type: 'watch', version: '1', model: 'Watch', manufacturer: 'Maker' },
  application: { packageName: 'com.example', version: '2', detailsUrl: 'https://example.com' },
})
const places = source('places', 'com.google.location.sample', ['latitude', 'longitude', 'accuracy', 'altitude'])
const nanos = (time, more = '000000') => `${Date.parse(time)}${more}`
const point = (time, value, more = {}) => ({ startTimeNanos: nanos(time), endTimeNanos: nanos(time), value, ...more })
const fp = (...values) => values.map((fpVal) => ({ fpVal, mapVal: [] }))

const list = (...dataSource) => ({ url: (url) => url.href === `${API}/dataSources`, body: { dataSource } })
const noSessions = { url: `${API}/sessions`, body: { session: [] } }
const dataOf = ({ dataStreamId }) => `${API}/dataSources/${encodeURIComponent(dataStreamId)}/datasets/`
const run = (responses, options) => testRun(adapter, { now: NOW, responses: [...responses, noSessions], ...options })
const docsOf = (result) => result.docs['googlefit-dataset']
const asked = (result, { dataStreamId }) => result.requests.filter(({ url }) => url.pathname.includes(encodeURIComponent(dataStreamId)))
/** What was asked for, as [from, to] in ms. */
const periods = (requests) => requests.map(({ url }) => url.pathname.split('/').at(-1).split('-').map((ns) => {
  assert.match(ns, /^\d+000000$/)
  return Number(ns.slice(0, -6))
}))
/** Puts a document in the index as the old adapter wrote it, with the whole description of the source. */
async function storedBefore(time, stream) {
  const { world } = await run([list()])
  world.elastic.get('test-googlefit-dataset').docs.set('old', { '@timestamp': time, fit: { dataSource: stream } })
  return world
}

test('the id is rounded like the stored ones, times and duration are exact', () => {
  const event = toEvent({ startTimeNanos: '1688245200123456789', endTimeNanos: '1688245260123456790', value: fp(61.5) }, heart)
  assert.equal(event.id, '1688245200123456800-raw:com.google.heart_rate.bpm:com.example:heart-com.google.heart_rate.bpm')
  assert.equal(event.start.valueOf(), 1688245200123)
  assert.equal(event.event.duration, 60_000_000_001)
  assert.equal(event.event.provider, 'Maker.Watch.1.com.example.2')
  assert.equal(event.data.fit.bpm, 61.5)
})

test('a place has coordinates where the mapping expects them', async () => {
  const result = await run([list(places), { url: dataOf(places), body: { point: [
    point('2026-06-15T08:00:00+03:00', fp(60.25, 24.5, 10)), point('2026-06-15T09:00:00+03:00', fp(0, 0)),
    point('2026-06-15T10:00:00+03:00', [{ fpVal: 60 }]),
  ] } }], { from: '2026-06-15T00:00:00+03:00' })
  assert.deepEqual(Object.values(docsOf(result)).map((doc) => doc.position?.geo.location), ['60.25,24.5', '0,0', undefined])
  assert.equal(adapter.indices['googlefit-dataset'].position.geo.location, 'geo_point')
})

test('values get the names of the fields, and activities their names', () => {
  const activity = source('activity', 'com.google.activity.segment', ['activity'])
  const segment = (intVal) => toEvent(point(NOW, [{ intVal, mapVal: [] }]), activity).data.fit
  assert.deepEqual([segment(7).activity, segment(7).activityId], ['Walking', 7])
  assert.deepEqual([segment(0).activity, segment(0).activityId], ['In vehicle', 0])
  assert.equal(segment(999).activity, 999)
  const meal = source('meal', 'com.google.nutrition', ['nutrients', 'meal_type', 'food_item'])
  const { fit } = toEvent(point(NOW, [
    { mapVal: [{ key: 'calories', value: { fpVal: 300 } }, { key: 'protein', value: { fpVal: 9 } }] }, { intVal: 0 }, { stringVal: 'Soup' },
  ]), meal).data
  assert.deepEqual([fit.nutrients, fit.meal_type, fit.food_item], [[{ calories: 300 }, { protein: 9 }], 0, 'Soup'])
})

test('a document tells its source, but doesn\'t repeat the whole description', async () => {
  const result = await run([list(heart), { url: dataOf(heart), body: {
    point: [point('2026-06-15T08:00:00+03:00', fp(60))], minStartTimeNs: '1', maxEndTimeNs: '2',
  } }], { from: '2026-06-15T00:00:00+03:00' })
  const [doc] = Object.values(docsOf(result))
  assert.deepEqual(doc.fit.dataSource, {
    dataStreamId: heart.dataStreamId, dataStreamName: 'heart', type: 'raw', dataType: { name: 'com.google.heart_rate.bpm' },
    device: heart.device, application: heart.application,
  })
  assert.equal(doc.event.module, 'heart')
  assert.equal(doc.event.dataset, 'google.fit')
})

test('all pages are read', async () => {
  const result = await run([list(heart), { url: dataOf(heart), body: ({ query }) => (query.pageToken === 'p2'
    ? { point: [point('2026-06-15T08:00:00+03:00', fp(60))] }
    : { point: [point('2026-06-15T09:00:00+03:00', fp(70))], nextPageToken: 'p2' }) }], { from: '2026-06-15T00:00:00+03:00' })
  assert.equal(Object.keys(docsOf(result)).length, 2)
  assert.deepEqual(asked(result, heart).map(({ query }) => query.pageToken), [undefined, 'p2'])
})

test('years without a gap fit in one run, each source from its own newest document', async () => {
  const world = await storedBefore('2023-07-02T12:00:00+03:00', heart)
  world.store.saveProgress('googlefit', 'sessions', { cursor: new Date(NOW) })
  const result = await run([list(heart, places), { url: `${API}/dataSources/`, body: {} }], { world, now: '2026-12-31T12:00:00+02:00' })
  assert.equal(result.caughtUp, true)
  const hearts = periods(asked(result, heart))
  assert.equal(hearts.length, 1)
  assert.equal(hearts[0][0], Date.parse('2023-07-02T12:00:00+03:00') - 3 * DAY)
  assert.equal(hearts[0][1], Date.parse('2026-12-31T12:00:00+02:00'))
  // nothing is stored from this one, because places were always rejected
  const all = periods(asked(result, places))
  assert.equal(all.length, 3)
  assert.equal(all[0][0], Date.parse('2014-10-01') - 3 * DAY)
  all.slice(1).forEach(([from], i) => assert.equal(from, all[i][1] - 3 * DAY))
  assert.equal(all.at(-1)[1], Date.parse('2026-12-31T12:00:00+02:00'))
})

test('a year without data is passed, and what comes after it is found', async () => {
  const world = await storedBefore('2024-01-01T12:00:00+02:00', heart)
  const late = '2026-06-01T08:00:00+03:00'
  const result = await run([list(heart), { url: dataOf(heart), body: ({ url }) => {
    const [[from, to]] = periods([{ url }])
    return from <= Date.parse(late) && Date.parse(late) < to ? { point: [point(late, fp(60))] } : { minStartTimeNs: '0' }
  } }], { world })
  assert.equal(Object.keys(docsOf(result)).length, 2)
  assert.equal(result.caughtUp, true)
})

test('a source that can\'t be read is skipped, and its period is read when it can', async () => {
  const world = await storedBefore('2026-06-01T12:00:00+03:00', heart)
  for (const s of ['sessions', places.dataStreamId]) world.store.saveProgress('googlefit', s, { cursor: new Date('2026-06-14') })
  const place = { url: dataOf(places), body: { point: [point('2026-06-15T08:00:00+03:00', fp(60, 24))] } }
  for (const status of [403, 404]) {
    const result = await run([list(heart, places), { url: dataOf(heart), status, body: { error: { code: status } } }, place], { world })
    assert.equal(result.status, 'ok')
    assert.ok(result.log.some((line) => line.includes(`com.google.heart_rate.bpm, Maker.Watch.1.com.example.2: can't be read (${status}), skipped`)))
    assert.equal(Object.values(docsOf(result)).filter((doc) => doc.position).length, 1)
  }
  const later = await run([list(heart, places), { url: dataOf(heart), body: {} }, place], { world, now: '2026-06-20T12:00:00+03:00' })
  const [missed, usual] = periods(asked(later, heart))
  assert.deepEqual(missed, [Date.parse('2026-06-01T12:00:00+03:00') - 3 * DAY, Date.parse(NOW)])
  assert.deepEqual(usual, [Date.parse(NOW) - 3 * DAY, Date.parse('2026-06-20T12:00:00+03:00')])
  const after = await run([list(heart, places), { url: dataOf(heart), body: {} }, place], { world, now: '2026-06-21T12:00:00+03:00' })
  assert.equal(asked(after, heart).length, 1)
})

test('too many requests is an error, not a source to skip: the period is asked for again', async () => {
  const limited = { url: dataOf(heart), status: 403, body: { error: { errors: [{ reason: 'userRateLimitExceeded' }] } } }
  const world = await storedBefore('2026-06-01T12:00:00+03:00', heart)
  const result = await run([list(heart, places), limited, { url: dataOf(places), body: {} }], { world })
  assert.deepEqual([result.status, result.busy], ['failed', true])
  assert.deepEqual(result.errors.map(({ stream }) => stream), [heart.dataStreamId])
  assert.deepEqual(world.store.progress('googlefit', heart.dataStreamId).cursor, new Date('2026-06-01T12:00:00+03:00')) // where it began
  assert.equal(asked(result, places).length, 0, 'nothing more is asked')
  const next = await run([list(heart, places), { url: dataOf(heart), body: {} }, { url: dataOf(places), body: {} }], { world })
  assert.equal(next.status, 'ok')
  assert.ok(asked(next, heart).length && asked(next, places).length)
})

test('sessions are stored with their activity and application', async () => {
  const sleep = {
    id: 'night-1', name: 'Night', description: '', activityType: 72,
    startTimeMillis: String(Date.parse('2026-06-14T23:00:00+03:00')), endTimeMillis: String(Date.parse('2026-06-15T07:00:00+03:00')),
    modifiedTimeMillis: String(Date.parse('2026-06-15T07:05:00+03:00')), application: { packageName: 'com.example' },
  }
  const result = await testRun(adapter, { now: NOW, from: '2026-06-01T00:00:00Z', responses: [
    list(), { url: `${API}/sessions`, body: { session: [sleep], nextPageToken: 'for later changes' } },
  ] })
  const doc = result.docs['googlefit-session']['night-1']
  assert.equal(doc.event.duration, 8 * 3600e9)
  assert.equal(doc.event.module, 'sessions')
  assert.equal(doc.fit.activity, 'Sleeping')
  assert.equal('application' in doc.fit.session, false)
  assert.equal(doc.fit.application.packageName, 'com.example')
  assert.deepEqual(result.requests[1].query, { startTime: '2026-06-01T00:00:00.000Z', endTime: '2026-06-15T09:00:00.000Z' })
  assert.equal(result.requests.length, 2)
  assert.equal(sessionEvent({ ...sleep, endTimeMillis: undefined }).end, undefined) // still going on
})
