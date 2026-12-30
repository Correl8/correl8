import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { seriesEvents, toEvent, toEvents } from '../index.js'
import { ENDPOINTS } from '../fields.js'

const API = 'https://api.ouraring.com/v2/usercollection'
const NOW = '2026-06-15T12:00:00+03:00'
const ms = (time) => Date.parse(time)

const night = {
  id: 'night-1', day: '2026-06-15', type: 'long_sleep', bedtime_start: '2026-06-14T23:12:30+03:00', bedtime_end: '2026-06-15T06:00:00+03:00',
  average_hrv: 40, efficiency: 90, low_battery_alert: false,
  heart_rate: { interval: 300, items: [null, 56], timestamp: '2026-06-14T23:15:00+03:00' },
  hrv: { interval: 300, items: [40, 0], timestamp: '2026-06-14T23:15:00+03:00' },
  movement_30_sec: '14', sleep_phase_5_min: '42', sleep_phase_30_sec: '4422',
}
const activity = {
  id: 'activity-1', day: '2026-06-14', timestamp: '2026-06-14T04:00:00+03:00', steps: 5000, score: null,
  class_5_min: '015', met: { interval: 60, items: [0.9, 1.3], timestamp: '2026-06-14T04:00:00+03:00' },
}
const session = {
  id: 'session-1', day: '2026-06-14', start_datetime: '2026-06-14T20:00:00+03:00', end_datetime: '2026-06-14T20:10:00+03:00', type: 'meditation', mood: null,
  heart_rate: { interval: 5, items: [60, 61], timestamp: '2026-06-14T20:00:00+03:00' },
  heart_rate_variability: { interval: 5, items: [50, 51], timestamp: '2026-06-14T20:00:00+03:00' },
  motion_count: { interval: 5, items: [0, 3], timestamp: '2026-06-14T20:00:00+03:00' },
}
/** Answers with the given records, and with nothing for the other endpoints. */
const answers = (records = {}) => [{ url: API, body: ({ url }) => ({ data: records[url.pathname.split('/').at(-1)] ?? [], next_token: null }) }]
/** Questions from import(): the first ones, one for each endpoint, only ask what is allowed. */
const imports = (run, endpoint) => run.requests.slice(Object.keys(ENDPOINTS).length).filter((r) => r.url.pathname.endsWith(`/${endpoint}`))
const recent = { from: '2026-06-10T00:00:00+03:00' }

test('every endpoint has the index and the field that the old adapter gave it', () => {
  for (const name of ['oura-daily-activity', 'oura-rest-mode-period', 'oura-heartrate', 'oura-sleep-time', 'oura-hr', 'oura-heart-rate-variability', 'oura-movement-type']) {
    assert.ok(name in adapter.indices, name)
  }
  assert.ok(adapter.indices['oura-enhanced-tag'].enhancedTag)
  assert.ok(adapter.indices['oura-daily-spo2'].dailySpo2)
})

test('ids and times: a night, a day with a time, a day without one, a heart rate, a tag', () => {
  const summary = (endpoint, record) => {
    const { id, start, end, slice, dataset } = toEvent(endpoint, record)
    return [id, start.format(), end?.format(), slice, dataset]
  }
  assert.deepEqual(summary('sleep', night), [ms(night.bedtime_start), '2026-06-14T23:12:30+03:00', '2026-06-15T06:00:00+03:00', undefined, 'oura.sleep'])
  assert.deepEqual(summary('daily_activity', activity), [ms('2026-06-14T04:00:00+03:00'), '2026-06-14T04:00:00+03:00', '2026-06-15T03:59:59+03:00', undefined, 'oura.dailyactivity'])
  assert.deepEqual(summary('daily_stress', { id: 's', day: '2026-06-14' }), [ms('2026-06-14T00:00:00+03:00'), '2026-06-14T00:00:00+03:00', undefined, false, 'oura.dailystress'])
  assert.deepEqual(summary('heartrate', { bpm: 60, source: 'awake', timestamp: '2026-06-14T10:00:00+00:00' }), [ms('2026-06-14T10:00:00Z'), '2026-06-14T13:00:00+03:00', undefined, false, 'oura.heartrate'])
  assert.deepEqual(summary('enhanced_tag', { id: 't', start_time: '2026-06-14T10:00:00+03:00', end_time: null }), [ms('2026-06-14T10:00:00+03:00'), '2026-06-14T10:00:00+03:00', undefined, undefined, 'oura.enhancedtag'])
  assert.deepEqual(summary('rest_mode_period', { id: 'r', start_day: '2026-06-14', start_time: null, end_day: null })[1], '2026-06-14T00:00:00+03:00')
})

test('a night: every value gets a document, unknown fields stay, and nothing is lost from the original', () => {
  const events = [...seriesEvents('sleep', night)]
  const of = (index) => events.filter(([name]) => name === index).map(([, event]) => event)
  assert.deepEqual(of('oura-hr').map((e) => [e.id, e.data, e.event.sequence]), [
    [ms('2026-06-14T23:15:00+03:00'), { heart_rate: { average: null } }, 0],
    [ms('2026-06-14T23:20:00+03:00'), { heart_rate: { average: 56 } }, 1],
  ])
  assert.deepEqual(of('oura-hrv').map((e) => e.data.hrv.average), [40, 0])
  assert.equal(of('oura-hrv')[0].dataset, 'oura.sleep.hrv')
  assert.deepEqual(of('oura-movement-type').map((e) => [e.id, e.data.sleep.movement.name]), [
    [ms('2026-06-14T23:12:30+03:00'), 'no motion'], [ms('2026-06-14T23:13:00+03:00'), 'active'],
  ])
  assert.deepEqual(of('oura-sleep-phase').map((e) => [e.id, e.data.sleep.phase]), [
    [ms('2026-06-14T23:12:30+03:00'), { id: 4, name: 'awake' }], [ms('2026-06-14T23:17:30+03:00'), { id: 2, name: 'light' }],
  ])
  assert.equal(of('oura-sleep-phase')[0].original, '"4"')
  const { data, original } = toEvent('sleep', night)
  for (const name of ['heart_rate', 'hrv', 'movement_30_sec', 'sleep_phase_5_min']) assert.equal(name in data.sleep, false)
  assert.equal(data.sleep.sleep_phase_30_sec, '4422')
  assert.deepEqual(original, night)
  assert.ok(night.heart_rate, 'the record itself was changed')
})

test('a session with heart rate variability, which used to crash', async () => {
  const run = await testRun(adapter, { now: NOW, ...recent, responses: answers({ session: [session] }) })
  assert.equal(run.status, 'ok')
  const start = ms('2026-06-14T20:00:00+03:00')
  const hrv = run.docs['oura-heart-rate-variability'][start + 5000]
  assert.deepEqual(hrv.heart_rate_variability, { average: 51 })
  assert.equal(hrv.event.dataset, 'oura.session.heart_rate_variability')
  assert.equal(hrv.event.kind, 'metric')
  assert.equal(run.docs['oura-hr'][start].event.duration, 5e9)
  assert.deepEqual(run.docs['oura-motion-count'][start + 5000].activity, { motion_count: 3 })
  assert.deepEqual(run.docs['oura-session'][start].session.motion_count, session.motion_count)
  assert.equal('heart_rate_variability' in run.docs['oura-session'][start].session, false)
})

test('activity classes and mets of a day', async () => {
  const run = await testRun(adapter, { now: NOW, ...recent, responses: answers({ daily_activity: [activity] }) })
  const start = ms('2026-06-14T04:00:00+03:00')
  assert.deepEqual(run.docs['oura-activity-class'][start + 600e3].activity.class, { id: 5, name: 'high activity' })
  assert.equal(run.docs['oura-activity-class'][start].event.kind, 'state')
  assert.deepEqual(run.docs['oura-activity-met'][start + 60e3].met, { average: 1.3 })
  assert.deepEqual(Object.keys(run.docs['oura-daily-activity'][start].dailyActivity), ['id', 'day', 'timestamp', 'steps', 'score'])
})

test('tags given for the same moment are all kept, with the same ids in any order', () => {
  const tag = (id) => ({ id, start_time: '2026-06-14T10:00:00+03:00', tag_type_code: id })
  const time = ms('2026-06-14T10:00:00+03:00')
  const ids = (...tags) => Object.fromEntries(toEvents('enhanced_tag', tags).map((e) => [e.data.enhancedTag.id, e.id]))
  const expected = { a: time, b: `${time}-b`, c: `${time}-c` }
  assert.deepEqual(ids(tag('a'), tag('b'), tag('c')), expected)
  assert.deepEqual(ids(tag('c'), tag('b'), tag('a'), tag('b')), expected) // b came on two pages
})

test('a night whose beginning was corrected replaces the earlier one, with its values', async () => {
  const first = await testRun(adapter, { now: NOW, ...recent, responses: answers({ sleep: [night] }) })
  const moved = { ...night, bedtime_start: '2026-06-14T23:15:00+03:00' }
  const second = await testRun(adapter, { now: NOW, ...recent, world: first.world, responses: answers({ sleep: [moved] }) })
  assert.deepEqual(Object.keys(second.docs['oura-sleep']), [String(ms(moved.bedtime_start))])
  assert.equal(Object.keys(first.docs['oura-sleep-phase']).length, night.sleep_phase_5_min.length)
  assert.deepEqual(Object.values(second.docs['oura-sleep-phase']).map((doc) => doc.event.start.slice(11, 16)).at(-1), '23:20')
  assert.equal(Object.keys(second.docs['oura-hr']).length, 2)
})

test('all pages are read', async () => {
  const day = (n) => ({ id: `d${n}`, day: `2026-06-1${n}`, score: 80, timestamp: `2026-06-1${n}T00:00:00+00:00` })
  const run = await testRun(adapter, { now: NOW, ...recent, responses: [
    { url: (u) => u.pathname.endsWith('/daily_sleep') && u.searchParams.get('next_token') === 'a+b/c=', body: { data: [day(2)], next_token: null } },
    { url: `${API}/daily_sleep`, body: { data: [day(1)], next_token: 'a+b/c=' } },
    ...answers(),
  ] })
  assert.equal(Object.keys(run.docs['oura-daily-sleep']).length, 2)
  assert.equal(imports(run, 'daily_sleep')[1].query.start_date, '2026-06-10')
})

test('dates: a day further than asked, and at most 30 days of heart rates', async () => {
  const run = await testRun(adapter, { now: NOW, ...recent, responses: answers() })
  assert.deepEqual(imports(run, 'daily_sleep')[0].query, { start_date: '2026-06-10', end_date: '2026-06-16' })
  assert.deepEqual(imports(run, 'heartrate')[0].query, { start_datetime: '2026-06-09T21:00:00.000Z', end_datetime: '2026-06-15T09:00:00.000Z' })
  // rest mode that began long ago may have ended now
  assert.equal(imports(run, 'rest_mode_period')[0].query.start_date, '2026-03-12')
  const { size, overlap } = adapter.window
  assert.ok(size + overlap <= 30 * 86400e3)
})

test('years without data are passed, for all endpoints', async () => {
  let run
  let runs = 0
  do {
    run = await testRun(adapter, { now: NOW, world: run?.world, responses: answers({ daily_stress: [{ id: 'x', day: '2026-06-14', stress_high: 1 }] }) })
    assert.equal(run.status, 'ok')
    runs += 1
  } while (!run.caughtUp && runs < 20)
  assert.equal(run.caughtUp, true)
  assert.equal(Object.keys(run.docs['oura-daily-stress']).length, 1)
  assert.equal(run.world.store.progress('oura', 'tag').cursor.getTime(), ms(NOW))
})

test('the first run goes on from what is stored, separately for each endpoint', async () => {
  const first = await testRun(adapter, { now: NOW, ...recent, responses: answers({ daily_stress: [{ id: 'x', day: '2026-06-14' }] }) })
  const run = await testRun(adapter, { now: NOW, world: first.world, responses: answers() })
  assert.equal(imports(run, 'daily_stress')[0].query.start_date, '2026-06-07')
  assert.equal(imports(run, 'session')[0].query.start_date, '2014-12-25')
})

test('a refused endpoint is skipped, and goes on from the same place when it is allowed again', async () => {
  const refused = { url: `${API}/daily_spo2`, status: 403, body: { detail: 'invented' } }
  const first = await testRun(adapter, { now: NOW, ...recent, responses: [refused, ...answers({ daily_stress: [{ id: 'x', day: '2026-06-14' }] })] })
  assert.equal(first.status, 'ok')
  assert.equal(Object.keys(first.docs['oura-daily-stress']).length, 1)
  assert.ok(first.log.some((line) => /info daily spo2: .*refuses/.test(line)))
  const normal = await testRun(adapter, { now: NOW, world: first.world, responses: [refused, ...answers()] })
  assert.ok(normal.world.store.progress('oura', 'daily_stress').cursor)
  assert.equal(normal.world.store.progress('oura', 'daily_spo2').cursor, undefined)
  const allowed = await testRun(adapter, { now: NOW, world: first.world, responses: answers({ daily_spo2: [{ id: 'x', day: '2015-01-10', spo2_percentage: { average: 97.5 } }] }) })
  assert.equal(imports(allowed, 'daily_spo2')[0].query.start_date, '2014-12-25')
  assert.equal(Object.values(allowed.docs['oura-daily-spo2'])[0].dailySpo2.spo2_percentage.average, 97.5)
})

test('if everything is refused, the run fails', async () => {
  const run = await testRun(adapter, { now: NOW, responses: [{ url: API, status: 403, body: {} }] })
  assert.equal(run.status, 'failed')
  assert.match(run.errors[0].error.message, /membership/)
})

test('a broken endpoint is an error, but the others are imported', async () => {
  const run = await testRun(adapter, { now: NOW, ...recent, responses: [
    { url: `${API}/session`, status: 400, body: {} }, ...answers({ daily_activity: [activity] }),
  ] })
  assert.equal(run.status, 'partial')
  assert.deepEqual(run.errors.map((e) => e.stream), ['session'])
  assert.equal(Object.keys(run.docs['oura-daily-activity']).length, 1)
})

test('an old token is replaced, and a sign-in that is gone stops the run', async () => {
  const renewed = await testRun(adapter, { now: NOW, ...recent, responses: [{ url: API, status: 401, body: {}, times: 1 }, ...answers()] })
  assert.equal(renewed.status, 'ok')
  const gone = await testRun(adapter, { now: NOW, responses: [{ url: API, status: 401, body: {} }] })
  assert.equal(gone.status, 'failed')
  assert.equal(gone.errors[0].error.name, 'ConnectError')
  assert.equal(gone.requests.length, 2)
})

test('too many requests end the run already when the endpoints are tried', async () => {
  const run = await testRun(adapter, { now: NOW, ...recent, responses: [{ url: API, status: 429, headers: { 'retry-after': '600' }, body: {} }] })
  assert.deepEqual([run.status, run.busy, run.requests.length], ['failed', true, 1])
})
