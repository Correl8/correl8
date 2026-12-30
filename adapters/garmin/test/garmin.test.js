import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import { select, timeOf } from '../fields.js'
import adapter, { activityEvent, dailyEvent, seriesEvents, sleepEvent, vo2MaxEvent } from '../index.js'

const API = 'https://personal.connectapi.garmin.com'
const NOW = '2026-06-15T12:00:00+03:00'
const ms = (time) => Date.parse(time)

const day = {
  uuid: 'invented-uuid', userProfilePk: 1234, calendarDate: '2026-06-14', includesWellnessData: true, includesActivityData: false,
  wellnessChronology: { startTimestampGmt: '2026-06-13T21:00:00.0', totalDurationInMillis: 86400000 },
  movement: { steps: { goal: 5000, value: 4000, distanceInMeters: 3000 }, pushes: {}, floorsAscended: { goal: 10 } },
  heartRate: { minValue: 50, maxValue: 120 }, hydration: {}, jetLag: {},
  stress: { avgLevel: 20, highStressProportion: 0.25, qualifier: 'INVENTED', newText: 'unknown' },
  bodyBattery: { latestValue: 40, featureVersion: '3.0' },
  respiration: { avgValue: 14, latestTimestampGmt: '2026-06-14T20:58:00.0' },
}
const night = {
  id: ms('2026-06-13T20:30:00Z'), userProfilePK: 1234, calendarDate: '2026-06-14', sleepTimeSeconds: 27000, sleepFromDevice: true,
  sleepStartTimestampGMT: ms('2026-06-13T20:30:00Z'), sleepEndTimestampGMT: ms('2026-06-14T04:15:00Z'),
  sleepStartTimestampLocal: ms('2026-06-13T23:30:00Z'), sleepEndTimestampLocal: ms('2026-06-14T07:15:00Z'),
  autoSleepStartTimestampGMT: null, averageRespirationValue: 13, sleepScoreFeedback: 'INVENTED',
  sleepScores: { overall: { value: 70, qualifierKey: 'FAIR' }, remPercentage: { value: 20, qualifierKey: 'GOOD', optimalStart: 21, idealStartInSeconds: 5670.5 } },
}
const run = {
  activityId: 111, activityName: 'Invented run', startTimeLocal: '2026-06-14 18:00:00', startTimeGMT: '2026-06-14 15:00:00', endTimeGMT: '2026-06-14 15:31:00',
  activityType: { typeId: 1, typeKey: 'running', parentTypeId: 17 }, distance: 5000, elapsedDuration: 1860.5, calories: 300,
  startLatitude: 10.5, startLongitude: 20.5, endLatitude: 10.25, endLongitude: 20.25,
  ownerId: 1234, ownerFullName: 'Invented Person', privacy: { typeId: 2, typeKey: 'private' }, beginTimestamp: ms('2026-06-14T15:00:00Z'), sportTypeId: 1,
  splitSummaries: [{ splitType: 'INTERVAL', distance: 5000, averageSpeed: 2.7 }], favorite: false, aNewNumber: 3,
}
const heartRates = (date) => ({ calendarDate: date, heartRateValues: [[ms(`${date}T09:00:00Z`), 60], [ms(`${date}T09:02:00Z`), null], [ms(`${date}T09:04:00Z`), 62]] })

/** Answers of all endpoints, and nothing where nothing is given. */
const answers = ({ days = [], nights = [], vo2 = [], activities = [], battery = [], heart = () => undefined } = {}) => [
  { url: `${API}/usersummary-service/v2/dailysummaries?`, body: { data: days } },
  { url: `${API}/sleep-service/sleep/dailySleepSummariesByDate?`, body: nights },
  { url: `${API}/metrics-service/metrics/maxmet/daily/`, body: vo2 },
  { url: `${API}/activitylist-service/activities/search/activities?`, body: ({ query }) => {
    const all = typeof activities === 'function' ? activities() : activities
    return all.slice?.(Number(query.start), Number(query.start) + Number(query.limit)) ?? all
  } },
  { url: `${API}/wellness-service/wellness/bodyBattery/reports/daily?`, body: battery },
  { url: `${API}/wellness-service/wellness/dailyHeartRate?`, body: ({ query }) => heart(query.date) },
]
const recent = { now: NOW, from: '2026-06-14T00:00:00+03:00' }
const asked = ({ requests }, path) => requests.filter(({ url }) => url.pathname.includes(path))

test('times are in UTC, whether they say so or not', () => {
  for (const time of ['2026-06-14T01:02:03.0', '2026-06-14 01:02:03', '2026-06-14T04:02:03+03:00', ms('2026-06-14T01:02:03Z')]) {
    assert.equal(timeOf(time).toISOString(), '2026-06-14T01:02:03.000Z')
  }
})

test('only known fields and numbers are picked', () => {
  const fields = { name: 'keyword', at: 'date', inner: { '*': 'double' }, '*': 'double' }
  assert.deepEqual(select({
    name: 5, at: '2026-06-14T01:02:03.0', inner: { a: 1, b: 'text' }, n: 0, none: null, text: 'x', other: { a: 1 }, startLatitude: 1, ownerId: 1, userProfilePK: 1, xGMT: 1,
  }, fields), { name: '5', at: '2026-06-14T01:02:03.000Z', inner: { a: 1 }, n: 0 })
})

test('a day', () => {
  const event = dailyEvent(day)
  assert.equal(event.id, '2026-06-14')
  assert.equal(event.start.format(), '2026-06-14T00:00:00+03:00')
  assert.deepEqual(event.data.garmin.daily, {
    calendarDate: '2026-06-14', movement: { steps: { goal: 5000, value: 4000, distanceInMeters: 3000 }, pushes: {}, floorsAscended: { goal: 10 } },
    heartRate: { minValue: 50, maxValue: 120 }, hydration: {}, stress: { avgLevel: 20, highStressProportion: 0.25, qualifier: 'INVENTED' },
    bodyBattery: { latestValue: 40, featureVersion: '3.0' }, respiration: { avgValue: 14, latestTimestampGmt: '2026-06-14T20:58:00.000Z' },
  })
  assert.equal(event.original, day)
  assert.equal(dailyEvent({ ...day, includesWellnessData: false }), undefined)
})

test('a night belongs to the day when it ends', async () => {
  const { docs } = await testRun(adapter, { ...recent, responses: answers({ nights: [night, { calendarDate: '2026-06-15', sleepStartTimestampGMT: null }] }) })
  assert.deepEqual(Object.keys(docs['garmin-sleep']), ['2026-06-14'])
  const doc = docs['garmin-sleep']['2026-06-14']
  assert.equal(doc['@timestamp'], '2026-06-14T00:00:00+03:00')
  assert.equal(doc.event.start, '2026-06-13T23:30:00+03:00')
  assert.equal(doc.event.end, '2026-06-14T07:15:00+03:00')
  assert.equal(doc.event.timezone, '+03:00')
  assert.deepEqual(doc.garmin.sleep, {
    calendarDate: '2026-06-14', sleepTimeSeconds: 27000, sleepFromDevice: true, averageRespirationValue: 13, sleepScoreFeedback: 'INVENTED',
    sleepStartTimestampGMT: '2026-06-13T20:30:00.000Z', sleepEndTimestampGMT: '2026-06-14T04:15:00.000Z',
    sleepScores: { overall: { value: 70, qualifierKey: 'FAIR' }, remPercentage: { value: 20, qualifierKey: 'GOOD' } },
  })
})

test('an activity: place, time zone, and nothing about the owner', () => {
  const { id, start, end, event, data } = activityEvent(run)
  assert.deepEqual([id, start.toISOString(), end.toISOString(), event], [111, '2026-06-14T15:00:00.000Z', '2026-06-14T15:31:00.000Z', { timezone: '+03:00' }])
  assert.deepEqual(data, {
    garmin: { activity: {
      activityId: '111', activityName: 'Invented run', activityType: { typeKey: 'running' }, distance: 5000, elapsedDuration: 1860.5, calories: 300,
      splitSummaries: [{ splitType: 'INTERVAL', distance: 5000, averageSpeed: 2.7 }], favorite: false, aNewNumber: 3, endLocation: '10.25,20.25',
    } },
    position: { geo: { location: '10.5,20.5' } },
  })
  const indoors = activityEvent({ activityId: 1, startTimeGMT: '2026-06-14 15:00:00', startTimeLocal: '2026-06-14 11:30:00', elapsedDuration: 60.5 })
  assert.equal(indoors.end.toISOString(), '2026-06-14T15:01:00.500Z')
  assert.deepEqual([indoors.event, 'position' in indoors.data], [{ timezone: '-03:30' }, false])
})

test('VO2 max of a day, for running or cycling', () => {
  const generic = { calendarDate: '2026-06-14', vo2MaxPreciseValue: 40.5, vo2MaxValue: 41, sport: 'RUNNING', subSport: 'GENERIC' }
  assert.deepEqual(vo2MaxEvent({ generic, cycling: null }).data, { garmin: { vo2Max: { generic } } })
  assert.equal(vo2MaxEvent({ generic: null, cycling: generic }).id, '2026-06-14')
  assert.equal(vo2MaxEvent({ generic: null, cycling: null }), undefined)
})

test('a series leaves out the times without a value', () => {
  const events = seriesEvents(heartRates('2026-06-14').heartRateValues, 'heartRate')
  assert.deepEqual(events.map(({ id, data }) => [id, data]), [
    [ms('2026-06-14T09:00:00Z'), { garmin: { heartRate: { value: 60 } } }], [ms('2026-06-14T09:04:00Z'), { garmin: { heartRate: { value: 62 } } }],
  ])
  assert.deepEqual(seriesEvents(undefined, 'heartRate'), [])
})

test('a run reads all streams, and a second one changes nothing', async () => {
  const responses = answers({
    days: [day, { ...day, calendarDate: '2026-06-15', heartRate: {} }], nights: [night], activities: [run], heart: heartRates,
    vo2: [{ generic: { calendarDate: '2026-06-14', vo2MaxValue: 41 }, cycling: null }],
    battery: [{ date: '2026-06-14', bodyBatteryValuesArray: [[ms('2026-06-14T05:00:00Z'), 80], [ms('2026-06-14T15:00:00Z'), 30]] }],
  })
  const first = await testRun(adapter, { ...recent, responses })
  assert.equal(first.status, 'ok')
  assert.deepEqual(Object.entries(first.docs).map(([index, docs]) => [index, Object.keys(docs).length]), [
    ['garmin-daily', 2], ['garmin-sleep', 1], ['garmin-vo2max', 1], ['garmin-activity', 1], ['garmin-body-battery', 2], ['garmin-heartrate', 2],
  ])
  assert.equal(first.requests[0].headers.get('authorization'), 'Bearer test-token-1')
  assert.deepEqual(asked(first, 'dailyHeartRate').map(({ query }) => query.date), ['2026-06-14'], 'only days that have a heart rate')
  const second = await testRun(adapter, { ...recent, responses, world: first.world })
  assert.deepEqual(second.docs, first.docs)
})

test('no request asks for more than 28 days', async () => {
  const { requests, status } = await testRun(adapter, { now: NOW, from: '2026-01-01T00:00:00+02:00', responses: answers() })
  assert.equal(status, 'ok')
  const lengths = requests.map(({ url, query }) => {
    const [from, to] = query.startDate ? [query.startDate, query.endDate] : url.pathname.split('/').slice(-2)
    return (ms(to) - ms(from)) / 86400e3 + 1
  })
  assert.ok(Math.max(...lengths) <= 28)
  // and with the overlap of a scheduled run, which a period given by hand doesn't have
  const { size, overlap } = adapter.window
  assert.ok((size + overlap) / 86400e3 + 3 <= 28)
})

test('empty answers are fine', async () => {
  const { status, indexed } = await testRun(adapter, { ...recent, responses: [{ url: API, body: undefined }] })
  assert.deepEqual([status, indexed], ['ok', 0])
})

test('activities are read page by page; a deleted one goes away, but not one of another period', async () => {
  const older = { ...run, activityId: 5, startTimeGMT: '2026-05-01 15:00:00', endTimeGMT: '2026-05-01 16:00:00' }
  const many = Array.from({ length: 100 }, (_, i) => ({ ...run, activityId: 1000 + i }))
  const first = await testRun(adapter, { ...recent, responses: answers({ activities: [older, run, ...many] }) })
  assert.deepEqual(asked(first, 'search').map(({ query }) => [query.start, query.startDate, query.endDate]), [
    ['0', '2026-06-13', '2026-06-16'], ['100', '2026-06-13', '2026-06-16'],
  ])
  assert.equal(Object.keys(first.docs['garmin-activity']).length, 102)
  const second = await testRun(adapter, { ...recent, responses: answers({ activities: many }), world: first.world })
  assert.equal(second.docs['garmin-activity'][111], undefined)
  assert.equal(Object.keys(second.docs['garmin-activity']).length, 101)
  // an answer that isn't a list says nothing about what is gone
  const third = await testRun(adapter, { ...recent, responses: answers({ activities: { message: 'invented' } }), world: first.world })
  assert.equal(third.status, 'partial')
  assert.equal(Object.keys(third.docs['garmin-activity']).length, 101)
})

test('details that Garmin has forgotten stay here', async () => {
  const full = answers({ days: [day], heart: heartRates, battery: [{ bodyBatteryValuesArray: [[ms('2026-06-14T05:00:00Z'), 80]] }] })
  const first = await testRun(adapter, { ...recent, responses: full })
  const second = await testRun(adapter, { ...recent, responses: answers({ days: [day] }), world: first.world })
  assert.deepEqual(second.docs, first.docs)
  assert.equal(Object.keys(second.docs['garmin-heartrate']).length, 2)
})

test('too many requests: the days before are kept, nothing more is asked, and the next run goes on', async () => {
  const days = ['2026-06-13', '2026-06-14', '2026-06-15'].map((calendarDate) => ({ ...day, calendarDate }))
  const limited = answers({ days, heart: heartRates })
  limited.unshift({ url: (url) => url.searchParams.get('date') === '2026-06-14', status: 429, headers: { 'retry-after': '3600' }, body: {}, times: 1 })
  const first = await testRun(adapter, { now: NOW, ...recent, from: '2026-06-13T00:00:00+03:00', responses: limited })
  assert.deepEqual([first.status, first.busy], ['partial', true])
  assert.deepEqual(asked(first, 'dailyHeartRate').map(({ query }) => query.date), ['2026-06-13', '2026-06-14'])
  assert.equal(Object.keys(first.docs['garmin-heartrate']).length, 2)
  const next = await testRun(adapter, { now: NOW, ...recent, from: '2026-06-13T00:00:00+03:00', responses: answers({ days, heart: heartRates }), world: first.world })
  assert.equal(next.status, 'ok')
  assert.equal(Object.keys(next.docs['garmin-heartrate']).length, 6)
})
