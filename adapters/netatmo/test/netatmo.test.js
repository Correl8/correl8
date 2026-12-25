import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { readingEvent, sampleEvent, samplesOf } from '../index.js'

const API = 'https://api.netatmo.com/api'
const NOW = '2026-06-15T12:00:00+03:00'
const HALF_HOUR = 1800
const at = (time) => Date.parse(time) / 1000

const outdoor = (more = {}) => ({
  _id: '02:00:00:00:00:01', type: 'NAModule1', module_name: 'Outdoor', data_type: ['Temperature', 'Humidity'],
  last_setup: at('2020-01-01T10:00:00+02:00'), reachable: true, firmware: 50, rf_status: 70, battery_vp: 5500, battery_percent: 60,
  last_message: at('2026-06-15T11:52:00+03:00'), last_seen: at('2026-06-15T11:51:00+03:00'),
  dashboard_data: {
    time_utc: at('2026-06-15T11:50:07+03:00'), Temperature: 0, Humidity: 60, min_temp: -1.5, max_temp: 9,
    date_min_temp: at('2026-06-15T04:00:00+03:00'), date_max_temp: at('2026-06-15T11:00:00+03:00'), temp_trend: 'up',
  },
  ...more,
})
const station = (modules = [outdoor()], more = {}) => ({
  _id: '70:ee:50:00:00:01', type: 'NAMain', module_name: 'Indoor', station_name: 'Invented', wifi_status: 55,
  date_setup: at('2020-01-01T10:00:00+02:00'), last_setup: at('2020-01-01T10:00:00+02:00'), last_status_store: at('2026-06-15T11:53:00+03:00'),
  data_type: ['Temperature', 'CO2', 'Humidity', 'Noise', 'Pressure'],
  place: { altitude: 10, city: 'Nowhere', country: 'FI', timezone: 'Europe/Helsinki', location: [24.5, 60.5] },
  dashboard_data: { time_utc: at('2026-06-15T11:52:30+03:00'), Temperature: 21.5, CO2: 500, Humidity: 40, Noise: 35, Pressure: 1013.2, AbsolutePressure: 1011 },
  modules, ...more,
})
/** Plays getmeasure: a value for every half hour from `since`, at most `limit`, in either form. */
const history = ({ since = 0, optimize = false } = {}) => ({ query }) => {
  const count = query.type.split(',').length
  const samples = []
  for (let time = Math.max(Number(query.date_begin), since); time <= Number(query.date_end) && samples.length < Number(query.limit); time += HALF_HOUR) {
    samples.push([time, Array(count).fill(20)])
  }
  if (!optimize) return { status: 'ok', body: samples.length ? Object.fromEntries(samples) : [] }
  return { status: 'ok', body: samples.length ? [{ beg_time: samples[0][0], step_time: HALF_HOUR, value: samples.map(([, values]) => values) }] : [] }
}
const answers = (devices, measure = () => ({ body: [] })) => [
  { url: `${API}/getstationsdata`, body: { status: 'ok', body: { devices } } },
  { url: `${API}/getmeasure`, body: measure },
]
const measureRequests = (run, module) => run.requests.filter((r) => r.url.pathname.endsWith('getmeasure') && (r.query.module_id ?? r.query.device_id) === module)
const near = { from: '2026-06-15T00:00:00+03:00' }

test('a reading has the id of the old documents, times in ms and the state of the device', () => {
  const event = readingEvent(outdoor())
  assert.equal(event.id, '2026-06-15T11:50:07+03:00-02:00:00:00:00:01')
  assert.equal(event.data.id, event.id)
  const { netatmo } = event.data
  assert.equal(netatmo._id, '02:00:00:00:00:01')
  assert.equal(netatmo.battery_vp, 5500)
  assert.equal(netatmo.last_seen, Date.parse('2026-06-15T11:51:00+03:00'))
  assert.equal(netatmo.dashboard_data.time_utc, Date.parse('2026-06-15T11:50:07+03:00'))
  assert.equal(netatmo.dashboard_data.date_min_temp, Date.parse('2026-06-15T04:00:00+03:00'))
  assert.equal(netatmo.dashboard_data.Temperature, 0)
  assert.equal('date_setup' in netatmo, false)
  assert.equal(event.original.last_seen, at('2026-06-15T11:51:00+03:00')) // as Netatmo gave it
})

test('a module that can\'t be reached is stored with the time of its last message, one that never sent anything isn\'t', () => {
  const { dashboard_data, ...silent } = outdoor({ reachable: false })
  assert.equal(readingEvent(silent).id, '2026-06-15T11:52:00+03:00-02:00:00:00:00:01')
  const { last_message, ...never } = silent
  assert.equal(readingEvent(never), undefined)
})

test('the station is stored without its modules', () => {
  const event = readingEvent(station())
  assert.equal('modules' in event.data.netatmo, false)
  assert.equal('modules' in event.original, false)
  assert.equal(event.event.timezone, 'Europe/Helsinki')
})

test('both forms of an answer give the same samples', () => {
  const plain = { 1780000200: [1, 2], 1780002000: [3, null] }
  const optimized = [{ beg_time: 1780000200, step_time: 1800, value: [[1, 2], [3, null]] }]
  assert.deepEqual(samplesOf(optimized), samplesOf(plain))
  assert.deepEqual(samplesOf(optimized), [[1780000200, [1, 2]], [1780002000, [3, null]]])
  // pieces with a gap between them, and a piece of one sample, which has no step
  assert.deepEqual(samplesOf([{ beg_time: 100, value: [[1]] }, { beg_time: 9000, step_time: 1800, value: [[2], [3]] }]).map(([time]) => time), [100, 9000, 10800])
  assert.deepEqual([samplesOf([]), samplesOf(undefined), samplesOf({})], [[], [], []])
})

test('a sample has the names of a reading, and nothing that isn\'t known about the past', () => {
  const event = sampleEvent(station(), at('2025-10-26T03:30:00+02:00'), { temperature: 0, co2: null, humidity: 40, noise: 35, pressure: 1013 })
  assert.equal(event.id, '2025-10-26T03:30:00+02:00-70:ee:50:00:00:01-30min') // the second 3:30 of that night
  assert.deepEqual(event.data.netatmo.dashboard_data, { time_utc: Date.parse('2025-10-26T01:30:00Z'), Temperature: 0, Humidity: 40, Noise: 35, Pressure: 1013 })
  assert.equal(event.data.netatmo.module_name, 'Indoor')
  assert.equal(event.end.diff(event.start, 'minute'), 30)
  for (const name of ['wifi_status', 'last_status_store', 'modules']) assert.equal(name in event.data.netatmo, false)
  assert.equal(sampleEvent(station(), 1780000200, { temperature: null, co2: null }), undefined)
})

test('a station and a module: history and the present, each asked for what it measures', async () => {
  for (const optimize of [false, true]) {
    const run = await testRun(adapter, { now: NOW, ...near, responses: answers([station()], history({ optimize })) })
    assert.equal(run.status, 'ok')
    const docs = run.docs.netatmo
    assert.equal(Object.keys(docs).length, 2 * 25 + 2)
    assert.equal(docs['2026-06-15T11:30:00+03:00-02:00:00:00:00:01-30min'].netatmo.dashboard_data.Humidity, 20)
    assert.equal(docs['2026-06-15T11:50:07+03:00-02:00:00:00:00:01'].netatmo.rf_status, 70)
    const [main] = measureRequests(run, '70:ee:50:00:00:01')
    assert.equal(main.query.type, 'temperature,co2,humidity,noise,pressure')
    assert.equal('module_id' in main.query, false)
    const [module] = measureRequests(run, '02:00:00:00:00:01')
    assert.equal(module.query.device_id, '70:ee:50:00:00:01')
    assert.equal(module.query.type, 'temperature,humidity')
    assert.deepEqual([module.query.scale, module.query.real_time], ['30min', 'true'])
  }
})

test('rain and wind get their names, and an unknown kind of data is left out of the question', async () => {
  const wind = outdoor({ _id: '06:00:00:00:00:01', module_name: 'Wind', data_type: ['Wind', 'Sunshine'], dashboard_data: undefined, last_message: undefined })
  const rain = outdoor({ _id: '05:00:00:00:00:01', module_name: 'Rain', data_type: ['Rain'], dashboard_data: undefined, last_message: undefined })
  const run = await testRun(adapter, { now: NOW, ...near, responses: answers([station([wind, rain])], history()) })
  const doc = (id) => run.docs.netatmo[`2026-06-15T11:00:00+03:00-${id}-30min`].netatmo.dashboard_data
  assert.deepEqual(Object.keys(doc('06:00:00:00:00:01')), ['time_utc', 'WindStrength', 'WindAngle', 'GustStrength', 'GustAngle'])
  assert.deepEqual(Object.keys(doc('05:00:00:00:00:01')), ['time_utc', 'Rain', 'sum_rain'])
})

test('a reading at a full half hour is not replaced by the mean of that half hour', async () => {
  const exact = station([])
  exact.dashboard_data = { ...exact.dashboard_data, time_utc: at('2026-06-15T11:30:00+03:00') }
  const first = await testRun(adapter, { now: NOW, ...near, responses: answers([exact], history()) })
  const run = await testRun(adapter, { now: '2026-06-15T13:00:00+03:00', ...near, world: first.world, responses: answers([station([])], history()) })
  assert.ok(run.docs.netatmo['2026-06-15T11:30:00+03:00-70:ee:50:00:00:01'].netatmo.wifi_status)
  assert.ok(run.docs.netatmo['2026-06-15T11:30:00+03:00-70:ee:50:00:00:01-30min'])
})

test('a module without data doesn\'t stop anything', async () => {
  const unknown = outdoor({ _id: '09:00:00:00:00:01', data_type: undefined, dashboard_data: undefined, last_message: undefined })
  const run = await testRun(adapter, { now: NOW, ...near, responses: answers([station([unknown, outdoor()])]) })
  assert.equal(run.status, 'ok')
  assert.equal(measureRequests(run, '09:00:00:00:00:01').length, 0)
  assert.equal(Object.keys(run.docs.netatmo).length, 2) // only the readings
})

test('a gap of 20 months fills itself, for each module from where it ends, with few requests', async () => {
  // the last documents: the station's on 27 April, the module's a week earlier
  const old = (device, time) => testRun(adapter, {
    now: time, from: new Date(Date.parse(time) - 60e3), world: old.world,
    responses: answers([{ ...device, modules: [], dashboard_data: { time_utc: at(time) - 1, Temperature: 1 } }]),
  }).then((run) => { old.world = run.world })
  await old(station(), '2025-04-27T10:00:00+03:00')
  await old(outdoor(), '2025-04-20T10:00:00+03:00')

  const asked = { '70:ee:50:00:00:01': [], '02:00:00:00:00:01': [] }
  const responses = answers([station()], ({ query }) => {
    asked[query.module_id ?? query.device_id].push([Number(query.date_begin), Number(query.date_end)])
    return { body: { [query.date_end]: [20, 20] } }
  })
  let run
  let runs = 0
  do {
    run = await testRun(adapter, { now: '2026-12-25T12:00:00+02:00', world: old.world, responses })
    assert.equal(run.status, 'ok')
    assert.ok(run.requests.length <= 1 + 2 * 6, `${run.requests.length} requests`)
    runs += 1
  } while (!run.caughtUp)
  assert.equal(runs, 6)
  assert.equal(asked['70:ee:50:00:00:01'][0][0], at('2025-04-24T09:30:00+03:00'))
  assert.equal(asked['02:00:00:00:00:01'][0][0], at('2025-04-17T09:30:00+03:00'))
  for (const periods of Object.values(asked)) {
    assert.ok(periods.every(([begin], i) => i === 0 || begin < periods[i - 1][1]), 'a hole between two periods')
    assert.equal(periods.at(-1)[1], at('2026-12-25T12:00:00+02:00'))
  }
})

test('a window with its overlap fits in one answer', async () => {
  const { size, overlap } = adapter.window
  assert.ok((size + overlap) / (HALF_HOUR * 1000) + 1 <= 1024)
})

test('if the history fails, the present isn\'t stored, because it would hide the gap', async () => {
  const run = await testRun(adapter, { now: NOW, responses: [
    answers([station([])])[0], { url: `${API}/getmeasure`, status: 403, body: { error: { code: 26, message: 'invented' } } },
  ] })
  assert.equal(run.status, 'failed')
  assert.deepEqual(run.docs.netatmo, {})
  assert.deepEqual(run.world.store.progress('netatmo', '70:ee:50:00:00:01').cursor, adapter.window.start.date) // where it began
})

test('one module that fails leaves the others alone', async () => {
  const run = await testRun(adapter, { now: NOW, from: '2026-06-15T00:00:00+03:00', responses: [
    { url: (u) => u.searchParams.get('module_id') === '02:00:00:00:00:01', status: 400, body: { error: { code: 21 } } },
    ...answers([station([outdoor(), outdoor({ _id: '03:00:00:00:00:01', module_name: 'Bedroom' })])], history()),
  ] })
  assert.equal(run.status, 'partial')
  assert.deepEqual(run.errors.map((e) => e.stream), ['02:00:00:00:00:01'])
  assert.ok(run.docs.netatmo['2026-06-15T11:00:00+03:00-03:00:00:00:00:01-30min'])
})

test('an expired token, which Netatmo reports with 403 and a code, is replaced', async () => {
  const run = await testRun(adapter, { now: NOW, ...near, responses: [
    { url: `${API}/getstationsdata`, status: 403, times: 1, body: { error: { code: 3, message: 'Access token expired' } } },
    ...answers([station([])]),
  ] })
  assert.equal(run.status, 'ok')
  assert.equal(run.requests[1].headers.get('authorization'), 'Bearer test-token-2')
})
