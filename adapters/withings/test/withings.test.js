import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { sleepEvents } from '../index.js'

const API = 'https://wbsapi.withings.net'
const at = (time) => Date.parse(time) / 1000
const group = (id, more = {}) => ({
  grpid: id, date: at('2026-06-15T07:00:00+03:00'), created: at('2026-06-15T07:01:00+03:00'), category: 1,
  measures: [{ type: 1, value: 70123, unit: -3 }], ...more,
})
const night = {
  id: 77, date: '2026-06-15', startdate: at('2026-06-14T23:12:00+03:00'), enddate: at('2026-06-15T06:00:00+03:00'),
  modified: at('2026-06-15T06:10:00+03:00'), model: 32, timezone: 'Europe/Helsinki',
  data: { sleep_score: 80, sleep_latency: 600, waso: 300, wakeup_latency: 60, total_sleep_time: 23000, hr_average: 55 },
}
const part = {
  startdate: at('2026-06-14T23:12:00+03:00'), enddate: at('2026-06-14T23:21:00+03:00'), state: 2, model: 'Sleep Monitor', modified: at('2026-06-15T06:10:00+03:00'),
  hr: { [at('2026-06-14T23:12:00+03:00')]: 56 }, snoring: { [at('2026-06-14T23:12:00+03:00')]: 0 },
}
const reply = (body) => ({ status: 0, body })
const answers = ({ measures = [], nights = [], series = [part] } = {}) => [
  { url: `${API}/measure`, body: reply({ updatetime: at('2026-06-15T08:00:00+03:00'), measuregrps: measures }) },
  { url: `${API}/v2/sleep`, body: ({ form }) => reply({ series: form.action === 'getsummary' ? nights : series }) },
]

test('measures get their names, exact values and the group id', async () => {
  const run = await testRun(adapter, { responses: answers({ measures: [group(5, { comment: 'after a run' })] }) })
  assert.equal(run.status, 'ok')
  const doc = run.docs['withings-measure'][`${at('2026-06-15T07:00:00+03:00')}-5-1`]
  assert.equal(doc.withings.Weight, 70.123)
  assert.equal(doc.withings.group_id, 5)
  assert.equal(doc.withings.comment, 'after a run')
  assert.equal(doc.withings.updatetime, '2026-06-15T05:00:00.000Z')
  assert.equal(doc.event.created, '2026-06-15T07:01:00+03:00')
})

test('a measure type from the future is stored under its number', async () => {
  const run = await testRun(adapter, { responses: answers({ measures: [group(6, { measures: [{ type: 9999, value: 5, unit: 0 }] })] }) })
  assert.equal(Object.values(run.docs['withings-measure'])[0].withings.type_9999, 5)
})

test('all pages are read', async () => {
  const run = await testRun(adapter, { responses: [
    { url: `${API}/measure`, body: ({ form }) => reply(form.offset === '1'
      ? { updatetime: 1, measuregrps: [group(2)] } : { updatetime: 1, measuregrps: [group(1)], more: 1, offset: 1 }) },
    { url: `${API}/v2/sleep`, body: reply({ series: [] }) },
  ] })
  assert.equal(Object.keys(run.docs['withings-measure']).length, 2)
})

test('a year without data costs one request per import, and is passed', async () => {
  const run = await testRun(adapter, { responses: answers() })
  assert.equal(run.requests.length, 2)
  assert.equal(run.caughtUp, true)
  const again = await testRun(adapter, { responses: answers(), world: run.world, now: '2027-06-15T12:00:00+03:00' })
  assert.equal(again.requests.length, 2)
  assert.equal(Number(again.requests[0].form.lastupdate), at('2026-06-14T12:00:00+03:00'))
})

test('a night has a summary on the day it ends, and its details', async () => {
  const run = await testRun(adapter, { responses: answers({ nights: [night] }) })
  const summary = run.docs['withings-sleep-summary'][77]
  assert.equal(summary['@timestamp'], '2026-06-15T00:00:00+03:00')
  assert.equal(summary.event.start, '2026-06-14T23:12:00+03:00')
  assert.equal(summary.sleep.awake_seconds, 960)
  assert.equal(summary.sleep.duration_seconds, 24480)
  assert.equal(summary.withings.startdate, night.startdate * 1000)
  assert.equal('time_slice' in summary, false)
  const detail = run.requests.at(-1).form
  assert.deepEqual([detail.action, Number(detail.startdate), Number(detail.enddate)], ['get', night.startdate, night.enddate])
  assert.equal(Object.keys(run.docs['withings-sleep']).length, 5) // two values and three states
})

test('sleep is cut at every 5 minutes, and zeros are kept', () => {
  const events = [...sleepEvents(part)]
  const metrics = events.filter((e) => e.kind === 'metric')
  assert.deepEqual(metrics.map((e) => e.data.sleep), [{ hr: 56 }, { snoring: 0 }])
  assert.equal(metrics[0].id, `${part.startdate}-hr`)
  const states = events.filter((e) => e.kind === 'state')
  assert.deepEqual(states.map((e) => [e.start.format('HH:mm'), e.end.format('HH:mm')]), [['23:12', '23:15'], ['23:15', '23:20'], ['23:20', '23:21']])
  assert.equal(states[0].id, '2026-06-14T23:12:00+03:00-1')
  assert.deepEqual(states[2].data.sleep, { period_id: 3, state: { id: 2, name: 'deep' } })
  assert.equal('hr' in states[0].data.withings, false)
  assert.equal(states[0].data.withings.modified, Date.parse('2026-06-15T06:10:00+03:00')) // ms, like all stored so far
})

test('if the details fail, the night is read again next time', async () => {
  const failing = [answers()[0], { url: `${API}/v2/sleep`, body: ({ form }) => (form.action === 'get' ? { status: 601 } : reply({ series: [night] })) }]
  const run = await testRun(adapter, { responses: failing })
  assert.equal(run.status, 'partial')
  assert.match(run.errors[0].error.message, /too many requests/)
  assert.deepEqual(run.world.store.progress('withings', 'sleep').cursor, adapter.window.start.date) // where it began
  assert.ok(run.world.store.progress('withings', 'measure').cursor)
  const next = await testRun(adapter, { responses: answers({ nights: [night] }), world: run.world })
  assert.equal(next.status, 'ok')
  assert.equal(Object.keys(next.docs['withings-sleep']).length, 5)
})

test('years of nights are imported a hundred at a time, and Withings may say that it is enough', async () => {
  const nights = Array.from({ length: 250 }, (_, i) => ({ ...night, id: i, startdate: night.startdate - i * 86400, enddate: night.enddate - i * 86400 }))
  const read = []
  let allowed = Infinity
  const responses = [answers()[0], { url: `${API}/v2/sleep`, body: ({ form }) => {
    if (form.action === 'getsummary') return reply({ series: read.length ? [] : nights })
    if (allowed-- <= 0) return { status: 601 }
    read.push(Number(form.startdate))
    return reply({ series: [] })
  } }]
  let run = await testRun(adapter, { responses })
  assert.deepEqual([run.status, run.more, read.length], ['ok', true, 100])
  assert.equal(Object.keys(run.docs['withings-sleep-summary']).length, 250)
  allowed = 30
  run = await testRun(adapter, { responses, world: run.world })
  assert.deepEqual([run.status, run.more, read.length], ['ok', true, 130])
  run = await testRun(adapter, { responses, world: run.world }) // nothing is allowed any more
  assert.deepEqual([run.status, run.errors.length, run.busy], ['partial', 1, true])
  allowed = Infinity
  run = await testRun(adapter, { responses, world: run.world })
  run = await testRun(adapter, { responses, world: run.world })
  assert.deepEqual([run.status, run.more, read.length], ['ok', false, 250])
  assert.deepEqual(read, nights.map(({ startdate }) => startdate))
})

test('a night that Withings has looked at again doesn\'t get longer', async () => {
  const states = (run) => Object.values(run.docs['withings-sleep']).filter((doc) => doc.event.kind === 'state')
  const other = { ...part, model: 'Another device', startdate: part.startdate + 60, hr: {}, snoring: {} }
  const first = await testRun(adapter, { responses: answers({ nights: [night], series: [part, other] }) })
  assert.equal(states(first).length, 6)
  const corrected = { ...part, startdate: part.startdate + 120 }
  const second = await testRun(adapter, { responses: answers({ nights: [night], series: [corrected] }), world: first.world })
  assert.deepEqual(states(second).filter((doc) => doc.withings.model === part.model).map((doc) => doc.event.start.slice(11, 16)).sort(), ['23:14', '23:15', '23:20'])
  assert.equal(states(second).filter((doc) => doc.withings.model === other.model).length, 3)
})

test('values of arms and legs are kept apart', async () => {
  const measures = [2, 3].map((position) => ({ type: 174, value: position * 1000, unit: -3, position }))
  const run = await testRun(adapter, { responses: answers({ measures: [group(7, { measures })] }) })
  const { withings } = Object.values(run.docs['withings-measure'])[0]
  assert.deepEqual(withings.measures.map(({ position }) => position), [2, 3])
  assert.deepEqual(Object.entries(withings).filter(([name]) => /_[23]$/.test(name)).map(([, value]) => value), [2, 3])
})

test('an old token, which Withings reports in the body, is replaced', async () => {
  const run = await testRun(adapter, { responses: [
    { url: `${API}/measure`, body: { status: 401, error: 'invalid_token' }, times: 1 }, ...answers({ measures: [group(5)] }),
  ] })
  assert.equal(run.status, 'ok')
  assert.equal(run.requests[1].headers.get('authorization'), 'Bearer test-token-2')
})
