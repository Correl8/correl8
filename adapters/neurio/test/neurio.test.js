import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Store } from 'correl8'
import { MemoryElastic, TEST_SECRET, testRun } from 'correl8/testkit'
import adapter, { applianceEvent } from '../index.js'

const API = 'https://api.neur.io/v1'
const MINUTE = 60e3
const DAY = 24 * 60 * MINUTE
const settings = { clientId: 'invented-client', clientSecret: 'invented-secret' }
const user = { createdAt: '2014-01-01T00:00:00Z', locations: [{ id: 'home', sensors: [{ id: 'sensor-a' }, { sensorType: 'without an id' }] }] }

/** A meter with a reading every 5 minutes; `counter(time)` gives its value, or undefined for none. */
const readings = (from, to, counter) => {
  const result = []
  for (let time = Date.parse(from); time <= Date.parse(to); time += 5 * MINUTE) {
    const value = counter(time)
    if (value !== undefined) result.push({ timestamp: new Date(time).toISOString(), consumptionPower: 400, consumptionEnergy: value })
  }
  return result
}
const steady = (time) => 1e6 + (time - Date.parse('2024-01-01T00:00:00Z')) / 5 / MINUTE * 1000 // 1000 Ws in 5 minutes

/** Answers like the service: only what was asked for, page by page, and never more than 24 hours. */
const service = ({ samples = [], stats = [], events = [], ...more } = {}) => {
  const within = (items, field) => ({ query }) => {
    const [start, end] = [Date.parse(query.start), Date.parse(query.end)]
    assert.ok(end - start < DAY, 'more than 24 hours')
    const found = items.filter((item) => Date.parse(item[field]) >= start && Date.parse(item[field]) <= end)
    return query.page ? found.slice((query.page - 1) * query.perPage, query.page * query.perPage) : found
  }
  return [
    ...(more.first ?? []),
    { url: `${API}/oauth2/token`, method: 'POST', body: { access_token: 'token-1' } },
    { url: `${API}/users/current`, body: more.user ?? user },
    { url: `${API}/samples/stats`, body: within(stats, 'start') },
    { url: `${API}/samples?`, body: within(samples, 'timestamp') },
    { url: `${API}/appliances/events`, body: within(events, 'start') },
  ]
}
const STREAMS = ['samples/sensor-a', 'energy/sensor-a', 'appliances/home']
/** Goes on from the cursor, without a state: like production, which has documents up to there. */
const run = (responses, { cursor = '2024-07-03T00:00:00Z', now = '2024-07-05T12:00:00Z', world, ...options } = {}) => {
  if (!world) {
    world = { elastic: new MemoryElastic(), store: new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => world.clock() }) }
    for (const stream of STREAMS) world.store.saveProgress('neurio', stream, { cursor: new Date(cursor) })
  }
  return testRun(adapter, { settings, responses, now, world, ...options })
}
const consumption = (result) => Object.values(result.docs['neurio-samples']).map((doc) => doc.neurio.energy.consumption)
const requests = (result, path) => result.requests.filter(({ url }) => url.pathname === `/v1${path}`)

test('consumption is the difference from the reading before, over pages and windows', async () => {
  const samples = readings('2024-07-01T00:00:00Z', '2024-07-05T12:00:00Z', steady)
  const result = await run(service({ samples }))
  assert.equal(result.status, 'ok')
  assert.ok(result.windows > 6)
  const values = consumption(result)
  assert.ok(values.length > 2.5 * 288)
  assert.deepEqual([...new Set(values)], [1000])

  const doc = result.docs['neurio-samples']['2024-07-04T21:00:00.000Z']
  assert.equal(doc['@timestamp'], '2024-07-05T00:05:00+03:00')
  assert.equal(doc.event.start, '2024-07-05T00:00:00+03:00')
  assert.equal(doc.event.duration, 300e9)
  assert.equal(doc.date_details.day_of_month, 5)
  assert.deepEqual(doc.neurio, {
    energy: { cumulativeConsumption: steady(Date.parse('2024-07-04T21:05:00Z')), consumption: 1000, generation: null, net: 1000 },
    power: { consumption: 400, generation: null, net: 400 },
  })
})

test('later runs go on from the last reading, and never replace a value with nothing', async () => {
  const samples = readings('2024-07-01T00:00:00Z', '2024-07-05T14:00:00Z', steady)
  const { world } = await run(service({ samples }))
  for (const now of ['2024-07-05T12:03:00Z', '2024-07-05T12:20:00Z', '2024-07-05T12:20:10Z', '2024-07-05T14:00:10Z']) {
    const next = await run(service({ samples }), { world, now })
    assert.equal(next.status, 'ok')
    assert.deepEqual([...new Set(consumption(next))], [1000])
  }
  assert.ok(world.elastic.get('test-neurio-samples').docs.has('2024-07-05T13:55:00.000Z'))
})

test('the order of the answer doesn\'t matter', async () => {
  const samples = readings('2024-07-01T00:00:00Z', '2024-07-05T12:00:00Z', steady).reverse()
  assert.deepEqual([...new Set(consumption(await run(service({ samples }))))], [1000])
})

test('a meter that starts again from zero gives no difference, and goes on from there', async () => {
  const reset = Date.parse('2024-07-04T06:00:00Z')
  const counter = (time) => (time < reset ? steady(time) : (time - reset) / 5 / MINUTE * 10)
  const { docs } = await run(service({ samples: readings('2024-07-02T00:00:00Z', '2024-07-05T12:00:00Z', counter) }))
  const energy = (time) => docs['neurio-samples'][time].neurio.energy
  assert.equal(energy('2024-07-04T05:50:00.000Z').consumption, 1000)
  assert.deepEqual(energy('2024-07-04T05:55:00.000Z'), { cumulativeConsumption: null, consumption: null, generation: null, net: null })
  assert.equal(energy('2024-07-04T06:00:00.000Z').consumption, 10)
})

test('a reading equal to the one before means 0, not unknown', async () => {
  const samples = readings('2024-07-02T00:00:00Z', '2024-07-05T12:00:00Z', () => 5000)
  assert.deepEqual([...new Set(consumption(await run(service({ samples }))))], [0])
})

test('a reading without a counter is stored, and doesn\'t break the next difference', async () => {
  const samples = readings('2024-07-02T00:00:00Z', '2024-07-05T12:00:00Z', steady)
  delete samples.find(({ timestamp }) => timestamp === '2024-07-04T06:00:00.000Z').consumptionEnergy
  const { docs } = await run(service({ samples }))
  assert.equal(docs['neurio-samples']['2024-07-04T05:55:00.000Z'].neurio.energy.consumption, null)
  assert.equal(docs['neurio-samples']['2024-07-04T05:55:00.000Z'].neurio.power.consumption, 400)
  assert.equal(docs['neurio-samples']['2024-07-04T06:00:00.000Z'].neurio.energy.consumption, 2000)
})

test('two years without data are passed in one run, and the counter goes on where it was', async () => {
  const [stop, start] = ['2022-07-03T10:00:00Z', '2024-07-05T10:00:00Z']
  const samples = [...readings('2022-07-03T00:00:00Z', stop, steady), ...readings(start, '2024-07-05T12:00:00Z', steady)]
  const result = await run(service({ samples }), { cursor: stop }) // the newest document, as in production
  assert.equal(result.status, 'ok')
  assert.equal(result.caughtUp, true)
  assert.ok(requests(result, '/samples').length < 780)
  const values = consumption(result)
  assert.equal(values.includes(null), false)
  assert.equal(result.docs['neurio-samples']['2024-07-05T09:55:00.000Z'].neurio.energy.consumption, steady(Date.parse(start)) - steady(Date.parse(stop)))
})

test('without any progress, each index tells where to go on, and no stored value is lost', async () => {
  const samples = readings('2024-07-01T00:00:00Z', '2024-07-05T12:00:00Z', steady)
  const stats = [{ start: '2024-07-04T10:00:00.000Z', end: '2024-07-04T10:05:00.000Z', consumptionEnergy: 5000 }]
  const events = [{ id: 'event-1', start: '2024-07-03T10:00:00.000Z', end: '2024-07-03T10:17:00.000Z' }]
  const { world } = await run(service({ samples, stats, events }))
  world.store.resetProgress('neurio')
  const result = await run(service({ samples, stats, events }), { world })
  assert.equal(requests(result, '/samples')[0].query.start, '2024-07-05T10:55:00.000Z') // an hour before the newest
  assert.equal(requests(result, '/samples/stats')[0].query.start, '2024-07-04T09:00:00.000Z')
  assert.equal(requests(result, '/appliances/events')[0].query.start, '2024-07-03T09:00:00.000Z')
  assert.deepEqual([...new Set(consumption(result))], [1000])
})

test('importing an old period again changes nothing, there or in later runs', async () => {
  const pause = [Date.parse('2024-07-03T12:00:00Z'), Date.parse('2024-07-04T06:00:00Z')]
  const samples = readings('2024-07-01T00:00:00Z', '2024-07-06T00:00:00Z', (time) => (time > pause[0] && time < pause[1] ? undefined : steady(time)))
  const first = await run(service({ samples }))
  const before = first.docs['neurio-samples']
  assert.equal(before['2024-07-04T05:55:00.000Z'].neurio.energy.consumption, 18 * 12 * 1000)
  // begins in the pause, so the reading before has to be looked for
  const again = await run(service({ samples }), { world: first.world, from: '2024-07-04T00:00:00Z', to: '2024-07-04T12:00:00Z' })
  for (const [id, doc] of Object.entries(before)) assert.deepEqual(again.docs['neurio-samples'][id].neurio, doc.neurio, id)
  const later = await run(service({ samples }), { world: first.world, now: '2024-07-05T23:00:00Z' })
  assert.equal(consumption(later).includes(null), false)
})

test('the first reading of all has no consumption, and nothing is asked before the account existed', async () => {
  const samples = readings('2024-07-03T08:00:00Z', '2024-07-03T09:00:00Z', steady)
  const result = await run(service({ samples, user: { ...user, createdAt: '2024-07-02T00:00:00Z' } }), { cursor: '2023-01-01T00:00:00Z' })
  assert.equal(result.caughtUp, true)
  assert.deepEqual(consumption(result), [null, ...Array(12).fill(1000)])
  assert.ok(requests(result, '/samples').length < 10)
})

test('energy and appliances get their documents', async () => {
  const stats = [{ start: '2024-07-04T10:00:00.000Z', end: '2024-07-04T10:05:00.000Z', consumptionEnergy: 5000, importedEnergy: 4000, submeters: [{ name: 'a', energy: 7 }] }]
  const events = [{
    id: 'event-1', start: '2024-07-04T10:07:00.000Z', end: '2024-07-04T10:17:00.000Z', status: 'complete', appliance: { label: 'Kettle', id: 'k' },
    consumptionEnergy: 9000, consumptionPower: 1500, lastCycle: { id: 'cycle', consumptionEnergy: 100, consumptionPower: 50 },
  }]
  const { docs } = await run(service({ stats, events }))
  const energy = docs['neurio-energy']['2024-07-04T10:00:00.000Z']
  assert.deepEqual(energy.neurio, { energy: { consumption: 5000, generation: null, imported: 4000, exported: null }, submeters: [{ name: 'a', energy: 7 }] })
  assert.equal(energy.event.dataset, 'neurio.energy_stats')
  const appliance = docs['neurio-appliances']['event-1']
  assert.equal(appliance.event.duration, 600e9)
  assert.equal(appliance.time_slice.name, '13:05')
  assert.equal(appliance.neurio.averagePower.consumption, 1500)
  assert.deepEqual(appliance.neurio.lastCycle, { energy: { consumption: 100 }, averagePower: { consumption: 50 }, id: 'cycle' })
})

test('an appliance that is still on has no end', () => {
  assert.equal(applianceEvent({ id: 'x', start: '2024-07-04T10:07:00Z' }).end, undefined)
})

test('the samples are imported although the appliances are gone', async () => {
  const samples = readings('2024-07-02T00:00:00Z', '2024-07-05T12:00:00Z', steady)
  const result = await run(service({ samples, first: [{ url: `${API}/appliances/events`, status: 404, body: { error: 'gone' } }] }))
  assert.equal(result.status, 'partial')
  assert.deepEqual(result.errors.map(({ stream }) => stream), ['appliances/home'])
  assert.ok(consumption(result).length > 2 * 288)
})

test('one token serves the whole run, and is replaced when it is refused', async () => {
  const result = await run(service())
  assert.equal(requests(result, '/oauth2/token').length, 1)
  assert.deepEqual(requests(result, '/oauth2/token')[0].form, { grant_type: 'client_credentials', client_id: 'invented-client', client_secret: 'invented-secret' })
  assert.equal(requests(result, '/samples')[0].headers.get('authorization'), 'Bearer token-1')

  let count = 0
  const token = { url: `${API}/oauth2/token`, body: () => ({ access_token: `token-${++count}` }) }
  const refused = { url: `${API}/samples?`, status: 401, times: 1, body: {} }
  const renewed = await run(service({ first: [token, refused] }))
  assert.equal(renewed.status, 'ok')
  assert.equal(count, 2)
  assert.equal(requests(renewed, '/samples/stats')[0].headers.get('authorization'), 'Bearer token-2')

  const never = await run(service({ first: [{ ...refused, times: Infinity }] }))
  assert.deepEqual(never.errors.map(({ stream }) => stream), ['samples/sensor-a'])
  assert.equal(requests(never, '/samples').length, 2)
})

test('wrong credentials are reported once, without showing the secret', async () => {
  const result = await run([{ url: `${API}/oauth2/token`, status: 401, body: { error: 'invented-secret is wrong' } }])
  assert.equal(result.status, 'failed')
  assert.equal(result.errors.length, 1)
  assert.match(result.errors[0].error.message, /refuses the client ID/)
  assert.equal(result.log.join('\n').includes('invented-secret'), false)
})

test('an answer of the wrong kind and an account without sensors are errors, not empty periods', async () => {
  const wrong = await run(service({ first: [{ url: `${API}/samples?`, body: { message: 'closed' } }] }))
  assert.match(wrong.errors[0].error.message, /not a list/)
  const empty = await run(service({ user: { locations: [] } }))
  assert.match(empty.errors[0].error.message, /no sensors/)
})

test('two sensors don\'t replace each other\'s documents', async () => {
  const samples = readings('2024-07-03T00:00:00Z', '2024-07-03T10:00:00Z', steady)
  const two = { ...user, locations: [{ id: 'home', sensors: [{ id: 'sensor-a' }, { id: 'sensor-b' }] }] }
  const { docs } = await run(service({ samples, user: two }), { from: '2024-07-03T05:00:00Z', to: '2024-07-03T06:00:00Z' })
  assert.ok(docs['neurio-samples']['2024-07-03T05:00:00.000Z'])
  assert.ok(docs['neurio-samples']['2024-07-03T05:00:00.000Z-sensor-b'])
})
