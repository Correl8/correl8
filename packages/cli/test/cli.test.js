import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BusyError, Connections, Correl8, defineAdapter, Logger, PROVIDERS, Store } from 'correl8'
import { fakeFetch, MemoryElastic, TEST_SECRET } from 'correl8/testkit'
import { parsePeriod } from '../src/dates.js'
import { EXIT, main } from '../src/main.js'

const NOW = Date.parse('2026-06-15T09:00:00Z')

function setup(overrides = {}, { answers = [], responses = [] } = {}) {
  const lines = { out: [], err: [] }
  const seen = []
  const adapter = defineAdapter({
    id: 'demo', title: 'Demo', schedule: '5 * * * *',
    settings: { user: { label: 'User', required: true }, key: { label: 'Key', secret: true } },
    indices: { demo: { demo: { n: 'long' } } },
    window: { size: '400d', start: '30d' },
    async import(ctx) {
      seen.push([ctx.from.toISOString(), ctx.to.toISOString()])
      await ctx.index('demo', [{ id: 'a', start: ctx.from, data: { demo: { n: 1 } } }])
    },
    ...overrides,
  })
  const elastic = new MemoryElastic()
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => NOW })
  const log = new Logger({ level: 'warn', write: (_, line) => lines.err.push(line) })
  const connections = new Connections({ store, providers: PROVIDERS, redirectUri: 'https://me.example/authcallback', fetch: fakeFetch(responses).fetch, log })
  const parts = { store, connections, log, correl8: new Correl8({ base: 'test', client: elastic, retryDelay: 1 }) }
  const asked = []
  const run = (...argv) => main(argv, {
    parts, log, adapters: new Map([['demo', adapter]]), out: (l) => lines.out.push(l), err: (l) => lines.err.push(l),
    ask: async (question, options) => { asked.push([question, Boolean(options?.hidden)]); return answers.shift() ?? '' },
    run: { now: () => NOW },
  })
  return { run, store, elastic, lines, seen, asked, answers, docs: () => elastic.stores.get('test-demo')?.docs }
}

test('a good import prints nothing, and -v says what happened', async () => {
  const { run, store, lines } = setup()
  store.saveSettings('demo', { user: 'me' }, { user: {} })
  assert.equal(await run('run', 'demo'), EXIT.ok)
  assert.deepEqual(lines, { out: [], err: [] })
  await run('run', 'demo', '-v')
  assert.match(lines.out[0], /Demo: ok, 0 documents|Demo: ok, 1 documents/)
})

test('--all goes on until there is no more', async () => {
  const world = setup({ settings: {}, window: { size: '1d', start: '50d' } })
  assert.equal(await world.run('run', 'demo'), EXIT.ok)
  assert.equal(world.seen.length, 20) // as much as one run does
  assert.equal(await world.run('run', 'demo', '--all'), EXIT.ok)
  assert.equal(world.seen.length, 50)
  assert.equal(await world.run('run', 'demo', '--all', '--from', '2026-01-01'), EXIT.usage)
  const broken = setup({ settings: {}, import() { throw new Error('no luck') } })
  assert.equal(await broken.run('run', 'demo', '--all'), EXIT.failed) // and doesn't try for ever
  const asked = []
  const busy = setup({ settings: {}, window: { size: '1d', start: '50d' }, streams: () => ['a', 'b', 'c'], import(ctx) {
    asked.push(ctx.stream.key)
    if (ctx.stream.key === 'b') throw new BusyError('enough')
  } })
  assert.equal(await busy.run('run', 'demo', '--all'), EXIT.failed)
  assert.deepEqual([asked.length, asked.at(-1)], [21, 'b']) // although there is more
  assert.match(busy.lines.err.join('\n'), /enough\nThe run ended here, because Demo wants fewer requests\./)
})

test('exit codes: failed, settings missing, already running', async () => {
  const broken = setup({ settings: {}, import() { throw new Error('no luck') } })
  assert.equal(await broken.run('run', 'demo'), EXIT.failed)
  assert.match(broken.lines.err.join(), /no luck/)
  const { run, store } = setup()
  assert.equal(await run('run', 'demo'), EXIT.usage)
  store.lock('run/demo', 60_000)
  assert.equal(await run('run', 'demo'), EXIT.locked)
})

test('--from and --to are local days, both included', async () => {
  const { run, store, seen } = setup()
  store.saveSettings('demo', { user: 'me' }, { user: {} })
  assert.equal(await run('run', 'demo', '--from', '2026-03-28', '--to', '2026-03-29'), EXIT.ok)
  assert.deepEqual(seen, [['2026-03-27T22:00:00.000Z', '2026-03-29T21:00:00.000Z']]) // the clocks change on the 29th
})

test('an adapter without periods is told to read everything again', async () => {
  const seen = []
  const world = setup({
    settings: {}, window: undefined,
    async import(ctx) { seen.push(ctx.state.get()); ctx.state.set((ctx.state.get() ?? 0) + 1); return seen.length > 3 },
  }, { answers: ['delete'] })
  assert.equal(await world.run('run', 'demo'), EXIT.ok)
  assert.equal(await world.run('run', 'demo', '--from', '2026-01-01'), EXIT.usage)
  assert.match(world.lines.err.at(-1), /correl8 run demo --again/)
  assert.deepEqual(seen, [undefined])
  assert.equal(await world.run('run', 'demo', '--all', '--again'), EXIT.ok)
  assert.deepEqual(seen, [undefined, undefined, 1, 2], 'it begins again once, and goes on')
  await world.run('delete', 'demo', '--from', '2026-05-02')
  assert.match(world.lines.out.at(-1), /correl8 run demo --again/)
  const windowed = setup({ settings: {} }, { answers: ['delete'] })
  assert.equal(await windowed.run('run', 'demo', '--again'), EXIT.usage)
  await windowed.run('init', 'demo')
  await windowed.run('delete', 'demo', '--from', '2026-05-02', '--to', '2026-05-03')
  assert.match(windowed.lines.out.at(-1), /--from 2026-05-02 --to 2026-05-03/)
})

test('unclear commands do nothing', async () => {
  const { run, lines, seen, elastic } = setup()
  for (const argv of [
    [], ['launch'], ['run'], ['run', 'nobody'], ['run', 'demo', 'extra'], ['run', 'demo', '--form', '2026-01-01'],
    ['run', 'demo', '--from', '2026-02-31'], ['run', 'demo', '--to', '2026-01-01'], ['run', 'demo', '--yes'],
    ['run', 'demo', '--from', '2026-02-02', '--to', '2026-02-01'], ['delete', 'demo'], ['delete', 'demo', '--from', 'yesterday'],
    ['delete', 'demo', '--from'], ['constructor'], ['schedule', 'demo'], ['schedule', 'demo', 'on', '--cron', 'hourly'],
  ]) assert.equal(await run(...argv), EXIT.usage, argv.join(' '))
  assert.deepEqual(seen, [])
  assert.equal(elastic.stores.size, 0)
  assert.match(lines.err.join('\n'), /There is no adapter "nobody"\. There are: demo/)
  assert.equal(await run('--help'), EXIT.ok)
})

test('settings are asked one by one: secrets hidden, mistakes again, Enter keeps', async () => {
  const world = setup({ settings: { n: { label: 'Number', type: 'number' }, key: { label: 'Key', secret: true }, name: { label: 'Name', default: 'x' } } },
    { answers: ['many', '5', 'top secret', ''] })
  assert.equal(await world.run('settings', 'demo'), EXIT.ok)
  assert.deepEqual(world.store.settings('demo'), { n: 5, key: 'top secret' })
  assert.deepEqual(world.asked, [['Number: ', false], ['Number: ', false], ['Key: ', true], ['Name [x]: ', false]])
  await world.run('settings', 'demo')
  assert.equal(world.asked.at(-2)[0], 'Key [saved]: ')
  assert.equal(world.lines.out.join().includes('top secret'), false)
})

test('--set works without questions, and saves all or nothing', async () => {
  const { run, store, asked } = setup()
  assert.equal(await run('settings', 'demo', '--set', 'user=a=b', '--set', 'key=k'), EXIT.ok)
  assert.deepEqual(store.settings('demo'), { user: 'a=b', key: 'k' })
  assert.equal(await run('settings', 'demo', '--set', 'user=c', '--set', 'nope=1'), EXIT.usage)
  assert.equal(store.settings('demo').user, 'a=b')
  assert.deepEqual(asked, [])
})

test('delete asks first, and deletes only the period', async () => {
  const world = setup({}, { answers: ['yes', 'delete'] })
  await world.run('init', 'demo')
  for (const day of ['01', '02', '03']) world.docs().set(day, { '@timestamp': `2026-05-${day}T12:00:00+03:00` })
  assert.equal(await world.run('delete', 'demo', '--from', '2026-05-02', '--to', '2026-05-02'), EXIT.failed)
  assert.equal(world.docs().size, 3)
  assert.equal(await world.run('delete', 'demo', '--from', '2026-05-02', '--to', '2026-05-02'), EXIT.ok)
  assert.deepEqual([...world.docs().keys()], ['01', '03'])
  assert.equal(await world.run('delete', 'demo', '--to', '2026-05-02', '--yes'), EXIT.ok)
  assert.deepEqual([...world.docs().keys()], ['03'])
})

test('connect: client, permission, pasted address', async () => {
  const world = setup({ settings: {}, connection: { provider: 'oura', scopes: ['daily'] } }, {
    answers: ['my-client', 'my-client-secret'],
    responses: [{ url: 'https://api.ouraring.com/oauth/token', body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 3600 } }],
  })
  world.answers.push = undefined
  world.answers.shift = (() => {
    const first = ['my-client', 'my-client-secret']
    return () => first.shift() ?? `https://me.example/authcallback?code=c&state=${new URL(world.lines.out.find((l) => l.startsWith('https://cloud')).trim()).searchParams.get('state')}`
  })()
  assert.equal(await world.run('connect', 'demo'), EXIT.ok, world.lines.err.join())
  assert.equal(world.store.tokens('oura').accessToken, 'access-1')
  assert.ok(world.lines.out.some((l) => l.includes('https://me.example/authcallback')))
})

test('connect: a key instead of a sign-in is tried at once', async () => {
  const garmin = { settings: {}, connection: { provider: 'garmin', scopes: [] } }
  const url = 'https://personal.connectapi.garmin.com/'
  const token = `a.${Buffer.from('{"exp":4000000000}').toString('base64url')}.c`
  const good = setup(garmin, { answers: ['invented-key'], responses: [{ url, method: 'POST', body: token }] })
  assert.equal(await good.run('connect', 'demo'), EXIT.ok, good.lines.err.join())
  assert.deepEqual(good.asked, [['API key: ', true]])
  assert.equal(good.store.tokens('garmin').accessToken, token)
  const wrong = setup(garmin, { answers: ['invented-key'], responses: [{ url, status: 401, body: {} }] })
  assert.equal(await wrong.run('connect', 'demo'), EXIT.usage)
  assert.match(wrong.lines.err[0], /doesn't accept the API key/)
})

test('schedule on needs settings; list and status tell how things are', async () => {
  const { run, store, lines } = setup()
  assert.equal(await run('schedule', 'demo', 'on'), EXIT.usage)
  store.saveSettings('demo', { user: 'me' }, { user: {} })
  for (const cron of ['61 * * * *', '* * *', '0 0 31 4 *']) assert.equal(await run('schedule', 'demo', 'on', '--cron', cron), EXIT.usage)
  assert.equal(store.schedule('demo').enabled, false)
  assert.equal(await run('schedule', 'demo', 'on'), EXIT.ok)
  assert.deepEqual([store.schedule('demo').cron, store.schedule('demo').enabled], ['5 * * * *', true])
  assert.equal(await run('status'), EXIT.ok)
  store.finishRun(store.startRun('demo', 'schedule'), { status: 'failed', error: 'the source is down' })
  lines.out.length = 0
  assert.equal(await run('status'), EXIT.failed)
  assert.match(lines.out[0], /failing +demo +the source is down/)
  await run('list')
  assert.match(lines.out[1], /failing +demo .*5 \* \* \* \*/)
  await run('schedule', 'demo', 'off')
  assert.equal(await run('status'), EXIT.ok)
})

test('periods', () => {
  assert.deepEqual(parsePeriod({}), { gte: undefined, lt: undefined })
  assert.equal(parsePeriod({ to: '2026-12-31' }).lt.toISOString(), '2026-12-31T22:00:00.000Z')
  assert.throws(() => parsePeriod({ from: '1.2.2026' }), /Not a date \(YYYY-MM-DD\): --from 1\.2\.2026/)
})
