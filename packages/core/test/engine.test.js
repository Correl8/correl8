import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BusyError, defineAdapter, LockedError, SettingsError } from '../src/index.js'
import { testRun } from '../src/testkit.js'

const NOW = '2026-06-15T09:00:00.000Z'
const DAY = 86400e3
const ago = (days) => new Date(Date.parse(NOW) - days * DAY)

function demo(overrides = {}) {
  const calls = []
  const adapter = defineAdapter({
    id: 'demo', title: 'Demo', indices: { demo: { demo: { n: 'long' } } },
    window: { size: '10d', start: '30d' },
    async import(ctx) { calls.push({ from: ctx.from, to: ctx.to, stream: ctx.stream.key }) },
    ...overrides,
  })
  return { adapter, calls }
}
const cursorOf = (run, stream = '') => run.world.store.progress('demo', stream).cursor

test('the first run starts as far back as the adapter says, and reaches now', async () => {
  const { adapter, calls } = demo()
  const run = await testRun(adapter, { now: NOW })
  assert.deepEqual(calls.map((c) => c.from), [ago(30), ago(20), ago(10)])
  assert.deepEqual(calls.at(-1).to, ago(0))
  assert.equal(run.status, 'ok')
  assert.equal(run.caughtUp, true)
  assert.deepEqual(cursorOf(run), ago(0))
})

test('the first run goes on from the newest stored document, ignoring the future', async () => {
  const { adapter, calls } = demo()
  const { world } = await testRun(adapter, { now: NOW })
  world.store.resetProgress('demo')
  world.elastic.stores.get('test-demo').docs
    .set('a', { '@timestamp': ago(4).toISOString() }).set('b', { '@timestamp': ago(-50).toISOString() })
  calls.length = 0
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(calls.map((c) => c.from), [ago(4)])
})

test('a first window that is stored only partly is read again from its beginning', async () => {
  let broken = true
  const { adapter, calls } = demo({
    async import(ctx) {
      calls.push(ctx.from)
      await ctx.index('demo', [{ id: 'later', start: ago(21), data: { demo: { n: 1 } } }])
      if (broken) throw new Error('an earlier one was refused')
    },
  })
  const { world, status } = await testRun(adapter, { now: NOW })
  assert.equal(status, 'failed')
  broken = false
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(calls, [ago(30), ago(30), ago(20), ago(10)]) // not from ago(21), the newest document
})

test('500 days without data are passed', async () => {
  const { adapter } = demo({ window: { size: '1d', overlap: '1d' } })
  let run = await testRun(adapter, { now: NOW, cursor: ago(500) })
  assert.equal(run.caughtUp, false)
  assert.equal(run.windows, 20)
  let runs = 1
  while (!run.caughtUp) {
    run = await testRun(adapter, { now: NOW, world: run.world })
    runs += 1
    assert.ok(runs < 30, 'never catches up')
  }
  assert.deepEqual(cursorOf(run), ago(0))
})

test('the overlap is read again, also when there is nothing new', async () => {
  const { adapter, calls } = demo({ window: { size: '10d', overlap: '2d' } })
  const { world } = await testRun(adapter, { now: NOW, cursor: ago(1) })
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(calls.map((c) => [c.from, c.to]), [[ago(3), ago(0)], [ago(2), ago(0)]])
})

test('a failed window stops the run and doesn\'t move the cursor', async () => {
  let fail = true
  const { adapter } = demo({
    async import(ctx) {
      ctx.state.set({ at: ctx.from })
      if (fail && ctx.from >= ago(20)) throw new Error('no luck')
    },
  })
  const run = await testRun(adapter, { now: NOW })
  assert.equal(run.status, 'partial')
  assert.deepEqual(cursorOf(run), ago(20))
  assert.equal(run.world.store.progress('demo').state.at, ago(30).toISOString())
  assert.match(run.world.store.runs('demo')[0].error, /no luck/)
  fail = false
  assert.equal((await testRun(adapter, { now: NOW, world: run.world })).status, 'ok')
})

test('one stream fails, the others go on', async () => {
  const { adapter } = demo({
    streams: async () => ['a', { key: 'b', title: 'Bee' }, 'c'],
    async import(ctx) { if (ctx.stream.key === 'b') throw new Error('broken') },
  })
  const run = await testRun(adapter, { now: NOW })
  assert.equal(run.status, 'partial')
  assert.deepEqual(run.errors.map((e) => e.stream), ['b'])
  assert.deepEqual(cursorOf(run, 'a'), ago(0))
  assert.deepEqual(cursorOf(run, 'b'), ago(30)) // where it began, not where it should have come to
  assert.deepEqual(cursorOf(run, 'c'), ago(0))
  assert.ok(run.log.some((line) => line === 'error Bee: broken'))
})

test('too many requests end the run, and the next one begins with the streams that had no turn', async () => {
  const asked = []
  let busy = true
  const { adapter } = demo({
    streams: () => ['a', 'b', 'c'],
    async import(ctx) {
      asked.push(ctx.stream.key)
      if (busy && ctx.stream.key === 'b') await ctx.json('https://api.example.com/x')
    },
  })
  let time = Date.parse(NOW)
  const now = () => time++
  const responses = [{ url: 'https://api.example.com/x', status: 429, headers: { 'retry-after': '3600' }, body: {} }]
  const run = await testRun(adapter, { now, responses })
  assert.deepEqual([run.status, run.busy, run.more, run.requests.length], ['partial', true, true, 1])
  assert.deepEqual([...new Set(asked)], ['a', 'b'])
  assert.ok(cursorOf(run, 'b') - ago(30) < 1000) // where it began
  const [{ retryAt, error }] = run.world.store.runs('demo')
  assert.equal(Math.round((retryAt - Date.parse(NOW)) / 60e3), 60)
  assert.match(error, /^b: 429 from .*\nThe run ended here, because Demo wants fewer requests, and asks to wait until 2026-06-15 13:00\.$/)

  busy = false
  asked.length = 0
  const next = await testRun(adapter, { now, world: run.world })
  assert.deepEqual([next.status, next.busy], ['ok', false])
  assert.equal(asked[0], 'c')
  assert.equal(run.world.store.runs('demo')[0].retryAt, undefined)
})

test('too many requests: without a time, with one that can\'t be right, and for a period given by hand', async () => {
  const run = async (retryAfter, options) => {
    const { adapter } = demo({ streams: () => ['a', 'b'], async import() { throw new BusyError('enough', { retryAfter }) } })
    const result = await testRun(adapter, { now: NOW, ...options })
    return { ...result, last: result.world.store.runs('demo')[0] }
  }
  const plain = await run(undefined)
  assert.deepEqual([plain.status, plain.last.retryAt, plain.errors.length], ['failed', undefined, 1])
  assert.match(plain.last.error, /wants fewer requests\.$/)
  for (const wrong of [1e12, 1e300]) assert.deepEqual((await run(wrong)).last.retryAt, ago(-7))
  const manual = await run(undefined, { from: ago(3) })
  assert.match(manual.errors[1].error.message, /^1 of 2 parts were not read/)
})

test('too many requests while asking for the streams', async () => {
  const { adapter } = demo({ streams: (ctx) => ctx.json('https://api.example.com/x') })
  const run = await testRun(adapter, { now: NOW, responses: [{ url: 'https://api.example.com/x', status: 429, body: {} }] })
  assert.deepEqual([run.status, run.busy, run.requests.length], ['failed', true, 4])
})

test('api() knows how each provider says that there are too many requests', async () => {
  const google = (reason) => ({ status: 403, body: { error: { code: 403, message: 'No', errors: [{ reason }] } } })
  const run = (provider, ...answers) => {
    const { adapter } = demo({
      connection: { provider, scopes: [] }, window: undefined,
      async import(ctx) { await ctx.api('https://api.example.com/x') },
    })
    return testRun(adapter, { now: NOW, responses: answers.map((answer) => ({ url: 'https://api.example.com/x', ...answer })) })
  }
  const results = async (...args) => {
    const { status, busy, requests } = await run(...args)
    return [status, busy, requests.length]
  }
  for (const reason of ['rateLimitExceeded', 'userRateLimitExceeded', 'dailyLimitExceeded', 'quotaExceeded']) {
    assert.deepEqual(await results('google', google(reason)), ['failed', true, 4], reason)
  }
  assert.deepEqual(await results('google', { status: 403, body: { error: { details: [{ reason: 'RATE_LIMIT_EXCEEDED' }] } } }), ['failed', true, 4])
  assert.deepEqual(await results('google', google('insufficientPermissions')), ['failed', false, 1])
  assert.deepEqual(await results('google', { status: 403, body: 'no JSON' }), ['failed', false, 1])
  assert.deepEqual(await results('google', { ...google('rateLimitExceeded'), times: 1 }, { body: {} }), ['ok', false, 2])
  assert.deepEqual(await results('withings', { body: { status: 601 } }), ['failed', true, 4])
  assert.deepEqual(await results('withings', { body: { status: 601 }, times: 1 }, { body: { status: 401 }, times: 1 }, { body: { status: 0 } }), ['ok', false, 3])
  assert.deepEqual(await results('oura', { status: 429, body: {} }), ['failed', true, 4], 'not 16')
})

test('a missing sign-in stops at the first stream', async () => {
  const { adapter } = demo({
    connection: { provider: 'google', scopes: [] }, streams: () => ['a', 'b'],
    import: (ctx) => ctx.accessToken(),
  })
  const run = await testRun(adapter, { now: NOW, connected: false })
  assert.equal(run.status, 'failed')
  assert.equal(run.errors.length, 1)
})

test('a period given by hand never moves the cursor back, and moves it on only without a gap', async () => {
  const { adapter, calls } = demo()
  const first = await testRun(adapter, { now: NOW, cursor: ago(5), from: ago(100), to: ago(90) })
  assert.deepEqual(calls, [{ from: ago(100), to: ago(90), stream: '' }])
  assert.deepEqual(cursorOf(first), ago(5))
  await testRun(adapter, { now: NOW, world: first.world, from: ago(2) })
  assert.deepEqual(cursorOf(first), ago(5))
  await testRun(adapter, { now: NOW, world: first.world, from: ago(8), to: ago(1) })
  assert.deepEqual(cursorOf(first), ago(1))
})

test('a long period given by hand is imported whole', async () => {
  const { adapter, calls } = demo({ window: { size: '1d', perRun: 5 } })
  await testRun(adapter, { now: NOW, from: ago(40) })
  assert.equal(calls.length, 40)
})

test('an adapter without a window is called once and keeps its own state', async () => {
  const seen = []
  const { adapter } = demo({
    window: undefined,
    async import(ctx) { seen.push(ctx.state.get()); ctx.state.set((ctx.state.get() ?? 0) + 1) },
  })
  const { world } = await testRun(adapter, { now: NOW })
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(seen, [undefined, 1])
})

test('an import that hangs is ended', async () => {
  const { adapter } = demo({ timeout: '1s', import: () => new Promise(() => {}) })
  const keepAlive = setTimeout(() => {}, 5000)
  const run = await testRun(adapter, { now: NOW })
  clearTimeout(keepAlive)
  assert.equal(run.status, 'failed')
  assert.match(run.errors[0].error.message, /timeout/)
})

test('the same adapter doesn\'t run twice at once', async () => {
  let second
  const { adapter } = demo({
    window: undefined,
    async import() { second = await testRun(adapter, { now: NOW, world: run.world }).catch((e) => e) },
  })
  const run = { world: (await testRun(demo().adapter, { now: NOW })).world }
  await testRun(adapter, { now: NOW, world: run.world })
  assert.ok(second instanceof LockedError)
  assert.equal(run.world.store.isLocked('run/demo'), false)
})

test('missing settings are named', async () => {
  const { adapter } = demo({ settings: { key: { label: 'API key', required: true } } })
  const run = await testRun(adapter, { now: NOW })
  assert.equal(run.status, 'failed')
  assert.ok(run.errors[0].error instanceof SettingsError)
  assert.match(run.errors[0].error.message, /Missing settings: API key/)
})

test('events become documents, and the newest past one is remembered', async () => {
  const { adapter } = demo({
    window: undefined,
    import: (ctx) => ctx.index('demo', [
      { id: 'a', start: ago(3), data: { demo: { n: 1 } } },
      { id: 'b', start: ago(-3), data: { demo: { n: 2 } } },
    ]),
  })
  const run = await testRun(adapter, { now: NOW })
  assert.equal(run.indexed, 2)
  assert.equal(run.docs.demo.a.event.module, 'demo')
  assert.equal(run.docs.demo.a.event.dataset, 'demo.demo')
  assert.deepEqual(run.world.store.schedule('demo').newestEvent, ago(3))
})

test('events without an id and undeclared indices are refused', async () => {
  const run = async (importer) => (await testRun(demo({ window: undefined, import: importer }).adapter, { now: NOW })).errors[0].error.message
  assert.match(await run((ctx) => ctx.index('demo', [{ start: NOW, data: {} }])), /has no id/)
  assert.match(await run((ctx) => ctx.index('typo', [])), /hasn't declared the index "typo"/)
})

test('secrets appear neither in the log nor in the run history', async () => {
  const { adapter } = demo({
    settings: { key: { label: 'Key', secret: true } }, window: undefined,
    async import(ctx) {
      ctx.log.info(`Calling https://example.com/?key=${encodeURIComponent(ctx.settings.key)}`)
      throw new Error(`Bad key ${ctx.settings.key}`)
    },
  })
  const key = 'p@ss/word+1'
  const run = await testRun(adapter, { now: NOW, settings: { key } })
  const text = run.log.join('\n') + run.world.store.runs('demo')[0].error
  assert.equal(text.includes(key) || text.includes(encodeURIComponent(key)), false)
  assert.match(text, /key=\[hidden\]/)
})

test('api() gets a new token once when the source refuses the old one', async () => {
  const { adapter } = demo({
    connection: { provider: 'google', scopes: [] }, window: undefined,
    async import(ctx) { ctx.log.info(await ctx.api('https://api.example.com/x')) },
  })
  const run = await testRun(adapter, {
    now: NOW, responses: [{ url: 'https://api.example.com/x', status: 401, body: {}, times: 1 }, { url: 'https://api.example.com/x', body: { fine: true } }],
  })
  assert.equal(run.status, 'ok')
  assert.deepEqual(run.requests.map((r) => r.headers.get('authorization')), ['Bearer test-token-1', 'Bearer test-token-2'])
})

test('replaceAll deletes what the source no longer has, but not nearly everything', async () => {
  let ids = Array.from({ length: 100 }, (_, i) => i)
  const { adapter } = demo({
    window: undefined,
    import: (ctx) => ctx.replaceAll('demo', ids.map((id) => ({ id, start: ago(id), data: { demo: { n: id } } }))),
  })
  const { world } = await testRun(adapter, { now: NOW })
  const { docs } = world.elastic.stores.get('test-demo')
  ids = ids.slice(15).concat(200)
  const run = await testRun(adapter, { now: NOW, world })
  assert.equal(run.status, 'ok')
  assert.deepEqual([docs.size, docs.has('0'), docs.has('15'), docs.has('200')], [86, false, true, true])
  for (const part of [ids.slice(40), []]) {
    ids = part
    const refused = await testRun(adapter, { now: NOW, world })
    assert.equal(refused.status, 'failed')
    assert.match(refused.errors[0].error.message, /not in the source any more/)
    assert.equal(docs.size, 86)
  }
})

test('streams that have waited longest go first, so the time of a run is enough for all in turn', async () => {
  let clock = Date.parse(NOW)
  const order = []
  const { adapter } = demo({
    streams: () => ['a', 'b', 'c'], window: { size: '10d', start: '5d' },
    async import(ctx) { order.push(ctx.stream.key); clock += 60_000 },
  })
  const options = { now: () => clock, runTime: 90_000 }
  const first = await testRun(adapter, options)
  assert.deepEqual([first.caughtUp, first.more], [false, true])
  await testRun(adapter, { ...options, world: first.world })
  await testRun(adapter, { ...options, world: first.world })
  assert.deepEqual(order.slice(0, 3), ['a', 'b', 'c'])
})

test('a stream that hangs and fails every time doesn\'t keep the others from their turn', async () => {
  let clock = Date.parse(NOW)
  const order = []
  const { adapter } = demo({
    streams: () => ['a', 'b', 'c'], window: undefined,
    async import(ctx) { order.push(ctx.stream.key); clock += 60_000; if (ctx.stream.key === 'a') throw new Error('hangs') },
  })
  const options = { now: () => clock, runTime: 50_000 }
  const { world } = await testRun(adapter, options)
  for (let i = 0; i < 3; i++) await testRun(adapter, { ...options, world })
  assert.deepEqual(order, ['a', 'b', 'c', 'a'])
})

test('streams that a period given by hand had no time for are an error', async () => {
  let clock = Date.parse(NOW)
  const { adapter } = demo({ streams: () => ['a', 'b', 'c'], async import() { clock += 60_000 } })
  const run = await testRun(adapter, { now: () => clock, from: ago(10), to: ago(5), runTime: 50_000 })
  assert.equal(run.status, 'partial')
  assert.match(run.errors[0].error.message, /before 2 of 3 parts were read/)
})

test('an import can leave something for the next run, and be told to begin again', async () => {
  const seen = []
  const { adapter } = demo({
    window: undefined,
    async import(ctx) { const done = (ctx.state.get() ?? 0) + 1; seen.push(done); ctx.state.set(done); return done >= 2 },
  })
  const first = await testRun(adapter, { now: NOW })
  assert.deepEqual([first.status, first.more, first.caughtUp], ['ok', true, false])
  const second = await testRun(adapter, { now: NOW, world: first.world })
  assert.equal(second.more, false)
  await testRun(adapter, { now: NOW, world: first.world, again: true })
  assert.deepEqual(seen, [1, 2, 1])
})

test('remove deletes by field, within a period, and spares some', async () => {
  let remove
  const { adapter } = demo({
    window: undefined,
    async import(ctx) {
      if (remove) await ctx.remove('demo', { 'demo.n': [7] }, remove)
      else await ctx.index('demo', [1, 2, 3, 4].map((n) => ({ id: n, start: ago(n), data: { demo: { n: n === 4 ? 8 : 7 } } })))
    },
  })
  const { world } = await testRun(adapter, { now: NOW })
  const ids = () => [...world.elastic.stores.get('test-demo').docs.keys()]
  remove = { gte: ago(2).toISOString(), except: [1] }
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(ids(), ['1', '3', '4'])
  remove = {}
  await testRun(adapter, { now: NOW, world })
  assert.deepEqual(ids(), ['4'])
})

test('a period given by hand that takes too long says how far it came', async () => {
  let clock = Date.parse(NOW)
  const { adapter } = demo({ async import() { clock += 60_000 } })
  const options = { now: () => clock, from: ago(100), to: ago(50) }
  const cut = await testRun(adapter, { ...options, runTime: 90_000 })
  assert.deepEqual([cut.status, cut.windows], ['partial', 2])
  assert.match(cut.errors[0].error.message, new RegExp(`ran out at ${ago(80).toISOString().slice(0, 10)}`))
  const whole = await testRun(adapter, { ...options, runTime: Infinity })
  assert.deepEqual([whole.status, whole.windows], ['ok', 5])
})
