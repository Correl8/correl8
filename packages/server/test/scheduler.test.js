import assert from 'node:assert/strict'
import { test } from 'node:test'
import { LockedError, Logger, Store } from 'correl8'
import { TEST_SECRET } from 'correl8/testkit'
import { createScheduler, parseCron } from '../scheduler.js'
import { createAdapters } from './helpers.js'

const SECOND = 1e3
const MINUTE = 60e3
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR

const local = (time) => new Date(time).toLocaleString('sv-SE') // 2026-06-15 12:00:00, in Helsinki

/**
 * A scheduler with a clock that stands still until advance() is called.
 * Imports take no time, unless `hold` is set: then they end when finish(id) is called.
 */
function createWorld(t, { now = '2026-06-15T12:00:00+03:00', schedules = {}, hold = false, prepare = () => {}, ...options } = {}) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: Date.parse(now) })
  const lines = []
  const log = new Logger({ write: (level, line) => lines.push(`${level} ${line}`) })
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => Date.now() })
  const adapters = createAdapters()
  for (const [id, cron] of Object.entries(schedules)) store.saveSchedule(id, { cron, enabled: true })
  const world = {
    adapters, store, lines, runs: [], told: [], codes: {}, open: new Map(), hold,
    records: true, // does the process write its run into the store, as the command line does?

    /** Lets time pass, a minute at a time or less, and imports end in between. */
    async advance(ms, step = MINUTE) {
      for (let left = ms; left > 0; left -= step) {
        t.mock.timers.tick(Math.min(step, left))
        await world.settle()
      }
    },
    settle: () => new Promise((resolve) => { setImmediate(resolve) }),
    times: (id) => world.runs.filter((run) => run.id === id).map((run) => local(run.at)),
    async finish(id, code = 0) {
      world.open.get(id)(code)
      world.open.delete(id)
      await world.settle()
    },
    restart() {
      world.scheduler = createScheduler({ adapters, store, log, start, notify: async ({ id }) => { world.told.push(id) }, ...options })
      return world.scheduler
    },
  }
  async function start(id, { trigger, from, to }) {
    world.runs.push({ id, trigger, from, to, at: Date.now() })
    const code = world.hold ? await new Promise((resolve) => { world.open.set(id, resolve) }) : id in world.codes ? world.codes[id] : 0
    if (world.records && code !== 75) store.finishRun(store.startRun(id, trigger), { status: code === 0 ? 'ok' : 'failed', error: code === 0 ? undefined : 'broken', retryAt: code === 0 ? undefined : world.retryAt })
    return { code, ...(world.reason && { reason: world.reason }) }
  }
  prepare(world)
  world.restart()
  t.after(() => {
    t.mock.timers.reset()
    store.close()
  })
  return world
}

test('imports start when their time comes', async (t) => {
  const world = createWorld(t, { schedules: { demo: '15 * * * *', calendar: null } })
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 12:15:00')
  assert.equal(local(world.scheduler.nextRun('calendar')), '2026-06-16 03:30:00', 'the suggested time')
  for (const id of ['plain', 'phone', 'nothing']) assert.equal(world.scheduler.nextRun(id), null)
  await world.advance(15 * MINUTE - 1)
  assert.equal(world.runs.length, 0)
  await world.advance(1)
  assert.deepEqual(world.runs, [{ id: 'demo', trigger: 'schedule', from: undefined, to: undefined, at: Date.parse('2026-06-15T12:15:00+03:00') }])
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 13:15:00')
  await world.advance(DAY)
  assert.equal(world.times('demo').length, 25)
  assert.deepEqual(world.times('calendar'), ['2026-06-16 03:30:00'])
  assert.ok(world.told.includes('demo'))
})

test('changes in the interface count at once, and those of the command line within a minute', async (t) => {
  const world = createWorld(t)
  const { store, scheduler } = world
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: true })
  assert.equal(scheduler.nextRun('demo'), null)
  scheduler.refresh('demo')
  assert.equal(local(scheduler.nextRun('demo')), '2026-06-15 12:05:00')
  store.saveSchedule('demo', { cron: '2 * * * *', enabled: true })
  await world.advance(MINUTE)
  assert.equal(local(scheduler.nextRun('demo')), '2026-06-15 12:02:00')
  await world.advance(MINUTE)
  assert.equal(world.runs.length, 1)
  store.saveSchedule('demo', { cron: '2 * * * *', enabled: false })
  await world.advance(2 * HOUR)
  assert.equal(world.runs.length, 1)
  assert.equal(scheduler.nextRun('demo'), null)
})

test('a broken cron line stops only its own adapter', async (t) => {
  const world = createWorld(t, { schedules: { demo: 'whenever', plain: '1 * * * *' } })
  await world.advance(5 * MINUTE)
  assert.equal(world.scheduler.nextRun('demo'), null)
  assert.deepEqual(world.times('plain'), ['2026-06-15 12:01:00'])
  assert.equal(world.lines.filter((line) => line.includes('whenever')).length, 1, 'said once, not every minute')
})

test('only a few run at once, and the others wait in order', async (t) => {
  const schedules = { demo: '1 * * * *', plain: '1 * * * *', calendar: '1 * * * *', sheets: '1 * * * *' }
  const world = createWorld(t, { schedules, hold: true, maxAtOnce: 2 })
  await world.advance(MINUTE)
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo', 'plain'])
  assert.ok(world.scheduler.isRunning('demo'))
  assert.ok(world.scheduler.isRunning('sheets'), 'waiting counts')
  await world.finish('plain')
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo', 'plain', 'calendar'])
  await world.finish('demo')
  await world.finish('calendar')
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo', 'plain', 'calendar', 'sheets'])
  assert.ok(!world.scheduler.isRunning('demo'))
})

test('an import that is switched off while it waits does not start', async (t) => {
  const world = createWorld(t, { schedules: { demo: '1 * * * *', plain: '1 * * * *' }, hold: true, maxAtOnce: 1 })
  await world.advance(MINUTE)
  world.store.saveSchedule('plain', { cron: '1 * * * *', enabled: false })
  world.scheduler.refresh('plain')
  assert.ok(!world.scheduler.isRunning('plain'))
  await world.finish('demo')
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo'])
})

test('an adapter never runs twice at the same time', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' }, hold: true })
  await world.advance(10 * MINUTE)
  assert.equal(world.runs.length, 1)
  assert.throws(() => world.scheduler.runNow('demo'), LockedError)
  await world.finish('demo')
  assert.equal(world.runs.length, 1, 'those it missed are not made up for')
  await world.advance(MINUTE)
  assert.equal(world.runs.length, 2)
  const lock = world.store.lock('run/plain', HOUR)
  assert.throws(() => world.scheduler.runNow('plain'), LockedError, 'the command line runs it')
  lock.release()
})

test('after failures the wait grows, up to a day, and a success ends it', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' } })
  world.codes.demo = 1
  await world.advance(4 * DAY)
  const times = world.runs.map(({ at }) => at)
  const waits = times.slice(1).map((at, i) => Math.round((at - times[i]) / MINUTE))
  assert.deepEqual(waits.slice(0, 8), [10, 20, 40, 80, 160, 320, 640, 1280])
  assert.ok(waits.slice(8).every((wait) => wait === 23 * 60), String(waits))
  world.codes.demo = 0
  await world.advance(DAY)
  const count = world.runs.length
  await world.advance(10 * MINUTE)
  assert.equal(world.runs.length, count + 10)
})

test('nothing is asked before the time that the source gave, except by hand', async (t) => {
  const world = createWorld(t, { schedules: { demo: '*/10 * * * *' } })
  const { store } = world
  Object.assign(world, { codes: { demo: 1 }, retryAt: new Date('2026-06-15T15:05:00+03:00') })
  await world.advance(10 * MINUTE)
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 15:10:00')
  world.scheduler.refresh('demo') // other settings don't change what the source has said
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 15:10:00')
  await world.scheduler.stop()
  world.restart()
  await world.advance(2 * HOUR)
  assert.equal(world.runs.length, 1)
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 15:10:00')
  await world.scheduler.runNow('demo') // the source says the same again
  await world.advance(30 * MINUTE)
  assert.equal(world.runs.length, 2)
  world.codes.demo = 0
  await world.scheduler.runNow('demo') // and now it answers
  assert.equal(local(world.scheduler.nextRun('demo')), '2026-06-15 14:50:00')
  await world.advance(10 * MINUTE)
  assert.equal(world.runs.length, 4)

  // The command line has met it a moment before a scheduled run
  await world.advance(5 * MINUTE)
  store.finishRun(store.startRun('demo', 'manual'), { status: 'failed', error: 'enough', retryAt: new Date('2026-06-15T18:00:00+03:00') })
  await world.advance(3 * HOUR)
  assert.equal(world.runs.length, 4)
  await world.advance(10 * MINUTE)
  assert.equal(world.times('demo').at(-1), '2026-06-15 18:00:00')
})

test('a daily import that fails is tried every day', async (t) => {
  const world = createWorld(t, { schedules: { calendar: '30 3 * * *' } })
  world.codes.calendar = 1
  await world.advance(20 * DAY)
  assert.equal(world.runs.length, 20)
})

test('other settings, another sign-in, a success by hand and "run now" end the waiting', async (t) => {
  const world = createWorld(t, { schedules: { calendar: '* * * * *' } })
  const { store, scheduler } = world
  const fail = async () => {
    world.codes.calendar = 1
    await world.advance(6 * HOUR)
    assert.ok(scheduler.nextRun('calendar') - Date.now() > HOUR)
  }
  const isBack = () => assert.ok(scheduler.nextRun('calendar') - Date.now() <= 10 * MINUTE)

  await fail()
  scheduler.refresh('calendar') // what the interface does
  isBack()
  await fail()
  store.saveSettings('@fake', { clientId: 'another' }, { clientId: {} }) // what the command line does
  await world.advance(MINUTE)
  isBack()
  await fail()
  store.saveTokens('fake', { accessToken: 'a', refreshToken: 'b' })
  await world.advance(MINUTE)
  isBack()
  await fail()
  await world.advance(SECOND)
  store.finishRun(store.startRun('calendar', 'manual'), { status: 'ok' })
  await world.advance(MINUTE)
  isBack()
  await fail()
  const before = world.runs.length
  world.codes.calendar = 0
  assert.deepEqual(await scheduler.runNow('calendar', { from: '2026-01-01', to: '2026-01-31' }), { code: 0 })
  assert.deepEqual({ ...world.runs[before], at: 0 }, { id: 'calendar', trigger: 'web', from: '2026-01-01', to: '2026-01-31', at: 0 })
  isBack()
  assert.throws(() => scheduler.runNow('phone'), TypeError)
})

test('an import that somebody else runs is no failure', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' } })
  world.codes.demo = 75
  await world.advance(10 * MINUTE)
  assert.equal(world.runs.length, 10)
  assert.equal(world.store.runs('demo').length, 0)
})

test('a process that dies without a word is written down as a failure', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' } })
  world.records = false
  world.codes.demo = null
  await world.advance(MINUTE)
  assert.deepEqual(world.store.runs('demo').map(({ status, trigger, error }) => [status, trigger, error]), [['failed', 'schedule', 'The import ended before it was ready']])
  await world.advance(5 * MINUTE)
  assert.equal(world.runs.length, 1, 'and it waits')
})

test('an import that was stopped for its time says so in the history', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' } })
  Object.assign(world, { codes: { demo: 1 }, reason: 'Stopped because it took more than 20 minutes' })
  await world.advance(MINUTE)
  assert.deepEqual(world.store.runs('demo').map(({ status, error }) => [status, error]), [['failed', world.reason]])
})

test('a start that throws blocks nothing', async (t) => {
  const world = createWorld(t, { start: () => { throw new Error('no memory') }, schedules: { demo: '* * * * *' }, maxAtOnce: 1 })
  await world.advance(MINUTE)
  assert.ok(!world.scheduler.isRunning('demo'))
  assert.equal(world.store.runs('demo')[0].status, 'failed')
  assert.ok(world.lines.some((line) => line.includes('no memory')))
})

test('missed runs are made up for once, spread over a few minutes', async (t) => {
  const world = createWorld(t, {
    schedules: { demo: '0 3 * * *', calendar: '30 3 * * *', sheets: '0 5 * * *', plain: '0 13 * * *' },
    prepare({ store }) {
      const { now } = store
      store.now = () => Date.parse('2026-06-12T12:00:00+03:00') // three days ago
      for (const id of ['demo', 'calendar']) store.finishRun(store.startRun(id, 'schedule'), { status: 'ok' })
      store.now = () => Date.parse('2026-06-15T05:00:00+03:00')
      store.finishRun(store.startRun('sheets', 'schedule'), { status: 'ok' })
      store.now = now
    },
  })
  assert.equal(world.runs.length, 0, 'not all at the moment of the start')
  await world.advance(10 * MINUTE, 10 * SECOND)
  assert.deepEqual(world.times('demo'), ['2026-06-15 12:01:40'])
  assert.deepEqual(world.times('calendar'), ['2026-06-15 12:03:20'])
  assert.deepEqual(world.times('sheets'), [], 'it has run today')
  assert.deepEqual(world.times('plain'), [], 'it has never run, so nothing was missed')
  await world.advance(DAY)
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo', 'calendar', 'plain', 'demo', 'calendar', 'sheets'])
})

test('a restart remembers that an adapter is waiting', async (t) => {
  const world = createWorld(t, { schedules: { demo: '* * * * *' } })
  world.codes.demo = 1
  await world.advance(2 * HOUR) // failed at 1, 11, 31 and 71 minutes: the next one is at 151
  assert.equal(world.runs.length, 4)
  await world.scheduler.stop()
  assert.equal(local(world.restart().nextRun('demo')), '2026-06-15 14:31:00')
  await world.advance(30 * MINUTE)
  assert.equal(world.runs.length, 4)
  await world.advance(5 * MINUTE)
  assert.equal(world.runs.length, 5)
})

// The clocks in Helsinki: 2026-03-29 03:00 → 04:00, and 2026-10-25 04:00 → 03:00
for (const [name, now, cron, expected] of [
  ['spring', '2026-03-27T12:00:00+02:00', '30 3 * * *', ['2026-03-28 03:30:00', '2026-03-29 04:00:00', '2026-03-30 03:30:00', '2026-03-31 03:30:00']],
  ['autumn', '2026-10-23T12:00:00+03:00', '30 3 * * *', ['2026-10-24 03:30:00', '2026-10-25 03:30:00', '2026-10-26 03:30:00', '2026-10-27 03:30:00']],
  ['autumn, twice a day', '2026-10-24T12:00:00+03:00', '30 3,15 * * *', [
    '2026-10-24 15:30:00', '2026-10-25 03:30:00', '2026-10-25 15:30:00', '2026-10-26 03:30:00', '2026-10-26 15:30:00',
    '2026-10-27 03:30:00', '2026-10-27 15:30:00', '2026-10-28 03:30:00',
  ]],
]) {
  test(`a run at 3:30 when the clocks change: ${name}`, async (t) => {
    const world = createWorld(t, { now, schedules: { calendar: cron } })
    await world.advance(4 * DAY)
    assert.deepEqual(world.times('calendar'), expected)
  })

  test(`the same when the server is restarted every hour: ${name}`, async (t) => {
    const world = createWorld(t, { now, schedules: { calendar: cron } })
    for (let i = 0; i < 4 * 24; i++) {
      await world.advance(HOUR)
      await world.scheduler.stop()
      world.restart()
    }
    assert.deepEqual(world.times('calendar'), expected)
  })
}

test('hourly imports go on every hour when the clocks change', async (t) => {
  for (const now of ['2026-03-28T22:00:00Z', '2026-10-24T22:00:00Z']) {
    await t.test(now, async (t) => {
      const world = createWorld(t, { now, schedules: { demo: '40 * * * *' } })
      await world.advance(6 * HOUR)
      assert.deepEqual(world.runs.slice(1).map(({ at }, i) => at - world.runs[i].at), Array(5).fill(HOUR))
    })
  }
})

test('cron lines', () => {
  for (const line of ['15 * * * *', '*/30 * * * *', '30 3 * * 1-5', '0 0 29 2 *', ' 1  2 * * * ']) assert.ok(parseCron(line).nextRun(), line)
  for (const line of ['', 'x', '60 * * * *', '* * * * * *', '@daily', '? * * * *', '0 0 31 4 *', '2027-01-01T00:00:00', null, 5]) {
    assert.throws(() => parseCron(line), Error, String(line))
  }
})

test('stop starts nothing more, and waits for what is running', async (t) => {
  const world = createWorld(t, { schedules: { demo: '1 * * * *', plain: '1 * * * *' }, hold: true, maxAtOnce: 1 })
  await world.advance(MINUTE)
  let stopped = false
  const stopping = world.scheduler.stop().then(() => { stopped = true })
  await world.advance(5 * SECOND, SECOND)
  assert.equal(stopped, false)
  await world.finish('demo')
  await stopping
  assert.deepEqual(world.runs.map(({ id }) => id), ['demo'])
  assert.throws(() => world.scheduler.runNow('demo'), /stopped/)
})

test('stop waits for 10 seconds at most', async (t) => {
  const world = createWorld(t, { schedules: { demo: '1 * * * *' }, hold: true })
  await world.advance(MINUTE)
  let stopped = false
  const stopping = world.scheduler.stop().then(() => { stopped = true })
  await world.advance(9 * SECOND, SECOND)
  assert.equal(stopped, false)
  await world.advance(SECOND)
  assert.equal(stopped, true)
  await stopping
  world.records = false
  await world.finish('demo', null)
  assert.equal(world.store.runs('demo').length, 0, 'stopped with the server: no failure of the adapter')
})

test('all adapters are looked at every hour, receivers too', async (t) => {
  const world = createWorld(t)
  await world.advance(59 * MINUTE)
  assert.deepEqual(world.told, [])
  await world.advance(MINUTE)
  assert.deepEqual(world.told, ['demo', 'plain', 'windowed', 'calendar', 'sheets', 'phone'])
})
