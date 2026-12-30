// Starts the imports when their time comes, a few at a time, each in a process of its own.
//
// There is one timer for everything. It wakes up when the next import is due, and at least once a
// minute to see what the command line has changed.
import crypto from 'node:crypto'
import { Cron } from 'croner'
import { LockedError, ownerOf } from 'correl8'

const MINUTE = 60e3
const HOUR = 60 * MINUTE
const FIRST_WAIT = 5 * MINUTE
const LONGEST_WAIT = 23 * HOUR // a little less than a day, or a daily import would miss every other day
const SPREAD = 5 * MINUTE // missed runs are made up for within this time after the start
const PATIENCE = 10e3 // for running imports at the end; then they are asked to stop
const EXIT = { ok: 0, settings: 2, running: 75 }

/** Throws an error with a message for the user if the cron line isn't usable. */
export function parseCron(line) {
  // croner also takes seconds, years, dates, names such as @daily, and ? for the present time
  if (typeof line !== 'string' || line.trim().split(/\s+/).length !== 5 || line.includes('?')) {
    throw new Error('Five fields are needed, such as 15 * * * *')
  }
  let cron
  try {
    // no-wildcard: "30 3 * * *" and also "30 3,15 * * *" run exactly once when the clocks change
    cron = new Cron(line, { paused: true, mode: '5-part', fixedTimeRule: 'no-wildcard' })
  } catch (error) {
    throw new Error(error.message.replace(/^CronPattern: /, ''), { cause: error })
  }
  if (!cron.nextRun()) throw new Error('There is no such day')
  return cron
}

/**
 * @param {object} options
 * @param {Map<string, object>} options.adapters
 * @param {import('correl8').Store} options.store
 * @param {import('correl8').Logger} options.log
 * @param {(id: string, options: {trigger: string, from?: string, to?: string, again?: boolean}) => Promise<{code: number|null, reason?: string}>} options.start
 *   runs one import. Codes: 0 done, 1 failed, 2 settings missing, 75 already running, null killed
 * @param {(adapter: object) => Promise<void>} [options.notify] called when the health may have changed
 * @param {number} [options.maxAtOnce]
 * @param {() => number} [options.now]
 */
export function createScheduler({ adapters, store, log, start, notify, maxAtOnce = 3, now = Date.now }) {
  const states = new Map([...adapters.values()]
    .filter((adapter) => adapter.kind !== 'receiver')
    .map((adapter) => [adapter.id, { adapter, line: null, cron: null, due: null, failures: 0, failedAt: 0, pausedUntil: 0, signature: '' }]))
  const queue = []
  const running = new Map() // id -> a promise that ends with the run
  let timer
  let stopped = false
  let reviewed = now()

  const isRunning = (id) => running.has(id) || queue.some((job) => job.state.adapter.id === id)

  // When

  /** Reads the schedule again. True if it is another than before. */
  function reread(state) {
    const { id, title, schedule } = state.adapter
    const { cron, enabled } = store.schedule(id)
    const line = enabled ? cron ?? schedule : null
    if (line === state.line) return false
    state.line = line
    state.cron = null
    if (line) {
      try {
        state.cron = parseCron(line)
      } catch (error) {
        log.error(`${title} won't run: the schedule "${line}" isn't valid:`, error)
      }
    }
    return true
  }

  /** Has the source asked for no requests before some time? The last run tells, also one by hand. */
  function pauseOf({ adapter }) {
    const last = store.runs(adapter.id, 2).find((run) => run.status !== 'running')
    return last?.retryAt?.getTime() ?? 0
  }

  /** The first scheduled time after the given one, but later and later after failures in a row. */
  function next(state, after) {
    const wait = Math.min(FIRST_WAIT * 2 ** state.failures, LONGEST_WAIT)
    const from = Math.max(after, state.pausedUntil - 1, state.failures ? state.failedAt + wait - 1 : 0) // -1: at its end is fine
    return state.cron?.nextRun(new Date(from))?.getTime() ?? null
  }

  function plan(state) {
    state.pausedUntil = pauseOf(state)
    state.due = next(state, now())
  }

  /** Has something happened that makes it worth trying again: other settings, or a success by hand? */
  function isWorthTrying(state) {
    const [latest] = store.runs(state.adapter.id, 1)
    return (latest?.status === 'ok' && latest.started.getTime() >= state.failedAt) || signatureOf(state.adapter) !== state.signature
  }

  function signatureOf({ id, connection }) {
    let values
    try {
      values = [store.settings(id)]
      if (connection) values.push(store.settings(ownerOf(connection.provider)), store.tokens(connection.provider)?.refreshToken)
    } catch {
      values = 'unreadable'
    }
    return crypto.createHash('sha256').update(JSON.stringify(values)).digest('hex')
  }

  /** After a start: goes on from the run history, and makes up for what was missed, once. */
  function recover() {
    const missed = []
    for (const state of states.values()) {
      reread(state)
      const runs = store.runs(state.adapter.id, 20).filter((run) => run.status !== 'running')
      for (const run of runs) {
        if (run.status === 'ok') break
        state.failures += 1
        if (run.trigger === 'web') break // "run now" had ended the waiting
      }
      if (state.failures) {
        state.failedAt = runs[0].finished.getTime()
        state.signature = signatureOf(state.adapter)
      }
      plan(state)
      const [last] = store.runs(state.adapter.id, 1)
      const expected = last && next(state, last.started.getTime())
      if (expected && expected <= now()) missed.push(state)
    }
    missed.forEach((state, i) => {
      state.due = Math.min(state.due ?? Infinity, now() + Math.round(((i + 1) * SPREAD) / (missed.length + 1)))
    })
    if (missed.length) log.info(`Runs missed while the server was down: ${missed.map((state) => state.adapter.title).join(', ')}`)
  }

  function check() {
    if (stopped) return
    try {
      for (const state of states.values()) {
        let changed = reread(state)
        if (state.failures && isWorthTrying(state)) {
          state.failures = 0
          changed = true
        }
        if (changed || pauseOf(state) !== state.pausedUntil) plan(state)
        if (!state.line) unqueue(state)
        if (state.due === null || state.due > now()) continue
        plan(state)
        if (!isRunning(state.adapter.id)) enqueue(state, { trigger: 'schedule' })
      }
      startNext()
      if (now() - reviewed >= HOUR) {
        reviewed = now()
        review()
      }
    } catch (error) {
      log.error('The scheduler had a problem and tries again in a minute:', error)
    }
    arm()
  }

  function arm() {
    clearTimeout(timer)
    if (stopped) return
    const dues = [...states.values()].map((state) => state.due).filter((due) => due !== null)
    const wait = Math.min(MINUTE, ...dues.map((due) => due - now()))
    timer = setTimeout(check, Math.max(wait, 1))
    timer.unref()
  }

  // What

  function enqueue(state, options) {
    const { promise, resolve } = Promise.withResolvers()
    queue.push({ state, options, resolve })
    return promise
  }

  /** Switched off while it was waiting for its turn. What the user has asked for stays. */
  function unqueue(state) {
    const at = queue.findIndex((job) => job.state === state && job.options.trigger === 'schedule')
    if (at >= 0) queue.splice(at, 1)[0].resolve({ code: null })
  }

  function startNext() {
    while (!stopped && queue.length && running.size < maxAtOnce) {
      const job = queue.shift()
      // run() may not begin before it has been noted down here, or its end would come first
      running.set(job.state.adapter.id, Promise.resolve(job).then(run))
    }
  }

  async function run({ state, options, resolve }) {
    const { adapter } = state
    let result = { code: null }
    try {
      const before = store.runs(adapter.id, 1)[0]?.id ?? 0
      try {
        result = await start(adapter.id, options)
      } catch (error) {
        log.error(`${adapter.title}: the import couldn't be started:`, error)
        result = { code: null, reason: "The import couldn't be started" }
      }
      settle(state, result, options, before)
    } catch (error) {
      log.error(`${adapter.title}:`, error)
    }
    running.delete(adapter.id)
    resolve(result)
    startNext()
    arm()
    if (!stopped) await tell(adapter)
  }

  function settle(state, { code, reason }, { trigger }, before) {
    if (stopped && code !== EXIT.ok) return // probably stopped together with the server
    if (code === EXIT.ok) {
      state.failures = 0
    } else if (code !== EXIT.running) {
      const { id } = state.adapter
      const error = reason ?? (code === EXIT.settings ? 'Settings are missing' : 'The import ended before it was ready')
      // A process that crashed hasn't written down that it failed. Nobody would notice.
      const [latest] = store.runs(id, 1)
      if (!latest || latest.id <= before) store.finishRun(store.startRun(id, trigger), { status: 'failed', error })
      else if (latest.status === 'running') store.finishRun(latest.id, { status: 'failed', error })
      else if (reason) store.finishRun(latest.id, { ...latest, error: reason }) // it only knows that it was stopped
      state.failures += 1
      state.failedAt = now()
      state.signature = signatureOf(state.adapter)
    }
    plan(state)
  }

  // Telling

  async function tell(adapter) {
    try {
      await notify?.(adapter)
    } catch (error) {
      log.error(`${adapter.title}: couldn't send a message about it:`, error)
    }
  }

  /** Data can stop coming without any run that fails, and receivers have no runs at all. */
  async function review() {
    for (const adapter of adapters.values()) if (!stopped) await tell(adapter)
  }

  recover()
  check()

  return {
    /** When the import runs next, or null if it is switched off. */
    nextRun(id) {
      const due = states.get(id)?.due ?? null
      return due === null ? null : new Date(due)
    },

    /** True also while it waits for its turn. */
    isRunning,

    /** Settings or the schedule have changed: forget earlier failures, and plan again. */
    refresh(id) {
      const state = states.get(id)
      if (state?.failures) {
        state.failures = 0
        plan(state)
      }
      check()
    },

    /**
     * Runs an import as soon as there is room.
     * @returns {Promise<{code: number|null}>} when it has ended; never rejected
     * @throws {LockedError} at once, if it is running already
     */
    runNow(id, { from, to, again } = {}) {
      const state = states.get(id)
      if (!state) throw new TypeError(`There is no import "${id}"`)
      if (stopped) throw new Error('The scheduler has been stopped')
      if (isRunning(id) || store.isLocked(`run/${id}`)) throw new LockedError(id)
      state.failures = 0
      plan(state)
      const done = enqueue(state, { trigger: 'web', from, to, ...(again && { again }) })
      startNext()
      arm()
      return done
    },

    /** Starts nothing more, and waits a while for what is running. */
    async stop() {
      stopped = true
      clearTimeout(timer)
      for (const job of queue.splice(0)) job.resolve({ code: null })
      let patience
      await Promise.race([
        Promise.all(running.values()),
        new Promise((resolve) => { patience = setTimeout(resolve, PATIENCE) }),
      ])
      clearTimeout(patience)
    },
  }
}
