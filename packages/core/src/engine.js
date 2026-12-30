// Runs an adapter: works out which periods to import, calls it for each, and keeps the books.
//
// The cursor says how far the source has been *checked*, not what the newest document is. It moves
// over empty periods, so a source without data for a year can't block the import.
import crypto from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { buildDocument } from './document.js'
import { duration, resolveSettings } from './adapter.js'
import { BusyError, ConnectError, HttpError, SettingsError } from './errors.js'
import { busyWait, createHttp } from './http.js'
import { describeError, Logger } from './log.js'

const LOCK_TTL = 5 * 60e3
const RENEW_EVERY = 60e3
export const RUN_TIME = duration('10m') // no new window is started after this; the next run goes on
const FUTURE_TOLERANCE = 60e3
const BUSY_ATTEMPTS = 4
const LONGEST_PAUSE = 7 * 86400e3 // a source that asks for more has probably got its units wrong

/**
 * @param {object} options
 * @param {object} options.adapter from defineAdapter
 * @param {import('./store.js').Store} options.store
 * @param {import('./client.js').Correl8} options.correl8
 * @param {import('./connections.js').Connections} [options.connections]
 * @param {string} [options.trigger] manual, schedule or web
 * @param {Date} [options.from] import this period instead of going on from the cursor
 * @param {Date} [options.to]
 * @param {boolean} [options.again] forget what has been read, and begin from the beginning
 * @param {AbortSignal} [options.signal]
 * @param {Logger} [options.log]
 * @param {typeof fetch} [options.fetch]
 * @param {() => number} [options.now]
 * @returns {Promise<{runId: number, status: 'ok'|'partial'|'failed', indexed: number, windows: number,
 *   caughtUp: boolean, more: boolean, busy: boolean, errors: {stream: string, error: Error}[]}>}
 * @throws {LockedError} if the adapter is already running
 */
export async function runAdapter({
  adapter, store, correl8, connections, trigger = 'manual', from, to, again = false, signal,
  log = new Logger(), fetch = globalThis.fetch, now = Date.now, runTime = RUN_TIME, retryDelay,
}) {
  const lock = store.lock(`run/${adapter.id}`, LOCK_TTL)
  const lost = new AbortController()
  const renewal = setInterval(() => {
    if (!lock.renew()) lost.abort(new Error('Another process took over this adapter'))
  }, RENEW_EVERY)
  renewal.unref()

  if (again) store.resetProgress(adapter.id)
  store.closeAbandonedRuns(adapter.id)
  const runId = store.startRun(adapter.id, trigger)
  const totals = { indexed: 0, windows: 0 }
  const errors = []
  let caughtUp = true
  const stop = signal ? AbortSignal.any([signal, lost.signal]) : lost.signal

  try {
    const settings = resolveSettings(adapter.settings, store.settings(adapter.id))
    log.hide(Object.keys(adapter.settings).filter((k) => adapter.settings[k].secret).map((k) => settings[k]))
    for (const [name, fields] of Object.entries(adapter.indices)) await correl8.ensureIndex(name, fields)

    const base = { adapter, settings, store, correl8, connections, log, fetch, now, totals, retryDelay }
    const streams = adapter.streams
      ? (await adapter.streams(createContext({ ...base, signal: withTimeout(stop, adapter) }))).map(toStream)
      : [{ key: '' }]
    // The one that has waited longest goes first. With hundreds of streams, or a few that hang, a run may
    // end before the last ones, and in a fixed order their turn would never come.
    const lastTurn = new Map(streams.map((stream) => [stream, store.progress(adapter.id, stream.key).attempted?.getTime() ?? 0]))
    streams.sort((a, b) => lastTurn.get(a) - lastTurn.get(b))
    const deadline = now() + runTime

    for (const [i, stream] of streams.entries()) {
      if (now() >= deadline) {
        caughtUp = false
        // The next scheduled run begins with these. For a period given by hand there is none.
        if (from) errors.push({ stream: '', error: new Error(`The time ran out before ${streams.length - i} of ${streams.length} parts were read. Import the period again, or on the command line, where there is no limit.`) })
        break
      }
      store.noteAttempt(adapter.id, stream.key)
      try {
        const done = await runStream({ ...base, stream, from, to, stop, deadline })
        caughtUp &&= done
      } catch (error) {
        stop.throwIfAborted()
        const title = stream.title ?? stream.key
        errors.push({ stream: stream.key, title, error })
        log.error(title ? `${title}:` : 'Import failed:', error)
        if (error instanceof SettingsError) break // the other streams would fail the same way
        if (error instanceof BusyError) {
          const left = streams.length - i - 1
          if (left) caughtUp = false
          // The next scheduled run begins with these. For a period given by hand there is none.
          if (left && from) errors.push({ stream: '', error: new Error(`${left} of ${streams.length} parts were not read. Import the period again later.`) })
          break
        }
      }
    }
  } catch (error) {
    errors.push({ stream: '', error })
    log.error(error)
  } finally {
    clearInterval(renewal)
    const status = !errors.length ? 'ok' : totals.windows ? 'partial' : 'failed'
    const busy = busyOf(errors)
    const retryAt = busy?.retryAfter === undefined ? undefined : new Date(now() + Math.min(busy.retryAfter, LONGEST_PAUSE))
    const lines = errors.map(({ title, error }) => (title ? `${title}: ` : '') + describeError(error))
    if (busy) {
      const until = retryAt ? `, and asks to wait until ${retryAt.toLocaleString('sv-SE').slice(0, 16)}` : ''
      lines.push(`The run ended here, because ${adapter.title} wants fewer requests${until}.`)
      log.warn(lines.at(-1))
    }
    const text = lines.join('\n')
    store.finishRun(runId, { ...totals, status, error: text ? log.redact(text) : undefined, retryAt })
    lock.release()
  }

  const status = !errors.length ? 'ok' : totals.windows ? 'partial' : 'failed'
  return { runId, status, ...totals, caughtUp: caughtUp && !errors.length, more: !caughtUp, busy: Boolean(busyOf(errors)), errors }
}

const busyOf = (errors) => errors.find(({ error }) => error instanceof BusyError)?.error

/** Imports one stream. Returns false if there is more to do on the next run. */
async function runStream(options) {
  const { adapter, store, stream, stop, now, deadline, totals, log } = options
  const { window } = adapter
  const saved = store.progress(adapter.id, stream.key)

  const runWindow = async (from, to, cursor) => {
    const signal = withTimeout(stop, adapter)
    const progress = { state: store.progress(adapter.id, stream.key).state }
    const ctx = createContext({ ...options, signal, progress, from, to })
    const left = await untilAborted(adapter.import(ctx), signal) === false
    // Only now: if the import fails, the next run repeats this window.
    store.saveProgress(adapter.id, stream.key, { cursor, state: progress.changed ? progress.state : undefined })
    totals.windows += 1
    return !left
  }

  if (!window) {
    return runWindow(options.from, options.to ?? new Date(now()), undefined)
  }

  const manual = Boolean(options.from)
  const end = Math.min(options.to?.getTime() ?? Infinity, now())
  let position = (options.from ?? saved.cursor ?? await firstCursor(options)).getTime()
  if (position > now() + FUTURE_TOLERANCE) position = now()
  if (saved.cursor === undefined && !manual) {
    log.info(`Starting from ${new Date(position).toISOString()}`)
    // Remembered before the import: if only a part of the first window is stored, the newest document
    // would otherwise be the next starting point, and what was refused would never be tried again.
    store.saveProgress(adapter.id, stream.key, { cursor: new Date(position) })
  }

  let done = true
  for (let count = 0; position < end || count === 0; count++) {
    if (!manual && count >= window.perRun) return false
    if (now() >= deadline) {
      // A scheduled import goes on from the cursor next time. For a period given by hand nobody would.
      if (manual) throw new Error(`The time ran out at ${new Date(position).toISOString()}. Import the rest separately.`)
      return false
    }
    stop.throwIfAborted()
    const to = Math.min(position + window.size, end)
    const from = manual ? position : position - window.overlap
    // A period given by hand moves the cursor only if it continues from it. It never moves back.
    const moves = manual ? saved.cursor && position <= saved.cursor.getTime() && to > saved.cursor.getTime() : true
    if (to > from && !await runWindow(new Date(from), new Date(to), moves ? new Date(to) : undefined)) done = false
    if (moves) saved.cursor = new Date(to)
    position = to
    if (position >= end) break
  }
  return done
}

/** Where to begin the first time: after what is stored already, or as far back as the adapter says. */
async function firstCursor({ adapter, correl8, stream, now }) {
  const { index = Object.keys(adapter.indices)[0], field, filter } = adapter.resume?.(stream) ?? {}
  // Some sources have events in the future, which say nothing about how far the import has come.
  const newest = await correl8.newest(index, { field, filter, before: new Date(now()) })
  if (newest) return newest
  const { start } = adapter.window
  return start.date ?? new Date(now() - start.ago)
}

/**
 * Does a request to a receiver have its token in the Authorization header? Not in the address: addresses
 * end up in the logs of web servers and proxies.
 */
export function hasToken({ headers }, token) {
  const given = /^Bearer (.+)$/i.exec(headers?.authorization ?? '')?.[1]
  return sameText(given, token)
}

// Takes the same time wherever the texts differ, so a token can't be guessed letter by letter.
function sameText(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false
  const hash = (text) => crypto.createHash('sha256').update(text).digest()
  return crypto.timingSafeEqual(hash(a), hash(b))
}

function parseOr(text) {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}

function toStream(stream) {
  if (typeof stream === 'string') return { key: stream }
  if (!stream?.key) throw new TypeError('A stream needs a key')
  return stream
}

function withTimeout(signal, adapter) {
  return AbortSignal.any([signal, AbortSignal.timeout(adapter.limits.timeout)])
}

// An adapter that ignores ctx.signal must not hang the run.
function untilAborted(promise, signal) {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason)
    if (signal.aborted) return abort()
    signal.addEventListener('abort', abort, { once: true })
    Promise.resolve(promise).then(resolve, reject).finally(() => signal.removeEventListener('abort', abort))
  })
}

/** What the adapter gets. See docs/adapter-contract.md. */
export function createContext({
  adapter, settings, store, correl8, connections, log, fetch, now, totals, signal, stream, progress, from, to, retryDelay = 1000,
}) {
  const http = createHttp({ fetch, signal, log, delay: retryDelay })
  const checkIndex = (name) => {
    if (!Object.hasOwn(adapter.indices, name)) throw new TypeError(`${adapter.id} hasn't declared the index "${name}"`)
  }

  const accessToken = (options) => {
    if (!adapter.connection) throw new TypeError(`${adapter.id} hasn't declared a connection`)
    return connections.accessToken(adapter.connection.provider, adapter.connection.scopes, { signal, ...options })
  }

  const index = async (name, events) => {
    checkIndex(name)
    const time = now()
    let newest = 0
    const docs = events.map((event) => {
      if (event.id === undefined || event.id === null || event.id === '') {
        throw new TypeError(`${adapter.id}: an event in "${name}" has no id, so importing it twice would duplicate it`)
      }
      const source = buildDocument({ module: adapter.id, dataset: `${adapter.id}.${name}`, ...event }, new Date(time))
      const start = Date.parse(source['@timestamp'])
      if (start <= time && start > newest) newest = start
      return { id: event.id, source }
    })
    const count = await correl8.indexAll(name, docs, { signal })
    totals.indexed += count
    if (newest) store.noteEvent(adapter.id, new Date(newest))
    return count
  }

  return {
    settings: Object.freeze({ ...settings }),
    from,
    to,
    stream,
    signal,
    log,
    now: () => new Date(now()),
    fetch: http.fetch,
    json: http.json,
    accessToken,

    /** json() with the access token. Gets a new token once if the source refuses the old one. */
    async api(url, init = {}) {
      const { provider } = adapter.connection ?? {}
      let token = await accessToken()
      for (let attempt = 1, tries = 1; ; ) {
        let status = 200
        let body
        let failure
        try {
          body = await http.json(url, { ...init, headers: { ...init.headers, authorization: `Bearer ${token}` } })
        } catch (error) {
          if (!(error instanceof HttpError)) throw error
          failure = error
          status = error.status
          body = parseOr(error.body)
        }
        if (connections.isBusy(provider, status, body)) {
          if (tries >= BUSY_ATTEMPTS) throw new BusyError(failure?.message ?? `${adapter.title} says there are too many requests`, { cause: failure })
          await sleep(busyWait(retryDelay, tries++), undefined, { signal })
          continue
        }
        if (!connections.isRefused(provider, status, body)) {
          if (failure) throw failure
          return body
        }
        if (attempt > 1) {
          throw new ConnectError(`${adapter.title} refuses a new access token. Connect it again.`, { cause: failure })
        }
        token = await accessToken({ rejected: token })
        attempt += 1
      }
    },

    /** Stores events in a declared index. An event with an id that exists replaces it. */
    index,

    /**
     * When the events are everything that the source has, or everything it has of a period: stores them, and
     * deletes the other documents.
     */
    async replaceAll(name, events, period) {
      const count = await index(name, events)
      const deleted = await correl8.deleteOthers(name, events.map(({ id }) => id), period)
      if (deleted) log.info(`${name}: deleted ${deleted} documents that the source no longer has`)
      return count
    },

    /**
     * Deletes what the source says is gone: documents that have one of the values in the field.
     * @param {{gte?: *, lt?: *, except?: Array}} [options] only those of a period; not those with these ids
     */
    async remove(name, fields, options) {
      checkIndex(name)
      return correl8.deleteWhere(name, fields, options)
    },

    state: {
      get: () => progress?.state,
      set: (value) => {
        if (!progress) throw new TypeError('There is no state outside import()')
        progress.state = value
        progress.changed = true
      },
    },
  }
}

/**
 * Takes in what a device or service sends. The web server calls this for every request.
 * @returns {(request: {query: object, body: *, headers: object}) => Promise<{status: number, body: *}>}
 */
export function createReceiver({ adapter, store, correl8, connections, log = new Logger(), fetch = globalThis.fetch, now = Date.now }) {
  let ready
  const prepare = async () => {
    for (const [name, fields] of Object.entries(adapter.indices)) await correl8.ensureIndex(name, fields)
  }
  return async (request) => {
    try {
      ready ??= prepare()
      await ready
    } catch (error) {
      ready = undefined // try again with the next request
      throw error
    }
    const settings = resolveSettings(adapter.settings, store.settings(adapter.id))
    log.hide(Object.keys(adapter.settings).filter((k) => adapter.settings[k].secret).map((k) => settings[k]))
    if (!hasToken(request, settings.token)) return { status: 401, body: { error: 'Wrong or missing token' } }
    const signal = AbortSignal.timeout(adapter.limits.timeout)
    const ctx = createContext({ adapter, settings, store, correl8, connections, log, fetch, now, totals: { indexed: 0 }, signal })
    return untilAborted(adapter.receive(ctx, request), signal)
  }
}
