// Is an adapter all right? One answer for the web interface, the command line and the mails.
import { resolveSettings } from './adapter.js'
import { describeError } from './log.js'

const DAY = 86400e3

/**
 * - unconfigured: settings or the sign-in are missing
 * - paused: it could run, but is switched off
 * - failing: the last run failed, wholly or partly
 * - stale: it runs without errors, but nothing new has come for longer than is normal
 * - ok
 */
export const HEALTH = Object.freeze(['ok', 'stale', 'failing', 'paused', 'unconfigured'])

/**
 * @param {object} adapter
 * @param {{store: import('./store.js').Store, connections: import('./connections.js').Connections}} parts
 * @param {number} [now]
 */
export function describeAdapter(adapter, { store, connections }, now = Date.now()) {
  const { cron, enabled: scheduled, newestEvent } = store.schedule(adapter.id)
  // A receiver has no schedule: it is on as soon as it has its settings
  const enabled = scheduled || adapter.kind === 'receiver'
  const recent = store.runs(adapter.id, 20)
  const lastRun = recent[0]
  const finished = recent.find((run) => run.status !== 'running')
  const problem = missing(adapter, { store, connections })
  // Without any data, the waiting began with the first run
  const since = newestEvent ?? store.firstRun(adapter.id)
  const age = since ? now - since.getTime() : undefined
  const stale = adapter.limits.staleAfter !== null && age !== undefined && age > adapter.limits.staleAfter

  let health = 'ok'
  let message = ''
  if (problem) {
    health = 'unconfigured'
    message = problem
  } else if (!enabled) {
    health = 'paused'
  } else if (finished && finished.status !== 'ok') {
    health = 'failing'
    message = finished.error?.split('\n')[0] ?? 'The last run failed'
  } else if (stale) {
    health = 'stale'
    message = newestEvent ? `Nothing new for ${Math.floor(age / DAY)} days` : `Nothing has come in ${Math.floor(age / DAY)} days`
  }

  return {
    id: adapter.id,
    title: adapter.title,
    description: adapter.description,
    kind: adapter.kind,
    health,
    message,
    enabled,
    cron: cron ?? adapter.schedule,
    newestEvent,
    lastRun,
    running: lastRun?.status === 'running' && store.isLocked(`run/${adapter.id}`),
  }
}

function missing(adapter, { store, connections }) {
  try {
    resolveSettings(adapter.settings, store.settings(adapter.id))
    if (!adapter.connection) return undefined
    const { provider, scopes } = adapter.connection
    const status = connections.status(provider, scopes)
    if (!status.configured) return `${status.title}: the ${status.signIn ? 'client ID and secret are' : 'API key is'} missing`
    if (status.refused) {
      return status.signIn ? `${status.title} no longer accepts the sign-in. Connect it again.` : `${status.title} doesn't accept the API key. Create a new one.`
    }
    return status.connected ? undefined : `Not connected to ${status.title}`
  } catch (error) {
    return describeError(error)
  }
}
