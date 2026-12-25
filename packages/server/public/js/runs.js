// Runs that were started here: the answer only says "accepted", so watch until they have ended.
import { post } from './api.js'
import { count } from './format.js'
import { tell, warn } from './messages.js'

const PATIENCE = 60_000 // for the run to appear in the history

const started = new Map() // adapter id → the run before it, and when

/** @param {object} adapter @param {{from?: string, to?: string, again?: boolean}} [what] nothing: go on from the last time */
export async function startRun(adapter, what = {}, options) {
  await post(`/adapters/${encodeURIComponent(adapter.id)}/runs`, what, options)
  started.set(adapter.id, { before: adapter.lastRun?.id, at: Date.now() })
}

/** Accepted, but not in the history yet? */
export const isStarting = (adapter) => started.has(adapter.id) && !adapter.running

/** Call with every new answer. Says how the runs went. */
export function watchRuns(adapters) {
  for (const adapter of adapters) {
    const start = started.get(adapter.id)
    if (!start || adapter.running) continue
    const { title, lastRun } = adapter
    if (lastRun && lastRun.id !== start.before && lastRun.status !== 'running') {
      started.delete(adapter.id)
      if (lastRun.status === 'ok') tell(`${title}: done, ${count(lastRun.indexed, 'document')}`)
      else warn(`${title}: ${lastRun.status === 'partial' ? 'a part of the run failed' : 'the run failed'}. ${adapter.message ?? ''}`.trim())
    } else if (Date.now() - start.at > PATIENCE) {
      started.delete(adapter.id)
      warn(`${title}: the run was accepted but did not start. The log of the server may say why.`)
    }
  }
}

/** How long to wait before asking again, in ms. */
export function pace(adapters) {
  if (adapters.some(isStarting)) return 1000
  return adapters.some((adapter) => adapter.running) ? 3000 : 60_000
}
