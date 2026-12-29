// What the states mean, in words, and which come first.
import { count } from './format.js'

export const HEALTH = Object.freeze({
  failing: { label: 'Failing', icon: 'failing' },
  stale: { label: 'Standing still', icon: 'stale' },
  ok: { label: 'Working', icon: 'ok' },
  paused: { label: 'Paused', icon: 'paused' },
  unconfigured: { label: 'Not set up', icon: 'unconfigured' },
})
const ORDER = Object.keys(HEALTH)

const RUN_STATES = Object.freeze({
  ok: { label: 'OK', icon: 'ok', tone: 'ok' },
  partial: { label: 'Partly failed', icon: 'failing', tone: 'failing' },
  failed: { label: 'Failed', icon: 'failing', tone: 'failing' },
  running: { label: 'Running', icon: 'running', tone: 'running' },
})
const TRIGGERS = { schedule: 'Schedule', manual: 'Command line', web: 'By hand' }

export const triggerLabel = (trigger) => TRIGGERS[trigger] ?? trigger ?? ''

/** Receivers have no schedule and no runs: a device sends its data when it likes. */
export const isReceiver = ({ kind }) => kind === 'receiver'

/** The provider no longer accepts the sign-in or the key, and only the user can give a new one. */
export const isRefused = (adapter) => adapter.health === 'unconfigured' && Boolean(adapter.connection?.refused)

/** The state as a word, an icon and a colour. */
export function healthOf(adapter) {
  const { health } = adapter
  const { label, icon } = HEALTH[health] ?? { label: health, icon: 'unconfigured' }
  // Nothing is wrong, but nobody has seen it work either.
  if (health === 'ok' && !adapter.newestEvent) return { label: 'Waiting for data', icon: 'unconfigured', tone: 'paused' }
  if (health === 'failing' && adapter.lastRun?.status === 'partial') return { label: 'Partly failing', icon, tone: health }
  const stuck = isStuck(adapter)
  if (isRefused(adapter)) return { label: adapter.connection.signIn === false ? 'Key not accepted' : 'Sign-in withdrawn', icon: stuck ? 'failing' : icon, tone: stuck ? 'failing' : health }
  return { label, icon, tone: stuck ? 'failing' : health }
}

// Switched on, but it can't run. Receivers are always on, so for them it says nothing.
const isStuck = (adapter) => adapter.health === 'unconfigured' && Boolean(adapter.enabled) && !isReceiver(adapter)

/** What is stuck stands still as silently as anything, although its state is only "not set up". */
export function needsAttention(adapter) {
  return adapter.health === 'failing' || adapter.health === 'stale' || isStuck(adapter)
}

/** Why, in one sentence. Empty if there is nothing to say. */
export function reasonOf(adapter) {
  const message = adapter.message ?? ''
  if (adapter.health === 'stale' && adapter.lastRun) return `${message || 'Nothing new'}, although it runs without errors`
  if (isStuck(adapter) && !isRefused(adapter)) return `Switched on, but can't run. ${message}`.trim()
  return message
}

export function runState({ status }) {
  return RUN_STATES[status] ?? { label: status, icon: 'unconfigured', tone: 'paused' }
}

export function groupAdapters(adapters) {
  const rank = (adapter) => ORDER.indexOf(isStuck(adapter) ? 'failing' : adapter.health)
  const sorted = [...adapters].sort((a, b) => rank(a) - rank(b) || a.title.localeCompare(b.title))
  const rest = sorted.filter((adapter) => !needsAttention(adapter))
  return {
    attention: sorted.filter(needsAttention),
    working: rest.filter(({ health }) => health === 'ok'),
    off: rest.filter(({ health }) => health !== 'ok'),
  }
}

/** The heading of the overview, and the line below it. */
export function summarize({ attention, working, off }) {
  const paused = off.filter(({ health }) => health === 'paused').length
  const withdrawn = off.filter(isRefused).length
  const missing = off.length - paused - withdrawn
  let headline = 'Nothing is running yet'
  if (attention.length) headline = `${attention.length} ${attention.length === 1 ? 'needs' : 'need'} attention`
  else if (working.length) headline = 'Everything is working'
  const details = [
    working.length > 0 && (attention.length ? `${working.length} working` : `${count(working.length, 'source')} up to date`),
    paused > 0 && `${paused} paused`,
    withdrawn > 0 && `${count(withdrawn, 'sign-in')} withdrawn`,
    missing > 0 && `${missing} not set up`,
  ]
  return { headline, details: details.filter(Boolean).join(', ') }
}

/** The runs in the order of the server, with a note where an error only repeats itself. */
export function markRepeats(runs) {
  return runs.map((run, i) => ({
    ...run,
    repeated: Boolean(run.error) && run.error === runs[i - 1]?.error,
  }))
}
