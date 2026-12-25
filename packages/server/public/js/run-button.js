// "Run now", which also shows that the adapter is running.
import { h, setAttribute, setText } from './dom.js'
import { warnOf } from './messages.js'
import { isStarting, startRun } from './runs.js'

/**
 * @param {() => object} adapter the newest summary
 * @param {() => Promise<void>} refresh gets a newer one
 */
export function runButton(adapter, refresh, className = '') {
  let sending = false
  const element = h('button', { type: 'button', class: `button run ${className}`.trim(), onclick: start })
  // It isn't disabled meanwhile, because that would take the focus away.
  const blocked = () => sending || adapter().running || isStarting(adapter())

  const update = () => {
    const text = adapter().running ? 'Running…' : blocked() ? 'Starting…' : 'Run now'
    setText(element, text)
    setAttribute(element, 'aria-label', `${text}: ${adapter().title}`)
    setAttribute(element, 'aria-disabled', blocked() ? 'true' : null)
  }

  async function start() {
    if (blocked()) return
    sending = true
    update()
    try {
      await startRun(adapter())
    } catch (error) {
      warnOf(error)
    }
    sending = false
    try {
      await refresh()
    } catch (error) {
      warnOf(error)
    }
    update()
  }

  return { element, update }
}
