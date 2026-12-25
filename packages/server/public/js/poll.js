// Repeated requests: often while something runs, seldom otherwise, never while nobody looks.
import { clockTime } from './format.js'
import { setText } from './dom.js'

const RETRY = 10_000

/**
 * Calls the task again and again until the signal is aborted. The first time is up to the page.
 * @param {() => Promise<void>} task
 * @param {{signal: AbortSignal, interval: () => number}} options interval in ms, asked every time
 * @returns {{soon: () => void}} soon: the interval has changed, don't wait for the old one
 */
export function poll(task, { signal, interval }) {
  const note = document.getElementById('offline')
  let timer
  let busy = false
  let last = Date.now()

  const plan = (delay) => {
    clearTimeout(timer)
    if (!signal.aborted && !document.hidden) timer = setTimeout(run, delay)
  }
  const run = async () => {
    if (busy) return
    busy = true
    let delay
    try {
      await task()
      last = Date.now()
      setText(note, '')
      delay = interval()
    } catch (error) {
      if (signal.aborted) return
      setText(note, `${error.message} This page shows how things were at ${clockTime(last)}. It tries again by itself.`)
      delay = RETRY
    } finally {
      busy = false
    }
    plan(delay)
  }
  const look = () => (document.hidden ? clearTimeout(timer) : run())

  document.addEventListener('visibilitychange', look, { signal })
  signal.addEventListener('abort', () => {
    clearTimeout(timer)
    setText(note, '')
  })
  plan(interval())
  return { soon: () => plan(interval()) }
}
