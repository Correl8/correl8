// Tells when an adapter stops working, once, and when it works again.
import { spawn } from 'node:child_process'
import { describeAdapter } from 'correl8'
import { createCleaner } from './secrets.js'

const FAILURES = 2 // in a row; a single one passes often by itself
const SENDMAIL = '/usr/sbin/sendmail' // not in the PATH of ordinary users

/**
 * @param {object} options
 * @param {import('correl8').Store} options.store
 * @param {import('correl8').Connections} options.connections
 * @param {import('correl8').Logger} options.log
 * @param {string} [options.mailTo] an address; without it, only the log tells
 * @param {(mail: {to: string, subject: string, text: string}) => Promise<void>} [options.send]
 * @param {() => number} [options.now]
 * @returns {(adapter: object) => Promise<void>} call it whenever the health may have changed
 */
export function createNotifier({ store, connections, log, mailTo, send = sendMail, now = Date.now }) {
  const busy = new Set()

  return async function notify(adapter) {
    if (busy.has(adapter.id)) return
    const { health, message, enabled, lastRun, newestEvent } = describeAdapter(adapter, { store, connections }, now())
    // It has worked, and then a setting or permission was lost. One that is still being set up is no outage.
    const lost = health === 'unconfigured' && enabled && Boolean(lastRun || newestEvent)
    const told = store.progress('notify', adapter.id).state?.outage
    let subject
    if (!told && (health === 'stale' || lost || (health === 'failing' && hasFailedAgain(adapter)))) {
      subject = health === 'stale' ? `${adapter.title} gets no new data` : lost ? `${adapter.title} can't run` : `${adapter.title} is failing`
    } else if (told && health === 'ok') {
      subject = `${adapter.title} works again`
    } else {
      return // also when it was switched off: then the user knows
    }

    const text = createCleaner({ store, log, adapters: [adapter] })(message)
    busy.add(adapter.id)
    try {
      log.warn([subject, text].filter(Boolean).join(': '))
      if (mailTo) await send({ to: mailTo, subject: `Correl8: ${subject}`, text: text || `${subject}.` })
      // Only now: if the mail didn't leave, the next check tries again
      store.saveProgress('notify', adapter.id, { state: { outage: health === 'ok' ? null : health } })
    } finally {
      busy.delete(adapter.id)
    }
  }

  function hasFailedAgain(adapter) {
    const runs = store.runs(adapter.id, 50).filter((run) => run.status !== 'running')
    const success = runs.findIndex((run) => run.status === 'ok')
    // Those that somebody started by hand don't count: that person sees how they went
    return runs.slice(0, success < 0 ? undefined : success).filter((run) => run.trigger === 'schedule').length >= FAILURES
  }
}

/** Hands a mail over to the mail program of the machine. */
export function sendMail({ to, subject, text }, command = [SENDMAIL, '-t', '-i']) {
  const oneLine = (value) => value.replace(/[\r\n]+/g, ' ')
  const encoded = /^[\x20-\x7e]*$/.test(oneLine(subject))
    ? oneLine(subject)
    : `=?UTF-8?B?${Buffer.from(oneLine(subject)).toString('base64')}?=`
  const mail = [
    `To: ${oneLine(to)}`, `Subject: ${encoded}`, 'Auto-Submitted: auto-generated', 'MIME-Version: 1.0',
    'Content-Type: text/plain; charset=utf-8', 'Content-Transfer-Encoding: 8bit', '', text, '',
  ].join('\n')
  return new Promise((resolve, reject) => {
    const child = spawn(command[0], command.slice(1), { stdio: ['pipe', 'ignore', 'ignore'] })
    child.once('error', reject)
    child.once('close', (code) => (code === 0 ? resolve() : reject(new Error(`${command[0]} ended with ${code}`))))
    child.stdin.on('error', () => {}) // it ended before reading everything; the code tells why
    child.stdin.end(mail)
  })
}
