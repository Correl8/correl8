// A small logger that never prints a secret it has been told about.
import { inspect } from 'node:util'

const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 }
const SHORTEST_SECRET = 6 // hiding "1" or "on" would garble the log without protecting anything

export class Logger {
  #secrets = new Set()

  /**
   * @param {object} [options]
   * @param {keyof LEVELS} [options.level] the least important level to print
   * @param {(level: string, line: string) => void} [options.write]
   */
  constructor({ level = 'info', write = defaultWrite } = {}) {
    this.threshold = LEVELS[level] ?? LEVELS.info
    this.write = write
  }

  /** Hides these values from now on, also when they appear inside a longer text or URL-encoded. */
  hide(...values) {
    for (const value of values.flat()) {
      if (typeof value !== 'string' || value.length < SHORTEST_SECRET) continue
      this.#secrets.add(value)
      this.#secrets.add(encodeURIComponent(value))
      this.#secrets.add(JSON.stringify(value).slice(1, -1))
      this.#hideAddress(value)
    }
  }

  /** Errors show an address without its login and query, and a secret one can also be so in its path. */
  #hideAddress(value) {
    if (!/^https?:/i.test(value) || !URL.canParse(value)) return
    const { origin, pathname, password } = new URL(value)
    if (pathname.length >= SHORTEST_SECRET) this.#secrets.add(origin + pathname)
    this.#secrets.add(password)
    try {
      this.#secrets.add(decodeURIComponent(password))
    } catch { /* it isn't encoded */ }
    for (const text of this.#secrets) if (text.length < SHORTEST_SECRET) this.#secrets.delete(text)
  }

  redact(text) {
    let result = String(text)
    // longest first, so that a secret containing another one is hidden whole
    for (const secret of [...this.#secrets].sort((a, b) => b.length - a.length)) {
      result = result.replaceAll(secret, '[hidden]')
    }
    return result
  }

  debug(...parts) { this.#log('debug', parts) }
  info(...parts) { this.#log('info', parts) }
  warn(...parts) { this.#log('warn', parts) }
  error(...parts) { this.#log('error', parts) }

  #log(level, parts) {
    if (LEVELS[level] < this.threshold) return
    this.write(level, this.redact(parts.map(format).join(' ')))
  }
}

function format(part) {
  if (typeof part === 'string') return part
  if (part instanceof Error) return describeError(part)
  return inspect(part, { depth: 4, breakLength: Infinity })
}

/** The message with its causes: "Could not save: disk full". */
export function describeError(error) {
  const messages = []
  for (let e = error; e && messages.length < 5; e = e.cause) {
    const message = e.message ?? String(e)
    if (!messages.includes(message)) messages.push(message)
  }
  return messages.join(': ')
}

function defaultWrite(level, line) {
  const stream = LEVELS[level] >= LEVELS.warn ? process.stderr : process.stdout
  stream.write(`${line}\n`)
}
