// fetch with a timeout and patience: tries again when the source is busy or the network fails.
import { setTimeout as sleep } from 'node:timers/promises'
import { HttpError } from './errors.js'

const USER_AGENT = 'correl8/1 (+https://github.com/Correl8/correl8)'
const RETRY_STATUS = new Set([408, 425, 429, 500, 502, 503, 504])

/**
 * @param {object} [options]
 * @param {typeof fetch} [options.fetch]
 * @param {AbortSignal} [options.signal] ends everything, waiting included
 * @param {number} [options.attempts]
 * @param {number} [options.timeout] ms for one attempt
 * @param {number} [options.delay] ms before the first retry; doubles each time
 * @param {number} [options.longestWait] ms; if the source asks for more, give up and try on the next run
 * @param {{debug: Function}} [options.log]
 */
export function createHttp({
  fetch = globalThis.fetch, signal, attempts = 4, timeout = 60_000, delay = 1000, longestWait = 120_000, log,
} = {}) {
  /** Like fetch. Returns the last response, whatever its status. */
  async function request(address, init = {}) {
    const { url, authorization } = splitLogin(address)
    const headers = new Headers(init.headers)
    if (authorization && !headers.has('authorization')) headers.set('authorization', authorization)
    if (!headers.has('user-agent')) headers.set('user-agent', USER_AGENT)
    const outer = [signal, init.signal].filter(Boolean)

    for (let attempt = 1; ; attempt++) {
      const last = attempt >= attempts
      let wait = delay * 2 ** (attempt - 1)
      try {
        const response = await fetch(url, {
          ...init, headers, signal: AbortSignal.any([...outer, AbortSignal.timeout(timeout)]),
        })
        if (last || !RETRY_STATUS.has(response.status)) return response
        wait = retryAfter(response) ?? wait
        if (wait > longestWait) return response
        await response.body?.cancel()
        log?.debug(`${response.status} from ${new URL(url).host}, trying again in ${Math.round(wait / 1000)} s`)
      } catch (error) {
        for (const s of outer) s.throwIfAborted()
        if (last) throw new Error(`No answer from ${new URL(url).host}`, { cause: error })
        log?.debug(`No answer from ${new URL(url).host}, trying again`)
      }
      await sleep(wait, undefined, { signal: outer.length ? AbortSignal.any(outer) : undefined })
    }
  }

  /** The parsed answer. Throws an HttpError if the status isn't 2xx. */
  async function json(url, init) {
    const response = await request(url, init)
    const text = await response.text()
    if (!response.ok) throw new HttpError(response.status, splitLogin(url).url, text)
    if (!text) return undefined
    try {
      return JSON.parse(text)
    } catch {
      // The reason isn't told: it quotes the answer
      throw new Error(`${new URL(url).host} didn't answer with JSON`)
    }
  }

  return { fetch: request, json }
}

/** Takes user:password@ out of an address: fetch refuses it there, and would show it in the error. */
function splitLogin(address) {
  const url = new URL(address)
  if (!url.username && !url.password) return { url: url.href }
  const login = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`
  url.username = ''
  url.password = ''
  return { url: url.href, authorization: `Basic ${Buffer.from(login).toString('base64')}` }
}

function retryAfter(response) {
  const value = response.headers.get('retry-after')
  if (!value) return undefined
  const ms = /^\d+$/.test(value) ? Number(value) * 1000 : Date.parse(value) - Date.now()
  return Number.isFinite(ms) ? Math.max(ms, 0) : undefined
}
