// Requests to the server. Every failure becomes an ApiError with a sentence for the user.
const TIMEOUT = 30_000

export class ApiError extends Error {
  /** @param {string} message @param {{status?: number, fields?: Record<string, string>, cause?: *}} [details] */
  constructor(message, { status = 0, fields = {}, cause } = {}) {
    super(message, { cause })
    this.name = 'ApiError'
    this.status = status
    this.fields = fields
  }
}

let signIn = async () => {}
/** What to do when the session is gone. The request that found out is sent again afterwards. */
export function onSignedOut(handler) { signIn = handler }

/**
 * @param {string} method
 * @param {string} path below /api
 * @param {{body?: object, signal?: AbortSignal, session?: boolean}} [options] session: false for
 *   requests that are part of signing in
 */
export async function request(method, path, { body, signal, session = true } = {}) {
  for (;;) {
    const { status, answer } = await send(method, path, body, signal)
    if (status >= 200 && status < 300) return answer
    if (status !== 401 || !session) {
      throw new ApiError(answer?.error || `Correl8 could not do this (status ${status}).`, { status, fields: answer?.fields })
    }
    await signIn()
    signal?.throwIfAborted()
  }
}

async function send(method, path, body, signal) {
  const timeout = AbortSignal.timeout(TIMEOUT)
  const headers = { accept: 'application/json' }
  if (method !== 'GET') headers['x-correl8'] = '1'
  if (body !== undefined) headers['content-type'] = 'application/json'
  let response
  let text
  try {
    response = await fetch(`/api${path}`, {
      method, headers, body: body === undefined ? undefined : JSON.stringify(body),
      cache: 'no-store', signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    })
    text = await response.text()
  } catch (error) {
    signal?.throwIfAborted()
    throw new ApiError(timeout.aborted ? 'Correl8 took too long to answer. Try again in a moment.'
      : "Can't reach Correl8. Check that the server is running and that you are online.", { cause: error })
  }
  try {
    return { status: response.status, answer: text ? JSON.parse(text) : undefined }
  } catch {
    if (response.ok) throw new ApiError('Something other than Correl8 answered. Is there a proxy in between?', { status: response.status })
    return { status: response.status } // an error page of a proxy, for example
  }
}

export const get = (path, options) => request('GET', path, options)
export const post = (path, body = {}, options) => request('POST', path, { ...options, body })
export const put = (path, body, options) => request('PUT', path, { ...options, body })
export const remove = (path, options) => request('DELETE', path, options)
