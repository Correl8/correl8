// Errors that callers need to tell apart. Everything else is passed on as it is, with its cause.

/** Elasticsearch refused some documents. The others in the same call are stored. */
export class BulkError extends Error {
  constructor(index, rejected, indexed) {
    const reasons = [...new Set(rejected.map((r) => r.reason))]
    const shown = reasons.slice(0, 3).join('; ')
    const more = reasons.length > 3 ? `; and ${reasons.length - 3} other reasons` : ''
    super(`${index}: ${rejected.length} of ${rejected.length + indexed} documents were rejected: ${shown}${more}`)
    this.name = 'BulkError'
    this.index = index
    this.rejected = rejected
    this.indexed = indexed
  }
}

/** The source answered with an error status. The message never contains the query string, or ids in the path. */
export class HttpError extends Error {
  constructor(status, url, body = '') {
    const { origin, pathname } = new URL(url)
    const reason = reasonOf(body)
    // The id of a calendar is somebody's email address, and the id of a sheet is half of what it takes to open it
    const place = pathname.split('/').map((part) => (/^[\w.-]{0,24}$/.test(part) ? part : '…')).join('/')
    super(`${status} from ${origin}${place}${reason ? `: ${reason}` : ''}`)
    this.name = 'HttpError'
    this.status = status
    this.body = body
  }
}

/** What the source itself says is wrong, if it says so in one of the usual ways. Nothing else of the answer. */
function reasonOf(body) {
  let answer
  try {
    answer = JSON.parse(body)
  } catch {
    return undefined
  }
  const { error, errors, error_description, message, detail } = answer ?? {}
  const text = [error?.message, error_description, message, detail, errors?.[0]?.message, error].find((x) => x && typeof x === 'string')
  return text?.replace(/\s+/g, ' ').replace(/\?\S*=\S*/g, '?…').slice(0, 200) // no query strings
}

/**
 * The source wants fewer requests, and trying again for a while didn't help. Ends the run: asking for other
 * things would only make it worse.
 */
export class BusyError extends Error {
  /**
   * @param {string} message
   * @param {{retryAfter?: number, cause?: Error}} [options] retryAfter: ms, if the source tells how long to wait
   */
  constructor(message, { retryAfter, ...options } = {}) {
    super(message, options)
    this.name = 'BusyError'
    this.retryAfter = retryAfter
  }
}

/** Settings are missing or wrong. Trying again doesn't help before somebody changes them. */
export class SettingsError extends Error {
  constructor(message, options) {
    super(message, options)
    this.name = 'SettingsError'
  }
}

/** The sign-in to the source is missing, or was revoked. The user has to connect again. */
export class ConnectError extends SettingsError {
  constructor(message, options) {
    super(message, options)
    this.name = 'ConnectError'
  }
}

/** Another process is running the same adapter. */
export class LockedError extends Error {
  constructor(id) {
    super(`${id} is already running`)
    this.name = 'LockedError'
  }
}
