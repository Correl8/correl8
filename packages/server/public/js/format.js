// Times and numbers as text. No DOM here, so that node can test it.
const MINUTE = 60e3
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR
const MONTH = 30.44 * DAY
const YEAR = 365.25 * DAY

/**
 * "3 hours ago" or "in 25 min". Rounds down, so that "4 days" never means three and a half.
 * @param {string|number|Date} date
 */
export function relativeTime(date, now = Date.now()) {
  const difference = new Date(date).getTime() - now
  if (Number.isNaN(difference)) return ''
  const past = difference <= 0
  const size = Math.abs(difference)
  if (size < 45e3) return past ? 'just now' : 'in a moment'
  const amount = howLong(size)
  return past ? `${amount} ago` : `in ${amount}`
}

function howLong(size) {
  const some = (unit, name, plural = `${name}s`) => {
    const count = Math.max(1, Math.floor(size / unit))
    return `${count} ${count === 1 ? name : plural}`
  }
  if (size < HOUR) return some(MINUTE, 'min', 'min')
  if (size < DAY) return some(HOUR, 'hour')
  if (size < 60 * DAY) return some(DAY, 'day')
  // "26 months" says more than "2 years" until it gets hard to count
  if (size < 24 * MONTH) return some(MONTH, 'month')
  return some(YEAR, 'year')
}

/** How long something took: "0.4 s", "42 s", "3 min 12 s", "1 h 4 min". */
export function duration(ms) {
  if (!Number.isFinite(ms) || ms < 0) return ''
  if (ms < 9950) return `${(ms / 1000).toFixed(1)} s`
  const seconds = Math.round(ms / 1000)
  if (seconds < 60) return `${seconds} s`
  const minutes = Math.floor(seconds / 60)
  if (minutes < 60) return seconds % 60 ? `${minutes} min ${seconds % 60} s` : `${minutes} min`
  return minutes % 60 ? `${Math.floor(minutes / 60)} h ${minutes % 60} min` : `${minutes / 60} h`
}

/** Date and time as the browser's user writes them. */
export function exactTime(date, locale) {
  const value = new Date(date)
  if (Number.isNaN(value.getTime())) return ''
  return new Intl.DateTimeFormat(locale, { dateStyle: 'medium', timeStyle: 'short' }).format(value)
}

export function clockTime(date, locale) {
  return new Intl.DateTimeFormat(locale, { timeStyle: 'short' }).format(new Date(date))
}

/** The time zone of the server if it is another than the browser's, or "". Then its times need a word. */
export function foreignZone(server, own = new Intl.DateTimeFormat().resolvedOptions().timeZone) {
  if (!server) return ''
  try {
    // "UTC" and "Etc/UTC" are the same: let the browser choose the name for both
    const name = (timeZone) => new Intl.DateTimeFormat(undefined, { timeZone }).resolvedOptions().timeZone
    return name(server) === name(own) ? '' : server
  } catch {
    return server === own ? '' : server // the browser doesn't know this zone
  }
}

export function number(value, locale) {
  return new Intl.NumberFormat(locale).format(value ?? 0)
}

/** "1 document", "1,204 documents" */
export function count(value, one, many = `${one}s`, locale) {
  return `${number(value, locale)} ${value === 1 ? one : many}`
}

/** "A", "A and B", "A, B and C" */
export function list(items) {
  if (items.length < 2) return items.join('')
  return `${items.slice(0, -1).join(', ')} and ${items.at(-1)}`
}

/** Splits a text into plain parts and web addresses, so that help texts can have links. */
export function linkParts(text) {
  const parts = []
  let position = 0
  // a full stop or bracket at the end belongs to the sentence
  for (const match of text.matchAll(/https?:\/\/[^\s<>"]*[^\s<>".,;:!?)\]']/g)) {
    if (match.index > position) parts.push({ text: text.slice(position, match.index) })
    parts.push({ text: match[0], url: match[0] })
    position = match.index + match[0].length
  }
  if (position < text.length) parts.push({ text: text.slice(position) })
  return parts
}
