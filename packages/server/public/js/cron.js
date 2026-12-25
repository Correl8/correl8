// Between a choice such as "every day at 06:00" and the cron line that the server keeps.
// Whatever the choices can't say stays a cron line, word for word.

export const DAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday']

/** For the select, in this order. */
export const CHOICES = Object.freeze([
  ['minutes-10', 'Every 10 minutes'],
  ['minutes-15', 'Every 15 minutes'],
  ['minutes-30', 'Every 30 minutes'],
  ['hour', 'Every hour'],
  ['day', 'Every day'],
  ['week', 'Every week'],
  ['cron', 'Other (cron line)'],
])
const MINUTES = ['10', '15', '30']
const DEFAULTS = Object.freeze({ every: 'hour', minute: '0', time: '06:00', day: '1', cron: '' })

const isNumber = (text, max) => /^\d{1,2}$/.test(text) && Number(text) <= max
const pad = (number) => String(number).padStart(2, '0')

/**
 * The parts keep their last values when another interval is chosen, so all are always there.
 * @param {string|null|undefined} line
 * @returns {{every: string, minute: string, time: string, day: string, cron: string}} as in the form
 */
export function parseCron(line) {
  const cron = (line ?? '').trim()
  if (!cron) return { ...DEFAULTS }
  const [minute, hour, date, month, day, ...more] = cron.split(/\s+/)
  const other = { ...DEFAULTS, every: 'cron', cron }
  if (more.length || date !== '*' || month !== '*' || day === undefined) return other

  const step = /^\*\/(\d+)$/.exec(minute)?.[1]
  if (MINUTES.includes(step) && hour === '*' && day === '*') return { ...DEFAULTS, every: `minutes-${step}` }
  if (!isNumber(minute, 59)) return other
  if (hour === '*' && day === '*') return { ...DEFAULTS, every: 'hour', minute: String(Number(minute)) }
  if (!isNumber(hour, 23)) return other
  const time = `${pad(Number(hour))}:${pad(Number(minute))}`
  if (day === '*') return { ...DEFAULTS, every: 'day', time }
  // cron knows Sunday as 0 and as 7
  if (isNumber(day, 7)) return { ...DEFAULTS, every: 'week', time, day: String(Number(day) % 7) }
  return other
}

/** The cron line for a choice, or undefined if something is missing in it. */
export function toCron({ every, minute, time, day, cron }) {
  if (every === 'cron') return cron.trim().replace(/\s+/g, ' ') || undefined
  if (every.startsWith('minutes-')) return `*/${every.slice(8)} * * * *`
  if (every === 'hour') return isNumber(String(minute).trim(), 59) ? `${Number(minute)} * * * *` : undefined
  const [, hours, minutes] = /^(\d\d):(\d\d)/.exec(time ?? '') ?? []
  if (hours === undefined) return undefined
  const clock = `${Number(minutes)} ${Number(hours)} * *`
  return every === 'day' ? `${clock} *` : `${clock} ${day}`
}

/** What is wrong with a choice, by field. The server has the last word on cron lines. */
export function checkChoice(choice) {
  if (toCron(choice) !== undefined) return {}
  if (choice.every === 'hour') return { minute: 'Must be from 0 to 59' }
  if (choice.every === 'cron') return { cron: 'Write a cron line, such as 40 6 * * 1-5' }
  return { time: 'Choose a time' }
}

/** Do two lines mean the same? "0 6 * * 7" and "0 6 * * 0" do. */
export function sameCron(a, b) {
  if (!a || !b) return !a && !b
  return toCron(parseCron(a)) === toCron(parseCron(b))
}

/** In words, to go in the middle of a sentence. */
export function describeCron(line) {
  if (!line) return 'no schedule'
  const choice = parseCron(line)
  if (choice.every.startsWith('minutes-')) return `every ${choice.every.slice(8)} minutes`
  if (choice.every === 'hour') return choice.minute === '0' ? 'every hour, on the hour' : `every hour, ${choice.minute} min past`
  if (choice.every === 'day') return `every day at ${choice.time}`
  if (choice.every === 'week') return `every ${DAYS[Number(choice.day)]} at ${choice.time}`
  return `cron line ${choice.cron}`
}
