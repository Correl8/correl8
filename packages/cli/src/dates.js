/** Midnight, local time, at the start of a day written as YYYY-MM-DD. Undefined if there is no such day. */
export function parseDay(text) {
  const match = /^(\d{4})-(\d\d)-(\d\d)$/.exec(text)
  if (!match) return undefined
  const [year, month, day] = match.slice(1).map(Number)
  const date = new Date(year, month - 1, day)
  // JavaScript turns 31 February into 3 March
  return date.getMonth() === month - 1 && date.getDate() === day ? date : undefined
}

/** {from, to} as typed, both days included → {gte, lt}. */
export function parsePeriod({ from, to }, ErrorType = Error) {
  const day = (name, text) => {
    if (text === undefined) return undefined
    const date = parseDay(text)
    if (!date) throw new ErrorType(`Not a date (YYYY-MM-DD): --${name} ${text}`)
    return date
  }
  const gte = day('from', from)
  const lt = day('to', to)
  lt?.setDate(lt.getDate() + 1)
  if (gte && lt && gte >= lt) throw new ErrorType('--from is after --to')
  return { gte, lt }
}
