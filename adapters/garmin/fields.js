// What is stored of Garmin's records, with Garmin's own names. What isn't named here is only in event.original.
//
// Garmin leaves the decimals out of round numbers, so all numbers have the same type.
const NUMBERS = { '*': 'double' }

export const DAILY = {
  calendarDate: 'keyword',
  movement: { steps: NUMBERS, pushes: NUMBERS, floorsAscended: NUMBERS, floorsDescended: NUMBERS },
  calories: NUMBERS,
  heartRate: NUMBERS,
  intensityMinutes: NUMBERS,
  stress: { qualifier: 'keyword', ...NUMBERS },
  bodyBattery: { featureVersion: 'keyword', ...NUMBERS },
  hydration: NUMBERS,
  respiration: { latestTimestampGmt: 'date', ...NUMBERS },
  pulseOx: { latestTimestampGmt: 'date', ...NUMBERS },
}

const SCORE = { value: 'double', qualifierKey: 'keyword' }

export const SLEEP = {
  calendarDate: 'keyword',
  sleepStartTimestampGMT: 'date', sleepEndTimestampGMT: 'date',
  sleepWindowConfirmed: 'boolean', sleepWindowConfirmationType: 'keyword', sleepFromDevice: 'boolean',
  sleepScoreFeedback: 'keyword', sleepScoreInsight: 'keyword', sleepScorePersonalizedInsight: 'keyword',
  sleepScores: {
    overall: SCORE, totalDuration: SCORE, stress: SCORE, awakeCount: SCORE, restlessness: SCORE,
    remPercentage: SCORE, lightPercentage: SCORE, deepPercentage: SCORE,
  },
  ...NUMBERS,
}

const VO2_MAX = { calendarDate: 'keyword', sport: 'keyword', subSport: 'keyword', ...NUMBERS }
export const VO2_MAXES = { generic: VO2_MAX, cycling: VO2_MAX }

export const ACTIVITY = {
  activityId: 'keyword', activityName: 'keyword', activityType: { typeKey: 'keyword' }, eventType: { typeKey: 'keyword' },
  manufacturer: 'keyword', locationName: 'keyword',
  pr: 'boolean', favorite: 'boolean', manualActivity: 'boolean', parent: 'boolean',
  splitSummaries: { splitType: 'keyword', ...NUMBERS },
  ...NUMBERS,
}

// Numbers that measure nothing, or are stored in another way
const NOT_MEASURED = /(gmt|local|latitude|longitude|timestamp|typeid)$|^(id|owner.*|userprofile.*)$/i

/** The part of a record that the fields name. '*' stands for all other numbers. */
export function select(record, fields) {
  if (Array.isArray(record)) return record.map((item) => select(item, fields))
  const selected = {}
  for (const [name, value] of Object.entries(record)) {
    if (value === null || value === undefined) continue
    const type = Object.hasOwn(fields, name) ? fields[name] : undefined
    if (type === undefined) {
      if (fields['*'] && typeof value === 'number' && !NOT_MEASURED.test(name)) selected[name] = value
    } else if (typeof type === 'object') {
      if (typeof value === 'object') selected[name] = select(value, type)
    } else if (type === 'date') {
      selected[name] = timeOf(value).toISOString()
    } else {
      selected[name] = type === 'keyword' ? String(value) : value
    }
  }
  return selected
}

/** Garmin's times are milliseconds, or text in UTC that doesn't say so. */
export function timeOf(value) {
  return new Date(typeof value === 'string' && !/(Z|[+-]\d\d:?\d\d)$/.test(value) ? `${value.replace(' ', 'T')}Z` : value)
}
