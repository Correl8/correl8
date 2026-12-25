// Form values: what a control shows for a setting, and what has to be sent.

/** What the control shows before the user touches it. Secrets are never known here. */
export function shownValue(setting) {
  if (setting.secret) return undefined
  const { type, value } = setting
  if (type === 'boolean') return Boolean(value ?? setting.default ?? false)
  if (value === undefined || value === null) return ''
  return type === 'select' ? value : String(value)
}

/** An option may be a plain value. */
export function optionsOf(setting) {
  return (setting.options ?? []).map((option) => (typeof option === 'object' && option !== null
    ? { value: option.value, label: option.label ?? String(option.value) }
    : { value: option, label: String(option) }))
}

/** The default in words, if leaving the field empty means something. */
export function defaultText(setting) {
  const value = setting.default
  if (value === undefined || value === null || value === '' || setting.type === 'boolean') return ''
  if (setting.type === 'select') return optionsOf(setting).find((option) => option.value === value)?.label ?? String(value)
  return String(value)
}

/**
 * @param {object[]} settings as the server describes them
 * @param {Record<string, *>} entered what the controls hold. For secrets: undefined = untouched,
 *   null = remove
 * @returns {{values: object, errors: object}} only what changes, and what is wrong, by name
 */
export function readChanges(settings, entered) {
  const values = {}
  const errors = {}
  for (const setting of settings) {
    const { name } = setting
    try {
      const value = parse(setting, entered[name])
      if (value !== undefined) values[name] = value
    } catch (error) {
      errors[name] = error.message
    }
  }
  return { values, errors }
}

// undefined: nothing to send. null: remove it.
function parse(setting, raw) {
  const { type, required } = setting
  const hasDefault = setting.default !== undefined && setting.default !== null
  if (setting.secret) {
    if (raw === null) return null
    const text = type === 'text' ? raw : raw?.trim()
    if (text) return text
    if (required && !setting.set) throw new Error('This is needed')
    return undefined
  }
  const before = shownValue(setting)
  if (type === 'boolean') return raw === before ? undefined : raw
  if (type === 'select') {
    if (raw === '' && required && !hasDefault) throw new Error('Choose one')
    if (raw === before) return undefined
    return raw === '' ? null : raw
  }
  const text = type === 'text' ? raw : raw.trim()
  if (!text.trim()) {
    if (required && !hasDefault) throw new Error('This is needed')
    return before === '' ? undefined : null
  }
  if (text === before) return undefined
  if (type === 'number') {
    const number = Number(text)
    // A comma could be a decimal mark or a separator of thousands, so ask instead of guessing.
    if (!Number.isFinite(number)) throw new Error('Must be a number, such as 12 or 1.5')
    return number
  }
  if (type === 'url' && !isWebAddress(text)) throw new Error('Must be a web address, such as https://example.com')
  return text
}

function isWebAddress(text) {
  return URL.canParse(text) && /^https?:$/.test(new URL(text).protocol)
}

/** Has the user changed anything, right or wrong? */
export function isChanged(setting, raw) {
  if (setting.secret) return raw === null || Boolean(raw)
  return raw !== shownValue(setting)
}

/** What is wrong with a period to import, by field. Both dates are YYYY-MM-DD and included. */
export function checkPeriod({ from, to }, today) {
  if (!from) return { from: 'Choose the first day' }
  if (from > today) return { from: 'This day is in the future' }
  if (to && to < from) return { to: 'The last day is before the first' }
  return {}
}

/** YYYY-MM-DD of the day it is in a time zone. Without one, in that of the browser. */
export function isoDay(date, timeZone) {
  const format = new Intl.DateTimeFormat('en-US', { timeZone: timeZone || undefined, year: 'numeric', month: '2-digit', day: '2-digit' })
  const { year, month, day } = Object.fromEntries(format.formatToParts(date).map(({ type, value }) => [type, value]))
  return `${year}-${month}-${day}`
}
