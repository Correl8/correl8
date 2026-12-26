// What an adapter may declare. See docs/adapter-contract.md.
import { SettingsError } from './errors.js'
import { createMapping, dynamicTemplates } from './mapping.js'

const ID = /^[a-z][a-z0-9-]*$/
const KINDS = new Set(['import', 'receiver'])
const SETTING_TYPES = new Set(['string', 'text', 'url', 'number', 'boolean', 'select', 'path'])
const KEYS = new Set([
  'id', 'title', 'kind', 'description', 'settings', 'connection', 'indices', 'window', 'resume',
  'schedule', 'staleAfter', 'timeout', 'streams', 'import', 'receive',
])
// Every receiver is open to the internet, so none works without a token.
const RECEIVER_TOKEN = Object.freeze({
  label: 'Token', secret: true, required: true, shortest: 20,
  help: 'At least 20 characters. The sender has to give it in a header, as "Authorization: Bearer <token>".',
})
const UNITS = { s: 1e3, m: 60e3, h: 3600e3, d: 86400e3 }

/** "90s", "10m", "2h" or "31d" in milliseconds. */
export function duration(text, name = 'duration') {
  const match = /^(\d+)([smhd])$/.exec(text ?? '')
  if (!match) throw new TypeError(`${name} must look like "90s", "10m", "2h" or "31d", not ${JSON.stringify(text)}`)
  return Number(match[1]) * UNITS[match[2]]
}

/** Checks the definition and fills in the defaults. Throws a TypeError that says what is wrong. */
export function defineAdapter(definition) {
  const { id } = definition
  const fail = (message) => { throw new TypeError(`Adapter ${id ?? '(no id)'}: ${message}`) }

  if (!ID.test(id ?? '')) fail('id must be lower-case letters, digits and hyphens')
  for (const key of Object.keys(definition)) if (!KEYS.has(key)) fail(`unknown property "${key}"`)
  if (!definition.title) fail('title is missing')

  const kind = definition.kind ?? 'import'
  if (!KINDS.has(kind)) fail(`kind must be one of ${[...KINDS].join(', ')}`)
  const method = kind === 'receiver' ? 'receive' : 'import'
  if (typeof definition[method] !== 'function') fail(`${method}(ctx) is missing`)

  const indices = definition.indices ?? {}
  if (!Object.keys(indices).length) fail('indices is missing')
  for (const [name, fields] of Object.entries(indices)) {
    try {
      createMapping(fields)
      dynamicTemplates(fields)
    } catch (error) {
      fail(`index ${name}: ${error.message}`)
    }
  }

  const settings = kind === 'receiver' ? { token: RECEIVER_TOKEN, ...definition.settings } : definition.settings ?? {}
  for (const [name, setting] of Object.entries(settings)) checkSetting(name, setting, fail)

  const { connection } = definition
  if (connection && !(connection.provider && Array.isArray(connection.scopes))) {
    fail('connection needs a provider and a list of scopes')
  }

  return Object.freeze({
    description: '',
    timeout: '5m',
    staleAfter: '7d',
    ...definition,
    kind,
    settings,
    indices,
    window: checkWindow(definition.window, fail),
    schedule: definition.schedule ?? null,
    limits: Object.freeze({
      timeout: duration(definition.timeout ?? '5m', 'timeout'),
      staleAfter: definition.staleAfter === null ? null : duration(definition.staleAfter ?? '7d', 'staleAfter'),
    }),
  })
}

function checkSetting(name, setting, fail) {
  const type = setting.type ?? 'string'
  if (!SETTING_TYPES.has(type)) fail(`setting ${name}: unknown type "${type}"`)
  if (!setting.label) fail(`setting ${name}: label is missing`)
  if (type === 'select' && !setting.options?.length) fail(`setting ${name}: options are missing`)
  if (setting.secret && setting.default !== undefined) fail(`setting ${name}: a secret can't have a default`)
}

// No window means one call per run without dates, for sources that keep their own place (sync
// tokens, files in a folder).
function checkWindow(window, fail) {
  if (!window) return null
  try {
    const start = window.start ?? window.size
    return Object.freeze({
      size: duration(window.size, 'window.size'),
      overlap: duration(window.overlap ?? '0s', 'window.overlap'),
      // where to begin when nothing is stored yet: "30d" ago, or a date
      start: /^\d{4}-/.test(start) ? { date: new Date(start) } : { ago: duration(start, 'window.start') },
      perRun: window.perRun ?? 20,
    })
  } catch (error) {
    return fail(error.message)
  }
}

/** The stored values with defaults, as import() gets them. Throws if a required one is missing. */
export function resolveSettings(schema, stored) {
  const values = {}
  const missing = []
  for (const [name, setting] of Object.entries(schema)) {
    const value = stored[name] ?? setting.default
    if (value === undefined || value === '') {
      if (setting.required) missing.push(setting.label)
    } else {
      values[name] = value
    }
  }
  if (missing.length) throw new SettingsError(`Missing settings: ${missing.join(', ')}`)
  return values
}

/**
 * Checks and converts input from a form or the command line. An empty value removes the setting.
 * @returns {{values: object, errors: object}} errors by setting name
 */
export function parseSettings(schema, input) {
  const values = {}
  const errors = {}
  for (const [name, raw] of Object.entries(input)) {
    const setting = Object.hasOwn(schema, name) ? schema[name] : undefined
    if (!setting) {
      errors[name] = 'Unknown setting'
      continue
    }
    if (raw === '' || raw === null || raw === undefined) {
      values[name] = null
      continue
    }
    try {
      values[name] = parseValue(setting, raw)
    } catch (error) {
      errors[name] = error.message
    }
  }
  return { values, errors }
}

function parseValue(setting, raw) {
  switch (setting.type) {
    case 'number': {
      const number = Number(raw)
      if (typeof raw === 'boolean' || !Number.isFinite(number)) throw new Error('Must be a number')
      return number
    }
    case 'boolean':
      if ([true, 'true', 'yes', 'on', '1'].includes(raw)) return true
      if ([false, 'false', 'no', 'off', '0'].includes(raw)) return false
      throw new Error('Must be yes or no')
    case 'select': {
      const allowed = setting.options.map((option) => option.value ?? option)
      if (!allowed.includes(raw)) throw new Error(`Must be one of ${allowed.join(', ')}`)
      return raw
    }
    case 'url':
      if (!URL.canParse(raw) || !/^https?:$/.test(new URL(raw).protocol)) throw new Error('Must be a web address')
      return String(raw)
    default:
      if (typeof raw !== 'string') throw new Error('Must be text')
      if (raw.trim().length < (setting.shortest ?? 0)) throw new Error(`Use at least ${setting.shortest} characters`)
      return setting.type === 'text' ? raw : raw.trim()
  }
}
