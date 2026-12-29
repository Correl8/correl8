// Turns an adapter's short field list into an Elasticsearch mapping.
import { SettingsError } from './errors.js'

// Longer strings are stored and returned, but can't be searched. Without a limit, Elasticsearch
// rejects the whole document when a keyword is over 32,766 bytes. One character is at most 4 bytes.
const KEYWORD_LIMIT = 8191

const TYPES = new Set([
  'keyword', 'text', 'date', 'boolean', 'geo_point', 'ip',
  'long', 'integer', 'short', 'byte', 'double', 'float', 'half_float',
])

/** Fields that every document has. */
export const COMMON_FIELDS = {
  '@timestamp': 'date',
  ecs: { version: 'keyword' },
  event: {
    created: 'date',
    dataset: 'keyword',
    duration: 'long',
    end: 'date',
    ingested: 'date',
    kind: 'keyword',
    module: 'keyword',
    sequence: 'long',
    start: 'date',
    timezone: 'keyword',
  },
  date_details: {
    year: 'long',
    month: { number: 'long', name: 'keyword' },
    week_number: 'long',
    day_of_year: 'long',
    day_of_month: 'long',
    day_of_week: { number: 'long', name: 'keyword' },
  },
  time_slice: { id: 'long', name: 'keyword', start_hour: 'long' },
}

function field(type, path) {
  if (!TYPES.has(type)) throw new SettingsError(`Unknown field type ${JSON.stringify(type)} for ${path}`)
  if (type === 'keyword') return { type, ignore_above: KEYWORD_LIMIT }
  if (type === 'date') return { type, format: 'strict_date_optional_time||epoch_millis' }
  return { type }
}

function convert(fields, path) {
  const properties = {}
  for (const [name, value] of Object.entries(fields)) {
    if (name === ANY) continue // see dynamicTemplates
    const here = path ? `${path}.${name}` : name
    properties[name] = value && typeof value === 'object'
      ? { properties: convert(value, here) }
      : field(value, here)
  }
  return properties
}

// { '*': 'double' } in an adapter's fields: any field there, named by the source (such as the headings of
// a sheet), gets this type. Without it Elasticsearch would guess from the first value, and a 3 would make
// later values of 3.5 into 3.
const ANY = '*'

/** Elasticsearch's dynamic_templates for the fields named '*'. */
export function dynamicTemplates(fields = {}, path = '') {
  const templates = []
  for (const [name, value] of Object.entries(fields)) {
    if (name === ANY) {
      if (!path || (value && typeof value === 'object')) throw new SettingsError(`"*" needs a type, inside an object: ${path || 'top level'}`)
      templates.push({ [`${path}.*`]: { path_match: `${path}.*`, mapping: field(value, `${path}.*`) } })
    } else if (value && typeof value === 'object') {
      templates.push(...dynamicTemplates(value, path ? `${path}.${name}` : name))
    }
  }
  return templates
}

/** The properties for a new index: the common fields and the adapter's own. */
export function createMapping(fields = {}) {
  const properties = convert({ ...COMMON_FIELDS, ...fields }, '')
  // Kept for repairs and re-imports, never searched: ECS says not to index it.
  properties.event.properties.original = { type: 'keyword', index: false, doc_values: false, ignore_above: KEYWORD_LIMIT }
  return properties
}

// Elasticsearch describes an object without any fields yet as { type: 'object' }
const isObject = ({ type, properties }) => Boolean(properties) || type === 'object'

/**
 * What to add to an index that exists. The type of an existing field can't be changed, so those
 * are left alone, except for the length limit, which can be.
 * @throws {SettingsError} if a field is a value in one and has fields of its own in the other: no document would fit
 */
export function missingFields(wanted, existing = {}, path = '') {
  const result = {}
  for (const [name, spec] of Object.entries(wanted)) {
    const old = existing[name]
    const here = path + name
    if (old && isObject(spec) !== isObject(old)) {
      const kind = (one) => (isObject(one) ? 'an object' : `of type ${one.type}`)
      throw new SettingsError(`The field ${here} is ${kind(old)} in the index, but has to be ${kind(spec)}. Reindex into a new index first.`)
    }
    if (!old) {
      result[name] = spec
    } else if (spec.properties) {
      const inner = missingFields(spec.properties, old.properties, `${here}.`)
      if (Object.keys(inner).length) result[name] = { properties: inner }
    } else if (old.type === 'keyword' && spec.type === 'keyword' && !old.ignore_above) {
      result[name] = { ...old, ignore_above: KEYWORD_LIMIT }
    }
  }
  return result
}
