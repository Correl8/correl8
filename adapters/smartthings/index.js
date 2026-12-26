// SmartThings: what the devices of a home report, as passed on by Ctrl- (ctrldash), which subscribes to
// the events of a location. https://developer.smartthings.com/docs/connected-services/subscriptions
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'

// Field names and types as in the documents of 2019–2023 (smartthings-ecs), so that one data view shows both.
// "on", "active" and the like are stored as true, so that they can be counted and averaged.
const BOOLEANS = {
  switch: ['switch', 'on'],
  motion: ['motion', 'active'],
  presence: ['presence', 'present'],
  contact: ['open', 'open'],
  acceleration: ['acceleration', 'active'],
  smoke: ['detected', 'detected'],
  lock: ['locked', 'locked'],
  water: ['wet', 'wet'],
}
const LONGS = ['battery', 'level', 'hue', 'saturation', 'colorTemperature', 'carbonDioxide', 'lqi', 'airQuality']
const FLOATS = [
  'temperature', 'humidity', 'power', 'energy', 'illuminance', 'heatingSetpoint', 'coolingSetpoint',
  'thermostatSetpoint', 'voltage', 'current', 'ultravioletIndex', 'infraredLevel', 'rssi', 'carbonMonoxideLevel',
]
const KEYWORDS = ['button', 'thermostatMode', 'thermostatOperatingState', 'thermostatFanMode', 'door', 'alarm', 'source']

const FIELDS = {
  device_name: 'keyword', device_id: 'keyword', component: 'keyword', capability: 'keyword', attribute: 'keyword',
  value: 'keyword', unit: 'keyword', room: 'keyword', location: 'keyword', mode: 'keyword', health: 'keyword',
  ...Object.fromEntries(Object.values(BOOLEANS).map(([name]) => [name, 'boolean'])),
  ...Object.fromEntries(LONGS.map((name) => [name, 'long'])),
  ...Object.fromEntries(FLOATS.map((name) => [name, 'float'])),
  ...Object.fromEntries(KEYWORDS.map((name) => [name, 'keyword'])),
}

/** The attribute's own field, such as { switch: true } or { temperature: 21.5 }; nothing if the value doesn't fit. */
function ownField(attribute, value) {
  if (BOOLEANS[attribute]) {
    const [name, yes] = BOOLEANS[attribute]
    return typeof value === 'string' ? { [name]: value === yes } : {}
  }
  if (LONGS.includes(attribute) || FLOATS.includes(attribute)) {
    const number = typeof value === 'number' ? value : Number.parseFloat(value)
    return Number.isFinite(number) ? { [attribute]: number } : {}
  }
  if (KEYWORDS.includes(attribute) && typeof value === 'string') return { [attribute]: value }
  return {}
}

const text = (value) => (value === undefined || value === null ? undefined : typeof value === 'string' ? value : JSON.stringify(value))

/**
 * One event as Ctrl- sends it: { id, time, kind: device | health | mode, location, room, device, deviceId, component,
 * capability, attribute, value, unit }. The id is SmartThings' own when there is one, so a repeat changes nothing.
 */
export function toEvent(e) {
  const kind = e.kind ?? 'device'
  const attribute = kind === 'device' ? e.attribute : kind
  const id = e.id ?? [e.time, kind === 'mode' ? e.locationId : e.deviceId, e.component, attribute].filter(Boolean).join('-')
  const event = {
    device_name: e.device, device_id: e.deviceId, component: e.component, capability: e.capability, attribute,
    value: text(e.value), unit: e.unit, room: e.room, location: e.location,
    ...(kind === 'device' && ownField(e.attribute, e.value)),
    ...(kind === 'mode' && { mode: text(e.value) }),
    ...(kind === 'health' && { health: text(e.value) }),
  }
  for (const key of Object.keys(event)) if (event[key] === undefined || event[key] === null) delete event[key]
  return {
    id,
    start: dayjs(e.time),
    kind: kind === 'device' ? 'event' : 'state',
    module: 'smartthings-ecs',
    dataset: 'correl8.smartthings-ecs',
    original: e,
    data: { 'smartthings-ecs': { event } },
  }
}

/** One broken event must not make Ctrl- send the others again and again: it is left out instead. */
export function isUsable(e) {
  if (!e || typeof e !== 'object' || !dayjs(e.time ?? null).isValid()) return false
  const kind = e.kind ?? 'device'
  if (kind === 'mode') return Boolean(e.locationId && e.value)
  if (kind === 'health') return Boolean(e.deviceId && e.value)
  return kind === 'device' && Boolean(e.deviceId && e.attribute)
}

export default defineAdapter({
  id: 'smartthings',
  title: 'SmartThings',
  description: 'Events of the devices at home, passed on by Ctrl-',
  kind: 'receiver',
  indices: { smartthings: { 'smartthings-ecs': { event: FIELDS } } },
  staleAfter: '1d',

  // Ctrl- keeps what isn't answered with "ok" and sends it again, so "ok" only once all is stored.
  async receive(ctx, { body }) {
    if (!Array.isArray(body?.events)) return { status: 400, body: { error: 'No events' } }
    const usable = body.events.filter(isUsable)
    if (usable.length < body.events.length) ctx.log.warn(`Skipped ${body.events.length - usable.length} events without a time, device or attribute`)
    await ctx.index('smartthings', usable.map(toEvent))
    return { status: 200, body: { result: 'ok' } }
  },
})
