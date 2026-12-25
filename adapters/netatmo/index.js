// Netatmo: weather stations and their modules. https://dev.netatmo.com/apidocumentation/weather
//
// getmeasure has the history of what is measured, as means of half hours. How the devices are doing
// (battery, radio signal, trends, lowest and highest of the day) is only known for this moment, so
// the reading that comes with the list of stations is stored too, with the time it was measured.
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'

const API = 'https://api.netatmo.com/api'
const SCALE = '30min' // the finest there is
const STEP = 30 * 60 // seconds
const seconds = (date) => Math.floor(date.getTime() / 1000)

/** What a device says it measures: names in getmeasure, and the names that readings have. */
const MEASURES = {
  Temperature: { temperature: 'Temperature' },
  CO2: { co2: 'CO2' },
  Humidity: { humidity: 'Humidity' },
  Noise: { noise: 'Noise' },
  Pressure: { pressure: 'Pressure' },
  Rain: { rain: 'Rain', sum_rain: 'sum_rain' },
  Wind: { windstrength: 'WindStrength', windangle: 'WindAngle', guststrength: 'GustStrength', gustangle: 'GustAngle' },
}
const NAMES = Object.assign({}, ...Object.values(MEASURES))
/** What is as true for the past as it is now. */
const LASTING = ['_id', 'type', 'module_name', 'station_name', 'home_id', 'home_name', 'data_type', 'place']
/** Netatmo gives seconds, the index has milliseconds. */
const TIMES = ['date_setup', 'last_setup', 'last_status_store', 'last_seen', 'last_message']
const DASHBOARD_TIMES = ['time_utc', 'date_max_temp', 'date_min_temp']

const inMilliseconds = (object, names) => ({
  ...object, ...Object.fromEntries(names.filter((name) => object[name]).map((name) => [name, object[name] * 1000])),
})

function toEvent(start, netatmo, { id = `${start.format()}-${netatmo._id}`, ...more }) {
  return {
    id,
    start,
    kind: 'metric',
    dataset: 'netatmo.weather',
    event: { timezone: netatmo.place?.timezone },
    ...more,
    data: { id, netatmo },
  }
}

/** The latest reading of a station or module, as getstationsdata gives it. Undefined if there is none. */
export function readingEvent(device) {
  const { modules, ...original } = device
  const netatmo = inMilliseconds(original, TIMES)
  if (netatmo.dashboard_data) netatmo.dashboard_data = inMilliseconds(netatmo.dashboard_data, DASHBOARD_TIMES)
  // a module that can't be reached has no dashboard_data
  const time = netatmo.dashboard_data?.time_utc ?? netatmo.last_message
  return time ? toEvent(dayjs(time), netatmo, { original }) : undefined
}

/** Half an hour from getmeasure. `measured` has the names of getmeasure. Undefined if nothing was measured. */
export function sampleEvent(device, time, measured) {
  const values = Object.entries(measured).filter(([, value]) => value !== null && value !== undefined)
  if (!values.length) return undefined
  const start = dayjs(time * 1000)
  // Not the id of a reading: one that is taken at this very second knows more, and must not be replaced
  const id = `${start.format()}-${device._id}-${SCALE}`
  return toEvent(start, {
    ...Object.fromEntries(LASTING.filter((name) => name in device).map((name) => [name, device[name]])),
    dashboard_data: { time_utc: time * 1000, ...Object.fromEntries(values.map(([name, value]) => [NAMES[name], value])) },
  }, { id, end: start.add(STEP, 'second'), original: { time, scale: SCALE, ...measured } })
}

/** Both forms of a getmeasure answer as [seconds, values]: {time: values} and [{beg_time, step_time, value: [values]}]. */
export function samplesOf(body) {
  if (!Array.isArray(body)) return Object.entries(body ?? {}).map(([time, values]) => [Number(time), [values].flat()])
  return body.flatMap(({ beg_time: first, step_time: step = STEP, value }) => (
    value.map((values, i) => [first + i * step, [values].flat()])))
}

export default defineAdapter({
  id: 'netatmo',
  title: 'Netatmo',
  description: 'Temperature, humidity, air quality, rain and wind from your weather station',
  connection: { provider: 'netatmo', scopes: ['read_station'] },
  indices: {
    netatmo: {
      id: 'keyword',
      netatmo: {
        _id: 'keyword', module_name: 'keyword', station_name: 'keyword', home_id: 'keyword', home_name: 'keyword',
        type: 'keyword', data_type: 'keyword', date_setup: 'date', last_setup: 'date', last_message: 'date',
        last_seen: 'date', last_status_store: 'date', firmware: 'long', rf_status: 'long', wifi_status: 'long',
        reachable: 'boolean', battery_vp: 'long', battery_percent: 'long', co2_calibrating: 'boolean',
        place: { altitude: 'long', city: 'keyword', country: 'keyword', timezone: 'keyword', location: 'geo_point' },
        dashboard_data: {
          time_utc: 'date', Temperature: 'float', CO2: 'float', Humidity: 'float', Noise: 'float',
          Pressure: 'float', AbsolutePressure: 'float', min_temp: 'float', max_temp: 'float',
          date_max_temp: 'date', date_min_temp: 'date', temp_trend: 'keyword', pressure_trend: 'keyword',
          Rain: 'float', sum_rain: 'float', sum_rain_1: 'float', sum_rain_24: 'float',
          WindStrength: 'float', WindAngle: 'float', GustStrength: 'float', GustAngle: 'float',
        },
      },
    },
  },

  // Netatmo allows 500 requests an hour, and 1,024 samples in one answer. A window with its overlap has
  // 1,009, so it is one request: a run makes at most 6 for each module, and fills in over three months.
  window: { size: '18d', overlap: '3d', start: '2012-01-01', perRun: 6 },
  schedule: '10,40 * * * *',
  staleAfter: '3d',

  async streams(ctx) {
    const { body } = await ctx.api(`${API}/getstationsdata`)
    return (body.devices ?? []).flatMap((station) => [station, ...(station.modules ?? [])].map((device) => ({
      key: device._id, title: device.module_name ?? device.type, station: station._id, device,
    })))
  },

  // By name, because the _id may be stored as text, which can't be compared as a whole.
  resume: ({ device }) => ({
    index: 'netatmo',
    filter: device.module_name ? { 'netatmo.module_name': device.module_name } : { 'netatmo.type': device.type },
  }),

  async import(ctx) {
    await importHistory(ctx)
    // Last, and only when the import has come this far: the first run goes on from the newest
    // document, so a reading that is stored before the history would hide the gap.
    const reading = readingEvent(ctx.stream.device)
    if (reading && reading.start >= ctx.from && reading.start <= ctx.to) await ctx.index('netatmo', [reading])
  },
})

async function importHistory(ctx) {
  const { device, station } = ctx.stream
  const types = (device.data_type ?? []).flatMap((name) => Object.keys(MEASURES[name] ?? {}))
  if (!types.length) return
  const { body } = await ctx.api(`${API}/getmeasure?${new URLSearchParams({
    device_id: station,
    ...(device._id !== station && { module_id: device._id }),
    scale: SCALE,
    type: types.join(','),
    date_begin: Math.floor(seconds(ctx.from) / STEP) * STEP,
    date_end: seconds(ctx.to),
    limit: 1024, // the most there is, and more than the window has
    optimize: false,
    real_time: true, // otherwise the times are in the middle of the half hours
  })}`)
  const samples = samplesOf(body).map(([time, values]) => (
    sampleEvent(device, time, Object.fromEntries(types.map((type, i) => [type, values[i]])))))
  await ctx.index('netatmo', samples.filter(Boolean))
}
