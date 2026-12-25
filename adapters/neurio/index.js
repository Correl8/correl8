// Neurio: a home energy monitor. https://api.neur.io/docs/
//
// The maker has ended its support, so this is here for fetching what is left.
import { defineAdapter, HttpError, SettingsError } from 'correl8'
import dayjs from 'dayjs'

const API = 'https://api.neur.io/v1'
const MINUTE = 60e3
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR
const PER_PAGE = 100
const MAX_PAGES = 50 // a day has 3; more means that the pages never end
const MIN_POWER = 400 // W, for an appliance to be of interest
const SEARCH_DAYS = 30
const INTERVAL = { granularity: 'minutes', frequency: 5 } // the shortest there is
const INDEX = { samples: 'neurio-samples', energy: 'neurio-energy', appliances: 'neurio-appliances' }

/**
 * A reading of the meter, for the 5 minutes that end at its time.
 * @param {object} sample its consumptionEnergy is a counter that only grows
 * @param {{value: number}} [previous] the reading before this one
 * @param {string} [suffix] keeps the ids of a second sensor apart
 */
export function sampleEvent(sample, previous, suffix = '') {
  const end = dayjs(sample.timestamp)
  const start = end.subtract(5, 'minute')
  const counter = counterOf(sample)
  // Unknown without an earlier reading, and when the counter has started again from zero. 0 is a real value.
  const consumption = previous && counter >= previous.value ? counter - previous.value : null
  return {
    id: start.toISOString() + suffix,
    timestamp: end,
    start,
    end,
    created: end,
    kind: 'metric',
    dataset: 'neurio.history_samples',
    original: sample,
    data: {
      neurio: {
        energy: {
          cumulativeConsumption: counter || null,
          consumption,
          generation: sample.generationEnergy || null,
          net: sample.netEnergy || consumption,
        },
        power: {
          consumption: sample.consumptionPower || null,
          generation: sample.generationPower || null,
          net: sample.netPower || sample.consumptionPower || null,
        },
        ...(sample.submeters && { submeters: sample.submeters }),
      },
    },
  }
}

/** The energy of 5 minutes, as Neurio has calculated it. */
export function energyEvent(stats, suffix = '') {
  const start = dayjs(stats.start)
  return {
    id: start.toISOString() + suffix,
    start,
    end: stats.end,
    kind: 'metric',
    dataset: 'neurio.energy_stats',
    original: stats,
    data: {
      neurio: {
        energy: {
          consumption: stats.consumptionEnergy || null,
          generation: stats.generationEnergy || null,
          imported: stats.importedEnergy || null,
          exported: stats.exportedEnergy || null,
        },
        ...(stats.submeters && { submeters: stats.submeters }),
      },
    },
  }
}

/** A time when an appliance was on. */
export function applianceEvent(item) {
  const { lastCycle } = item
  return {
    id: item.id,
    start: item.start,
    end: item.end,
    dataset: 'neurio.appliances',
    original: item,
    data: {
      neurio: {
        appliance: item.appliance,
        status: item.status,
        energy: { consumption: item.consumptionEnergy },
        averagePower: { consumption: item.consumptionPower },
        guesses: item.guesses,
        groupIds: item.groupIds,
        lastCycle: lastCycle && {
          groupId: lastCycle.groupId,
          start: lastCycle.start,
          end: lastCycle.end,
          energy: { consumption: lastCycle.consumptionEnergy },
          averagePower: { consumption: lastCycle.consumptionPower },
          createdAt: lastCycle.createdAt,
          updatedAt: lastCycle.updatedAt,
          sensorId: lastCycle.sensorId,
          significant: lastCycle.significant,
          id: lastCycle.id,
        },
        cycleCount: item.cycleCount,
        isConfirmed: item.isConfirmed,
        id: item.id,
        precedingEventId: item.precedingEventId,
      },
    },
  }
}

const POWER = { consumption: 'long', generation: 'long', net: 'long' }
const SUBMETER = { energy: 'long', name: 'keyword', channelNumber: 'long' }

export default defineAdapter({
  id: 'neurio',
  title: 'Neurio',
  description: 'Electricity consumption of a home',
  settings: {
    clientId: { label: 'Client ID', required: true },
    clientSecret: { label: 'Client secret', secret: true, required: true },
  },
  indices: {
    'neurio-samples': {
      neurio: {
        energy: { ...POWER, cumulativeConsumption: 'long' },
        power: POWER,
        submeters: { ...SUBMETER, power: 'long' },
      },
    },
    'neurio-energy': {
      neurio: {
        energy: { consumption: 'long', generation: 'long', imported: 'long', exported: 'long' },
        submeters: SUBMETER,
      },
    },
    'neurio-appliances': {
      neurio: {
        appliance: {
          label: 'keyword', name: 'keyword', locationId: 'keyword', tags: 'keyword', id: 'keyword',
          createdAt: 'date', updatedAt: 'date',
          attributes: { autoDisagg: 'boolean', autoTagged: 'boolean', cycleTreshold: 'long' },
        },
        status: 'keyword',
        energy: { consumption: 'long' },
        averagePower: { consumption: 'long' },
        guesses: {
          air_conditioner: 'float', dryer: 'float', electric_kettle: 'float', electric_vehicle: 'float',
          heater: 'float', microwave: 'float', oven: 'float', pool_pump: 'float', stove: 'float',
          toaster: 'float', water_heater: 'float',
        },
        groupIds: 'keyword',
        lastCycle: {
          groupId: 'keyword', start: 'date', end: 'date', energy: { consumption: 'long' },
          averagePower: { consumption: 'long' }, createdAt: 'date', updatedAt: 'date',
          sensorId: 'keyword', significant: 'boolean', id: 'keyword',
        },
        cycleCount: 'long',
        isConfirmed: 'boolean',
        id: 'keyword',
        precedingEventId: 'keyword',
      },
    },
  },
  // Neurio gives at most 24 hours at a time. The 24th is the hour before, see period() below.
  window: { size: '23h', start: '2013-01-01', perRun: 1000 },
  resume: ({ type }) => ({ index: INDEX[type] }),
  staleAfter: null,

  // Each has its own progress, so the samples are imported even if the appliances are gone.
  async streams(ctx) {
    const session = {} // one access token for the whole run
    const user = await call(ctx, '/users/current', {}, session)
    const locations = user?.locations ?? []
    const sensors = locations.flatMap((location) => location.sensors ?? []).filter((sensor) => sensor.id)
    if (!sensors.length) throw new Error('Neurio: there are no sensors in this account')
    const stream = (type, title, id, number) => ({
      key: `${type}/${id}`,
      title: number ? `${title} ${number + 1}` : title,
      type, id, session,
      // The ids of documents are only times, so the sensors of a home would replace each other's.
      suffix: number ? `-${id}` : '',
      created: Date.parse(user.createdAt),
    })
    return [
      ...sensors.map(({ id }, i) => stream('samples', 'Samples', id, i)),
      ...sensors.map(({ id }, i) => stream('energy', 'Energy', id, i)),
      ...locations.map(({ id }, i) => stream('appliances', 'Appliances', id, i)),
    ]
  },

  async import(ctx) {
    const { type, id, suffix, created } = ctx.stream
    if (ctx.to.getTime() <= created) return // nothing to ask for before the account existed
    if (type === 'samples') return importSamples(ctx)
    if (type === 'energy') {
      const stats = await call(ctx, '/samples/stats', { sensorId: id, ...period(ctx), ...INTERVAL })
      await ctx.index(INDEX.energy, list(stats).map((item) => energyEvent(item, suffix)))
      return
    }
    const items = await readPages(ctx, '/appliances/events', { locationId: id, ...period(ctx), minPower: MIN_POWER })
    await ctx.index(INDEX.appliances, items.map(applianceEvent))
  },
})

/** The window and the hour before it, for data that arrived late. The end is not included. */
function period({ from, to }) {
  return { start: new Date(from - HOUR).toISOString(), end: new Date(to - 1).toISOString() }
}

/**
 * Consumption is the difference from the reading before, so the first reading of a window needs the
 * last one before the window. The state is that reading: { time, value, until }, where `until` tells
 * how far had been read. It is of no use if there may be unread ones after it, as when a period is
 * given by hand; then Neurio is asked for it.
 */
async function importSamples(ctx) {
  const from = ctx.from.getTime()
  const samples = await readSamples(ctx, period(ctx))
  const first = samples.find((sample) => Number.isFinite(counterOf(sample)))
  const last = ctx.state.get()
  const follows = last && last.until >= from - HOUR && last.time < (first ? timeOf(first) : from)
  let previous = follows ? last : undefined
  if (first && !previous && timeOf(first) >= from) previous = await findBefore(ctx, timeOf(first))

  const events = []
  for (const sample of samples) {
    // Without a reading to compare with, one of the hour before would lose the consumption it has in the index.
    if (previous || timeOf(sample) >= from) events.push(sampleEvent(sample, previous, ctx.stream.suffix))
    const value = counterOf(sample)
    if (Number.isFinite(value)) previous = { time: timeOf(sample), value }
  }
  await ctx.index(INDEX.samples, events)
  if (previous) {
    ctx.state.set({ time: previous.time, value: previous.value, until: Math.max(ctx.to.getTime(), follows ? last.until : 0) })
  }
}

/** The last reading before a time, for the first run and for after a pause. */
async function findBefore(ctx, time) {
  for (let day = 0, end = time; day < SEARCH_DAYS && !(end <= ctx.stream.created); day++, end -= DAY) {
    const samples = await readSamples(ctx, { start: new Date(end - DAY).toISOString(), end: new Date(end - 1).toISOString() })
    const found = samples.findLast((sample) => Number.isFinite(counterOf(sample)))
    if (found) return { time: timeOf(found), value: counterOf(found) }
  }
  ctx.log.info(`No reading before ${new Date(time).toISOString()}, so its consumption is unknown`)
  return undefined
}

const timeOf = (sample) => Date.parse(sample.timestamp)
const counterOf = (sample) => Number.parseFloat(sample.consumptionEnergy)

/** In the order of time, each once, whatever the order of the pages. */
async function readSamples(ctx, { start, end }) {
  const samples = await readPages(ctx, '/samples', { sensorId: ctx.stream.id, start, end, ...INTERVAL })
  const byTime = new Map(samples.map((sample) => [timeOf(sample), sample]))
  return [...byTime.values()].sort((a, b) => timeOf(a) - timeOf(b))
}

async function readPages(ctx, path, query) {
  const items = []
  for (let page = 1; page <= MAX_PAGES; page++) {
    const found = list(await call(ctx, path, { ...query, perPage: PER_PAGE, page }))
    items.push(...found)
    if (found.length < PER_PAGE) return items
  }
  throw new Error(`Neurio: more than ${MAX_PAGES} pages from ${path}`)
}

function list(answer) {
  if (answer !== undefined && answer !== null && !Array.isArray(answer)) throw new Error('Neurio: the answer is not a list')
  return answer ?? []
}

/** Asks with the access token of the run, and once with a new one if it is refused. */
async function call(ctx, path, query = {}, session = ctx.stream.session) {
  for (let attempt = 1; ; attempt++) {
    session.token ??= await signIn(ctx)
    try {
      return await ctx.json(`${API}${path}?${new URLSearchParams(query)}`, { headers: { authorization: `Bearer ${session.token}` } })
    } catch (error) {
      if (!(error instanceof HttpError) || error.status !== 401 || attempt > 1) throw error
      session.token = undefined
    }
  }
}

async function signIn(ctx) {
  const { clientId, clientSecret } = ctx.settings
  try {
    const answer = await ctx.json(`${API}/oauth2/token`, {
      method: 'POST',
      body: new URLSearchParams({ grant_type: 'client_credentials', client_id: clientId, client_secret: clientSecret }),
    })
    if (answer?.access_token) return answer.access_token
  } catch (error) {
    if (!(error instanceof HttpError) || ![400, 401, 403].includes(error.status)) throw error
    throw new SettingsError('Neurio refuses the client ID or the client secret', { cause: error })
  }
  throw new Error('Neurio gave no access token')
}
