// For tests: runs an adapter against prepared answers, without a network or Elasticsearch.
import { Correl8 } from './client.js'
import { createReceiver, runAdapter } from './engine.js'
import { PROVIDERS } from './providers.js'
import { ConnectError } from './errors.js'
import { Logger } from './log.js'
import { Store } from './store.js'

export const TEST_SECRET = 'a-secret-key-that-is-only-used-in-tests'

/** Keeps indices in memory. Implements only the calls that client.js makes. */
export class MemoryElastic {
  constructor() {
    this.stores = new Map() // index -> {properties, docs: Map(id -> source)}
    this.bulkCalls = []
    this.failures = [] // functions (action, source) => {status, type, reason} | undefined
    this.nextId = 1
    const missing = (index) => Object.assign(new Error('index_not_found_exception'), {
      meta: { statusCode: 404, body: { error: { type: 'index_not_found_exception', reason: `no such index [${index}]` } } },
    })
    const get = (index) => {
      if (!this.stores.has(index)) throw missing(index)
      return this.stores.get(index)
    }
    this.indices = {
      exists: async ({ index }) => this.stores.has(index),
      create: async ({ index, mappings }) => {
        this.stores.set(index, { properties: structuredClone(mappings.properties), templates: mappings.dynamic_templates, docs: new Map() })
      },
      getMapping: async ({ index }) => ({ [index]: { mappings: { properties: asReturned(get(index).properties), ...(get(index).templates && { dynamic_templates: get(index).templates }) } } }),
      putMapping: async ({ index, properties, dynamic_templates: templates }) => {
        merge(get(index).properties, structuredClone(properties))
        if (templates) get(index).templates = structuredClone(templates)
      },
    }
    this.get = get
  }

  async bulk({ index, operations }) {
    this.bulkCalls.push({ index, count: operations.length })
    const { docs } = this.get(index)
    const items = []
    for (let i = 0; i < operations.length; i++) {
      const [action, { _id }] = Object.entries(operations[i])[0]
      const id = _id ?? `auto-${this.nextId++}`
      const source = action === 'index' ? operations[++i] : undefined
      const error = this.failures.map((f) => f({ action, id }, source)).find(Boolean)
      if (error) {
        items.push({ [action]: { _id: id, status: error.status, error: { type: error.type ?? 'test', reason: error.reason ?? 'test' } } })
      } else if (action === 'delete') {
        items.push({ delete: { _id: id, status: docs.delete(id) ? 200 : 404 } })
      } else {
        items.push({ index: { _id: id, status: docs.has(id) ? 200 : 201 } })
        docs.set(id, JSON.parse(JSON.stringify(source)))
      }
    }
    return { errors: items.some((item) => Object.values(item)[0].error), items }
  }

  async search({ index, query, aggs }) {
    if (!this.stores.has(index)) return { aggregations: undefined }
    const { field } = aggs.newest.max
    const values = [...this.stores.get(index).docs.values()]
      .filter((doc) => query.bool.filter.every((clause) => matches(doc, clause)))
      .map((doc) => Date.parse(at(doc, field)))
      .filter(Number.isFinite)
    return { aggregations: { newest: { value: values.length ? Math.max(...values) : null } } }
  }

  async count({ index, query }) {
    return { count: [...this.get(index).docs].filter(([id, doc]) => !query || matches(doc, query, id)).length }
  }

  async deleteByQuery({ index, query }) {
    const { docs } = this.get(index)
    const gone = [...docs].filter(([id, doc]) => matches(doc, query, id)).map(([id]) => id)
    gone.forEach((id) => docs.delete(id))
    return { deleted: gone.length }
  }

  async close() {}
}

const at = (doc, field) => field.split('.').reduce((value, key) => value?.[key], doc)

function matches(doc, clause, id) {
  if (clause.bool) {
    const { filter = [], must_not: not = [] } = clause.bool
    return filter.every((inner) => matches(doc, inner, id)) && !not.some((inner) => matches(doc, inner, id))
  }
  if (clause.ids) {
    if (clause.ids.values.length > 10_000) throw new Error('Too many ids specified') // as Elasticsearch does
    return clause.ids.values.includes(id)
  }
  if (clause.terms) return Object.entries(clause.terms).every(([field, values]) => values.includes(at(doc, field)))
  if (clause.term) return Object.entries(clause.term).every(([field, value]) => at(doc, field) === value)
  return Object.entries(clause.range).every(([field, { gte, lt, lte }]) => {
    const time = Date.parse(at(doc, field))
    return (!gte || time >= Date.parse(gte)) && (!lt || time < Date.parse(lt)) && (!lte || time <= Date.parse(lte))
  })
}

// Elasticsearch doesn't return empty properties
function asReturned(properties) {
  return Object.fromEntries(Object.entries(properties).map(([name, field]) => {
    if (!field.properties) return [name, field]
    return [name, Object.keys(field.properties).length ? { ...field, properties: asReturned(field.properties) } : { type: 'object' }]
  }))
}

function merge(target, source) {
  for (const [key, value] of Object.entries(source)) {
    if (value?.properties && target[key]?.properties) merge(target[key].properties, value.properties)
    else target[key] = value
  }
}

/**
 * A fetch that answers from a list. A request that nothing matches is an error, so no test can
 * reach the network.
 *
 * @param {Array<{url: string|RegExp|((url: URL) => boolean), method?: string, status?: number, headers?: object,
 *   times?: number, body: *}>} responses `url` as a string matches the beginning of the address. `body` may be a
 *   function of the request; objects are sent as JSON.
 */
export function fakeFetch(responses = []) {
  const requests = []
  const unexpected = []
  const left = responses.map((response) => response.times ?? Infinity)

  async function fetch(input, init = {}) {
    init.signal?.throwIfAborted()
    const url = new URL(input)
    const method = (init.method ?? 'GET').toUpperCase()
    const text = init.body === undefined || init.body === null ? '' : String(init.body)
    const type = new Headers(init.headers).get('content-type') ?? ''
    const isForm = init.body instanceof URLSearchParams || type.includes('x-www-form-urlencoded')
    const request = {
      url, method, headers: new Headers(init.headers), text,
      query: Object.fromEntries(url.searchParams),
      form: isForm ? Object.fromEntries(new URLSearchParams(text)) : undefined,
    }
    requests.push(request)
    const i = responses.findIndex((r, n) => left[n] > 0 && (r.method ?? method) === method && matchesUrl(r.url, url))
    if (i < 0) {
      unexpected.push(`${method} ${url.href}`)
      throw new Error(`Unexpected request in a test: ${method} ${url.href}`)
    }
    left[i] -= 1
    const { status = 200, headers = {}, body } = responses[i]
    const answer = typeof body === 'function' ? await body(request) : body
    if (answer instanceof Response) return answer
    if (answer instanceof Error) throw answer
    const isText = typeof answer === 'string' || answer instanceof Uint8Array
    return new Response(answer === undefined ? null : isText ? answer : JSON.stringify(answer), {
      status, headers: { 'content-type': isText ? 'text/plain' : 'application/json', ...headers },
    })
  }

  return { fetch, requests, unexpected }
}

function matchesUrl(pattern, url) {
  if (typeof pattern === 'function') return pattern(url)
  return pattern instanceof RegExp ? pattern.test(url.href) : url.href.startsWith(pattern)
}

/** Stands in for Connections: always signed in, unless told otherwise. */
export function fakeConnections({ connected = true, refuses, busy } = {}) {
  let count = 1
  return {
    async accessToken(provider, scopes, { rejected } = {}) {
      if (!connected) throw new ConnectError(`${provider} isn't connected`)
      if (rejected) count += 1
      return `test-token-${count}`
    },
    isRefused: (provider, status, body) => (refuses ? refuses(status, body) : status === 401),
    isBusy: (provider, status, body) => busy?.(status, body) ?? false,
  }
}

/**
 * Runs an adapter once. Pass the returned `world` to a second call to run it again on the same data.
 *
 * @param {object} adapter
 * @param {object} [options]
 * @param {object} [options.settings]
 * @param {Array} [options.responses] see fakeFetch
 * @param {string|Date|(() => number)} [options.now] the time of the run, or a clock
 * @param {string|Date} [options.cursor] pretend that everything before this has been imported
 * @param {string|Date} [options.from]
 * @param {string|Date} [options.to]
 * @param {boolean} [options.connected] false: the user hasn't signed in to the source
 * @param {object} [options.world] from an earlier run
 * @returns {Promise<{status: string, indexed: number, windows: number, caughtUp: boolean, errors: Array,
 *   docs: Record<string, Record<string, object>>, requests: Array, log: string[], world: object}>}
 *   docs by index name and id
 */
export async function testRun(adapter, {
  settings = {}, responses = [], now = '2026-06-15T12:00:00+03:00', cursor, from, to, connected = true, world, ...options
} = {}) {
  const time = new Date(now).getTime()
  const clock = typeof now === 'function' ? now : () => time
  world ??= { elastic: new MemoryElastic(), store: new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => world.clock() }) }
  world.clock = clock
  const { elastic, store } = world
  store.saveSettings(adapter.id, settings, adapter.settings)
  if (cursor) store.saveProgress(adapter.id, '', { cursor: new Date(cursor) })

  const lines = []
  const source = fakeFetch(responses)
  const result = await runAdapter({
    adapter,
    store,
    correl8: new Correl8({ base: 'test', client: elastic, retryDelay: 1 }),
    connections: fakeConnections({ ...PROVIDERS[adapter.connection?.provider], connected }),
    fetch: source.fetch,
    log: new Logger({ level: 'debug', write: (level, line) => lines.push(`${level} ${line}`) }),
    now: clock,
    from: from && new Date(from),
    to: to && new Date(to),
    retryDelay: 1,
    ...options,
  })
  // The adapter may have caught the error, but the test has to know.
  if (source.unexpected.length) throw new Error(`Unexpected requests: ${source.unexpected.join(', ')}`)

  const docs = {}
  for (const name of Object.keys(adapter.indices)) {
    docs[name] = Object.fromEntries(elastic.stores.get(`test-${name}`.toLowerCase())?.docs ?? [])
  }
  return { ...result, docs, requests: source.requests, log: lines, world }
}

/**
 * Sends requests to a receiver, one after another.
 * @param {object} adapter
 * @param {Array<{query?: object, body?: *, headers?: object}>} requests
 * @param {{settings?: object, now?: string|Date, elastic?: MemoryElastic}} [options]
 */
export async function testReceive(adapter, requests, { settings = {}, now = '2026-06-15T12:00:00+03:00', elastic = new MemoryElastic() } = {}) {
  const time = new Date(now).getTime()
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => time })
  store.saveSettings(adapter.id, settings, adapter.settings)
  const receive = createReceiver({
    adapter, store, correl8: new Correl8({ base: 'test', client: elastic, retryDelay: 1 }), now: () => time,
    connections: fakeConnections(), fetch: fakeFetch().fetch, log: new Logger({ write() {} }),
  })
  const answers = []
  for (const request of requests) answers.push(await receive({ query: {}, headers: {}, ...request }))
  const docs = {}
  for (const name of Object.keys(adapter.indices)) {
    docs[name] = Object.fromEntries(elastic.stores.get(`test-${name}`.toLowerCase())?.docs ?? [])
  }
  return { answers, docs, elastic, store }
}
