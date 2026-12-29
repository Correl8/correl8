// A server for trying the web interface without Correl8: docs/web-api.md in memory, with invented
// data. Everything is there that is hard to get for real: all states, long names, errors with HTML.
//
//   node test/ui-fixture.js [port]     then sign in as "demo" with the password "demo-password"
//
// Scripts start it with startFixture() and change what it does through the object they get.
import fs from 'node:fs/promises'
import http from 'node:http'
import path from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { Cron } from 'croner'

const PUBLIC = fileURLToPath(new URL('../public/', import.meta.url))
const TYPES = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.svg': 'image/svg+xml' }
const CSP = "default-src 'self'; frame-ancestors 'none'"
const MINUTE = 60e3
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR
const WORKER_START = 300 // ms before a new run shows in the history

const ago = (ms) => new Date(Date.now() - ms).toISOString()
const failure = (status, error, fields) => Object.assign(new Error(error), { status, fields })

const API_KEY = { key: { label: 'API key', help: 'Create one at https://www.example.com/account/keys.', required: true, secret: true } }
const HTML_ERROR = 'Expected JSON, but got <html><head><title>502 Bad Gateway</title></head><body><img src=x onerror="alert(1)"><h1>Bad gateway</h1></body></html>'
const LONG_ERROR = `mapper_parsing_exception: failed to parse field [energy.reading] of type [float] in document with id '${'2026-06-15T09:00:00.000Z-'.repeat(6)}end'. Preview of field's value: 'n/a'`

/** What each adapter is, and how its past went. `outcome` is also how the next run ends. */
const inventAdapters = () => [
  {
    id: 'withings', title: 'Withings', description: 'Weight, blood pressure, sleep and activity', cron: '40 * * * *',
    connection: 'withings', newest: 3 * HOUR, every: HOUR, indexed: 3,
    settings: { unit: { type: 'select', label: 'Unit of weight', options: [{ value: 'kg', label: 'Kilograms' }, { value: 'lb', label: 'Pounds' }], default: 'kg' } },
  },
  {
    id: 'googlecalendar', title: 'Google Calendar', description: 'Events of all calendars in the account', cron: '*/15 * * * *',
    connection: 'google', periods: false, newest: 25 * MINUTE, every: 15 * MINUTE, indexed: 0,
  },
  {
    id: 'rescuetime', title: 'RescueTime', description: 'Time spent in applications and on web sites', cron: '*/30 * * * *',
    newest: 50 * MINUTE, every: 30 * MINUTE, indexed: 41, settings: API_KEY, values: { key: 'invented-key' },
  },
  {
    id: 'lastfm', title: 'Last.fm', description: 'Music that was listened to', cron: '10 * * * *', newest: 826 * DAY, every: HOUR, indexed: 0,
    settings: { ...API_KEY, user: { label: 'User name', required: true } }, values: { key: 'invented-key', user: 'invented-listener' },
  },
  {
    id: 'netatmo', title: 'Netatmo', description: 'Temperature, humidity, carbon dioxide and noise at home', cron: '*/10 * * * *',
    connection: 'netatmo', newest: 9 * DAY, every: 10 * MINUTE, outcome: 'failed', failures: 120,
    error: 'Netatmo no longer accepts the sign-in. Connect it again.',
  },
  {
    id: 'heatpump', title: 'Heat pump, electricity meter and the temperature sensors of the summer cottage',
    description: 'Reads the measurements that the gateway of the heat pump writes into a folder every night', cron: '5 6 * * 1-5',
    newest: 2 * DAY, every: DAY, outcome: 'partial', failures: 6, indexed: 1204,
    error: `Ground floor: ${HTML_ERROR}\nUpstairs: ${LONG_ERROR}\nCottage: connect ETIMEDOUT 192.0.2.17:443`,
    settings: {
      folder: { type: 'path', label: 'Folder', required: true },
      gateway: { type: 'url', label: 'Address of the gateway', help: 'Its own page tells it, under Network. See https://example.com/manual (chapter 4).' },
      limit: { type: 'number', label: 'Highest believable temperature', default: 60 },
      factor: { type: 'number', label: 'Correction factor' },
      zones: { type: 'text', label: 'Names of the zones', help: 'One on each line.' },
      resolution: { type: 'select', label: 'Resolution', options: [{ value: '1', label: '1 min' }, { value: '10', label: '10 min' }], required: true },
      raw: { type: 'boolean', label: 'Store the raw records too', help: 'They take about ten times the space.' },
      summer: { type: 'boolean', label: 'Import in summer', default: true },
      password: { label: 'Password of the gateway', secret: true },
    },
    values: { folder: '/var/lib/heatpump/export', limit: 45, zones: 'Ground floor\nUpstairs\nCottage', resolution: '10', password: 'invented' },
  },
  { id: 'tracktime', title: 'TrackTime', description: 'Hours by project', cron: '0 6 * * *', newest: 19 * HOUR, every: DAY, indexed: 12 },
  {
    id: 'googlesheets', title: 'Google Sheets', description: 'Rows of a spreadsheet', cron: '20 5 * * 1', connection: 'google', periods: false,
    newest: 11 * DAY, every: 7 * DAY, indexed: 7, outcome: 'failed', failures: 1, error: 'Google answered 404: Unable to parse range',
  },
  // runs, but has never brought anything
  { id: 'neurio', title: 'Neurio', description: 'Electricity used at home', cron: '*/10 * * * *', since: 12 * DAY, every: 10 * MINUTE, indexed: 0, settings: API_KEY, values: { key: 'invented-key' } },
  { id: 'overland', title: 'Overland', description: 'Locations from the Overland app on a phone', kind: 'receiver', newest: 12 * MINUTE, values: { token: 'invented-token' } },
  { id: 'oura', title: 'Oura', description: 'Sleep, readiness and activity from the ring', cron: '30 * * * *', connection: 'oura', enabled: false, newest: 700 * DAY, every: HOUR, indexed: 4, pastFrom: 700 * DAY },
  { id: 'garmin', title: 'Garmin', description: 'Sleep, heart rate and activities from a watch', cron: '20 */3 * * *', enabled: false, connection: 'garmin' },
  { id: 'op', title: 'OP', description: 'Bank transactions from a file', cron: '0 7 1 1 *', enabled: false, newest: 340 * DAY, every: 365 * DAY, indexed: 611, pastFrom: 340 * DAY, runs: 3 },
  { id: 'expense', title: 'Expense', description: 'Receipts', cron: '0 3 * * *', enabled: false, settings: API_KEY },
  { id: 'phonebattery', title: 'Phone battery', description: 'Charge and temperature from a shortcut on the phone', kind: 'receiver', settings: { device: { label: 'Name of the phone' } } },
]

const RECEIVER_TOKEN = {
  token: { label: 'Token', secret: true, required: true, help: 'The sender has to give it in a header, as "Authorization: Bearer <token>".' },
}
const KEY = { key: { label: 'API key', required: true, secret: true, help: 'Create one at https://watch.example.com/keys. "wrong" is refused.' } }
const CLIENT = { clientId: { label: 'Client ID', required: true }, clientSecret: { label: 'Client secret', required: true, secret: true } }

function inventConnections() {
  const values = () => ({ clientId: 'invented-client.apps.example.com', clientSecret: 'invented' })
  return {
    google: { title: 'Google', values: values(), connected: true, scopes: ['https://www.example.com/auth/calendar.readonly', 'https://www.example.com/auth/spreadsheets.readonly'] },
    withings: { title: 'Withings', values: values(), connected: true, scopes: ['user.metrics', 'user.activity'] },
    netatmo: { title: 'Netatmo', values: values(), connected: false, refused: true, scopes: ['read_station'] },
    oura: { title: 'Oura', values: values(), connected: true, scopes: ['daily'] },
    garmin: { title: 'Garmin', signIn: false, values: {}, scopes: [] },
  }
}

/**
 * @param {object} [options]
 * @param {number} [options.port]
 * @param {number} [options.delay] ms before each answer
 * @param {number} [options.runTime] ms that a run takes
 * @param {boolean} [options.setupNeeded] there is no account yet
 * @param {string} [options.timeZone] of the server. Only named: its schedules still follow the clock of this process
 * @returns an object to look at and to change while it runs:
 *   slow: { 'GET /api/adapters': ms }, fail: { 'PUT /api/…': { status, body } },
 *   down: true drops every connection, sessions.clear() ends all sessions, requests: what came in,
 *   signinError: what the provider says instead of yes
 */
export async function startFixture({ port = 0, delay = 0, runTime = 4000, setupNeeded = false, timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone } = {}) {
  const fixture = {
    delay, runTime, setupNeeded, timeZone, down: false, slow: {}, fail: {}, requests: [], signinError: undefined,
    sessions: new Set(), password: 'demo-password', wrongPasswords: 0,
    adapters: new Map(inventAdapters().map((adapter) => [adapter.id, prepare(adapter)])),
    connections: inventConnections(),
  }
  const server = http.createServer(async (request, response) => {
    const url = new URL(request.url, 'http://127.0.0.1')
    const isApi = url.pathname.startsWith('/api/')
    response.setHeader('content-security-policy', CSP)
    response.setHeader('x-content-type-options', 'nosniff')
    if (fixture.down && isApi) return request.socket.destroy()
    try {
      if (!isApi) return await sendPage(fixture, url, response)
      const body = await readBody(request)
      const name = `${request.method} ${url.pathname}`
      fixture.requests.push({ name, body, query: url.search })
      const prepared = fixture.fail[name]
      await sleep(fixture.slow[name] ?? fixture.delay)
      const { status = 200, answer, cookie } = prepared ? { status: prepared.status, answer: prepared.body } : answerTo(fixture, request, url, body)
      if (cookie) response.setHeader('set-cookie', `session=${cookie}; HttpOnly; SameSite=Lax; Path=/`)
      response.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(answer))
    } catch (error) {
      if (!error.status) console.error(error)
      response.writeHead(error.status ?? 500, { 'content-type': 'application/json' })
        .end(JSON.stringify({ error: error.status ? error.message : 'Something went wrong. The log of the server tells more.', fields: error.fields }))
    }
  })
  await new Promise((resolve) => { server.listen(port, '127.0.0.1', resolve) })
  fixture.url = `http://127.0.0.1:${server.address().port}`
  fixture.close = () => new Promise((resolve) => {
    server.close(resolve)
    server.closeAllConnections()
  })
  return fixture
}

function prepare(invented) {
  const adapter = { kind: 'import', enabled: true, periods: true, values: {}, outcome: 'ok', failures: 0, runs: 120, ...invented }
  const past = []
  for (let i = 0; adapter.every && i < adapter.runs; i++) {
    const started = (adapter.pastFrom ?? adapter.every / 3) + i * adapter.every
    const status = i < adapter.failures ? adapter.outcome : 'ok'
    past.push({
      id: 1000 - i, trigger: i % 9 === 4 ? 'manual' : 'schedule',
      started: ago(started), finished: ago(started - 800 - ((i * 7919) % 90) * 700),
      status, indexed: status === 'failed' ? 0 : adapter.indexed, windows: status === 'failed' ? 0 : 1,
      error: status === 'ok' ? null : adapter.error,
    })
  }
  return {
    ...adapter,
    schema: { ...(adapter.kind === 'receiver' && RECEIVER_TOKEN), ...adapter.settings },
    cron: adapter.cron ?? null,
    suggestedCron: adapter.cron ?? null,
    newestEvent: adapter.newest ? ago(adapter.newest) : null,
    runs: past,
  }
}

async function sendPage(fixture, url, response) {
  const to = (address) => response.writeHead(303, { location: address }).end()
  if (url.pathname === '/provider') {
    // stands for the page of Google and the others, where the user says yes or no
    const provider = url.searchParams.get('for')
    if (fixture.signinError) return to(`/#/connections?error=${encodeURIComponent(fixture.signinError)}`)
    Object.assign(fixture.connections[provider], { connected: true, refused: false, scopes: ['invented.scope'] })
    return to(`/#/connections?connected=${provider}`)
  }
  const file = path.join(PUBLIC, path.normalize(url.pathname === '/' ? '/index.html' : url.pathname))
  try {
    const content = await fs.readFile(file)
    response.writeHead(200, { 'content-type': TYPES[path.extname(file)] ?? 'application/octet-stream', 'cache-control': 'no-cache' }).end(content)
  } catch {
    response.writeHead(404, { 'content-type': 'text/plain' }).end('Not found')
  }
}

async function readBody(request) {
  const parts = []
  for await (const part of request) parts.push(part)
  const text = Buffer.concat(parts).toString()
  return text ? JSON.parse(text) : {}
}

function answerTo(fixture, request, url, body) {
  const { method } = request
  const session = /session=(\w+)/.exec(request.headers.cookie ?? '')?.[1]
  const [, , area, id, part] = url.pathname.split('/').map(decodeURIComponent)
  const signedIn = fixture.sessions.has(session)
  const route = `${method} ${area}${part ? `/${part}` : ''}`

  if (method !== 'GET' && request.headers['x-correl8'] !== '1') throw failure(403, 'The header X-Correl8 is missing')
  if (route === 'GET session') return { answer: { user: signedIn ? { name: 'demo' } : null, setupNeeded: fixture.setupNeeded, timeZone: fixture.timeZone } }
  if (route === 'POST login') return login(fixture, body)
  if (!signedIn) throw failure(401, 'Sign in first')

  switch (route) {
    case 'POST logout':
      fixture.sessions.delete(session)
      return { answer: { ok: true } }
    case 'POST password':
      changePassword(fixture, body)
      return { answer: { ok: true } }
    case 'GET adapters':
      if (id) return { answer: details(fixture, adapterOf(fixture, id)) }
      return { answer: [...fixture.adapters.values()].map((adapter) => summary(fixture, adapter)) }
    case 'PUT adapters/settings':
      save(adapterOf(fixture, id), body)
      return { answer: details(fixture, adapterOf(fixture, id)) }
    case 'PUT adapters/schedule':
      saveSchedule(fixture, importOf(fixture, id), body)
      return { answer: details(fixture, adapterOf(fixture, id)) }
    case 'GET adapters/runs':
      return { answer: adapterOf(fixture, id).runs.slice(0, Number(url.searchParams.get('limit') ?? 50)) }
    case 'POST adapters/runs':
      startRun(fixture, importOf(fixture, id), body)
      return { status: 202, answer: { ok: true } }
    case 'GET connections':
      return { answer: Object.keys(fixture.connections).map((provider) => connection(fixture, provider)) }
    case 'PUT connections/settings':
      save({ schema: fixture.connections[id].signIn === false ? KEY : CLIENT, values: fixture.connections[id].values }, body)
      return { answer: connection(fixture, id) }
    case 'POST connections/signin':
      if (!connection(fixture, id).configured) throw failure(400, 'The client ID and secret are missing')
      return { answer: { url: `${fixture.url}/provider?for=${id}` } }
    case 'DELETE connections':
      if (fixture.connections[id].signIn === false) fixture.connections[id].values = {}
      Object.assign(fixture.connections[id], { connected: false, refused: false, scopes: [] })
      return { answer: connection(fixture, id) }
    default:
      throw failure(404, 'Not found')
  }
}

function login(fixture, { name, password }) {
  if (fixture.wrongPasswords >= 10) throw failure(429, 'Too many attempts. Try again in 15 minutes.')
  if (name !== 'demo' || password !== fixture.password || fixture.setupNeeded) {
    fixture.wrongPasswords += 1
    throw failure(401, 'Wrong name or password')
  }
  const session = Math.random().toString(36).slice(2)
  fixture.sessions.add(session)
  return { answer: { user: { name } }, cookie: session }
}

function changePassword(fixture, { current, password }) {
  const refuse = (field, message) => { throw failure(400, message, { [field]: message }) }
  if (password.length < 12) refuse('password', 'Use at least 12 characters')
  if (current !== fixture.password) refuse('current', 'This is not your current password')
  fixture.password = password
}

function adapterOf(fixture, id) {
  const adapter = fixture.adapters.get(id)
  if (!adapter) throw failure(404, 'There is no such adapter')
  return adapter
}

function importOf(fixture, id) {
  const adapter = adapterOf(fixture, id)
  if (adapter.kind === 'receiver') throw failure(400, `${adapter.title} sends its data here by itself, so it has no schedule and nothing to run`)
  return adapter
}

function missing({ schema, values }) {
  return Object.entries(schema).filter(([name, setting]) => setting.required && !values[name]).map(([, setting]) => setting.label)
}

function problemOf(fixture, adapter) {
  const labels = missing(adapter)
  if (labels.length) return `Missing settings: ${labels.join(', ')}`
  if (!adapter.connection) return undefined
  const { title, signIn, configured, connected, refused } = connection(fixture, adapter.connection)
  if (!configured) return `${title}: the ${signIn ? 'client ID and secret are' : 'API key is'} missing`
  if (refused) return signIn ? `${title} no longer accepts the sign-in. Connect it again.` : `${title} doesn't accept the API key. Create a new one.`
  return connected ? undefined : `Not connected to ${title}`
}

function healthOf(fixture, adapter, enabled) {
  const finished = adapter.runs.find((run) => run.status !== 'running')
  const age = adapter.newestEvent ? Date.now() - Date.parse(adapter.newestEvent) : adapter.since ?? 0
  const problem = problemOf(fixture, adapter)
  if (problem) return { health: 'unconfigured', message: problem }
  if (!enabled) return { health: 'paused', message: '' }
  if (finished && finished.status !== 'ok') return { health: 'failing', message: finished.error.split('\n')[0] }
  if (age > 7 * DAY) return { health: 'stale', message: adapter.newestEvent ? `Nothing new for ${Math.floor(age / DAY)} days` : `Nothing has come in ${Math.floor(age / DAY)} days` }
  return { health: 'ok', message: '' }
}

function summary(fixture, adapter) {
  const { id, title, description, kind, cron, newestEvent, runs: [last] } = adapter
  const enabled = kind === 'receiver' || adapter.enabled
  const nextRun = kind !== 'receiver' && enabled && cron ? new Cron(cron).nextRun()?.toISOString() : undefined
  const { error, ...lastRun } = last ?? {}
  return {
    id, title, description, kind, ...healthOf(fixture, adapter, enabled), enabled, cron,
    nextRun: nextRun ?? null, newestEvent, running: last?.status === 'running', lastRun: last ? lastRun : null,
  }
}

function describe({ schema, values }) {
  return Object.entries(schema).map(([name, { secret = false, ...setting }]) => ({
    name, type: 'string', required: false, secret, ...setting,
    ...(secret ? { set: Boolean(values[name]) } : { value: values[name] ?? setting.default ?? null }),
  }))
}

function details(fixture, adapter) {
  const { provider, title, signIn, configured, connected, refused } = adapter.connection ? connection(fixture, adapter.connection) : {}
  return {
    ...summary(fixture, adapter),
    settings: describe(adapter),
    connection: provider ? { provider, title, signIn, configured, connected, refused } : null,
    periods: adapter.periods,
    suggestedCron: adapter.suggestedCron,
    ...(adapter.kind === 'receiver' && { receiveUrl: `https://correl8.example.com/receive/${adapter.id}` }),
  }
}

function connection(fixture, provider) {
  const { title, signIn = true, values, scopes, ...state } = fixture.connections[provider]
  const schema = signIn ? CLIENT : KEY
  const configured = !missing({ schema, values }).length
  const refused = signIn ? Boolean(state.refused) : values.key === 'wrong'
  return {
    provider, title, signIn, configured, connected: signIn ? state.connected : configured && !refused, refused, scopes,
    settings: describe({ schema, values }),
    adapters: [...fixture.adapters.values()].filter((adapter) => adapter.connection === provider).map(({ id }) => id),
    redirectUri: 'https://correl8.example.com/authcallback',
  }
}

function save({ schema, values }, body) {
  const fields = {}
  for (const [name, value] of Object.entries(body)) {
    if (!schema[name]) fields[name] = 'Unknown setting'
    else if (value && schema[name].type === 'number' && typeof value !== 'number') fields[name] = 'Must be a number'
    // the real server doesn't look, but some error has to come from the server
    else if (value && schema[name].type === 'path' && !value.startsWith('/')) fields[name] = 'Must begin with /'
  }
  if (Object.keys(fields).length) throw failure(400, 'Some of the settings are wrong', fields)
  for (const [name, value] of Object.entries(body)) {
    if (value === null || value === '') delete values[name]
    else values[name] = value
  }
}

function saveSchedule(fixture, adapter, { cron, enabled }) {
  try {
    new Cron(cron).nextRun()
  } catch (error) {
    throw failure(400, `This schedule isn't valid: ${error.message}`, { cron: error.message })
  }
  const problem = problemOf(fixture, adapter)
  if (enabled && problem) throw failure(400, problem)
  Object.assign(adapter, { cron, enabled })
}

function startRun(fixture, adapter, { from, to, again }) {
  const problem = problemOf(fixture, adapter)
  if (problem) throw failure(400, problem)
  if (from && !adapter.periods) throw failure(400, `${adapter.title} is not read by dates`)
  if (again && adapter.periods) throw failure(400, `${adapter.title} is read by dates. Choose a period instead.`)
  if (adapter.runs[0]?.status === 'running') throw failure(409, `${adapter.title} is already running`)
  if (from && to && from > to) throw failure(400, "This period isn't valid", { to: 'Must not be before the first day' })
  const run = { id: (adapter.runs[0]?.id ?? 0) + 1, trigger: 'web', started: ago(0), finished: null, status: 'running', indexed: 0, windows: 0, error: null }
  setTimeout(() => adapter.runs.unshift(run), WORKER_START).unref()
  setTimeout(() => {
    const { outcome: status, error = null, indexed = 0 } = adapter
    Object.assign(run, { status, finished: ago(0), indexed: status === 'failed' ? 0 : indexed, windows: 1, error })
    if (status === 'ok' && indexed) adapter.newestEvent = ago(2 * MINUTE)
  }, WORKER_START + fixture.runTime).unref()
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { url } = await startFixture({ port: Number(process.argv[2] ?? 8088), delay: 150 })
  console.log(`${url}  sign in as "demo" with the password "demo-password"`)
}
