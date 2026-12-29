// A small world for the tests: invented adapters, a store in memory, no network but our own port.
import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import http from 'node:http'
import { CLIENT_SETTINGS, Connections, Correl8, defineAdapter, Logger, ownerOf, Store } from 'correl8'
import { fakeFetch, MemoryElastic, TEST_SECRET } from 'correl8/testkit'
import { createApp } from '../app.js'
import { hashPassword } from '../auth.js'

process.env.TZ = 'Europe/Helsinki'

export const PASSWORD = 'correct horse battery'
const PASSWORD_HASH = await hashPassword(PASSWORD) // once: it is slow on purpose
export const SECRETS = {
  key: 'very-secret-key-1', clientSecret: 'client-secret-2', token: 'phone-token-3-long-enough',
  accessToken: 'access-token-4', refreshToken: 'refresh-token-5', watchKey: 'watch-key-6',
}

const indices = { demo: { demo: { value: 'long' } } }
const noImport = async () => {}

export function createAdapters() {
  const list = [
    defineAdapter({
      id: 'demo', title: 'Demo', description: 'For tests', indices, schedule: '15 * * * *', import: noImport,
      settings: {
        key: { label: 'API key', help: 'From the demo site', secret: true, required: true },
        unit: { type: 'select', label: 'Unit', options: ['kg', { value: 'lb', label: 'pounds' }], default: 'kg' },
        count: { type: 'number', label: 'Count' },
      },
    }),
    defineAdapter({ id: 'plain', title: 'Plain', indices, import: noImport }),
    defineAdapter({ id: 'windowed', title: 'Windowed', indices, window: { size: '1d', start: '30d' }, import: noImport }),
    defineAdapter({ id: 'calendar', title: 'Calendar', indices, schedule: '30 3 * * *', connection: { provider: 'fake', scopes: ['calendar'] }, import: noImport }),
    defineAdapter({ id: 'sheets', title: 'Sheets', indices, schedule: '0 5 * * *', connection: { provider: 'fake', scopes: ['sheets'] }, import: noImport }),
    defineAdapter({
      id: 'phone', title: 'Phone', kind: 'receiver', indices, staleAfter: '3d',
      async receive(ctx, { body }) {
        if (body.explode) throw new Error(`Broken by ${ctx.settings.token}`)
        await ctx.index('demo', [{ id: body.id, start: body.time, data: { demo: { value: 1 } } }])
        return { status: 200, body: { result: 'ok' } }
      },
    }),
  ]
  return new Map(list.map((adapter) => [adapter.id, adapter]))
}

const PROVIDERS = { fake: { title: 'Fake', authorizeUrl: 'https://fake.example/auth', tokenUrl: 'https://fake.example/token' } }
const KEYED = { keyed: { title: 'Keyed', tokenUrl: 'https://keyed.example/token', key: { help: 'Create one', authorization: (key) => `ApiKey ${key}` } } }

/** Stands in for the scheduler: remembers what it was asked. */
export function fakeScheduler() {
  const calls = []
  return {
    calls,
    running: new Set(),
    isRunning(id) { return this.running.has(id) },
    nextRun: () => new Date('2026-06-15T13:15:00+03:00'),
    refresh: (id) => { calls.push(['refresh', id]) },
    runNow: (id, period) => { calls.push(['runNow', id, period]) },
  }
}

export async function createWorld(t, { responses = [], url = 'http://correl8.example', redirectUri = `${url}/authcallback`, scheduler = fakeScheduler(), extraAdapters = [], ...options } = {}) {
  const clock = { time: Date.parse('2026-06-15T12:00:00+03:00') }
  const now = () => clock.time
  const lines = []
  const log = new Logger({ level: 'debug', write: (level, line) => lines.push(`${level} ${line}`) })
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now })
  const source = fakeFetch(responses)
  const connections = new Connections({ store, providers: { ...PROVIDERS, ...KEYED }, redirectUri, fetch: source.fetch, log, delay: 1 })
  const elastic = new MemoryElastic()
  const correl8 = new Correl8({ base: 'test', client: elastic, retryDelay: 1 })
  const adapters = createAdapters()
  for (const adapter of extraAdapters) adapters.set(adapter.id, adapter)
  const user = store.saveUser({ name: 'Samuel', password: PASSWORD_HASH })
  const app = createApp({ adapters, store, correl8, connections, log, url, scheduler, now, ...options })
  const server = await new Promise((resolve) => {
    const s = app.listen(0, '127.0.0.1', () => resolve(s))
  })
  const { port } = server.address()
  const seen = [] // everything the server has said, with headers

  // node:http and not fetch: that wouldn't let a test choose the Host
  async function request(method, path, { body, raw, headers = {}, cookie } = {}) {
    const text = raw ?? (body === undefined ? undefined : JSON.stringify(body))
    const response = await new Promise((resolve, reject) => {
      const outgoing = http.request({
        host: '127.0.0.1', port, method, path, agent: false,
        headers: { ...(text !== undefined && { 'content-type': 'application/json', 'content-length': Buffer.byteLength(text) }), ...(cookie && { cookie }), ...headers },
      }, resolve)
      outgoing.on('error', reject)
      outgoing.end(text)
    })
    const chunks = await response.toArray()
    const answer = Buffer.concat(chunks).toString()
    seen.push({ request: `${method} ${path}`, text: `${JSON.stringify(response.headers)}\n${answer}` })
    const isJson = response.headers['content-type']?.startsWith('application/json')
    return { status: response.statusCode, headers: response.headers, text: answer, body: isJson ? JSON.parse(answer) : undefined }
  }

  const world = {
    adapters, clock, connections, elastic, lines, log, now, port, request, requests: source.requests, scheduler, seen, store, user,

    login: (name = 'Samuel', password = PASSWORD, headers = {}) =>
      request('POST', '/api/login', { body: { name, password }, headers: { 'x-correl8': '1', ...headers } }),

    /** A function that makes requests in a new session. Without a login, which takes long on purpose. */
    signIn() {
      const token = crypto.randomBytes(32).toString('base64url')
      store.saveSession(crypto.createHash('sha256').update(token).digest('hex'), user.id)
      return world.session(`${url.startsWith('https') ? '__Host-' : ''}correl8=${token}`)
    },

    session(cookie) {
      const call = (method, path, body) => request(method, path, { body, cookie, headers: { 'x-correl8': '1' } })
      call.cookie = cookie
      return call
    },

    /** Gives everything its secrets. */
    fillIn() {
      store.saveSettings('demo', { key: SECRETS.key }, adapters.get('demo').settings)
      store.saveSettings('phone', { token: SECRETS.token }, adapters.get('phone').settings)
      store.saveSettings(ownerOf('fake'), { clientId: 'my-client', clientSecret: SECRETS.clientSecret }, CLIENT_SETTINGS)
      store.saveTokens('fake', { accessToken: SECRETS.accessToken, refreshToken: SECRETS.refreshToken, scopes: ['calendar'] })
    },
  }

  t.after(async () => {
    server.closeAllConnections()
    await new Promise((resolve) => { server.close(resolve) })
    store.close()
    // Whatever a test was about: no answer may hold a secret, and neither may the log
    for (const secret of [...Object.values(SECRETS), PASSWORD, TEST_SECRET]) {
      for (const { request: asked, text } of seen) assert.ok(!text.includes(secret), `The answer to ${asked} holds a secret`)
      assert.ok(!lines.some((line) => line.includes(secret)), 'The log holds a secret')
    }
  })
  return world
}
