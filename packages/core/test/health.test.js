import assert from 'node:assert/strict'
import crypto from 'node:crypto'
import { test } from 'node:test'
import { CLIENT_SETTINGS, Connections, defineAdapter, describeAdapter, HEALTH, KEY_SETTINGS, ownerOf, Store } from '../src/index.js'
import { TEST_SECRET } from '../src/testkit.js'

const DAY = 86400e3
const PROVIDERS = {
  plain: { title: 'Plain', authorizeUrl: 'https://plain.example/auth', tokenUrl: 'https://plain.example/token' },
  keyed: { title: 'Keyed', tokenUrl: 'https://keyed.example/token', key: { authorization: (key) => key } },
}

function setup(overrides = {}) {
  const clock = { time: Date.parse('2026-06-15T09:00:00Z') }
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => clock.time })
  const connections = new Connections({ store, providers: PROVIDERS, redirectUri: 'https://me.example/authcallback' })
  const adapter = defineAdapter({
    id: 'demo', title: 'Demo', schedule: '5 * * * *', staleAfter: '3d', window: { size: '1d', start: '30d' },
    settings: { user: { label: 'User', required: true } }, indices: { demo: { demo: { n: 'long' } } }, import() {}, ...overrides,
  })
  const finish = (result) => { clock.time += 1000; store.finishRun(store.startRun('demo', 'schedule'), result) }
  const describe = () => {
    const answer = describeAdapter(adapter, { store, connections }, clock.time)
    assert.ok(HEALTH.includes(answer.health))
    return answer
  }
  const health = () => { const { health: state, message } = describe(); return [state, message] }
  return { clock, store, describe, health, finish, configure: () => store.saveSettings('demo', { user: 'me' }, { user: {} }) }
}

test('from missing settings to a working adapter', () => {
  const { store, health, describe, configure, finish } = setup()
  assert.equal(health()[0], 'unconfigured')
  assert.match(health()[1], /User/)
  assert.equal(describe().cron, '5 * * * *') // the adapter's own suggestion
  configure()
  assert.deepEqual(health(), ['paused', ''])
  store.saveSchedule('demo', { cron: '7 * * * *', enabled: true })
  assert.deepEqual(health(), ['ok', '']) // nothing has run yet, and nothing is wrong
  finish({ status: 'ok' })
  assert.deepEqual(health(), ['ok', ''])
  assert.equal(describe().cron, '7 * * * *')
})

test('a failure shows its first line, and stays while the next run is going', () => {
  const { store, health, describe, configure, finish } = setup()
  configure()
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: true })
  finish({ status: 'partial', error: 'one period failed\n  at somewhere' })
  assert.deepEqual(health(), ['failing', 'one period failed'])
  store.startRun('demo', 'manual')
  assert.deepEqual(health(), ['failing', 'one period failed'])
  assert.equal(describe().running, false) // no lock: that process is dead
  store.lock('run/demo', 60_000)
  assert.equal(describe().running, true)
  finish({ status: 'ok' })
  assert.deepEqual(health(), ['ok', ''])
})

test('stale: runs go well, but nothing new comes', () => {
  const { clock, store, health, configure, finish } = setup()
  configure()
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: true })
  store.noteEvent('demo', new Date(clock.time))
  clock.time += 3 * DAY
  assert.equal(health()[0], 'ok')
  clock.time += 1.5 * DAY
  assert.deepEqual(health(), ['stale', 'Nothing new for 4 days'])
  finish({ status: 'failed', error: 'down' })
  assert.deepEqual(health(), ['failing', 'down']) // the failure explains the silence
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: false })
  assert.deepEqual(health(), ['paused', ''])
})

test('an adapter that never got anything is stale too, counted from its first run', () => {
  const { clock, store, health, configure, finish } = setup()
  configure()
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: true })
  clock.time += 100 * DAY
  finish({ status: 'ok' })
  assert.deepEqual(health(), ['ok', ''])
  clock.time += 5 * DAY
  finish({ status: 'ok' })
  assert.deepEqual(health(), ['stale', 'Nothing has come in 5 days'])
})

test('staleAfter: null means that silence is normal', () => {
  const { clock, store, health, configure } = setup({ staleAfter: null })
  configure()
  store.saveSchedule('demo', { cron: '5 * * * *', enabled: true })
  store.noteEvent('demo', new Date(clock.time))
  clock.time += 400 * DAY
  assert.deepEqual(health(), ['ok', ''])
})

test('a receiver is never paused, so its silence is noticed', () => {
  const { clock, store, health, describe } = setup({
    kind: 'receiver', schedule: undefined, window: undefined, import: undefined, receive() {},
  })
  assert.equal(health()[0], 'unconfigured') // every receiver needs a token
  store.saveSettings('demo', { user: 'me', token: 'a-long-enough-token-for-a-phone' }, { user: {}, token: { secret: true } })
  assert.deepEqual(health(), ['ok', ''])
  assert.equal(describe().enabled, true)
  store.noteEvent('demo', new Date(clock.time))
  clock.time += 5 * DAY
  assert.deepEqual(health(), ['stale', 'Nothing new for 5 days'])
})

test('sign-in: first the client, then the connection, then the scopes', () => {
  const { store, health } = setup({ settings: {}, connection: { provider: 'plain', scopes: ['read'] } })
  assert.deepEqual(health(), ['unconfigured', 'Plain: the client ID and secret are missing'])
  store.saveSettings(ownerOf('plain'), { clientId: 'c', clientSecret: 's' }, CLIENT_SETTINGS)
  assert.deepEqual(health(), ['unconfigured', 'Not connected to Plain'])
  store.saveTokens('plain', { accessToken: 'a', refreshToken: 'r', scopes: ['other'] })
  assert.equal(health()[0], 'unconfigured')
  store.saveTokens('plain', { accessToken: 'a', refreshToken: 'r', scopes: ['read', 'other'] })
  assert.deepEqual(health(), ['paused', ''])
  store.saveTokens('plain', { ...store.tokens('plain'), refused: true })
  assert.deepEqual(health(), ['unconfigured', 'Plain no longer accepts the sign-in. Connect it again.'])
})

test('a key instead of a sign-in', () => {
  const { store, health } = setup({ settings: {}, connection: { provider: 'keyed', scopes: [] } })
  assert.deepEqual(health(), ['unconfigured', 'Keyed: the API key is missing'])
  store.saveSettings(ownerOf('keyed'), { key: 'k' }, KEY_SETTINGS)
  assert.deepEqual(health(), ['paused', ''])
  store.saveTokens('keyed', { keyHash: crypto.createHash('sha256').update('k').digest('hex'), refused: true })
  assert.deepEqual(health(), ['unconfigured', "Keyed doesn't accept the API key. Create a new one."])
})
