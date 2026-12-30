import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BusyError, CLIENT_SETTINGS, ConnectError, Connections, KEY_SETTINGS, Logger, ownerOf, SettingsError, Store } from '../src/index.js'
import { fakeFetch, TEST_SECRET } from '../src/testkit.js'

const PROVIDERS = {
  plain: { title: 'Plain', authorizeUrl: 'https://plain.example/auth', tokenUrl: 'https://plain.example/token', authorizeParams: { access_type: 'offline' } },
  odd: {
    title: 'Odd', authorizeUrl: 'https://odd.example/auth', tokenUrl: 'https://odd.example/token', scopeSeparator: ',',
    tokenParams: { action: 'requesttoken' },
    readTokens: (answer) => (answer.status === 0 ? { body: answer.body } : { error: `status ${answer.status}` }),
    isRevoked: (answer) => answer.status === 401,
  },
  basic: { title: 'Basic', authorizeUrl: 'https://basic.example/auth', tokenUrl: 'https://basic.example/token', clientAuth: 'basic' },
  keyed: { title: 'Keyed', tokenUrl: 'https://keyed.example/token', key: { help: 'Create one', authorization: (key) => `ApiKey ${key}` } },
}
const HOUR = 3600e3

function setup(responses = [], provider = 'plain') {
  const clock = { time: Date.parse('2026-06-15T09:00:00Z') }
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now: () => clock.time })
  store.saveSettings(ownerOf(provider), { clientId: 'my-client', clientSecret: 'client-secret' }, CLIENT_SETTINGS)
  const source = fakeFetch(responses)
  const lines = []
  const log = new Logger({ level: 'debug', write: (_, line) => lines.push(line) })
  const connections = new Connections({ store, providers: PROVIDERS, redirectUri: 'https://me.example/authcallback', fetch: source.fetch, log })
  return { clock, store, connections, requests: source.requests, log, lines }
}
const signIn = async ({ connections }, provider, scopes = ['read']) => {
  const { searchParams } = new URL(connections.authorizeUrl(provider, scopes, '/#/demo'))
  return connections.handleCallback(`/authcallback?code=the-code&state=${searchParams.get('state')}`)
}

test('sign-in from the first address to the saved tokens', async () => {
  const world = setup([{ url: 'https://plain.example/token', body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 3600 } }])
  assert.deepEqual(world.connections.status('plain'), { title: 'Plain', signIn: true, configured: true, connected: false, refused: false, scopes: [] })
  const url = new URL(world.connections.authorizeUrl('plain', ['read', 'write']))
  assert.equal(url.searchParams.get('scope'), 'read write')
  assert.equal(url.searchParams.get('redirect_uri'), 'https://me.example/authcallback')
  assert.equal(url.searchParams.get('access_type'), 'offline')
  assert.deepEqual(await signIn(world, 'plain'), { provider: 'plain', returnTo: '/#/demo' })
  assert.deepEqual(world.requests[0].form, {
    grant_type: 'authorization_code', code: 'the-code', redirect_uri: 'https://me.example/authcallback',
    client_id: 'my-client', client_secret: 'client-secret',
  })
  assert.equal(await world.connections.accessToken('plain', ['read']), 'access-1')
  assert.equal(world.connections.status('plain', ['read']).connected, true)
  assert.equal(world.connections.status('plain', ['more']).connected, false)
})

test('a sign-in that nobody started is refused, and so is a second use', async () => {
  const world = setup([{ url: 'https://plain.example/token', body: { access_token: 'a-token', refresh_token: 'r-token' } }])
  await assert.rejects(world.connections.handleCallback('/authcallback?code=x&state=made-up'), ConnectError)
  assert.equal(world.requests.length, 0)
  const state = new URL(world.connections.authorizeUrl('plain', [])).searchParams.get('state')
  await world.connections.handleCallback(`/authcallback?code=x&state=${state}`)
  await assert.rejects(world.connections.handleCallback(`/authcallback?code=x&state=${state}`), /unknown or too old/)
})

test('a user who says no gets the reason', async () => {
  const world = setup()
  const state = new URL(world.connections.authorizeUrl('plain', [])).searchParams.get('state')
  await assert.rejects(world.connections.handleCallback(`/authcallback?error=access_denied&state=${state}`), /Plain refused the sign-in: access_denied/)
})

test('a new permission is asked for together with the earlier ones', async () => {
  const world = setup([{ url: 'https://plain.example/token', body: { access_token: 'a-token', refresh_token: 'r-token' } }])
  await signIn(world, 'plain', ['calendar'])
  const url = new URL(world.connections.authorizeUrl('plain', ['sheets']))
  assert.equal(url.searchParams.get('scope'), 'calendar sheets')
  await assert.rejects(world.connections.accessToken('plain', ['sheets']), /connected again to allow sheets/)
})

test('a permission that the user unticked is not assumed', async () => {
  const world = setup([{ url: 'https://plain.example/token', body: { access_token: 'a-token', refresh_token: 'r-token', scope: 'calendar' } }])
  await signIn(world, 'plain', ['calendar', 'sheets'])
  assert.deepEqual(world.connections.status('plain').scopes, ['calendar'])
})

test('a token is refreshed before it ends, and the rotated refresh token is kept', async () => {
  let n = 0
  const world = setup([{ url: 'https://plain.example/token', body: () => ({ access_token: `access-${++n}`, refresh_token: `refresh-${n}`, expires_in: 3600 }) }])
  await signIn(world, 'plain')
  world.clock.time += HOUR / 2
  assert.equal(await world.connections.accessToken('plain'), 'access-1')
  world.clock.time += HOUR / 2 - 60e3
  assert.equal(await world.connections.accessToken('plain'), 'access-2')
  assert.equal(world.requests[1].form.refresh_token, 'refresh-1')
  assert.equal(world.store.tokens('plain').refreshToken, 'refresh-2')
  assert.deepEqual(world.store.tokens('plain').scopes, ['read'])
})

test('a refresh token that isn\'t sent again is kept', async () => {
  let n = 0
  const world = setup([{ url: 'https://plain.example/token', body: () => ({ access_token: `access-${++n}`, expires_in: 60, ...(n === 1 && { refresh_token: 'the-only-one' }) }) }])
  await signIn(world, 'plain')
  assert.equal(await world.connections.accessToken('plain'), 'access-2')
  assert.equal(world.store.tokens('plain').refreshToken, 'the-only-one')
})

test('two processes that need a new token make one request', async () => {
  let n = 0
  const world = setup([{ url: 'https://plain.example/token', body: async () => { await new Promise((r) => setTimeout(r, 50)); return { access_token: `access-${++n}`, refresh_token: `refresh-${n}`, expires_in: 3600 } } }])
  await signIn(world, 'plain')
  world.clock.time += 2 * HOUR
  const other = new Connections({ store: world.store, providers: PROVIDERS, redirectUri: 'https://me.example/authcallback', fetch: () => assert.fail('asked twice') })
  const first = world.connections.accessToken('plain')
  await new Promise((r) => setTimeout(r, 10))
  assert.deepEqual(await Promise.all([first, other.accessToken('plain')]), ['access-2', 'access-2'])
  assert.equal(world.requests.length, 2)
})

test('a token the source refused is replaced although it hasn\'t expired', async () => {
  let n = 0
  const world = setup([{ url: 'https://plain.example/token', body: () => ({ access_token: `access-${++n}`, refresh_token: 'refresh-x', expires_in: 3600 }) }])
  await signIn(world, 'plain')
  assert.equal(await world.connections.accessToken('plain', [], { rejected: 'access-1' }), 'access-2')
  assert.equal(await world.connections.accessToken('plain', [], { rejected: 'access-1' }), 'access-2')
})

test('a revoked sign-in says to connect again; a passing fault doesn\'t', async () => {
  const world = setup([
    { url: 'https://plain.example/token', body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 60 }, times: 1 },
    { url: 'https://plain.example/token', status: 503, body: { error: 'temporarily_unavailable' }, times: 1 },
    { url: 'https://plain.example/token', status: 400, body: { error: 'invalid_grant' } },
  ])
  await signIn(world, 'plain')
  await assert.rejects(world.connections.accessToken('plain'), (e) => !(e instanceof ConnectError) && /temporarily_unavailable/.test(e.message))
  assert.equal(world.store.tokens('plain').refreshToken, 'refresh-1')
  assert.equal(world.connections.status('plain').refused, false)
  await assert.rejects(world.connections.accessToken('plain'), (e) => e instanceof ConnectError && /Connect it again/.test(e.message))
  assert.equal(world.store.isLocked('refresh/plain'), false)
  assert.deepEqual([world.connections.status('plain').refused, world.connections.status('plain').connected], [true, false])
})

test('a refused sign-in is forgotten when it works again, and by a new sign-in', async () => {
  let n = 0
  const good = () => ({ access_token: `access-${++n}`, refresh_token: `refresh-${n}`, expires_in: 60 })
  const world = setup([
    { url: 'https://plain.example/token', body: good, times: 1 },
    { url: 'https://plain.example/token', status: 400, body: { error: 'invalid_grant' }, times: 1 },
    { url: 'https://plain.example/token', body: good },
  ])
  await signIn(world, 'plain')
  await assert.rejects(world.connections.accessToken('plain'), ConnectError)
  assert.equal(world.connections.status('plain').refused, true)
  assert.equal(await world.connections.accessToken('plain'), 'access-2')
  assert.deepEqual([world.connections.status('plain').refused, world.connections.status('plain').connected], [false, true])
  world.store.saveTokens('plain', { ...world.store.tokens('plain'), refused: true })
  await signIn(world, 'plain')
  assert.equal(world.connections.status('plain').refused, false)
})

/** Signed in, and a refresh is under way that ends with answer(). */
async function refreshing() {
  let answer
  const world = setup([
    { url: 'https://plain.example/token', body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 60 }, times: 1 },
    { url: 'https://plain.example/token', times: 1, body: () => new Promise((resolve) => { answer = () => resolve({ access_token: 'access-2', refresh_token: 'refresh-2', expires_in: 3600 }) }) },
    { url: 'https://plain.example/token', body: { access_token: 'access-new', refresh_token: 'refresh-new', expires_in: 3600 } },
  ])
  await signIn(world, 'plain')
  const token = world.connections.accessToken('plain')
  while (!answer) await new Promise((resolve) => setImmediate(resolve))
  return { world, token, answer }
}

test('settled() waits for tokens that are on their way', async () => {
  const { world, answer } = await refreshing()
  let settled = false
  const waiting = world.connections.settled().then(() => { settled = true })
  await new Promise((resolve) => setTimeout(resolve, 20))
  assert.equal(settled, false)
  answer()
  await waiting
  assert.equal(world.store.tokens('plain').refreshToken, 'refresh-2')
})

test('a refresh that ends late undoes neither a disconnection nor a new sign-in', async () => {
  const first = await refreshing()
  const gone = first.world.connections.disconnect('plain')
  first.answer()
  await Promise.all([gone, first.token])
  assert.equal(first.world.store.tokens('plain'), undefined)

  const second = await refreshing()
  const again = signIn(second.world, 'plain')
  await new Promise((resolve) => setTimeout(resolve, 20))
  second.answer()
  await Promise.all([again, second.token])
  assert.equal(second.world.store.tokens('plain').refreshToken, 'refresh-new')
})

test('a provider with its own format', async () => {
  const world = setup([
    { url: 'https://odd.example/token', body: { status: 0, body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 60, scope: 'a,b' } }, times: 1 },
    { url: 'https://odd.example/token', body: { status: 401 } },
  ], 'odd')
  assert.equal(new URL(world.connections.authorizeUrl('odd', ['a', 'b'])).searchParams.get('scope'), 'a,b')
  await signIn(world, 'odd', ['a', 'b'])
  assert.equal(world.requests[0].form.action, 'requesttoken')
  assert.deepEqual(world.store.tokens('odd').scopes, ['a', 'b'])
  await assert.rejects(world.connections.accessToken('odd'), ConnectError)
})

test('a provider that wants the client in the header', async () => {
  const world = setup([{ url: 'https://basic.example/token', body: { access_token: 'access-1' } }], 'basic')
  await signIn(world, 'basic')
  assert.equal(world.requests[0].headers.get('authorization'), `Basic ${btoa('my-client:client-secret')}`)
  assert.equal('client_secret' in world.requests[0].form, false)
})

test('without a client id, a sign-in can\'t start', () => {
  const { connections } = setup()
  assert.throws(() => connections.authorizeUrl('odd', []), SettingsError)
  assert.equal(connections.status('odd').configured, false)
  assert.throws(() => connections.authorizeUrl('nobody', []), /Unknown connection/)
})

test('tokens and client secrets are hidden in the log', async () => {
  const world = setup([{ url: 'https://plain.example/token', body: { access_token: 'access-1', refresh_token: 'refresh-1' } }])
  await signIn(world, 'plain')
  world.log.info('access-1 refresh-1 client-secret my-client')
  assert.equal(world.lines.at(-1), '[hidden] [hidden] [hidden] my-client')
})

/** A token as Garmin sends it: nothing but a JWT, in plain text. */
const jwt = (name, exp) => `head.${Buffer.from(JSON.stringify({ name, exp })).toString('base64url')}.sign`

function setupKey(responses, key = 'key-one') {
  const world = setup(responses)
  const giveKey = (value) => world.store.saveSettings(ownerOf('keyed'), { key: value }, KEY_SETTINGS)
  if (key) giveKey(key)
  const status = () => { const { configured, connected, refused } = world.connections.status('keyed'); return { configured, connected, refused } }
  return { ...world, giveKey, status, url: 'https://keyed.example/token' }
}

test('a key is changed into a token, which is used until it ends', async () => {
  const start = Date.parse('2026-06-15T09:00:00Z') / 1000
  let n = 0
  const world = setupKey([{ url: 'https://keyed.example/token', method: 'POST', body: () => `${jwt(++n, start + n * 24 * 3600)}\n` }])
  assert.deepEqual(world.connections.status('keyed'), { title: 'Keyed', signIn: false, configured: true, connected: true, refused: false, scopes: [] })
  const first = await world.connections.accessToken('keyed')
  assert.equal(first, jwt(1, start + 24 * 3600))
  assert.equal(world.requests[0].headers.get('authorization'), 'ApiKey key-one')
  world.clock.time += 23 * HOUR
  assert.equal(await world.connections.accessToken('keyed'), first)
  assert.equal(world.requests.length, 1)
  world.clock.time += HOUR - 60e3
  const second = await world.connections.accessToken('keyed')
  assert.notEqual(second, first)
  // and when the source refuses it early
  assert.notEqual(await world.connections.accessToken('keyed', [], { rejected: second }), second)
  assert.equal(world.requests.length, 3)
  world.log.info(`key-one ${second}`)
  assert.equal(world.lines.at(-1), '[hidden] [hidden]')
})

test('a key that is refused says so until there is another', async () => {
  const world = setupKey([
    { url: 'https://keyed.example/token', status: 401, body: { message: 'quotes key-one' }, times: 1 },
    { url: 'https://keyed.example/token', body: jwt('good', 4e9) },
  ])
  await assert.rejects(world.connections.accessToken('keyed'), (e) => e instanceof ConnectError && /Create a new one/.test(e.message) && !e.message.includes('key-one'))
  assert.deepEqual(world.status(), { configured: true, connected: false, refused: true })
  world.giveKey('key-two')
  assert.deepEqual(world.status(), { configured: true, connected: true, refused: false })
  assert.equal(await world.connections.accessToken('keyed'), jwt('good', 4e9))
  assert.equal(world.requests[1].headers.get('authorization'), 'ApiKey key-two')
})

test('a token of an earlier key is not used', async () => {
  const world = setupKey([{ url: 'https://keyed.example/token', body: ({ headers }) => jwt(headers.get('authorization'), 4e9) }])
  const first = await world.connections.accessToken('keyed')
  world.giveKey('key-two')
  assert.notEqual(await world.connections.accessToken('keyed'), first)
})

test('a passing fault, or an answer without a token, doesn\'t condemn the key', async () => {
  const world = setupKey([
    { url: 'https://keyed.example/token', status: 503, body: 'busy key-one', times: 1 },
    { url: 'https://keyed.example/token', body: '<html>maintenance</html>' },
  ])
  for (const reason of [/status 503$/, /sent no access token$/]) {
    await assert.rejects(world.connections.accessToken('keyed'), (e) => !(e instanceof ConnectError) && reason.test(e.message))
    assert.equal(world.status().refused, false)
  }
})

test('too many requests for tokens condemn neither the key nor the sign-in', async () => {
  const busy = (url) => ({ url, status: 429, headers: { 'retry-after': '600' }, body: {}, times: 1 })
  const isBusy = (error) => error instanceof BusyError && error.retryAfter === 600e3
  const keyed = setupKey([busy('https://keyed.example/token'), { url: 'https://keyed.example/token', body: jwt('good', 4e9) }])
  await assert.rejects(keyed.connections.accessToken('keyed'), isBusy)
  assert.equal(keyed.connections.status('keyed').refused, false)
  assert.equal(await keyed.connections.accessToken('keyed'), jwt('good', 4e9))

  const url = 'https://plain.example/token'
  const world = setup([{ url, body: { access_token: 'access-1', refresh_token: 'refresh-1', expires_in: 3600 }, times: 1 }, busy(url), { url, body: { access_token: 'access-2' } }])
  await signIn(world, 'plain')
  world.clock.time += 2 * HOUR
  await assert.rejects(world.connections.accessToken('plain'), isBusy)
  assert.equal(world.connections.status('plain').refused, false)
  assert.equal(await world.connections.accessToken('plain'), 'access-2')
})

test('disconnecting forgets the key; without one there is no token and never a sign-in', async () => {
  const world = setupKey([{ url: 'https://keyed.example/token', body: jwt('good', 4e9) }])
  await world.connections.accessToken('keyed')
  assert.throws(() => world.connections.authorizeUrl('keyed', []), /has no sign-in/)
  await world.connections.disconnect('keyed')
  assert.deepEqual(world.store.settings(ownerOf('keyed')), {})
  assert.equal(world.store.tokens('keyed'), undefined)
  assert.deepEqual(world.status(), { configured: false, connected: false, refused: false })
  await assert.rejects(world.connections.accessToken('keyed'), /API key is missing/)
})
