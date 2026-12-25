import assert from 'node:assert/strict'
import { test } from 'node:test'
import { CLIENT_SETTINGS, ConnectError, Connections, Logger, ownerOf, SettingsError, Store } from '../src/index.js'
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
  assert.deepEqual(world.connections.status('plain'), { title: 'Plain', configured: true, connected: false, scopes: [] })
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
  await assert.rejects(world.connections.accessToken('plain'), (e) => e instanceof ConnectError && /Connect it again/.test(e.message))
  assert.equal(world.store.isLocked('refresh/plain'), false)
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
