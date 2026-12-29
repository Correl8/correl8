import assert from 'node:assert/strict'
import { test } from 'node:test'
import { CipherError, defineAdapter, LockedError } from 'correl8'
import { createWorld, SECRETS } from './helpers.js'

test('the list of adapters', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  world.store.saveSchedule('demo', { enabled: true })
  world.store.noteEvent('demo', new Date('2026-06-15T08:00:00Z'))
  const run = world.store.startRun('demo', 'schedule')
  world.store.finishRun(run, { status: 'ok', indexed: 3, windows: 1 })

  const { body } = await world.signIn()('GET', '/api/adapters')
  assert.deepEqual(body.map(({ id, health }) => [id, health]), [
    ['demo', 'ok'], ['plain', 'paused'], ['windowed', 'paused'], ['calendar', 'paused'], ['sheets', 'unconfigured'], ['phone', 'ok'],
  ])
  assert.deepEqual(body[0], {
    id: 'demo', title: 'Demo', description: 'For tests', kind: 'import', health: 'ok', message: '', enabled: true,
    cron: '15 * * * *', nextRun: '2026-06-15T10:15:00.000Z', newestEvent: '2026-06-15T08:00:00.000Z', running: false,
    lastRun: { id: run, trigger: 'schedule', started: '2026-06-15T09:00:00.000Z', finished: '2026-06-15T09:00:00.000Z', status: 'ok', indexed: 3, windows: 1 },
  })
  const calendar = body[3]
  assert.equal(calendar.nextRun, null, 'paused')
  assert.equal(calendar.newestEvent, null)
  assert.equal(calendar.lastRun, null)
})

test('the details of an adapter', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  const before = (await call('GET', '/api/adapters/demo')).body
  assert.equal(before.settings[0].set, false)
  assert.equal(before.health, 'unconfigured')
  world.fillIn()
  const { body } = await call('GET', '/api/adapters/demo')
  assert.deepEqual(body.settings, [
    { name: 'key', type: 'string', label: 'API key', help: 'From the demo site', required: true, secret: true, set: true },
    { name: 'unit', type: 'select', label: 'Unit', required: false, secret: false, options: [{ value: 'kg', label: 'kg' }, { value: 'lb', label: 'pounds' }], value: 'kg', default: 'kg' },
    { name: 'count', type: 'number', label: 'Count', required: false, secret: false, value: null },
  ])
  assert.equal(body.connection, null)
  assert.equal(body.suggestedCron, '15 * * * *')
  assert.ok(!('receiveUrl' in body))

  assert.deepEqual((await call('GET', '/api/adapters/calendar')).body.connection, { provider: 'fake', title: 'Fake', signIn: true, configured: true, connected: true, refused: false })
  assert.equal(body.periods, false)
  assert.equal((await call('GET', '/api/adapters/sheets')).body.connection.connected, false, 'its permission is missing')
  for (const id of ['nothing', 'constructor', '__proto__']) assert.equal((await call('GET', `/api/adapters/${id}`)).status, 404)
})

test('a receiver is always on and has no schedule', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  assert.equal((await call('GET', '/api/adapters/phone')).body.health, 'unconfigured')
  const { body } = await call('PUT', '/api/adapters/phone/settings', { token: SECRETS.token })
  assert.equal(body.health, 'ok')
  assert.equal(body.enabled, true)
  assert.equal(body.cron, null)
  assert.equal(body.nextRun, null)
  assert.equal(body.receiveUrl, 'http://correl8.example/receive/phone')
  for (const schedule of [{ cron: '15 * * * *', enabled: true }, { enabled: true }, { enabled: false }]) {
    const answer = await call('PUT', '/api/adapters/phone/schedule', schedule)
    assert.equal(answer.status, 400)
    assert.ok(answer.body.error)
  }
  assert.equal((await call('POST', '/api/adapters/phone/runs', {})).status, 400)
  assert.equal((await call('GET', '/api/adapters')).body.find(({ id }) => id === 'phone').enabled, true)
})

test('settings are checked and saved, and secrets go only in', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  const save = (values) => call('PUT', '/api/adapters/demo/settings', values)
  const saved = await save({ key: SECRETS.key, count: '5', unit: 'lb' })
  assert.equal(saved.status, 200)
  assert.deepEqual(saved.body.settings.map((s) => s.value ?? s.set), [true, 'lb', 5])
  assert.deepEqual(world.store.settings('demo'), { key: SECRETS.key, count: 5, unit: 'lb' })
  assert.deepEqual(world.scheduler.calls, [['refresh', 'demo']])

  const wrong = await save({ count: 'many', unit: 'stone', other: 1, constructor: 'x', key: 'not saved' })
  assert.equal(wrong.status, 400)
  assert.deepEqual(Object.keys(wrong.body.fields).sort(), ['constructor', 'count', 'other', 'unit'])
  assert.equal(world.store.settings('demo').key, SECRETS.key)

  await save({ count: '' })
  assert.deepEqual(world.store.settings('demo'), { key: SECRETS.key, unit: 'lb' })
  assert.equal((await save({ key: null })).body.settings[0].set, false)
  assert.equal((await save([1])).status, 400)
  assert.equal((await call('PUT', '/api/adapters/nothing/settings', {})).status, 404)
})

test('a schedule is checked, and refused while something is missing', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  const save = (body, id = 'demo') => call('PUT', `/api/adapters/${id}/schedule`, body)
  const early = await save({ cron: '15 * * * *', enabled: true })
  assert.equal(early.status, 400)
  assert.match(early.body.error, /API key/)
  assert.equal((await save({ cron: '20 * * * *', enabled: false })).status, 200, 'it can be prepared')
  assert.match((await save({ enabled: true }, 'calendar')).body.error, /client ID/)

  world.fillIn()
  assert.match((await save({ enabled: true }, 'sheets')).body.error, /Not connected to Fake/)
  const saved = await save({ cron: ' 40 3 * * 1-5 ', enabled: true })
  assert.equal(saved.body.enabled, true)
  assert.equal(saved.body.cron, '40 3 * * 1-5')
  assert.deepEqual(world.scheduler.calls.at(-1), ['refresh', 'demo'])
  for (const cron of ['often', '61 * * * *', '* * * * * *', '@daily', '? * * * *', '0 0 30 2 *', '2027-01-01T00:00:00', 5]) {
    const answer = await save({ cron, enabled: true })
    assert.equal(answer.status, 400, String(cron))
    assert.ok(answer.body.fields.cron)
  }
  assert.equal((await save({ enabled: 'yes' })).status, 400)
  assert.equal(world.store.schedule('demo').cron, '40 3 * * 1-5')
  assert.equal((await save({ enabled: false })).body.cron, '40 3 * * 1-5', 'what is left out stays')
  assert.equal((await save({ cron: null, enabled: true })).body.cron, '15 * * * *', 'back to the suggested one')
  assert.ok((await save({ enabled: true }, 'plain')).body.fields.cron, 'nothing to suggest')
})

test('run now', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  const run = (body, id = 'demo') => call('POST', `/api/adapters/${id}/runs`, body)
  assert.match((await run({})).body.error, /API key/)
  world.fillIn()
  const answer = await run()
  assert.equal(answer.status, 202)
  assert.deepEqual(answer.body, { ok: true })
  assert.equal((await run({ from: '2026-01-31', to: '2026-02-28' }, 'windowed')).status, 202)
  assert.deepEqual(world.scheduler.calls, [
    ['runNow', 'demo', { from: undefined, to: undefined }],
    ['runNow', 'windowed', { from: '2026-01-31', to: '2026-02-28' }],
  ])
  const windowed = (body) => run(body, 'windowed')
  assert.ok((await run({ from: '2026-02-30' })).body.fields.from)
  assert.ok((await run({ from: '--trigger' })).body.fields.from)
  assert.ok((await run({ from: 20260101 })).body.fields.from)
  assert.ok((await run({ from: '2026-02-02', to: '2026-02-01' })).body.fields.to)
  assert.ok((await run({ to: '2026-02-01' })).body.fields.from)
  assert.match((await run({ from: '2026-01-31' })).body.error, /Demo has no periods/)
  assert.equal((await windowed({ again: true })).status, 400)
  assert.equal((await run({ again: 'yes' })).status, 400)
  assert.equal(world.scheduler.calls.length, 2)
  assert.equal((await run({ again: true })).status, 202)
  assert.deepEqual(world.scheduler.calls.at(-1), ['runNow', 'demo', { from: undefined, to: undefined, again: true }])

  world.scheduler.runNow = () => { throw new LockedError('demo') }
  const busy = await run({})
  assert.equal(busy.status, 409)
  assert.match(busy.body.error, /already running/)
})

test('the run history', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const call = world.signIn()
  const { store } = world
  store.finishRun(store.startRun('demo', 'schedule'), { status: 'ok', indexed: 2, windows: 1 })
  // The engine hides secrets, but an older run or another program may not have
  store.finishRun(store.startRun('demo', 'web'), { status: 'failed', error: `401 for ${SECRETS.key}\nand ${SECRETS.key}` })
  store.finishRun(store.startRun('calendar', 'web'), { status: 'failed', error: `${SECRETS.accessToken} ${SECRETS.refreshToken} ${SECRETS.clientSecret}` })
  const { body } = await call('GET', '/api/adapters/demo/runs')
  assert.deepEqual(body.map(({ status, error }) => [status, error]), [['failed', '401 for [hidden]\nand [hidden]'], ['ok', null]])
  assert.equal((await call('GET', '/api/adapters/calendar/runs')).body[0].error, '[hidden] [hidden] [hidden]')
  store.saveSchedule('demo', { enabled: true })
  store.saveSchedule('calendar', { enabled: true })
  const list = (await call('GET', '/api/adapters')).body
  assert.equal(list[0].message, '401 for [hidden]')
  assert.equal(list[3].message, '[hidden] [hidden] [hidden]')

  assert.equal((await call('GET', '/api/adapters/demo/runs?limit=1')).body.length, 1)
  for (const limit of ['0', '-1', 'all', '1.5']) assert.equal((await call('GET', `/api/adapters/demo/runs?limit=${limit}`)).status, 400)
  assert.equal((await call('GET', '/api/adapters/nothing/runs')).status, 404)
})

test('a run is running only while its process lives', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const call = world.signIn()
  const lock = world.store.lock('run/demo', 60e3)
  world.store.startRun('demo', 'manual')
  const alive = (await call('GET', '/api/adapters/demo')).body
  assert.equal(alive.running, true)
  assert.equal(alive.lastRun.status, 'running')
  assert.equal(alive.lastRun.finished, null)
  lock.release()
  assert.equal((await call('GET', '/api/adapters/demo')).body.lastRun.status, 'failed')
  const [run] = (await call('GET', '/api/adapters/demo/runs')).body
  assert.match(run.error, /process ended/)
  world.scheduler.running.add('plain')
  assert.equal((await call('GET', '/api/adapters/plain')).body.running, true, 'started, but no process yet')
})

test('a sign-in from the first click to the saved tokens', async (t) => {
  const world = await createWorld(t, {
    responses: [{ url: 'https://fake.example/token', body: { access_token: SECRETS.accessToken, refresh_token: SECRETS.refreshToken, expires_in: 3600, scope: 'calendar' } }],
  })
  const call = world.signIn()
  assert.deepEqual((await call('GET', '/api/connections')).body, [{
    provider: 'fake', title: 'Fake', signIn: true, configured: false, connected: false, refused: false, scopes: [],
    settings: [
      { name: 'clientId', type: 'string', label: 'Client ID', required: true, secret: false, value: null },
      { name: 'clientSecret', type: 'string', label: 'Client secret', required: true, secret: true, set: false },
    ],
    adapters: ['calendar', 'sheets'], redirectUri: 'http://correl8.example/authcallback',
  }])
  assert.match((await call('POST', '/api/connections/fake/signin', {})).body.error, /client ID and secret/)
  assert.ok((await call('PUT', '/api/connections/fake/settings', { other: 1 })).body.fields.other)
  const saved = (await call('PUT', '/api/connections/fake/settings', { clientId: 'my-client', clientSecret: SECRETS.clientSecret })).body
  assert.equal(saved.configured, true)
  assert.equal(saved.settings[0].value, 'my-client')
  assert.equal(saved.settings[1].set, true)

  const all = new URL((await call('POST', '/api/connections/fake/signin')).body.url)
  assert.equal(all.searchParams.get('scope'), 'calendar sheets')
  const { url } = (await call('POST', '/api/connections/fake/signin', { adapter: 'calendar' })).body
  const { searchParams, origin } = new URL(url)
  assert.equal(origin, 'https://fake.example')
  assert.equal(searchParams.get('scope'), 'calendar')
  for (const adapter of ['demo', 'nothing']) assert.equal((await call('POST', '/api/connections/fake/signin', { adapter })).status, 400)

  world.scheduler.calls.length = 0
  const back = await world.request('GET', `/authcallback?code=the-code&state=${searchParams.get('state')}`)
  assert.equal(back.status, 303)
  assert.equal(back.headers.location, '/#/connections?connected=fake')
  assert.deepEqual(world.scheduler.calls, [['refresh', 'calendar'], ['refresh', 'sheets']])
  assert.equal(world.requests[0].form.code, 'the-code')
  assert.equal(world.store.tokens('fake').accessToken, SECRETS.accessToken)
  const [connection] = (await call('GET', '/api/connections')).body
  assert.equal(connection.connected, true)
  assert.deepEqual(connection.scopes, ['calendar'])
  world.store.saveTokens('fake', { ...world.store.tokens('fake'), refused: true })
  const [withdrawn] = (await call('GET', '/api/connections')).body
  assert.deepEqual([withdrawn.connected, withdrawn.refused], [false, true])

  const gone = (await call('DELETE', '/api/connections/fake')).body
  assert.equal(gone.connected, false)
  assert.equal(world.store.tokens('fake'), undefined)
  for (const [method, path] of [['PUT', 'nothing/settings'], ['POST', 'nothing/signin'], ['DELETE', 'constructor']]) {
    assert.equal((await call(method, `/api/connections/${path}`, {})).status, 404)
  }
})

test('a key is tried when it is saved, and disconnecting forgets it', async (t) => {
  const token = `a.${Buffer.from('{"exp":4000000000}').toString('base64url')}.c`
  const world = await createWorld(t, {
    extraAdapters: [defineAdapter({ id: 'watch', title: 'Watch', indices: { watch: { n: 'long' } }, connection: { provider: 'keyed', scopes: [] }, import: async () => {} })],
    responses: [
      { url: 'https://keyed.example/token', status: 401, body: { message: SECRETS.watchKey }, times: 1 },
      { url: 'https://keyed.example/token', status: 503, body: SECRETS.watchKey, times: 1 },
      { url: 'https://keyed.example/token', body: token },
    ],
  })
  const call = world.signIn()
  const state = ({ configured, connected, refused }) => [configured, connected, refused]
  const save = async () => (await call('PUT', '/api/connections/keyed/settings', { key: SECRETS.watchKey })).body
  const before = (await call('GET', '/api/connections')).body.find(({ provider }) => provider === 'keyed')
  assert.equal(before.signIn, false)
  assert.deepEqual(before.settings, [{ name: 'key', type: 'string', label: 'API key', help: 'Create one', required: true, secret: true, set: false }])
  assert.deepEqual(state(before), [false, false, false])
  assert.deepEqual(state(await save()), [true, false, true])
  assert.match((await call('GET', '/api/adapters/watch')).body.message, /doesn't accept the API key/)
  // the service is down: that says nothing about the key
  await call('DELETE', '/api/connections/keyed')
  assert.deepEqual(state(await save()), [true, true, false])
  assert.deepEqual(state(await save()), [true, true, false])
  assert.equal(world.store.tokens('keyed').accessToken, token)
  assert.match((await call('POST', '/api/connections/keyed/signin', {})).body.error, /has no sign-in/)
  assert.ok((await call('PUT', '/api/connections/keyed/settings', { clientId: 'x' })).body.fields.clientId)
  assert.deepEqual(state((await call('DELETE', '/api/connections/keyed')).body), [false, false, false])
  assert.deepEqual(world.store.settings('@keyed'), {})
})

test('a sign-in that fails tells why, without secrets', async (t) => {
  const world = await createWorld(t, {
    responses: [{ url: 'https://fake.example/token', status: 400, body: { error: 'invalid_client', error_description: `no ${SECRETS.clientSecret} here` } }],
  })
  world.fillIn()
  const reason = async (query) => {
    const { headers } = await world.request('GET', `/authcallback?${query}`)
    assert.match(headers.location, /^\/#\/connections\?error=/)
    return decodeURIComponent(headers.location.split('error=')[1])
  }
  const state = () => new URL(world.connections.authorizeUrl('fake', ['calendar'])).searchParams.get('state')
  assert.match(await reason('code=x&state=made-up'), /unknown or too old/)
  assert.match(await reason(''), /unknown or too old/)
  assert.equal(await reason(`error=access_denied&state=${state()}`), 'Fake refused the sign-in: access_denied')
  assert.equal(await reason(`code=x&state=${state()}`), 'Fake refused the sign-in request: invalid_client: no [hidden] here')
})

test('the browser comes home when providers know another address', async (t) => {
  const world = await createWorld(t, { url: 'https://new.example', redirectUri: 'https://old.example/authcallback' })
  const { headers } = await world.request('GET', '/authcallback')
  assert.match(headers.location, /^https:\/\/new\.example\/#\/connections\?error=/)
})

test('secrets saved with another key can be given again', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const read = world.store.settings.bind(world.store)
  world.store.settings = (owner) => {
    if (owner === 'demo' || owner === '@fake') throw new CipherError("Can't read a stored secret")
    return read(owner)
  }
  const call = world.signIn()
  const { status, body } = await call('GET', '/api/adapters/demo')
  assert.equal(status, 200)
  assert.equal(body.health, 'unconfigured')
  assert.match(body.message, /Can't read a stored secret/)
  assert.equal(body.settings[0].set, false)
  assert.equal((await call('GET', '/api/connections')).status, 200)
  assert.equal((await call('GET', '/api/adapters')).status, 200)
})
