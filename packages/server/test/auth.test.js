import assert from 'node:assert/strict'
import { test } from 'node:test'
import { hashPassword, verifyPassword } from '../auth.js'
import { createWorld, PASSWORD } from './helpers.js'

const MINUTE = 60e3
const DAY = 86400e3
const cookieOf = (answer) => answer.headers['set-cookie'][0].split(';')[0]

test('password hashes', async () => {
  const stored = await hashPassword('sala sana ä')
  assert.ok(!stored.includes('sala'))
  assert.notEqual(await hashPassword('sala sana ä'), stored)
  assert.ok(await verifyPassword('sala sana ä', stored))
  assert.ok(await verifyPassword('sala sana ä'.normalize('NFD'), stored))
  assert.ok(!await verifyPassword('sala sana a', stored))
  for (const broken of [undefined, '', 'scrypt', 'md5$1$1$1$YQ==$YQ==']) assert.equal(await verifyPassword('x', broken), false)
})

test('login gives a session that ends with logout', async (t) => {
  const world = await createWorld(t)
  assert.deepEqual((await world.request('GET', '/api/session')).body, { user: null, setupNeeded: false, timeZone: 'Europe/Helsinki' })
  const answer = await world.login(' samuel ')
  assert.equal(answer.status, 200)
  assert.deepEqual(answer.body, { user: { name: 'Samuel' } })
  const [cookie] = answer.headers['set-cookie']
  assert.match(cookie, /^correl8=[\w-]{43}; Path=\/; HttpOnly; SameSite=Lax; Max-Age=\d+$/)

  const call = world.session(cookieOf(answer))
  assert.deepEqual((await call('GET', '/api/session')).body, { user: { name: 'Samuel' }, setupNeeded: false, timeZone: 'Europe/Helsinki' })
  assert.equal((await call('GET', '/api/adapters')).status, 200)
  const logout = await call('POST', '/api/logout')
  assert.deepEqual(logout.body, { ok: true })
  assert.match(logout.headers['set-cookie'][0], /^correl8=; .*Max-Age=0/)
  assert.equal((await call('GET', '/api/adapters')).status, 401)
})

test('with https the cookie is only for https and this host', async (t) => {
  const world = await createWorld(t, { url: 'https://correl8.example' })
  const answer = await world.login()
  assert.match(answer.headers['set-cookie'][0], /^__Host-correl8=.*; Secure$/)
  assert.equal((await world.session(cookieOf(answer))('GET', '/api/adapters')).status, 200)
})

test('without an account the interface is told so', async (t) => {
  const world = await createWorld(t)
  world.store.users = () => []
  assert.deepEqual((await world.request('GET', '/api/session')).body, { user: null, setupNeeded: true, timeZone: 'Europe/Helsinki' })
})

test('a session ends after 90 days without use, and not before', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  for (let i = 0; i < 3; i++) {
    world.clock.time += 89 * DAY
    assert.equal((await call('GET', '/api/adapters')).status, 200)
  }
  world.clock.time += 91 * DAY
  assert.equal((await call('GET', '/api/adapters')).status, 401)
})

test('the store has only a hash of the session key', async (t) => {
  const world = await createWorld(t)
  const keys = []
  const save = world.store.saveSession.bind(world.store)
  world.store.saveSession = (key, user) => { keys.push(key); save(key, user) }
  const cookie = cookieOf(await world.login())
  assert.match(keys[0], /^[0-9a-f]{64}$/)
  assert.ok(!cookie.includes(keys[0]))
})

test('everything needs a session, and changes need the header', async (t) => {
  const world = await createWorld(t)
  const paths = [
    ['GET', '/api/adapters'], ['GET', '/api/adapters/demo'], ['PUT', '/api/adapters/demo/settings'], ['PUT', '/api/adapters/demo/schedule'],
    ['POST', '/api/adapters/demo/runs'], ['GET', '/api/adapters/demo/runs'], ['GET', '/api/connections'],
    ['PUT', '/api/connections/fake/settings'], ['POST', '/api/connections/fake/signin'], ['DELETE', '/api/connections/fake'],
    ['POST', '/api/logout'], ['POST', '/api/password'], ['GET', '/api/unknown'],
  ]
  const { cookie } = world.signIn()
  for (const [method, path] of paths) {
    const without = await world.request(method, path, { headers: { 'x-correl8': '1' } })
    assert.equal(without.status, 401, `${method} ${path}`)
    assert.ok(without.body.error)
    const made = await world.request(method, path, { headers: { 'x-correl8': '1' }, cookie: `correl8=${'x'.repeat(43)}` })
    assert.equal(made.status, 401, `${method} ${path}`)
    if (method === 'GET') continue
    const headless = await world.request(method, path, { cookie, body: {} })
    assert.equal(headless.status, 403, `${method} ${path}`)
    assert.ok(headless.body.error)
  }
  assert.equal((await world.request('POST', '/api/login', { body: { name: 'Samuel', password: PASSWORD } })).status, 403)
  assert.deepEqual(world.scheduler.calls, [])
})

test('a wrong name and a wrong password look the same', async (t) => {
  const world = await createWorld(t)
  const time = async (...args) => {
    const start = performance.now()
    const answer = await world.login(...args)
    return { answer, ms: performance.now() - start }
  }
  const password = await time('Samuel', 'wrong')
  const name = await time('Nobody', PASSWORD)
  assert.equal(password.answer.status, 401)
  assert.equal(name.answer.status, 401)
  assert.equal(name.answer.text, password.answer.text)
  assert.ok(name.ms > password.ms / 4, `${name.ms} ms against ${password.ms} ms`)
  assert.equal((await world.request('POST', '/api/login', { body: { name: ['Samuel'] }, headers: { 'x-correl8': '1' } })).status, 400)
})

test('ten wrong passwords, and the address has to wait', async (t) => {
  const world = await createWorld(t)
  const from = (address) => ({ 'x-forwarded-for': address })
  await Promise.all(Array.from({ length: 9 }, async () => {
    assert.equal((await world.login('Samuel', 'wrong', from('192.0.2.1'))).status, 401)
  }))
  // A login that succeeds doesn't give the address new guesses
  assert.equal((await world.login('Samuel', PASSWORD, from('192.0.2.1'))).status, 200)
  assert.equal((await world.login('Other', 'wrong', from('192.0.2.1'))).status, 401)
  const refused = await world.login('Samuel', PASSWORD, from('192.0.2.1'))
  assert.equal(refused.status, 429)
  assert.match(refused.body.error, /15 minutes/)
  assert.equal((await world.login('Samuel', PASSWORD, from('192.0.2.2'))).status, 200, 'others are not affected')
  world.clock.time += 15 * MINUTE
  assert.equal((await world.login('Samuel', PASSWORD, from('192.0.2.1'))).status, 200)
})

test('guesses at the same moment are counted too', async (t) => {
  const world = await createWorld(t)
  const answers = await Promise.all(Array.from({ length: 14 }, (_, i) => world.login('Samuel', `guess ${i}`)))
  assert.equal(answers.filter(({ status }) => status === 401).length, 10)
  assert.equal(answers.filter(({ status }) => status === 429).length, 4)
})

test('a password that is made to be slow is refused at once', async (t) => {
  const world = await createWorld(t)
  const slow = '\u0301'.repeat(20_000) + '\u0323'.repeat(20_000)
  const start = performance.now()
  assert.equal((await world.login('Samuel', slow)).status, 400)
  assert.equal((await world.login('x'.repeat(201), PASSWORD)).status, 400)
  const call = world.signIn()
  assert.ok((await call('POST', '/api/password', { current: slow, password: 'a new good password' })).body.fields.current)
  assert.ok((await call('POST', '/api/password', { current: PASSWORD, password: slow })).body.fields.password)
  assert.ok(performance.now() - start < 1000)
  await assert.rejects(async () => hashPassword(slow), RangeError)
  assert.equal((await world.login('Samuel', 'x'.repeat(200_000))).status, 413)
})

test('logins from everywhere at once don\'t block the others', async (t) => {
  const world = await createWorld(t)
  let waiting = 0
  const logins = Array.from({ length: 60 }, (_, i) => {
    waiting += 1
    return world.login('Samuel', 'wrong', { 'x-forwarded-for': `192.0.2.${i}` }).finally(() => { waiting -= 1 })
  })
  await Promise.any(logins)
  assert.equal((await world.request('GET', '/api/session')).status, 200)
  assert.ok(waiting > 0, 'the page came while there were still logins waiting')
  const states = (await Promise.all(logins)).map(({ status }) => status)
  assert.deepEqual([...new Set(states)].sort(), [401, 503])
  assert.equal((await world.login()).status, 200)
})

test('all addresses of an IPv6 network count as one', async (t) => {
  const world = await createWorld(t)
  await Promise.all(Array.from({ length: 10 }, (_, i) => world.login('Samuel', 'wrong', { 'x-forwarded-for': `2001:db8:1:2::${i}` })))
  assert.equal((await world.login('Samuel', PASSWORD, { 'x-forwarded-for': '2001:db8:1:2:3:4:5:6' })).status, 429)
  assert.equal((await world.login('Samuel', PASSWORD, { 'x-forwarded-for': '2001:db8:1:3::1' })).status, 200)
})

test('a new password signs out the other sessions', async (t) => {
  const world = await createWorld(t)
  const [here, there] = [world.signIn(), world.signIn()]
  const change = (current, password) => here('POST', '/api/password', { current, password })
  assert.ok((await change('wrong', 'a new long password')).body.fields.current)
  assert.ok((await change(PASSWORD, 'short')).body.fields.password)
  assert.equal((await change(undefined, undefined)).status, 400)
  assert.equal((await there('GET', '/api/adapters')).status, 200)

  assert.deepEqual((await change(PASSWORD, 'a new long password')).body, { ok: true })
  assert.equal((await here('GET', '/api/adapters')).status, 200)
  assert.equal((await there('GET', '/api/adapters')).status, 401)
  assert.equal((await world.login()).status, 401)
  assert.equal((await world.login('Samuel', 'a new long password')).status, 200)
})

test('a stolen session can not be used to guess the password', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  await Promise.all(Array.from({ length: 10 }, async (_, i) => {
    assert.equal((await call('POST', '/api/password', { current: `guess ${i}`, password: 'a new long password' })).status, 400)
  }))
  assert.equal((await call('POST', '/api/password', { current: PASSWORD, password: 'a new long password' })).status, 429)
})
