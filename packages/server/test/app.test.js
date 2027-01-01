import assert from 'node:assert/strict'
import fs from 'node:fs'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { parseReceiverHosts } from '../receivers.js'
import { createAdapters, createWorld, SECRETS } from './helpers.js'

function publicDir(t) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'correl8-public-'))
  t.after(() => fs.rmSync(directory, { recursive: true }))
  fs.writeFileSync(path.join(directory, 'index.html'), '<!doctype html><title>Correl8</title>')
  fs.writeFileSync(path.join(directory, '.hidden'), 'hidden')
  return directory
}

test('files and headers', async (t) => {
  const world = await createWorld(t, { publicDir: publicDir(t) })
  const page = await world.request('GET', '/')
  assert.equal(page.status, 200)
  assert.match(page.text, /Correl8/)
  assert.equal(page.headers['cache-control'], 'no-cache')
  for (const target of ['/.hidden', '/../app.js', '/..%2fapp.js', '/nothing', '/receive/phone', '/%ff']) {
    const { status, text } = await world.request('GET', target)
    assert.ok(status === 404 || status === 400 || status === 403, `${target}: ${status}`)
    assert.ok(!text.includes('express'))
  }
  const answers = [page, await world.request('GET', '/nothing'), await world.request('GET', '/api/session'), await world.request('GET', '/api/adapters')]
  for (const { headers } of answers) {
    const policy = headers['content-security-policy']
    assert.ok(!policy.includes('unsafe'))
    assert.match(policy, /default-src 'none'/)
    assert.match(policy, /script-src 'self'/)
    assert.match(policy, /frame-ancestors 'none'/)
    assert.equal(headers['x-content-type-options'], 'nosniff')
    assert.equal(headers['referrer-policy'], 'same-origin')
    assert.ok(!('x-powered-by' in headers))
  }
  for (const { headers } of answers.slice(2)) assert.equal(headers['cache-control'], 'no-store')
})

test('unknown paths, broken and large requests to the API', async (t) => {
  const world = await createWorld(t)
  const call = world.signIn()
  for (const [method, target] of [['GET', '/api/nothing'], ['POST', '/api/adapters'], ['GET', '/api']]) {
    const { status, body } = await call(method, target)
    assert.equal(status, 404)
    assert.ok(body.error)
  }
  const send = (raw) => world.request('PUT', '/api/adapters/demo/settings', { raw, cookie: call.cookie, headers: { 'x-correl8': '1' } })
  const broken = await send(`{"key": "${SECRETS.key}" oops`)
  assert.equal(broken.status, 400)
  assert.deepEqual(broken.body, { error: 'This is not valid JSON' })
  assert.equal((await send(JSON.stringify({ key: 'x'.repeat(1.1e6) }))).status, 413)
  assert.equal((await world.request('GET', '/api/adapters/%ff', { cookie: call.cookie })).status, 400)
})

test('an unexpected error tells nothing outside, and no secret in the log', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  world.log.hide(SECRETS.key)
  const call = world.signIn()
  world.store.runs = () => { throw new Error(`disk on fire near ${SECRETS.key}`) }
  const { status, body, text } = await call('GET', '/api/adapters/demo/runs?limit=5')
  assert.equal(status, 500)
  assert.ok(body.error)
  assert.ok(!text.includes('fire'))
  assert.ok(world.lines.some((line) => line === 'error GET /api/adapters/demo/runs: disk on fire near [hidden]'))
})

test('receivers take what is sent with the right token', async (t) => {
  const world = await createWorld(t, { receiverHosts: { 'phone.example': 'phone' } })
  const event = (id) => ({ id, time: '2026-06-15T08:00:00Z' })
  const bearer = { authorization: `Bearer ${SECRETS.token}` }
  assert.equal((await world.request('POST', '/receive/phone', { body: event('early'), headers: bearer })).status, 401, 'no token is set')
  world.fillIn()

  const targets = [['/receive/phone', {}], ['/', { host: 'phone.example' }], ['/', { host: 'Phone.Example:443' }], ['/', { 'x-forwarded-host': 'phone.example' }]]
  for (const [i, [target, headers]] of targets.entries()) {
    const post = (extra, query = '', id = 'refused') => world.request('POST', target + query, { body: event(id), headers: { ...headers, ...extra } })
    assert.equal((await post({})).status, 401)
    assert.equal((await post({ authorization: 'Bearer wrong' })).status, 401)
    assert.equal((await post({}, '?token=wrong')).status, 401)
    assert.equal((await post({}, `?token=${SECRETS.token}&token=x`)).status, 401)
    const right = await post(bearer, '', `header-${i}`)
    assert.equal(right.status, 200)
    assert.deepEqual(right.body, { result: 'ok' })
    assert.equal((await post({}, `?token=${SECRETS.token}`, `query-${i}`)).status, 401, 'not in the address')
  }
  assert.deepEqual([...world.elastic.stores.get('test-demo').docs.keys()].sort(), [0, 1, 2, 3].map((i) => `header-${i}`).sort())
  assert.equal(world.store.schedule('phone').newestEvent.toISOString(), '2026-06-15T08:00:00.000Z')

  for (const target of ['/receive/demo', '/receive/nothing', '/receive/constructor']) {
    assert.equal((await world.request('POST', target, { body: {}, headers: bearer })).status, 404)
  }
  for (const host of ['other.example', 'constructor']) {
    assert.equal((await world.request('POST', '/', { body: event('other'), headers: { ...bearer, host } })).status, 404)
  }
})

test('a receiver that fails makes the sender keep its data', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const bearer = { authorization: `Bearer ${SECRETS.token}` }
  const post = ({ headers, ...options }) => world.request('POST', '/receive/phone', { ...options, headers: { ...bearer, ...headers } })
  const { status, body } = await post({ body: { explode: true } })
  assert.equal(status, 500)
  assert.ok(body.error)
  assert.ok(world.lines.some((line) => line.includes('Phone') && line.includes('Broken by [hidden]')))
  assert.equal((await post({ raw: '{"id":' })).status, 400)
  assert.equal((await post({ raw: JSON.stringify({ id: 'untyped', time: '2026-06-15T08:00:00Z' }), headers: { 'content-type': 'text/plain' } })).status, 200)

  world.elastic.bulk = async () => { throw new Error('Elasticsearch is away') }
  assert.equal((await post({ body: { id: 'a', time: '2026-06-15T08:00:00Z' } })).status, 500)
})

test('receivers take more than the API, but only with a token', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const body = { id: 'big', time: '2026-06-15T08:00:00Z', filler: 'x'.repeat(2e6) }
  assert.equal((await world.request('POST', '/receive/phone', { body, headers: { authorization: `Bearer ${SECRETS.token}` } })).status, 200)
  // A broken body is noticed only if it is parsed, so this shows that it isn't
  assert.equal((await world.request('POST', '/receive/phone', { raw: '{', headers: { authorization: 'Bearer wrong' } })).status, 401)
})

/** A request whose body the test sends piece by piece. */
function openRequest(t, world, headers, path = '/receive/phone') {
  const outgoing = http.request({ host: '127.0.0.1', port: world.port, method: 'POST', path, agent: false, headers })
  t.after(() => outgoing.destroy())
  const answer = new Promise((resolve, reject) => {
    outgoing.on('error', reject)
    outgoing.on('response', async (response) => {
      const text = Buffer.concat(await response.toArray()).toString()
      resolve({ status: response.statusCode, headers: response.headers, body: JSON.parse(text) })
    })
  })
  answer.catch(() => {}) // a test that fails earlier doesn't wait for it
  return { outgoing, answer }
}

test('a refused sender gets its answer only after the whole body has been read', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const half = Buffer.alloc(2e6, 'x')
  for (const length of [{ 'content-length': 2 * half.length }, { 'transfer-encoding': 'chunked' }]) {
    const { outgoing, answer } = openRequest(t, world, { authorization: 'Bearer wrong', ...length })
    outgoing.write(half)
    assert.equal(await Promise.race([answer, sleep(100, 'waiting')]), 'waiting')
    outgoing.end(half)
    const { status, body } = await answer
    assert.equal(status, 401)
    assert.deepEqual(body, { error: 'Wrong or missing token' })
  }
  assert.ok(!world.elastic.stores.get('test-demo')?.docs.size)
  const right = { body: { id: 'after', time: '2026-06-15T08:00:00Z' }, headers: { authorization: `Bearer ${SECRETS.token}` } }
  assert.equal((await world.request('POST', '/receive/phone', right)).status, 200)
})

test('a receiver that does not exist is refused in the same way', async (t) => {
  const world = await createWorld(t)
  const half = Buffer.alloc(2e6, 'x')
  const { outgoing, answer } = openRequest(t, world, { 'content-length': 2 * half.length }, '/receive/nothing')
  outgoing.write(half)
  assert.equal(await Promise.race([answer, sleep(100, 'waiting')]), 'waiting')
  outgoing.end(half)
  const { status, body } = await answer
  assert.equal(status, 404)
  assert.deepEqual(body, { error: 'There is no such receiver' })

  const large = openRequest(t, world, { 'content-length': 50 * 1024 * 1024 + 1 }, '/receive/nothing')
  large.outgoing.flushHeaders()
  const cut = await large.answer
  assert.equal(cut.status, 413)
  assert.equal(cut.headers.connection, 'close')
})

test('a refused sender that sends too much is cut off', async (t) => {
  const world = await createWorld(t)
  world.fillIn()
  const limit = 50 * 1024 * 1024
  const announced = openRequest(t, world, { authorization: 'Bearer wrong', 'content-length': limit + 1 })
  announced.outgoing.flushHeaders()
  const streamed = openRequest(t, world, { authorization: 'Bearer wrong', 'transfer-encoding': 'chunked' })
  streamed.outgoing.write(Buffer.alloc(limit + 1)) // and no end: the answer doesn't wait for it
  for (const { answer } of [announced, streamed]) {
    const { status, headers, body } = await answer
    assert.equal(status, 413)
    assert.equal(headers.connection, 'close')
    assert.deepEqual(body, { error: 'This is too large' })
  }
  const most = openRequest(t, world, { authorization: 'Bearer wrong', 'transfer-encoding': 'chunked' })
  most.outgoing.end(Buffer.alloc(limit))
  assert.equal((await most.answer).status, 401)
})

test('CORREL8_RECEIVER_HOSTS', () => {
  const adapters = createAdapters()
  assert.deepEqual(parseReceiverHosts('A.example=phone, b.example = phone,', adapters), { 'a.example': 'phone', 'b.example': 'phone' })
  assert.deepEqual(parseReceiverHosts(undefined, adapters), {})
  for (const text of ['a.example', 'a.example=', '=phone', 'a=phone=b', 'a.example=demo', 'a.example=nothing']) {
    assert.throws(() => parseReceiverHosts(text, adapters), /CORREL8_RECEIVER_HOSTS/, text)
  }
})
