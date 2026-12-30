import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BusyError, createHttp, defineAdapter, HttpError, Logger, parseSettings } from '../src/index.js'
import { fakeFetch } from '../src/testkit.js'

const URL_ = 'https://api.example.com/data?key=secret'

test('a busy source is asked again', async () => {
  const source = fakeFetch([{ url: URL_, status: 503, body: {}, times: 2 }, { url: URL_, body: { ok: 1 } }])
  const http = createHttp({ fetch: source.fetch, delay: 1 })
  assert.deepEqual(await http.json(URL_), { ok: 1 })
  assert.equal(source.requests.length, 3)
  assert.match(source.requests[0].headers.get('user-agent'), /^correl8\/1/)
})

test('Retry-After is honoured, unless it asks for too much', async () => {
  const wait = (seconds) => fakeFetch([{ url: URL_, status: 429, headers: { 'retry-after': seconds }, body: {}, times: 1 }, { url: URL_, body: 1 }])
  const patient = wait('1')
  const started = Date.now()
  await createHttp({ fetch: patient.fetch, delay: 1 }).json(URL_)
  assert.ok(Date.now() - started >= 990)
  const long = wait('3600')
  await assert.rejects(createHttp({ fetch: long.fetch, delay: 1 }).json(URL_), (e) => e instanceof BusyError && e.retryAfter === 3600e3 && e.cause.status === 429)
  assert.equal(long.requests.length, 1)
})

test('after too many requests the waits are longer, and then it is a BusyError', async () => {
  const waits = async (status) => {
    const source = fakeFetch([{ url: URL_, status, body: { message: 'Slow down' } }])
    const lines = []
    const log = { debug: (line) => lines.push(line) }
    const error = await createHttp({ fetch: source.fetch, delay: 20, log, longestWait: 5000 }).json(URL_).then(assert.fail, (e) => e)
    assert.equal(source.requests.length, 4)
    return { error, lines }
  }
  const started = Date.now()
  const { error } = await waits(429)
  assert.ok(Date.now() - started >= 20 * (5 + 15 + 45) - 10)
  assert.ok(error instanceof BusyError)
  assert.equal(error.message, '429 from https://api.example.com/data: Slow down')
  assert.equal(error.retryAfter, undefined)
  assert.ok((await waits(503)).error instanceof HttpError)
})

test('all waits for one request together have a limit', async () => {
  const source = fakeFetch([{ url: URL_, status: 429, headers: { 'retry-after': '1' }, body: {} }])
  await assert.rejects(createHttp({ fetch: source.fetch, longestWait: 1500 }).json(URL_), (e) => e instanceof BusyError && e.retryAfter === 1000)
  assert.equal(source.requests.length, 2)
})

test('fetch throws a BusyError too, without the path, and gives other answers as they are', async () => {
  const source = fakeFetch([{ url: URL_, status: 429, headers: { 'retry-after': '3600' }, body: {}, times: 1 }, { url: URL_, status: 404, body: {} }])
  const http = createHttp({ fetch: source.fetch, delay: 1 })
  await assert.rejects(http.fetch(URL_), { name: 'BusyError', message: 'Too many requests to api.example.com', retryAfter: 3600e3 })
  assert.equal((await http.fetch(URL_)).status, 404)
})

test('other errors are not repeated, and their message has no query string', async () => {
  const source = fakeFetch([{ url: URL_, status: 404, body: { why: 'gone' } }])
  await assert.rejects(createHttp({ fetch: source.fetch }).json(URL_), (e) => {
    assert.equal(e.message, '404 from https://api.example.com/data')
    assert.match(e.body, /gone/)
    return true
  })
  assert.equal(source.requests.length, 1)
})

test("the source's own explanation is shown, but nothing else of its answer", async () => {
  const messageOf = async (body) => {
    const source = fakeFetch([{ url: URL_, status: 403, body }])
    return createHttp({ fetch: source.fetch }).json(URL_).then(assert.fail, (error) => error.message)
  }
  const start = '403 from https://api.example.com/data'
  assert.equal(await messageOf({ error: { code: 403, message: 'Insufficient scopes' }, data: 'private' }), `${start}: Insufficient scopes`)
  assert.equal(await messageOf({ error: 'invalid_grant', error_description: 'Token expired' }), `${start}: Token expired`)
  assert.equal(await messageOf({ error: 'denied' }), `${start}: denied`)
  assert.equal(await messageOf({ detail: 'See https://x.example/help?token=abc for\nmore' }), `${start}: See https://x.example/help?… for more`)
  for (const body of [{ weight: 80 }, [1], null, { error: 5 }, { error: { message: { deep: 1 } } }]) assert.equal(await messageOf(body), start)
  assert.equal((await messageOf({ message: 'x'.repeat(5000) })).length, start.length + 2 + 200)
})

test('ids in a path are not shown: they can be email addresses', async () => {
  const url = 'https://api.example.com/v3/calendars/me%40mail.example/events/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms'
  const source = fakeFetch([{ url, status: 404, body: '' }])
  await assert.rejects(createHttp({ fetch: source.fetch }).json(url), { message: '404 from https://api.example.com/v3/calendars/…/events/…' })
})

test('the log hides a secret address in every form that errors show it in', () => {
  const lines = []
  const log = new Logger({ write: (_, line) => lines.push(line) })
  log.hide('https://me:pass%2Bword@api.example.com/private/page?key=12', 'https://api.example.com/')
  log.error('404 from https://api.example.com/private/page', 'pass+word', 'pass%2Bword', 'https://api.example.com/other')
  assert.deepEqual(lines, ['404 from [hidden] [hidden] [hidden] [hidden]other'])
  log.hide('https://me:100%zz@api.example.com/another')
})

test('a login in the address goes into a header, and never into an error', async () => {
  const address = 'https://me:p%40ss@api.example.com/data?a=1'
  const source = fakeFetch([{ url: 'https://api.example.com/data?a=1', body: { ok: 1 }, times: 1 }, { url: 'https://api.example.com/data?a=1', status: 401, body: {} }])
  const http = createHttp({ fetch: source.fetch, delay: 1, attempts: 1 })
  assert.deepEqual(await http.json(address), { ok: 1 })
  assert.equal(source.requests[0].headers.get('authorization'), `Basic ${Buffer.from('me:p@ss').toString('base64')}`)
  await assert.rejects(http.json(address), { message: '401 from https://api.example.com/data' })
  const down = createHttp({ fetch: async (url) => { throw new TypeError(`Failed to parse ${url}`) }, delay: 1, attempts: 1 })
  await assert.rejects(down.json(address), (e) => !/me:|p%40ss|p@ss/.test(e.message + e.cause.message))
})

test('a network that is down is tried again, then reported with its cause', async () => {
  let calls = 0
  const http = createHttp({ fetch: async () => { calls++; throw new TypeError('fetch failed') }, delay: 1, attempts: 3 })
  await assert.rejects(http.json(URL_), (e) => e.message === 'No answer from api.example.com' && e.cause.message === 'fetch failed')
  assert.equal(calls, 3)
})

test('a source that hangs is given up, and an abort ends the waiting', async () => {
  const hang = (url, { signal }) => new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)))
  const keepAlive = setTimeout(() => {}, 5000)
  await assert.rejects(createHttp({ fetch: hang, timeout: 20, attempts: 2, delay: 1 }).json(URL_), /No answer/)
  const controller = new AbortController()
  setTimeout(() => controller.abort(new Error('stopped')), 20)
  await assert.rejects(createHttp({ fetch: hang, signal: controller.signal }).json(URL_), /stopped/)
  clearTimeout(keepAlive)
})

test('something that isn\'t JSON is an error that doesn\'t quote it', async () => {
  const source = fakeFetch([{ url: URL_, body: 'private words' }])
  await assert.rejects(createHttp({ fetch: source.fetch }).json(URL_), (e) => /didn't answer with JSON/.test(e.message) && !e.cause)
})

test('defineAdapter says what is wrong', () => {
  const good = { id: 'demo', title: 'Demo', indices: { demo: {} }, import() {} }
  const bad = (change, message) => assert.throws(() => defineAdapter({ ...good, ...change }), message)
  assert.equal(defineAdapter(good).kind, 'import')
  bad({ id: 'Demo App' }, /id must be/)
  bad({ title: '' }, /title is missing/)
  bad({ import: undefined }, /import\(ctx\) is missing/)
  bad({ kind: 'receiver' }, /receive\(ctx\) is missing/)
  bad({ indices: {} }, /indices is missing/)
  bad({ indices: { demo: { x: 'string' } } }, /index demo: Unknown field type "string"/)
  bad({ windows: {} }, /unknown property "windows"/)
  bad({ window: { size: '1 week' } }, /window\.size must look like/)
  bad({ settings: { a: {} } }, /setting a: label is missing/)
  bad({ settings: { a: { label: 'A', type: 'password' } } }, /unknown type "password"/)
  bad({ settings: { a: { label: 'A', secret: true, default: 'x' } } }, /secret can't have a default/)
  bad({ connection: { provider: 'google' } }, /list of scopes/)
})

test('settings from a form are checked and converted', () => {
  const schema = {
    n: { label: 'N', type: 'number' }, on: { label: 'On', type: 'boolean' }, site: { label: 'Site', type: 'url' },
    unit: { label: 'Unit', type: 'select', options: ['kg', { value: 'lb', label: 'pounds' }] }, name: { label: 'Name' },
  }
  assert.deepEqual(parseSettings(schema, { n: '3.5', on: 'yes', site: 'https://a.example/x', unit: 'lb', name: ' me ' }), {
    values: { n: 3.5, on: true, site: 'https://a.example/x', unit: 'lb', name: 'me' }, errors: {},
  })
  assert.deepEqual(parseSettings(schema, { name: '' }).values, { name: null })
  assert.deepEqual(Object.keys(parseSettings(schema, { n: 'many', on: 'maybe', site: 'javascript:alert(1)', unit: 'st', x: 1 }).errors), ['n', 'on', 'site', 'unit', 'x'])
})
