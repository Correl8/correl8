import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { promisify } from 'node:util'
import { LockedError, Store } from '../src/index.js'
import { TEST_SECRET } from '../src/testkit.js'

const schema = { user: { label: 'User' }, key: { label: 'Key', secret: true }, on: { label: 'On', type: 'boolean' } }

function setup(t, options = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'correl8-store-'))
  const file = path.join(dir, 'data', 'correl8.db')
  const clock = { time: 1_000_000 }
  const store = new Store({ file, secretKey: TEST_SECRET, now: () => clock.time, ...options })
  t.after(() => {
    store.close()
    fs.rmSync(dir, { recursive: true })
  })
  return { store, file, clock, dir }
}

test('settings are kept, changed one by one, and removed with null', (t) => {
  const { store } = setup(t)
  store.saveSettings('demo', { user: 'me', key: 'top secret', on: false }, schema)
  store.saveSettings('demo', { user: 'you' }, schema)
  assert.deepEqual(store.settings('demo'), { user: 'you', key: 'top secret', on: false })
  store.saveSettings('demo', { key: null }, schema)
  assert.deepEqual(store.settings('demo'), { user: 'you', on: false })
  assert.deepEqual(store.settings('other'), {})
  assert.throws(() => store.saveSettings('demo', { nope: 1 }, schema), /no setting "nope"/)
})

test('secrets and tokens are not readable in the file, which only the owner can open', (t) => {
  const { store, file, dir } = setup(t)
  store.saveSettings('demo', { key: 'top secret' }, schema)
  store.saveTokens('google', { accessToken: 'access-123', refreshToken: 'refresh-456' })
  const raw = fs.readdirSync(path.dirname(file)).map((f) => fs.readFileSync(path.join(dir, 'data', f), 'latin1')).join('')
  for (const secret of ['top secret', 'access-123', 'refresh-456']) assert.equal(raw.includes(secret), false)
  assert.equal(fs.statSync(file).mode & 0o777, 0o600)
})

test('another key can\'t read the secrets, and the error says why', (t) => {
  const { store, file } = setup(t)
  store.saveSettings('demo', { key: 'top secret' }, schema)
  const other = new Store({ file, secretKey: 'another-key-that-is-long-enough-for-this' })
  assert.throws(() => other.settings('demo'), /Is CORREL8_SECRET the one it was saved with/)
  other.close()
  assert.throws(() => new Store({ file, secretKey: 'short' }), /at least 32 characters/)
})

test('the release before this one can use a file with later additions', (t) => {
  const { store, file } = setup(t)
  store.saveSettings('demo', { key: 'top secret' }, schema)
  const db = new DatabaseSync(file)
  db.exec('ALTER TABLE settings ADD COLUMN later TEXT; ALTER TABLE sessions ADD COLUMN later TEXT; CREATE TABLE more (x TEXT); PRAGMA user_version = 99')
  const older = new Store({ file, secretKey: TEST_SECRET })
  older.saveSettings('demo', { key: 'another one' }, schema)
  assert.equal(older.settings('demo').key, 'another one')
  older.saveSession('key', older.saveUser({ name: 'me', password: 'x' }).id)
  older.close()
  assert.equal(db.prepare('PRAGMA user_version').get().user_version, 99)
  db.close()
})

test('a file of an earlier release gets what is new, and keeps what it has', (t) => {
  const { store, file } = setup(t)
  const id = store.startRun('demo', 'web')
  store.finishRun(id, { status: 'ok', indexed: 3 })
  const db = new DatabaseSync(file)
  db.exec('ALTER TABLE runs DROP COLUMN retry_at; PRAGMA user_version = 1')
  db.close()
  const newer = new Store({ file, secretKey: TEST_SECRET })
  assert.deepEqual([newer.run(id).indexed, newer.run(id).retryAt], [3, undefined])
  newer.finishRun(id, { status: 'failed', retryAt: new Date(5000) })
  assert.deepEqual(newer.run(id).retryAt, new Date(5000))
  assert.equal('retry_at' in newer.run(id), false)
  newer.close()
})

test('progress keeps what isn\'t given', (t) => {
  const { store } = setup(t)
  const nothing = { cursor: undefined, state: undefined, attempted: undefined }
  assert.deepEqual(store.progress('demo'), nothing)
  store.saveProgress('demo', '', { cursor: new Date(5000), state: { token: 'x' } })
  store.saveProgress('demo', '', { cursor: new Date(6000) })
  store.noteAttempt('demo', '')
  store.saveProgress('demo', '', { cursor: new Date(7000) })
  assert.deepEqual(store.progress('demo'), { cursor: new Date(7000), state: { token: 'x' }, attempted: new Date(store.now()) })
  store.saveProgress('demo', 'b', { state: 1 })
  assert.deepEqual(store.progress('demo', 'b'), { ...nothing, state: 1 })
  store.resetProgress('demo')
  assert.equal(store.progress('demo').cursor, undefined)
})

test('a lock is for one, until it is released or expires', (t) => {
  const { store, clock } = setup(t)
  const first = store.lock('demo', 1000)
  assert.throws(() => store.lock('demo', 1000), LockedError)
  assert.equal(store.isLocked('demo'), true)
  clock.time += 900
  assert.equal(first.renew(), true)
  clock.time += 900
  assert.throws(() => store.lock('demo', 1000), LockedError)
  clock.time += 200
  const second = store.lock('demo', 1000)
  assert.equal(first.renew(), false)
  first.release() // must not release the second one's lock
  assert.throws(() => store.lock('demo', 1000), LockedError)
  second.release()
  store.lock('demo', 1000).release()
})

test('waitForLock waits for its turn, but not for ever', async (t) => {
  const { store } = setup(t)
  const first = store.lock('demo', 60_000)
  setTimeout(() => first.release(), 150)
  const second = await store.waitForLock('demo', 60_000)
  await assert.rejects(store.waitForLock('demo', 60_000, { patience: 150 }), LockedError)
  second.release()
})

test('a sign-in can be used once, and only for a while', (t) => {
  const { store, clock } = setup(t)
  store.saveSignin('abc', { provider: 'google' }, 1000)
  assert.deepEqual(store.takeSignin('abc'), { provider: 'google' })
  assert.equal(store.takeSignin('abc'), undefined)
  store.saveSignin('def', { provider: 'google' }, 1000)
  clock.time += 1001
  assert.equal(store.takeSignin('def'), undefined)
})

test('runs are listed newest first, and those whose process died are closed', (t) => {
  const { store } = setup(t)
  const a = store.startRun('demo', 'schedule')
  store.finishRun(a, { status: 'ok', indexed: 3, windows: 1 })
  const b = store.startRun('demo', 'web')
  assert.deepEqual(store.runs('demo').map((r) => [r.id, r.status, r.indexed]), [[b, 'running', 0], [a, 'ok', 3]])
  store.closeAbandonedRuns('demo')
  assert.equal(store.run(b).status, 'failed')
  assert.match(store.run(b).error, /process ended/)
  assert.equal(store.run(999), undefined)
})

test('old runs are removed', (t) => {
  const { store } = setup(t)
  for (let i = 0; i < 1010; i++) store.startRun('demo', 'schedule')
  store.startRun('other', 'schedule')
  assert.equal(store.runs('demo', 5000).length, 1000)
  assert.equal(store.runs('other', 5000).length, 1)
})

test('schedule and newest event live side by side', (t) => {
  const { store } = setup(t)
  assert.deepEqual(store.schedule('demo'), { cron: undefined, enabled: false, newestEvent: undefined })
  store.noteEvent('demo', new Date(5000))
  store.saveSchedule('demo', { cron: '0 * * * *', enabled: true })
  store.noteEvent('demo', new Date(4000))
  assert.deepEqual(store.schedule('demo'), { cron: '0 * * * *', enabled: true, newestEvent: new Date(5000) })
})

test('sessions belong to a user, end when unused, and go with a new password', (t) => {
  const { store, clock } = setup(t)
  const user = store.saveUser({ name: 'Samuel', password: 'hash' })
  assert.equal(store.userByName('samuel').id, user.id)
  store.saveSession('k1', user.id)
  store.saveSession('k2', user.id)
  assert.deepEqual(store.session('k1', 1000), { id: user.id, name: 'Samuel' })
  store.deleteSessions(user.id, 'k1')
  assert.equal(store.session('k2', 1000), undefined)
  clock.time += 1001
  assert.equal(store.session('k1', 1000), undefined)
  assert.equal(store.saveUser({ name: 'samuel', password: 'new' }).id, user.id)
})

test('several processes can write at the same time', async (t) => {
  const { store, file } = setup(t)
  const script = `
    import { Store } from ${JSON.stringify(new URL('../src/index.js', import.meta.url).href)}
    const store = new Store({ file: process.argv[1], secretKey: ${JSON.stringify(TEST_SECRET)} })
    for (let i = 0; i < 100; i++) store.finishRun(store.startRun(process.argv[2], 'test'), { status: 'ok' })
    store.close()`
  const run = promisify(execFile)
  await Promise.all(['a', 'b', 'c', 'd'].map((id) => run(process.execPath, ['--input-type=module', '-e', script, file, id])))
  for (const id of ['a', 'b', 'c', 'd']) assert.equal(store.runs(id, 500).filter((r) => r.status === 'ok').length, 100)
})
