import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { Connections, Logger, Store } from 'correl8'
import { TEST_SECRET } from 'correl8/testkit'
import { createNotifier, sendMail } from '../notify.js'
import { createAdapters, SECRETS } from './helpers.js'

const DAY = 86400e3

function createWorld(t, options = {}) {
  const clock = { time: Date.parse('2026-06-15T12:00:00+03:00') }
  const now = () => clock.time
  const lines = []
  const log = new Logger({ write: (level, line) => lines.push(line) })
  const store = new Store({ file: ':memory:', secretKey: TEST_SECRET, now })
  t.after(() => store.close())
  const connections = new Connections({ store, providers: {}, redirectUri: 'http://correl8.example/authcallback' })
  const adapters = createAdapters()
  const mails = []
  const world = {
    clock, store, lines, mails,
    send: async (mail) => { mails.push(mail) },
    restart() {
      const notify = createNotifier({ store, connections, log, now, mailTo: 'me@example.com', send: (mail) => world.send(mail), ...options })
      world.notify = (id) => notify(adapters.get(id))
    },
    async run(id, status, error, trigger = 'schedule') {
      clock.time += 60e3
      store.finishRun(store.startRun(id, trigger), { status, error })
      await world.notify(id)
    },
    subjects: () => mails.map(({ subject }) => subject),
  }
  world.restart()
  store.saveSettings('demo', { key: SECRETS.key }, adapters.get('demo').settings)
  store.saveSettings('phone', { token: SECRETS.token }, adapters.get('phone').settings)
  store.saveSchedule('demo', { cron: '15 * * * *', enabled: true })
  return world
}

test('one message for an outage and one when it is over, also over restarts', async (t) => {
  const world = createWorld(t)
  await world.run('demo', 'ok')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.mails, [], 'once is nothing yet')
  world.restart()
  await world.run('demo', 'failed', `broken near ${SECRETS.key}\nand more`)
  assert.deepEqual(world.mails, [{ to: 'me@example.com', subject: 'Correl8: Demo is failing', text: 'broken near [hidden]' }])
  await world.run('demo', 'partial', 'broken')
  world.restart()
  await world.run('demo', 'failed', 'broken in another way')
  assert.equal(world.mails.length, 1)
  await world.run('demo', 'ok')
  await world.run('demo', 'ok')
  assert.deepEqual(world.subjects(), ['Correl8: Demo is failing', 'Correl8: Demo works again'])
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'ok')
  assert.equal(world.mails.length, 2, 'nothing was said, so nothing is taken back')
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'failed', 'broken')
  assert.equal(world.mails.length, 3, 'a new outage')
  assert.ok(!world.lines.join().includes(SECRETS.key))
})

test('imports started by hand send no mail, and scheduled ones do in spite of them', async (t) => {
  const world = createWorld(t)
  await world.run('demo', 'ok')
  await world.run('demo', 'partial', 'the time ran out', 'web')
  await world.run('demo', 'partial', 'the time ran out', 'web')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.mails, [])
  await world.run('demo', 'failed', 'broken', 'manual')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.subjects(), ['Correl8: Demo is failing'])
})

test('a setting that is lost is an outage, but one that has never been given is not', async (t) => {
  const world = createWorld(t)
  const { settings } = createAdapters().get('demo')
  world.store.saveSettings('demo', { key: null }, settings)
  await world.notify('demo')
  assert.deepEqual(world.mails, [], 'still being set up')
  world.store.saveSettings('demo', { key: SECRETS.key }, settings)
  await world.run('demo', 'ok')
  world.store.saveSettings('demo', { key: null }, settings)
  await world.run('demo', 'failed', 'Missing settings: Key')
  await world.run('demo', 'failed', 'Missing settings: Key')
  assert.deepEqual(world.subjects(), ["Correl8: Demo can't run"])
  world.store.saveSettings('demo', { key: SECRETS.key }, settings)
  await world.run('demo', 'ok')
  assert.equal(world.subjects().at(-1), 'Correl8: Demo works again')
})

test('data that stops coming, from an import and from a phone', async (t) => {
  const world = createWorld(t)
  for (const id of ['demo', 'phone']) world.store.noteEvent(id, new Date(world.clock.time))
  await world.run('demo', 'ok')
  await world.notify('phone')
  world.clock.time += 3.5 * DAY
  await world.notify('phone')
  await world.notify('phone')
  assert.deepEqual(world.mails, [{ to: 'me@example.com', subject: 'Correl8: Phone gets no new data', text: 'Nothing new for 3 days' }])
  world.clock.time += 4 * DAY
  await world.run('demo', 'ok')
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.subjects().slice(1), ['Correl8: Demo gets no new data'], 'stale and then failing is one outage')
  world.store.noteEvent('phone', new Date(world.clock.time))
  await world.notify('phone')
  assert.equal(world.subjects().at(-1), 'Correl8: Phone works again')
})

test('what is switched off is left alone', async (t) => {
  const world = createWorld(t)
  world.store.saveSchedule('demo', { enabled: false })
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.mails, [])
})

test('a mail that could not be sent is tried again', async (t) => {
  const world = createWorld(t)
  const { send } = world
  world.send = async () => { throw new Error('no mail program') }
  await world.run('demo', 'failed', 'broken')
  await assert.rejects(world.run('demo', 'failed', 'broken'), /no mail program/)
  world.send = send
  await world.notify('demo')
  assert.equal(world.mails.length, 1)
})

test('two checks at the same time send one mail', async (t) => {
  const world = createWorld(t)
  await world.run('demo', 'failed', 'broken')
  world.store.finishRun(world.store.startRun('demo', 'schedule'), { status: 'failed', error: 'broken' })
  await Promise.all([world.notify('demo'), world.notify('demo')])
  assert.equal(world.mails.length, 1)
})

test('without an address only the log tells', async (t) => {
  const world = createWorld(t, { mailTo: undefined })
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'failed', 'broken')
  await world.run('demo', 'failed', 'broken')
  assert.deepEqual(world.mails, [])
  assert.deepEqual(world.lines, ['Demo is failing: broken'])
})

test('the mail program gets the mail on stdin', async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'correl8-mail-'))
  t.after(() => fs.rmSync(directory, { recursive: true }))
  const file = path.join(directory, 'mail')
  const program = (code) => [process.execPath, fileURLToPath(new URL('fake-sendmail.js', import.meta.url)), file, String(code)]
  await sendMail({ to: 'me@example.com\nBcc: other@example.com', subject: 'Correl8: Sää\nX: y', text: 'Ei mitään uutta; $(touch x)' }, program(0))
  const [head, body] = fs.readFileSync(file, 'utf8').split('\n\n')
  assert.deepEqual(head.split('\n').slice(0, 2), [
    'To: me@example.com Bcc: other@example.com', `Subject: =?UTF-8?B?${Buffer.from('Correl8: Sää X: y').toString('base64')}?=`,
  ])
  assert.equal(body, 'Ei mitään uutta; $(touch x)\n')
  await assert.rejects(sendMail({ to: 'a@example.com', subject: 's', text: 't' }, program(3)), /ended with 3/)
  await assert.rejects(sendMail({ to: 'a@example.com', subject: 's', text: 't' }, [path.join(directory, 'nothing')]), /ENOENT/)
})
