import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { Logger } from 'correl8'
import { createWorker } from '../worker.js'

function createWorld(options) {
  const lines = []
  const log = new Logger({ write: (level, line) => lines.push(`${level} ${line}`) })
  const command = [process.execPath, fileURLToPath(new URL('fake-cli.js', import.meta.url))]
  return { lines, worker: createWorker({ log, command, timeLimit: () => 60e3, ...options }) }
}

test('an import in a process of its own', async () => {
  const { worker, lines } = createWorld()
  const [done, period, failed, busy, crashed] = await Promise.all([
    worker.start('demo', { trigger: 'schedule' }),
    worker.start('demo', { trigger: 'web', from: '2026-01-01', to: '2026-01-31' }),
    worker.start('fails'), worker.start('busy'), worker.start('crashes'),
  ])
  assert.equal(done.code, 0)
  assert.equal(period.code, 0)
  assert.equal(failed.code, 1)
  assert.equal(busy.code, 75)
  assert.deepEqual(crashed, { code: null, reason: 'The process was ended by SIGKILL' })
  assert.ok(lines.includes('info demo: run demo --trigger schedule'))
  assert.ok(lines.includes('info demo: run demo --trigger web --from 2026-01-01 --to 2026-01-31'))
  assert.ok(lines.includes('error fails: It went wrong'))
})

test('a program that is missing', async () => {
  const { worker } = createWorld({ command: ['/nothing/here'] })
  assert.deepEqual(await worker.start('demo'), { code: null, reason: "The import couldn't be started" })
  await worker.stop()
})

test('an import that takes too long is stopped, by force if needed', async () => {
  const { worker, lines } = createWorld({ timeLimit: (id) => (id === 'patient' ? 60e3 : 1500), grace: 200 })
  const patient = worker.start('patient', { trigger: 'web', again: true })
  const [slow, stubborn] = await Promise.all([worker.start('slow'), worker.start('stubborn')])
  assert.equal(slow.code, null)
  assert.match(slow.reason, /took more than/)
  assert.match(stubborn.reason, /took more than/)
  assert.ok(lines.includes('info stubborn: No'), 'it was asked first')
  assert.ok(lines.includes('info patient: run patient --trigger web --again'))
  await worker.stop()
  assert.match((await patient).reason, /SIGTERM/, 'its own limit is longer')
})

test('stop ends what is running', async () => {
  const { worker } = createWorld({ grace: 200 })
  const run = worker.start('slow')
  await sleep(100)
  await worker.stop()
  assert.deepEqual(await run, { code: null, reason: 'The process was ended by SIGTERM' })
})
