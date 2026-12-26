import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { after, test } from 'node:test'
import { pathToFileURL } from 'node:url'
import { loadAdapters, Logger, setup, SettingsError } from '../src/index.js'
import { TEST_SECRET } from '../src/testkit.js'

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'correl8-setup-'))
after(() => fs.rmSync(root, { recursive: true }))
const core = pathToFileURL(path.resolve(import.meta.dirname, '../src/index.js')).href

function folder(name, adapters) {
  const directory = path.join(root, name)
  for (const [entry, { id = entry, title = entry }] of Object.entries(adapters)) {
    fs.mkdirSync(path.join(directory, entry), { recursive: true })
    fs.writeFileSync(path.join(directory, entry, 'index.js'), `import { defineAdapter } from '${core}'
export default defineAdapter({ id: '${id}', title: '${title}', indices: { x: { x: { n: 'long' } } }, window: { size: '1d', start: '1d' }, import() {} })`)
  }
  return directory
}

test('adapters come in the order of their titles; other folders and files are passed over', async () => {
  const directory = folder('good', { one: { title: 'Zebra' }, two: { title: 'Aardvark' } })
  fs.mkdirSync(path.join(directory, 'docs'))
  fs.writeFileSync(path.join(directory, 'package.json'), '{"type":"module"}')
  const adapters = await loadAdapters(directory)
  assert.deepEqual([...adapters.keys()], ['two', 'one'])
})

test('a folder and its adapter must have the same name', async () => {
  await assert.rejects(loadAdapters(folder('bad', { one: { id: 'other' } })), /must export an adapter with the id "one"/)
})

test('missing environment is named, and nothing is created', () => {
  const file = path.join(root, 'none.db')
  assert.throws(() => setup({ CORREL8_DB: file }), (error) => error instanceof SettingsError
    && /CORREL8_SECRET and CORREL8_BASE/.test(error.message))
  assert.equal(fs.existsSync(file), false)
})

test('the parts fit together, and the log hides the passwords', async () => {
  const lines = []
  const log = new Logger({ level: 'debug', write: (_, line) => lines.push(line) })
  const file = path.join(root, 'settings.db')
  const env = {
    CORREL8_SECRET: TEST_SECRET, CORREL8_BASE: 'test', CORREL8_DB: file, CORREL8_URL: 'https://me.example',
    ELASTIC_USERNAME: 'elastic', ELASTIC_PASSWORD: 'password-of-elastic',
  }
  const { store, correl8, connections, url } = setup(env, { log })
  try {
    assert.equal(url, 'https://me.example')
    assert.equal(connections.redirectUri, 'https://me.example/authcallback')
    assert.equal(correl8.indexName('demo'), 'test-demo')
    assert.equal(fs.statSync(file).mode & 0o077, 0) // nobody else may read the settings
    log.info(`${TEST_SECRET} password-of-elastic`)
    assert.equal(lines.join().includes(TEST_SECRET) || lines.join().includes('password-of-elastic'), false)
  } finally {
    store.close()
    await correl8.close()
  }
  assert.throws(() => setup({ ...env, ELASTIC_CA: 'missing.crt' }, { log, root }), /ELASTIC_CA: can't read .*missing\.crt \(ENOENT\)/)
  const caFile = path.join(root, 'ca.crt')
  fs.writeFileSync(caFile, 'invented certificate')
  const withCa = setup({ ...env, ELASTIC_CA: caFile }, { log })
  withCa.store.close()
  await withCa.correl8.close()
  const other = setup({ ...env, CORREL8_REDIRECT: 'https://old.example/authcallback' }, { log })
  assert.equal(other.connections.redirectUri, 'https://old.example/authcallback')
  other.store.close()
  await other.correl8.close()
})
