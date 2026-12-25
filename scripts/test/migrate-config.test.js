import assert from 'node:assert/strict'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { loadAdapters, Store } from 'correl8'
import { TEST_SECRET } from 'correl8/testkit'
import { applyMigration, planMigration } from '../migrate-config.js'

const adapters = await loadAdapters(fileURLToPath(new URL('../../adapters', import.meta.url)))
const OLD = new Map(Object.entries({
  rescuetime: { key: 'invented-key' },
  tracktime: { url: 'https://me:invented@time.example/entries' },
  'googlesheets-car': { sheetID: 'sheet-1', range: 'A2:H', installed: { client_id: 'old' }, credentials: { refresh_token: 'old' } },
  // a string that was once saved letter by letter
  'withings-body': { 0: 'h', 1: 't', clientId: 'second', clientSecret: 'second-secret' },
  'withings-measure': { clientId: 'first', clientSecret: 'first-secret', access_token: 'a', refresh_token: 'r', url: { href: 'x' } },
  'oura-daily-activity': { client_id: 'ring', client_secret: 'ring-secret', refresh_token: 'r' },
  expense: { url: 'not an address' },
  nordpool: { area: 'FI' },
}))

function migrate(options, store = new Store({ file: ':memory:', secretKey: TEST_SECRET })) {
  return { store, report: applyMigration(planMigration(OLD, adapters), { store, adapters, ...options }) }
}

test('settings get their new names; sign-ins and retired adapters are left out', () => {
  const { store } = migrate({ write: true })
  assert.deepEqual(store.settings('rescuetime'), { key: 'invented-key' })
  assert.equal(store.settings('tracktime').url, 'https://me:invented@time.example/entries')
  assert.deepEqual(store.settings('car'), { sheetId: 'sheet-1', range: 'A2:H' })
  assert.deepEqual(store.settings('@withings'), { clientId: 'first', clientSecret: 'first-secret' })
  assert.deepEqual(store.settings('@oura'), { clientId: 'ring', clientSecret: 'ring-secret' })
  for (const provider of ['google', 'withings', 'oura']) assert.equal(store.tokens(provider), undefined)
  assert.deepEqual(store.settings('@google'), {})
  assert.deepEqual(store.settings('nordpool'), {})
})

test('without --write nothing is saved, and the report has no values', () => {
  const { store, report } = migrate({})
  assert.deepEqual(store.settings('rescuetime'), {})
  assert.deepEqual(report.find(({ to }) => to === 'rescuetime'), { from: 'rescuetime', to: 'rescuetime', copied: ['key'], kept: [], problems: [] })
  assert.deepEqual(report.find(({ to }) => to === 'expense').problems, ['url'])
  assert.doesNotMatch(JSON.stringify(report), /invented|secret-|sheet-1/)
})

test('what is already there is kept, unless told otherwise', () => {
  const { store } = migrate({ write: true })
  store.saveSettings('rescuetime', { key: 'newer' }, adapters.get('rescuetime').settings)
  assert.deepEqual(migrate({ write: true }, store).report.find(({ to }) => to === 'rescuetime').kept, ['key'])
  assert.equal(store.settings('rescuetime').key, 'newer')
  migrate({ write: true, overwrite: true }, store)
  assert.equal(store.settings('rescuetime').key, 'invented-key')
})
