#!/usr/bin/env node
// Copies settings from the old *-config indices into the new settings file.
//
//   node --env-file=.env scripts/migrate-config.js           shows what would be copied, never a value
//   node --env-file=.env scripts/migrate-config.js --write   copies
//
// The old indices are only read. What the new file already has is kept, unless --overwrite.
// Sign-ins are not copied: Google needs a new client, and Withings, Netatmo and Oura give a new token
// every time, so the old adapters and the new ones would lock each other out. Sign in again instead.
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { CLIENT_SETTINGS, loadAdapters, ownerOf, parseSettings, setup } from 'correl8'

const client = { clientId: 'clientId', clientSecret: 'clientSecret' }
const client_ = { clientId: 'client_id', clientSecret: 'client_secret' }
/** Old index → who gets the settings, and new name: old name. The first index that has them wins. */
const SOURCES = [
  { from: 'rescuetime', to: 'rescuetime', names: { key: 'key' } },
  { from: 'tracktime', to: 'tracktime', names: { url: 'url' } },
  { from: 'expense', to: 'expense', names: { url: 'url' } },
  { from: 'googlesheets-car', to: 'car', names: { sheetId: 'sheetID', range: 'range' } },
  { from: 'googlesheets-water', to: 'water', names: { sheetId: 'sheetID', range: 'range' } },
  { from: 'op-transaction', to: 'op', names: { inputDir: 'inputDir', outputDir: 'outputDir' } },
  { from: 'neurio-appliances', to: 'neurio', names: client },
  { from: 'lastfm-recent', to: 'lastfm', names: { clientId: 'clientId', username: 'username' } },
  { from: 'withings-measure', to: ownerOf('withings'), names: client },
  { from: 'withings', to: ownerOf('withings'), names: client },
  { from: 'withings-body', to: ownerOf('withings'), names: client },
  { from: 'netatmo', to: ownerOf('netatmo'), names: client },
  { from: 'oura-daily-activity', to: ownerOf('oura'), names: client_ },
  { from: 'oura2-sleep-summary', to: ownerOf('oura'), names: client_ },
  { from: 'oura-sleep-summary', to: ownerOf('oura'), names: client_ },
]

/**
 * @param {Map<string, object>} documents old settings by their id without the base name and "-config"
 * @returns {{from: string, to: string, values: object, problems: object}[]}
 */
export function planMigration(documents, adapters) {
  const plan = new Map()
  for (const { from, to, names } of SOURCES) {
    const old = documents.get(from)
    const schema = to.startsWith('@') ? CLIENT_SETTINGS : adapters.get(to)?.settings
    if (!old || !schema || plan.has(to)) continue
    const input = Object.fromEntries(Object.entries(names)
      .map(([name, oldName]) => [name, old[oldName]])
      .filter(([, value]) => value !== undefined && value !== null && value !== ''))
    if (!Object.keys(input).length) continue
    const { values, errors: problems } = parseSettings(schema, input)
    plan.set(to, { from, to, values, problems })
  }
  return [...plan.values()]
}

/** Saves the plan. Returns what was done, by name only. */
export function applyMigration(plan, { store, adapters, write = false, overwrite = false }) {
  return plan.map(({ from, to, values, problems }) => {
    const schema = to.startsWith('@') ? CLIENT_SETTINGS : adapters.get(to).settings
    const current = store.settings(to)
    const kept = overwrite ? [] : Object.keys(values).filter((name) => current[name] !== undefined)
    const copied = Object.keys(values).filter((name) => !kept.includes(name))
    if (write && copied.length) {
      store.saveSettings(to, Object.fromEntries(copied.map((name) => [name, values[name]])), schema)
    }
    return { from, to, copied, kept, problems: Object.keys(problems) }
  })
}

async function readOld(correl8) {
  const prefix = correl8.indexName('')
  const { hits: { hits } } = await correl8.client.search({
    index: `${prefix}*-config`, size: 500, ignore_unavailable: true, allow_no_indices: true,
  })
  // A few indices also have documents with random ids, which the old framework never read.
  return new Map(hits.filter(({ _id }) => _id.startsWith(prefix) && _id.endsWith('-config'))
    .map(({ _id, _source }) => [_id.slice(prefix.length, -'-config'.length), _source]))
}

async function main() {
  const { values: { write, overwrite } } = parseArgs({ options: { write: { type: 'boolean' }, overwrite: { type: 'boolean' } } })
  const root = fileURLToPath(new URL('..', import.meta.url))
  const adapters = await loadAdapters(path.join(root, 'adapters'))
  const { store, correl8 } = setup(process.env, { root })
  try {
    const report = applyMigration(planMigration(await readOld(correl8), adapters), { store, adapters, write, overwrite })
    for (const { from, to, copied, kept, problems } of report) {
      const parts = [
        copied.length && `${write ? 'copied' : 'would copy'} ${copied.join(', ')}`,
        kept.length && `kept ${kept.join(', ')}`,
        problems.length && `not usable: ${problems.join(', ')}`,
      ].filter(Boolean)
      console.log(`${from} → ${to}: ${parts.join('; ')}`)
    }
    if (!report.length) console.log('No old settings found.')
    else if (!write) console.log('\nNothing was saved. Add --write to copy.')
  } finally {
    store.close()
    await correl8.close()
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) await main()
