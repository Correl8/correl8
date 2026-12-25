#!/usr/bin/env node
// Gives the bank transactions that the old adapter stored the ids that the new one gives. Until then, an export
// that has some of the same days would store those transactions a second time. Take a snapshot first.
//
//   node --env-file=.env scripts/repair/op-ids.js            counts, changes nothing
//   node --env-file=.env scripts/repair/op-ids.js --write    changes the ids
//
// It can be stopped and started again at any time.
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { setup } from 'correl8'
import { toEvents } from '../../adapters/op/index.js'

const INDEX = 'op-transaction'
const OLD_ID = /^(.+\.csv)-(\d+)$/i // the file and the number of the row
const PAGE = 1000

/** @param {import('correl8').Correl8} correl8 */
export async function renumber(correl8, { write = false } = {}) {
  const files = new Map()
  let others = 0
  for await (const { _id, _source } of documents(correl8.client, correl8.indexName(INDEX))) {
    const [, file, row] = OLD_ID.exec(_id) ?? []
    if (!file) others += 1
    else if (files.has(file)) files.get(file).push({ id: _id, row: Number(row), source: _source })
    else files.set(file, [{ id: _id, row: Number(row), source: _source }])
  }
  const counts = { files: files.size, old: 0, others, changed: 0 }
  const ids = new Set()
  for (const docs of files.values()) {
    docs.sort((a, b) => a.row - b.row)
    // Rows that look the same are numbered within a file, so all rows of a file go together
    const events = toEvents(docs.map(({ source }) => JSON.parse(source.event.original)))
    for (const { id } of events) ids.add(id)
    counts.old += docs.length
    if (!write) continue
    await correl8.indexAll(INDEX, docs.map(({ source }, i) => ({ id: events[i].id, source })))
    // From the end: if this is stopped halfway, the rows that are left get the same numbers next time
    for (let end = docs.length; end > 0; end -= PAGE) {
      await correl8.deleteAll(INDEX, docs.slice(Math.max(0, end - PAGE), end).reverse().map(({ id }) => id))
    }
    counts.changed += docs.length
  }
  return { ...counts, different: ids.size }
}

async function* documents(client, index) {
  let { id } = await client.openPointInTime({ index, keep_alive: '5m' })
  try {
    for (let search_after; ;) {
      const { hits: { hits }, pit_id } = await client.search({ pit: { id, keep_alive: '5m' }, size: PAGE, sort: [{ _shard_doc: 'asc' }], search_after })
      id = pit_id ?? id
      yield* hits
      if (hits.length < PAGE) return
      search_after = hits.at(-1).sort
    }
  } finally {
    await client.closePointInTime({ id })
  }
}

async function main() {
  const { values: { write } } = parseArgs({ options: { write: { type: 'boolean' } } })
  const { store, correl8 } = setup()
  store.close()
  try {
    const { files, old, others, different, changed } = await renumber(correl8, { write })
    console.log(`${old} transactions from ${files} files have an old id, ${others} have a new one`)
    if (different < old) console.log(`${old - different} of them are in more than one file, and are stored only once from now on`)
    if (write) console.log(`${changed} have got a new id`)
    else if (old) console.log('Nothing was changed. Take a snapshot, then add --write.')
  } finally {
    await correl8.close()
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) await main()
