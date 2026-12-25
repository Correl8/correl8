#!/usr/bin/env node
// Repairs documents that the old adapters wrote wrong. Take a snapshot first.
//
//   node --env-file=.env scripts/repair/repair.js                          lists the repairs
//   node --env-file=.env scripts/repair/repair.js overland                 counts what is wrong, changes nothing
//   node --env-file=.env scripts/repair/repair.js overland --sample 5000   the same from random documents
//   node --env-file=.env scripts/repair/repair.js overland --write         repairs
//       --from 2024-01 --to 2024-06    only these months, both included
//
// It can be stopped and started again at any time: documents that are right are left alone.
import path from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { setup } from 'correl8'
import dayjs from 'dayjs'
import { difference, paths, REPAIRS } from './repairs.js'

const PAGE = 2000
const PAUSE = 100 // ms between pages that were changed, so that the cluster can do its other work

/** Reads the hits of one page and repairs them. Adds to `counts`. */
async function repairPage(client, index, hits, fix, counts, write) {
  const operations = []
  for (const { _id, _source } of hits) {
    counts.read++
    let patch
    try {
      patch = difference(_source, fix(_source))
    } catch {
      counts.unusable++
      continue
    }
    if (!patch) continue
    counts.wrong++
    for (const name of paths(patch)) counts.fields[name] = (counts.fields[name] ?? 0) + 1
    operations.push({ update: { _id, retry_on_conflict: 3 } }, { doc: patch })
  }
  if (!write || !operations.length) return
  const { errors, items } = await client.bulk({ index, operations })
  if (errors) throw new Error(`Some documents could not be saved: ${items.find(({ update }) => update.error).update.error.reason}`)
  counts.saved += items.length
  await sleep(PAUSE)
}

/**
 * @param {object} client Elasticsearch
 * @param {string} index
 * @param {{reads: string[], fix: Function}} repair
 */
export async function repairIndex(client, index, { reads, fix }, { write = false, sample, from, to, onMonth } = {}) {
  const counts = { read: 0, wrong: 0, saved: 0, unusable: 0, fields: {} }
  if (sample) {
    if (write) throw new Error('--sample is only for counting')
    const { hits: { hits } } = await client.search({
      index, size: Math.min(sample, 10_000), _source: reads, query: { function_score: { random_score: {} } },
    })
    await repairPage(client, index, hits, fix, counts, false)
    return counts
  }
  const { aggregations: { first, last }, hits: { total } } = await client.search({
    index, size: 0, track_total_hits: true,
    aggs: { first: { min: { field: '@timestamp' } }, last: { max: { field: '@timestamp' } } },
  })
  counts.total = total.value
  if (first.value === null) return counts
  const end = to ? dayjs(`${to}-01`).add(1, 'month') : dayjs(last.value).add(1, 'ms')
  for (let month = from ? dayjs(`${from}-01`) : dayjs(first.value).startOf('month'); month.isBefore(end); month = month.add(1, 'month')) {
    const before = counts.wrong
    let { id } = await client.openPointInTime({ index, keep_alive: '5m' })
    try {
      for (let search_after; ;) {
        const { hits: { hits }, pit_id } = await client.search({
          pit: { id, keep_alive: '5m' }, size: PAGE, _source: reads, sort: [{ _shard_doc: 'asc' }], search_after, track_total_hits: false,
          query: { range: { '@timestamp': { gte: month.toISOString(), lt: month.add(1, 'month').toISOString() } } },
        })
        id = pit_id ?? id
        await repairPage(client, index, hits, fix, counts, write)
        if (hits.length < PAGE) break
        search_after = hits.at(-1).sort
      }
    } finally {
      await client.closePointInTime({ id })
    }
    onMonth?.(month.format('YYYY-MM'), counts.wrong - before)
  }
  return counts
}

async function main() {
  const { values: { write, sample, from, to }, positionals: [name, ...rest] } = parseArgs({
    allowPositionals: true,
    options: { write: { type: 'boolean' }, sample: { type: 'string' }, from: { type: 'string' }, to: { type: 'string' } },
  })
  if (!name) {
    for (const [index, { why }] of Object.entries(REPAIRS)) console.log(`${index.padEnd(26)}${why}`)
    return
  }
  const wrong = [from, to].find((month) => month !== undefined && !/^\d{4}-(0[1-9]|1[0-2])$/.test(month))
  if (rest.length || !Object.hasOwn(REPAIRS, name) || wrong !== undefined || (sample && !(Number(sample) > 0))) {
    console.error(wrong !== undefined ? `Not a month (YYYY-MM): ${wrong}` : 'See the top of this file for how to use it')
    process.exitCode = 2
    return
  }
  const { store, correl8 } = setup()
  store.close()
  try {
    const counts = await repairIndex(correl8.client, correl8.indexName(name), REPAIRS[name], {
      write, from, to, sample: sample && Number(sample),
      onMonth: (month, n) => n && console.log(`${month}  ${n}${write ? ' repaired' : ' wrong'}`),
    })
    console.log(`\n${name}: ${counts.read} read, ${counts.wrong} wrong${write ? `, ${counts.saved} repaired` : ''}${counts.unusable ? `, ${counts.unusable} without the fields to repair from` : ''}`)
    for (const [field, n] of Object.entries(counts.fields)) console.log(`  ${field}: ${n}`)
    if (!write && counts.wrong) console.log('Nothing was changed. Take a snapshot, then add --write.')
  } finally {
    await correl8.close()
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) await main()
