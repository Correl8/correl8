// Everything Correl8 asks from Elasticsearch.
import { setTimeout as sleep } from 'node:timers/promises'
import { Client } from '@elastic/elasticsearch'
import { BulkError } from './errors.js'
import { createMapping, dynamicTemplates, missingFields } from './mapping.js'

const MAX_DOCS = 500
const MAX_BYTES = 5e6
const FEW = 10 // documents that deleteOthers() may always delete
const MOST_DELETED = 1 / 3 // of the index, if there are more
const MAX_IDS = 10_000 // that Elasticsearch takes in one clause
const ATTEMPTS = 5
const BUSY = new Set([429, 503])

export class Correl8 {
  /**
   * @param {object} options
   * @param {string} options.base prefix of all index names, such as "correl8-samuel"
   * @param {object} [options.elastic] options for the Elasticsearch client: node, auth …
   * @param {object} [options.client] a ready client, for tests
   * @param {number} [options.retryDelay] ms before the first retry; doubles each time
   */
  constructor({ base, elastic, client, retryDelay = 1000 }) {
    if (!base) throw new TypeError('Correl8 needs a base name for its indices')
    this.base = base
    this.client = client ?? new Client({ requestTimeout: 60_000, ...elastic })
    this.retryDelay = retryDelay
  }

  indexName(name) {
    return `${this.base}-${name}`.toLowerCase()
  }

  /** Creates the index, or adds the fields it lacks. */
  async ensureIndex(name, fields) {
    const index = this.indexName(name)
    const wanted = createMapping(fields)
    const templates = dynamicTemplates(fields)
    if (!await this.client.indices.exists({ index })) {
      try {
        await this.client.indices.create({ index, mappings: { properties: wanted, ...(templates.length && { dynamic_templates: templates }) } })
        return 'created'
      } catch (error) {
        // another process may have been faster
        if (error?.meta?.body?.error?.type !== 'resource_already_exists_exception') throw error
      }
    }
    // The name may be an alias (indices reindexed by the upgrade assistant), so don't look it up by name.
    const [current] = Object.values(await this.client.indices.getMapping({ index }))
    const properties = missingFields(wanted, current?.mappings?.properties)
    // Templates are replaced as a whole; only those of the adapter are kept.
    const newTemplates = templates.length && JSON.stringify(templates) !== JSON.stringify(current?.mappings?.dynamic_templates ?? [])
    if (!Object.keys(properties).length && !newTemplates) return 'unchanged'
    await this.client.indices.putMapping({ index, properties, ...(newTemplates && { dynamic_templates: templates }) })
    return 'extended'
  }

  /**
   * Stores documents given as {id, source}. Splits large sets, and waits when Elasticsearch is busy.
   * @returns {Promise<number>} how many were stored
   * @throws {BulkError} after trying all of them, if some were rejected
   */
  async indexAll(name, docs, { signal } = {}) {
    return this.#bulk(name, docs.map(({ id, source }) => ({
      id,
      lines: [{ index: id === undefined ? {} : { _id: String(id) } }, source],
    })), signal)
  }

  /** Deletes documents by id. Those that don't exist count as deleted. */
  async deleteAll(name, ids, { signal } = {}) {
    return this.#bulk(name, ids.map((id) => ({ id, lines: [{ delete: { _id: String(id) } }] })), signal)
  }

  async #bulk(name, items, signal) {
    const index = this.indexName(name)
    const rejected = []
    let done = 0
    for (const chunk of chunks(items)) {
      let waiting = chunk
      for (let attempt = 1; waiting.length; attempt++) {
        signal?.throwIfAborted()
        const { busy, failed } = await this.#send(index, waiting, attempt, signal)
        rejected.push(...failed)
        done += waiting.length - busy.length - failed.length
        waiting = busy
        if (busy.length) await sleep(this.retryDelay * 2 ** (attempt - 1), undefined, { signal })
      }
    }
    if (rejected.length) throw new BulkError(index, rejected, done)
    return done
  }

  async #send(index, items, attempt, signal) {
    const last = attempt >= ATTEMPTS
    let response
    try {
      response = await this.client.bulk({ index, operations: items.flatMap((item) => item.lines) }, { signal })
    } catch (error) {
      if (BUSY.has(error?.meta?.statusCode) && !last) return { busy: items, failed: [] }
      throw error
    }
    const busy = []
    const failed = []
    if (response.errors) {
      response.items.forEach((entry, i) => {
        const result = Object.values(entry)[0]
        if (!result.error) return // also a delete of something that isn't there
        if (BUSY.has(result.status) && !last) busy.push(items[i])
        else failed.push({ id: items[i].id, status: result.status, reason: reasonOf(result.error) })
      })
    }
    return { busy, failed }
  }

  /** The time of the newest document, or undefined if there is none. */
  async newest(name, { field = '@timestamp', filter, before } = {}) {
    const query = { bool: { filter: [] } }
    if (filter) query.bool.filter.push({ term: filter })
    if (before) query.bool.filter.push({ range: { [field]: { lte: new Date(before).toISOString() } } })
    const response = await this.client.search({
      index: this.indexName(name),
      ignore_unavailable: true,
      size: 0,
      query,
      aggs: { newest: { max: { field } } },
    })
    const value = response.aggregations?.newest?.value
    return value === null || value === undefined ? undefined : new Date(value)
  }

  /** Deletes the documents of a period: from `gte` up to, but not including, `lt`. */
  async deleteRange(name, { gte, lt } = {}) {
    if (!gte && !lt) throw new TypeError('deleteRange needs a start or an end')
    const range = {}
    if (gte) range.gte = new Date(gte).toISOString()
    if (lt) range.lt = new Date(lt).toISOString()
    const response = await this.client.deleteByQuery({
      index: this.indexName(name),
      query: { range: { '@timestamp': range } },
    }, { requestTimeout: 600_000 })
    return response.deleted
  }

  /**
   * Deletes the documents whose fields have one of the given values: {'demo.id': ['a', 'b']}.
   * @param {{gte?: *, lt?: *, except?: Array}} [options] only those of a period; not those with these ids
   */
  async deleteWhere(name, fields, { gte, lt, except = [] } = {}) {
    const filter = Object.entries(fields).map(([field, values]) => ({ terms: { [field]: [values].flat() } }))
    if (!filter.length) throw new TypeError('deleteWhere needs a field')
    if (gte || lt) filter.push({ range: { '@timestamp': { ...(gte && { gte }), ...(lt && { lt }) } } })
    const response = await this.client.deleteByQuery({
      index: this.indexName(name),
      query: { bool: { filter, must_not: withIds(except) } },
      conflicts: 'proceed',
    })
    return response.deleted
  }

  /**
   * Deletes all documents but these, or only those of a period: from `gte` up to, but not including, `lt`.
   * Refuses if that would be many: then it is likelier that the source gave only a part of what it has.
   */
  async deleteOthers(name, ids, period) {
    const index = this.indexName(name)
    const filter = period ? [{ range: { '@timestamp': period } }] : []
    const query = { bool: { filter, must_not: withIds(ids) } }
    const { count: others } = await this.client.count({ index, query })
    if (!others) return 0
    const { count: total } = await this.client.count({ index, query: { bool: { filter } } })
    if ((!ids.length && !period) || (others > FEW && others > total * MOST_DELETED)) {
      throw new Error(`${others} of ${total} documents in ${index} are not in the source any more. That is too many to delete without asking. If it is right, delete them on the command line: correl8 delete`)
    }
    const { deleted } = await this.client.deleteByQuery({ index, query, conflicts: 'proceed' })
    return deleted
  }

  async exists(name) {
    return this.client.indices.exists({ index: this.indexName(name) })
  }

  async close() {
    await this.client.close()
  }
}

/** Clauses that match the documents with these ids. */
function withIds(ids) {
  const clauses = []
  for (let i = 0; i < ids.length; i += MAX_IDS) clauses.push({ ids: { values: ids.slice(i, i + MAX_IDS).map(String) } })
  return clauses
}

function reasonOf(error) {
  const cause = error.caused_by?.reason
  // Elasticsearch quotes the value that it doesn't accept. That can be personal, and this text goes to logs and mails.
  return (cause ? `${error.reason} (${cause})` : error.reason ?? error.type)
    .replace(/Preview of field's value: '[^]*?'(?= \(|$)/, '').replace(/For input string: "[^"]*"/g, 'not a number')
    .replace(/failed to parse date field \[[^\]]*\]/g, 'failed to parse a date').trim()
}

function* chunks(items) {
  let chunk = []
  let bytes = 0
  for (const item of items) {
    const size = item.lines.reduce((sum, line) => sum + JSON.stringify(line).length, 0)
    if (chunk.length && (chunk.length >= MAX_DOCS || bytes + size > MAX_BYTES)) {
      yield chunk
      chunk = []
      bytes = 0
    }
    chunk.push(item)
    bytes += size
  }
  if (chunk.length) yield chunk
}
