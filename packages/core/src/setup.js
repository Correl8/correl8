// Puts the parts together from the environment. Used by the command line and the web server.
import fs from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { Correl8 } from './client.js'
import { Connections } from './connections.js'
import { SettingsError } from './errors.js'
import { Logger } from './log.js'
import { PROVIDERS } from './providers.js'
import { Store } from './store.js'

/** Loads every folder that has an index.js. Returns a Map from id to adapter, in the order of titles. */
export async function loadAdapters(directory) {
  const adapters = []
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const file = path.join(directory, entry.name, 'index.js')
    if (!entry.isDirectory() || !fs.existsSync(file)) continue
    const { default: adapter } = await import(pathToFileURL(file))
    if (adapter?.id !== entry.name) throw new Error(`${file} must export an adapter with the id "${entry.name}"`)
    adapters.push(adapter)
  }
  return new Map(adapters.sort((a, b) => a.title.localeCompare(b.title)).map((adapter) => [adapter.id, adapter]))
}

/**
 * Environment:
 *   CORREL8_SECRET      key for the stored secrets, at least 32 characters
 *   CORREL8_BASE        prefix of the index names, such as correl8-samuel
 *   CORREL8_DB          the settings file; default data/correl8.db. A relative path begins from `root`
 *   CORREL8_URL         public address of the web interface, for sign-ins
 *   CORREL8_REDIRECT    where providers send the user back; default CORREL8_URL/authcallback
 *   ELASTIC_NODE, ELASTIC_USERNAME, ELASTIC_PASSWORD or ELASTIC_API_KEY
 *   LOG_LEVEL           debug, info, warn or error
 *
 * @param {object} [env]
 * @param {{log?: Logger, root?: string}} [options] root: the folder of the installation, so that all programs
 *   use the same settings file wherever they are started
 */
export function setup(env = process.env, { log = new Logger({ level: env.LOG_LEVEL }), root = process.cwd() } = {}) {
  const missing = ['CORREL8_SECRET', 'CORREL8_BASE'].filter((name) => !env[name])
  if (missing.length) throw new SettingsError(`Set ${missing.join(' and ')} in the environment or in .env`)
  const url = env.CORREL8_URL ?? 'http://localhost:6838'
  log.hide(env.CORREL8_SECRET, env.ELASTIC_PASSWORD, env.ELASTIC_API_KEY)
  const ca = env.ELASTIC_CA && readCa(path.resolve(root, env.ELASTIC_CA))

  const store = new Store({ file: path.resolve(root, env.CORREL8_DB ?? 'data/correl8.db'), secretKey: env.CORREL8_SECRET })
  const correl8 = new Correl8({
    base: env.CORREL8_BASE,
    elastic: {
      node: env.ELASTIC_NODE ?? 'http://localhost:9200',
      ...(ca && { tls: { ca } }),
      ...(env.ELASTIC_API_KEY
        ? { auth: { apiKey: env.ELASTIC_API_KEY } }
        : env.ELASTIC_USERNAME && { auth: { username: env.ELASTIC_USERNAME, password: env.ELASTIC_PASSWORD } }),
    },
  })
  const connections = new Connections({
    store, providers: PROVIDERS, log, redirectUri: env.CORREL8_REDIRECT ?? new URL('/authcallback', url).href,
  })
  return { store, correl8, connections, log, url }
}

/** The certificate that Elasticsearch's own https certificate is signed with (http_ca.crt). */
function readCa(file) {
  try {
    return fs.readFileSync(file, 'utf8')
  } catch (error) {
    throw new SettingsError(`ELASTIC_CA: can't read ${file} (${error.code})`)
  }
}
