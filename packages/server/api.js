// The JSON API of the web interface. See docs/web-api.md.
import express from 'express'
import { CipherError, ConnectError, describeAdapter, LockedError, ownerOf, parseSettings } from 'correl8'
import { parseCron } from './scheduler.js'
import { createCleaner } from './secrets.js'

const MOST_RUNS = 1000

/** Something the user can put right. */
class Refusal extends Error {
  constructor(status, message, fields) {
    super(message)
    this.status = status
    this.fields = fields
  }
}

export function createApi({ adapters, store, connections, log, url, scheduler, auth, now }) {
  const providers = new Map() // id -> the adapters that use it
  for (const adapter of adapters.values()) {
    if (!adapter.connection) continue
    const { provider } = adapter.connection
    providers.set(provider, [...(providers.get(provider) ?? []), adapter])
  }
  const cleanerFor = (list) => createCleaner({ store, log, adapters: list })

  // With another CORREL8_SECRET than before, secrets can't be read. The user must still be able to
  // see the form and give them again; the health of the adapter tells what is wrong.
  function readable(read, otherwise) {
    try {
      return read()
    } catch (error) {
      if (!(error instanceof CipherError)) throw error
      return otherwise
    }
  }

  // What the answers look like

  function describeSettings(owner, schema) {
    const stored = readable(() => store.settings(owner), {})
    return Object.entries(schema).map(([name, setting]) => {
      const { type = 'string', label, help, required = false, secret = false, options } = setting
      const described = { name, type, label, help, required, secret }
      if (options) described.options = options.map((option) => (typeof option === 'object' ? option : { value: option, label: String(option) }))
      if (secret) return { ...described, set: stored[name] !== undefined }
      return { ...described, value: stored[name] ?? setting.default ?? null, default: setting.default }
    })
  }

  function statusOf(provider, scopes) {
    return readable(() => connections.status(provider, scopes), { title: provider, signIn: !connections.settingsOf(provider).key, configured: false, connected: false, refused: false, scopes: [] })
  }

  // A run whose process died stays "running" in the store until the next one
  function toRun({ id, trigger, started, finished, status, indexed, windows }, alive) {
    return { id, trigger, started, finished: finished ?? null, status: status === 'running' && !alive ? 'failed' : status, indexed, windows }
  }

  function summary(adapter, clean = cleanerFor([adapter])) {
    const state = describeAdapter(adapter, { store, connections }, now())
    const { id, title, description, kind, health, enabled, lastRun } = state
    // The scheduler knows a run a moment before its process has started
    const running = state.running || Boolean(scheduler.isRunning?.(id))
    return {
      id, title, description, kind, health, message: clean(state.message), enabled,
      cron: kind === 'receiver' ? null : state.cron,
      nextRun: (enabled && kind !== 'receiver' && scheduler.nextRun(id)) || null,
      newestEvent: state.newestEvent ?? null,
      running,
      lastRun: lastRun ? toRun(lastRun, running) : null,
    }
  }

  function details(adapter) {
    const { provider, scopes } = adapter.connection ?? {}
    const { title, signIn, configured, connected, refused } = provider ? statusOf(provider, scopes) : {}
    return {
      ...summary(adapter),
      settings: describeSettings(adapter.id, adapter.settings),
      connection: provider ? { provider, title, signIn, configured, connected, refused } : null,
      periods: Boolean(adapter.window),
      suggestedCron: adapter.schedule,
      ...(adapter.kind === 'receiver' && { receiveUrl: new URL(`/receive/${adapter.id}`, url).href }),
    }
  }

  function connection(provider) {
    const { title, signIn, configured, connected, refused, scopes } = statusOf(provider)
    return {
      provider, title, signIn, configured, connected, refused, scopes,
      settings: describeSettings(ownerOf(provider), connections.settingsOf(provider)),
      adapters: providers.get(provider).map((adapter) => adapter.id),
      redirectUri: connections.redirectUri,
    }
  }

  // What the requests say

  function adapterOf(req) {
    const adapter = adapters.get(req.params.id)
    if (!adapter) throw new Refusal(404, 'There is no such adapter')
    return adapter
  }

  function importOf(req) {
    const adapter = adapterOf(req)
    if (adapter.kind === 'receiver') throw new Refusal(400, `${adapter.title} sends its data here by itself, so it has no schedule and nothing to run`)
    return adapter
  }

  function providerOf(req) {
    if (!providers.has(req.params.provider)) throw new Refusal(404, 'There is no such connection')
    return req.params.provider
  }

  function bodyOf(req) {
    const { body = {} } = req
    if (Array.isArray(body)) throw new Refusal(400, 'Expected an object')
    return body
  }

  function saveSettings(owner, schema, input) {
    const known = Object.fromEntries(Object.entries(input).filter(([name]) => Object.hasOwn(schema, name)))
    const { values, errors } = parseSettings(schema, known)
    for (const name of Object.keys(input)) if (!Object.hasOwn(schema, name)) errors[name] = 'Unknown setting'
    if (Object.keys(errors).length) throw new Refusal(400, 'Some of the settings are wrong', errors)
    log.hide(Object.keys(values).filter((name) => schema[name].secret).map((name) => values[name]))
    store.saveSettings(owner, values, schema)
  }

  function refuseUnlessReady(adapter) {
    const { health, message } = describeAdapter(adapter, { store, connections }, now())
    if (health === 'unconfigured') throw new Refusal(400, cleanerFor([adapter])(message))
  }

  /** A wrong key is best found while the user still has the page open. The status tells if it was refused. */
  async function tryKey(provider) {
    const { signIn, configured } = statusOf(provider)
    if (signIn || !configured) return
    try {
      await connections.accessToken(provider)
    } catch (error) {
      if (!(error instanceof ConnectError)) log.warn('A new key could not be tried:', error)
    }
  }

  const refresh = (provider) => {
    for (const { id } of providers.get(provider) ?? []) scheduler.refresh?.(id)
  }

  const router = express.Router()
  const json = express.json({ limit: '100kb' })

  router.use((req, res, next) => {
    res.set('Cache-Control', 'no-store')
    next()
  })
  router.use(auth.readSession, auth.requireHeader)
  router.get('/session', auth.session)
  router.post('/login', json, auth.login)
  router.use(auth.requireUser, json) // in this order: strangers don't get their bodies read
  router.post('/logout', auth.logout)
  router.post('/password', auth.changePassword)

  router.get('/adapters', (req, res) => {
    const all = [...adapters.values()]
    const clean = cleanerFor(all)
    res.json(all.map((adapter) => summary(adapter, clean)))
  })

  router.get('/adapters/:id', (req, res) => {
    res.json(details(adapterOf(req)))
  })

  router.put('/adapters/:id/settings', (req, res) => {
    const adapter = adapterOf(req)
    saveSettings(adapter.id, adapter.settings, bodyOf(req))
    scheduler.refresh?.(adapter.id)
    res.json(details(adapter))
  })

  router.put('/adapters/:id/schedule', (req, res) => {
    const adapter = importOf(req)
    const old = store.schedule(adapter.id)
    const { cron = old.cron, enabled = old.enabled } = bodyOf(req)
    if (typeof enabled !== 'boolean') throw new Refusal(400, 'enabled must be true or false', { enabled: 'Must be true or false' })
    const line = cron || undefined // nothing: go back to the suggested one
    if (line) {
      try {
        parseCron(line)
      } catch (error) {
        throw new Refusal(400, `This schedule isn't valid: ${error.message}`, { cron: error.message })
      }
    }
    if (enabled) {
      if (!line && !adapter.schedule) throw new Refusal(400, 'Choose when to run', { cron: 'Choose when to run' })
      refuseUnlessReady(adapter)
    }
    store.saveSchedule(adapter.id, { cron: line?.trim(), enabled })
    scheduler.refresh?.(adapter.id)
    res.json(details(adapter))
  })

  router.get('/adapters/:id/runs', (req, res) => {
    const adapter = adapterOf(req)
    const limit = Number(req.query.limit ?? 50)
    if (!Number.isInteger(limit) || limit < 1) throw new Refusal(400, 'limit must be a positive number')
    const clean = cleanerFor([adapter])
    const { running } = summary(adapter, clean)
    res.json(store.runs(adapter.id, Math.min(limit, MOST_RUNS)).map((run, i) => {
      const alive = running && i === 0
      const error = run.status === 'running' && !alive ? 'The process ended before the run did' : run.error
      return { ...toRun(run, alive), error: error ? clean(error) : null }
    }))
  })

  router.post('/adapters/:id/runs', (req, res) => {
    const adapter = importOf(req)
    const { again = false, ...days } = bodyOf(req)
    if (typeof again !== 'boolean') throw new Refusal(400, 'again must be true or false')
    const period = parsePeriod(days)
    if (period.from && !adapter.window) throw new Refusal(400, `${adapter.title} has no periods: it reads everything, or what has changed`)
    if (again && adapter.window) throw new Refusal(400, 'Choose the days to read again')
    refuseUnlessReady(adapter)
    try {
      scheduler.runNow(adapter.id, { ...period, ...(again && { again }) })
    } catch (error) {
      if (error instanceof LockedError) throw new Refusal(409, `${adapter.title} is already running`)
      throw error
    }
    res.status(202).json({ ok: true })
  })

  router.get('/connections', (req, res) => {
    res.json([...providers.keys()].map(connection))
  })

  router.put('/connections/:provider/settings', async (req, res) => {
    const provider = providerOf(req)
    saveSettings(ownerOf(provider), connections.settingsOf(provider), bodyOf(req))
    await tryKey(provider)
    refresh(provider)
    res.json(connection(provider))
  })

  router.post('/connections/:provider/signin', (req, res) => {
    const provider = providerOf(req)
    const { adapter: id } = bodyOf(req)
    const users = providers.get(provider).filter((adapter) => !id || adapter.id === id)
    if (!users.length) throw new Refusal(400, 'This adapter does not use the connection')
    const { title, signIn, configured } = statusOf(provider)
    if (!signIn) throw new Refusal(400, `${title} has no sign-in. It needs an API key.`)
    if (!configured) throw new Refusal(400, `${title}: the client ID and secret are missing`)
    res.json({ url: connections.authorizeUrl(provider, [...new Set(users.flatMap((adapter) => adapter.connection.scopes))]) })
  })

  router.delete('/connections/:provider', async (req, res) => {
    const provider = providerOf(req)
    await connections.disconnect(provider)
    refresh(provider)
    res.json(connection(provider))
  })

  router.use((req, res) => res.status(404).json({ error: 'Not found' }))

  router.use((error, req, res, next) => {
    if (!(error instanceof Refusal)) return next(error)
    res.status(error.status).json({ error: error.message, fields: error.fields })
  })

  /** The provider sends the browser here after a sign-in. */
  async function callback(req, res) {
    res.set('Cache-Control', 'no-store')
    let result
    try {
      const { provider } = await connections.handleCallback(req.originalUrl)
      refresh(provider)
      result = `connected=${encodeURIComponent(provider)}`
    } catch (error) {
      log.warn('A sign-in failed:', error)
      result = `error=${encodeURIComponent(cleanerFor([...adapters.values()])(error.message))}`
    }
    // Providers may know another address of this server than the one the user has a session on
    const home = new URL(connections.redirectUri).origin === new URL(url).origin ? '' : new URL(url).origin
    res.redirect(303, `${home}/#/connections?${result}`)
  }

  return { router, callback }
}

function parsePeriod({ from, to }) {
  const fields = {}
  for (const [name, day] of Object.entries({ from, to })) if (day && !isDay(day)) fields[name] = 'Must be a date'
  if (to && !from) fields.from = 'Choose the first day too'
  if (from && to && !Object.keys(fields).length && from > to) fields.to = 'Must not be before the first day'
  if (Object.keys(fields).length) throw new Refusal(400, "This period isn't valid", fields)
  return { from: from || undefined, to: to || undefined }
}

// JavaScript turns 31 February into 3 March
function isDay(text) {
  if (typeof text !== 'string' || !/^\d{4}-\d\d-\d\d$/.test(text)) return false
  const date = new Date(`${text}T00:00:00Z`)
  return !Number.isNaN(date.getTime()) && date.toISOString().startsWith(text)
}
