// The commands. Returns the exit code, and prints nothing when an import goes well: cron and
// systemd mail whatever is printed.
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import {
  describeAdapter, describeError, loadAdapters, LockedError, Logger, ownerOf, parseSettings, runAdapter,
  setup, SettingsError,
} from 'correl8'
import { parsePeriod } from './dates.js'
import { createPrompt } from './prompt.js'
import { table } from './table.js'

export const EXIT = Object.freeze({ ok: 0, failed: 1, usage: 2, locked: 75 })
const ROOT = fileURLToPath(new URL('../../..', import.meta.url))

const USAGE = `Usage: correl8 <command>

  list                       all adapters and how they are
  status                     only those that need attention; exit code 1 if there are any
  run <adapter>              import what is new
      --all                  go on until everything is imported, however long it takes
      --from, --to           import this period instead (YYYY-MM-DD, both days included)
      --again                forget what has been read and begin from the beginning; for adapters without periods
  settings <adapter>         ask for the settings, or set them with --set name=value
  connect <adapter>          sign in to the service the adapter reads, or give its key
  schedule <adapter> on|off  switch the scheduled import on or off
      --cron "15 * * * *"    and choose when
  init <adapter>             create the indices, or add new fields to them
  delete <adapter>           delete documents: needs --from, --to or both
      --yes                  without asking
  user <name>                create an account for the web interface, or give it a new password

  -v, --verbose              say what is going on

Exit codes: 0 done, 1 failed, 2 wrong usage or missing settings, 75 already running`

const OPTIONS = {
  again: { type: 'boolean' },
  all: { type: 'boolean' },
  from: { type: 'string' },
  to: { type: 'string' },
  set: { type: 'string', multiple: true },
  cron: { type: 'string' },
  trigger: { type: 'string' },
  yes: { type: 'boolean' },
  verbose: { type: 'boolean', short: 'v' },
  help: { type: 'boolean', short: 'h' },
}
// Which options a command understands. Others are an error: a forgotten one must not be ignored.
const COMMANDS = {
  list: { run: list, options: [] },
  status: { run: status, options: [] },
  run: { run: runImport, adapter: true, options: ['again', 'all', 'from', 'to', 'trigger'] },
  settings: { run: editSettings, adapter: true, options: ['set'] },
  connect: { run: connect, adapter: true, options: [] },
  schedule: { run: schedule, adapter: true, options: ['cron'], values: 1 },
  init: { run: init, adapter: true, options: [] },
  delete: { run: remove, adapter: true, options: ['from', 'to', 'yes'] },
  user: { run: user, options: [], values: 1 },
}

class UsageError extends Error {}

/**
 * @param {string[]} argv
 * @param {object} [io] everything a test wants to replace
 */
export async function main(argv, io = {}) {
  const out = io.out ?? ((line) => process.stdout.write(`${line}\n`))
  const err = io.err ?? ((line) => process.stderr.write(`${line}\n`))
  let parts
  try {
    const { command, values, positionals } = parseCommand(argv)
    if (!command) {
      out(USAGE)
      return values.help ? EXIT.ok : EXIT.usage
    }
    const log = io.log ?? new Logger({ level: values.verbose ? 'debug' : 'warn', write: (_, line) => err(line) })
    const adapters = io.adapters ?? await loadAdapters(path.join(ROOT, 'adapters'))
    const adapter = command.adapter ? findAdapter(adapters, positionals.shift()) : undefined
    if (positionals.length > (command.values ?? 0)) throw new UsageError(`Unexpected: ${positionals.slice(command.values ?? 0).join(' ')}`)
    parts = io.parts ?? setup(io.env ?? process.env, { log, root: ROOT })
    const ask = io.ask ?? createPrompt()
    return await command.run({ ...parts, log, adapters, adapter, values, positionals, out, err, ask, signal: io.signal, io }) ?? EXIT.ok
  } catch (error) {
    if (error instanceof UsageError) err(`${error.message}\nSee correl8 --help`)
    else err(parts?.log ? parts.log.redact(describeError(error)) : describeError(error))
    if (error instanceof LockedError) return EXIT.locked
    return error instanceof UsageError || error instanceof SettingsError ? EXIT.usage : EXIT.failed
  } finally {
    // A new token may be on its way, also when the import was stopped
    await parts?.connections.settled()
    if (!io.parts) {
      await parts?.correl8.close()
      parts?.store.close()
    }
  }
}

function parseCommand(argv) {
  let parsed
  try {
    parsed = parseArgs({ args: argv, options: OPTIONS, allowPositionals: true, strict: true })
  } catch (error) {
    throw new UsageError(error.message)
  }
  const { values, positionals } = parsed
  const name = positionals.shift()
  if (!name || values.help) return { values, positionals }
  const command = Object.hasOwn(COMMANDS, name) ? COMMANDS[name] : undefined
  if (!command) throw new UsageError(`Unknown command: ${name}`)
  for (const option of Object.keys(values)) {
    if (option !== 'verbose' && !command.options.includes(option)) throw new UsageError(`${name} has no option --${option}`)
  }
  return { command, values, positionals }
}

function findAdapter(adapters, id) {
  if (!id) throw new UsageError('Which adapter?')
  const adapter = adapters.get(id)
  if (!adapter) throw new UsageError(`There is no adapter "${id}". There are: ${[...adapters.keys()].join(', ')}`)
  return adapter
}

const describeAll = ({ adapters, store, connections }) => [...adapters.values()].map((a) => describeAdapter(a, { store, connections }))
const stamp = (date) => (date ? date.toLocaleString('sv-SE').slice(0, 16) : '')

function list(context) {
  context.out(table(['', 'adapter', 'newest data', 'last run', 'schedule', ''], describeAll(context).map((a) => [
    a.health, a.id, stamp(a.newestEvent), stamp(a.lastRun?.started), a.enabled ? a.cron ?? '' : 'off', a.message,
  ])))
}

function status(context) {
  const bad = describeAll(context).filter((a) => a.health === 'failing' || a.health === 'stale' || (a.enabled && a.health === 'unconfigured'))
  if (!bad.length) return EXIT.ok
  context.out(table(['', 'adapter', 'newest data', ''], bad.map((a) => [a.health, a.id, stamp(a.newestEvent), a.message])))
  return EXIT.failed
}

async function runImport({ adapter, store, correl8, connections, log, values, signal, io, out }) {
  if (adapter.kind === 'receiver') throw new UsageError(`${adapter.title} sends its data to the web server: there is nothing to run`)
  if (values.to && !values.from) throw new UsageError('--to needs --from')
  if (values.all && values.from) throw new UsageError('Use either --all or --from')
  if (values.from && !adapter.window) throw new UsageError(`${adapter.title} has no periods. To read everything again: correl8 run ${adapter.id} --again`)
  if (values.again && adapter.window) throw new UsageError(`To read again: correl8 run ${adapter.id} --from YYYY-MM-DD`)
  const { gte: from, lt: to } = parsePeriod(values, UsageError)
  if (values.trigger && !['manual', 'schedule', 'web'].includes(values.trigger)) throw new UsageError(`Unknown trigger: ${values.trigger}`)
  // Somebody who asks for more than usual waits for it. From the web server there is a limit.
  const runTime = (from || values.all || values.again) && !values.trigger ? Infinity : undefined
  let result
  do {
    result = await runAdapter({
      adapter, store, correl8, connections, log, signal, from, to, again: Boolean(values.again && !result),
      trigger: values.trigger ?? 'manual', runTime, ...io.run,
    })
    if (values.verbose) {
      out(`${adapter.title}: ${result.status}, ${result.indexed} documents, ${result.windows} periods${result.more ? ', more on the next run' : ''}`)
    }
  } while (values.all && result.more && result.windows && !result.busy && !signal?.aborted)
  if (result.status === 'ok') return EXIT.ok
  return result.errors.some(({ error }) => error instanceof SettingsError) ? EXIT.usage : EXIT.failed
}

async function editSettings({ adapter, store, values, ask, out }) {
  await fillIn({ schema: adapter.settings, owner: adapter.id, store, values, ask, out })
  out('Saved.')
}

/** Saves settings from --set, or asks for each. */
async function fillIn({ schema, owner, store, values, ask, out }) {
  if (!Object.keys(schema).length) return out('There is nothing to set.')
  if (values.set) {
    const input = Object.fromEntries(values.set.map((pair) => {
      const at = pair.indexOf('=')
      if (at < 1) throw new UsageError(`Write it as name=value: ${pair}`)
      return [pair.slice(0, at), pair.slice(at + 1)]
    }))
    const { values: parsed, errors } = parseSettings(schema, input)
    if (Object.keys(errors).length) {
      throw new UsageError(Object.entries(errors).map(([name, message]) => `${name}: ${message}`).join('\n'))
    }
    return store.saveSettings(owner, parsed, schema)
  }
  const current = store.settings(owner)
  for (const [name, setting] of Object.entries(schema)) {
    const old = current[name] ?? setting.default
    const shown = old === undefined ? '' : setting.secret ? ' [saved]' : ` [${old}]`
    if (setting.help) out(setting.help)
    for (;;) {
      const raw = await ask(`${setting.label}${shown}: `, { hidden: setting.secret })
      if (raw === '') break // keep what there is
      const { values: parsed, errors } = parseSettings({ [name]: setting }, { [name]: raw })
      if (!errors[name]) {
        store.saveSettings(owner, parsed, schema)
        break
      }
      out(errors[name])
    }
  }
}

async function connect({ adapter, store, connections, values, ask, out }) {
  if (!adapter.connection) throw new UsageError(`${adapter.title} needs no sign-in`)
  const { provider, scopes } = adapter.connection
  const { signIn, configured } = connections.status(provider)
  if (!signIn) {
    await fillIn({ schema: connections.settingsOf(provider), owner: ownerOf(provider), store, values, ask, out })
    await connections.accessToken(provider) // fails if the key is wrong
    out('Connected.')
    return
  }
  if (!configured) {
    out(`${connections.status(provider).title} has to know this Correl8 first. Create a client in its developer console with the address`)
    out(`  ${connections.redirectUri}`)
    await fillIn({ schema: connections.settingsOf(provider), owner: ownerOf(provider), store, values, ask, out })
  }
  out('Open this address and give permission:\n')
  out(`${connections.authorizeUrl(provider, scopes)}\n`)
  out('If the browser then shows that you are connected, just press Enter.')
  const address = await ask('Otherwise paste the address it ended up at: ')
  if (address) await connections.handleCallback(address)
  if (!connections.status(provider, scopes).connected) throw new SettingsError('Not connected')
  out('Connected.')
}

async function schedule({ adapter, store, connections, values, positionals, out }) {
  const [state] = positionals
  if (!['on', 'off'].includes(state)) throw new UsageError('Say on or off')
  if (adapter.kind === 'receiver') throw new UsageError(`${adapter.title} has no schedule`)
  const cron = values.cron ?? store.schedule(adapter.id).cron ?? adapter.schedule
  if (state === 'on') {
    if (!cron) throw new UsageError('Choose when with --cron')
    const { parseCron } = await import('../../server/scheduler.js')
    try {
      parseCron(cron)
    } catch (error) {
      throw new UsageError(`Not a cron line: ${cron}. ${error.message}`)
    }
    const { health, message } = describeAdapter(adapter, { store, connections })
    if (health === 'unconfigured') throw new SettingsError(message)
  }
  store.saveSchedule(adapter.id, { cron, enabled: state === 'on' })
  out(state === 'on' ? `On: ${cron}` : 'Off')
}

async function init({ adapter, correl8, out }) {
  for (const [name, fields] of Object.entries(adapter.indices)) {
    out(`${correl8.indexName(name)}: ${await correl8.ensureIndex(name, fields)}`)
  }
}

async function remove({ adapter, correl8, values, ask, out }) {
  const { gte, lt } = parsePeriod(values, UsageError)
  if (!gte && !lt) throw new UsageError('delete needs --from, --to or both')
  const period = [gte && `from ${values.from}`, lt && `to ${values.to}`].filter(Boolean).join(' ')
  const names = Object.keys(adapter.indices)
  if (!values.yes) {
    out(`This deletes all documents ${period} from ${names.map((name) => correl8.indexName(name)).join(', ')}.`)
    if (await ask('Type "delete" to go on: ') !== 'delete') {
      out('Nothing was deleted.')
      return EXIT.failed
    }
  }
  for (const name of names) {
    if (await correl8.exists(name)) out(`${correl8.indexName(name)}: ${await correl8.deleteRange(name, { gte, lt })} deleted`)
  }
  if (adapter.kind !== 'receiver') {
    const again = adapter.window ? `--from ${values.from ?? 'YYYY-MM-DD'}${values.to ? ` --to ${values.to}` : ''}` : '--again'
    out(`The next import goes on from where it was. To read this again: correl8 run ${adapter.id} ${again}`)
  }
  return EXIT.ok
}

async function user({ store, positionals, ask, out }) {
  const [name] = positionals
  if (!name) throw new UsageError('Which name?')
  const { hashPassword, LONGEST_PASSWORD, SHORTEST_PASSWORD } = await import('../../server/auth.js')
  const password = await ask(`Password (at least ${SHORTEST_PASSWORD} characters): `, { hidden: true })
  if (password.length < SHORTEST_PASSWORD) throw new UsageError('That password is too short')
  if (password.length > LONGEST_PASSWORD) throw new UsageError('That password is too long')
  if (await ask('Again: ', { hidden: true }) !== password) throw new UsageError("They weren't the same")
  const isNew = !store.userByName(name)
  const { id } = store.saveUser({ name, password: await hashPassword(password) })
  store.deleteSessions(id)
  out(isNew ? `Created ${name}.` : `${name} has a new password and is signed out everywhere.`)
}
