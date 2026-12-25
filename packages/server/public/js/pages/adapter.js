// One adapter: how it is, what it needs, when it runs and how its runs went.
import { get, put } from '../api.js'
import { actionButton, arrange, copyable, h, setText, setWhen, state, when } from '../dom.js'
import { formFooter, labelled, settingsForm } from '../fields.js'
import { count, duration, exactTime, foreignZone, number } from '../format.js'
import { healthOf, isReceiver, markRepeats, needsAttention, reasonOf, runState, triggerLabel } from '../health.js'
import { ask, warnOf } from '../messages.js'
import { poll } from '../poll.js'
import { runButton } from '../run-button.js'
import { pace, startRun, watchRuns } from '../runs.js'
import { scheduleForm } from '../schedule.js'
import { connectionState, signInTo } from '../signin-to.js'
import { checkPeriod, isoDay } from '../values.js'

const RUNS = 30
const MOST_RUNS = 1000 // the server keeps no more
const LONG_ERROR = 180

export async function adapter({ root, params: [id], signal, timeZone, setTitle }) {
  const path = `/adapters/${encodeURIComponent(id)}`
  let current
  let runs = []
  let limit = RUNS
  let sections = []
  // Counts what was changed here, so that an answer from before can't undo it on the screen.
  let changes = 0

  const updateAll = () => sections.forEach((section) => section.update())
  const load = async () => {
    const before = changes
    // Receivers have no runs. The first time we don't know yet what it is, and an empty list is fine.
    const [details, history] = await Promise.all([
      get(path, { signal }),
      current && isReceiver(current) ? [] : get(`${path}/runs?limit=${limit}`, { signal }),
    ])
    if (before !== changes) return
    current = details
    runs = history
    watchRuns([current])
    updateAll()
  }

  try {
    await load()
  } catch (error) {
    if (error.status !== 404) throw error
    setTitle('Not found')
    root.append(
      h('h1', { tabindex: -1 }, 'No such adapter'),
      h('p', null, `This server has no adapter called ${id}. `, h('a', { href: '#/' }, 'See all adapters')))
    return undefined
  }
  setTitle(current.title)

  const change = async (address, body) => {
    changes += 1
    try {
      current = await put(address, body, { signal })
    } finally {
      changes += 1
    }
    updateAll()
    return current
  }
  const page = {
    get adapter() { return current },
    get runs() { return runs },
    get limit() { return limit },
    signal,
    timeZone,
    zone: foreignZone(timeZone),
    token: '', // of a receiver, while it is still known here
    saveSettings: async (values) => (await change(`${path}/settings`, values)).settings,
    saveSchedule: (schedule) => change(`${path}/schedule`, schedule),
    async refresh() {
      updateAll()
      try {
        await load()
      } finally {
        polling.soon()
      }
    },
    async showMore() {
      limit = Math.min(MOST_RUNS, limit * 4)
      await page.refresh()
    },
  }

  const receiver = isReceiver(current)
  const head = headPanel(page)
  const connection = current.connection && connectionPanel(page)
  const settings = current.settings.length > 0 && settingsPanel(page)
  const schedule = !receiver && schedulePanel(page)
  const again = !receiver && (current.periods === false ? everythingPanel(page) : periodPanel(page))
  const main = receiver ? addressPanel(page, settings || undefined) : historyPanel(page)
  const forms = [connection, settings, schedule, again].filter(Boolean)
  sections = [head, ...forms, main]
  updateAll()

  root.append(head.element, h('div', { class: 'columns' },
    h('div', { class: 'column' }, forms.map((section) => section.element)),
    h('div', { class: 'column wide' }, main.element)))
  const polling = poll(load, { signal, interval: () => pace([current]) })
  return { unsaved: () => [settings, schedule].some((section) => section && section.unsaved()) }
}

function panel(title, ...content) {
  const id = `panel-${title.toLowerCase().replace(/\W+/g, '-')}`
  return h('section', { class: 'panel', 'aria-labelledby': id }, h('h2', { id }, title), content)
}

function headPanel(page) {
  const { title, description } = page.adapter
  const receiver = isReceiver(page.adapter)
  const run = runButton(() => page.adapter, page.refresh)
  const verdict = h('div', { class: 'verdict' })
  const fact = (name) => {
    const relative = when(null)
    const exact = h('span', { class: 'exact' })
    return {
      element: h('div', null, h('dt', null, name), h('dd', null, relative, exact)),
      show(date, empty) {
        setWhen(relative, date, empty)
        setText(exact, date ? exactTime(date) : '')
      },
    }
  }
  const newest = fact('Newest data')
  const last = fact('Last run')
  const success = fact('Last run without errors')
  const next = fact('Next run')

  return {
    element: h('div', { class: 'head' },
      h('div', { class: 'head-title' },
        h('div', null, h('h1', { tabindex: -1 }, title), description && h('p', { class: 'muted' }, description)),
        !receiver && run.element),
      verdict,
      h('dl', { class: 'facts' }, (receiver ? [newest] : [newest, last, success, next]).map(({ element }) => element))),
    update() {
      const { adapter, runs, limit } = page
      const known = healthOf(adapter)
      const reason = reasonOf(adapter)
      if (verdict.dataset.shown !== `${known.label}\n${reason}`) {
        verdict.dataset.shown = `${known.label}\n${reason}`
        verdict.className = `verdict${needsAttention(adapter) ? ' attention' : ''}`
        const advice = adviceFor(adapter)
        verdict.replaceChildren(...[
          state(known, known.tone),
          reason && h('p', { class: 'reason' }, reason),
          advice && h('p', { class: 'advice' }, advice),
        ].filter(Boolean))
      }
      newest.show(adapter.newestEvent, 'None yet')
      last.show(adapter.lastRun?.started, 'Never')
      success.show(runs.find((item) => item.status === 'ok')?.started, runs.length < limit ? 'Never' : `Not in the last ${limit} runs`)
      next.show(adapter.nextRun, adapter.enabled ? 'Not planned' : 'Paused')
      run.update()
      run.element.hidden = adapter.health === 'unconfigured'
    },
  }
}

/** What to try, where the message alone doesn't say it. */
function adviceFor(adapter) {
  if (adapter.health === 'stale') {
    const still = adapter.newestEvent ? 'still ' : '' // it may never have worked
    return isReceiver(adapter)
      ? `Check that the device or app ${still}sends to the address below, with the right token.`
      : `So the source probably has nothing ${still && 'new '}to give. Check that the device or app ${still}records, and that this is the right account.`
  }
  if (adapter.health === 'paused') return 'It has what it needs. Switch on its schedule to import again.'
  return ''
}

function connectionPanel(page) {
  const { title, provider } = page.adapter.connection
  const status = h('p')
  const connect = actionButton({ label: 'Connect', busyLabel: 'Connecting…' }, async () => {
    try {
      await signInTo(provider, page.adapter, page.signal)
    } catch (error) {
      warnOf(error)
    }
  })
  const missing = h('p', null, `Signing in needs a client ID and secret from ${title}. `, h('a', { href: '#/connections' }, 'Add them'))
  const all = h('a', { href: '#/connections' }, 'All connections')
  return {
    element: panel('Connection', status, missing, h('div', { class: 'buttons' }, connect, all)),
    update() {
      const { connection } = page.adapter
      const { configured, connected, refused } = connection
      const shown = connectionState(connection)
      if (status.dataset.shown !== shown.label) {
        status.dataset.shown = shown.label
        status.replaceChildren(h('span', { class: 'connection-name' }, title), state(shown, shown.tone))
      }
      missing.hidden = configured
      connect.hidden = !configured
      all.hidden = !configured
      if (connect.getAttribute('aria-disabled') !== 'true') setText(connect, connected || refused ? 'Connect again' : `Connect ${title}`)
      connect.classList.toggle('primary', !connected)
    },
  }
}

function settingsPanel(page) {
  const { settings } = page.adapter
  const receiver = isReceiver(page.adapter)
  const form = settingsForm({
    settings,
    save: async (values) => {
      const next = await page.saveSettings(values)
      if (receiver && 'token' in values) page.token = values.token ?? ''
      return next
    },
    generate: receiver ? { token: makeToken } : {},
  })
  return {
    element: panel('Settings', form.element),
    form,
    unsaved: form.unsaved,
    update: () => form.update(page.adapter.settings),
  }
}

/** Fits into an address as it is. */
function makeToken() {
  return btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(24)))).replaceAll('+', '-').replaceAll('/', '_')
}

function schedulePanel(page) {
  const form = scheduleForm({ adapter: page.adapter, save: page.saveSchedule, zone: page.zone })
  return { element: panel('Schedule', form.element), unsaved: form.unsaved, update: () => form.update(page.adapter) }
}

function periodPanel(page) {
  const today = () => isoDay(new Date(), page.zone) // the server decides which days there have been
  const from = h('input', { type: 'date', id: 'period-from', max: today() })
  const to = h('input', { type: 'date', id: 'period-to', max: today() })
  const fields = { from: labelled({ label: 'From', control: from }), to: labelled({ label: 'To', control: to }) }
  const showErrors = (errors) => {
    for (const [name, field] of Object.entries(fields)) field.setError(errors[name])
    if (errors.from) from.focus()
    else if (errors.to) to.focus()
  }
  const footer = formFooter({ label: 'Import', busyLabel: 'Starting…', primary: false })
  const form = h('form', { class: 'form', novalidate: true },
    h('p', { class: 'help' }, 'Reads these days again, both included. Nothing is stored twice. Without a last day it goes on to today.',
      page.zone && ` The days are those of ${page.zone}, the time zone of the server.`),
    h('div', { class: 'period' }, fields.from.element, fields.to.element),
    footer.element)

  const start = async () => {
    const period = { from: from.value, to: to.value }
    const errors = checkPeriod(period, today())
    showErrors(errors)
    if (Object.keys(errors).length) return
    try {
      await startRun(page.adapter, { from: period.from, ...(period.to && { to: period.to }) }, { signal: page.signal })
    } catch (error) {
      showErrors(error.fields ?? {})
      throw error
    }
    footer.done('Started. See Runs for how it goes.')
    await page.refresh()
  }
  form.addEventListener('input', () => {
    showErrors({})
    footer.done('')
  })
  form.addEventListener('submit', (event) => {
    event.preventDefault()
    footer.submit(start)
  })

  const element = panel('Import a period', form)
  return {
    element,
    update() { element.hidden = page.adapter.health === 'unconfigured' },
  }
}

/** For sources that aren't read by dates: all or nothing. */
function everythingPanel(page) {
  const footer = formFooter({ label: 'Read everything again', busyLabel: 'Starting…', primary: false })
  const form = h('form', { class: 'form' },
    h('p', { class: 'help' }, 'This source is not read by dates. If something is missing, Correl8 can forget what it has read '
      + 'and read everything from the beginning. Nothing is stored twice.'),
    footer.element)
  form.addEventListener('submit', async (event) => {
    event.preventDefault()
    const sure = await ask({
      title: `Read everything from ${page.adapter.title} again?`,
      text: 'It begins from the beginning, which can take long. What is stored already stays.',
      yes: 'Read again', danger: false,
    })
    if (!sure) return
    await footer.submit(async () => {
      await startRun(page.adapter, { again: true }, { signal: page.signal })
      footer.done('Started. See Runs for how it goes.')
      await page.refresh()
    })
  })
  const element = panel('Everything again', form)
  return {
    element,
    update() { element.hidden = page.adapter.health === 'unconfigured' },
  }
}

function addressPanel(page, settings) {
  const { receiveUrl } = page.adapter
  const header = copyable('', 'the header')
  const full = copyable('', 'the address with the token')
  const note = h('p', { class: 'notice', role: 'status' })
  const draw = () => {
    const typed = settings?.form.raw('token')
    const token = typed || page.token
    header.set(`Authorization: Bearer ${token || '<token>'}`)
    full.set(`${receiveUrl}?token=${token ? encodeURIComponent(token) : '<token>'}`)
    note.hidden = !token
    setText(note, typed ? 'With the token that you are typing. Save it before you use it.'
      : 'Copy what you need now. The token is not shown again after you leave this page.')
  }
  for (const event of ['input', 'saved']) settings?.form.element.addEventListener(event, draw)
  return {
    element: panel('Address',
      h('p', null, 'A device or app sends its data here by itself, so there is no schedule. Give it this address:'),
      copyable(receiveUrl, 'the address'),
      h('p', null, 'It also has to give the token from the settings, in one of two ways.'),
      note,
      h('h3', null, 'As a header'), header,
      h('h3', null, 'Or in the address'), full),
    update: draw,
  }
}

function historyPanel(page) {
  const rows = new Map()
  const body = h('tbody', { role: 'rowgroup' })
  const columns = ['Started', 'Result', 'Documents', 'Took', 'Started by']
  const table = h('table', { class: 'runs', role: 'table', 'aria-label': 'Runs, newest first' },
    h('thead', { role: 'rowgroup' }, h('tr', { role: 'row' }, columns.map((title) => (
      h('th', { role: 'columnheader', scope: 'col', class: title === 'Documents' && 'number' }, title))))),
    body)
  const none = h('p', { class: 'muted' }, 'It has not run yet.')
  const more = actionButton({ label: 'Show older runs', busyLabel: 'Loading…' }, async () => {
    try {
      await page.showMore()
    } catch (error) {
      warnOf(error)
    }
  })
  return {
    element: panel('Runs', none, table, more),
    update() {
      const { runs, limit } = page
      arrange(body, markRepeats(runs).flatMap((run) => {
        // Rows that stay the same are kept, and with them the focus and an open error.
        const shown = runState(run)
        const key = JSON.stringify([run, shown.label, shown.icon === 'running' && Math.floor(Date.now() / 1000)])
        if (rows.get(run.id)?.key !== key) rows.set(run.id, { key, elements: runRows(run, shown) })
        return rows.get(run.id).elements
      }))
      table.hidden = !runs.length
      none.hidden = runs.length > 0
      more.hidden = runs.length < limit || limit >= MOST_RUNS
    },
  }
}

function runRows(run, shown) {
  const end = run.finished ? new Date(run.finished) : shown.icon === 'running' ? new Date() : NaN
  const row = h('tr', { role: 'row', class: run.error && 'has-error' },
    h('td', { role: 'cell', class: 'cell-started' }, h('time', { datetime: run.started }, exactTime(run.started))),
    h('td', { role: 'cell', class: 'cell-result' }, state(shown, shown.tone), run.repeated && h('span', { class: 'same' }, ' Same error')),
    h('td', { role: 'cell', class: 'cell-documents number' }, number(run.indexed),
      h('span', { class: 'cell-label' }, run.indexed === 1 ? ' document' : ' documents')),
    h('td', { role: 'cell', class: 'cell-took' }, duration(end - new Date(run.started)) || '–'),
    h('td', { role: 'cell', class: 'cell-trigger' }, triggerLabel(run.trigger)))
  if (!run.error || run.repeated) return [row]
  return [row, h('tr', { role: 'row', class: 'error-row' }, h('td', { role: 'cell', colspan: 5 }, errorOf(run)))]
}

function errorOf({ error }) {
  const lines = error.split('\n')
  if (lines.length === 1 && error.length <= LONG_ERROR) return h('p', null, error)
  const summary = lines[0].length > LONG_ERROR ? `${lines[0].slice(0, LONG_ERROR)}…` : lines[0]
  return h('details', null,
    h('summary', null, summary, ' ',
      h('span', { class: 'more' }, lines.length > 1 ? `and ${count(lines.length - 1, 'more line')}` : 'Show all')),
    h('p', { class: 'whole' }, error))
}
