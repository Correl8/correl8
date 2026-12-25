// All sources on one page. What needs attention comes first, because that is what one comes for.
import { get } from '../api.js'
import { arrange, h, icon, setText, setWhen, when } from '../dom.js'
import { clockTime } from '../format.js'
import { groupAdapters, healthOf, isReceiver, isRefused, reasonOf, summarize } from '../health.js'
import { poll } from '../poll.js'
import { runButton } from '../run-button.js'
import { pace, watchRuns } from '../runs.js'

const GROUPS = [['attention', 'Needs attention'], ['working', 'Working'], ['off', 'Not in use']]
const COLUMNS = ['Source', 'State', 'Newest data', 'Last run', 'Next run', 'Action']

export async function overview({ root, signal, setTitle }) {
  const rows = new Map()
  let adapters = []

  const heading = h('h1', { tabindex: -1 })
  const details = h('span')
  const asOf = h('span', { class: 'as-of' })
  const groups = Object.fromEntries(GROUPS.map(([name, title]) => {
    const head = h('tr', { role: 'row', class: 'group-head' }, h('th', { role: 'rowheader', colspan: COLUMNS.length, scope: 'rowgroup' }, title))
    return [name, { head, body: h('tbody', { role: 'rowgroup', class: `group-${name}` }) }]
  }))
  // The roles are there because a table that is laid out as cards loses its own.
  const table = h('table', { class: 'sources', role: 'table', 'aria-label': 'Sources' },
    h('thead', { role: 'rowgroup' }, h('tr', { role: 'row' }, COLUMNS.map((title) => (
      h('th', { role: 'columnheader', scope: 'col' }, title === 'Action' ? h('span', { class: 'hidden' }, title) : title))))),
    Object.values(groups).map(({ body }) => body))

  const load = async () => {
    const [list, connections] = await Promise.all([get('/adapters', { signal }), get('/connections', { signal })])
    // The list doesn't say whether a sign-in was withdrawn or never made
    adapters = list.map((adapter) => ({ ...adapter, connection: connections.find(({ adapters: ids }) => ids.includes(adapter.id)) }))
    watchRuns(adapters)
    draw()
  }

  const draw = () => {
    const focused = document.activeElement
    const sorted = groupAdapters(adapters)
    const summary = summarize(sorted)
    setText(heading, summary.headline)
    setText(details, summary.details)
    setText(asOf, `As of ${clockTime(new Date())}`)
    setTitle(sorted.attention.length ? summary.headline : 'Overview')
    for (const [name, { head, body }] of Object.entries(groups)) {
      const elements = sorted[name].map((adapter) => {
        if (!rows.has(adapter.id)) rows.set(adapter.id, createRow(adapter, refresh))
        rows.get(adapter.id).update(adapter)
        return rows.get(adapter.id).element
      })
      arrange(body, elements.length ? [head, ...elements] : [])
      body.hidden = !elements.length
    }
    // a row that moves to another group loses the focus on its way
    if (focused !== document.activeElement && focused?.isConnected) focused.focus({ preventScroll: true })
  }

  const refresh = async () => {
    draw()
    try {
      await load()
    } finally {
      polling.soon()
    }
  }

  await load()
  root.append(
    h('div', { class: 'summary' }, heading, h('p', null, details, ' ', asOf)),
    adapters.length ? table : h('p', null, 'There are no adapters on this server. They live in the folder adapters/.'))
  const polling = poll(load, { signal, interval: () => pace(adapters) })
}

function createRow(first, refresh) {
  let adapter = first
  const address = `#/adapter/${encodeURIComponent(adapter.id)}`
  const link = h('a', { href: address })
  const badge = h('span', { class: 'state' })
  const reason = h('span', { class: 'reason' })
  const newest = when(null, { empty: 'None yet', focusable: true })
  const last = when(null)
  const running = h('span', { class: 'state tone-running' }, icon('running'), h('span', null, 'Running'))
  const next = when(null)
  const run = runButton(() => adapter, refresh)
  const setUp = h('a', { class: 'button', href: address })
  const label = (text) => h('span', { class: 'cell-label' }, `${text} `)
  const cell = (name, ...content) => h('td', { role: 'cell', class: `cell-${name}` }, content)
  const newestCell = cell('newest', label('Data'), newest)
  const lastCell = cell('last', label('Ran'), last, running)
  const nextCell = cell('next', label('Next'), next)

  const element = h('tr', { role: 'row' },
    h('th', { role: 'rowheader', scope: 'row', class: 'cell-name' }, link),
    cell('state', h('div', { class: 'state-line' }, badge, ' ', reason)),
    newestCell,
    lastCell,
    nextCell,
    cell('action', run.element, setUp))

  return {
    element,
    update(value) {
      adapter = value
      const receiver = isReceiver(adapter)
      const { label: text, icon: name, tone } = healthOf(adapter)
      if (badge.dataset.shown !== `${text} ${tone}`) {
        badge.dataset.shown = `${text} ${tone}`
        badge.className = `state tone-${tone}`
        badge.replaceChildren(icon(name), h('span', null, text))
      }
      setText(link, adapter.title)
      link.title = adapter.title.length > 40 ? adapter.title : ''
      setText(reason, reasonOf(adapter))
      setWhen(newest, adapter.newestEvent)
      // A receiver has no runs: it gets its data when the device sends some.
      setWhen(last, adapter.lastRun?.started, receiver ? '–' : 'Never')
      setWhen(next, adapter.nextRun, receiver ? 'When sent' : '–')
      last.hidden = adapter.running
      running.hidden = !adapter.running
      // on a phone there are no columns to keep, so say only what there is
      newestCell.classList.toggle('empty', !adapter.newestEvent)
      lastCell.classList.toggle('empty', !adapter.lastRun)
      nextCell.classList.toggle('empty', !adapter.nextRun)
      run.update()
      run.element.hidden = receiver || adapter.health === 'unconfigured'
      setUp.hidden = adapter.health !== 'unconfigured'
      setText(setUp, isRefused(adapter) ? 'Connect' : 'Set up')
      setUp.setAttribute('aria-label', `${setUp.textContent}: ${adapter.title}`)
    },
  }
}
