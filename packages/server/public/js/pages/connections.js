// The services that adapters sign in to: client ID and secret, and the sign-in itself. Or a key, and nothing else.
import { get, put, remove } from '../api.js'
import { actionButton, copyable, h, setText, state } from '../dom.js'
import { settingsForm } from '../fields.js'
import { list } from '../format.js'
import { ask, warnOf } from '../messages.js'
import { connectionState, signInTo, takeOrigin } from '../signin-to.js'

export async function connections({ root, query, signal, setTitle, replaceHash }) {
  setTitle('Connections')
  const [all, adapters] = await Promise.all([get('/connections', { signal }), get('/adapters', { signal })])
  const titleOf = (id) => adapters.find((adapter) => adapter.id === id)?.title ?? id

  const banner = resultOf(query, all)
  // so that a reload doesn't tell it again
  if (banner) replaceHash('#/connections')

  const panels = all.map((connection) => connectionPanel({ connection, titleOf, signal }))
  root.append(
    h('h1', { tabindex: -1 }, 'Connections'),
    h('p', { class: 'intro' }, 'Services that need a sign-in. One sign-in serves all adapters that use the service.'),
    banner ?? '',
    all.length ? h('div', { class: 'connections' }, panels.map((panel) => panel.element))
      : h('p', null, 'None of the adapters on this server needs one.'))
  return { unsaved: () => panels.some((panel) => panel.unsaved()), focus: banner }
}

/** What came of a sign-in. The provider has sent the browser back here. */
function resultOf(query, all) {
  const provider = query.get('connected')
  const error = query.get('error')
  if (!provider && !error) return undefined
  const origin = takeOrigin()
  const back = origin && h('a', { href: `#/adapter/${encodeURIComponent(origin.id)}` }, `Back to ${origin.title}`)
  if (error) {
    return h('div', { class: 'banner bad', role: 'alert', tabindex: -1 },
      h('p', null, h('strong', null, 'The sign-in did not work. '), error), back)
  }
  const title = all.find((connection) => connection.provider === provider)?.title ?? provider
  return h('div', { class: 'banner good', role: 'status', tabindex: -1 }, h('p', null, h('strong', null, `${title} is connected.`)), back)
}

function connectionPanel({ connection: first, titleOf, signal }) {
  let connection = first
  const { provider, title, signIn } = connection
  const path = `/connections/${encodeURIComponent(provider)}`
  const users = connection.adapters.map(titleOf)
  const headingId = `connection-${provider}`

  const status = h('p', { role: 'status' })
  const refusal = h('p', null, signIn
    ? `${title} no longer accepts the sign-in. What uses it can't import until you connect again.`
    : `${title} doesn't accept the API key. It may have expired. Create a new one and replace it here.`)
  const connect = actionButton({ label: 'Connect', busyLabel: 'Connecting…' }, async () => {
    try {
      await signInTo(provider, undefined, signal)
    } catch (error) {
      warnOf(error)
    }
  })
  const disconnect = actionButton({ label: 'Disconnect', busyLabel: 'Disconnecting…' }, async () => {
    const sure = await ask({
      title: `Disconnect ${title}?`,
      text: `${users.length ? `${list(users)} can't import until you ${signIn ? 'connect again' : 'give a key again'}.` : 'No adapter uses it now.'} Data that is stored already stays.`,
      yes: 'Disconnect',
    })
    if (!sure) return
    try {
      connection = await remove(path, { signal })
      update()
      if (signIn) return connect.focus()
      form.update(connection.settings)
      client.open = true
      client.querySelector('input')?.focus()
    } catch (error) {
      warnOf(error)
    }
  })

  const form = settingsForm({
    settings: connection.settings,
    label: 'Save',
    save: async (values) => {
      connection = await put(`${path}/settings`, values, { signal })
      update()
      return connection.settings
    },
  })
  // Needed once, when the service is new here. Later it would only be in the way.
  const client = h('details', { class: 'client', open: (!connection.configured || (!signIn && connection.refused)) && users.length > 0 },
    h('summary', null, signIn ? 'Client ID and secret' : 'API key'),
    ...(signIn ? [
      h('p', null, `Register Correl8 as an application in the developer pages of ${title}. Give it this redirect address:`),
      copyable(connection.redirectUri, `the redirect address for ${title}`),
      h('p', null, 'You get a client ID and a secret there. Copy them here.'),
    ] : []),
    form.element)
  const permissions = h('ul')
  const granted = h('details', null, h('summary', null, 'Permissions'), permissions)

  const update = () => {
    const { configured, connected, refused } = connection
    const shown = connectionState(connection)
    refusal.hidden = !refused
    if (status.dataset.shown !== shown.label) {
      status.dataset.shown = shown.label
      status.replaceChildren(state(shown, shown.tone))
    }
    if (connect.getAttribute('aria-disabled') !== 'true') setText(connect, connected || refused ? 'Connect again' : 'Connect')
    connect.setAttribute('aria-label', `${connect.textContent}: ${title}`)
    connect.hidden = !signIn || !configured
    connect.classList.toggle('primary', !connected && users.length > 0)
    disconnect.hidden = signIn ? !connected : !configured
    disconnect.setAttribute('aria-label', `Disconnect: ${title}`)
    granted.hidden = !connected || !connection.scopes.length
    permissions.replaceChildren(...connection.scopes.map((scope) => h('li', null, scope)))
  }
  update()

  return {
    unsaved: form.unsaved,
    element: h('section', { class: 'panel connection', 'aria-labelledby': headingId },
      h('div', { class: 'connection-head' },
        h('div', null,
          h('h2', { id: headingId }, title),
          status,
          refusal,
          h('p', { class: 'muted' }, users.length ? ['Used by ', ...links(connection.adapters, titleOf)] : 'No adapter uses it')),
        h('div', { class: 'buttons' }, connect, disconnect)),
      client,
      granted),
  }
}

function links(ids, titleOf) {
  return ids.flatMap((id, i) => [
    i === 0 ? '' : i === ids.length - 1 ? ' and ' : ', ',
    h('a', { href: `#/adapter/${encodeURIComponent(id)}` }, titleOf(id)),
  ])
}
