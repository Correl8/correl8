// Start, session and pages.
import { ApiError, get, onSignedOut, post } from './api.js'
import { h, startTooltips, tickTimes } from './dom.js'
import { ask, clearMessages } from './messages.js'
import { account } from './pages/account.js'
import { adapter } from './pages/adapter.js'
import { connections } from './pages/connections.js'
import { overview } from './pages/overview.js'
import { signIn } from './signin.js'

const PAGES = [
  { path: /^\/?$/, nav: 'overview', open: overview },
  { path: /^\/adapter\/([^/]+)$/, nav: 'overview', open: adapter },
  { path: /^\/connections$/, nav: 'connections', open: connections },
  { path: /^\/account$/, nav: 'account', open: account },
]
const SLOW = 400 // ms until we say that we are waiting

const $ = (id) => document.getElementById(id)
const top = $('top')
const pageRoot = $('page')
const signinRoot = $('signin')

let user
let timeZone // of the server
let current // { hash, controller, unsaved }

// Session

let signingIn
/** Shows the sign-in once, however many requests find out that the session is gone. */
function askToSignIn(options) {
  signingIn ??= (async () => {
    const title = document.title
    const focused = document.activeElement
    for (const element of [top, pageRoot]) element.hidden = true
    signinRoot.hidden = false
    document.title = 'Sign in – Correl8'
    user = await signIn(signinRoot, options)
    signinRoot.hidden = true
    for (const element of [top, pageRoot]) element.hidden = false
    document.title = title
    if (focused?.isConnected) focused.focus()
    signingIn = undefined
  })()
  return signingIn
}

async function signOut() {
  await post('/logout')
  // A new start forgets everything that this page knew.
  history.replaceState(null, '', '#/')
  location.reload()
}

// Pages

const parse = (hash) => {
  const [path, query = ''] = hash.replace(/^#/, '').split('?')
  return { path, query: new URLSearchParams(query) }
}

async function show(hash, { first = false } = {}) {
  current?.controller.abort()
  clearMessages()
  const controller = new AbortController()
  const { signal } = controller
  const page = { hash, controller, unsaved: () => false }
  current = page

  const { path, query } = parse(hash)
  const found = PAGES.find((item) => item.path.test(path))
  for (const link of top.querySelectorAll('[data-page]')) {
    if (link.dataset.page === found?.nav) link.setAttribute('aria-current', 'page')
    else link.removeAttribute('aria-current')
  }
  const setTitle = (title) => { if (!signal.aborted) document.title = `${title} – Correl8` }

  const root = h('div')
  const waiting = setTimeout(() => {
    if (!signal.aborted) pageRoot.replaceChildren(h('p', { class: 'waiting', role: 'status' }, 'Loading…'))
  }, SLOW)
  try {
    if (!found) throw new ApiError('There is no such page.')
    const result = await found.open({
      root, signal, query, user, timeZone, setTitle, signOut,
      params: found.path.exec(path).slice(1).map(decodeURIComponent),
      replaceHash(next) {
        history.replaceState(null, '', next)
        page.hash = next
      },
    })
    if (signal.aborted) return
    if (result?.unsaved) page.unsaved = result.unsaved
    pageRoot.replaceChildren(root)
    window.scrollTo(0, 0)
    // The heading tells a screen reader where it is now.
    if (result?.focus) result.focus.focus()
    else if (!first) root.querySelector('h1')?.focus({ preventScroll: true })
  } catch (error) {
    if (signal.aborted) return
    setTitle('Problem')
    pageRoot.replaceChildren(
      h('h1', { tabindex: -1 }, 'This page could not be shown'),
      h('p', { role: 'alert' }, error.message),
      h('div', { class: 'buttons' },
        h('button', { type: 'button', class: 'button primary', onclick: () => show(hash) }, 'Try again'),
        h('a', { href: '#/' }, 'Go to the overview')))
    if (error.name !== 'ApiError') console.error(error)
  } finally {
    clearTimeout(waiting)
  }
}

let asking = false
window.addEventListener('hashchange', async () => {
  const wanted = location.hash
  if (wanted === current?.hash || asking) return
  if (current?.unsaved()) {
    // stay for now, also in the address
    history.replaceState(null, '', current.hash || '#/')
    asking = true
    const leave = await ask({
      title: 'Leave without saving?', text: 'What you have changed on this page is not saved.', yes: 'Leave', no: 'Stay',
    })
    asking = false
    if (!leave) return
    history.replaceState(null, '', wanted)
  }
  show(wanted)
})

window.addEventListener('beforeunload', (event) => {
  if (current?.unsaved()) event.preventDefault()
})

// Start

$('skip').addEventListener('click', (event) => {
  event.preventDefault() // the part after # is the page here
  const target = signinRoot.hidden ? pageRoot : signinRoot
  target.tabIndex = -1
  target.focus()
})
startTooltips($('tooltip'))
setInterval(() => { if (!document.hidden) tickTimes() }, 15_000)
document.addEventListener('visibilitychange', () => { if (!document.hidden) tickTimes() })

async function start() {
  try {
    const session = await get('/session', { session: false })
    user = session.user
    timeZone = session.timeZone
    if (!user) await askToSignIn({ lost: false, setupNeeded: session.setupNeeded })
  } catch (error) {
    pageRoot.hidden = false
    pageRoot.replaceChildren(
      h('h1', null, 'Correl8'),
      h('p', { role: 'alert' }, error.message),
      h('button', { type: 'button', class: 'button primary', onclick: start }, 'Try again'))
    return
  }
  onSignedOut(() => askToSignIn({ lost: true }))
  top.hidden = false
  pageRoot.hidden = false
  await show(location.hash, { first: true })
}
start()
