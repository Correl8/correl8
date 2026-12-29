// Signing in to a provider such as Google, from an adapter or from the connections.
import { post } from './api.js'

const KEY = 'signin' // where the user came from, until the provider sends the browser back

export function connectionState({ signIn, configured, connected, refused }) {
  if (!configured) return { label: signIn ? 'No client ID and secret' : 'No API key', icon: 'unconfigured', tone: 'unconfigured' }
  if (refused) return { label: signIn ? 'Sign-in withdrawn' : 'Key not accepted', icon: 'failing', tone: 'failing' }
  return connected ? { label: 'Connected', icon: 'ok', tone: 'ok' } : { label: 'Not connected', icon: 'failing', tone: 'stale' }
}

/** Leaves for the page of the provider. It comes back to the connections, which offer a way on. */
export async function signInTo(provider, adapter, signal) {
  const { url } = await post(`/connections/${encodeURIComponent(provider)}/signin`, adapter ? { adapter: adapter.id } : {}, { signal })
  if (adapter) sessionStorage.setItem(KEY, JSON.stringify({ id: adapter.id, title: adapter.title }))
  else sessionStorage.removeItem(KEY)
  location.assign(url)
}

/** The adapter that the sign-in was for, once. */
export function takeOrigin() {
  const origin = sessionStorage.getItem(KEY)
  sessionStorage.removeItem(KEY)
  return origin ? JSON.parse(origin) : undefined
}
