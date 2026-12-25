// Signing in to a provider such as Google, from an adapter or from the connections.
import { post } from './api.js'

const KEY = 'signin' // where the user came from, until the provider sends the browser back

/** @param {object} connection @param {boolean} [refused] did the last run find out that it doesn't work? */
export function connectionState({ configured, connected }, refused = false) {
  if (!configured) return { label: 'No client ID and secret', icon: 'unconfigured', tone: 'unconfigured' }
  if (connected && refused) return { label: 'Refused in the last run', icon: 'failing', tone: 'failing' }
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
