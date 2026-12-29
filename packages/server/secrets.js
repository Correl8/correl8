// The last check before a text goes out: errors come from many places, and one could quote a secret.
import { CLIENT_SETTINGS, KEY_SETTINGS, Logger, ownerOf } from 'correl8'

/** Returns a function that hides every secret stored for these adapters. */
export function createCleaner({ store, log, adapters }) {
  // Not in the log given: it would remember every token there has ever been
  const known = new Logger()
  const hide = (read) => {
    try {
      known.hide(read())
    } catch {
      // Can't be read, so it can't have ended up in a text either
    }
  }
  const secretsOf = (owner, schema) => {
    const values = store.settings(owner)
    return Object.keys(schema).filter((name) => schema[name].secret).map((name) => values[name])
  }
  for (const { id, settings, connection } of adapters) {
    hide(() => secretsOf(id, settings))
    if (!connection) continue
    hide(() => secretsOf(ownerOf(connection.provider), { ...CLIENT_SETTINGS, ...KEY_SETTINGS }))
    hide(() => {
      const { accessToken, refreshToken } = store.tokens(connection.provider) ?? {}
      return [accessToken, refreshToken]
    })
  }
  return (text) => log.redact(known.redact(text ?? ''))
}
