// Sign-in with OAuth 2, or with a key. One connection per provider, shared by all adapters that use it.
import crypto from 'node:crypto'
import { ConnectError, SettingsError } from './errors.js'
import { createHttp } from './http.js'

const SIGNIN_TTL = 15 * 60e3
const REFRESH_LOCK_TTL = 60e3
const EXPIRY_MARGIN = 2 * 60e3 // a token this close to its end may expire on the way

/** What every provider with a sign-in needs, whoever it is. */
export const CLIENT_SETTINGS = Object.freeze({
  clientId: { type: 'string', label: 'Client ID', required: true },
  clientSecret: { type: 'string', label: 'Client secret', required: true, secret: true },
})

/** What a provider needs that gives the user a key instead. */
export const KEY_SETTINGS = Object.freeze({
  key: { type: 'string', label: 'API key', required: true, secret: true },
})

export const ownerOf = (provider) => `@${provider}`

export class Connections {
  #store
  #providers
  #redirectUri
  #http
  #log
  #pending = new Set()

  /**
   * @param {object} options
   * @param {import('./store.js').Store} options.store
   * @param {Record<string, object>} options.providers see providers.js
   * @param {string} options.redirectUri the public address of /authcallback
   * @param {typeof fetch} [options.fetch]
   * @param {import('./log.js').Logger} [options.log]
   */
  constructor({ store, providers, redirectUri, fetch, log, delay }) {
    this.#store = store
    this.#providers = providers
    this.#redirectUri = redirectUri
    this.#log = log
    // A refresh is sent only once: the provider may have rotated the token before the answer was lost.
    this.#http = createHttp({ fetch, attempts: 1, timeout: 30_000, delay })
  }

  get redirectUri() {
    return this.#redirectUri
  }

  #provider(id) {
    const provider = this.#providers[id]
    if (!provider) throw new SettingsError(`Unknown connection "${id}"`)
    return provider
  }

  /** The settings to ask the user for. They are stored with ownerOf(id). */
  settingsOf(id) {
    const { key } = this.#provider(id)
    return key ? { key: { ...KEY_SETTINGS.key, help: key.help } } : CLIENT_SETTINGS
  }

  #client(id) {
    const { clientId, clientSecret } = this.#store.settings(ownerOf(id))
    if (!clientId || !clientSecret) {
      throw new SettingsError(`${this.#provider(id).title}: the client ID and secret are missing`)
    }
    this.#log?.hide(clientSecret)
    return { clientId, clientSecret }
  }

  /**
   * signIn: is there a sign-in in the browser? Otherwise the key is all it takes.
   * @returns {{title: string, signIn: boolean, configured: boolean, connected: boolean, refused: boolean, scopes: string[]}}
   */
  status(id, wanted = []) {
    const { title, key: usesKey } = this.#provider(id)
    const { clientId, clientSecret, key } = this.#store.settings(ownerOf(id))
    const tokens = this.#store.tokens(id)
    if (usesKey) {
      const refused = Boolean(key && tokens?.refused && tokens.keyHash === hashOf(key))
      return { title, signIn: false, configured: Boolean(key), connected: Boolean(key) && !refused, refused, scopes: [] }
    }
    return {
      title,
      signIn: true,
      configured: Boolean(clientId && clientSecret),
      connected: Boolean(tokens?.refreshToken || tokens?.accessToken) && !tokens.refused && !missingScopes(tokens, wanted).length,
      refused: Boolean(tokens?.refused), // the provider has withdrawn it
      scopes: tokens?.scopes ?? [],
    }
  }

  /** The address where the user gives permission. Permissions given before are asked for again. */
  authorizeUrl(id, scopes, returnTo) {
    const provider = this.#provider(id)
    if (provider.key) throw new SettingsError(`${provider.title} has no sign-in. It needs a key.`)
    const { clientId } = this.#client(id)
    const state = crypto.randomBytes(24).toString('base64url')
    const all = [...new Set([...(this.#store.tokens(id)?.scopes ?? []), ...scopes])]
    this.#store.saveSignin(state, { provider: id, scopes: all, returnTo }, SIGNIN_TTL)
    const url = new URL(provider.authorizeUrl)
    url.search = new URLSearchParams({
      response_type: 'code',
      client_id: clientId,
      redirect_uri: this.#redirectUri,
      scope: all.join(provider.scopeSeparator ?? ' '),
      state,
      ...provider.authorizeParams,
    })
    return url.href
  }

  /**
   * Finishes a sign-in with the address the provider sent the browser to.
   * @returns {Promise<{provider: string, returnTo?: string}>}
   */
  handleCallback(address) {
    return this.#track(this.#finishSignin(address))
  }

  async #finishSignin(address) {
    const params = new URL(address, this.#redirectUri).searchParams
    const signin = this.#store.takeSignin(params.get('state') ?? '')
    if (!signin) throw new ConnectError('This sign-in is unknown or too old. Start it again.')
    const { title } = this.#provider(signin.provider)
    if (params.has('error')) {
      throw new ConnectError(`${title} refused the sign-in: ${params.get('error_description') ?? params.get('error')}`)
    }
    const code = params.get('code')
    if (!code) throw new ConnectError(`${title} sent no code`)
    const tokens = await this.#requestTokens(signin.provider, {
      grant_type: 'authorization_code', code, redirect_uri: this.#redirectUri,
    })
    // A refresh of the old sign-in may be under way, and would write over this one when it ends
    await this.#locked(signin.provider, () => this.#store.saveTokens(signin.provider, { scopes: signin.scopes, ...tokens }))
    return { provider: signin.provider, returnTo: signin.returnTo }
  }

  /** Does this answer mean that the access token isn't accepted? */
  isRefused(id, status, body) {
    const { refuses } = this.#provider(id)
    return refuses ? refuses(status, body) : status === 401
  }

  /** Does this answer mean too many requests? Only for providers that don't say it with status 429. */
  isBusy(id, status, body) {
    return this.#provider(id).busy?.(status, body) ?? false
  }

  async disconnect(id) {
    const { key } = this.#provider(id)
    await this.#locked(id, () => {
      if (key) this.#store.saveSettings(ownerOf(id), { key: null }, KEY_SETTINGS)
      this.#store.deleteTokens(id)
    })
  }

  /**
   * Resolves when no tokens are on their way. Wait for this before closing the store: many providers give a
   * refresh token that works once, so a new one that can't be saved means signing in again.
   */
  async settled() {
    while (this.#pending.size) await Promise.allSettled(this.#pending)
  }

  #track(promise) {
    this.#pending.add(promise)
    const done = () => this.#pending.delete(promise)
    promise.then(done, done)
    return promise
  }

  async #locked(id, work, options) {
    const lock = await this.#store.waitForLock(`refresh/${id}`, REFRESH_LOCK_TTL, options)
    try {
      return await work()
    } finally {
      lock.release()
    }
  }

  /**
   * A valid access token.
   * @param {string} id
   * @param {string[]} [scopes] fail if the user hasn't given these
   * @param {{rejected?: string, signal?: AbortSignal}} [options] rejected: a token the source refused
   */
  async accessToken(id, scopes = [], { rejected, signal } = {}) {
    const { title, key } = this.#provider(id)
    if (key) return this.#keyToken(id, { rejected, signal })
    const usable = () => {
      const tokens = this.#store.tokens(id)
      if (!tokens) throw new ConnectError(`${title} isn't connected`)
      const missing = missingScopes(tokens, scopes)
      if (missing.length) throw new ConnectError(`${title} has to be connected again to allow ${missing.join(', ')}`)
      this.#log?.hide(tokens.accessToken, tokens.refreshToken)
      const fresh = tokens.accessToken && tokens.accessToken !== rejected && this.#lasts(tokens)
      return { tokens, fresh }
    }

    const first = usable()
    if (first.fresh) return first.tokens.accessToken

    return this.#track(this.#locked(id, async () => {
      const { tokens, fresh } = usable() // somebody else may have refreshed it while we waited
      if (fresh) return tokens.accessToken
      if (!tokens.refreshToken) throw new ConnectError(`The sign-in to ${title} has expired. Connect it again.`)
      let renewed
      try {
        renewed = await this.#requestTokens(id, { grant_type: 'refresh_token', refresh_token: tokens.refreshToken })
      } catch (error) {
        // Shown to the user until the next sign-in, or until it works after all
        if (error instanceof ConnectError) this.#store.saveTokens(id, { ...tokens, refused: true })
        throw error
      }
      // Saved before anybody uses it: the old refresh token may already be dead.
      this.#store.saveTokens(id, { ...tokens, ...renewed, refused: undefined })
      return renewed.accessToken
    }, { signal }))
  }

  #lasts({ expires }) {
    return !expires || expires - EXPIRY_MARGIN > this.#store.now()
  }

  /** An access token for the key. There is nothing to refresh: when one ends, the key gives another. */
  async #keyToken(id, { rejected, signal }) {
    const { title } = this.#provider(id)
    const current = () => {
      const { key } = this.#store.settings(ownerOf(id))
      if (!key) throw new ConnectError(`${title}: the API key is missing`)
      const tokens = this.#store.tokens(id)
      this.#log?.hide(key, tokens?.accessToken)
      // The user may have given another key since
      const fresh = tokens?.accessToken && tokens.accessToken !== rejected && tokens.keyHash === hashOf(key) && this.#lasts(tokens)
      return { key, token: fresh ? tokens.accessToken : undefined }
    }

    const { token } = current()
    if (token) return token

    return this.#track(this.#locked(id, async () => {
      const { key, token: another } = current() // somebody else may have got it while we waited
      if (another) return another
      const keyHash = hashOf(key)
      try {
        const tokens = await this.#exchangeKey(id, key)
        this.#store.saveTokens(id, { ...tokens, keyHash })
        return tokens.accessToken
      } catch (error) {
        // Shown to the user until there is another key, or until it works after all
        if (error instanceof ConnectError) this.#store.saveTokens(id, { keyHash, refused: true })
        throw error
      }
    }, { signal }))
  }

  /** The answer is the token itself, a JWT, which tells when it ends. */
  async #exchangeKey(id, key) {
    const { title, tokenUrl, key: { authorization } } = this.#provider(id)
    const response = await this.#http.fetch(tokenUrl, { method: 'POST', headers: { accept: '*/*', authorization: authorization(key) } })
    const accessToken = (await response.text()).trim()
    if ([401, 403].includes(response.status)) throw new ConnectError(`${title} doesn't accept the API key. It may have expired. Create a new one.`)
    if (!response.ok) throw new Error(`${title} answered a request for an access token with status ${response.status}`)
    const expires = endOf(accessToken)
    if (!expires) throw new Error(`${title} sent no access token`)
    this.#log?.hide(accessToken)
    return { accessToken, expires }
  }

  async #requestTokens(id, grant) {
    const provider = this.#provider(id)
    const client = this.#client(id)
    const fields = { ...grant, ...provider.tokenParams }
    const headers = { 'content-type': 'application/x-www-form-urlencoded', accept: 'application/json' }
    if (provider.clientAuth === 'basic') {
      headers.authorization = `Basic ${Buffer.from(`${client.clientId}:${client.clientSecret}`).toString('base64')}`
      fields.client_id = client.clientId
    } else {
      fields.client_id = client.clientId
      fields.client_secret = client.clientSecret
    }
    const response = await this.#http.fetch(provider.tokenUrl, {
      method: 'POST', headers, body: new URLSearchParams(fields),
    })
    const text = await response.text()
    let answer
    try {
      answer = JSON.parse(text)
    } catch {
      throw new Error(`${provider.title} answered a sign-in request with status ${response.status} and no JSON`)
    }
    const { error, body } = provider.readTokens ? provider.readTokens(answer, response.status) : standard(answer, response)
    if (error) {
      // Only an answer that says so means the permission is gone. Anything else may pass by itself.
      const gone = /invalid_grant|invalid_token/.test(error) || (provider.isRevoked?.(answer) ?? false)
      if (gone && grant.grant_type === 'refresh_token') {
        throw new ConnectError(`${provider.title} no longer accepts the sign-in (${error}). Connect it again.`)
      }
      throw new Error(`${provider.title} refused the sign-in request: ${error}`)
    }
    if (!body?.access_token) throw new Error(`${provider.title} sent no access token`)
    this.#log?.hide(body.access_token, body.refresh_token)
    return {
      accessToken: body.access_token,
      ...(body.refresh_token && { refreshToken: body.refresh_token }), // Google sends it only the first time
      expires: body.expires_in ? this.#store.now() + Number(body.expires_in) * 1000 : null,
      ...grantedScopes(body.scope),
    }
  }
}

const hashOf = (key) => crypto.createHash('sha256').update(key).digest('hex')

/** When a JWT ends, in ms. Undefined if it isn't one. */
function endOf(token) {
  try {
    const { exp } = JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString())
    return Number.isFinite(exp) ? exp * 1000 : undefined
  } catch {
    return undefined
  }
}

function standard(answer, response) {
  if (response.ok && !answer.error) return { body: answer }
  const code = typeof answer.error === 'string' ? answer.error : answer.error?.message
  return { error: [code ?? `status ${response.status}`, answer.error_description].filter(Boolean).join(': ') }
}

// Users can untick permissions, so what was granted counts, not what was asked for.
function grantedScopes(scope) {
  if (!scope) return {}
  return { scopes: Array.isArray(scope) ? scope : scope.split(/[\s,]+/).filter(Boolean) }
}

function missingScopes(tokens, wanted) {
  if (!tokens?.scopes) return []
  return wanted.filter((scope) => !tokens.scopes.includes(scope))
}
