// The web server: receivers, sign-ins, API and the files of the interface.
import path from 'node:path'
import express from 'express'
import { createApi } from './api.js'
import { createAuth } from './auth.js'
import { createReceivers } from './receivers.js'

const HEADERS = {
  'Content-Security-Policy': [
    "default-src 'none'", "script-src 'self'", "style-src 'self'", "img-src 'self' data:", "font-src 'self'",
    "connect-src 'self'", "manifest-src 'self'", "form-action 'self'", "base-uri 'none'", "frame-ancestors 'none'",
  ].join('; '),
  'X-Frame-Options': 'DENY',
  'X-Content-Type-Options': 'nosniff',
  'Referrer-Policy': 'same-origin',
  'Cross-Origin-Resource-Policy': 'same-origin',
}
const PROBLEMS = { 'entity.parse.failed': 'This is not valid JSON', 'entity.too.large': 'This is too large' }

/**
 * @param {object} options
 * @param {Map<string, object>} options.adapters
 * @param {import('correl8').Store} options.store
 * @param {import('correl8').Correl8} options.correl8
 * @param {import('correl8').Connections} options.connections
 * @param {import('correl8').Logger} options.log
 * @param {string} options.url public address of the web interface
 * @param {object} options.scheduler from createScheduler
 * @param {Record<string, string>} [options.receiverHosts] host -> id of a receiver
 * @param {string} [options.publicDir]
 * @param {() => number} [options.now]
 */
export function createApp({
  adapters, store, correl8, connections, log, url, scheduler, receiverHosts = {},
  publicDir = path.join(import.meta.dirname, 'public'), now = Date.now,
}) {
  const app = express()
  app.disable('x-powered-by')
  app.set('trust proxy', 'loopback') // others could invent the address they come from
  app.use((req, res, next) => {
    res.set(HEADERS)
    next()
  })

  const auth = createAuth({ store, url, now })
  const api = createApi({ adapters, store, connections, log, url, scheduler, auth, now })
  app.use(createReceivers({ adapters, store, correl8, connections, log, hosts: receiverHosts }))
  app.get('/authcallback', api.callback)
  app.use('/api', api.router)
  // no-cache: the browser asks every time whether the file has changed, so an update shows at once
  app.use(express.static(publicDir, { redirect: false, cacheControl: false, setHeaders: (res) => res.set('Cache-Control', 'no-cache') }))
  app.use((req, res) => res.status(404).type('text').send('Not found'))

  app.use((error, req, res, next) => {
    if (res.headersSent) return next(error)
    // Errors of the request, from Express. Their messages aren't used: they can quote what was sent.
    if (error.status < 500 && (error.expose || error instanceof URIError)) {
      return res.status(error.status).json({ error: PROBLEMS[error.type] ?? "This request isn't valid" })
    }
    // Without the query: it may hold a token
    log.error(`${req.method} ${req.originalUrl.split('?')[0]}:`, error)
    log.debug(error.stack)
    res.status(500).json({ error: 'Something went wrong. The log of the server tells more.' })
  })
  return app
}
