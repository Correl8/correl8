// What phones and other devices send here. No session: every receiver has a token.
import express from 'express'
import { createReceiver, hasToken, SettingsError } from 'correl8'

const BODY_LIMIT = '50mb' // a phone sends everything at once after a long time without a network

/** "host=id,host2=id2" as {host: id}. Throws if it can't be right: a typo would lose data unnoticed. */
export function parseReceiverHosts(text = '', adapters) {
  const hosts = {}
  for (const pair of text.split(',').map((part) => part.trim()).filter(Boolean)) {
    const [host, id, ...rest] = pair.split('=').map((part) => part.trim())
    if (!host || !id || rest.length) throw new SettingsError(`CORREL8_RECEIVER_HOSTS must look like "host=adapter,host2=adapter2", not "${pair}"`)
    if (adapters.get(id)?.kind !== 'receiver') throw new SettingsError(`CORREL8_RECEIVER_HOSTS: "${id}" is not a receiver`)
    hosts[host.toLowerCase()] = id
  }
  return hosts
}

export function createReceivers({ adapters, store, correl8, connections, log, hosts = {} }) {
  const receivers = new Map([...adapters.values()]
    .filter((adapter) => adapter.kind === 'receiver')
    .map((adapter) => [adapter.id, { adapter, receive: createReceiver({ adapter, store, correl8, connections, log }) }]))
  const idByHost = new Map(Object.entries(hosts).map(([host, id]) => [host.toLowerCase(), id]))

  // createReceiver checks the token too, but only after the body has been read. Strangers must not
  // be able to fill the memory with 50 MB at a time.
  function checkToken(req, res, next) {
    if (hasToken(req, store.settings(req.receiver.adapter.id).token)) return next()
    res.status(401).json({ error: 'Wrong or missing token' })
  }

  async function handle(req, res) {
    const { adapter, receive } = req.receiver
    let answer
    try {
      answer = await receive({ query: req.query, body: req.body, headers: req.headers })
    } catch (error) {
      log.error(`${adapter.title}: what was sent couldn't be stored:`, error)
      // Anything but "ok" makes the sender keep its data and try again
      return res.status(500).json({ error: "This couldn't be stored. Send it again later." })
    }
    res.status(answer.status)
    if (answer.body === undefined) res.end()
    else res.json(answer.body)
  }

  const router = express.Router()
  const steps = [
    (req, res, next) => {
      res.set('Cache-Control', 'no-store')
      next()
    },
    checkToken,
    express.json({ limit: BODY_LIMIT, type: () => true }), // not every sender says that it is JSON
    handle,
  ]
  router.post('/receive/:id', (req, res, next) => {
    req.receiver = receivers.get(req.params.id)
    if (req.receiver) return next()
    res.status(404).json({ error: 'There is no such receiver' })
  }, ...steps)
  router.post('/', (req, res, next) => {
    req.receiver = receivers.get(idByHost.get(req.hostname?.toLowerCase()))
    next(req.receiver ? undefined : 'route')
  }, ...steps)
  return router
}
