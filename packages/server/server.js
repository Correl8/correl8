// Entry point: `npm start -w packages/server`.
//
// Environment, besides what setup() in packages/core reads:
//   PORT, HOST               where to listen; default 6838 on 127.0.0.1, for a proxy with https
//   CORREL8_RECEIVER_HOSTS   "host=adapter,host2=adapter2": POST / on that host is for the receiver
//   CORREL8_MAIL_TO          who gets a mail when an adapter stops working
import fs from 'node:fs'
import path from 'node:path'
import { loadAdapters, RUN_TIME, SettingsError, setup } from 'correl8'
import { createApp } from './app.js'
import { createNotifier } from './notify.js'
import { parseReceiverHosts } from './receivers.js'
import { createScheduler } from './scheduler.js'
import { createWorker } from './worker.js'

const ROOT = path.resolve(import.meta.dirname, '../..')
const MARGIN = 5 * 60e3

try {
  await serve()
} catch (error) {
  console.error(error instanceof SettingsError ? error.message : error)
  process.exit(1)
}

async function serve() {
  // As the command line does. What is set in the environment wins.
  const file = path.join(ROOT, '.env')
  if (fs.existsSync(file)) process.loadEnvFile(file)
  const { env } = process
  const { store, correl8, connections, log, url } = setup(env, { root: ROOT })
  const adapters = await loadAdapters(path.join(ROOT, 'adapters'))
  const receiverHosts = parseReceiverHosts(env.CORREL8_RECEIVER_HOSTS, adapters)

  // An import starts nothing new after RUN_TIME, but may finish what it has begun
  const worker = createWorker({ log, timeLimit: (id) => RUN_TIME + adapters.get(id).limits.timeout + MARGIN })
  const notify = createNotifier({ store, connections, log, mailTo: env.CORREL8_MAIL_TO })
  const scheduler = createScheduler({ adapters, store, log, start: worker.start, notify })
  const app = createApp({ adapters, store, correl8, connections, log, url, scheduler, receiverHosts })

  const server = app.listen(Number(env.PORT ?? 6838), env.HOST ?? '127.0.0.1', (error) => {
    if (error) {
      log.error("Can't listen:", error)
      process.exit(1)
    }
    const { address, port } = server.address()
    log.info(`Correl8 listens on ${address}:${port}, for ${url}`)
  })
  // Longer than a proxy keeps its connections, or it would send a request to one that just closed
  server.keepAliveTimeout = 65e3
  server.headersTimeout = 70e3

  let stopping = false
  const stop = async (signal) => {
    if (stopping) process.exit(1) // asked twice: don't wait
    stopping = true
    log.info(`Stopping (${signal})`)
    const closed = new Promise((resolve) => { server.close(resolve) }) // when the last request is answered
    await scheduler.stop()
    await worker.stop()
    await connections.settled()
    setTimeout(() => server.closeAllConnections(), 5e3)
    await closed
    await correl8.close()
    store.close()
    process.exit(0)
  }
  for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => stop(signal))
}
