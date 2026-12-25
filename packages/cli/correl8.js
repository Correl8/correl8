#!/usr/bin/env node
import fs from 'node:fs'
import { fileURLToPath } from 'node:url'
import { main } from './src/main.js'

const env = fileURLToPath(new URL('../../.env', import.meta.url))
if (fs.existsSync(env)) process.loadEnvFile(env)

const stop = new AbortController()
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => stop.abort(new Error(`Stopped by ${signal}`)))

process.exitCode = await main(process.argv.slice(2), { signal: stop.signal })
