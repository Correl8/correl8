// Runs one import in a process of its own: a crash or a leak in it touches nothing else.
import { spawn } from 'node:child_process'
import path from 'node:path'
import { createInterface } from 'node:readline'

const CLI = path.resolve(import.meta.dirname, '../cli/correl8.js')
const GRACE = 35e3 // from SIGTERM to SIGKILL: a sign-in may be being renewed, which takes at most 30 s

/**
 * @param {object} options
 * @param {import('correl8').Logger} options.log
 * @param {(id: string) => number} options.timeLimit after how many ms an import is stopped
 * @param {string[]} [options.command] the program and its first arguments
 */
export function createWorker({ log, timeLimit, command = [process.execPath, CLI], grace = GRACE }) {
  const children = new Map() // process -> a promise that ends with it

  function end(child) {
    child.kill('SIGTERM')
    const kill = setTimeout(() => child.kill('SIGKILL'), grace)
    child.once('close', () => clearTimeout(kill))
  }

  return {
    /** @returns {Promise<{code: number|null, reason?: string}>} code null: killed, or never started */
    start(id, { trigger = 'schedule', from, to, again } = {}) {
      const [program, ...first] = command
      const args = [...first, 'run', id, '--trigger', trigger, ...(from ? ['--from', from] : []), ...(to ? ['--to', to] : []), ...(again ? ['--again'] : [])]
      // The same environment and folder, so that it finds the same settings file
      const child = spawn(program, args, { stdio: ['ignore', 'pipe', 'pipe'] })
      const longest = timeLimit(id)
      let reason
      const limit = setTimeout(() => {
        reason = `Stopped because it took more than ${Math.round(longest / 60e3)} minutes`
        log.warn(`${id}: ${reason}`)
        end(child)
      }, longest)
      createInterface({ input: child.stdout }).on('line', (line) => log.info(`${id}: ${line}`))
      createInterface({ input: child.stderr }).on('line', (line) => log.error(`${id}: ${line}`))

      const ended = new Promise((resolve) => {
        child.once('error', (error) => {
          log.error(`${id}: the process has a problem:`, error)
          reason ??= "The import couldn't be started"
          if (child.pid === undefined) resolve({ code: null, reason }) // there will be no "close"
        })
        child.once('close', (code, signal) => {
          if (code === null) reason ??= `The process was ended by ${signal}`
          resolve({ code, reason })
        })
      }).finally(() => {
        clearTimeout(limit)
        children.delete(child)
      })
      children.set(child, ended)
      return ended
    },

    /** Ends everything that still runs. */
    async stop() {
      for (const child of children.keys()) end(child)
      await Promise.all(children.values())
    },
  }
}
