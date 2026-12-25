import readline from 'node:readline'
import { Writable } from 'node:stream'

/** @returns {(question: string, options?: {hidden?: boolean}) => Promise<string>} */
export function createPrompt({ input = process.stdin, output = process.stdout } = {}) {
  return (question, { hidden = false } = {}) => new Promise((resolve, reject) => {
    if (!input.isTTY) {
      reject(new Error('This command asks questions, so it needs a terminal. For settings there is --set name=value.'))
      return
    }
    output.write(question)
    // readline shows what is typed by writing it, so a stream that swallows everything hides it
    const silent = new Writable({ write: (chunk, encoding, done) => done() })
    const reader = readline.createInterface({ input, output: hidden ? silent : output, terminal: true })
    if (!hidden) reader.setPrompt(question)
    let answered = false
    reader.once('line', (line) => {
      answered = true
      reader.close()
      if (hidden) output.write('\n')
      resolve(line.trim())
    })
    reader.once('close', () => { if (!answered) reject(new Error('Stopped')) })
  })
}
