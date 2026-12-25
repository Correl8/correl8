// Stands in for sendmail: writes what it gets into a file, and ends with the given code.
import fs from 'node:fs'

const [file, code] = process.argv.slice(2)
fs.writeFileSync(file, fs.readFileSync(0))
process.exit(Number(code))
