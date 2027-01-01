// OP: transactions of a bank account, from CSV files exported in the web bank.
//
// Put the files in the input folder and run the import. A file moves to the output folder when all
// its rows are stored. One that can't be read stays where it is.
import fs from 'node:fs/promises'
import path from 'node:path'
import { createHash } from 'node:crypto'
import { defineAdapter, describeError, SettingsError } from 'correl8'
import dayjs from 'dayjs'

const INDEX = 'op-transaction'
const DATE = /^\d{4}-\d\d-\d\d$/

/**
 * Rows of cells. A quoted cell may contain semicolons, line breaks and doubled quotes. Empty rows are left out.
 *
 * The bank doesn't double the quotes inside a text: "TOM"S CAFE". A cell that isn't right otherwise ends at the
 * first quote on the line that has a semicolon or the end of the line after it. That could hide a missing quote
 * by joining two cells, so all rows must have as many columns as the first.
 */
export function parseCsv(text) {
  const cell = /[^\S\r\n]*(?:"([^"]*(?:""[^"]*)*)"[^\S\r\n]*|"([^\r\n]*?)"[^\S\r\n]*|(?![^\S\r\n]*")([^;\r\n]*))(;|\r\n|\n|\r|$)/y
  const fail = (position, message) => {
    throw new Error(`line ${text.slice(0, position).split(/\r\n|\n|\r/).length}: ${message}`)
  }
  const rows = []
  let row = []
  let rowStart = 0
  for (;;) {
    const position = cell.lastIndex
    const match = cell.exec(text)
    if (!match) fail(position, 'a quotation mark is in the wrong place or missing')
    const [, quoted, loose, plain, end] = match
    row.push(quoted?.replaceAll('""', '"') ?? loose ?? plain.trim())
    if (end === ';') continue
    if (row.some(Boolean)) {
      if (rows.length && row.length !== rows[0].length) {
        fail(rowStart, `${row.length} columns, but the first row has ${rows[0].length}. Is a quotation mark missing?`)
      }
      rows.push(row)
    }
    if (end === '') return rows
    row = []
    rowStart = cell.lastIndex
  }
}

function parseDate(text) {
  const date = dayjs(text)
  // dayjs would turn 2026-02-31 into March, and 5.1.2026 into May
  if (!DATE.test(text) || date.format('YYYY-MM-DD') !== text) throw new Error('a date must look like 2026-01-31')
  return date
}

/** "-1 234,50" → -1234.5 */
function parseAmount(text) {
  const plain = text.replace(/\s/g, '').replace('−', '-').replace(',', '.')
  if (!/^[+-]?\d+(\.\d+)?$/.test(plain)) throw new Error('the amount is not a number')
  return Number(plain)
}

/**
 * A row is [booked, value date, amount, category, description, payer or payee, account, BIC,
 * reference, message, archive id]. The account is that of the other party; the file doesn't tell whose it is.
 */
export function toEvent(row) {
  if (row.length < 9) throw new Error(`only ${row.length} columns`)
  const [booked, valueDate, amount, category, description, party, account, bic, reference, message] = row
  parseDate(booked)
  const start = parseDate(valueDate)
  return {
    start,
    created: new Date(booked), // midnight in UTC, like in the documents stored before
    slice: false,
    module: 'CSV',
    dataset: INDEX,
    event: { provider: 'OP' },
    original: row,
    data: {
      transaction: {
        value_date: start.toISOString(),
        amount: parseAmount(amount),
        category, description, payer_or_payee: party, account, bic,
        reference: reference.replace(/^ref=/, ''),
        message,
      },
    },
  }
}

/**
 * The events of one file, with ids that are the same in every export that contains the row.
 *
 * One payment order can give several rows with the same archive id, so rows that look the same are
 * numbered. An export contains whole days, so the numbers agree in overlapping files.
 *
 * Until 2026 the id was the name of the file and the number of the row. scripts/repair/op-ids.js gives
 * those documents these ids.
 */
export function toEvents(rows) {
  const counts = new Map()
  return rows.map((row, i) => {
    try {
      const event = toEvent(row)
      const { account, amount } = event.data.transaction
      const archiveId = row[10] || createHash('sha256').update(JSON.stringify(row)).digest('hex').slice(0, 16)
      const key = [account.replace(/\s/g, ''), row[0], row[1], amount.toFixed(2), archiveId].join('_')
      const number = (counts.get(key) ?? 0) + 1
      counts.set(key, number)
      return { id: `${key}_${number}`, ...event }
    } catch (error) {
      throw new Error(`transaction ${i + 1}`, { cause: error })
    }
  })
}

export default defineAdapter({
  id: 'op',
  title: 'OP',
  description: 'Bank transactions, from CSV files exported in the web bank',
  settings: {
    inputDir: { label: 'Input folder', type: 'path', required: true, help: 'Put the exported .csv files here' },
    outputDir: { label: 'Output folder', type: 'path', required: true, help: 'Files are moved here when they are stored' },
  },
  indices: {
    [INDEX]: {
      transaction: {
        value_date: 'date', amount: 'float', category: 'keyword', description: 'keyword', payer_or_payee: 'keyword',
        account: 'keyword', bic: 'keyword', reference: 'keyword', message: 'keyword',
      },
    },
  },
  // files come when somebody exports them, perhaps once a year
  staleAfter: null,

  async import(ctx) {
    const { inputDir, outputDir } = ctx.settings
    if (path.resolve(inputDir) === path.resolve(outputDir)) throw new SettingsError('The input and output folders must be different')
    const files = (await fs.readdir(inputDir)).filter((name) => /\.csv$/i.test(name)).sort()
    const failures = []
    for (const name of files) {
      try {
        const file = path.join(inputDir, name)
        await ctx.index(INDEX, toEvents(await readRows(file)))
        await move(file, outputDir)
      } catch (error) {
        ctx.signal.throwIfAborted()
        failures.push(`${name}: ${describeError(error)}`)
      }
    }
    if (failures.length) throw new Error(`${failures.length} of ${files.length} files failed and stay in the input folder. ${failures.join('; ')}`)
  },
})

async function readRows(file) {
  // stops at bytes that aren't UTF-8, rather than storing names with broken letters; removes the BOM
  const rows = parseCsv(new TextDecoder('utf-8', { fatal: true }).decode(await fs.readFile(file)))
  if (!rows.length) throw new Error('the file is empty') // perhaps it is still being copied
  return DATE.test(rows[0][0]) ? rows : rows.slice(1) // normally the first row has the names of the columns
}

/** Never replaces a file of the same name. Copies, because the folders may be on different disks. */
async function move(file, folder) {
  const { name, ext } = path.parse(file)
  for (let number = 1; ; number++) {
    try {
      await fs.copyFile(file, path.join(folder, `${name}${number > 1 ? `-${number}` : ''}${ext}`), fs.constants.COPYFILE_EXCL)
      break
    } catch (error) {
      if (error.code !== 'EEXIST') throw error
    }
  }
  await fs.unlink(file)
}
