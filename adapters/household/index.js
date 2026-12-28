// Monthly heating, electricity and water consumption of a house, from a Google sheet with a block for each:
// a heading such as "Electricity [kWh]", a row with "Year" and the months, and a row for each year.
// The layout is that of the tab "Energia" in Motiva's Pientalon huoltokirja, in Finnish or in English.
import { defineAdapter } from 'correl8'
import { CONNECTION, localDay, number, readValues, settings } from '../googlesheets/sheet.js'

const INDEX = 'household'
const KINDS = [
  { kind: 'heating', unit: 'kwh', name: 'Heating [kWh]', heading: /^(lämpö|heating) ?\[kwh\]$/ },
  { kind: 'electricity', unit: 'kwh', name: 'Electricity [kWh]', heading: /^(sähkö|electricity) ?\[kwh\]$/ },
  { kind: 'water', unit: 'm3', name: 'Water [m3]', heading: /^(vesi|water) ?\[m[3³]\]$/ },
]
const YEAR = /^(vuosi|year)$/
const MONTHS = [
  ['tammikuu', 'january'], ['helmikuu', 'february'], ['maaliskuu', 'march'], ['huhtikuu', 'april'],
  ['toukokuu', 'may'], ['kesäkuu', 'june'], ['heinäkuu', 'july'], ['elokuu', 'august'],
  ['syyskuu', 'september'], ['lokakuu', 'october'], ['marraskuu', 'november'], ['joulukuu', 'december'],
]

const textOf = (cell) => String(cell ?? '').normalize('NFC').replace(/\s+/g, ' ').trim()
const isEmpty = (cell) => textOf(cell) === ''

/** The first row from `from` on that has something in the column. */
function nextFilled(values, from, column) {
  for (let i = from; i < values.length; i++) if (!isEmpty(values[i][column])) return i
  return -1
}

/** Where the block is: the column of the years, the columns of the months, and the first row under them. */
function findBlock(values, { name, heading }) {
  for (const [i, row] of values.entries()) {
    for (const [column, cell] of row.entries()) {
      if (!heading.test(textOf(cell).toLowerCase())) continue
      const top = nextFilled(values, i + 1, column)
      // The same text may be somewhere else too, such as in a summary
      if (top < 0 || !YEAR.test(textOf(values[top][column]).toLowerCase())) continue
      const names = values[top].map((text) => textOf(text).toLowerCase())
      const months = MONTHS.map((month) => names.findIndex((text, c) => c > column && month.includes(text)))
      const missing = months.indexOf(-1)
      if (missing >= 0) throw new Error(`${name}: the month ${MONTHS[missing].join(' / ')} is missing from the row under the heading. Nothing was changed.`)
      return { column, months, first: top + 1 }
    }
  }
  // A lost heading must not delete what has been stored of it
  throw new Error(`The range has no block "${name}" with a row of "Year" and the months under it. Keep all three blocks, also those without numbers. Nothing was changed.`)
}

/**
 * A cell as a number, or undefined. number() alone would read 1 from the text "1 234,5", and something from
 * "1.234,5" too.
 */
export function amountOf(cell) {
  if (typeof cell === 'number') return cell
  const text = textOf(cell).replaceAll(' ', '')
  return /^-?\d+([.,]\d+)?(kwh|m[3³])?$/i.test(text) ? number(text) : undefined
}

/** The filled cells of the three blocks, as {kind, unit, year, month, cell, amount}. */
export function readMonths(values, warn = () => {}) {
  return KINDS.flatMap((block) => {
    const { kind, unit, name } = block
    const { column, months, first } = findBlock(values, block)
    const years = new Set()
    const found = []
    for (let i = first; i < values.length; i++) {
      const row = values[i]
      const text = textOf(row[column])
      const where = `${name}, row ${i + 1} of the range`
      if (!text) {
        if (months.some((c) => !isEmpty(row[c]))) warn(`${where} has no year, skipped`)
        continue
      }
      // The years are formulas: one error would hide all the years after it
      if (text.startsWith('#')) throw new Error(`${where}: the year is an error. Nothing was changed.`)
      if (!/^(19|20)\d\d$/.test(text)) break // something else, or the next block
      const year = Number(text)
      if (years.has(year)) {
        warn(`${where}: the year ${year} is there already, skipped`)
        continue
      }
      years.add(year)
      months.forEach((c, m) => {
        const cell = row[c]
        if (isEmpty(cell)) return
        const amount = amountOf(cell)
        if (amount === undefined) warn(`${where}: month ${m + 1} is not a number, skipped`)
        else found.push({ kind, unit, year, month: m + 1, cell, amount })
      })
    }
    return found
  })
}

export function toEvent({ kind, unit, year, month, cell, amount }) {
  return {
    id: `${year}-${String(month).padStart(2, '0')}-${kind}`,
    start: localDay(year, month, 1),
    kind: 'metric',
    module: kind,
    original: { kind, unit, year, month, value: cell },
    slice: false,
    data: { household: { [unit]: amount } },
  }
}

const { sheetId, range } = settings('A:N')

export default defineAdapter({
  id: 'household',
  title: 'Household',
  description: 'Heating, electricity and water consumption of each month, from a Google sheet',
  settings: {
    sheetId,
    range: {
      ...range, default: 'Energia',
      help: 'The tab with the three blocks, such as Energia. The blocks are found by their headings',
    },
  },
  connection: CONNECTION,
  indices: { [INDEX]: { household: { kwh: 'float', m3: 'float' } } },
  schedule: '35 6 * * *',
  staleAfter: '150d', // the meters may be read only every three months

  // Everything every time: a reading that is corrected changes the months before it
  async import(ctx) {
    const months = readMonths(await readValues(ctx), (message) => ctx.log.warn(message))
    await ctx.replaceAll(INDEX, months.map(toEvent))
  },
})
