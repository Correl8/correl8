// Water consumption, from a Google sheet with a row for each reading of the meter, every three months.
import { defineAdapter } from 'correl8'
import { CONNECTION, localDay, number, numberRepeated, readTable, settings } from '../googlesheets/sheet.js'

/** The date is like 15.6.2026. */
export function dayOf(row) {
  const [date, month, year] = String(row[0]).split('.').map((part) => parseInt(part, 10))
  return localDay(year, month, date)
}

export function toEvent(row, day) {
  return {
    id: day.toISOString(),
    start: day,
    kind: 'metric',
    module: 'all',
    dataset: 'googlesheets-water',
    original: row,
    // The document is dated by the day of the reading. Only these two tell which period it covers.
    event: {
      start: day.subtract(3, 'month').add(1, 'day').format(),
      end: day.add(1, 'day').subtract(1, 'ms').valueOf(),
    },
    slice: false,
    data: {
      sheet: {
        meterReading: number(row[1]),
        consumption: number(row[2]),
        pricePerLitre: number(row[4]),
        fixedAmount: number(row[5]),
        price: number(row[6]),
      },
    },
  }
}

export default defineAdapter({
  id: 'water',
  title: 'Water',
  description: 'Water consumption and its price, from a Google sheet',
  settings: settings('A:G'),
  connection: CONNECTION,
  indices: {
    'googlesheets-water': {
      sheet: { meterReading: 'float', consumption: 'float', pricePerLitre: 'float', fixedAmount: 'float', price: 'float' },
    },
  },
  schedule: '35 6 * * *',
  staleAfter: '150d',

  async import(ctx) {
    const table = await readTable(ctx, { headings: 2, needs: 1, dayOf })
    await ctx.replaceAll('googlesheets-water', numberRepeated(table.map(({ row, day }) => toEvent(row, day))))
  },
})
