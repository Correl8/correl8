// The costs of a car, from a Google sheet with a row for each time that something was paid.
import { defineAdapter } from 'correl8'
import { CONNECTION, localDay, number, numberRepeated, readTable, settings } from '../googlesheets/sheet.js'

const DATASET = 'googlesheets.car'

/** The date is like 2026-06-15. */
export const dayOf = (row) => localDay(...String(row[1]).split('-').map((part) => parseInt(part, 10)))

function sheetOf(row) {
  return {
    carModel: row[0],
    odometer: Math.trunc(number(row[2])),
    odometerSinceLast: Math.trunc(number(row[3])),
    fuelCost: number(row[4]),
    fuelLitres: number(row[5]),
    station: row[6],
    fuelCostPerLitre: number(row[7]),
    fuelConsumption: number(row[8]),
    insuranceCost: number(row[9]),
    maintenanceCost: number(row[10]),
    otherCost: number(row[11]),
    otherCostDescription: row[12],
  }
}

/** The row as it is. */
export function toEvent(row, day) {
  return { id: day.toISOString(), start: day, module: 'all', dataset: DATASET, original: row, data: { sheet: sheetOf(row) } }
}

/** An event for each cost on the row. */
export function costEvents(row, day) {
  const sheet = sheetOf(row)
  const cost = (type, amount, more) => ({
    id: `${day.valueOf()}-${type.toLowerCase()}`, // written in another way than the id of the row, but that can't change
    start: day,
    module: type.toLowerCase(),
    dataset: DATASET,
    original: row,
    data: { sheet: { carModel: sheet.carModel, type, cost: amount, ...more } },
  })
  return [
    cost('Fuel', sheet.fuelCost, { desc: `${sheet.fuelLitres} @ ${sheet.fuelCostPerLitre} (${sheet.station})` }),
    cost('Insurance', sheet.insuranceCost),
    cost('Maintenance', sheet.maintenanceCost),
    cost('Other', sheet.otherCost),
  ].filter((event) => event.data.sheet.cost)
}

export default defineAdapter({
  id: 'car',
  title: 'Car',
  description: 'Fuel, insurance and other costs of a car, from a Google sheet',
  settings: settings('A:M'),
  connection: CONNECTION,
  indices: {
    'googlesheets-car': {
      sheet: {
        carModel: 'keyword', odometer: 'integer', odometerSinceLast: 'integer',
        fuelCost: 'float', fuelLitres: 'float', station: 'keyword', fuelCostPerLitre: 'float', fuelConsumption: 'float',
        insuranceCost: 'float', maintenanceCost: 'float', otherCost: 'float', otherCostDescription: 'keyword',
      },
    },
    'googlesheets-car-cost': { sheet: { carModel: 'keyword', cost: 'float', type: 'keyword', desc: 'keyword' } },
  },
  schedule: '50 * * * *',
  staleAfter: '60d',

  async import(ctx) {
    const table = await readTable(ctx, { headings: 1, needs: 1, dayOf })
    await ctx.replaceAll('googlesheets-car', numberRepeated(table.map(({ row, day }) => toEvent(row, day))))
    await ctx.replaceAll('googlesheets-car-cost', numberRepeated(table.flatMap(({ row, day }) => costEvents(row, day))))
  },
})
