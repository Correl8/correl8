// Reads a table from a Google sheet, for car and household; googlesheets uses CONNECTION and numberRepeated.
// https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/get
//
// The whole table is read every time, so corrections to old rows are found too.
import dayjs from 'dayjs'

const API = 'https://sheets.googleapis.com/v4/spreadsheets'

export const CONNECTION = { provider: 'google', scopes: ['https://www.googleapis.com/auth/spreadsheets.readonly'] }

export const settings = (columns) => ({
  sheetId: {
    label: 'Sheet ID', required: true,
    help: 'The long code in the address of the sheet, between /d/ and /edit',
  },
  range: {
    label: 'Range', required: true,
    help: `The tab and its columns, such as Sheet1!${columns}, headings included`,
  },
})

/** All cells of the range in the settings, row by row: numbers as numbers, but dates as they are shown in the sheet. */
export async function readValues(ctx) {
  const { sheetId, range } = ctx.settings
  const query = new URLSearchParams({ valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'FORMATTED_STRING' })
  const { values = [] } = await ctx.api(`${API}/${encodeURIComponent(sheetId)}/values/${encodeURIComponent(range)}?${query}`)
  return values
}

/**
 * The rows under the headings, except those where the column `needs` is empty: under the table there are often
 * rows that have only formulas.
 * @param {{headings: number, needs: number, dayOf: (row: Array) => object|undefined}} table
 * @returns {Promise<{row: Array, day: object}[]>}
 */
export async function readTable(ctx, { headings, needs, dayOf }) {
  const rows = (await readValues(ctx)).slice(headings)
  return rows.flatMap((row, i) => {
    if ([undefined, null, ''].includes(row[needs])) return []
    const day = dayOf(row)
    if (day) return [{ row, day }]
    ctx.log.warn(`Row ${headings + i + 1} has no valid date, skipped`)
    return []
  })
}

/** Midnight in local time: the ids are made from it. Undefined if there is no such day. */
export function localDay(year, month, date) {
  const day = new Date(year, month - 1, date)
  const exists = day.getFullYear() === year && day.getMonth() === month - 1 && day.getDate() === date
  return exists ? dayjs(day) : undefined
}

/** A cell as a number. Without one it is NaN, which is stored as null. */
export function number(cell) {
  return parseFloat(String(cell).replace(',', '.'))
}

/** The ids come from the date. If it repeats, the first one keeps its id, and the others get -2, -3 … */
export function numberRepeated(events) {
  const seen = new Map()
  return events.map((event) => {
    const count = (seen.get(event.id) ?? 0) + 1
    seen.set(event.id, count)
    return count === 1 ? event : { ...event, id: `${event.id}-${count}` }
  })
}
