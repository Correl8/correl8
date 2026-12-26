// Any Google sheet with a row for each day or moment: the headings name the fields, and a column headed
// Date, Time or When tells when. https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/get
//
// The whole sheet is read every time, so corrections to old rows are found too, and deleted rows go.
import { defineAdapter, SettingsError } from 'correl8'
import dayjs from 'dayjs'
import { CONNECTION, numberRepeated } from './sheet.js'

const API = 'https://sheets.googleapis.com/v4/spreadsheets'
const INDEX = 'googlesheets'
const NAME = /^[a-z0-9][a-z0-9-]*$/
const WHEN = /^(date|time|when|day|timestamp)$/i

/** The lines of the setting as {key, sheetId, range}. Throws if one can't be right. */
export function parseSheets(text = '') {
  const sheets = []
  for (const [i, line] of text.split('\n').map((l) => l.trim()).entries()) {
    if (!line || line.startsWith('#')) continue
    const [key, sheetId, ...rest] = line.split(/\s+/)
    const range = rest.join(' ')
    if (!NAME.test(key ?? '') || !sheetId || !range) {
      throw new SettingsError(`Sheets, line ${i + 1}: write a name (a–z, 0–9, -), the sheet ID and the range, such as: weight 1AbC… Sheet1!A:D`)
    }
    if (sheets.some((s) => s.key === key)) throw new SettingsError(`Sheets, line ${i + 1}: the name ${key} is used twice`)
    sheets.push({ key, title: key, sheetId, range })
  }
  return sheets
}

/** Field names from the headings: without dots, which would make objects; empty ones are left out. */
export function fieldNames(headings) {
  const seen = new Map()
  return headings.map((heading) => {
    const name = String(heading ?? '').replaceAll('.', ' ').replace(/\s+/g, ' ').trim()
    if (!name) return undefined
    const count = (seen.get(name) ?? 0) + 1
    seen.set(name, count)
    return count === 1 ? name : `${name} ${count}`
  })
}

/**
 * A cell of the date column as a moment in local time: a date or date and time of the sheet (a serial
 * number of days), or text like 2026-06-15, 2026-06-15 08:30 or 15.6.2026 8:30. Undefined if it isn't one.
 */
export function whenOf(cell) {
  if (typeof cell === 'number' && Number.isFinite(cell)) {
    const days = Math.floor(cell)
    const ms = Math.round((cell - days) * 86400) * 1000
    // Day 0 is 30 December 1899
    return { time: dayjs(new Date(1899, 11, 30 + days)).add(ms, 'ms'), hasTime: ms > 0 }
  }
  const text = String(cell ?? '').trim()
  const finnish = /^(\d{1,2})\.(\d{1,2})\.(\d{4})(?:\s+(\d{1,2})[:.](\d{2}))?$/.exec(text)
  const iso = /^(\d{4})-(\d{2})-(\d{2})(?:[T\s](\d{1,2}):(\d{2}))?$/.exec(text)
  const parts = finnish ? [finnish[3], finnish[2], finnish[1], finnish[4], finnish[5]] : iso?.slice(1)
  if (!parts) return undefined
  const [year, month, date, hour = 0, minute = 0] = parts.map((p) => (p === undefined ? undefined : Number(p)))
  const day = new Date(year, month - 1, date, hour, minute)
  if (day.getFullYear() !== year || day.getMonth() !== month - 1 || day.getDate() !== date || hour > 23 || minute > 59) return undefined
  return { time: dayjs(day), hasTime: parts[3] !== undefined }
}

/** One row: numbers under `numbers`, other values under `texts`, both by heading. */
export function toEvent(sheet, names, whenColumn, row) {
  const when = whenOf(row[whenColumn])
  if (!when) return undefined
  const numbers = {}
  const texts = {}
  const original = {}
  names.forEach((name, i) => {
    const cell = row[i]
    if (!name || i === whenColumn || cell === undefined || cell === null || cell === '') return
    original[name] = cell
    if (typeof cell === 'number' && Number.isFinite(cell)) numbers[name] = cell
    else texts[name] = String(cell)
  })
  if (!Object.keys(original).length) return undefined // a row with only a date, or formulas that give nothing
  return {
    id: `${sheet}-${when.time.toISOString()}`,
    start: when.time,
    module: INDEX,
    dataset: `${INDEX}.${sheet}`,
    original: { [names[whenColumn] ?? 'Date']: row[whenColumn], ...original },
    slice: when.hasTime,
    data: { googlesheets: { sheet, numbers, texts } },
  }
}

export default defineAdapter({
  id: 'googlesheets',
  title: 'Google Sheets',
  description: 'Rows of your own Google sheets: the headings name the fields, a Date, Time or When column tells when',
  connection: CONNECTION,
  settings: {
    sheets: {
      label: 'Sheets', type: 'text', required: true,
      help: 'One sheet on each line: a name of your own (a–z, 0–9, -), the sheet ID (the long code in its address, between /d/ and /edit) and the range, headings included, such as: weight 1AbC… Sheet1!A:D',
    },
  },
  indices: { [INDEX]: { googlesheets: { sheet: 'keyword', numbers: { '*': 'double' }, texts: { '*': 'keyword' } } } },
  schedule: '40 * * * *',
  staleAfter: null, // a sheet may be filled in rarely

  streams(ctx) {
    return parseSheets(ctx.settings.sheets)
  },

  async import(ctx) {
    const { key, sheetId, range } = ctx.stream
    // Numbers as numbers, and dates as serial numbers, whatever the sheet's own format
    const query = new URLSearchParams({ valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'SERIAL_NUMBER' })
    const { values = [] } = await ctx.api(`${API}/${encodeURIComponent(sheetId)}/values/${encodeURIComponent(range)}?${query}`)
    const [headings = [], ...rows] = values
    const names = fieldNames(headings)
    const whenColumn = Math.max(0, names.findIndex((name) => WHEN.test(name ?? '')))
    if (!rows.length) throw new Error(`${key}: the range has no rows under the headings. Is it right? Nothing was deleted.`)
    const events = []
    rows.forEach((row, i) => {
      const event = toEvent(key, names, whenColumn, row)
      if (event) events.push(event)
      else if (row.some((cell, c) => c !== whenColumn && cell !== '' && cell !== null && cell !== undefined)) {
        ctx.log.warn(`${key}: row ${i + 2} has no valid date in column ${whenColumn + 1}, skipped`)
      }
    })
    const unique = numberRepeated(events)
    await ctx.index(INDEX, unique)
    await ctx.remove(INDEX, { 'googlesheets.sheet': key }, { except: unique.map((e) => e.id) })
  },
})
