import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { amountOf } from '../index.js'

const FI = {
  headings: ['Lämpö [kWh]', 'Sähkö [kWh]', 'Vesi [m3]'],
  header: ['Vuosi', 'tammikuu', 'helmikuu', 'maaliskuu', 'huhtikuu', 'toukokuu', 'kesäkuu', 'heinäkuu', 'elokuu', 'syyskuu', 'lokakuu', 'marraskuu', 'joulukuu', 'Yhteensä'],
}
const EN = {
  headings: ['Heating [kWh]', 'Electricity [kWh]', 'Water [m3]'],
  header: ['Year', 'January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December', 'Total'],
}
const HEATING = [[2024, 1900, 1700, 1500, '', '', '', '', '', '', '', '', '', 5100], [2025, 1800, 0, '', '', '', '', '', '', '', '', '', '', 1800]]
const ELECTRICITY = [[2025, 410.5, '', 380, 350, '', '', '', '', '', 390, 400, '', 1930.5]]
const WATER = [[2025, 19.5, 13.3333, 13.3333, '', '', '', '', '', '', '', '', '', 46.1666]]

/** A block, beginning in column B. */
const block = (heading, header, years) => [[heading], header, ...years].map((row) => ['', ...row])
/** The whole tab, with `between` after each block. */
const tab = ({ headings, header } = FI, { years = [HEATING, ELECTRICITY, WATER], between = [[]] } = {}) => (
  headings.flatMap((heading, i) => [...block(heading, header, years[i]), ...between]))
const run = (values, options) => testRun(adapter, {
  settings: { sheetId: 'invented/sheet' }, responses: [{ url: 'https://sheets.googleapis.com/', body: { values } }], ...options,
})
const valuesOf = ({ docs }) => Object.fromEntries(Object.entries(docs.household).map(([id, doc]) => [id, doc.household]))
const warnings = ({ log }) => log.filter((line) => line.startsWith('warn'))

const EXPECTED = {
  '2024-01-heating': { kwh: 1900 }, '2024-02-heating': { kwh: 1700 }, '2024-03-heating': { kwh: 1500 },
  '2025-01-heating': { kwh: 1800 }, '2025-02-heating': { kwh: 0 },
  '2025-01-electricity': { kwh: 410.5 }, '2025-03-electricity': { kwh: 380 }, '2025-04-electricity': { kwh: 350 },
  '2025-10-electricity': { kwh: 390 }, '2025-11-electricity': { kwh: 400 },
  '2025-01-water': { m3: 19.5 }, '2025-02-water': { m3: 13.3333 }, '2025-03-water': { m3: 13.3333 },
}

test('each filled month is a document: 0 is a value, an empty cell and the total are not', async () => {
  const result = await run(tab())
  assert.equal(result.status, 'ok')
  assert.deepEqual(valuesOf(result), EXPECTED)
  assert.deepEqual(warnings(result), [])

  const doc = result.docs.household['2025-02-water']
  assert.equal(doc.event.module, 'water')
  assert.equal(doc.event.dataset, 'household.household')
  assert.equal(doc.event.kind, 'metric')
  assert.equal('time_slice' in doc, false)
  assert.deepEqual(JSON.parse(doc.event.original), { kind: 'water', unit: 'm3', year: 2025, month: 2, value: 13.3333 })
  assert.equal(result.docs.household['2025-02-heating'].event.module, 'heating')

  assert.equal(result.requests.length, 1)
  assert.equal(result.requests[0].url.pathname, '/v4/spreadsheets/invented%2Fsheet/values/Energia')
  assert.equal(result.requests[0].query.valueRenderOption, 'UNFORMATTED_VALUE')
})

test('a month begins at local midnight, in winter and in summer time', async () => {
  const { docs } = await run(tab())
  const starts = ['03', '04', '10', '11'].map((month) => docs.household[`2025-${month}-electricity`]['@timestamp'])
  assert.deepEqual(starts, ['2025-03-01T00:00:00+02:00', '2025-04-01T00:00:00+03:00', '2025-10-01T00:00:00+03:00', '2025-11-01T00:00:00+02:00'])
  assert.equal(docs.household['2025-04-electricity'].date_details.month.number, 4)
})

test('English headings, any case, and m³ are fine', async () => {
  assert.deepEqual(valuesOf(await run(tab(EN))), EXPECTED)
  const headings = ['HEATING [KWH]', ' electricity  [kWh] ', 'Water [m³]']
  assert.deepEqual(valuesOf(await run(tab({ ...EN, headings }))), EXPECTED)
})

test('the blocks are found wherever they are, with rows and columns inserted', async () => {
  const values = tab()
  values.splice(3, 0, [], []) // between the years
  values.splice(1, 0, []) // under the heading
  values.unshift(['A title'], [], ['', 'Something else'], [])
  const moved = values.map((row) => ['', '', ...row.slice(0, 4), 'a note', ...row.slice(4)])
  const result = await run(moved)
  assert.deepEqual(valuesOf(result), EXPECTED)
  assert.deepEqual(warnings(result), [])
})

test('other cells on the tab are ignored', async () => {
  const values = tab(FI, {
    between: [[], ['', 'Average', 1, 2, 3], ['', 2025, 77, 77, 77], ['', 'Contract', 12345678]],
  })
  // beside the blocks: a tip, and a calculator with its own years
  for (const [i, row] of values.entries()) {
    while (row.length < 16) row.push('')
    row.push(...(i % 2 ? ['An invented tip', 4] : [2024, 99, 'l/day']))
  }
  // a summary that has the same texts as the headings
  values.unshift(['', ...FI.headings], ['', 111, 222, 333], [])
  const result = await run(values)
  assert.equal(result.status, 'ok')
  assert.deepEqual(valuesOf(result), EXPECTED)
})

test('numbers that were typed as text', async () => {
  for (const [cell, amount] of [
    [19.5, 19.5], [0, 0], ['0', 0], ['13,3333', 13.3333], ['13.5', 13.5], ['1 234,5', 1234.5], ['1\u00a0234,5', 1234.5],
    ['1\u202f234', 1234], ['350 kWh', 350], ['12,5 m3', 12.5], ['-3', -3],
    // number() would read something from these
    ['1.234,5', undefined], ['1,234.5', undefined], ['12-15', undefined], ['3 or 4', undefined], ['#N/A', undefined], ['?', undefined],
  ]) assert.equal(amountOf(cell), amount, String(cell))

  const result = await run(tab(FI, { years: [[[2025, '1 234,5', '#REF!', 'about 987']], [], []] }))
  assert.equal(result.status, 'ok')
  assert.deepEqual(valuesOf(result), { '2025-01-heating': { kwh: 1234.5 } })
  assert.deepEqual(warnings(result), [
    'warn Heating [kWh], row 3 of the range: month 2 is not a number, skipped',
    'warn Heating [kWh], row 3 of the range: month 3 is not a number, skipped',
  ])
  assert.doesNotMatch(result.log.join('\n'), /987/, 'the log has no values')
})

test('a correction changes the months before it, and an emptied cell deletes its document', async () => {
  const first = await run(tab())
  const second = await run(tab(FI, { years: [HEATING, ELECTRICITY, [[2025, 18.5, 14.25]]] }), { world: first.world })
  assert.equal(second.status, 'ok')
  const { '2025-03-water': gone, ...others } = EXPECTED
  assert.deepEqual(valuesOf(second), { ...others, '2025-01-water': { m3: 18.5 }, '2025-02-water': { m3: 14.25 } })
})

test('a block, a month or a year that can\'t be read fails, and deletes nothing', async () => {
  const first = await run(tab())
  const without = tab().filter((row) => row[1] !== 'Vesi [m3]')
  const misspelled = tab({ ...FI, header: FI.header.with(3, 'maalis') })
  const broken = tab(FI, { years: [HEATING, [['#REF!', 1, 2]], WATER] })
  for (const [values, message] of [[without, /no block "Water \[m3\]"/], [misspelled, /maaliskuu \/ march is missing/], [broken, /Electricity.*year is an error/], [[], /no block/]]) {
    const { status, errors, docs } = await run(values, { world: first.world })
    assert.equal(status, 'failed')
    assert.match(errors[0].error.message, message)
    assert.equal(Object.keys(docs.household).length, Object.keys(EXPECTED).length)
  }
})

test('a year that is there twice, or is missing, is skipped with a warning', async () => {
  const result = await run(tab(FI, { years: [[[2025, 1], [2025, 2], ['', 3], ['2026', 4]], [], []] }))
  assert.deepEqual(valuesOf(result), { '2025-01-heating': { kwh: 1 }, '2026-01-heating': { kwh: 4 } })
  assert.deepEqual(warnings(result), [
    'warn Heating [kWh], row 4 of the range: the year 2025 is there already, skipped',
    'warn Heating [kWh], row 5 of the range has no year, skipped',
  ])
})

test('the template has the three blocks, and is empty', async () => {
  const lines = fs.readFileSync(new URL('../template.csv', import.meta.url), 'utf8').trimEnd().split('\n')
  const values = lines.map((line) => line.split(','))
  const empty = await run(values)
  assert.equal(empty.status, 'ok')
  assert.deepEqual(empty.docs.household, {})
  for (const row of values) if (/^\d{4}$/.test(row[0])) row.fill('5', 1)
  const years = values.filter((row) => /^\d{4}$/.test(row[0])).length
  assert.equal(Object.keys((await run(values)).docs.household).length, years * 12)
})
