import assert from 'node:assert/strict'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { after, beforeEach, test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { parseCsv, toEvents } from '../index.js'

const HEADER = '"Kirjauspäivä";"Arvopäivä";"Määrä EUROA";"Laji";"Selitys";"Saaja/Maksaja";"Saajan tilinumero";"Saajan pankin BIC";"Viite";"Viesti";"Arkistointitunnus"'
const row = ({ booked = '2026-01-07', date = '2026-01-05', amount = '-12,50', party = 'Keksitty Kauppa Oy', account = 'FI00 0000 0000 0000 01', reference = 'ref=00123', message = 'Kahvia', archive = '20260107/593619/000001' } = {}) =>
  `"${booked}";"${date}";${amount};"162";"PKORTTIMAKSU";"${party}";"${account}";"KEKSFIHH";"${reference}";"${message}";"${archive}"`
const file = (...rows) => `\uFEFF${[HEADER, ...rows].join('\r\n')}\r\n`

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'correl8-op-'))
after(() => fs.rmSync(root, { recursive: true }))
let settings
beforeEach(() => {
  const folder = fs.mkdtempSync(path.join(root, 'test-'))
  settings = { inputDir: path.join(folder, 'in'), outputDir: path.join(folder, 'out') }
  for (const name of Object.values(settings)) fs.mkdirSync(name)
})
const put = (name, content) => fs.writeFileSync(path.join(settings.inputDir, name), content)
const waiting = () => fs.readdirSync(settings.inputDir)
const moved = () => fs.readdirSync(settings.outputDir)
const run = (options) => testRun(adapter, { settings, ...options })
const stored = (result) => Object.values(result.docs['op-transaction'])

test('a row becomes a transaction on its value date, and the file is moved', async () => {
  put('a.csv', file(row({ amount: '-1 234,50', message: 'Kahvia; ""tummaa""' })))
  const result = await run()
  assert.equal(result.status, 'ok')
  const [[id, doc]] = Object.entries(result.docs['op-transaction'])
  assert.equal(id, 'FI0000000000000001_2026-01-07_2026-01-05_-1234.50_20260107/593619/000001_1')
  assert.equal(doc['@timestamp'], '2026-01-05T00:00:00+02:00')
  assert.equal(Date.parse(doc.event.created), Date.parse('2026-01-07T00:00:00Z'))
  assert.equal(doc.event.provider, 'OP')
  assert.equal(doc.event.module, 'CSV')
  assert.equal(doc.event.dataset, 'op-transaction')
  assert.equal(doc.date_details.day_of_year, 5)
  assert.equal(doc.date_details.week_number, 2)
  assert.equal('time_slice' in doc, false)
  assert.deepEqual(doc.transaction, {
    value_date: '2026-01-04T22:00:00.000Z', amount: -1234.5, category: '162', description: 'PKORTTIMAKSU',
    payer_or_payee: 'Keksitty Kauppa Oy', account: 'FI00 0000 0000 0000 01', bic: 'KEKSFIHH',
    reference: '00123', message: 'Kahvia; "tummaa"',
  })
  assert.deepEqual(waiting(), [])
  assert.deepEqual(moved(), ['a.csv'])
})

test('CSV: quotes, spaces, empty lines, and a last line without a line break', () => {
  assert.deepEqual(parseCsv('a;"b;\r\n""c""" ; d \r\n\r\n;;\n"";2;\n3;4;5'), [['a', 'b;\r\n"c"', 'd'], ['', '2', ''], ['3', '4', '5']])
  assert.deepEqual(parseCsv('5" putki;x'), [['5" putki', 'x']])
  assert.deepEqual(parseCsv(''), [])
  assert.throws(() => parseCsv('a;b\nc;"d\n'), /line 2: a quotation mark/)
  assert.throws(() => parseCsv('a;"b"c;d'), /line 1: a quotation mark/)
})

test('CSV: quotes that the bank didn\'t double are part of the text', () => {
  for (const [cell, text] of [
    ['"TOM"S CAFE"', 'TOM"S CAFE'],
    ['"Kauppa "Sininen" Oy"', 'Kauppa "Sininen" Oy'],
    ['"Kauppa "Sininen""', 'Kauppa "Sininen"'],
    ['""Sininen" Oy"', '"Sininen" Oy'],
    ['"Putki 5""', 'Putki 5"'],
    ['"Putki ""5"""', 'Putki "5"'], // doubled, as they should be
  ]) {
    assert.deepEqual(parseCsv(`"a";"b";"c"\r\n"1";${cell};""\r\n"2";"";${cell}`), [['a', 'b', 'c'], ['1', text, ''], ['2', '', text]], cell)
  }
})

test('CSV: a missing quote doesn\'t join cells or rows unnoticed', () => {
  assert.throws(() => parseCsv('"a";"b";"c"\n"1";"2;"3"\n'), /line 2: 2 columns, but the first row has 3/)
  assert.throws(() => parseCsv('"a";"b";"c"\n"1";"2";"3\n"4";"5";"6"\n'), /line 2: a quotation mark/)
  assert.throws(() => parseCsv('"a";"b";"c"\n"1";"2";"3"\n"4";"x";y";"6"\n'), /line 3: 4 columns/)
})

test('a transaction with a quote in the name of the shop is stored', async () => {
  put('a.csv', file(row({ party: 'TOM"S CAFE' }), row({ archive: 'x' })))
  const result = await run()
  assert.equal(result.status, 'ok')
  assert.deepEqual(stored(result).map((doc) => doc.transaction.payer_or_payee).sort(), ['Keksitty Kauppa Oy', 'TOM"S CAFE'])
  assert.deepEqual(moved(), ['a.csv'])
})

test('exports that overlap store each transaction once, whatever the files are called', async () => {
  const [a, b, c] = [1, 2, 3].map((day) => row({ booked: `2026-01-0${day}`, date: `2026-01-0${day}`, archive: `archive-${day}` }))
  put('tammikuu.csv', file(a, b))
  const first = await run()
  put('vuosi.csv', file(c, b, a))
  const second = await run({ world: first.world })
  assert.equal(stored(first).length, 2)
  assert.equal(stored(second).length, 3)
})

test('rows that look the same are all stored, and only once', async () => {
  put('a.csv', file(row(), row(), row({ message: 'Teetä' })))
  const first = await run()
  put('b.csv', file(row({ message: 'Teetä' }), row(), row()))
  const second = await run({ world: first.world })
  for (const result of [first, second]) {
    assert.deepEqual(stored(result).map((doc) => doc.transaction.message).sort(), ['Kahvia', 'Kahvia', 'Teetä'])
  }
})

test('transactions without an archive id don\'t replace each other in different files', async () => {
  put('a.csv', file(row({ archive: '' })))
  put('b.csv', file(row({ archive: '', message: 'Teetä' })))
  assert.equal(stored(await run()).length, 2)
})

test('a file that can\'t be read stays and is reported, after the others are stored', async () => {
  put('a-date.csv', file(row(), row({ date: '5.1.2026' })))
  put('b-amount.csv', file(row({ amount: '1.234,50' })))
  put('c-short.csv', file('"2026-01-07";"2026-01-05";-1,00'))
  put('d-latin1.csv', Buffer.from(file(row({ party: 'Pöytä Oy' })).slice(1), 'latin1'))
  put('e-empty.csv', '')
  put('f-good.csv', file(row()))
  put('notes.txt', 'not a transaction')
  const result = await run()
  assert.equal(result.status, 'failed')
  const { message } = result.errors[0].error
  assert.match(message, /5 of 6 files failed/)
  assert.match(message, /a-date\.csv: transaction 2: a date must look like/)
  assert.match(message, /b-amount\.csv: transaction 1: the amount is not a number/)
  assert.match(message, /c-short\.csv: line 2: 3 columns, but the first row has 11/)
  assert.equal(stored(result).length, 1)
  assert.deepEqual(moved(), ['f-good.csv'])
  assert.equal(waiting().length, 6)
})

test('a file stays if Elasticsearch refuses one of its rows, and is imported on the next run', async () => {
  const first = await run() // makes the world
  const { elastic } = first.world
  elastic.failures.push((action, doc) => (doc.transaction.message === 'Huono' ? { status: 400, reason: 'refused' } : undefined))
  put('a.csv', file(row(), row({ message: 'Huono', archive: 'x' })))
  put('b.csv', file(row({ archive: 'y' })))
  const second = await run({ world: first.world })
  assert.equal(second.status, 'failed')
  assert.match(second.errors[0].error.message, /a\.csv: .*refused/)
  assert.deepEqual(waiting(), ['a.csv'])
  assert.deepEqual(moved(), ['b.csv'])
  elastic.failures.length = 0
  const third = await run({ world: first.world })
  assert.equal(third.status, 'ok')
  assert.equal(stored(third).length, 3)
  assert.deepEqual(waiting(), [])
})

test('a file in the output folder is never replaced', async () => {
  fs.writeFileSync(path.join(settings.outputDir, 'a.csv'), 'old')
  put('a.csv', file(row()))
  await run()
  assert.deepEqual(moved(), ['a-2.csv', 'a.csv'])
  assert.equal(fs.readFileSync(path.join(settings.outputDir, 'a.csv'), 'utf8'), 'old')
  assert.equal(fs.readFileSync(path.join(settings.outputDir, 'a-2.csv'), 'utf8'), file(row()))
})

test('a file without column names loses no row, and one with nothing else is moved', async () => {
  put('a.csv', row())
  put('b.csv', HEADER)
  const result = await run()
  assert.equal(result.status, 'ok')
  assert.equal(stored(result).length, 1)
  assert.deepEqual(waiting(), [])
})

test('an empty folder is fine, a missing one and the same one twice are not', async () => {
  assert.equal((await run()).status, 'ok')
  assert.match((await run({ settings: { ...settings, outputDir: `${settings.inputDir}/` } })).errors[0].error.message, /must be different/)
  assert.match((await run({ settings: { ...settings, inputDir: '/nonexistent/in' } })).errors[0].error.message, /ENOENT/)
})

test('ids don\'t depend on how the account is spaced', () => {
  const [first, second] = ['FI00 0000 01', 'FI00000001'].map((account) => toEvents(parseCsv(row({ account })))[0].id)
  assert.equal(first, second)
})
