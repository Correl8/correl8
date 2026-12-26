import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { toEvent, toEvents } from '../index.js'

const PAGE = 'https://money.example/private/list?token=invented-token'
const DATA = 'https://money.example/data?day=1'
const settings = { url: PAGE }
const row = (date, t, more = {}) => ({ date, c: 2, category: 'Food', t, type: 'Groceries', cost: 12.5, desc: 'invented', ...more })
const run = (body, options = {}) => testRun(adapter, {
  settings, cursor: '2026-06-15T09:00:00+03:00', responses: [{ url: PAGE, body }], ...options,
})
const redirect = (location, ...cookies) => () => new Response(null, {
  status: 303, headers: [['location', location], ...cookies.map((cookie) => ['set-cookie', cookie])],
})

test('an expense keeps its id, and its date as it came', async () => {
  const { status, docs } = await run([[row('2026-06-14', 3)], [], [row('2026-06-15', 4.1)]])
  assert.equal(status, 'ok')
  assert.deepEqual(Object.keys(docs.expense), ['2026-06-14-3', '2026-06-15-4.1'])
  const doc = docs.expense['2026-06-14-3']
  assert.equal(doc['@timestamp'], '2026-06-14')
  assert.equal(doc.event.start, '2026-06-14')
  assert.equal(doc.date_details.day_of_month, 14)
  assert.equal('time_slice' in doc, false)
  assert.deepEqual(JSON.parse(doc.event.original), row('2026-06-14', 3))
  assert.deepEqual(doc.expense, { category: { id: 2, name: 'Food' }, type: { id: 3, name: 'Groceries' }, cost: 12.5, desc: 'invented' })
})

test('a date with a time stays as it is, also in the id', () => {
  const event = toEvent(row('2026-12-31T22:00:00.000Z', 3))
  assert.equal(event.id, '2026-12-31T22:00:00.000Z-3')
  assert.equal(event.data['@timestamp'], '2026-12-31T22:00:00.000Z')
})

test('further expenses of the same type on the same day are numbered', async () => {
  const rows = [row('2026-06-14', 3, { cost: 1 }), row('2026-06-14', 5), row('2026-06-14', 3, { cost: 2 }), row('2026-06-14', 3, { cost: 3 }), row('2026-06-15', 3)]
  assert.deepEqual(toEvents([rows]).map((event) => event.id), ['2026-06-14-3', '2026-06-14-5', '2026-06-14-3-2', '2026-06-14-3-3', '2026-06-15-3'])
  const first = await run([rows])
  const second = await run([rows], { world: first.world, cursor: undefined })
  assert.equal(Object.keys(second.docs.expense).length, 5)
  assert.equal(second.docs.expense['2026-06-14-3'].expense.cost, 1)
})

test('30 days are read again, without an end, and edits replace what was stored', async () => {
  const first = await run([[row('2026-05-20', 3)]])
  assert.deepEqual(first.requests[0].query, { token: 'invented-token', from: '16.5.2026' })
  const second = await run([[row('2026-05-20', 3, { cost: 99 })]], { world: first.world, cursor: undefined })
  assert.equal(second.docs.expense['2026-05-20-3'].expense.cost, 99)
  assert.equal(Object.keys(second.docs.expense).length, 1)
})

test('an expense that was deleted, or got another type, goes away; older ones stay', async () => {
  const first = await run([[row('2026-03-01', 3), row('2026-05-20', 3), row('2026-05-21', 4), row('2026-06-20', 5)]], { cursor: '2026-03-01T00:00:00+02:00' })
  assert.equal(Object.keys(first.docs.expense).length, 4)
  const second = await run([[row('2026-05-21', 6), row('2026-06-20', 5)]], { world: first.world, cursor: undefined })
  assert.equal(second.status, 'ok')
  assert.deepEqual(Object.keys(second.docs.expense).sort(), ['2026-03-01-3', '2026-05-21-6', '2026-06-20-5'])
  // a period given by hand touches nothing after it
  const third = await run([], { world: first.world, cursor: undefined, from: '2026-05-01T00:00:00+03:00', to: '2026-05-31T00:00:00+03:00' })
  assert.deepEqual(Object.keys(third.docs.expense).sort(), ['2026-03-01-3', '2026-06-20-5'])
})

test('a period in the past has an end', async () => {
  const { requests } = await run([], { from: '2025-01-05T00:00:00+02:00', to: '2025-02-09T00:00:00+02:00' })
  assert.deepEqual(requests.map(({ query }) => [query.from, query.to]), [['5.1.2025', '9.2.2025']])
})

test('the cookie of the page is taken along to where it redirects', async () => {
  const { status, docs, requests } = await run(undefined, { responses: [
    { url: PAGE, body: redirect(DATA, 'old=1; path=/', 'session=invented; path=/; HttpOnly') },
    { url: DATA, body: ({ headers }) => (headers.get('cookie') === 'session=invented' ? [[row('2026-06-15', 3)]] : 'Sign in') },
  ] })
  assert.equal(status, 'ok')
  assert.equal(requests.length, 2)
  assert.deepEqual(Object.keys(docs.expense), ['2026-06-15-3'])
})

test('the cookie never goes to another site', async () => {
  const elsewhere = 'https://other.example/data?day=1'
  const { status, requests } = await run(undefined, { responses: [
    { url: PAGE, body: redirect(elsewhere, 'session=invented; path=/') },
    { url: elsewhere, body: ({ headers }) => [[row('2026-06-15', headers.get('cookie') ? 0 : 3)]] },
  ] })
  assert.equal(status, 'ok')
  assert.equal(requests.length, 2)
  assert.equal(requests[1].headers.get('cookie'), null)
})

test('redirects may be relative and several, but not endless', async () => {
  const several = await run(undefined, { responses: [
    { url: PAGE, body: redirect('/step', 'session=invented') },
    { url: 'https://money.example/step', body: redirect('/data?day=1') },
    { url: DATA, body: ({ headers }) => [[row('2026-06-15', headers.get('cookie') === 'session=invented' ? 3 : 0)]] },
  ] })
  assert.deepEqual(Object.keys(several.docs.expense), ['2026-06-15-3'])
  const endless = await run(undefined, { responses: [{ url: PAGE, body: redirect(PAGE) }] })
  assert.match(endless.errors[0].error.message, /too many redirects/)
})

test('no expenses is fine', async () => {
  for (const empty of [[], [[]], null]) assert.equal((await run(empty)).status, 'ok')
})

test('errors stop the import, and tell nothing about the address or the answer', async () => {
  for (const response of [{ body: undefined }, { status: 403, body: 'secret text' }, { body: 'secret text' }, { body: { secret: 'secret text' } }]) {
    const { status, errors, log, world } = await run(undefined, { responses: [{ url: PAGE, ...response }] })
    assert.equal(status, 'failed')
    assert.equal(world.store.progress('expense', '').cursor.getTime(), Date.parse('2026-06-15T09:00:00+03:00'))
    const text = [errors[0].error.message, errors[0].error.cause?.message, ...log].join('\n')
    assert.match(text, /Expenses: /)
    assert.doesNotMatch(text, /money\.example|invented-token|private|secret/)
  }
})
