import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter from '../index.js'

const API = 'https://www.googleapis.com/calendar/v3'
const LIST = `${API}/users/me/calendarList`
const NOW = '2026-06-15T12:00:00+03:00'
const home = { id: 'home@example.com', summary: 'Home' }
const work = { id: 'work#1@group.calendar.google.com', summary: 'Work' }
const eventsOf = (calendar) => `${API}/calendars/${encodeURIComponent(calendar.id)}/events`
const event = (id, start, end, more = {}) => ({
  id, status: 'confirmed', htmlLink: `https://calendar.example/${id}`, summary: `Event ${id}`, created: '2026-01-02T10:00:00Z',
  start: start.length > 10 ? { dateTime: start } : { date: start }, end: end.length > 10 ? { dateTime: end } : { date: end }, ...more,
})
const link = (id) => `https://calendar.example/${id}`
const docsOf = (run) => run.docs['googlecalendar-event']
const run = (responses, options) => testRun(adapter, { now: NOW, responses: [{ url: LIST, body: { items: [home] } }, ...responses], ...options })

test('an hour lasts 3.6e12 ns, and an all-day event a day', async () => {
  const result = await run([{ url: eventsOf(home), body: {
    nextSyncToken: 's1', items: [event('a', '2026-06-01T10:00:00+03:00', '2026-06-01T11:00:00+03:00'), event('b', '2026-06-02', '2026-06-03')],
  } }])
  assert.equal(result.status, 'ok')
  const a = docsOf(result)[link('a')]
  assert.equal(a.event.duration, 3.6e12)
  assert.equal(a.event.module, 'Home')
  assert.equal(a.calendarevent.durationSeconds, 3600)
  assert.equal(a.calendarevent.calendarId, 'home@example.com')
  assert.equal(a.calendarevent.analyzedSummary, 'Event a')
  assert.equal(docsOf(result)[link('b')].event.duration, 86400e9)
  assert.equal(docsOf(result)[link('b')]['@timestamp'], '2026-06-02T00:00:00+03:00')
})

test('all pages of calendars and events are read', async () => {
  const pages = (url, a, b) => [
    { url: (u) => u.href.startsWith(url) && !u.searchParams.has('pageToken'), body: { ...a, nextPageToken: 'p2' } },
    { url: (u) => u.href.startsWith(url) && u.searchParams.get('pageToken') === 'p2', body: b },
  ]
  const result = await testRun(adapter, { now: NOW, responses: [
    ...pages(LIST, { items: [home] }, { items: [work] }),
    ...pages(eventsOf(home), { items: [event('a', '2026-06-01', '2026-06-02')] }, { items: [event('b', '2026-06-01', '2026-06-02')], nextSyncToken: 's' }),
    { url: eventsOf(work), body: { items: [event('c', '2026-06-01', '2026-06-02')], nextSyncToken: 's' } },
  ] })
  assert.deepEqual(Object.keys(docsOf(result)).sort(), [link('a'), link('b'), link('c')])
  assert.equal(docsOf(result)[link('c')].event.module, 'Work')
})

test('later runs get only changes: moved, added to the past, deleted', async () => {
  const first = await run([{ url: eventsOf(home), body: {
    items: [event('moved', '2026-06-01', '2026-06-02'), event('gone', '2026-06-03', '2026-06-04')], nextSyncToken: 's1',
  } }])
  const second = await run([{ url: eventsOf(home), body: {
    items: [event('moved', '2026-06-08', '2026-06-09'), event('late', '2020-01-01', '2020-01-02'), { id: 'gone', status: 'cancelled' }], nextSyncToken: 's2',
  } }], { world: first.world })
  assert.equal(second.requests[1].query.syncToken, 's1')
  assert.equal('timeMin' in second.requests[1].query, false)
  assert.deepEqual(Object.keys(docsOf(second)).sort(), [link('late'), link('moved')])
  assert.equal(docsOf(second)[link('moved')].event.start, '2026-06-08T00:00:00+03:00')
  assert.equal(second.world.store.progress('googlecalendar', home.id).state.syncToken, 's2')
})

test('a deletion in one calendar leaves the same event in another', async () => {
  const same = event('same', '2026-06-01', '2026-06-02')
  const both = [{ url: LIST, body: { items: [home, work] } }]
  const first = await testRun(adapter, { now: NOW, responses: [...both,
    { url: eventsOf(home), body: { items: [same], nextSyncToken: 's1' } },
    { url: eventsOf(work), body: { items: [{ ...same, htmlLink: link('same-at-work') }], nextSyncToken: 's1' } }] })
  const second = await testRun(adapter, { now: NOW, world: first.world, responses: [...both,
    { url: eventsOf(home), body: { items: [{ id: 'same', status: 'cancelled' }], nextSyncToken: 's2' } },
    { url: eventsOf(work), body: { items: [], nextSyncToken: 's2' } }] })
  assert.deepEqual(Object.keys(docsOf(second)), [link('same-at-work')])
})

test('a forgotten sync token leads to reading everything', async () => {
  const first = await run([{ url: eventsOf(home), body: { items: [], nextSyncToken: 'old' } }])
  const second = await run([
    { url: (u) => u.searchParams.get('syncToken') === 'old', status: 410, body: { error: { code: 410 } } },
    { url: eventsOf(home), body: { items: [event('a', '2026-06-01', '2026-06-02')], nextSyncToken: 'new' } },
  ], { world: first.world })
  assert.equal(second.status, 'ok')
  assert.deepEqual(Object.keys(docsOf(second)), [link('a')])
  assert.equal(second.world.store.progress('googlecalendar', home.id).state.syncToken, 'new')
})

test('what was deleted while the token was forgotten goes, but not what Google has dropped of the past', async () => {
  const before = [event('old', '2020-01-01', '2020-01-02'), event('kept', '2026-07-01', '2026-07-02'), event('cancelled', '2026-07-03', '2026-07-04'), event('yesterday', '2026-06-20', '2026-06-21')]
  const first = await run([{ url: eventsOf(home), body: { items: before, nextSyncToken: 'old' } }])
  const second = await run([
    { url: (u) => u.searchParams.get('syncToken') === 'old', status: 410, body: '' },
    { url: eventsOf(home), body: { items: [before[1]], nextSyncToken: 'new' } },
  ], { world: first.world, now: '2026-06-25T12:00:00+03:00' })
  assert.deepEqual(Object.keys(docsOf(second)).sort(), [link('kept'), link('old')])
})

test('an event that is moved more than a year ahead leaves its old day', async () => {
  const first = await run([{ url: eventsOf(home), body: { items: [event('a', '2026-07-01', '2026-07-02')], nextSyncToken: 's1' } }])
  const second = await run([{ url: eventsOf(home), body: { items: [event('a', '2028-07-01', '2028-07-02')], nextSyncToken: 's2' } }], { world: first.world })
  assert.deepEqual(docsOf(second), {})
})

test('events over a year ahead are left out until their time comes', async () => {
  const yearly = [event('soon', '2027-06-10', '2027-06-11'), event('far', '2027-06-20', '2027-06-21')]
  const first = await run([{ url: eventsOf(home), body: { items: yearly, nextSyncToken: 's1' } }])
  assert.deepEqual(Object.keys(docsOf(first)), [link('soon')])
  const second = await run([
    { url: (u) => u.searchParams.has('timeMin'), body: { items: [yearly[1]] } },
    { url: eventsOf(home), body: { items: [], nextSyncToken: 's2' } },
  ], { now: '2026-06-25T12:00:00+03:00', world: first.world })
  assert.equal(second.requests.at(-1).query.timeMin, '2027-06-16T09:00:00.000Z')
  assert.deepEqual(Object.keys(docsOf(second)).sort(), [link('far'), link('soon')])
  assert.equal(second.world.store.progress('googlecalendar', home.id).state.syncToken, 's2')
})

test('one broken calendar doesn\'t stop the others, an unreadable one isn\'t an error', async () => {
  const other = { id: 'holidays', summary: 'Holidays' }
  const result = await testRun(adapter, { now: NOW, responses: [
    { url: LIST, body: { items: [home, other, work] } },
    { url: eventsOf(home), status: 403, body: {} },
    { url: eventsOf(other), status: 404, body: {} },
    { url: eventsOf(work), body: { items: [event('c', '2026-06-01', '2026-06-02')], nextSyncToken: 's' } },
  ] })
  assert.equal(result.status, 'partial')
  assert.deepEqual(result.errors.map((e) => e.stream), [home.id])
  assert.deepEqual(Object.keys(docsOf(result)), [link('c')])
})

test('birthdays are left out, and a creation time in the year 0 is ignored', async () => {
  const result = await run([{ url: eventsOf(home), body: { nextSyncToken: 's', items: [
    event('birthday', '2026-06-01', '2026-06-02', { eventType: 'birthday' }),
    event('odd', '2026-06-01', '2026-06-02', { created: '0000-12-31T00:00:00.000Z' }),
  ] } }])
  assert.deepEqual(Object.keys(docsOf(result)), [link('odd')])
  assert.equal(docsOf(result)[link('odd')].event.created, '2026-06-01T00:00:00+03:00')
})
