import assert from 'node:assert/strict'
import { test } from 'node:test'
import { testRun } from 'correl8/testkit'
import adapter, { toEvent } from '../index.js'

const API = 'https://ws.audioscrobbler.com/2.0/'
const settings = { clientId: 'invented-api-key', username: 'somebody' }
const at = (time) => Date.parse(time) / 1000
const track = (time, name = 'Song') => ({
  artist: { mbid: '', '#text': 'The Invented' }, album: { mbid: '', '#text': 'First' }, name, streamable: '0', mbid: '',
  image: [{ size: 'small', '#text': 'https://images.example/1.png' }], url: 'https://www.last.fm/music/x',
  date: { uts: String(at(time)), '#text': 'invented' },
})
const answer = (tracks, page = 1, totalPages = 1) => ({
  recenttracks: { track: tracks, '@attr': { user: 'somebody', page: String(page), perPage: '200', totalPages: String(totalPages), total: '1' } },
})
const run = (body, options = {}) => testRun(adapter, {
  settings, cursor: '2026-06-15T09:00:00+03:00', responses: [{ url: API, body }], ...options,
})

test('a track is stored as it came, with a timestamp in ms and the id it has always had', async () => {
  const { status, docs, requests } = await run(answer([track('2026-06-15T10:07:31+03:00')]))
  assert.equal(status, 'ok')
  const uts = at('2026-06-15T10:07:31+03:00')
  const doc = docs['lastfm-recent'][`${uts}The InventedSong`]
  assert.equal(doc.timestamp, uts * 1000)
  assert.equal(doc['@timestamp'], '2026-06-15T10:07:31+03:00')
  assert.equal(doc.time_slice.name, '10:05')
  const { timestamp, '@timestamp': _, ecs, event, date_details, time_slice, ...rest } = doc
  assert.deepEqual(rest, track('2026-06-15T10:07:31+03:00'))
  assert.deepEqual(JSON.parse(event.original), rest)
  assert.deepEqual(requests[0].query, {
    method: 'user.getrecenttracks', user: 'somebody', api_key: 'invented-api-key', format: 'json', limit: '200', extended: 'true', page: '1',
    from: String(at('2026-06-01T09:00:00+03:00') - 1), to: String(at('2026-06-15T12:00:00+03:00')),
  })
})

test('all pages are read', async () => {
  const { docs, requests } = await run(({ query }) => answer([track(`2026-06-15T10:0${query.page}:00+03:00`)], query.page, 3))
  assert.deepEqual(requests.map(({ query }) => query.page), ['1', '2', '3'])
  assert.equal(Object.keys(docs['lastfm-recent']).length, 3)
})

test('if a page fails, the period is asked again', async () => {
  const { status, world } = await run(({ query }) => (query.page === '2' ? { error: 8, message: 'Operation failed' } : answer([track('2026-06-15T10:00:00+03:00')], 1, 2)))
  assert.equal(status, 'failed')
  assert.equal(world.store.progress('lastfm', '').cursor.getTime(), Date.parse('2026-06-15T09:00:00+03:00'))
})

test('the track that is playing now is left for later', async () => {
  const { date, ...playing } = { ...track('2026-06-15T11:58:00+03:00', 'Now'), '@attr': { nowplaying: 'true' } }
  const both = await run(answer([playing, track('2026-06-15T10:00:00+03:00')]))
  assert.deepEqual(Object.values(both.docs['lastfm-recent']).map((doc) => doc.name), ['Song'])
  const alone = await run(answer(playing))
  assert.deepEqual([alone.status, alone.indexed], ['ok', 0])
})

test('a single track comes without a list', async () => {
  const { docs } = await run(answer(track('2026-06-15T10:00:00+03:00')))
  assert.equal(Object.keys(docs['lastfm-recent']).length, 1)
})

test('no tracks is fine', async () => {
  for (const recenttracks of [answer([], 1, 0).recenttracks, { '#text': ' ' }]) {
    const { status, caughtUp, requests } = await run({ recenttracks })
    assert.deepEqual([status, caughtUp, requests.length], ['ok', true, 1])
  }
})

test('errors are explained, whatever the status, without showing the key', async () => {
  for (const [status, error, message, expected] of [
    [200, 10, 'Invalid API key', /^Last\.fm: Invalid API key \(error 10\)$/],
    [404, 6, 'User not found', /^Last\.fm: User not found \(error 6\)$/],
    [429, 29, 'Rate limit exceeded', /^429 from .*: Rate limit exceeded$/],
    [200, 29, 'Rate limit exceeded', /^Last\.fm: Rate limit exceeded \(error 29\)$/],
    [200, 11, 'Service Offline', /will go on next time$/],
    [400, 16, 'Temporary error', /will go on next time$/],
  ]) {
    const result = await run(undefined, { responses: [{ url: API, status, body: { error, message } }] })
    assert.equal(result.status, 'failed')
    assert.equal(result.busy, error === 29)
    assert.match(result.errors[0].error.message, expected)
    assert.equal(result.log.join('\n').includes('invented-api-key'), false)
  }
  const html = await run(undefined, { responses: [{ url: API, status: 404, body: '<html>' }] })
  assert.match(html.errors[0].error.message, /^404 from/)
})

test('the first import goes on after the newest document, although old ones have no @timestamp', async () => {
  // a period given by hand creates the index, but leaves no cursor
  const { world } = await run(answer([]), { cursor: undefined, from: '2026-06-01', to: '2026-06-02' })
  world.elastic.get('test-lastfm-recent').docs.set('old', { timestamp: '2026-06-10T12:00:00+03:00', name: 'Old' })
  const { requests } = await run(answer([]), { cursor: undefined, world })
  assert.equal(Number(requests[0].query.from), at('2026-05-27T12:00:00+03:00') - 1)
})

test('ids: the extended form, and one that is too long for Elasticsearch', () => {
  const extended = { ...track('2026-06-15T10:00:00+03:00'), artist: { name: 'The Invented' } }
  assert.equal(toEvent(extended).id, `${extended.date.uts}undefinedSong`)
  const long = track('2026-06-15T10:00:00+03:00', 'Ж'.repeat(255))
  assert.match(toEvent(long).id, /^\d+-[0-9a-f]{64}$/)
  assert.notEqual(toEvent(long).id, toEvent({ ...long, name: `${long.name}!` }).id)
})
