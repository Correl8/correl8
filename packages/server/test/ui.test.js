// The parts of the web interface that work without a browser.
import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { checkChoice, describeCron, parseCron, sameCron, toCron } from '../public/js/cron.js'
import { count, duration, exactTime, foreignZone, linkParts, list, relativeTime } from '../public/js/format.js'
import { groupAdapters, healthOf, isRefused, markRepeats, needsAttention, reasonOf, runState, summarize } from '../public/js/health.js'
import { checkPeriod, defaultText, isChanged, isoDay, optionsOf, readChanges, shownValue } from '../public/js/values.js'

const PUBLIC = fileURLToPath(new URL('../public/', import.meta.url))
const NOW = Date.parse('2026-06-15T12:00:00Z')
const SECOND = 1000
const MINUTE = 60 * SECOND
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR

test('common cron lines become choices, and back the same line', () => {
  const lines = {
    '*/10 * * * *': { every: 'minutes-10' },
    '*/15 * * * *': { every: 'minutes-15' },
    '*/30 * * * *': { every: 'minutes-30' },
    '40 * * * *': { every: 'hour', minute: '40' },
    '5 6 * * *': { every: 'day', time: '06:05' },
    '0 23 * * 0': { every: 'week', time: '23:00', day: '0' },
  }
  for (const [line, expected] of Object.entries(lines)) {
    const choice = parseCron(line)
    assert.deepEqual({ ...choice, ...expected }, choice, line)
    assert.equal(toCron(choice), line)
  }
})

test('any other cron line is kept word for word', () => {
  for (const line of ['*/5 * * * *', '7,37 * * * *', '0 7 1 1 *', '5 6 * * 1-5', '0 0 6 * * *', '75 * * * *', '0 24 * * *', '0 6 * * MON', '0 */2 * * *', '@daily']) {
    assert.equal(parseCron(line).every, 'cron', line)
    assert.equal(toCron(parseCron(line)), line)
  }
})

test('a missing schedule has something to start from', () => {
  for (const line of [null, undefined, '']) assert.equal(toCron(parseCron(line)), '0 * * * *')
})

test('different ways to write the same schedule are not a change', () => {
  assert.ok(sameCron('0 6 * * 7', '0 6 * * 0'))
  assert.ok(sameCron('05 06 * * *', '5 6 * * *'))
  assert.ok(sameCron(null, undefined))
  assert.ok(!sameCron('0 6 * * *', null))
  assert.ok(!sameCron('0 6 * * *', '0 7 * * *'))
})

test('an incomplete choice says what is missing', () => {
  const choice = parseCron('40 * * * *')
  assert.deepEqual(checkChoice(choice), {})
  for (const minute of ['', '60', '-1', '1.5', 'x']) assert.deepEqual(Object.keys(checkChoice({ ...choice, minute })), ['minute'], minute)
  assert.deepEqual(Object.keys(checkChoice({ ...choice, every: 'day', time: '' })), ['time'])
  assert.deepEqual(Object.keys(checkChoice({ ...choice, every: 'cron', cron: ' ' })), ['cron'])
})

test('schedules in words', () => {
  assert.equal(describeCron('*/15 * * * *'), 'every 15 minutes')
  assert.equal(describeCron('40 * * * *'), 'every hour, 40 min past')
  assert.equal(describeCron('0 6 * * 7'), 'every Sunday at 06:00')
  assert.equal(describeCron('0 7 1 1 *'), 'cron line 0 7 1 1 *')
  assert.equal(describeCron(null), 'no schedule')
})

test('relative times round down', () => {
  const past = [
    [10 * SECOND, 'just now'], [50 * SECOND, '1 min ago'], [119 * MINUTE, '1 hour ago'], [3 * HOUR, '3 hours ago'],
    [47 * HOUR, '1 day ago'], [59 * DAY, '59 days ago'], [61 * DAY, '2 months ago'], [700 * DAY, '22 months ago'], [1200 * DAY, '3 years ago'],
  ]
  for (const [size, text] of past) assert.equal(relativeTime(NOW - size, NOW), text)
  assert.equal(relativeTime(new Date(NOW + 25 * MINUTE).toISOString(), NOW), 'in 25 min')
  assert.equal(relativeTime(NOW + 5 * SECOND, NOW), 'in a moment')
  assert.equal(relativeTime('nonsense', NOW), '')
})

test('durations, counts and dates', () => {
  assert.deepEqual([400, 9949, 9960, 42 * SECOND, 192 * SECOND, 2 * MINUTE, 64 * MINUTE, 2 * HOUR, NaN].map(duration),
    ['0.4 s', '9.9 s', '10 s', '42 s', '3 min 12 s', '2 min', '1 h 4 min', '2 h', ''])
  assert.equal(count(1, 'document', undefined, 'en'), '1 document')
  assert.equal(count(1204, 'document', undefined, 'en'), '1,204 documents')
  assert.equal(list(['A', 'B', 'C']), 'A, B and C')
  assert.match(exactTime('2026-06-15T12:00:00Z', 'fi'), /15\.6\.2026/)
})

test('web addresses in a help text become links, without the full stop', () => {
  assert.deepEqual(linkParts('See https://example.com/a?b=1.'), [
    { text: 'See ' }, { text: 'https://example.com/a?b=1', url: 'https://example.com/a?b=1' }, { text: '.' }])
  assert.deepEqual(linkParts('(https://example.com/x)').map((part) => part.url), [undefined, 'https://example.com/x', undefined])
  assert.deepEqual(linkParts('javascript:alert(1)'), [{ text: 'javascript:alert(1)' }])
})

const SETTINGS = [
  { name: 'user', type: 'string', label: 'User', required: true, value: 'a' },
  { name: 'key', type: 'string', label: 'Key', required: true, secret: true, set: true },
  { name: 'limit', type: 'number', label: 'Limit', value: 45, default: 60 },
  { name: 'site', type: 'url', label: 'Site' },
  { name: 'notes', type: 'text', label: 'Notes', value: 'one\ntwo' },
  { name: 'raw', type: 'boolean', label: 'Raw', default: true },
  { name: 'unit', type: 'select', label: 'Unit', options: [{ value: 1, label: 'One' }, { value: 2, label: 'Two' }], default: 1 },
]
const untouched = Object.fromEntries(SETTINGS.map((setting) => [setting.name, shownValue(setting)]))

test('an untouched form sends nothing', () => {
  assert.deepEqual(readChanges(SETTINGS, untouched), { values: {}, errors: {} })
  assert.ok(!SETTINGS.some((setting) => isChanged(setting, untouched[setting.name])))
})

test('only what changed is sent, in its own type', () => {
  const entered = { ...untouched, user: ' b ', key: ' new ', limit: '1.5', site: 'https://example.com', raw: false, unit: 2 }
  assert.deepEqual(readChanges(SETTINGS, entered), {
    values: { user: 'b', key: 'new', limit: 1.5, site: 'https://example.com', raw: false, unit: 2 }, errors: {},
  })
})

test('an emptied field removes the setting, but a needed one has to stay', () => {
  assert.deepEqual(readChanges(SETTINGS, { ...untouched, limit: '', notes: '', key: null }), { values: { limit: null, notes: null, key: null }, errors: {} })
  assert.deepEqual(Object.keys(readChanges(SETTINGS, { ...untouched, user: ' ' }).errors), ['user'])
  // "Replace" and then nothing keeps the old secret
  assert.deepEqual(readChanges(SETTINGS, { ...untouched, key: '' }), { values: {}, errors: {} })
  const unset = SETTINGS.map((setting) => (setting.secret ? { ...setting, set: false } : setting))
  assert.deepEqual(Object.keys(readChanges(unset, { ...untouched, key: '' }).errors), ['key'])
})

test('wrong numbers and addresses are found before anything is sent', () => {
  const { values, errors } = readChanges(SETTINGS, { ...untouched, limit: '1,5', site: 'javascript:alert(1)' })
  assert.deepEqual(values, {})
  assert.deepEqual(Object.keys(errors), ['limit', 'site'])
})

test('options may be plain values, and a default has words', () => {
  assert.deepEqual(optionsOf({ options: ['kg', { value: 'lb', label: 'Pounds' }] }), [{ value: 'kg', label: 'kg' }, { value: 'lb', label: 'Pounds' }])
  assert.equal(defaultText(SETTINGS[6]), 'One')
  assert.equal(defaultText(SETTINGS[5]), '')
  assert.equal(defaultText({ type: 'number', default: 0 }), '0')
})

test('a period to import', () => {
  assert.deepEqual(checkPeriod({ from: '2026-06-01', to: '' }, '2026-06-15'), {})
  assert.deepEqual(checkPeriod({ from: '2026-06-01', to: '2026-06-01' }, '2026-06-15'), {})
  assert.deepEqual(Object.keys(checkPeriod({ from: '', to: '2026-06-01' }, '2026-06-15')), ['from'])
  assert.deepEqual(Object.keys(checkPeriod({ from: '2026-06-16', to: '' }, '2026-06-15')), ['from'])
  assert.deepEqual(Object.keys(checkPeriod({ from: '2026-06-02', to: '2026-06-01' }, '2026-06-15')), ['to'])
})

test('days and times of a server in another time zone', () => {
  assert.equal(isoDay(new Date(2026, 0, 5, 0, 30)), '2026-01-05')
  const evening = new Date('2026-06-15T21:30:00Z')
  assert.equal(isoDay(evening, 'Europe/Helsinki'), '2026-06-16')
  assert.equal(isoDay(evening, 'America/New_York'), '2026-06-15')
  assert.equal(foreignZone('Europe/Helsinki', 'Europe/Helsinki'), '')
  assert.equal(foreignZone('Etc/UTC', 'UTC'), '')
  assert.equal(foreignZone('Europe/Helsinki', 'Europe/London'), 'Europe/Helsinki')
  assert.equal(foreignZone('Mars/Olympus', 'Europe/London'), 'Mars/Olympus')
  assert.equal(foreignZone(undefined, 'Europe/London'), '')
})

const adapter = (health, more = {}) => ({ id: health, title: health, kind: 'import', health, message: '', enabled: true, ...more })

test('what needs attention comes first, and what is off comes last', () => {
  const groups = groupAdapters([
    adapter('ok'), adapter('paused', { enabled: false }), adapter('stale'), adapter('unconfigured', { enabled: false }), adapter('failing', { title: 'b' }), adapter('failing', { title: 'a' }),
  ])
  assert.deepEqual(groups.attention.map(({ title }) => title), ['a', 'b', 'stale'])
  assert.deepEqual(groups.off.map(({ health }) => health), ['paused', 'unconfigured'])
  assert.deepEqual(summarize(groups), { headline: '3 need attention', details: '1 working, 1 paused, 1 not set up' })
  assert.deepEqual(summarize(groupAdapters([adapter('ok')])), { headline: 'Everything is working', details: '1 source up to date' })
  assert.equal(summarize(groupAdapters([])).headline, 'Nothing is running yet')
})

test('switched on but not able to run needs attention, except for receivers, which are always on', () => {
  const stuck = adapter('unconfigured', { message: 'Not connected to Google' })
  assert.ok(needsAttention(stuck))
  assert.equal(reasonOf(stuck), "Switched on, but can't run. Not connected to Google")
  const receiver = { ...stuck, kind: 'receiver', message: 'Missing settings: Token' }
  assert.ok(!needsAttention(receiver))
  assert.equal(reasonOf(receiver), 'Missing settings: Token')
  assert.ok(needsAttention({ ...receiver, health: 'stale' }))
})

test('a withdrawn sign-in has its own name, and needs attention if the adapter is switched on', () => {
  const message = 'Netatmo no longer accepts the sign-in. Connect it again.'
  const refused = adapter('unconfigured', { title: 'z', message, connection: { refused: true } })
  assert.ok(isRefused(refused) && needsAttention(refused))
  assert.deepEqual(healthOf(refused), { label: 'Sign-in withdrawn', icon: 'failing', tone: 'failing' })
  assert.equal(reasonOf(refused), message)
  const off = { ...refused, enabled: false }
  assert.ok(!needsAttention(off))
  assert.deepEqual(healthOf(off), { label: 'Sign-in withdrawn', icon: 'unconfigured', tone: 'unconfigured' })
  assert.equal(summarize(groupAdapters([off, adapter('unconfigured', { enabled: false })])).details, '1 sign-in withdrawn, 1 not set up')
  assert.deepEqual(groupAdapters([adapter('stale'), refused]).attention.map(({ health }) => health), ['unconfigured', 'stale'])
  assert.equal(healthOf({ ...refused, connection: { signIn: false, refused: true } }).label, 'Key not accepted')
  // connected, but something else is missing
  assert.equal(healthOf({ ...refused, connection: { refused: false } }).label, 'Not set up')
})

test('states in words', () => {
  assert.equal(healthOf(adapter('failing', { lastRun: { status: 'partial' } })).label, 'Partly failing')
  assert.equal(healthOf(adapter('something new')).label, 'something new')
  assert.equal(healthOf(adapter('ok', { newestEvent: '2026-06-15T12:00:00Z' })).label, 'Working')
  assert.equal(healthOf(adapter('ok')).label, 'Waiting for data')
  const lastRun = { status: 'ok' }
  assert.equal(reasonOf(adapter('stale', { message: 'Nothing new for 9 days', lastRun })), 'Nothing new for 9 days, although it runs without errors')
  assert.equal(reasonOf(adapter('stale', { message: 'Nothing has come in 9 days', lastRun: null })), 'Nothing has come in 9 days')
  assert.equal(runState({ status: 'partial' }).label, 'Partly failed')
  assert.deepEqual(markRepeats([{ error: 'x' }, { error: 'x' }, {}, { error: 'x' }]).map((run) => run.repeated), [false, true, false, false])
})

test('the pages keep to the content security policy, and never build HTML from texts', () => {
  const files = fs.readdirSync(PUBLIC, { recursive: true }).filter((file) => /\.(js|css|html)$/.test(file))
  assert.ok(files.length > 10)
  for (const file of files) {
    const text = fs.readFileSync(path.join(PUBLIC, file), 'utf8')
    assert.doesNotMatch(text, /innerHTML|outerHTML|insertAdjacentHTML|document\.write|\beval\(|new Function/, file)
    assert.doesNotMatch(text, /@import|url\(\s*['"]?(https?:)?\/\//, file)
    if (file.endsWith('.html')) assert.doesNotMatch(text, /\sstyle=|\son\w+=|<style|<script(?![^>]*\ssrc=)/, file)
    for (const [, target] of text.matchAll(/^import .* from '(\.[^']+)'/gm)) {
      assert.ok(fs.existsSync(path.resolve(PUBLIC, path.dirname(file), target)), `${file} imports ${target}`)
    }
  }
})
