import assert from 'node:assert/strict'
import { test } from 'node:test'
import { MemoryElastic, testReceive } from 'correl8/testkit'
import adapter, { toEvent } from '../index.js'

const settings = { token: 'invented-token' }
const headers = { authorization: 'Bearer invented-token' }
const device = (attribute, value, more = {}) => ({
  id: `event-${attribute}-${value}`, time: '2026-12-25T11:07:00.123Z', kind: 'device', location: 'Test home', locationId: 'loc-1',
  room: 'Hall', device: 'Hall sensor', deviceId: 'dev-1', component: 'main', capability: `${attribute}Sensor`, attribute, value, ...more,
})
const send = (events, options) => testReceive(adapter, [{ headers, body: { events } }], { settings, ...options })
const fields = (docs, id) => docs.smartthings[id]['smartthings-ecs'].event

test('each event gets the fields of the old documents, and its own value', async () => {
  const { answers, docs } = await send([
    device('temperature', 21.5, { unit: 'C' }), device('switch', 'on'), device('switch', 'off', { id: 'off' }),
    device('contact', 'open'), device('battery', '87'), device('button', 'pushed'),
  ])
  assert.deepEqual(answers, [{ status: 200, body: { result: 'ok' } }])
  assert.deepEqual(fields(docs, 'event-temperature-21.5'), {
    device_name: 'Hall sensor', device_id: 'dev-1', component: 'main', capability: 'temperatureSensor', attribute: 'temperature',
    value: '21.5', unit: 'C', room: 'Hall', location: 'Test home', temperature: 21.5,
  })
  assert.equal(fields(docs, 'event-switch-on').switch, true)
  assert.equal(fields(docs, 'off').switch, false)
  assert.equal(fields(docs, 'event-contact-open').open, true)
  assert.equal(fields(docs, 'event-battery-87').battery, 87)
  assert.equal(fields(docs, 'event-button-pushed').button, 'pushed')
  const doc = docs.smartthings['event-switch-on']
  assert.equal(doc.event.module, 'smartthings-ecs')
  assert.equal(doc.event.dataset, 'correl8.smartthings-ecs')
  assert.equal(doc.event.start, '2026-12-25T13:07:00+02:00')
  assert.equal(doc.time_slice.name, '13:05')
  assert.equal(JSON.parse(doc.event.original).value, 'on')
})

test('values that don\'t fit their field are kept only as text', async () => {
  const { docs } = await send([device('temperature', 'n/a'), device('powerConsumptionReport', { deltaEnergy: 5 }), device('lock', 'unknown')])
  const odd = fields(docs, 'event-temperature-n/a')
  assert.equal(odd.value, 'n/a')
  assert.equal('temperature' in odd, false)
  assert.equal(fields(docs, 'event-powerConsumptionReport-[object Object]').value, '{"deltaEnergy":5}')
  assert.equal(fields(docs, 'event-lock-unknown').locked, false)
})

test('mode changes and device health come too', async () => {
  const { docs } = await send([
    { time: '2026-12-25T11:07:00Z', kind: 'mode', location: 'Test home', locationId: 'loc-1', value: 'Away' },
    { time: '2026-12-25T11:08:00Z', kind: 'health', device: 'Hall sensor', deviceId: 'dev-1', value: 'OFFLINE' },
  ])
  const mode = docs.smartthings['2026-12-25T11:07:00Z-loc-1-mode']
  assert.deepEqual(mode['smartthings-ecs'].event, { attribute: 'mode', value: 'Away', mode: 'Away', location: 'Test home' })
  assert.equal(mode.event.kind, 'state')
  assert.equal(fields(docs, '2026-12-25T11:08:00Z-dev-1-health').health, 'OFFLINE')
})

test('without its own id, an event gets the same id every time', () => {
  const e = device('motion', 'active', { id: undefined })
  assert.equal(toEvent(e).id, '2026-12-25T11:07:00.123Z-dev-1-main-motion')
  assert.equal(toEvent({ ...e }).id, toEvent(e).id)
})

test('broken events are left out, and the rest are stored', async () => {
  const { answers, docs } = await send([
    device('switch', 'on'), { ...device('switch', 'off'), time: 'never' }, { ...device('switch', 'off'), attribute: undefined },
    { time: '2026-12-25T11:07:00Z', kind: 'lifecycle', deviceId: 'dev-1' }, null,
  ])
  assert.equal(answers[0].status, 200)
  assert.deepEqual(Object.keys(docs.smartthings), ['event-switch-on'])
})

test('without a list of events, or without the token, nothing is stored', async () => {
  const { answers } = await testReceive(adapter, [
    { headers, body: {} }, { headers: { authorization: 'Bearer wrong' }, body: { events: [device('switch', 'on')] } },
    { query: { token: 'invented-token' }, body: { events: [device('switch', 'on')] } },
  ], { settings })
  assert.deepEqual(answers.map((a) => a.status), [400, 401, 401])
})

test('if something can\'t be stored, Ctrl- isn\'t told that it was', async () => {
  const elastic = new MemoryElastic()
  elastic.failures.push(() => ({ status: 400, reason: 'mapping' }))
  await assert.rejects(send([device('switch', 'on')], { elastic }), /documents were rejected/)
})
