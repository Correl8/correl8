const {test, beforeEach, afterEach} = require('node:test');
const assert = require('node:assert/strict');
const Correl8 = require('../correl8.js');
const startMockES = require('./mock-es.js');

let es, c8;

beforeEach(async (t) => {
  // the library logs handled errors; keep test output readable
  for (const method of ['error', 'warn', 'trace', 'log']) {
    t.mock?.method(console, method, () => {});
  }
  es = await startMockES();
  c8 = new Correl8('foo', 'test', {node: es.node});
});

afterEach(async () => {
  await c8.release();
  await es.close();
});

test('constructor works without client options', async () => {
  const c = new Correl8('foo', 'test');
  await c.release();
});

test('constructor does not modify the options passed in', async () => {
  const opts = {node: es.node};
  const c = new Correl8('foo', 'test', opts);
  assert.deepEqual(opts, {node: es.node});
  await c.release();
});

test('constructor sends no requests', async () => {
  const c = new Correl8('foo', 'quiet', {node: es.node});
  await new Promise((resolve) => setTimeout(resolve, 50));
  await c.release();
  assert.deepEqual(es.requests, []);
});

test('reading data or settings creates no indices', async () => {
  await assert.rejects(c8.search({query: {match_all: {}}}), /index_not_found/);
  const result = await c8.config();
  assert.deepEqual(result.hits.hits, []);
  assert.deepEqual([...es.indices.keys()], []);
});

test('config creates the config index when settings are saved', async () => {
  await c8.config({a: 1});
  assert.deepEqual([...es.indices.keys()], ['test-foo-config']);
});

test('remove deletes the data index even if there is no config index', async () => {
  es.indices.set('test-foo', {});
  await c8.remove();
  assert.equal(es.indices.size, 0);
  assert.equal(console.warn.mock?.callCount() ?? 0, 0);
});

test('remove deletes both indices', async () => {
  es.indices.set('test-foo', {});
  await c8.config({a: 1});
  await c8.remove();
  assert.equal(es.indices.size, 0);
});

test('config returns settings that were just saved', async () => {
  const result = await c8.config({a: 1});
  assert.deepEqual(c8.trimResults(result), {a: 1});
});

test('config merges settings saved in quick succession', async () => {
  await c8.config({a: 1});
  await c8.config({b: 2});
  assert.deepEqual(c8.trimResults(await c8.config()), {a: 1, b: 2});
});

test('config rejects when saving fails', async () => {
  es.override({method: 'POST', match: /_update/, status: 400, body: {error: {type: 'document_parsing_exception', reason: 'boom'}, status: 400}});
  await assert.rejects(c8.config({a: 1}), /document_parsing_exception/);
});

test('guessTime parses date strings and Date objects', () => {
  const iso = '2026-01-01T00:00:00.123Z';
  assert.equal(c8.guessTime(iso).toISOString(), iso);
  assert.equal(c8.guessTime(new Date(iso)).toISOString(), iso);
});

test('guessTime recognises epoch milliseconds and seconds', () => {
  const now = Date.now();
  const seconds = Math.floor(now / 1000);
  assert.equal(c8.guessTime(now).getTime(), now);
  assert.equal(c8.guessTime(String(now)).getTime(), now);
  assert.equal(c8.guessTime(seconds).getTime(), seconds * 1000);
  assert.equal(c8.guessTime(String(seconds)).getTime(), seconds * 1000);
});

test('guessTime accepts numbers up to 24 hours ahead, not further', () => {
  const hour = 60 * 60 * 1000;
  const soon = Date.now() + 23 * hour;
  assert.equal(c8.guessTime(soon).getTime(), soon);
  assert.equal(c8.guessTime(Date.now() + 25 * hour), undefined);
});

test('guessTime returns undefined for values it cannot parse', () => {
  assert.equal(c8.guessTime('not a date'), undefined);
  assert.equal(c8.guessTime(undefined), undefined);
});

test('insert stores a numeric timestamp as @timestamp', async () => {
  const now = Date.now();
  await c8.insert({id: '1', timestamp: now});
  const [request] = es.find('PUT', /\/_doc\/1$/);
  assert.equal(request.body['@timestamp'], new Date(now).toISOString());
});

test('init creates the index and mapping without adding a document', async () => {
  await c8.init({a: 'long', s: 'string'});
  assert.equal(es.find('POST', /_doc/).length, 0);
  const {properties} = es.indices.get('test-foo');
  assert.equal(properties.a.type, 'long');
  assert.equal(properties.s.type, 'keyword');
  assert.equal(properties['@timestamp'].type, 'date');
});

test('init updates the mapping of an existing index', async () => {
  await c8.init({a: 'long'});
  await c8.init({a: 'long', b: 'long'});
  assert.equal(es.indices.get('test-foo').properties.b.type, 'long');
});

test('clear recreates the index with its mapping in a single request', async () => {
  const mappings = {dynamic: 'strict', properties: {a: {type: 'long'}}};
  es.indices.set('test-foo', mappings);
  await c8.clear();
  assert.deepEqual(es.indices.get('test-foo'), mappings);
  assert.deepEqual(es.find('PUT', /^\/test-foo$/)[0].body, {mappings});
  assert.equal(es.find('PUT', /_mapping/).length, 0);
});

test('clear reports the mapping if the index cannot be recreated', async () => {
  es.indices.set('test-foo', {properties: {precious: {type: 'long'}}});
  es.override({method: 'PUT', match: /^\/test-foo$/, status: 400, body: {error: {type: 'x', reason: 'boom'}, status: 400}});
  await assert.rejects(c8.clear(), /precious/);
});

test('deleteMany deletes the documents that match', async () => {
  es.override({method: 'POST', match: /^\/test-foo\/_search$/, body: {hits: {total: {value: 2}, hits: [{_id: 'a'}, {_id: 'b'}]}}});
  await c8.deleteMany({query: {match_all: {}}});
  assert.deepEqual(es.find('POST', /_bulk/)[0].body, [
    {delete: {_index: 'test-foo', _id: 'a'}},
    {delete: {_index: 'test-foo', _id: 'b'}},
  ]);
});

test('deleteMany sends no bulk request when nothing matches', async () => {
  es.indices.set('test-foo', {});
  const result = await c8.deleteMany({query: {match_all: {}}});
  assert.equal(es.find('POST', /_bulk/).length, 0);
  assert.deepEqual(result.items, []);
});

test('initECS sets ISO week numbers', () => {
  const week = (date) => c8.initECS('m', {}, date).date_details.week_number;
  assert.equal(week('2026-01-15T10:07:00'), 3);
  assert.equal(week('2027-01-01T12:00:00'), 53); // belongs to the last week of 2026
});
