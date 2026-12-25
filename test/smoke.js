// Smoke test against a real Elasticsearch server. Not part of npm test.
//
//   node test/smoke.js <path to config.js>
//
// The config file must export elasticOpts and basename, like config.js of
// correl8-cli. The basename is used as a prefix, so that the user's normal
// index privileges apply. No cluster privileges are needed.
// Only touches two indices with a unique name, and deletes them at the end.
const assert = require('node:assert/strict');
const path = require('node:path');
const {Client} = require('@elastic/elasticsearch');
const Correl8 = require('../correl8.js');

if (!process.argv[2]) {
  console.error('Usage: node test/smoke.js <path to config.js>');
  process.exit(2);
}
const config = require(path.resolve(process.argv[2]));
const {elasticOpts} = config;

const basename = config.basename + '-smoketest-' + Date.now();
const index = basename + '-data';
const configIndex = index + '-config';

const REFRESH = 'indices:admin/refresh'; // optional
const REQUIRED = [
  'indices:admin/create',
  'indices:admin/delete',
  'indices:admin/get',
  'indices:admin/mapping/put',
  'indices:admin/mappings/get',
  'indices:data/read/get',
  'indices:data/read/search',
  'indices:data/write/bulk',
  'indices:data/write/delete',
  'indices:data/write/index',
  'indices:data/write/update',
];

const main = async () => {
  // separate client for checking what the library really did
  const es = new Client(elasticOpts);

  // check the login and privileges before creating anything
  const privileges = (await es.security.hasPrivileges({
    index: [{names: [index, configIndex], privileges: [...REQUIRED, REFRESH]}],
  })).index;
  const missing = REQUIRED.filter((p) => !privileges[index][p] || !privileges[configIndex][p]);
  if (missing.length) {
    throw new Error('missing privileges for ' + index + '*:\n  ' + missing.join('\n  '));
  }

  const count = async () => {
    if (privileges[index][REFRESH]) {
      await es.indices.refresh({index: index});
    }
    else {
      // wait for the automatic refresh, by default once a second
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
    return (await es.count({index: index})).count;
  };
  const properties = async () => {
    return (await es.indices.getMapping({index: index}))[index].mappings.properties;
  };

  console.log('Using temporary indices ' + index + ' and ' + configIndex + '\n');

  const c8 = new Correl8('data', basename, elasticOpts);
  const now = Date.now();

  const steps = {
    'config saves and merges settings': async () => {
      await c8.config({a: 1});
      const result = await c8.config({b: 2});
      assert.deepEqual(c8.trimResults(result), {a: 1, b: 2});
    },
    'init creates an empty index with a mapping': async () => {
      await c8.init({id: 'string', value: 'long'});
      assert.equal(await count(), 0);
      assert.equal((await properties()).value.type, 'long');
    },
    'init can add a field to an existing index': async () => {
      await c8.init({id: 'string', value: 'long', extra: 'string'});
      assert.equal((await properties()).extra.type, 'keyword');
    },
    'insert stores numeric timestamps': async () => {
      await c8.insert({id: 'one', value: 1, timestamp: now});
      const doc = await es.get({index: index, id: 'one'});
      assert.equal(doc._source['@timestamp'], new Date(now).toISOString());
    },
    'bulk stores ECS documents with week numbers': async () => {
      const doc = c8.initECS('smoketest', {}, '2026-01-15T10:07:00');
      const result = await c8.bulk([
        {index: {_id: 'two'}}, {...doc, value: 2},
        {index: {_id: 'three'}}, {...doc, value: 3},
      ]);
      assert.equal(result.errors, false);
      assert.equal(await count(), 3);
      const stored = await es.get({index: index, id: 'two'});
      assert.equal(stored._source.date_details.week_number, 3);
    },
    'deleteMany deletes only the matching documents': async () => {
      await c8.deleteMany({query: {range: {value: {gte: 2}}}});
      assert.equal(await count(), 1);
      assert.equal(await es.exists({index: index, id: 'one'}), true);
    },
    'clear empties the index and keeps the mapping': async () => {
      const before = await properties();
      await c8.clear();
      assert.equal(await count(), 0);
      assert.deepEqual(await properties(), before);
    },
    'remove deletes both indices': async () => {
      await c8.remove();
      assert.equal(await es.indices.exists({index: index}), false);
      assert.equal(await es.indices.exists({index: configIndex}), false);
    },
  };

  let ok = true;
  try {
    for (const [name, step] of Object.entries(steps)) {
      try {
        await step();
        console.log('✔ ' + name);
      }
      catch(error) {
        // later steps depend on the earlier ones
        console.error('✖ ' + name + '\n' + error.message);
        ok = false;
        break;
      }
    }
  }
  finally {
    await c8.release();
    // exact names, never wildcards; missing indices are fine
    for (const name of [index, configIndex]) {
      try {
        await es.indices.delete({index: name}, {ignore: [404]});
      }
      catch(error) {
        console.error('Could not delete ' + name + ', delete it manually: ' + error.message);
        ok = false;
      }
    }
    await es.close();
  }
  return ok;
};

main().then((ok) => {
  console.log(ok ? '\nAll steps passed, temporary indices deleted.' : '\nSmoke test FAILED.');
  process.exitCode = ok ? 0 : 1;
}).catch((error) => {
  // message only: the full error object contains connection details
  console.error('Smoke test could not run: ' + error.message);
  process.exitCode = 1;
});
