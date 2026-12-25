const correl8 = require("correl8"),
  config = require('./config.js'),
  fs = require('fs'),
  lockFile = require('lockfile'),
  nopt = require('nopt'),
  noptUsage = require("nopt-usage"),
  path = require('path'),
  prompt = require('prompt');

const knownOpts = {
  'adapter': [String],
  'settings': Boolean,
  'help': Boolean,
  'initialize': Boolean,
  'clear': Boolean,
  'delete': Boolean,
  'from': Date,
  'to': Date
},
shortHands = {
  'a': ['--adapter'],
  's': ['--settings'],
  'h': ['--help'],
  'i': ['--initialize'],
  'c': ['--clear'],
  'd': ['--delete'],
  'f': ['--from'],
  't': ['--to']
},
description = {
  'adapter': ' Name of the adapter to use (required)',
  'settings': ' Configure adapter and exit',
  'help': ' Display this usage text and exit',
  'init': ' Create the index and exit',
  'clear': ' Clear all data in the index',
  'delete': ' Delete data in the index (requires --from, --to or both)',
  'from': ' Start date as YYYY-MM-DD',
  'to': ' End date as YYYY-MM-DD'
},
options = nopt(knownOpts, shortHands, process.argv, 2);
if (options['help']) {
  console.log('Usage: ');
  console.log(noptUsage(knownOpts, shortHands, description));
  process.exit()
}
else if (!options['adapter']) {
  console.error('Required parameter missing: adapter');
  console.log('Usage: ');
  console.log(noptUsage(knownOpts, shortHands, description));
  process.exit()
}
const deleteRange = options['delete'] ? parseDeleteRange() : null;
let firstDate = options['from'] || null;
let lastDate = options['to'] || null;
const adapter = require(options['adapter']);
const types = adapter.types;
const c8array = [];

for (let i=0; i<types.length; i++) {
  c8array[i] = new correl8(types[i].name, config.basename, config.elasticOpts);
}
const c8 = c8array[0]; // use the first type for config etc.

// make configurable?
const lock = '/tmp/correl8-adapter-lock-' + types[0].name;

lockFile.lock(lock, {}, async (er) => {
  if (er) {
    console.error('Lockfile ' + lock + ' exists!');
    process.exit();
  }
  if (options['settings']) {
    const res = await c8.config();
    const conf = c8.trimResults(res);
    for (prop in adapter.promptProps.properties) {
      if (conf[prop]) {
        adapter.promptProps.properties[prop].default = conf[prop];
      }
    }
    prompt.start();
    prompt.message = '';
    prompt.get(adapter.promptProps, (err, result) => {
      if (err) {
        throw new Error(err)
        console.trace();
      }
      else {
        // console.log(c8.config);
        adapter.storeConfig(c8, result);
      }
    });
  }
  else if (options['clear']) {
    for (let i=0; i<types.length; i++) {
      const res = await c8array[i].type(types[i].name).clear();
      console.log('Index for type ' + types[i].name + ' cleared.');
    }
  }
  else if (options['delete']) {
    for (let i=0; i<types.length; i++) {
      const q = {range: {'@timestamp': deleteRange}};
      try {
        const res = await c8array[i].type(types[i].name).deleteByQuery(q);
        console.log(`Deleted ${res.deleted} items from '${types[i].name}'.`);
      }
      catch (error) {
        throw new Error(error);
      }
    }
  }
  else if (options['initialize']) {
    for (let i=0; i<types.length; i++) {
      let type = types[i].name;
      let fields = types[i].fields;
      const res = await c8array[i].init(fields);
      console.log('Index ' + type + ' initialized.');
    }
  }
  else {
    // at least the first datatype is initialized
    const result = await c8.isInitialized();
    if (!result) {
      var msg = 'Initialize first! Run\n node ' + process.argv[1] +
          ' --adapter ' + options['adapter'] + ' --initialize'
      console.log(msg);
      // console.log('Usage: ');
      // console.log(noptUsage(knownOpts, shortHands, description));
      // importing now would make Elasticsearch create the index with guessed field types
      process.exit(1);
    }
    const res = await c8.config();
    var conf = c8.trimResults(res);
    var opts = {firstDate: firstDate, lastDate: lastDate};
    if (conf) {
      try {
        const message = await adapter.importData(c8, conf, opts);
        console.log('Import succesful: ' + message);
      }
      catch (error) {
        console.error(error);
      }
    }
    else {
      var msg = 'Configure first! Run\n node ' + process.argv[1] +
          ' --adapter ' + options['adapter'] + ' --settings';
      console.log(msg);
      // console.log('Usage: ');
      // console.log(noptUsage(knownOpts, shortHands, description));
    }
  }
  // for (let i=0; i<types.length; i++) {
  //   c8array[i].release();
  // }
  lockFile.unlock(lock, (er) => {
    if (er) {
        console.error('Cannot release lockfile ' + lock + '!');
    }
  })
});

// Deleting can't be undone, so stop if any part of the command is unclear.
// Returns the range to delete. Days are in UTC and the --to day is included.
function parseDeleteRange() {
  // nopt drops invalid dates and turns 2024-02-31 into March 2: read the dates as they were typed
  const typed = nopt({...knownOpts, 'from': String, 'to': String}, shortHands, process.argv, 2);
  const problems = [];
  for (const name of Object.keys(typed)) {
    if (name !== 'argv' && !(name in knownOpts)) {
      problems.push('Unknown option: ' + name);
    }
  }
  for (const value of typed.argv.remain) {
    problems.push('Unexpected value: ' + value);
  }
  const day = {};
  for (const name of ['from', 'to']) {
    if (name in typed) {
      day[name] = new Date(typed[name] + 'T00:00:00.000Z');
      // an impossible date is either invalid or comes back as another day
      if (isNaN(day[name]) || day[name].toISOString().slice(0, 10) !== typed[name]) {
        problems.push(`Not a date (YYYY-MM-DD): --${name} ${typed[name]}`);
      }
    }
  }
  if (!('from' in typed) && !('to' in typed)) {
    problems.push('--delete requires --from, --to or both. Use --clear to delete everything.');
  }
  if (problems.length) {
    console.error(problems.join('\n') + '\nNothing was deleted.');
    process.exit(1);
  }
  const range = {};
  if (day.from) {
    range.gte = day.from.toISOString();
  }
  if (day.to) {
    day.to.setUTCDate(day.to.getUTCDate() + 1);
    range.lt = day.to.toISOString();
  }
  return range;
}
