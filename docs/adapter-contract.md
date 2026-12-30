# Writing an adapter

An adapter is a folder in `adapters/` whose `index.js` exports what it is and how to read its source.
Everything else is done for it: settings and sign-in, dates, retries, storing, progress, schedules.
`adapters/rescuetime` is a short example, `adapters/withings` a longer one.

```js
import { defineAdapter } from 'correl8'

export default defineAdapter({
  id: 'rescuetime',                 // the folder name
  title: 'RescueTime',
  description: 'Time spent in applications and on web sites',
  settings: { key: { label: 'API key', secret: true, required: true, help: 'Create one at …' } },
  indices: { rescuetime: { rescuetime: { spent: 'integer', activity: 'keyword' } } },
  window: { size: '30d', overlap: '2d', start: '30d' },
  schedule: '*/30 * * * *',
  staleAfter: '4d',
  async import(ctx) {
    const { rows } = await ctx.json(`${API}?${new URLSearchParams({ key: ctx.settings.key, … })}`)
    await ctx.index('rescuetime', rows.map(toEvent))
  },
})
```

## Properties

| Property | Meaning |
|---|---|
| `id`, `title`, `description` | `id` is the folder name: lower case, digits, hyphens |
| `kind` | `import` (default), or `receiver` for data that somebody sends here |
| `settings` | what the user fills in. Types: `string` (default), `text`, `url`, `number`, `boolean`, `select` (with `options`), `path`. Each has a `label`, and may have `help`, `default`, `required`, `secret` |
| `connection` | `{ provider, scopes }` for a sign-in with OAuth, or for a key that the source changes into access tokens (then `scopes` is `[]`). Providers are in `packages/core/src/providers.js` |
| `indices` | index name → the adapter's own fields. Types are those of Elasticsearch: `keyword`, `text`, `date`, `long`, `float`, `boolean`, `geo_point` … Common fields (`event`, `date_details`, `time_slice`) are added. For fields that the source names, such as the headings of a sheet: `{ numbers: { '*': 'double' } }` gives every field under `numbers` that type |
| `window` | how much to ask for at a time: `size`, `overlap` (read again, for data that arrives late), `start` (the first time: `30d` ago, or a date), `perRun` (default 20). Without `window`, `import` is called once per run, for sources that keep their own place |
| `streams(ctx)` | a list of keys, or of `{ key, title, … }`: calendars, devices, endpoints. Each has its own progress, and one that fails doesn't stop the others, unless the source has had too many requests |
| `resume(stream)` | `{ index, field, filter }`: where to look for the newest document when there is no progress yet. Default: `@timestamp` in the first index |
| `schedule` | suggested cron line, in local time |
| `staleAfter` | after how long without new events something is probably wrong. `null`: never |
| `timeout` | for one call of `import`; default `5m` |

## `import(ctx)`

Import what happened from `ctx.from` up to `ctx.to`, and return when it is stored. Throw if something
fails: progress then stays where it was, and the next run asks for the same period. Never catch an
error only to log it. Return `false` if something is left for the next run (what, is for `ctx.state` to
remember); `run --all` then goes on.

| | |
|---|---|
| `ctx.from`, `ctx.to` | `Date`s. Periods without data are fine: the engine moves on |
| `ctx.stream` | the stream, as `streams` returned it |
| `ctx.settings` | with defaults filled in |
| `ctx.fetch(url, init)`, `ctx.json(url, init)` | with a timeout, and retries when the source is busy. `json` throws an `HttpError` (`status`, `body`) unless the status is 2xx. Both throw a `BusyError` if the status is still 429 |
| `ctx.api(url, init)` | `json` with the access token of the connection |
| `ctx.index(name, events)` | stores events; any number at a time |
| `ctx.replaceAll(name, events, { gte, lt })` | when the events are everything the source has: stores them and deletes the other documents. With a period, only those whose `@timestamp` is in it. Fails rather than deletes if more than a third of the index (and more than 10) would go |
| `ctx.remove(name, { field: values }, { gte, lt, except })` | deletes what the source says is gone. If given: only in this period, and not the documents with the ids in `except`. No limit, so be sure |
| `ctx.state.get()`, `ctx.state.set(value)` | a small JSON value per stream, saved only if the import succeeds |
| `ctx.log` | `debug`, `info`, `warn`, `error`. Secrets are hidden. Don't log personal data |
| `ctx.now()`, `ctx.signal` | the time of the run; aborted when time is up |

### Too many requests

The framework waits and tries again: as long as the source asks (`Retry-After`), or 5, 15 and 45 seconds, but
no more than two minutes for one request. If that doesn't help, there is a `BusyError`. It ends the run and `run --all`,
and no scheduled run starts before the time that the source gave (a week at most). A run started by hand does.

- Don't catch a `BusyError`, unless something is done already and the rest is left for the next run.
- A source with a connection that says it in another way than status 429: add `busy(status, body)` to its provider.
- Any other: throw `new BusyError(message, { retryAfter })` (ms, if the source tells it).
- If the limits are known, stay below them: a smaller `perRun`, or a pause between requests.

## Events

```js
{
  id,          // required, and the same every time: importing twice must not duplicate
  start,       // required. Anything dayjs understands
  end,         // gives event.end and event.duration (ns)
  created,     // when the source recorded it
  timestamp,   // @timestamp, if it isn't the start
  kind,        // 'event' (default), 'metric' or 'state'
  module, dataset,   // default: the id of the adapter, and "<id>.<index>"
  original,    // the source's own record, for repairs later
  event,       // further event.* fields, such as { sequence: 3 }
  slice,       // false for things without a time of day
  data,        // the adapter's fields: { rescuetime: { … } }
}
```

Make the function that builds it (`toEvent`) pure and export it.

**Index names, ids and field names never change**, because years of documents and dashboards depend on
them. Unknown data from the source must not stop an import: store it under its own name or leave it out.

Describe each new index in [data-guide.md](data-guide.md): what one document stands for, its units, and what must not be added up.

## `receive(ctx, { body, query, headers })`

For `kind: 'receiver'`. Returns `{ status, body }`. The token (a setting every receiver has) is
checked before. Say that all is well only after `ctx.index` has returned.

## Tests

`npm test -w adapters`. No test can reach a network: a request without a prepared answer fails.

```js
import { testRun } from 'correl8/testkit'

const run = await testRun(adapter, {
  settings: { key: 'invented' },
  now: '2026-06-15T12:00:00+03:00',
  cursor: '2026-06-15T09:00:00+03:00',
  responses: [{ url: 'https://api.example.com/', body: { rows } }],
})
run.status       // 'ok', 'partial' or 'failed'; run.errors
run.docs.rescuetime['the-id']
run.requests[0].query
```

Pass `world: run.world` to run again on the same data. All data in tests is invented.
