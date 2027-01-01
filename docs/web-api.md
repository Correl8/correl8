# Web API

For the web interface in `packages/server/public`. JSON in and out, dates as ISO strings.

- All of `/api` needs a session, except `GET /api/session` and `POST /api/login`. Without: `401`.
- Requests that change something need the header `X-Correl8: 1`. Without: `403`. Other sites can't send it.
- Errors: `{ "error": "A sentence for the user" }`, and `{ "error", "fields": { "name": "What is wrong" } }` for forms (`400`).
- Secrets go in but never come out: a secret setting reads as `{ "set": true }`.

## Account

| | |
|---|---|
| `GET /api/session` | `{ user: { name } \| null, setupNeeded, timeZone: 'Europe/Helsinki' }`. The time zone is that of schedules and periods. `setupNeeded`: no account exists yet; make one with `correl8 user <name>` |
| `POST /api/login` | `{ name, password }` → `{ user }`. `429` after 10 failures in 15 minutes |
| `POST /api/logout` | `{ ok: true }` |
| `POST /api/password` | `{ current, password }` → `{ ok: true }`. Signs out all other sessions |

## Adapters

`GET /api/adapters` → a list of summaries, `GET /api/adapters/:id` → the summary and details.

```js
{
  // summary
  id: 'withings', title: 'Withings', description: '…', kind: 'import',     // or 'receiver'
  health: 'ok',            // ok | stale | failing | paused | unconfigured
  message: '',             // why, in one sentence
  enabled: true, cron: '40 * * * *', nextRun: '2026-…',       // nextRun: null if paused. Later than cron says after failures, or if the source has asked to wait
  newestEvent: '2026-…', running: false,
  lastRun: { id: 12, trigger: 'schedule', started: '…', finished: '…', status: 'ok', indexed: 3, windows: 1 },
  // details
  settings: [
    { name: 'key', type: 'string', label: 'API key', help: '…', required: true, secret: true, set: true },
    { name: 'unit', type: 'select', label: 'Unit', options: [{ value: 'kg', label: 'kg' }], value: 'kg', default: 'kg' },
  ],
  connection: { provider: 'withings', title: 'Withings', signIn: true, configured: true, connected: true, refused: false },   // or null
  // signIn: false if the provider has no sign-in in the browser, but a key that the user copies from it.
  // refused: the provider no longer accepts the sign-in, so connected is false. The user has to connect again.
  periods: true,           // false: it reads everything each time, or only what has changed, so there are no dates to choose
  suggestedCron: '40 * * * *',
  receiveUrl: 'https://…/receive/overland',       // receivers only
}
```

| | |
|---|---|
| `PUT /api/adapters/:id/settings` | `{ name: value, … }`, only what changes; `null` or `""` removes. → details |
| `PUT /api/adapters/:id/schedule` | `{ cron, enabled }` → details. `400` if the cron line is invalid, or if settings are missing and `enabled`. `400` for a receiver: it has no schedule, `enabled` is always true, and `cron` and `nextRun` are null |
| `POST /api/adapters/:id/runs` | `{ from?, to? }` (dates `YYYY-MM-DD`, `to` included), or `{ again: true }` to forget what has been read and begin from the beginning → `202 { ok: true }`. `409` if it is running already. `400` for dates if `periods` is false, and for `again` if it is true |
| `GET /api/adapters/:id/runs?limit=50` | runs, newest first: like `lastRun`, with `error` |

A run is `running`, `ok`, `partial` (something was stored, something failed) or `failed`.

## Connections

| | |
|---|---|
| `GET /api/connections` | `[{ provider, title, signIn, configured, connected, refused, scopes, settings: [as above], adapters: ['googlecalendar', …], redirectUri }]` |
| `PUT /api/connections/:provider/settings` | `{ clientId, clientSecret }`, or `{ key }` if `signIn` is false → the connection. A key is tried at once, so `refused` tells if it is wrong |
| `POST /api/connections/:provider/signin` | `{ adapter? }` → `{ url }`: send the browser there. Asks for the permissions of the adapter, or of all that use the provider. `400` if `signIn` is false |
| `DELETE /api/connections/:provider` | forgets the sign-in, or the key → the connection |
| `GET /authcallback` | the provider sends the browser here; goes on to `/#/connections?connected=google` or `?error=…` |

## Receivers

`POST /receive/:id` takes what a device sends. No session: the token is checked instead.
Without the right token: `401`. No such receiver: `404`. Both come after the body has been read and thrown
away, so that a proxy can pass the answer on. If the body is over 50 MB: `413`, and the connection is closed.
`CORREL8_RECEIVER_HOSTS=overland.example.com=overland` makes `POST /` on that host mean the same.
