# Correl8

Collects data about your life into your own Elasticsearch, so that you can see it, and how things
in it are connected, in Kibana.

| Folder | What |
|---|---|
| `packages/core` | the framework: adapters, import engine, sign-ins, encrypted settings (`correl8` in npm) |
| `packages/cli` | the command line |
| `packages/server` | web interface, scheduler and the address where phones send their data |
| `adapters` | one folder for each source |
| `scripts` | deployment, moving from version 0.9, repairs of old documents |
| `docs` | [how to write an adapter](docs/adapter-contract.md), [the web API](docs/web-api.md) |

## Adapters

| Adapter | Source | Needs |
|---|---|---|
| `car`, `water` | Google Sheets | sign-in to Google |
| `expense` | a web page of your own that answers with JSON | its address |
| `googlecalendar` | Google Calendar, one year ahead too | sign-in to Google |
| `googlefit` | Google Fit. Google closes it during 2027 | sign-in to Google |
| `lastfm` | tracks listened to. Read the [terms](https://www.last.fm/api/tos) first: they limit what may be stored, and for how long | an API key |
| `neurio` | electricity consumption. The maker has ended its support | client ID and secret |
| `netatmo` | weather stations | sign-in to Netatmo |
| `op` | bank transactions from exported files | two folders |
| `oura` | sleep, activity, readiness | sign-in to Oura |
| `overland` | locations from the [Overland](https://github.com/aaronpk/Overland-iOS) app | a token, given to the app too |
| `rescuetime` | time spent on computers | an API key |
| `smartthings` | events of the devices at home, passed on by [Ctrl-](https://github.com/samuelmr/ctrldash) | a token, given to Ctrl- too |
| `tracktime` | a diary of time use | its address |
| `withings` | weight, sleep, activity | sign-in to Withings |

Adapters that no longer work are in the git history, at the tag `retired-adapters`.

## Start

You need Node 22.16 or later and an Elasticsearch.

```sh
npm ci
cp .env.example .env            # and fill it in
npx correl8 user me             # an account for the web interface
npm start                       # http://localhost:6838
```

Everything can be done in the web interface, and most of it on the command line too:

```sh
npx correl8 list
npx correl8 settings rescuetime
npx correl8 connect withings
npx correl8 run withings --from 2026-01-01 --to 2026-01-31
npx correl8 schedule withings on
npx correl8 --help
```

The web interface is made for a proxy with https in front of it, such as Apache or nginx.

## What is stored where

- Your data is in Elasticsearch, in indices named `<CORREL8_BASE>-<name>`, with
  [ECS](https://www.elastic.co/docs/reference/ecs) fields, `date_details` and `time_slice`.
- Settings, sign-ins, schedules and the history of runs are in one SQLite file, `CORREL8_DB`. Passwords
  and tokens in it are encrypted with `CORREL8_SECRET`. Back up both, but not in the same place.

## Tests

```sh
npm test
CORREL8_TEST_ELASTIC=http://127.0.0.1:19200 npm run test:elastic    # an Elasticsearch that may be written to
```

The tests never call a real service, and all data in them is invented.
