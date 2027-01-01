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
| `docs` | [how to write an adapter](docs/adapter-contract.md), [the web API](docs/web-api.md), [how to read the data](docs/data-guide.md), for people and AI agents |

## Adapters

| Adapter | Source | Needs |
|---|---|---|
| `googlesheets` | rows of your own [Google Sheets](https://developers.google.com/workspace/sheets/api): the headings name the fields, and a column headed Date, Time or When tells when. Try it with the [example sheet](https://docs.google.com/spreadsheets/d/1KeYKlHpWH9PQ9c4vMHxlSvTXph_E-hj0l0FxKeefQJs/edit?usp=sharing): its ID is `1KeYKlHpWH9PQ9c4vMHxlSvTXph_E-hj0l0FxKeefQJs` and its range `A:F` (the first tab; the same data as [`example.csv`](adapters/googlesheets/example.csv)) | sign-in to Google, and the ID and range of each sheet |
| `car` | the costs of a car, from a Google sheet with its own layout. An example of an adapter for one sheet | sign-in to Google |
| `household` | heating, electricity and water consumption of each month, from [a Google sheet](#a-sheet-for-household) | sign-in to Google, and the ID of the sheet |
| `expense` | daily expenses by type, from [Expense](https://github.com/samuelmr/expense), a budgeting app you host yourself | the address of its JSON list |
| `googlecalendar` | [Google Calendar](https://developers.google.com/workspace/calendar), one year ahead too | sign-in to Google |
| `googlefit` | [Google Fit](https://developers.google.com/fit). Google closes it during 2027 | sign-in to Google |
| `garmin` | days, sleep, heart rate, Body Battery, VO2 max and activities, from a [Garmin](https://developer.garmin.com/gc-developer-program/personal/personal-api/) watch | an [API key](https://connect.garmin.com/app/settings/personalApiToken), for a year at most |
| `lastfm` | tracks listened to, from [Last.fm](https://www.last.fm/api). Read the [terms](https://www.last.fm/api/tos) first: they limit what may be stored, and for how long | an API key |
| `neurio` | electricity consumption, from a [Neurio](https://api.neur.io/docs/) home energy monitor. The maker has ended its support | client ID and secret |
| `netatmo` | [Netatmo](https://dev.netatmo.com/apidocumentation/weather) weather stations | sign-in to Netatmo |
| `op` | bank transactions, from CSV files exported in the web bank of [OP](https://www.op.fi/) | two folders |
| `oura` | sleep, activity and readiness, from the [Oura](https://cloud.ouraring.com/v2/docs) ring | sign-in to Oura |
| `overland` | locations from the [Overland](https://github.com/aaronpk/Overland-iOS) app | a token, given to the app too |
| `rescuetime` | time spent on computers, from [RescueTime](https://www.rescuetime.com/anapi/setup/documentation) | an API key |
| `smartthings` | events of the devices at home, from [SmartThings](https://developer.smartthings.com/), passed on by [Ctrl-](https://github.com/samuelmr/ctrldash) | a token, given to Ctrl- too |
| `tracktime` | a diary of time use: activities, places and company, from [Tracktime](https://github.com/samuelmr/tracktime), which you host yourself | the address of its JSON list |
| `withings` | weight, sleep and activity, from [Withings](https://developer.withings.com/) | sign-in to Withings |

Adapters that no longer work are in the git history, at the tag `retired-adapters`.

### A sheet for `household`

Make the sheet in one of two ways:

- Download Motiva's [Pientalon huoltokirja](https://www.motiva.fi/wp-content/uploads/sites/2/2025/09/Pientalon-huoltokirja-2024.xlsx)
  (Excel, in Finnish), upload it to Google Drive, open it and choose File → Save as Google Sheets. The
  Sheets API refuses an Excel file that is only uploaded. The numbers go to the tab `Energia`.
- Import [`template.csv`](adapters/household/template.csv) into an empty Google sheet. It has only the three
  blocks, in English, and no numbers. Name the tab `Energia`, or give its name as the range.

Write the consumption of each month. An empty month is left out, and 0 is a value. Rows may be added
around the blocks, but keep the headings, the units and the names of the months, and keep all three blocks
even if you don't use them all.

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

### Importing files from another computer

An adapter that reads files, such as `op`, can run on the computer where the files are and store the data in
the Elasticsearch of your server. This is safe for an adapter that

- reads only files, and needs no sign-in
- has no `window` and keeps no `ctx.state`, so there is no cursor to share
- takes the `id` of each event from the data, so that importing a row again replaces it.

Run the others only on the server. Their sign-ins, cursors and locks are in its settings file, which the other
computer doesn't see. Don't copy that file: where a service gives a new refresh token each time, one copy
would break the sign-in of the other.

1. Check out the commit that the server runs, and `npm ci`. A run creates missing indices and adds new fields.
2. Open a tunnel, if Elasticsearch listens only on the server itself:

   ```sh
   ssh -N -L 9201:127.0.0.1:9200 server.example.com
   ```

3. Make an `.env` with its own `CORREL8_SECRET` and `CORREL8_DB`, but the `CORREL8_BASE` and `TZ` of the server.
   With another base the data would go to new indices.

   ```sh
   ELASTIC_NODE=https://localhost:9201     # http, if the server has no https
   ELASTIC_CA=/path/to/http_ca.crt         # a copy of the server's, for https
   ```

   Add the user name and password too.
4. Set the folders, with full paths outside this repository, and run:

   ```sh
   npx correl8 settings op --set inputDir=/path/to/in --set outputDir=/path/to/out
   npx correl8 run op --verbose
   ```

The run is in the history of this computer only, not in the web interface of the server. Never give the
address of the tunnel to the tests as `CORREL8_TEST_ELASTIC`: they write to it.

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
