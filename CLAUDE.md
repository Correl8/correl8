# Correl8

Read `docs/adapter-contract.md` before touching an adapter, and `docs/web-api.md` before touching the
server or the interface. They are binding; change them first if they are wrong.

## Rules

- **Stored documents outlive the code.** Index names, `_id`s, field names and values stay as they are.
  If one has to change, write a repair in `scripts/repair/` and say so in the commit.
- Tests use invented data only: no real names, places, measurements, sheet IDs or tokens.
- Never open or commit what the sources gave: `op/in`, `op/out`, `Takeout/`, `*.db`, `.env`, `client_secret.json`.
- Nothing may print or log settings, tokens, addresses with a query string, or answers of a source.
- An adapter doesn't handle dates, retries, tokens, cursors or bulk errors by itself: the framework does.
- Production is a copy made by `scripts/deploy.sh`. Never edit it, and never write to its Elasticsearch in a test.

## Style

- ES modules, 2 spaces, no semicolons, no build step, few dependencies. The interface is plain HTML, CSS and JavaScript.
- Comments are short and say why. Texts for the user are short and in English.

## Commands

- `npm test`: everything, some seconds. One adapter: `node --test 'adapters/<id>/test/*.test.js'`. Use `TZ=Europe/Helsinki`.
- `CORREL8_TEST_ELASTIC=http://127.0.0.1:19200 npm run test:elastic`: needs an Elasticsearch that may be written to.
- `node packages/cli/correl8.js --help`
