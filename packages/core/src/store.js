// Settings, secrets, cursors, schedules and run history in one SQLite file. Several processes use
// it at once: the web server, the scheduler's workers and the command line.
import crypto from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as sleep } from 'node:timers/promises'
import { createCipher } from './cipher.js'
import { LockedError } from './errors.js'

// Append only: each entry brings the file one version forward. An entry may only add tables, and columns that
// can be empty: after a deployment that fails, the release before it goes on with the same file.
const MIGRATIONS = [`
  CREATE TABLE settings (
    owner TEXT NOT NULL, name TEXT NOT NULL, value TEXT NOT NULL, secret INTEGER NOT NULL,
    PRIMARY KEY (owner, name)
  ) STRICT;
  CREATE TABLE tokens (provider TEXT PRIMARY KEY, value TEXT NOT NULL, updated INTEGER NOT NULL) STRICT;
  CREATE TABLE signins (state TEXT PRIMARY KEY, value TEXT NOT NULL, expires INTEGER NOT NULL) STRICT;
  CREATE TABLE progress (
    adapter TEXT NOT NULL, stream TEXT NOT NULL, cursor INTEGER, state TEXT, attempted INTEGER,
    PRIMARY KEY (adapter, stream)
  ) STRICT;
  CREATE TABLE adapters (
    adapter TEXT PRIMARY KEY, cron TEXT, enabled INTEGER NOT NULL DEFAULT 0, newest_event INTEGER
  ) STRICT;
  CREATE TABLE locks (name TEXT PRIMARY KEY, token TEXT NOT NULL, expires INTEGER NOT NULL) STRICT;
  CREATE TABLE runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT, adapter TEXT NOT NULL, trigger TEXT NOT NULL,
    started INTEGER NOT NULL, finished INTEGER, status TEXT NOT NULL,
    indexed INTEGER NOT NULL DEFAULT 0, windows INTEGER NOT NULL DEFAULT 0, error TEXT
  ) STRICT;
  CREATE INDEX runs_by_adapter ON runs (adapter, id DESC);
  CREATE TABLE users (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE COLLATE NOCASE, password TEXT NOT NULL, created INTEGER NOT NULL
  ) STRICT;
  CREATE TABLE sessions (
    key TEXT PRIMARY KEY, user TEXT NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    created INTEGER NOT NULL, seen INTEGER NOT NULL
  ) STRICT;
`, `
  ALTER TABLE runs ADD COLUMN retry_at INTEGER;
`]
const SESSIONS_KEPT = 90 * 86400e3 // after the last use; how long they are valid is for the server to say
const RUNS_KEPT = 1000 // per adapter

export class Store {
  #db
  #cipher
  #statements = new Map()

  /**
   * @param {object} options
   * @param {string} options.file path, or ":memory:"
   * @param {string} options.secretKey CORREL8_SECRET
   * @param {() => number} [options.now]
   */
  constructor({ file, secretKey, now = Date.now }) {
    this.#cipher = createCipher(secretKey)
    this.now = now
    if (file !== ':memory:') {
      fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 })
      fs.closeSync(fs.openSync(file, 'a', 0o600)) // SQLite would create it readable by others
    }
    this.#db = new DatabaseSync(file, { timeout: 10_000 })
    this.#db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA synchronous = NORMAL')
    this.#migrate()
  }

  #migrate() {
    this.#transaction(() => {
      const version = this.#db.prepare('PRAGMA user_version').get().user_version
      if (version >= MIGRATIONS.length) return // newer is fine, see above
      for (const sql of MIGRATIONS.slice(version)) this.#db.exec(sql)
      this.#db.exec(`PRAGMA user_version = ${MIGRATIONS.length}`)
    })
  }

  // IMMEDIATE takes the write lock at once, so what is read inside can't change before the write.
  #transaction(work) {
    this.#db.exec('BEGIN IMMEDIATE')
    try {
      const result = work()
      this.#db.exec('COMMIT')
      return result
    } catch (error) {
      this.#db.exec('ROLLBACK')
      throw error
    }
  }

  #sql(text) {
    if (!this.#statements.has(text)) this.#statements.set(text, this.#db.prepare(text))
    return this.#statements.get(text)
  }

  close() {
    this.#db.close()
  }

  // Settings. The owner is an adapter id, or "@google" for the client id and secret of a provider.

  settings(owner) {
    const values = {}
    for (const row of this.#sql('SELECT name, value, secret FROM settings WHERE owner = ?').all(owner)) {
      values[row.name] = row.secret
        ? this.#cipher.decrypt(row.value, `settings/${owner}/${row.name}`)
        : JSON.parse(row.value)
    }
    return values
  }

  /** Saves the given values and keeps the others. null removes one. The schema tells what is secret. */
  saveSettings(owner, values, schema) {
    this.#transaction(() => {
      for (const [name, value] of Object.entries(values)) {
        if (!schema[name]) throw new Error(`${owner} has no setting "${name}"`)
        if (value === null || value === undefined) {
          this.#sql('DELETE FROM settings WHERE owner = ? AND name = ?').run(owner, name)
          continue
        }
        const secret = schema[name].secret ? 1 : 0
        const stored = secret ? this.#cipher.encrypt(value, `settings/${owner}/${name}`) : JSON.stringify(value)
        this.#sql(`INSERT INTO settings (owner, name, value, secret) VALUES (?, ?, ?, ?)
          ON CONFLICT DO UPDATE SET value = excluded.value, secret = excluded.secret`).run(owner, name, stored, secret)
      }
    })
  }

  // OAuth tokens, one set per provider

  tokens(provider) {
    const row = this.#sql('SELECT value FROM tokens WHERE provider = ?').get(provider)
    return row && this.#cipher.decrypt(row.value, `tokens/${provider}`)
  }

  saveTokens(provider, tokens) {
    this.#sql(`INSERT INTO tokens (provider, value, updated) VALUES (?, ?, ?)
      ON CONFLICT DO UPDATE SET value = excluded.value, updated = excluded.updated`)
      .run(provider, this.#cipher.encrypt(tokens, `tokens/${provider}`), this.now())
  }

  deleteTokens(provider) {
    this.#sql('DELETE FROM tokens WHERE provider = ?').run(provider)
  }

  // Sign-ins that have started but not come back yet

  saveSignin(state, value, ttl) {
    this.#sql('DELETE FROM signins WHERE expires <= ?').run(this.now())
    this.#sql('INSERT INTO signins (state, value, expires) VALUES (?, ?, ?)').run(state, JSON.stringify(value), this.now() + ttl)
  }

  /** Returns a sign-in once, if it hasn't expired. */
  takeSignin(state) {
    const row = this.#sql('DELETE FROM signins WHERE state = ? RETURNING value, expires').get(state)
    return row && row.expires > this.now() ? JSON.parse(row.value) : undefined
  }

  // Progress: how far a stream has been checked, and a small value the adapter keeps for itself

  progress(adapter, stream = '') {
    const row = this.#sql('SELECT cursor, state, attempted FROM progress WHERE adapter = ? AND stream = ?').get(adapter, stream)
    return {
      cursor: row?.cursor === null || row?.cursor === undefined ? undefined : new Date(row.cursor),
      state: row?.state ? JSON.parse(row.state) : undefined,
      attempted: row?.attempted ? new Date(row.attempted) : undefined,
    }
  }

  /** Saves both at once. Leave one out to keep it. */
  saveProgress(adapter, stream, { cursor, state }) {
    this.#sql(`INSERT INTO progress (adapter, stream, cursor, state) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET
      cursor = coalesce(excluded.cursor, cursor), state = coalesce(excluded.state, state)`)
      .run(adapter, stream, cursor ? cursor.getTime() : null, state === undefined ? null : JSON.stringify(state))
  }

  /** Remembers that a stream had its turn, however it went. */
  noteAttempt(adapter, stream) {
    this.#sql(`INSERT INTO progress (adapter, stream, attempted) VALUES (?, ?, ?)
      ON CONFLICT DO UPDATE SET attempted = excluded.attempted`).run(adapter, stream, this.now())
  }

  resetProgress(adapter) {
    this.#sql('DELETE FROM progress WHERE adapter = ?').run(adapter)
  }

  // Schedule and health

  schedule(adapter) {
    const row = this.#sql('SELECT cron, enabled, newest_event FROM adapters WHERE adapter = ?').get(adapter)
    return {
      cron: row?.cron ?? undefined,
      enabled: Boolean(row?.enabled),
      newestEvent: row?.newest_event ? new Date(row.newest_event) : undefined,
    }
  }

  saveSchedule(adapter, { cron, enabled }) {
    this.#sql(`INSERT INTO adapters (adapter, cron, enabled) VALUES (?, ?, ?)
      ON CONFLICT DO UPDATE SET cron = excluded.cron, enabled = excluded.enabled`)
      .run(adapter, cron ?? null, enabled ? 1 : 0)
  }

  /** Remembers the newest event seen. Never goes back. */
  noteEvent(adapter, date) {
    this.#sql(`INSERT INTO adapters (adapter, newest_event) VALUES (?, ?)
      ON CONFLICT DO UPDATE SET newest_event = max(coalesce(newest_event, 0), excluded.newest_event)`)
      .run(adapter, date.getTime())
  }

  // Locks. They expire, so a crashed process doesn't block the adapter for ever.

  /** @returns a lock with renew() and release(). Throws a LockedError if somebody else has it. */
  lock(name, ttl) {
    const token = crypto.randomUUID()
    const taken = this.#transaction(() => {
      this.#sql('DELETE FROM locks WHERE name = ? AND expires <= ?').run(name, this.now())
      return this.#sql('INSERT INTO locks (name, token, expires) VALUES (?, ?, ?) ON CONFLICT DO NOTHING').run(name, token, this.now() + ttl).changes
    })
    if (!taken) throw new LockedError(name)
    return {
      /** False if the lock expired and somebody else took it. */
      renew: () => Boolean(this.#sql('UPDATE locks SET expires = ? WHERE name = ? AND token = ?')
        .run(this.now() + ttl, name, token).changes),
      release: () => { this.#sql('DELETE FROM locks WHERE name = ? AND token = ?').run(name, token) },
    }
  }

  /** Like lock(), but waits for its turn. */
  async waitForLock(name, ttl, { patience = 60_000, signal } = {}) {
    const deadline = Date.now() + patience
    for (;;) {
      try {
        return this.lock(name, ttl)
      } catch (error) {
        if (!(error instanceof LockedError) || Date.now() >= deadline) throw error
      }
      await sleep(100, undefined, { signal })
    }
  }

  isLocked(name) {
    return Boolean(this.#sql('SELECT 1 FROM locks WHERE name = ? AND expires > ?').get(name, this.now()))
  }

  // Run history

  startRun(adapter, trigger) {
    const { lastInsertRowid } = this.#sql(`INSERT INTO runs (adapter, trigger, started, status) VALUES (?, ?, ?, 'running')`)
      .run(adapter, trigger, this.now())
    this.#sql(`DELETE FROM runs WHERE adapter = ? AND id <= (
      SELECT id FROM runs WHERE adapter = ? ORDER BY id DESC LIMIT 1 OFFSET ?)`).run(adapter, adapter, RUNS_KEPT)
    return Number(lastInsertRowid)
  }

  /** retryAt: the source has asked for no requests before this. */
  finishRun(id, { status, indexed = 0, windows = 0, error, retryAt }) {
    this.#sql('UPDATE runs SET finished = ?, status = ?, indexed = ?, windows = ?, error = ?, retry_at = ? WHERE id = ?')
      .run(this.now(), status, indexed, windows, error ?? null, retryAt?.getTime() ?? null, id)
  }

  /** Runs whose process died. Call it while holding the adapter's lock: then none of them can be alive. */
  closeAbandonedRuns(adapter) {
    this.#sql(`UPDATE runs SET finished = ?, status = 'failed', error = 'The process ended before the run did'
      WHERE adapter = ? AND status = 'running'`).run(this.now(), adapter)
  }

  run(id) {
    return toRun(this.#sql('SELECT * FROM runs WHERE id = ?').get(id))
  }

  runs(adapter, limit = 50) {
    return this.#sql('SELECT * FROM runs WHERE adapter = ? ORDER BY id DESC LIMIT ?').all(adapter, limit).map(toRun)
  }

  /** When the adapter first ran, as far as the history goes. */
  firstRun(adapter) {
    const { started } = this.#sql('SELECT min(started) AS started FROM runs WHERE adapter = ?').get(adapter)
    return started ? new Date(started) : undefined
  }

  // Accounts for the web interface

  users() {
    return this.#sql('SELECT id, name, created FROM users ORDER BY name').all().map((row) => ({ ...row }))
  }

  userByName(name) {
    const row = this.#sql('SELECT * FROM users WHERE name = ?').get(name)
    return row && { ...row }
  }

  saveUser({ id = crypto.randomUUID(), name, password }) {
    this.#sql(`INSERT INTO users (id, name, password, created) VALUES (?, ?, ?, ?)
      ON CONFLICT (name) DO UPDATE SET password = excluded.password`).run(id, name, password, this.now())
    return this.userByName(name)
  }

  saveSession(key, user) {
    this.#sql('DELETE FROM sessions WHERE seen < ?').run(this.now() - SESSIONS_KEPT)
    this.#sql('INSERT INTO sessions (key, user, created, seen) VALUES (?, ?, ?, ?)').run(key, user, this.now(), this.now())
  }

  /** The user of a session that was used less than `maxIdle` ms ago. */
  session(key, maxIdle) {
    const row = this.#sql(`SELECT users.id, users.name, sessions.seen FROM sessions JOIN users ON users.id = sessions.user
      WHERE sessions.key = ? AND sessions.seen > ?`).get(key, this.now() - maxIdle)
    if (!row) return undefined
    if (this.now() - row.seen > 3600e3) this.#sql('UPDATE sessions SET seen = ? WHERE key = ?').run(this.now(), key)
    return { id: row.id, name: row.name }
  }

  deleteSession(key) {
    this.#sql('DELETE FROM sessions WHERE key = ?').run(key)
  }

  /** Signs the user out everywhere, except in the session given. */
  deleteSessions(user, except = '') {
    this.#sql('DELETE FROM sessions WHERE user = ? AND key <> ?').run(user, except)
  }
}

function toRun(row) {
  if (!row) return undefined
  const { retry_at: retryAt, ...run } = row
  return {
    ...run,
    started: new Date(row.started),
    finished: row.finished ? new Date(row.finished) : undefined,
    error: row.error ?? undefined,
    retryAt: retryAt ? new Date(retryAt) : undefined,
  }
}
