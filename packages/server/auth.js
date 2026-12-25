// Accounts and sessions of the web interface. Accounts are made on the command line, never on the web.
import crypto from 'node:crypto'
import { promisify } from 'node:util'

const DAY = 86400e3
const IDLE_LIMIT = 90 * DAY
const COOKIE_DAYS = 400 // the longest a browser keeps one; the idle limit is watched here
const FAILURES = 10
const FAILURE_PERIOD = 15 * 60e3
export const SHORTEST_PASSWORD = 12
export const LONGEST_PASSWORD = 200 // normalizing a very long one could keep everybody else waiting for minutes
const CHECKS_AT_ONCE = 2 // of the four threads that also read files
const CHECKS_WAITING = 20
const SCRYPT = { N: 16384, r: 8, p: 5 } // OWASP's choice for 16 MB of memory

const sha256 = (value) => crypto.createHash('sha256').update(value).digest('hex')
const formatHash = ({ N, r, p }, salt, hash) => ['scrypt', N, r, p, salt.toString('base64'), hash.toString('base64')].join('$')
// A name that doesn't exist is checked against this, so that it takes as long as a wrong password.
const NOBODY = formatHash(SCRYPT, crypto.randomBytes(16), crypto.randomBytes(64))

// Takes a good part of a second, in another thread.
// The same letter can be typed as one character or two (ä, or a and dots), depending on the keyboard.
const scryptAsync = promisify(crypto.scrypt)
function scrypt(password, salt, length, options) {
  if (password.length > LONGEST_PASSWORD) throw new RangeError('The password is too long')
  return scryptAsync(password.normalize('NFC'), salt, length, options)
}

/** @returns {Promise<string>} */
export async function hashPassword(password) {
  const salt = crypto.randomBytes(16)
  return formatHash(SCRYPT, salt, await scrypt(password, salt, 64, SCRYPT))
}

/** @returns {Promise<boolean>} */
export async function verifyPassword(password, stored) {
  const [scheme, N, r, p, salt, hash] = String(stored ?? '').split('$')
  if (scheme !== 'scrypt' || !salt || !hash) return false
  const expected = Buffer.from(hash, 'base64')
  const actual = await scrypt(password, Buffer.from(salt, 'base64'), expected.length, { N: Number(N), r: Number(r), p: Number(p) })
  return crypto.timingSafeEqual(actual, expected)
}

/**
 * @param {object} options
 * @param {import('correl8').Store} options.store
 * @param {string} options.url public address of the web interface
 * @param {() => number} [options.now]
 */
export function createAuth({ store, url, now = Date.now }) {
  const secure = new URL(url).protocol === 'https:'
  // A cookie with this prefix can't be set by another site of the same domain
  const cookie = secure ? '__Host-correl8' : 'correl8'
  const failures = createLimiter({ limit: FAILURES, period: FAILURE_PERIOD, now })
  const queue = createQueue({ atOnce: CHECKS_AT_ONCE, waiting: CHECKS_WAITING })

  const setCookie = (res, value, days) => res.append('Set-Cookie', [
    `${cookie}=${value}`, 'Path=/', 'HttpOnly', 'SameSite=Lax', `Max-Age=${days * 86400}`, ...(secure ? ['Secure'] : []),
  ].join('; '))

  /** Runs a password check unless there have been too many wrong ones. Answers itself if it fails. */
  async function checkPassword(req, res, { name, password, stored, refuse }) {
    const address = network(req.ip)
    // The name comes from outside and can be of any length
    const keys = [`address ${address}`, `name ${sha256(name.toLowerCase())} ${address}`]
    if (keys.some(failures.isFull)) {
      res.status(429).json({ error: 'Too many attempts. Try again in 15 minutes.' })
      return false
    }
    if (queue.isFull()) {
      res.status(503).json({ error: 'Too many people are signing in. Try again in a moment.' })
      return false
    }
    // Counted before the check: a hundred guesses at the same moment are still a hundred
    const [forgive] = keys.map(failures.add)
    if (!await queue.add(() => verifyPassword(password, stored))) {
      refuse()
      return false
    }
    // Only this attempt of the address: somebody with an account could otherwise go on guessing the
    // password of another
    forgive()
    failures.clear(keys[1])
    return true
  }

  return {
    /** Sets req.user and req.sessionKey if there is a valid session. */
    readSession(req, res, next) {
      const token = readCookie(req.headers.cookie, cookie)
      if (token) {
        const key = sha256(token)
        req.user = store.session(key, IDLE_LIMIT)
        if (req.user) req.sessionKey = key
        else store.deleteSession(key) // too old
      }
      next()
    },

    requireUser(req, res, next) {
      if (req.user) return next()
      res.status(401).json({ error: 'Sign in first' })
    },

    // A browser asks for permission before it sends this header to another site, and never gets it here.
    requireHeader(req, res, next) {
      if (req.method === 'GET' || req.method === 'HEAD' || req.get('x-correl8') === '1') return next()
      res.status(403).json({ error: 'The header X-Correl8 is missing' })
    },

    session(req, res) {
      res.json({
        user: req.user ? { name: req.user.name } : null,
        setupNeeded: !store.users().length,
        timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      })
    },

    async login(req, res) {
      const { name, password } = req.body ?? {}
      if (typeof name !== 'string' || typeof password !== 'string') {
        return res.status(400).json({ error: 'Give a name and a password' })
      }
      if (Math.max(name.length, password.length) > LONGEST_PASSWORD) return res.status(400).json({ error: 'That is too long' })
      const user = store.userByName(name.trim())
      const passed = await checkPassword(req, res, {
        name: name.trim(), password, stored: user?.password ?? NOBODY,
        refuse: () => res.status(401).json({ error: 'Wrong name or password' }),
      })
      if (!passed) return
      if (req.sessionKey) store.deleteSession(req.sessionKey)
      const token = crypto.randomBytes(32).toString('base64url')
      store.saveSession(sha256(token), user.id)
      setCookie(res, token, COOKIE_DAYS)
      res.json({ user: { name: user.name } })
    },

    logout(req, res) {
      store.deleteSession(req.sessionKey)
      setCookie(res, '', 0)
      res.json({ ok: true })
    },

    async changePassword(req, res) {
      const { current, password } = req.body ?? {}
      const refuse = (field, message) => res.status(400).json({ error: message, fields: { [field]: message } })
      if (typeof current !== 'string') return refuse('current', 'Give your current password')
      if (current.length > LONGEST_PASSWORD) return refuse('current', 'This is not your current password')
      if (typeof password !== 'string' || password.length < SHORTEST_PASSWORD) {
        return refuse('password', `Use at least ${SHORTEST_PASSWORD} characters`)
      }
      if (password.length > LONGEST_PASSWORD) return refuse('password', `Use at most ${LONGEST_PASSWORD} characters`)
      const { name } = req.user
      const passed = await checkPassword(req, res, {
        name, password: current, stored: store.userByName(name).password,
        refuse: () => refuse('current', 'This is not your current password'),
      })
      if (!passed) return
      store.saveUser({ name, password: await hashPassword(password) })
      store.deleteSessions(req.user.id, req.sessionKey)
      res.json({ ok: true })
    },
  }
}

function readCookie(header, name) {
  for (const part of (header ?? '').split(';')) {
    const [key, value] = part.trim().split('=')
    if (key === name && /^[\w-]{43}$/.test(value ?? '')) return value
  }
  return undefined
}

/** Counts events by key, and forgets them after a while. */
function createLimiter({ limit, period, now }) {
  const times = new Map()
  let swept = now()
  const recent = (key) => (times.get(key) ?? []).filter((time) => now() - time < period)
  return {
    isFull: (key) => recent(key).length >= limit,
    /** Returns a function that takes it back. */
    add: (key) => {
      if (now() - swept > period) {
        for (const old of times.keys()) if (!recent(old).length) times.delete(old)
        swept = now()
      }
      const time = now()
      times.set(key, [...recent(key), time])
      return () => {
        const left = recent(key)
        if (left.includes(time)) times.set(key, left.toSpliced(left.indexOf(time), 1))
      }
    },
    clear: (key) => times.delete(key),
  }
}

/** Lets only a few jobs run at once. The others wait in order. */
function createQueue({ atOnce, waiting }) {
  const queue = []
  let running = 0
  return {
    isFull: () => queue.length >= waiting,
    async add(job) {
      if (running >= atOnce) await new Promise((resolve) => { queue.push(resolve) })
      else running += 1
      try {
        return await job()
      } finally {
        const next = queue.shift()
        if (next) next() // takes over the place
        else running -= 1
      }
    },
  }
}

/** The address, or for IPv6 the /64 network: one customer has all the addresses of it. */
function network(ip = '') {
  const v4 = /\d+\.\d+\.\d+\.\d+$/.exec(ip)
  if (v4) return v4[0]
  return [...ip.split('::')[0].split(':'), 0, 0, 0].slice(0, 4).join(':')
}
