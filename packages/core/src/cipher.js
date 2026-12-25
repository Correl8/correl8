// Authenticated encryption for secrets at rest (AES-256-GCM), as in ctrldash.
import crypto from 'node:crypto'

const SHORTEST_KEY = 32

export class CipherError extends Error {
  constructor(message, options) {
    super(message, options)
    this.name = 'CipherError'
  }
}

/** @param {string} secretKey CORREL8_SECRET */
export function createCipher(secretKey) {
  if (typeof secretKey !== 'string' || secretKey.length < SHORTEST_KEY) {
    throw new CipherError(`CORREL8_SECRET must have at least ${SHORTEST_KEY} characters. Create one with: openssl rand -base64 48`)
  }
  const key = crypto.createHash('sha256').update(secretKey).digest()

  return {
    // `context` ties a value to its place, so that a row can't be copied to another adapter
    encrypt(value, context = '') {
      const iv = crypto.randomBytes(12)
      const cipher = crypto.createCipheriv('aes-256-gcm', key, iv)
      cipher.setAAD(Buffer.from(context))
      const data = Buffer.concat([cipher.update(JSON.stringify(value), 'utf8'), cipher.final()])
      return ['v1', iv, cipher.getAuthTag(), data].map((p) => (Buffer.isBuffer(p) ? p.toString('base64') : p)).join(':')
    },
    decrypt(blob, context = '') {
      const [version, iv, tag, data] = String(blob).split(':')
      if (version !== 'v1') throw new CipherError('Unknown format of a stored secret')
      try {
        const decipher = crypto.createDecipheriv('aes-256-gcm', key, Buffer.from(iv, 'base64'))
        decipher.setAAD(Buffer.from(context))
        decipher.setAuthTag(Buffer.from(tag, 'base64'))
        const text = Buffer.concat([decipher.update(Buffer.from(data, 'base64')), decipher.final()])
        return JSON.parse(text.toString('utf8'))
      } catch (error) {
        throw new CipherError("Can't read a stored secret. Is CORREL8_SECRET the one it was saved with?", { cause: error })
      }
    },
  }
}
