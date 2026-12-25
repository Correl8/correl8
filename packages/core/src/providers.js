// Services that adapters sign in to. Details checked against the vendors' documentation, 2026-12.

export const PROVIDERS = Object.freeze({
  google: {
    title: 'Google',
    authorizeUrl: 'https://accounts.google.com/o/oauth2/v2/auth',
    tokenUrl: 'https://oauth2.googleapis.com/token',
    // Google sends a refresh token only with offline access, and again only if the user is asked again
    authorizeParams: { access_type: 'offline', prompt: 'consent', include_granted_scopes: 'true' },
  },
  withings: {
    title: 'Withings',
    authorizeUrl: 'https://account.withings.com/oauth2_user/authorize2',
    tokenUrl: 'https://wbsapi.withings.net/v2/oauth2',
    scopeSeparator: ',',
    tokenParams: { action: 'requesttoken' },
    // Withings answers 200 to everything, and the real status is in the body
    readTokens: (answer) => (answer.status === 0 ? { body: answer.body } : { error: `status ${answer.status} ${answer.error ?? ''}`.trim() }),
    isRevoked: (answer) => /refresh_token/i.test(answer.error ?? ''),
    refuses: (status, body) => status === 401 || body?.status === 401,
  },
})
