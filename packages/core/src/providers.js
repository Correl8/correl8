// Services that adapters sign in to. Details checked against the vendors' documentation, 2026-12.
//
// One with `key` has no sign-in: the user copies a key from it, and the key is changed into access tokens.

export const PROVIDERS = Object.freeze({
  google: {
    title: 'Google',
    authorizeUrl: 'https://accounts.google.com/o/oauth2/v2/auth',
    tokenUrl: 'https://oauth2.googleapis.com/token',
    // Google sends a refresh token only with offline access, and again only if the user is asked again
    authorizeParams: { access_type: 'offline', prompt: 'consent', include_granted_scopes: 'true' },
    // Google answers 403 to too many requests as well as to missing permissions. The reason tells which.
    busy: (status, body) => status === 403 && [body?.error?.errors, body?.error?.details].flat()
      .some((detail) => /rate_?limit|daily_?limit|quota/i.test(detail?.reason)),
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
    busy: (status, body) => body?.status === 601,
  },
  netatmo: {
    title: 'Netatmo',
    authorizeUrl: 'https://api.netatmo.com/oauth2/authorize',
    tokenUrl: 'https://api.netatmo.com/oauth2/token',
    // 2: invalid access token, 3: expired. Both come with status 401 or 403.
    refuses: (status, body) => [401, 403].includes(status) && [2, 3].includes(body?.error?.code),
    isRevoked: (answer) => answer.error?.code === 30,
  },
  oura: {
    title: 'Oura',
    authorizeUrl: 'https://cloud.ouraring.com/oauth/authorize',
    tokenUrl: 'https://api.ouraring.com/oauth/token',
    isRevoked: (answer) => /already used or revoked/i.test(JSON.stringify(answer)),
  },
  // https://developer.garmin.com/gc-developer-program/personal/personal-faq/
  garmin: {
    title: 'Garmin',
    tokenUrl: 'https://personal.connectapi.garmin.com/personalapitoken-service/personal-api/personal-api-key/token',
    key: {
      help: 'Create one at https://connect.garmin.com/app/settings/personalApiToken. Garmin shows it only once, and it expires after a year at most.',
      authorization: (key) => `ApiKey ${key}`,
    },
  },
})
