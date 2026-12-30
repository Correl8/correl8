// Last.fm: tracks listened to. https://www.last.fm/api/show/user.getRecentTracks
import crypto from 'node:crypto'
import { BusyError, defineAdapter, HttpError } from 'correl8'
import dayjs from 'dayjs'

const API = 'https://ws.audioscrobbler.com/2.0/'
const PER_PAGE = 200 // the most it gives
const TEMPORARY = new Set([11, 16]) // offline, try again
const TOO_MANY = 29
const LONGEST_ID = 512 // bytes, in Elasticsearch

/**
 * The id has the #text of the artist. The extended form of the answer has a name instead, which gives
 * "undefined" in the id. That is kept: a nicer id would store the same track twice.
 */
export function toEvent(track) {
  const { uts } = track.date
  let id = `${uts}${track.artist['#text']}${track.name}`
  if (Buffer.byteLength(id) > LONGEST_ID) id = `${uts}-${crypto.createHash('sha256').update(id).digest('hex')}`
  return {
    id,
    start: dayjs(uts * 1000),
    original: track,
    data: { ...track, timestamp: uts * 1000 },
  }
}

export default defineAdapter({
  id: 'lastfm',
  title: 'Last.fm',
  description: 'Music listened to',
  settings: {
    clientId: {
      label: 'API key', secret: true, required: true,
      help: 'Create one at https://www.last.fm/api/account/create',
    },
    username: { label: 'Username', required: true },
  },
  indices: {
    'lastfm-recent': {
      timestamp: 'date',
      name: 'keyword',
      artist: { '#text': 'keyword', name: 'keyword' },
      album: { '#text': 'keyword' },
    },
  },
  // Last.fm accepts what a player sends up to two weeks late. It began in 2002.
  window: { size: '90d', overlap: '14d', start: '2002-01-01' },
  // documents from before have no @timestamp
  resume: () => ({ index: 'lastfm-recent', field: 'timestamp' }),
  schedule: '50 * * * *',
  timeout: '15m',

  async import(ctx) {
    let pages = 1
    for (let page = 1; page <= pages; page++) {
      const { recenttracks } = await call(ctx, {
        method: 'user.getrecenttracks',
        user: ctx.settings.username,
        from: Math.floor(ctx.from / 1000) - 1, // it gives what is after this
        to: Math.ceil(ctx.to / 1000),
        limit: PER_PAGE,
        // Written like this from the beginning. The answer is stored as it is, so don't change what is asked.
        extended: true,
        page,
      })
      if (!recenttracks) throw new Error('Last.fm: no tracks in the answer')
      pages = Number(recenttracks['@attr']?.totalPages) || 1
      const tracks = [recenttracks.track ?? []].flat() // a single one comes without a list
      // The one that is playing now has no date. It comes again when it has been listened to.
      await ctx.index('lastfm-recent', tracks.filter((track) => track.date?.uts).map(toEvent))
    }
  },
})

async function call(ctx, query) {
  const url = `${API}?${new URLSearchParams({ ...query, api_key: ctx.settings.clientId, format: 'json' })}`
  // Errors are explained in the answer, whose status may be anything, also 200.
  const answer = await ctx.json(url).catch((error) => {
    const explained = error instanceof HttpError && parse(error.body)
    if (explained?.error) return explained
    throw error
  })
  if (Number(answer?.error) === TOO_MANY) throw new BusyError(`Last.fm: ${answer.message} (error ${TOO_MANY})`)
  if (answer?.error) {
    const later = TEMPORARY.has(Number(answer.error)) ? ', will go on next time' : ''
    throw new Error(`Last.fm: ${answer.message} (error ${answer.error})${later}`)
  }
  return answer ?? {}
}

function parse(text) {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}
