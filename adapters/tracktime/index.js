// TrackTime: a time use diary. An entry says what was done, where and with whom, and is stored as
// one document for every 5 minutes.
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'
import { activity, company, place } from './hetus.js'

const MINUTES = 5
const ACTIVITY = { id: 'long', name: 'keyword', category: 'keyword' }

/**
 * The id is the time when the slice ends, in ms: it has always been so. The last slice is 5 minutes
 * long too, even if the entry ends before that.
 */
export function* toEvents(entry) {
  const hetus = {
    activity: { main: activity(entry.mainaction), side: activity(entry.sideaction) },
    with_whom: company(entry.with),
    location: place(entry.location),
    use_computer: Boolean(entry.usecomputer),
  }
  const last = dayjs(entry.endtime)
  for (let start = dayjs(entry.starttime); start.isBefore(last);) {
    const end = start.add(MINUTES, 'minute')
    yield { id: end.valueOf(), start, end, dataset: 'tracktime.hetus', original: entry, data: { hetus } }
    start = end
  }
}

export default defineAdapter({
  id: 'tracktime',
  title: 'TrackTime',
  description: 'A diary of time use: activities, places and company',
  settings: {
    url: {
      type: 'url', label: 'TrackTime address', secret: true, required: true,
      help: 'The address that gives the entries as JSON. If it needs a login: https://user:password@…',
    },
  },
  indices: {
    tracktime: {
      hetus: {
        activity: { main: ACTIVITY, side: ACTIVITY },
        with_whom: { id: 'long', name: 'keyword' },
        location: { id: 'long', name: 'keyword' },
        use_computer: 'boolean',
      },
    },
  },
  // entries are often corrected afterwards
  window: { size: '60d', overlap: '14d', start: '2014-01-01' },
  schedule: '*/30 * * * *',

  async import(ctx) {
    const { url } = ctx.settings
    const entries = await ctx.json(`${url}${url.includes('?') ? '&' : '?'}${new URLSearchParams({
      starttime: Math.floor(ctx.from / 1000),
      endtime: Math.ceil(ctx.to / 1000),
    })}`) ?? []
    if (!Array.isArray(entries)) throw new Error('TrackTime: no list of entries in the answer')
    // Backwards, because if entries overlap, the earlier one has always won. What an entry covered before it was
    // corrected has to go. Not on the first day: it can belong to an entry that began before the period.
    await ctx.replaceAll('tracktime', entries.toReversed().flatMap((entry) => [...toEvents(entry)]), {
      gte: dayjs(ctx.from).add(1, 'day').toISOString(), lt: ctx.to.toISOString(),
    })
  },
})
