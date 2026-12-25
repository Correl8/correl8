// Google Calendar: the events of all calendars in the account's list.
// https://developers.google.com/workspace/calendar/api/guides/sync
//
// Google tells what has changed since the last time (a "sync token"), so events that are added late,
// moved, edited or deleted end up right.
import { defineAdapter, HttpError } from 'correl8'
import dayjs from 'dayjs'

const API = 'https://www.googleapis.com/calendar/v3'
const DAYS_AHEAD = 366 // repeating events without an end would go on for years
const LOOK_AHEAD_EVERY = 7 // days

const PERSON = { id: 'keyword', email: 'keyword', displayName: 'keyword', self: 'boolean' }
const TIME = { date: 'date', dateTime: 'date', timeZone: 'keyword' }
const FIELDS = {
  kind: 'keyword', etag: 'keyword', id: 'keyword', status: 'keyword', htmlLink: 'keyword',
  created: 'date', updated: 'date', summary: 'keyword', description: 'text', location: 'keyword', colorId: 'keyword',
  creator: PERSON, organizer: PERSON, start: TIME, end: TIME, endTimeUnspecified: 'boolean',
  recurrence: 'keyword', recurringEventId: 'keyword', originalStartTime: TIME,
  transparency: 'keyword', visibility: 'keyword', iCalUID: 'keyword', sequence: 'integer', eventType: 'keyword',
  attendees: {
    ...PERSON, organizer: 'boolean', resource: 'boolean', optional: 'boolean',
    responseStatus: 'keyword', comment: 'keyword', additionalGuests: 'integer',
  },
  attendeesOmitted: 'boolean', hangoutLink: 'keyword',
  anyoneCanAddSelf: 'boolean', guestsCanInviteOthers: 'boolean', guestsCanModify: 'boolean',
  guestsCanSeeOtherGuests: 'boolean', privateCopy: 'boolean', locked: 'boolean',
  reminders: { useDefault: 'boolean', overrides: { method: 'keyword', minutes: 'integer' } },
  source: { url: 'keyword', title: 'keyword' },
  attachments: { fileUrl: 'keyword', title: 'keyword', mimeType: 'keyword', iconLink: 'keyword', fileId: 'keyword' },
}

/** @param {object} event from the API. @param {{key: string, title: string}} calendar */
export function toEvent(event, calendar) {
  const start = dayjs(event.start.dateTime ?? event.start.date)
  const end = dayjs(event.end.dateTime ?? event.end.date)
  // Google gives the year 0 when it doesn't know
  const created = dayjs(event.created ?? null)
  const known = Object.fromEntries(Object.entries(event).filter(([name]) => name in FIELDS))
  return {
    id: event.htmlLink, // the only identifier that is unique over all calendars
    start,
    end,
    created: created.isValid() && created.year() > 1970 ? created : undefined,
    module: calendar.title,
    dataset: 'google.calendar',
    original: event,
    data: {
      calendarevent: {
        ...known,
        calendar: calendar.title,
        calendarId: calendar.key,
        analyzedSummary: event.summary,
        durationSeconds: end.diff(start, 'second'),
      },
    },
  }
}

export default defineAdapter({
  id: 'googlecalendar',
  title: 'Google Calendar',
  description: 'Events from all your calendars, up to a year ahead',
  connection: { provider: 'google', scopes: ['https://www.googleapis.com/auth/calendar.readonly'] },
  indices: {
    'googlecalendar-event': {
      calendarevent: {
        ...FIELDS, calendar: 'keyword', calendarId: 'keyword', analyzedSummary: 'text', durationSeconds: 'long',
      },
    },
  },
  schedule: '15 * * * *',
  staleAfter: '14d',

  async streams(ctx) {
    const calendars = []
    await eachPage(ctx, `${API}/users/me/calendarList`, { maxResults: 250 }, (page) => {
      calendars.push(...page.items.map((c) => ({ key: c.id, title: c.summary })))
    })
    return calendars
  },

  async import(ctx) {
    const until = dayjs(ctx.to).add(DAYS_AHEAD, 'day')
    const state = ctx.state.get() ?? {}
    let last
    try {
      last = await importEvents(ctx, { syncToken: state.syncToken }, until)
    } catch (error) {
      if (!(error instanceof HttpError)) throw error
      if (error.status === 404) { // some subscribed calendars are listed but can't be read
        ctx.log.info(`${ctx.stream.title}: can't be read, skipped`)
        return
      }
      if (error.status !== 410 || !state.syncToken) throw error
      ctx.log.info(`${ctx.stream.title}: Google has forgotten what was read, reading everything`)
      state.syncToken = undefined
      last = await importEvents(ctx, {}, until)
    }

    // A yearly event that was too far away last time hasn't changed since, so Google doesn't mention it.
    let { horizon } = state
    if (!state.syncToken) {
      horizon = until
    } else if (until.diff(horizon, 'day') >= LOOK_AHEAD_EVERY) {
      await importEvents(ctx, { timeMin: dayjs(horizon).toISOString(), timeMax: until.toISOString() }, until)
      horizon = until
    }
    ctx.state.set({ syncToken: last.nextSyncToken, horizon: dayjs(horizon).toISOString() })
  },
})

async function importEvents(ctx, query, until) {
  const url = `${API}/calendars/${encodeURIComponent(ctx.stream.key)}/events`
  return eachPage(ctx, url, { singleEvents: true, maxResults: 2500, ...query }, async (page) => {
    const gone = page.items.filter((event) => event.status === 'cancelled').map((event) => event.id)
    const events = page.items.filter((event) => event.status !== 'cancelled' && event.eventType !== 'birthday')
      .map((event) => toEvent(event, ctx.stream))
      .filter((event) => event.start.isBefore(until))
    if (gone.length) {
      await ctx.remove('googlecalendar-event', { 'calendarevent.id': gone, 'calendarevent.calendarId': ctx.stream.key })
    }
    await ctx.index('googlecalendar-event', events)
  })
}

/** Calls `use` for each page, and returns the last one. */
async function eachPage(ctx, url, query, use) {
  let page
  do {
    const params = Object.entries({ ...query, pageToken: page?.nextPageToken }).filter(([, value]) => value !== undefined)
    page = await ctx.api(`${url}?${new URLSearchParams(params)}`)
    await use({ items: [], ...page })
  } while (page.nextPageToken)
  return page
}
