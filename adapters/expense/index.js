// Expenses from a personal web page that answers with JSON: a list of days, each a list of expenses.
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'

const REDIRECTS = 5
const day = (date) => dayjs(date).format('D.M.YYYY')

/**
 * @param {object} row
 * @param {number} [number] 2 for the second expense of the same type on the same day, and so on
 */
export function toEvent(row, number = 1) {
  const id = `${row.date}-${row.t}`
  return {
    id: number > 1 ? `${id}-${number}` : id,
    start: row.date,
    slice: false,
    original: row,
    // The date as it came, like in all documents so far: Elasticsearch takes it as midnight UTC, dayjs as local.
    event: { start: row.date },
    data: {
      '@timestamp': row.date,
      expense: {
        category: { id: row.c, name: row.category },
        type: { id: row.t, name: row.type },
        cost: row.cost,
        desc: row.desc,
      },
    },
  }
}

/** All expenses of an answer. Those of the same type on the same day are numbered, so that none replaces another. */
export function toEvents(days) {
  const count = {}
  return days.flat().map((row) => {
    const { id } = toEvent(row)
    count[id] = (count[id] ?? 0) + 1
    return toEvent(row, count[id])
  })
}

export default defineAdapter({
  id: 'expense',
  title: 'Expenses',
  description: 'Daily expenses by type',
  settings: {
    url: {
      type: 'url', label: 'Address of the expenses', secret: true, required: true,
      help: 'With everything the page needs to know who you are. The dates are added to it.',
    },
  },
  indices: {
    expense: {
      expense: {
        category: { id: 'long', name: 'keyword' },
        type: { id: 'float', name: 'keyword' },
        cost: 'float',
        desc: 'keyword',
      },
    },
  },
  // expenses are often written down, or corrected, days later
  window: { size: '365d', overlap: '30d', start: '30d' },
  schedule: '20 * * * *',
  staleAfter: '30d',

  async import(ctx) {
    const { url } = ctx.settings
    const dates = { from: day(ctx.from) }
    // Without an end, expenses that are dated ahead come too.
    if (!dayjs(ctx.to).isSame(ctx.now(), 'day')) dates.to = day(ctx.to)
    const days = await getJson(ctx, `${url}${url.includes('?') ? '&' : '?'}${new URLSearchParams(dates)}`) ?? []
    if (!Array.isArray(days)) throw new Error('Expenses: no list of days in the answer')
    // What was deleted, or got another type, has to go. Not on the last day: the dates are in UTC (see
    // toEvent), so the next day could begin before it ends.
    await ctx.replaceAll('expense', toEvents(days), {
      gte: dayjs(ctx.from).format('YYYY-MM-DD'),
      ...(dates.to && { lt: dayjs(ctx.to).format('YYYY-MM-DD') }),
    })
  },
})

/**
 * The page answers with a cookie and a redirect, and wants to see the cookie at the new address. fetch
 * would follow the redirect without it. The cookie goes only to the site that gave it, as in a browser.
 * No error may contain the address, or anything of the answer.
 */
async function getJson(ctx, url) {
  let cookie
  for (let i = 0; i <= REDIRECTS; i++) {
    const response = await ctx.fetch(url, { redirect: 'manual', headers: cookie ? { cookie } : {} })
    const location = response.headers.get('location')
    if (response.status >= 300 && response.status < 400 && location) {
      await response.body?.cancel()
      cookie = response.headers.getSetCookie().at(-1)?.split(';')[0] ?? cookie
      const next = new URL(location, url)
      if (next.origin !== new URL(url).origin) cookie = undefined
      url = next.href
      continue
    }
    if (!response.ok) throw new Error(`Expenses: the page answered with status ${response.status}`)
    const text = await response.text()
    if (!text) throw new Error('Expenses: the page gave an empty answer') // without expenses it gives an empty list
    try {
      return JSON.parse(text)
    } catch {
      throw new Error('Expenses: the page didn\'t answer with JSON. Is the address still right?')
    }
  }
  throw new Error('Expenses: too many redirects')
}
