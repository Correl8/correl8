// RescueTime: time spent per activity, in 5-minute rows. https://www.rescuetime.com/anapi/setup/documentation
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'

const API = 'https://www.rescuetime.com/anapi/data'
const PRODUCTIVITY = {
  '-2': 'Very distracting', '-1': 'Distracting', 0: 'Neutral', 1: 'Productive', 2: 'Very productive',
}

/** A row is [local time, seconds, people, activity, category, productivity]. */
export function toEvent(row) {
  const [time, seconds, people, activity, category, productivity] = row
  const start = dayjs(time)
  return {
    id: `${time}-${activity}`,
    start,
    end: start.add(seconds, 's'),
    dataset: 'rescuetime.anapi',
    original: row,
    data: {
      rescuetime: {
        spent: seconds, people, activity, category,
        productivity: { id: productivity, description: PRODUCTIVITY[productivity] },
      },
    },
  }
}

export default defineAdapter({
  id: 'rescuetime',
  title: 'RescueTime',
  description: 'Time spent in applications and on web sites',
  settings: {
    key: {
      label: 'API key', secret: true, required: true,
      help: 'Create one at https://www.rescuetime.com/anapi/manage',
    },
  },
  indices: {
    rescuetime: {
      rescuetime: {
        spent: 'integer', people: 'integer', activity: 'keyword', category: 'keyword',
        productivity: { id: 'integer', description: 'keyword' },
      },
    },
  },
  // Computers that were offline send their data later. RescueTime refuses more than 30 days from the first
  // day to the last, overlap included.
  window: { size: '25d', overlap: '2d', start: '30d' },
  schedule: '*/30 * * * *',
  staleAfter: '4d',

  async import(ctx) {
    const answer = await ctx.json(`${API}?${new URLSearchParams({
      key: ctx.settings.key, format: 'json',
      op: 'select', pv: 'interval', rs: 'minute',
      restrict_begin: dayjs(ctx.from).format('YYYY-MM-DD'),
      restrict_end: dayjs(ctx.to).format('YYYY-MM-DD'),
    })}`)
    // a wrong key gives status 200 and an explanation
    if (!Array.isArray(answer?.rows)) throw new Error(`RescueTime: ${answer?.messages ?? answer?.error ?? 'no rows in the answer'}`)
    await ctx.index('rescuetime', answer.rows.map(toEvent))
  },
})
