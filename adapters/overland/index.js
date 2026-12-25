// Overland: a phone app that sends its locations here. https://github.com/aaronpk/Overland-iOS
import { defineAdapter } from 'correl8'
import dayjs from 'dayjs'

const PLACE = { type: 'keyword', geometry: { type: 'keyword', coordinates: 'geo_point' } }

/**
 * One GeoJSON feature. The same id as always: the time in UTC, so that a repeated request changes nothing.
 * Trips, visits and pauses come among the locations, with times in whole seconds. They get their kind added, or
 * one of them and a location of the same second would replace each other.
 */
export function toEvent(location, { current, trip } = {}) {
  const start = dayjs(location.properties.timestamp)
  const { type, action } = location.properties
  return {
    id: [start.toISOString(), type, action].filter(Boolean).join('-'),
    start,
    module: 'locations',
    dataset: 'overland',
    original: location,
    data: { overland: { locations: location, ...(current && { current }), ...(trip && { trip }) } },
  }
}

export default defineAdapter({
  id: 'overland',
  title: 'Overland',
  description: 'Locations from the Overland app on a phone',
  kind: 'receiver',
  indices: {
    overland: {
      overland: {
        locations: {
          ...PLACE,
          properties: {
            timestamp: 'date', altitude: 'float', speed: 'float', horizontal_accuracy: 'float', vertical_accuracy: 'float',
            motion: 'keyword', pauses: 'boolean', activity: 'keyword', desired_accuracy: 'float', deferred: 'long',
            significant_change: 'keyword', locations_in_payload: 'long', battery_state: 'keyword', battery_level: 'float',
            device_id: 'keyword', wifi: 'keyword',
          },
        },
        current: PLACE,
        trip: { distance: 'long', mode: 'keyword', current_location: PLACE, start_location: PLACE, start: 'date' },
      },
    },
  },
  staleAfter: '3d',

  // The app deletes its locations when it gets "ok", and sends them again otherwise. So "ok" may
  // only be said once everything is stored, and never be refused because of one broken location.
  async receive(ctx, { body }) {
    if (!Array.isArray(body?.locations)) return { status: 400, body: { error: 'No locations' } }
    const usable = body.locations.filter((location) => dayjs(location?.properties?.timestamp ?? null).isValid())
    if (usable.length < body.locations.length) {
      ctx.log.warn(`Skipped ${body.locations.length - usable.length} locations without a valid time`)
    }
    await ctx.index('overland', usable.map((location) => toEvent(location, body)))
    return { status: 200, body: { result: 'ok' } }
  },
})
