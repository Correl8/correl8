// What Oura has, and where it is stored. Index "oura-daily-activity" and field "dailyActivity" come from
// the name of the endpoint, daily_activity.

const READINESS = {
  activity_balance: 'integer', body_temperature: 'integer', hrv_balance: 'integer', previous_day_activity: 'integer',
  previous_night: 'integer', recovery_index: 'integer', resting_heart_rate: 'integer', sleep_balance: 'integer',
  sleep_regularity: 'integer',
}

/**
 * The endpoints. Those with the most data are last, so that a first import of many years doesn't keep
 * the others waiting. `lookBack`: how many days earlier to look for things that get their end later.
 */
export const ENDPOINTS = {
  daily_readiness: {
    fields: {
      id: 'keyword', day: 'keyword', timestamp: 'date', score: 'integer', contributors: READINESS,
      temperature_deviation: 'float', temperature_trend_deviation: 'float',
    },
  },
  daily_sleep: {
    fields: {
      id: 'keyword', day: 'keyword', timestamp: 'date', score: 'integer',
      contributors: {
        deep_sleep: 'integer', efficiency: 'integer', latency: 'integer', rem_sleep: 'integer', restfulness: 'integer',
        timing: 'integer', total_sleep: 'integer',
      },
    },
  },
  daily_spo2: {
    fields: {
      id: 'keyword', day: 'keyword', spo2_percentage: { average: 'float' }, breathing_disturbance_index: 'integer',
    },
  },
  daily_stress: {
    fields: {
      id: 'keyword', day: 'keyword', stress_high: 'integer', recovery_high: 'integer', day_summary: 'keyword',
    },
  },
  sleep_time: {
    fields: {
      id: 'keyword', day: 'keyword', recommendation: 'keyword', status: 'keyword',
      optimal_bedtime: { day_tz: 'integer', end_offset: 'integer', start_offset: 'integer' },
    },
  },
  enhanced_tag: {
    lookBack: 90,
    fields: {
      id: 'keyword', tag_type_code: 'keyword', custom_name: 'keyword', comment: 'keyword',
      start_time: 'date', end_time: 'date', start_day: 'keyword', end_day: 'keyword',
    },
  },
  // replaced by enhanced_tag, but still there
  tag: { fields: { id: 'keyword', day: 'keyword', text: 'keyword', timestamp: 'date', tags: 'keyword' } },
  rest_mode_period: {
    lookBack: 90,
    fields: {
      id: 'keyword', start_day: 'keyword', start_time: 'date', end_day: 'keyword', end_time: 'date',
      episodes: { tags: 'keyword', timestamp: 'date' },
    },
  },
  session: {
    fields: {
      id: 'keyword', day: 'keyword', start_datetime: 'date', end_datetime: 'date', type: 'keyword', mood: 'keyword',
    },
  },
  workout: {
    fields: {
      id: 'keyword', day: 'keyword', start_datetime: 'date', end_datetime: 'date', activity: 'keyword',
      calories: 'float', distance: 'float', intensity: 'keyword', label: 'keyword', source: 'keyword',
    },
  },
  heartrate: { fields: { bpm: 'integer', source: 'keyword', timestamp: 'date', timestamp_unix: 'date' } },
  sleep: {
    fields: {
      id: 'keyword', day: 'keyword', bedtime_start: 'date', bedtime_end: 'date', type: 'keyword', period: 'integer',
      average_breath: 'float', average_heart_rate: 'float', average_hrv: 'float', lowest_heart_rate: 'integer',
      awake_time: 'integer', deep_sleep_duration: 'integer', light_sleep_duration: 'integer',
      rem_sleep_duration: 'integer', total_sleep_duration: 'integer', time_in_bed: 'integer',
      efficiency: 'integer', latency: 'integer', restless_periods: 'integer', low_battery_alert: 'boolean',
      readiness: {
        contributors: READINESS, score: 'integer', temperature_deviation: 'float', temperature_trend_deviation: 'float',
      },
      readiness_score_delta: 'integer', sleep_score_delta: 'integer', sleep_algorithm_version: 'keyword',
      sleep_analysis_reason: 'keyword', sleep_phase_30_sec: 'keyword', app_sleep_phase_5_min: 'keyword',
    },
  },
  daily_activity: {
    fields: {
      id: 'keyword', day: 'keyword', timestamp: 'date', score: 'integer',
      active_calories: 'integer', total_calories: 'integer', target_calories: 'integer', average_met_minutes: 'float',
      contributors: {
        meet_daily_targets: 'integer', move_every_hour: 'integer', recovery_time: 'integer', stay_active: 'integer',
        training_frequency: 'integer', training_volume: 'integer',
      },
      steps: 'integer', equivalent_walking_distance: 'integer', target_meters: 'integer', meters_to_target: 'integer',
      high_activity_met_minutes: 'integer', high_activity_time: 'integer',
      medium_activity_met_minutes: 'integer', medium_activity_time: 'integer',
      low_activity_met_minutes: 'integer', low_activity_time: 'integer',
      sedentary_met_minutes: 'integer', sedentary_time: 'integer',
      resting_time: 'integer', non_wear_time: 'integer', inactivity_alerts: 'integer',
    },
  },
}

const ACTIVITY_CLASSES = ['non-wear', 'rest', 'inactive', 'low activity', 'medium activity', 'high activity']
const MOVEMENTS = ['', 'no motion', 'restless', 'tossing and turning', 'active']
const SLEEP_PHASES = ['', 'deep', 'light', 'REM', 'awake']

const STATE = { id: 'long', name: 'keyword' }
const named = (names) => (value) => ({ id: Number(value), name: names[value] })
const average = (name, index) => ({
  index, fields: { [name]: { average: 'float' } }, data: (value) => ({ [name]: { average: value } }),
})

/**
 * Series inside the records, which get a document for each value. Some are strings of digits, one for
 * every so many seconds from the start of the record; the others say themselves when and how often.
 */
export const SERIES = {
  met: average('met', 'oura-activity-met'),
  heart_rate: average('heart_rate', 'oura-hr'),
  heart_rate_variability: average('heart_rate_variability', 'oura-heart-rate-variability'),
  hrv: average('hrv', 'oura-hrv'),
  motion_count: {
    index: 'oura-motion-count',
    fields: { activity: { motion_count: 'float' } },
    data: (value) => ({ activity: { motion_count: value } }),
    stays: true, // in the session, where it has been so far
  },
  class_5_min: {
    index: 'oura-activity-class',
    every: 300,
    dataset: 'oura.activity.class',
    fields: { activity: { class: STATE } },
    data: (value) => ({ activity: { class: named(ACTIVITY_CLASSES)(value) } }),
  },
  movement_30_sec: {
    index: 'oura-movement-type',
    every: 30,
    dataset: 'oura.sleep.movement',
    fields: { sleep: { movement: STATE } },
    data: (value) => ({ sleep: { movement: named(MOVEMENTS)(value) } }),
  },
  sleep_phase_5_min: {
    index: 'oura-sleep-phase',
    every: 300,
    dataset: 'oura.sleep.phase',
    fields: { sleep: { phase: STATE } },
    data: (value) => ({ sleep: { phase: named(SLEEP_PHASES)(value) } }),
  },
}
