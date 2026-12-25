// Names of what Withings measures.

/** Measure types. The names are field names in the index, so they can't be changed. Others are stored as "type_<n>". */
export const MEASURES = {
  1: 'Weight', // kg
  4: 'Height', // m
  5: 'Fat Free Mass', // kg
  6: 'Fat Ratio', // %
  8: 'Fat Mass Weight', // kg
  9: 'Diastolic Blood Pressure', // mmHg
  10: 'Systolic Blood Pressure', // mmHg
  11: 'Heart Pulse', // bpm
  12: 'Room Temperature', // °C
  54: 'SP02', // %
  71: 'Body Temperature', // °C
  73: 'Skin Temperature', // °C
  76: 'Muscle Mass', // kg
  77: 'Hydration', // kg
  88: 'Bone Mass', // kg
  91: 'Pulse Wave Velocity', // m/s
  123: 'VO2 Max', // ml/min/kg
  155: 'Vascular Age',
  168: 'Extracellular Water', // kg
  169: 'Intracellular Water', // kg
  170: 'Visceral Fat',
  226: 'Basal Metabolic Rate',
  227: 'Metabolic Age',
}

export const STATES = { 0: 'awake', 1: 'light', 2: 'deep', 3: 'REM', 4: 'manual', 5: 'unspecified', 15: 'out of bed' }

/** Values measured during the night: name in the API and in the index, and name in event.dataset. */
export const SERIES = {
  hr: 'hr',
  rr: 'rr',
  snoring: 'snoring',
  sdnn_1: 'sdnn1',
  rmssd: 'rmssd',
  mvt_score: 'movementScore',
  chest_movement_rate: 'chestMovementRate',
  withings_index: 'withingsIndex',
  breathing_sounds: 'breathingSounds',
}

export const NIGHT_FIELDS = {
  breath: 'float', // before 2025, rr was stored under this name
  hr: 'float', rr: 'float', snoring: 'float', sdnn_1: 'float', rmssd: 'float', mvt_score: 'integer',
  chest_movement_rate: 'float', withings_index: 'float', breathing_sounds: 'float',
}

export const SUMMARY_FIELDS = [
  'breathing_disturbances_intensity', 'wakeupduration', 'lightsleepduration', 'deepsleepduration', 'remsleepduration',
  'durationtosleep', 'durationtowakeup', 'wakeupcount', 'hr_average', 'hr_max', 'hr_min', 'rr_average', 'rr_max', 'rr_min',
  'sleep_score', 'snoring', 'snoringepisodecount', 'out_of_bed_count', 'nb_rem_episodes', 'sleep_efficiency',
  'sleep_latency', 'total_sleep_time', 'total_timeinbed', 'wakeup_latency', 'waso',
]
