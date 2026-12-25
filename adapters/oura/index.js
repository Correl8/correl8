const oura = require('oura'),
  dayjs = require('dayjs'),
  express = require('express'),
  url = require('url'),
  dayOfYear = require('dayjs/plugin/dayOfYear'),
  weekOfYear = require('dayjs/plugin/weekOfYear')
const { v4: uuidv4 } = require('uuid');
dayjs.extend(dayOfYear)
dayjs.extend(weekOfYear)

// proxy forward redirectUri to http://localhost:{authPort}
const redirectUri = 'https://correl8.me/authcallback';
const authPort = 4343;

const MAX_DAYS = 28;
const MS_IN_DAY = 24 * 60 * 60 * 1000;
const dateFormat = 'YYYY-MM-DD'

const sleepStates = [
  '',
  'deep',
  'light',
  'REM',
  'awake'
];

const activityClasses = [
  'non-wear',
  'rest',
  'inactive',
  'low activity',
  'medium activity',
  'high activity'
]

const movementClasses = [
  '',
  'no motion',
  'restless',
  'tossing and turning',
  'active'
]

const fieldsTemplate = {
  "@timestamp": "date",
  "ecs": {
    "version": 'keyword'
  },
  "event": {
    "created": "date",
    "dataset": "keyword",
    "duration": "long",
    "end": "date",
    "kind": "keyword",
    "module": "keyword",
    "original": "keyword",
    "start": "date",
    "timezone": "keyword"
  },
  "date_details": {
    "year": 'long',
    "month": {
      "number": 'long',
      "name": 'keyword',
    },
    "week_number": 'long',
    "day_of_year": 'long',
    "day_of_month": 'long',
    "day_of_week": {
      "number": 'long',
      "name": 'keyword',
    }
  },
  "time_slice": {
    "id": "long",
    "name": "keyword",
    "start_hour": "long"
  }
}

const endpoints = {}
endpoints['oura-daily-activity'] = {
  'dailyActivity': {
    "id": "keyword",
    "score": "integer",
    "active_calories": "integer",
    "average_met_minutes": "float",
    "contributors": {
      "meet_daily_targets": "integer",
      "move_every_hour": "integer",
      "recovery_time": "integer",
      "stay_active": "integer",
      "training_frequency": "integer",
      "training_volume": "integer"
    },
    "equivalent_walking_distance": "integer",
    "high_activity_met_minutes": "integer",
    "high_activity_time": "integer",
    "inactivity_alerts": "integer",
    "low_activity_met_minutes": "integer",
    "low_activity_time": "integer",
    "medium_activity_met_minutes": "integer",
    "medium_activity_time": "integer",
    "meters_to_target": "integer",
    "non_wear_time": "integer",
    "resting_time": "integer",
    "sedentary_met_minutes": "integer",
    "sedentary_time": "integer",
    "steps": "integer",
    "target_calories": "integer",
    "target_meters": "integer",
    "total_calories": "integer",
    "day": "keyword",
    "timestamp": "date"
  }
}
endpoints['oura-daily-readiness'] = {
  dailyReadiness: {
    "id": "keyword",
    "contributors": {
      "activity_balance": "integer",
      "body_temperature": "integer",
      "hrv_balance": "integer",
      "previous_day_activity": "integer",
      "previous_night": "integer",
      "recovery_index": "integer",
      "resting_heart_rate": "integer",
      "sleep_balance": "integer"
    },
    "day": "keyword",
    "score": "integer",
    "temperature_deviation": "float",
    "temperature_trend_deviation": "float",
    "timestamp": "date"
  }
}
endpoints['oura-daily-sleep'] = {
  dailySleep: {
    "id": "keyword",
    "contributors": {
      "deep_sleep": "integer",
      "efficiency": "integer",
      "latency": "integer",
      "rem_sleep": "integer",
      "restfulness": "integer",
      "timing": "integer",
      "total_sleep": "integer",

    },
    "day": "keyword",
    "score": "integer",
    "timestamp": "date"
  }
}
endpoints['oura-daily-spo2'] = {
  dailySpo2: {
    "id": "keyword",
    "day": "keyword",
    "spo2_percentage": {
      "average": "float"
    },
  }
}
endpoints['oura-daily-stress'] = {
  dailyStress: {
    "id": "keyword",
    "day": "keyword",
    "stress_high": "integer",
    "recovery_high": "integer",
    "day_summary": "keyword",
  }
}
endpoints['oura-enhanced-tag'] = {
  enhancedTag: {
    "id": "keyword",
    "tag_type_code": "keyword",
    "start_time": "date",
    "end_time": "date",
    "start_day": "keyword",
    "end_day": "keyword",
    "comment": "keyword",
  }
}
endpoints['oura-heartrate'] = {
  heartrate: {
    "bpm": "integer",
    "source": "keyword",
    "timestamp": "date",
  }
}
endpoints['oura-rest-mode-period'] = {
  restModePeriod: {
    "id": "keyword",
    "end_day": "keyword",
    "end_time": "date",
    "episodes": {
      "tags": "keyword",
      "timestamp": "date",
    },
    "start_day": "keyword",
    "start_time": "date",
  }
}
endpoints['oura-session'] = {
  session: {
    "id": "keyword",
    "day": "keyword",
    "start_datetime": "date",
    "end_datetime": "date",
    "type": "keyword",
    "mood": "keyword",
  }
}
endpoints['oura-sleep'] = {
  sleep: {
    "id": "keyword",
    "average_breath": "float",
    "average_heart_rate": "float",
    "average_hrv": "float",
    "awake_time": "integer",
    "bedtime_end": "date",
    "bedtime_start": "date",
    "day": "keyword",
    "deep_sleep_duration": "integer",
    "efficiency": "integer",
    "latency": "integer",
    "light_sleep_duration": "integer",
    "low_battery_alert": "boolean",
    "lowest_heart_rate": "integer",
    "period": "integer",
    "readiness": {
      "contributors": {
        "activity_balance": "integer",
        "body_temperature": "integer",
        "hrv_balance": "integer",
        "previous_day_activity": "integer",
        "previous_night": "integer",
        "recovery_index": "integer",
        "resting_heart_rate": "integer",
        "sleep_balance": "integer"
      },
      "score": "integer",
      "temperature_deviation": "float",
      "temperature_trend_deviation": "float"
    },
    "readiness_score_delta": "integer",
    "rem_sleep_duration": "integer",
    "restless_periods": "integer",
    "sleep_score_delta": "integer",
    "sleep_algorithm_version": "keyword",
    "time_in_bed": "integer",
    "total_sleep_duration": "integer",
    "type": "keyword",
  }
}
endpoints['oura-sleep-time'] = {
  sleepTime: {
    "id": "keyword",
    "day": "keyword",
    "optimal_datetime": {
      "day_tz": "integer",
      "end_offset": "integer",
      "start_offset": "integer",
    },
    "recommendation": "keyword",
    "status": "keyword"
  }
}
endpoints['oura-tag'] = {
  tag: {
    "id": "keyword",
    "day": "keyword",
    "text": "keyword",
    "timestamp": "date",
    "tags": "keyword"
  }
}

const splitFields = {
  'class_5_min': {
    'oura-activity-class': {
      "activity": {
        "class": {
          "id": "long",
          "name": "keyword"  
        }
      }
    }
  },
  'met': {
    'oura-activity-met': {
      "activity": {
        "met": {
          "average": "float"
        }
      }
    }
  },
  'heart_rate': {
    'oura-hr': {
      "heart_rate": {
        "average": "float"
      }
    }
  },
  'heart_rate_variability': {
    'oura-heart-rate-variability': {
      "heart_rate_variability": {
        "average": "float"
      }
    }
  },
  'hrv': {
    'oura-hrv': {
      "hrv": {
        "average": "float"
      }
    }
  },
  'motion_count': {
    'oura-motion-count': {
      "activity": {
        "motion_count": "float"
      }
    }
  },
  'movement_30_sec': {
    'oura-movement-type': {
      "sleep": {
        "movement": {
          "id": "long",
          "name": "keyword"
        }
      }
    }
  },
  'sleep_phase_5_min': {
    'oura-sleep-phase': {
      "sleep": {
        "phase": { 
          "id": "long",
          "name": "keyword"
        }
      }
    }
  }
}


const adapter = {};

adapter.sensorName = 'oura';

adapter.types = []
for (const index in endpoints) {
  adapter.types.push({
    name: index,
    fields: Object.assign(
      {},
      fieldsTemplate,
      endpoints[index]
    )
  })
}
for (const key in splitFields) {
  const index = Object.keys(splitFields[key])[0]
  const mapping = {
    name: index,
    fields: Object.assign(
      {},
      fieldsTemplate,
      splitFields[key][index]
    )
  }
  mapping.fields.event.sequence = 'long'
  adapter.types.push(mapping)
}
// console.log(JSON.stringify(adapter.types, null, 1))

adapter.promptProps = {
  properties: {
    client_id: {
      description: 'Enter your ŌURA client ID'.magenta
    },
    client_secret: {
      description: 'Enter your ŌURA client secret'.magenta
    },
    redirect_uri: {
      description: 'Enter your redirect URL'.magenta,
      default: redirectUri
    },
  }
};

adapter.storeConfig = async function(c8, result) {
  let conf = result;

  try {
    await c8.config(conf);
    const defaultUrl = url.parse(conf.redirect_uri);
    const express = require('express');
    const app = express();
    const state = uuidv4();
    
    const options = {
      clientId: conf.client_id,
      clientSecret: conf.client_secret,
      redirectUri: conf.redirect_uri,
      state: state
    };
    const authClient = oura.Auth(options);
    const authUri = authClient.code.getUri();
    const server = app.listen(authPort, function () {
      console.log("Please, go to \n" + authUri)
    });
    
    app.get(defaultUrl.pathname, async function (req, res) {
      const auth = await authClient.code.getToken(req.originalUrl);
      const refreshed = await auth.refresh();
      Object.assign(conf, refreshed.data);
      server.close();
      await c8.config(conf);
      res.send('Access token saved.');
      console.log('Configuration stored.');
      c8.release();
      process.exit();
    });
  }
  catch (error) {
    console.error(error);
  }
};

adapter.importData = async function(c8, conf, opts) {
  const options = {
    clientId: conf.client_id,
    clientSecret: conf.client_secret,
    redirectUri: conf.redirect_uri
  };
  const token = conf.access_token;
  const authClient = oura.Auth(options);
  const auth = authClient.createToken(conf.access_token, conf.refresh_token);
  let refreshed = await auth.refresh();
  Object.assign(conf, refreshed.data);
  await c8.config(conf);
  const client = new oura.Client(conf.access_token);

  const messages = []
  for (index in endpoints) {
    if (index == 'oura-rest-mode-period') { continue }
    const endpoint = Object.keys(endpoints[index])[0]
    if (client[endpoint]) {
      try {
        const response = await c8.type(index).search({
          _source: ['@timestamp'],
          size: 1,
          sort: [{'@timestamp': 'desc'}],
        });
        const resp = c8.trimResults(response);
        let lastDate = dayjs();
        let firstDate = lastDate.subtract(MAX_DAYS, 'd');
        if (opts.lastDate) {
          lastDate = dayjs(opts.lastDate)
        }
        if (opts.firstDate) {
          firstDate = dayjs(opts.firstDate);
        }
        else if (resp && resp["@timestamp"]) {
          firstDate = dayjs(resp["@timestamp"]).add(1, 'ms');
          console.log(`Setting first time for ${index} to ${firstDate.format(dateFormat)}`);
        }
        if (lastDate.diff(firstDate, 'd') > MAX_DAYS) {
          lastDate = firstDate.add(MAX_DAYS, 'd');
          console.log(`Setting last time for ${index} to ${lastDate.format(dateFormat)} (max ${MAX_DAYS} days)`);
        }
        if (endpoint == 'dailySpo2') {
          continue
        }
        let results
        if (endpoint == 'heartrate') {
          results = await client[endpoint](firstDate.toISOString(), lastDate.add(1, 'd').toISOString())
        }
        else {
          results = await client[endpoint](firstDate.format(dateFormat), lastDate.format(dateFormat));
        }
        const obj = results.data;
        const bulk = [];
        for (let i=0; i<obj.length; i++) {
          const item = obj[i];
          let ts, start, end, useSlice = true
          if (index == 'oura-heartrate') {
            start = dayjs(item.timestamp);
            end = useSlice = false
          }
          else if (item.bedtime_start) {
            start = dayjs(item.bedtime_start);
            end = dayjs(item.bedtime_end);
          }
          else if (item.start_datetime) {
            start = dayjs(item.start_datetime);
            end = dayjs(item.end_datetime);
          }
          else if (item.start_time) {
            start = dayjs(item.start_time);
            if (item.end_time) {
              end = dayjs(item.end_time);
            }
          }
          else if (item.day && item.timestamp) {
            start = dayjs(item.timestamp);
            end = dayjs(start).add(1, 'days').subtract(1, 'seconds');
          }
          else if (item.day) {
            start = dayjs(item.day);
            end = useSlice = false
          }
          else if (item.timestamp) {
            start = dayjs(item.timestamp);
            end = false
          }
          const data = ecsMeta(start, end, useSlice, 'oura', `oura.${endpoint.toLowerCase()}`, item)
          if (item['met']) {
            const key = 'met'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseInterval(c8, endpoint, key, item[key], splitIndex, bulk)
            delete item[key]
          }
          if (item['class_5_min']) {
            const key = 'class_5_min'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseActivityClass(c8, item[key], start, splitIndex, bulk)
            delete item[key]
          }
          if (item['heart_rate']) {
            const key = 'heart_rate'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseInterval(c8, endpoint, key, item[key], splitIndex, bulk)
            delete item[key]
          }
          if (item['heart_rate_variability']) {
            const key = 'heart_rate-variability'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseInterval(c8, endpoint, key, item[key], splitIndex, bulk)
            delete item[key]
          }
          if (item['hrv']) {
            const key = 'hrv'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseInterval(c8, endpoint, key, item[key], splitIndex, bulk)
            delete item[key]
          }
          if (item['movement_30_sec']) {
            const key = 'movement_30_sec'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseMovement(c8, item[key], start, splitIndex, bulk)
            delete item[key]
          }
          if (item['sleep_phase_5_min']) {
            const key = 'sleep_phase_5_min'
            const splitIndex = Object.keys(splitFields[key])[0]
            parseSleep(c8, item[key], start, splitIndex, bulk)
            delete item[key]
          }
          data[endpoint] = item
          bulk.push({index: {_index: c8.type(index)._index, _id: start.valueOf()}});
          bulk.push(data);
          // console.log(JSON.stringify(bulk, null, 1))
        }
        if (bulk.length > 0) {
          const result = await c8.bulk(bulk)
          const count = result.items.length
          if (result.errors) {
            const m = []
            for (let i=0; i<count; i++) {
              if (result.items[i].index.error) {
                m.push(i + ': ' + result.items[i].index.error.reason)
              }
            }
            throw new Error(`${m.length} errors in insert:\n ${m.join('\n')}`)
          }
          messages.push(`Indexed ${count} ${endpoint} documents in ${result.took} ms.`)
        }
      }
      catch (error) {
        throw new Error(error.name + ': ' + error.message);
      }
    }
    else {
      console.warn(`Unknown endpoint ${endpoint}`)
    }
  }
  return '\n' + messages.join('\n')
}

function parseInterval(c8, endpoint, key, object, index, bulk) {
  let start = dayjs(object.timestamp)
  let i = 0
  for (const item of object.items) {
    let end = start.add(object.interval, 's')
    const data = ecsMeta(start, end, true, 'oura', `oura.${endpoint.toLowerCase()}.${key}`, item)
    data.event.kind = 'metric'
    data.event.sequence = i++
    data[key] = {
      "average": item
    }
    bulk.push({index: {_index: c8.type(index)._index, _id: start.valueOf()}});
    bulk.push(data);
    start = end
  }
}

function parseActivityClass(c8, values, ts, index, bulk) {
  let start = dayjs(ts.valueOf())
  let i = 0
  for (const item of values.split('')) {
    let end = start.add(5, 'm')
    const data = ecsMeta(start, end, true, 'oura', 'oura.activity.class', item)
    data.event.kind = 'state'
    data.event.sequence = i++
    data.activity = {
      class: {
        id: item,
        name: activityClasses[item]  
      }
    }
    bulk.push({index: {_index: c8.type(index)._index, _id: start.valueOf()}});
    bulk.push(data);
    start = end
  }
}

function parseMovement(c8, values, ts, index, bulk) {
  let start = dayjs(ts.valueOf())
  let i = 0
  for (const item of values.split('')) {
    let end = start.add(30, 's')
    const data = ecsMeta(start, end, true, 'oura', 'oura.sleep.movement', item)
    data.event.kind = 'state'
    data.event.sequence = i++
    data.sleep = {
      movement: {
        id: item,
        name: movementClasses[item]
      }
    }
    bulk.push({index: {_index: c8.type(index)._index, _id: start.valueOf()}});
    bulk.push(data);
    start = end
  }
}

function parseSleep(c8, values, ts, index, bulk) {
  let start = dayjs(ts.valueOf())
  let i = 0
  for (const item of values.split('')) {
    let end = start.add(5, 'm')
    const data = ecsMeta(start, end, true, 'oura', 'oura.sleep.phase', item)
    data.event.kind = 'state'
    data.event.sequence = i++
    data.sleep = {
      phase: {
        id: item,
        name: sleepStates[item]
      }
    }
    bulk.push({index: {_index: c8.type(index)._index, _id: start.valueOf()}});
    bulk.push(data);
    start = end
  }
}

function ecsMeta(start, end, useSlice, module, dataset, original) {
  const data = {
    "@timestamp": start.format(),
    "ecs": {
      "version": "1.6.0"
    },
    "event": {
      "created": start.format(),
      "dataset": dataset,
      "ingested": new Date(),
      "kind": "event",
      "module": module,
      "original": JSON.stringify(original),
      "start": start.format(),
      "timezone": start.format('Z')
    },
    "date_details": {
      "year": start.format('YYYY'),
      "month": {
        "number": start.format('M'),
        "name": start.format('MMMM'),
      },
      "week_number": start.week(),
      "day_of_year": start.dayOfYear(),
      "day_of_month": start.format('D'),
      "day_of_week": {
        "number": start.format('d'),
        "name": start.format('dddd'),
      }
    },
  }
  if (end) {
    data.event.end = end.format()
    data.event.duration = end.diff(start) * 1E6 // dayjs diff is milliseconds, want nanos
  }
  if (useSlice) {
    const startHour = start.format('H')
    const startMinute = start.format('m')
    const idTime = parseInt(startHour) + parseInt(startMinute)/60
    data.time_slice = {
      "id": Math.round((idTime + (idTime>=4 ?-4 :20)) * 12),
      "name": [startHour, startMinute.padStart(2, '0')].join(':'),
      "start_hour": startHour    
    }
  }
  return data
}

module.exports = adapter;
