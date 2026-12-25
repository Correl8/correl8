const express = require('express');
const bodyParser = require('body-parser');
const dayjs = require('dayjs')
const duration = require('dayjs/plugin/duration')
dayjs.extend(duration)
const weekOfYear = require('dayjs/plugin/weekOfYear')
dayjs.extend(weekOfYear)

const PORT = 6837
const MAX_BULK_SIZE = 100
const OVERLAND_OK_RESULT = {result: "ok"}

const adapter = {}
adapter.sensorName = 'overland'
adapter.types = [
  {
    name: adapter.sensorName,
    fields: {
      "@timestamp": "date",
      "ecs": {
        "version": "keyword"
      },
      "event": {
        "created": "date",
        "dataset": "keyword",
        "ingested": "date",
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
        "start_hour": 'integer',
        "id": 'integer',
        "name": 'keyword',
      },
      "overland": {
        "locations": {
          "type": "keyword",
          "geometry": {
            "type": "keyword",
            "coordinates": "geo_point",
          },
          "properties": {
            "timestamp": "date",
            "altitude": "float",
            "speed": "float",
            "horizontal_accuracy": "float",
            "vertical_accuracy": "float",
            "motion": "keyword",
            "pauses": "boolean",
            "activity": "keyword",
            "desired_accuracy": "float",
            "deferred": "long",
            "significant_change": "keyword",
            "locations_in_payload": "long",
            "battery_state": "keyword",
            "battery_level": "float",
            "device_id": "keyword",
            "wifi": "keyword"
          }
        },
        "current": {
          "type": "keyword",
          "geometry": {
            "type": "keyword",
            "coordinates": "geo_point",
          }
        },
        "trip": {
          "distance": "long",
          "mode": "keyword",
          "current_location": {
            "type": "keyword",
            "geometry": {
              "type": "keyword",
              "coordinates": "geo_point",
            }
          },
          "start_location": {
            "type": "keyword",
            "geometry": {
              "type": "keyword",
              "coordinates": "geo_point",
            }
          },
          "start": "date"
        }
      }
    }
  }
]

adapter.promptProps = {
  properties: {
  }
}

adapter.storeConfig = async (c8, result) => {
  await c8.config(result)
  console.log('Configuration stored.')
  c8.release()
}

adapter.importData = async (c8, conf, opts) => {
  const app = express()
  app.use(express.json({limit: '50mb'}))
  app.use(express.urlencoded({limit: '50mb'}))
  // const jsonParser = bodyParser.json()

  let now = new Date()
  let data = {
    "@timestamp": now,
    "ecs": {
      "version": "1.0.1"
    },
    "event": {
      "created": now,
      "dataset": adapter.sensorName,
      "ingested": now,
      "module": "locations",
      "original": "",
      "start": now,
    },
    "date_details": {
    },
    "time_slice": {
    }
  }

  let totalCount = 0
  
  app.post('/', async (req, res) => {
    let object = req.query
    for (var prop in req.body) {
      object[prop] = req.body[prop]
    }
    if (!object && !object.locations) {
      console.warn('No locations in request!')
      console.log(JSON.stringify(object, null, 1))
      res.status(500).json(messages)
      return false
    }
    let bulk = []
    const messages = [];
    for (const item of object.locations) {
      const itemData = Object.assign({}, data)
      const t = dayjs(item.properties.timestamp)
      itemData['@timestamp'] = t.valueOf()
      itemData.event.original = JSON.stringify(item)
      itemData.event.start = t.valueOf()
      itemData.event.ingested = new Date()
      itemData.date_details = {
        "year": t.format('YYYY'),
        "month": {
          "number": t.format('M'),
          "name": t.format('MMMM'),
        },
        "week_number": t.week(),
        "day_of_year": t.format('DDD'),
        "day_of_month": t.format('D'),
        "day_of_week": {
          "number": t.format('d'),
          "name": t.format('dddd'),
        }
      }
      const startHour = t.format('H')
      const startMinute = t.format('m')
      itemData.time_slice.name = [startHour, startMinute].join(':')
      if (startMinute == 5) {
        itemData.time_slice.name = [startHour, '0' + startMinute].join(':')
      }
      else if (startMinute == 0) {
        itemData.time_slice.name += '0'
      }
      const idTime = parseInt(startHour) + parseInt(startMinute)/60
      itemData.time_slice.id = Math.round((idTime + (idTime>=4 ?-4 :20)) * 12)
      itemData['@timestamp'] = t.format()
      itemData.event.start = t.format()
      itemData.time_slice.start_hour = startHour
      
      itemData.overland = { locations: item }
      if (object.current) {
        itemData.overland.current = object.current
      }
      if (object.trip) {
        itemData.overland.trip = object.trip
      }
      bulk.push({index: {_index: c8._index, _id: t}})
      bulk.push(itemData)
      if (bulk.length * 2 > MAX_BULK_SIZE) {
        const count = await index(c8, bulk, messages)
        totalCount += count
      }
    }
    const count = await index(c8, bulk, messages)
    if (messages.length) {
      console.warn(messages);
      res.status(500).json(messages)
      throw new Error(join('\n', messages))
    }
    totalCount += count
    console.log(`Inserted ${count} locations. Total ${totalCount}`)
    res.json(OVERLAND_OK_RESULT)
  })
  const server = app.listen(PORT, () => {
    console.log(`Listening to ${PORT}`)
  });
  return "Starting server..."
}

async function index(c8, bulk, messages) {
  // console.log(JSON.stringify(bulk, null, 1))
  const result = await c8.bulk(bulk)
  const count = result.items.length
  if (result.errors) {
    for (let i=0; i<count; i++) {
      if (result.items[i].index.error) {
        messages.push(i + ': ' + result.items[i].index.error.reason)
      }
    }
  }
  return count
}

module.exports = adapter
