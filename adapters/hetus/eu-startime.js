const JSONstat = require('jsonstat-toolkit')

const options = { weekday: 'long', month: 'long' };
const dateTimeFormat = new Intl.DateTimeFormat('en-US', options);

var cats = {
  'AC0A': 'Personal care',
  'AC02': 'Personal care',
  'AC1_2_TR': 'Employment',
  'AC3_TR': 'Household and family care',
  'AC4-8A': 'Social life and entertainment',
  'AC82': 'Mass media',
  'AC9E': 'Travel by purpose',
  'NSP': 'Unspecified'
};

const sex = {
  F: 'Female',
  M: 'Male'
}

var adapter = {};

adapter.sensorName = 'hetus-startime';

adapter.types = [
  {
    name: 'hetus-startime',
    fields: {
      "@timestamp": "date",
      "ecs": {
        "version": "keyword"
      },
      "event": {
        "created": "date",
        "dataset": "keyword",
        "duration": "long",
        "end": "date",
        "module": "keyword",
        "original": "keyword",
        "start": "date",
      },
      "date_details": {
        "year": "long",
        "month": {
          "number": "long",
          "name": "keyword"
        },
        "day_of_month": "long",
        "day_of_week": {
          "number": "long",
          "name": "keyword"
          }
      },
      "time_slice": {
        "id": "long",
        "name": "keyword",
        "start_hour": "long"
      },
      "hetus": {
        "geo": 'keyword',
        "sex": 'keyword',
        "activity": {
          "main": {
            "category": "keyword"
          },
        },
        "description": "keyword",
      },
    }
  }
]

adapter.promptProps = {
  properties: {
    url: {
      description: 'URL'.magenta
    }
  }
}

adapter.storeConfig = async (c8, result) => {
  // console.log(result)
  await c8.config(result)
  console.log('Configuration stored.')
}

function jsonFilter(d, i) {
  if (d.acl00 != 'TOTAL' && d.startime != 'TOTAL' && d.sex != 'T') {
    return d;
  }
}
  
adapter.importData = async (c8, conf, opts) => {
  // url could be conf.url
  const url = 'https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/tus_00startime?format=JSON&compressed=false'
  const data = await JSONstat(url)
  const ds = data.Dataset(0)
  const table = ds.toTable({ type : "arrobj" , content : "id" }, jsonFilter)
  // console.table(table)
  let startime = ""
  for (const row of table) {
    if (!row.value) continue
    const bulk = []
    const hmin = row.startime.substring(1, 5)
    const h = parseInt(hmin.substring(0, 2)) || 0
    const m = parseInt(hmin.substring(2, 4)) || 0
    const seconds = 600
    const perc = parseFloat(row.value)
    const label = ds.Dimension("acl00").Category(row.acl00).label
    const desc = `${label} - ${perc}%`

    if (startime != row.startime) {
      startime = row.startime
      console.log(startime)
    }
      
    let ct = new Date(row.time, 0, 1, h, m, 0)
    while (ct.getFullYear() == row.time) {
      const st = new Date(ct.getTime())
      const et = new Date(st.getTime() + seconds * 1000)
      const parts = dateTimeFormat.formatToParts(st);
      const localized = {}
      for (let i=0; i<parts.length; i++) {
        localized[parts[i].type] = parts[i].value
      }
      const idTime = h + m/60
      const time_slice = {
        id: Math.round((idTime + (idTime >= 4 ? -4 : 20)) * 12),
        name: [h, m.toString().padStart(2, '0')].join(':'),
        start_hour: h
      }
      const id = [st.getTime(), row.geo, row.sex, row.acl00].join('-')
      const values = {
        '@timestamp': st.toISOString(),
        'event': {
          'created': new Date(),
          'duration': seconds * 1E9,
          'end': et.toISOString(),
          'module': adapter.types[0].name,
          'original': JSON.stringify(row),
          'start': st.toISOString(),
        },
        'date_details': {
          'year': st.getFullYear(),
          'month': {
            'number': st.getMonth() + 1,
            'name': localized.month,
          },
          'day_of_month': st.getDate(),
          'day_of_week': {
            'number': st.getDay() || 7,
            'name': localized.weekday
          }
        },
        'time_slice': time_slice,
        'hetus': {
          'geo': row.geo,
          'sex': sex[row.sex],
          'activity': {
            'main': {
              'category': cats[row.acl00],
            },
          },
          'description': desc,
        }
      }
      bulk.push({index: {_index: c8._index, _id: id}})
      bulk.push(values)
      // creating new day object on purpose as old is used in previous values
      ct = new Date(ct.getFullYear(), ct.getMonth(), ct.getDate()+1, h, m, 0)
    }
    if (bulk.length) {
      // console.log(JSON.stringify(bulk, null, 1))
      const result = await c8.bulk(bulk)
      if (result.errors) {
        var messages = [];
        for (var i=0; i<result.items.length; i++) {
          if (result.items[i].index.error) {
            messages.push(i + ': ' + result.items[i].index.error.reason)
          }
        }
        throw new Error(messages.length + ' errors in bulk insert:\n ' + messages.join('\n '))
      }
    }
    // console.log(JSON.stringify(row))
    // console.log(row.startime, row.sex, row.acl00, row.geo, row.time)
  }

  return `Indexed ${table.lenght} rows.`
}

module.exports = adapter;
