// const zlib = require('node:zlib');
// const { gunzip } = require('node:zlib');
// const { Readable } = require("node:stream")
// const fs = require('node:fs');
// const {parse} = require('csv-parse');
const JSONstat = require('jsonstat-toolkit')

var acts = {
  "01": "Sleep",
  "02": "Eating",
  "03": "Other personal care",
  "11": "Main job and second job",
  "12": "Activities related to employment",
  "21": "School and university",
  "22": "Free time study",
  "30": "Unspecified household and family care",
  "31": "Food management",
  "32": "Household upkeep",
  "33": "Care for textiles",
  "34": "Gardening and pet care",
  "35": "Construction and repairs",
  "36": "Shopping and services",
  "37": "Household management",
  "38": "Childcare",
  "39": "Help to an adult household member",
  "41": "Organisational work",
  "42": "Informal help to other households",
  "43": "Participatory and religious activities",
  "51": "Social life",
  "52": "Entertainment and culture",
  "53": "Resting - time out",
  "61": "Physical excercise",
  "62": "Productive excercise",
  "63": "Sports related activities",
  "71": "Arts and hobbies",
  "72": "Computing",
  "73": "Games",
  "81": "Reading",
  "82": "TV, video and DVD",
  "83": "Radio and recordings",
  "91": "Travel to/from work",
  "92": "Travel related to study",
  "93": "Travel r. to shopping, services, childcare &c.",
  "94": "Travel related to voluntary work and meetings",
  "95": "Travel related to social life",
  "96": "Travel related to other leisure",
  "98": "Travel related to changing locality",
  "90": "Other or unspecified travel purpose",
  "99": "Other unspecified time use",
};
var parents = {};
for (var i in acts) {
  let n = parseInt(i);
  if (i < 10) {
    parents[i] = "Personal care";
  }
  else if (i < 20) {
    parents[i] = "Employment";
  }
  else if (i < 30) {
    parents[i] = "Study";
  }
  else if (i < 40) {
    parents[i] = "Household and family care";
  }
  else if (i < 50) {
    parents[i] = "Voluntary work and meetings"; 
  }
  else if (i < 60) {
    parents[i] = "Social life and entertainment"; 
  }
  else if (i < 70) {
    parents[i] = "Sports and outdoor activities"; 
  }
  else if (i < 80) {
    parents[i] = "Hobbies"; 
  }
  else if (i < 90) {
    parents[i] = "Mass media"; 
  }
  else if (i < 99) {
    parents[i] = "Travel by purpose"; 
  }
  else {
    parents[i] = "Unspecified";
  }
}

var locs = {
  '10': 'Unspecified',
  '11': 'Home',
  '12': 'Second home',
  '13': 'Workplace/school',
  '14': 'Other\'s home',
  '15': 'Restaurant',
  '16': 'Shop, market',
  '17': 'Hotel, camping',
  '19': 'Other',
  '20': 'Unspecified',
  '21': 'Walking, waiting',
  '22': 'Bicycle',
  '23': 'Motorbike',
  '24': 'Car',
  '29': 'Other private',
  '31': 'Public transport'
};

var withValues = ['', 'alone', 'partner', 'parent', 'kids', 'family', 'others'];


const householdTypes = {

  'CPL_CH6': 'Person in a couple with youngest child less than 6 years old',
  'CPL_CH7-17': 'Person in a couple with youngest child between 7 and 17 years old',
  'CPL45_NCH': 'Person less than 45 years old, in a couple, with no children younger than 18 years old',
  'CPL45-64_NCH': 'Person from 45 to 64 years old, in a couple, with no children younger than 18 years old',
  'P45-64OTH_NCH': 'Person from 45 to 64 years old, living in another household arrangement with no children younger than 18 years old',
  'CPL65_NCH': 'Person 65 years old or over, in a couple, with no children younger than 18 years old',
  'P25_NCH': 'Person less than 25 years old, with no children younger than 18 years old and living in his/her parents household',
  'P25-44_NCH': 'Person from 25 to 44 years old, with no children younger than 18 years old and living in his/her parents household',
  'P45OTH_NCH': 'Person less than 45 years old, in another household arrangement with no children younger than 18 years old',
  'P65OTH_NCH': 'Person 65 years old or over, living in another household arrangement with no children younger than 18 years old',
  'P1_CH18':  'Single parent with youngest child less than 18 years old'
}

const sex = {
  F: 'Female',
  M: 'Male'
}

const years = [
  2010,
  2000
]

const csvParserOpts = {
  columns: true,
  trim: true,
  auto_parse: true,
  skip_empty_lines: true,
  skip_lines_with_empty_values: true,
  relax_column_count: true
};

var adapter = {};

adapter.sensorName = 'hetus';

adapter.types = [
  {
    name: 'hetus',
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
        "year": 'long'
      },
      "hetus": {
        "geo": 'keyword',
        "sex": 'keyword',
        "household": 'keyword',
        "activity": {
          "main": {
            "id": "long",
            "name": "keyword",
            "category": "keyword"
          },
          "side": {
            "id": "long",
            "name": "keyword",
            "category": "keyword"
          },
        },
        "with_whom": {
          "id": 'long',
          "name": 'keyword',
        },
        "location": {
          "id": 'long',
          "name": 'keyword',
        },
        "use_computer": 'boolean',
        // "description": 'text',
        // "rating": "long"
      },
    }
  }
]

adapter.promptProps = {
  properties: {
/*
    url: {
      description: 'URL'.magenta
    }
*/
    file: {
      description: 'File'.magenta
    }
  }
}

adapter.storeConfig = async (c8, result) => {
  // console.log(result)
  await c8.config(result)
  console.log('Configuration stored.')
}

adapter.importData = async (c8, conf, opts) => {

  return new Promise(async (resolve, reject) => {
    let file


    const url = 'https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/tus_00hhstatus?format=JSON&compressed=false'
    const data = await JSONstat(url)
    const ds = data.Dataset(0)
    const table = ds.toTable(
      { type : "arrobj" , content : "id" },
      function( d, i ){
        if (d.unit === 'TIME_SP' && d.hhstatus != 'TOTAL' && d.sex != 'T') {
          return d;
        }
      })
    console.table(table)
    
    // const response = await fetch(url)
    // const json = await response.json()
    // console.log(JSON.stringify(json, null, 1))
/*
    return

    const url = 'https://ec.europa.eu/eurostat/databrowser-backend/api/metrics/1.0/log/metric/table'
    const metrics = {"metrics":[{"name":"Cells","value":57},{"name":"Rows","value":19},{"name":"Columns","value":3},{"name":"data Invalid","value":false},{"name":"max Cells Exceeded","value":false},{"name":"max Rows Exceeded","value":false},{"name":"max Columns Exceeded","value":false},{"name":"extract Table Data Time","value":0},{"name":"reload full table","value":53}]}
    const resp = await fetch(url, {
      method: 'POST',
      headers: {'Content-Type': 'application/json;charset=UTF-8'},
      body: metrics
    })
    // const reader = await resp.body.getReader()
    // console.log(await reader.read())
    let i=0
    // const str = await streamToString(resp.body)
    console.log(resp.headers)
    const str = await resp.text()
    console.log('Got {{{\n' + str + '\n}}}')
    return
    try {
      const resp = await fetch(conf.url)
      file = await resp.text()
    }
    catch(e) {
      console.warn(e)
      reject('Error fetching HETUS data: ' + e.toString())
    }
    const stream = Readable.from([file])
    // const stream = Readable.from(['short'])
    // console.log(stream)
    // stream.pipe(gunzip().on('error', (error) => {
    stream.pipe(zlib.createGunzip()).on('error', (error) => {
      throw new Error('gunzip error: ' + error)
    }).on('entry', async (entry) => {
      entry.on('data', (data) => {
        console.log(data)
      })
    })
*/
    if (!conf.file) {
      reject('File not specified. Configure first!')
      return
    }
    const bulk = []
    const readStream = fs.createReadStream(conf.file)
    readStream.pipe(parse(csvParserOpts)).on('data', row => {
      const unit = row['unit']
      if (unit != 'TIME_SP') return
      if (row['hhstatus'] == 'TOTAL') return
      if (row['sex'] == 'T') return
      const times = row['geo\\time\t2010 \t2000'].split('\t')
      const code = row['acl00'].substring(2)
      if (!acts[code]) return
      for (let i=1; i<times.length; i++) {
        // if (times[i].includes(':')) return
        const st = new Date(years[i-1], 0)
        const hmin = times[i].split(':')
        if (!parseInt(hmin[0]) && !parseInt(hmin[1])) return
        const seconds = parseInt(hmin[0]) * 3600 + parseInt(hmin[1]) * 60
        const et = new Date(st.getTime() + seconds * 1000)
        const hetus = {
          sex: sex[row['sex']],
          household: householdTypes[row['hhstatus']],
          geo: times[0],
          activity: {
            main: {
              id: parseInt(code),
              name: acts[code],
              category: parents[code]
            }
          }
        }
        const id = [st.toISOString(), times[0], row['sex'], row['hhstatus']].join('-')
        let values = {
          "@timestamp": st.toISOString(),
          "event": {
            "created": new Date(),
            "duration": seconds * 1E9,
            "end": et.toISOString(),
            "module": adapter.types[0].name,
            "original": JSON.stringify(row),
            "start": st.toISOString(),
          },
          hetus: hetus
        }
        bulk.push({index: {_index: c8._index, _id: id}})
        bulk.push(values)
        // console.log(JSON.stringify(bulk, null, 1))
      }
    }).on('end', async (e) => {
      if (bulk.length) {
        console.log(JSON.stringify(bulk, null, 1))
        const result = await c8.bulk(bulk)
        if (result.errors) {
          var messages = [];
          for (var i=0; i<result.items.length; i++) {
            if (result.items[i].index.error) {
              messages.push(i + ': ' + result.items[i].index.error.reason)
            }
          }
          throw new Error(messages.length + ' errors in bulk insert:\n ' + messages.join('\n '))
          reject('Bulk insert failed')
        }
        resolve('Indexed ' + result.items.length + ' documents in ' + result.took + ' ms.')
      }
      else {
        reject('Got data but could not parse indexable items!')
      }
    })
  })
}

async function streamToString(stream) {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString("utf-8");
}

module.exports = adapter;
