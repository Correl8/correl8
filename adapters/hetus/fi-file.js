const csv = require('csv-parser')
const fs = require('fs')

const fiveMinInS = 5 * 60

const mapping = {
  '001': '01',
  '002': '53',
  '003': '53',
  '004': '02',
  '005': '02',
  '006': '02',
  '007': '02',
  '008': '02',
  '009': '02',
  '010': '03',
  '011': '03',
  '012': '03',
  '013': '96',
  '014': '11',
  '015': '11',
  '016': '12',
  '017': '91',
  '018': '21',
  '019': '21',
  '020': '92',
  '021': '22',
  '022': '92',
  '023': '31',
  '024': '31',
  '025': '31',
  '026': '32',
  '027': '31',
  '028': '31',
  '029': '32',
  '030': '34',
  '031': '32',
  '032': '37',
  '033': '37',
  '034': '33',
  '035': '33',
  '036': '33',
  '037': '33',
  '038': '34',
  '039': '34',
  '040': '34',
  '041': '35',
  '042': '35',
  '043': '35',
  '044': '35',
  '045': '35',
  '046': '93',
  '047': '32',
  '048': '37',
  '049': '36',
  '050': '36',
  '051': '93',
  '052': '38',
  '053': '38',
  '054': '93',
  '055': '38',
  '056': '38',
  '057': '93',
  '058': '39',
  '059': '93',
  '060': '42',
  '061': '42',
  '062': '42',
  '063': '42',
  '064': '96',
  '065': '37',
  '066': '30',
  '067': '41',
  '068': '43',
  '069': '94',
  '070': '43',
  '071': '43',
  '072': '94',
  '073': '52',
  '074': '52',
  '075': '52',
  '076': '52',
  '077': '52',
  '078': '96',
  '079': '51',
  '080': '51',
  '081': '51',
  '082': '51',
  '083': '51',
  '084': '51',
  '085': '51',
  '086': '95',
  '087': '61',
  '088': '61',
  '089': '61',
  '090': '61',
  '091': '61',
  '092': '61',
  '093': '61',
  '094': '62',
  '095': '62',
  '096': '34',
  '097': '61',
  '098': '53',
  '099': '96',
  '100': '71',
  '101': '71',
  '102': '71',
  '103': '71',
  '104': '51',
  '105': '72',
  '106': '51',
  '107': '72',
  '108': '73',
  '109': '73',
  '110': '73',
  '111': '73',
  '112': '73',
  '113': '71',
  '114': '96',
  '115': '81',
  '116': '81',
  '117': '81',
  '118': '81',
  '119': '81',
  '120': '82',
  '121': '82',
  '122': '83',
  '123': '83',
  '124': '83',
  '125': '53',
  '126': '30',
  '127': '30',
  '128': '98',
  '129': '96',
  '130': '99',
  '131': '99',
  '132': '99',
}

const acts = {
  '01': 'Sleep',
  '02': 'Eating',
  '03': 'Other personal care',
  '11': 'Main job and second job',
  '12': 'Activities related to employment',
  '21': 'School and university',
  '22': 'Free time study',
  '30': 'Unspecified household and family care',
  '31': 'Food management',
  '32': 'Household upkeep',
  '33': 'Care for textiles',
  '34': 'Gardening and pet care',
  '35': 'Construction and repairs',
  '36': 'Shopping and services',
  '37': 'Household management',
  '38': 'Childcare',
  '39': 'Help to an adult household member',
  '41': 'Organisational work',
  '42': 'Informal help to other households',
  '43': 'Participatory and religious activities',
  '51': 'Social life',
  '52': 'Entertainment and culture',
  '53': 'Resting - time out',
  '61': 'Physical excercise',
  '62': 'Productive excercise',
  '63': 'Sports related activities',
  '71': 'Arts and hobbies',
  '72': 'Computing',
  '73': 'Games',
  '81': 'Reading',
  '82': 'TV, video and DVD',
  '83': 'Radio and recordings',
  '91': 'Travel to/from work',
  '92': 'Travel related to study',
  '93': 'Travel r. to shopping, services, childcare &c.',
  '94': 'Travel related to voluntary work and meetings',
  '95': 'Travel related to social life',
  '96': 'Travel related to other leisure',
  '98': 'Travel related to changing locality',
  '90': 'Other or unspecified travel purpose',
  '99': 'Other unspecified time use',
}
const parents = {}
for (const i in acts) {
  let n = parseInt(i)
  if (i < 10) {
    parents[i] = 'Personal care'
  }
  else if (i < 20) {
    parents[i] = 'Employment'
  }
  else if (i < 30) {
    parents[i] = 'Study'
  }
  else if (i < 40) {
    parents[i] = 'Household and family care'
  }
  else if (i < 50) {
    parents[i] = 'Voluntary work and meetings' 
  }
  else if (i < 60) {
    parents[i] = 'Social life and entertainment' 
  }
  else if (i < 70) {
    parents[i] = 'Sports and outdoor activities' 
  }
  else if (i < 80) {
    parents[i] = 'Hobbies' 
  }
  else if (i < 90) {
    parents[i] = 'Mass media' 
  }
  else if (i < 99) {
    parents[i] = 'Travel by purpose' 
  }
  else {
    parents[i] = 'Unspecified'
  }
}

const locMapping = {
  '004': '11',
  '005': '13',
  '006': '15',
  '013': '20',
  '015': '20',
  '017': '20',
  '020': '20',
  '022': '20',
  '046': '20',
  '051': '20',
  '057': '20',
  '059': '20',
  '064': '20',
  '069': '20',
  '072': '20',
  '081': '14',
  '083': '15',
  '086': '20',
  '087': '21',
  '088': '21',
  '089': '22',
  '092': '19',
  '093': '19',
  '094': '19',
  '095': '19',
  '096': '20',
  '099': '20',
  '114': '20',
  '128': '20',
  '128': '20'
}

const locs = {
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
}

const withValues = ['', 'alone', 'partner', 'parent', 'kids', 'family', 'others']

const sex = {
  'S': 'Total',
  '1': 'Male',
  '2': 'Female',
}

var adapter = {}

adapter.sensorName = 'hetus-statfi-csv'

adapter.types = [
  {
    name: adapter.sensorName,
    fields: {
      '@timestamp': 'date',
      'ecs': {
        'version': 'keyword'
      },
      'event': {
        'created': 'date',
        'dataset': 'keyword',
        'duration': 'long',
        'end': 'date',
        'module': 'keyword',
        'original': 'keyword',
        'start': 'date',
      },
      'date_details': {
        'year': 'long'
      },
      "time_slice": {
        "start_hour": 'integer',
        "id": 'integer',
        "name": 'keyword',
      },
      'hetus': {
        'sex': 'keyword',
        'household': 'keyword',
        'activity': {
          'main': {
            'id': 'long',
            'name': 'keyword',
            'category': 'keyword'
          },
          'side': {
            'id': 'long',
            'name': 'keyword',
            'category': 'keyword'
          },
        },
        'with_whom': {
          'id': 'long',
          'name': 'keyword',
        },
        'location': {
          'id': 'long',
          'name': 'keyword',
        },
        'use_computer': 'boolean',
        'description': 'keyword',
      },
    }
  }
]

adapter.promptProps = {
  properties: {
    file: {
      description: 'File'.magenta
    }
  }
}

adapter.storeConfig = async (c8, result) => {
  await c8.config(result)
  console.log('Configuration stored.')
}

adapter.importData = (c8, conf, opts) => {
  return new Promise((resolve, reject) => {
    const bulk = []
    const table = []
    fs.createReadStream(conf.file)
      .pipe(csv({separator: ';', headers: false}))
      .on('data', (data) => table.push(data))
      .on('end', async () => {
        for (const row of table) {
          console.log(row)
          if (row[0].match(/^\d{3}-/)) continue // skip aggregate lines
          const parts = row[0].split(/\s+/)
          const code = parts[0]
          const name = parts[1]
          console.log(code, row[3], row[6], row[9])
          continue
          const id = [row.Vuosi, row.Sukupuoli].join('-')
          if (!times[id]) times[id] = 0
          const loc = locMapping[row.Toiminto] || '10'
          const hmin = row.value.toString().split('.')
          if (!parseInt(hmin[0])) hmin[0] = 0
          if (!parseInt(hmin[1])) hmin[1] = 0
          if (hmin[0] == 0 && hmin[1] == 0) continue
          const seconds = parseInt(hmin[0]) * 3600 + parseInt(hmin[1]) * 60
          const st = new Date(row.Vuosi, 0, 1, 0, 0, times[id])
          const et = new Date(st.getTime() + seconds * 1000)
          const idTime = st.getHours() + st.getMinutes()/60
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
              'year': row.Vuosi
            },
            'time_slice': {
              'id': Math.round((idTime + (idTime >= 4 ? -4 : 20)) * 12),
              'name': [st.getHours(), st.getMinutes().toString().padStart(2, '0')].join(':'),
              'start_hour': st.getHours()
            }, 
            'hetus': {
              'sex': sex[row.Sukupuoli],
              'activity': {
                'main': {
                  'id': mapping[row.Toiminto],
                  'name': acts[mapping[row.Toiminto]],
                  'category': parents[mapping[row.Toiminto]],
                },
              },
              'location': {
                'id': loc,
                'name': locs[loc],
              },
              'description': ds.Dimension("Toiminto").Category(row.Toiminto).label,
            }
          }
          // split into 5 minute slices
          const t = st
          if (seconds <= 5 * 60) {
            times[id] += seconds
            bulk.push({index: {_index: c8._index, _id: [id, row.Toiminto, st.getTime()].join('-')}})
            bulk.push(values)
          }
          else {
            let t = new Date(row.Vuosi, 0, 1, 0, 0, times[id])
            while (t.getTime() < et.getTime()) {
              bulk.push({index: {_index: c8._index, _id: [id, row.Toiminto, t.getTime()].join('-')}})
              let diff = (et.getTime() - t.getTime())/1000
              const subSeconds = diff > fiveMinInS ? fiveMinInS : diff
              const copy = JSON.parse(JSON.stringify(values))
              copy['@timestamp'] = t.toISOString()
              copy.event.start = t.toISOString()
              copy.event.duration = subSeconds * 1E9
              const idTime = t.getHours() + t.getMinutes()/60
              copy.time_slice.id = Math.round((idTime + (idTime >= 4 ? -4 : 20)) * 12)
              copy.time_slice.start_hour = t.getHours();
              copy.time_slice.name = [t.getHours(), t.getMinutes().toString().padStart(2, '0')].join(':'),
              times[id] += subSeconds
              t.setTime(t.getTime() + subSeconds * 1000)
              // t = new Date(row.Vuosi, 0, 1, 0, 0, times[id])
              copy.event.end = t.toISOString()
              bulk.push(copy)
            }
          }
        }
        if (bulk.length) {
          const result = await c8.bulk(bulk)
          if (result.errors) {
            var messages = []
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

module.exports = adapter
