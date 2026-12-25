const fs = require('fs')
const path = require('path')
const {parse} = require('csv-parse/sync')
const dayjs = require('dayjs')
const weekOfYear = require('dayjs/plugin/weekOfYear')
dayjs.extend(weekOfYear)

const adapter = {}

const csvParserOpts = {
  bom: true,
  // columns: true,
  delimiter: ';',
  from_line: 2,
  trim: true,
  auto_parse: true,
  skip_empty_lines: true,
  skip_lines_with_empty_values: true,
  relax_column_count: true
}

adapter.sensorName = 'op-transaction'

const indexName = 'op-transaction'

adapter.types = [
  {
    name: indexName,
    fields: {
      "@timestamp": "date",
      "ecs": {
        "version": 'keyword'
      },
      "event": {
        "created": "date",
        "dataset": "keyword",
        "ingested": "date",
        "kind": "keyword",
        "module": "keyword",
        "original": "keyword",
        "provider": "keyword",
        "start": "date",
        "sequence": "long",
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
      "transaction": {
        "value_date": "date",
        "amount": "float",
        "category": "string",
        "description": "string",
        "payer_or_payee": "string",
        "account": "string",
        "bic": "string",
        "reference": "string",
        "message": "string",
      }
    }
  }
]

adapter.promptProps = {
  properties: {
    inputDir: {
      description: 'Local directory where transaction log files reside'
    },
    outputDir: {
      description: 'Local directory where indexed files are moved to'
    }
  }
}

adapter.storeConfig = async (c8, result) => {
  let conf = result
  await c8.config(conf)
}

adapter.importData = async (c8, conf, opts) => {
  let results = []

  const fs = require('fs')
  const files = fs.readdirSync(conf.inputDir)
  if (files.length <= 0) {
    return 'No logs found in folder ' + conf.inputDir
  }
  const promises = []
  files.forEach(file => {
    const bulk = []
    const fullPath = path.join(conf.inputDir, file)
    const content = fs.readFileSync(fullPath)
    const records = parse(content, csvParserOpts)
    // console.log(records)
    for (let i=0; i<records.length; i++) {
      const record = records[i]
      // const recordTime = dayjs(`${record[1]}`).hour(0).minute(0).second(0)
      const recordTime = dayjs(`${record[1]}`)
      const data = {
        "@timestamp": recordTime.format(),
        "ecs": {
          "version": '1.6.0'
        },
        "event": {
          "created": new Date(record[0]),
          "dataset": indexName,
          "ingested": new Date(),
          "kind": "event",
          "module": "CSV",
          "original": JSON.stringify(record),
          "provider": "OP",
          "start": recordTime.format(),
        },
        "date_details": {
          "year": recordTime.format('YYYY'),
          "month": {
            "number": recordTime.format('M'),
            "name": recordTime.format('MMMM'),
          },
          "week_number": recordTime.week(),
          "day_of_year": recordTime.format('DDD'),
          "day_of_month": recordTime.format('D'),
          "day_of_week": {
            "number": recordTime.format('d'),
            "name": recordTime.format('dddd'),
          }
        },
        "transaction": {
          "value_date": recordTime,
          "amount": parseFloat(record[2]?.replace(',', '.')),
          "category": record[3],
          "description": record[4],
          "payer_or_payee": record[5],
          "account": record[6],
          "bic": record[7],
          "reference": record[8].replace(/^ref=/, ''),
          "message": record[9],
        }
      }
      bulk.push({index: {_index: c8._index, _id: `${file}-${i}`}})
      bulk.push(data)
    }
    // console.log(JSON.stringify(bulk, 0, 1))
    if (bulk.length > 0) {
      const promise = c8.bulk(bulk).then(result => {
        if (result.errors) {
          let errors = [];
          for (let x=0; x<result.items.length; x++) {
            if (result.items[x].index.error) {
              errors.push(x + ': ' + result.items[x].index.error.reason);
            }
          }
          throw new Error(`${errors.length} errors in ${file}:\n${errors.join('\n')}`)
        }
        return `Indexed ${result.items.length} records from ${file}`
      })
      promises.push(promise)
    }
    else {
      promises.push(`No data to import in ${file}`)
    }
    const newPath = path.join(conf.outputDir, file)
    fs.rename(fullPath, newPath, err => {
      if (err) {
        console.warn(`Could not move ${fullPath} to ${newPath}!`)
        console.error(err)
      }
    })
  })
  const messages = await Promise.all(promises)
  return '\n' + messages.join('\n')
}

module.exports = adapter;
