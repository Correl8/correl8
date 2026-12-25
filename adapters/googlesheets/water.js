const fs = require('fs');
const {google} = require('googleapis');
const prompt = require('prompt');
const moment = require('moment');

const priceFormatter = new Intl.NumberFormat('fi-FI', {
  style: 'currency',
  currency: 'EUR'
})

const floatFormatter = new Intl.NumberFormat('fi-FI', {
  maximumFractionDigits: 2,
  minimumFractionDigits: 2,
})

const adapter = {};

const SCOPES = ['https://www.googleapis.com/auth/spreadsheets.readonly'];

adapter.sensorName = 'googlesheets-water';

adapter.types = [
  {
    name: adapter.sensorName,
    fields: {
      "@timestamp": "date",
      "ecs": {
        "version": 'keyword'
      },
      "event": {
        "created": "date",
        "dataset": "keyword",
        "end": "date",
        "ingested": "date",
        "kind": "keyword",
        "module": "keyword",
        "original": "keyword",
        "start": "date",
        "timezone": "keyword",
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
      "sheet": {
        "meterReading": "float",
        "consumption": "float",
        "pricePerLitre": "float",
        "fixedAmount": "float",
        "price": "float",
      }
    }
  }
];

adapter.promptProps = {
  properties: {
    authconfig: {
      description: 'Configuration file'.magenta,
      default: 'client_secret.json'
    },
    sheetID: {
      description: 'ID of the sheet'.magenta,
      default: '1jWBzYxtUYOQGNUGXna4mVbc8e4R9NfWSDcM3uRFAnnY'
    },
    range: {
      description: 'Range of cells to import (e.g. Sheet1!A1:Z999)'.magenta,
      default: 'B3!A1:G999'
    }
  }
};

adapter.storeConfig = (c8, result) => {
  const conf = result;
  fs.readFile(result.authconfig, (err, content) => {
    if (err) {
      console.log('Error loading client secret file: ' + err);
      return;
    }
    Object.assign(conf, JSON.parse(content));
    // console.log(conf);
    const auth = google.auth;
    const clientSecret = conf.installed.client_secret;
    const clientId = conf.installed.client_id;
    const redirectUrl = conf.installed.redirect_uris[0];
    const oauth2Client = new auth.OAuth2(clientId, clientSecret, redirectUrl);
    const authUrl = oauth2Client.generateAuthUrl({
      access_type: 'offline',
      scope: SCOPES
    });
    console.log('Authorize this app by visiting this url\n', authUrl, '\n\n');
    prompt.start();
    prompt.message = '';
    const promptProps = {
      properties: {
        code: {
            description: 'Enter the code shown on page'.magenta,
	    default: conf.code
        },
      }
    }
    prompt.get(promptProps, (err, result) => {
      if (err) {
        console.trace(err);
      }
      else {
        oauth2Client.getToken(result.code, async (err, token) => {
          if (err) {
            console.log('Error while trying to retrieve access token', err);
            return;
          }
          conf.code = result.code;
          conf.credentials = token;

          await c8.config(conf);
          console.log('Access credentials saved.');
          c8.release();
          process.exit;
        });
      }
    });
  });
}

adapter.importData = async (c8, conf, opts) => {
  try {
    const clientSecret = conf.installed.client_secret;
    const clientId = conf.installed.client_id;
    const redirectUrl = conf.installed.redirect_uris[0];
    const auth = google.auth;
    const oauth2Client = new auth.OAuth2(clientId, clientSecret, redirectUrl);
    oauth2Client.credentials = conf.credentials;
    const sheets = google.sheets('v4');
    const getParams = {
      auth: oauth2Client,
      spreadsheetId: conf.sheetID,
      valueRenderOption: 'UNFORMATTED_VALUE',
      dateTimeRenderOption: 'FORMATTED_STRING'
    };
    if (conf.range) {
      getParams.range = conf.range;
    }
    const response = await sheets.spreadsheets.values.get(getParams);
    const rows = response.data.values;
    if (rows.length == 0) {
      console.log('No data found.');
    } else {
      // console.log('Found ' + rows.length + ' rows:');
      const bulk = [];
      for (var i = 2; i < rows.length; i++) {
        const row = rows[i];
        if (!row[1]) {
          break;
        }
        const timeArray = row[0].split('.');
        const ts = moment([parseInt(timeArray[2]), parseInt(timeArray[1])-1 , parseInt(timeArray[0])]);
        const values = {
          "@timestamp": ts.format(),
          "ecs": {
            "version": "1.9.0"
          },
          "event": {
            "created": ts.format(),
            "dataset": adapter.sensorName,
            "end": moment(ts).add(1, 'days').subtract(1, 'ms').format('x'),
            "ingested": new Date(),
            "kind": "metric",
            "module": "all",
            "original": JSON.stringify(row),
            "start": moment(ts).subtract(3, 'months').add(1, 'days').format(),
          },
          "date_details": {
            "year": ts.format('YYYY'),
            "month": {
              "number": ts.format('M'),
              "name": ts.format('MMMM'),
            },
            "week_number": ts.format('W'),
            "day_of_year": ts.format('DDD'),
            "day_of_month": ts.format('D'),
            "day_of_week": {
              "number": ts.format('d'),
              "name": ts.format('dddd'),
            }
          },
          "sheet": {
            "meterReading": row[1],
            "consumption": row[2],
            "pricePerLitre": row[4],
            "fixedAmount": row[5],
            "price": row[6],
          }
        }
        console.log(ts.format('YYYY-MM-DD') + ': ' +
                    floatFormatter.format(row[2]) + ' m³ @ ' +
                    priceFormatter.format(row[4]) + '/l (' +
                    priceFormatter.format(row[6]) + ')');
        bulk.push({index: {_index: c8.type(adapter.types[0].name)._index, _id: ts}});
        bulk.push(values);
      }
      if (bulk.length > 0) {
        const result = await c8.type(adapter.types[0].name).bulk(bulk);
        if (result.errors) {
          const messages = [];
          for (var i=0; i<result.items.length; i++) {
            if (result.items[i].index.error) {
              messages.push(i + ': ' + result.items[i].index.error.reason);
            }
          }
          throw new Error(messages.length + ' errors in bulk insert:\n ' + messages.join('\n '));
        }
        return 'Indexed ' + result.items.length + ' documents in ' + result.took + ' ms.';
      }
      else {
        return 'No data available';
      }
    }
  }
  catch(e) {
    throw new Error(e);
  }
};

module.exports = adapter;
