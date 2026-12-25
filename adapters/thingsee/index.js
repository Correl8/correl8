var request = require("request-promise");
var cookieJar = request.jar();

var adapter = {};
var baseUrl = 'https://api.thingsee.com/v2/';
var MAX_EVENTS = 50; // maximum number of events per request is 50

// https://thingsee.zendesk.com/hc/en-us/articles/205188982-Thingsee-Events-API-
var senses = {
  '0x00010100': 'latitude',
  '0x00010200': 'longitude',
  '0x00010300': 'altitude',
  '0x00010400': 'accuracy',
  '0x00010500': 'geofenced',
  '0x00020100': 'speed',
  '0x00030100': 'batteryCapacity',
  '0x00030200': 'batteryLevel',
  '0x00030300': 'batteryVoltage',
  '0x00030400': 'charging',
  '0x00040100': 'heading',
  '0x00040200': 'yaw',
  '0x00040300': 'pitch',
  '0x00040400': 'roll',
  '0x00050100': 'accelerationX',
  '0x00050200': 'accelerationZ',
  '0x00050300': 'accelerationY',
  '0x00050400': 'impact',
  '0x00060100': 'temperature',
  '0x00060200': 'humidity',
  '0x00060300': 'ambientLight',
  '0x00060400': 'airPressure',
  '0x00060500': 'magneticfieldX',
  '0x00060600': 'magneticfieldZ',
  '0x00060700': 'magneticFieldY',
  '0x00070100': 'powerPressed',
  '0x00070200': 'proximityPressed',
}

var booleans = ['geofenced', 'charging', 'powerPressed', 'proximityPressed'];

adapter.sensorName = 'thingsee-event';

adapter.types = [
  {
    name: adapter.sensorName,
    fields: {
      timestamp: 'date',
      type: 'string',
      deviceAuthUuid: 'string',
      event: 'string',
      cause: {
        engine: {
          pid: 'string',
          puId: 'integer',
          stId: 'string',
          evId: 'string',
          ts: 'date'
        }
      },
      newValue: "string",
      oldValue: "string",
      senses: {
        sId: "string",
        val: "float",
        ts: "date"
      },
      coords: 'geo_point'
    }
  }
];

for (key in senses) {
  let value = senses[key];
  let type = (booleans.indexOf(value) > 0) ? 'boolean' : 'float';
  adapter.types[0].fields[value] = type;
}

adapter.promptProps = {
  properties: {
    email: {
      description: 'Your thingsee username (email)'.magenta
    },
    password: {
      description: 'Your thingsee password'.magenta
    }
  }
};

adapter.storeConfig = function(c8, result) {
  return c8.config(result).then(r => {
    console.log('Username and password stored.');
    request.post({
      uri: baseUrl + 'accounts/login',
      body: {
        email: result.email,
        password: result.password
      },
      json: true
    }).then(body => {
      c8.config(body).then(r => {
        console.log('Account UUID and auth token stored.');
        c8.release();
      }).catch(console.trace);;
      console.log(JSON.stringify(body, null, 1));
    }).catch(console.trace);
  }).catch(console.trace);;
}

adapter.importData = function(c8, conf, opts) {
  return new Promise(function (fulfill, reject){
    var firstDate, lastDate;
    return c8.search({
      _source: ['timestamp'],
      size: 1,
      sort: [{'timestamp': 'desc'}],
    }).then(function(resp) {
      var firstDate, lastDate;
      if (opts.firstDate) {
        firstDate = new Date(opts.firstDate);
        console.log('Setting first time to ' + firstDate);
      }
      else if (resp && resp.timestamp) {
        var d = new Date(resp.timestamp);
        firstDate = new Date(d.getTime() + 1);
        console.log('Setting first time to ' + firstDate);
      }
      else {
        console.warn("No previously indexed data, setting first time to 0!");
        firstDate = new Date(0);
      }
      let requestOpts = {
        url: baseUrl + 'devices',
        headers: {
          'Authorization': 'Bearer ' + conf.accountAuthToken
        },
        json: true
      };
      // console.log(conf);
      // console.log(requestOpts);
      request.get(requestOpts).then(body => {
        // console.log(JSON.stringify(body, null, 1));
        if (!body.devices) {
          console.log('No devices found!');
          return;
        }
        var results = [];
        body.devices.forEach(d => {
          var bulk = [];
          deviceOpts = {
            url: baseUrl + 'events/' + d.uuid,
            headers: {
              'Authorization': 'Bearer ' + conf.accountAuthToken
            },
            qs: {
              limit: MAX_EVENTS,
              start: firstDate.getTime(),
            },
            json: true
          };
          if (opts.lastDate) {
            deviceOpts.qs.end = opts.lastDate.getTime();
          }
          request.get(deviceOpts).then(eventBody => {
            let events = eventBody.events;
            // console.log(events);
            events.forEach(ev => {
              // console.log(JSON.stringify(ev, null, 1));
              // console.log(JSON.stringify(ev.type, null, 1));
              // console.log(JSON.stringify(ev.cause, null, 1));
              // console.log(JSON.stringify(ev.senses, null, 1));
              // console.log(JSON.stringify(ev.timestamp, null, 1));
              if (ev.cause && ev.cause.senses) {
                ev.cause.senses.forEach(s => {
                  ev[senses[s.sId]] = s.val;
                });
                if (ev['latitude'] || ev['longitude']) {
                  ev['coords'] = [ev['latitude'], ev['longitude']].join(',');
                }
              }
              // console.log(JSON.stringify(ev, null, 1));
              let id = [ev.timestamp, ev.deviceAuthUuid, ev.type].join('-');
              bulk.push({index: {_index: c8._index, _type: c8._type, _id: id}});
              bulk.push(ev);
            });
            if (bulk.length > 0) {
              // console.log(JSON.stringify(bulk, null, 1));
              c8.bulk(bulk).then(function(result) {
                if (result.errors) {
                  var messages = [];
                  for (var i=0; i<result.items.length; i++) {
                    if (result.items[i].index.error) {
                      messages.push(i + ': ' + result.items[i].index.error.reason);
                    }
                  }
                  return;
                }
                console.log('Indexed ' + result.items.length + ' events in ' + result.took + ' ms.');
              }).catch(console.trace);
            }
            else {
              console.log('No data available for device ' + d.uuid);
            }
          }).catch(console.trace);
        });
      }).catch(console.trace);
    }).catch(function(error) {
      reject(error);
      c8.release();
    });
  });
};

module.exports = adapter;
