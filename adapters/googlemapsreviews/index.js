const {google} = require('googleapis');
const JSONStream = require('JSONStream');
const compressing = require('compressing');
const eos = require('end-of-stream');
const prompt = require('prompt');
const fs = require('fs');
const request = require('request');
const moment = require('moment');
const path = require('path');


const SCOPES = ['https://www.googleapis.com/auth/drive'];

const MAX_FILES = 1;
const MAX_ZIP_ENTRIES = 100;
const MAX_BULK_BATCH = 5000;

var adapter = {};
let finishedBatches = 0;
let totalReviews = 0;
let fileReviews = 0;
let stream;

adapter.sensorName = 'googlemapsreviews';

adapter.types = [
  {
    name: adapter.sensorName,
    fields: {
      timestamp: 'date',
      type: 'string',
      geometry: {
        coords: 'geo_point',
        coordinates: 'float',
        type: 'string'
      },
      properties: {
        "Google Maps URL": 'string',
        Location: {
          Address: 'string',
          "Business Name": 'string',
          "Country Code": 'string',
          "Geo Coordinates": {
            Latitude: 'float',
            Longitude: 'float'
          }
        },
        Published: 'date',
        "Star Rating": 'integer'
      },
      type: 'string'
    }
  }
];

adapter.promptProps = {
  properties: {
    authconfig: {
      description: 'OAUth credentials file for Google Drive',
      default: 'client_secret.json'
    },
    inputDir: {
      description: 'Google Drive folder ID where Takeout files reside'
    },
    outputDir: {
      description: 'Google Drive folder ID where indexed files are moved to'
    }
  }
};

adapter.storeConfig = (c8, result) => {
  let conf = result;
  c8.config(conf).then(() => {
    if (conf.authconfig && conf.authconfig != 'none') {
      fs.readFile(conf.authconfig, (err, content) => {
        if (err) {
          console.log('Error loading client secret file: ' + err);
          return;
        }
        Object.assign(conf, JSON.parse(content));
        // console.log(conf);
        c8.config(conf).then(() => {
          var auth = google.auth;
          var clientSecret = conf.installed.client_secret;
          var clientId = conf.installed.client_id;
          var redirectUrl = conf.installed.redirect_uris[0];
          var oauth2Client = new auth.OAuth2(clientId, clientSecret, redirectUrl);
          var authUrl = oauth2Client.generateAuthUrl({
            access_type: 'offline',
            scope: SCOPES
          });
          console.log('Authorize this app by visiting this url\n', authUrl, '\n\n');
          prompt.start();
          prompt.message = '';
          var promptProps = {
            properties: {
              code: {
                description: 'Enter the code shown on page'
              },
            }
          }
          prompt.get(promptProps, (err, result) => {
            if (err) {
              console.trace(err);
            }
            else {
              oauth2Client.getToken(result.code, (err, token) => {
                if (err) {
                  console.log('Error while trying to retrieve access token', err);
                  return;
                }
                conf.credentials = token;
                // console.log(conf);
                c8.config(conf).then(() => {
                  console.log('Access credentials saved.');
                  c8.release();
                  process.exit;
                });
              });
            }
          });
        });
      });
    }
  });
};

adapter.importData = (c8, conf, opts) => {
  return new Promise((fulfill, reject) => {
    let results = [];
    if (!conf.credentials) {
      reject(new Error('Authentication credentials not found. Configure first!'));
      return;
    }
    var drive = google.drive('v3');
    var auth = google.auth;
    var clientSecret = conf.installed.client_secret;
    var clientId = conf.installed.client_id;
    var redirectUrl = conf.installed.redirect_uris[0];
    var oauth2Client = new auth.OAuth2(clientId, clientSecret, redirectUrl);
    oauth2Client.credentials = conf.credentials;
    // console.log(JSON.stringify(conf.credentials));
    var query = {
      auth: oauth2Client,
      corpora: 'user',
      spaces: 'drive',
      q: "trashed != true and '" + conf.inputDir + "' in parents and mimeType='application/x-gtar'",
      pageSize: MAX_FILES,
      orderBy: 'createdTime',
      fields: "files(id, name)"
    };
    drive.files.list(query, (err, response) => {
      if (err) {
        console.error(query);
        reject(new Error(err));
        return;
      }
      // console.log(response.data.files);
      var files = response.data.files;
      if (files.length <= 0) {
        fulfill('No Takeout archives found in Drive folder ' + conf.inputDir);
      }
      else {
        let results = [];
        for (let i = 0; i < files.length; i++) {
          let file = files[i];
          let fileName = file.name;
          console.log('Processing file ' + i + ': ' + fileName);

/*
          stream = drive.files.get({
            auth: oauth2Client,
            fileId: file.id,
            alt: 'media'
          });
*/
          // temporary workaround
          let oauth = {
            consumer_key: clientId,
            consumer_secret: clientSecret,
            token: conf.credentials.access_token
          }
          let url = 'https://www.googleapis.com/drive/v3/files/' + file.id + '?alt=media';
          stream = request.get({url: url, headers: {'Authorization': 'Bearer ' + oauth2Client.credentials.access_token}});
          if (!stream) {
            console.error('stream failed for file ' + file.id + '!');
            continue;
          }
          eos(stream, (err) => {
            if (err) {
              reject(new Error('drive file stream had an error or closed early'));
              return;
            }
            console.log('End of Google Drive files');
          });
          let tgzStream = new compressing.tgz.UncompressStream();
          eos(tgzStream, (err) => {
            console.log('End of gzip stream!');
            
            if (err) {
              reject(new Error('gzip stream had an error or closed early'));
              return;
            }
            if (totalReviews > 0) {
              var updateParams = {
                auth: oauth2Client,
                fileId: file.id,
                addParents: conf.outputDir,
                removeParents: conf.inputDir,
                fields: 'id, parents'
              };
              drive.files.update(updateParams, (err, updated) => {
                if(err) {
                  reject(new Error(err));
                  return;
                }
                else {
                  fulfill('Indexed ' + totalReviews + ' reviews. Moved ' + file.name + ' from ' + conf.inputDir + ' to ' + conf.outputDir);
                }
              });
            }
            else {
              fulfill('No Google Maps reviews in ' + file.name);
            }
          });
/*
          tgzStream.on('end', () => {
            this.property = "foo";
            console.error(new Error('compress stream end'));
          });
*/
          // console.log(stream);
          stream
          .setMaxListeners(MAX_ZIP_ENTRIES)
          .on('error', (error) => {
            console.error(new Error('Drive files stream error: ' + error));
            return;
          })
          .on('end', function End(e) {
            console.log('Finished');
          })
          .on('finish', function Finished() {
            console.log('Finished');
          })
          .pipe(tgzStream)
          .on('error', (error) => {
            console.error(new Error('UncompressStream error: ' + error));
            return;
          })
          .on('end', function End(e) {
            console.log('Finished');
          })
          .on('finish', function Finished() {
            console.log('Finished');
          })
          .on('entry', (header, substream, next) => {
            if (header.name.indexOf('Reviews.json') < 0) {
              console.log('Skipping ' + header.type + ' entry ' + header.name);
              // stream.resume();
              next();
            }
            else {
              // console.log(header.mtime + ': ' + header.name + ' (' + Math.round(header.size/1024) + ' kB)');
              fileReviews = 0;
              eos(substream, (err) => {
                if (err) {
                  return console.log('stream had an error or closed early');
                }
                // console.log('stream has ended', this === substream);
                next();
              });
              let parse = JSONStream.parse('features.*');
              let bulk = [];
              substream.pipe(parse)
              .on('data', (data) => {
                // console.log(JSON.stringify(data));
                data.timestamp = new moment(data.properties.Published);
                data.geometry.coords = data.geometry.coordinates[1] + ', ' + data.geometry.coordinates[0];
                // console.log(JSON.stringify(data));
                let meta = {
                  index: {
                    _index: c8._index, _type: c8._type, _id: data.timestamp
                  }
                };
                bulk.push(meta);
                bulk.push(data);
                fileReviews++;
                if (bulk.length >= (MAX_BULK_BATCH * 2)) {
                  stream.pause();
                  // console.log(JSON.stringify(bulk, null, 1));
                  // return;
                  let clone = bulk.slice(0);
                  bulk = [];
                  results.push(indexBulk(clone, conf, c8).catch(reject));
                  // console.log('Started ' + results.length + ' bulk batches (' + clone[1].timestamp + ')');
                  // setTimeout(stream.resume, BULK_BATCH_MS);
                }
              })
              .on('end', () => {
                if (bulk.length > 0) {
                  results.push(indexBulk(bulk, conf, c8).catch((error) => {reject(new Error(error));}));
                  // console.log('Started ' + results.length + ' bulk batches (' + bulk[1].timestamp + ', last of ' + header.name + ')');
                }
                console.log(header.name + ': ' + fileReviews + ' reviews.');
                next();
              })
              .on('error', (error) => {
                console.log('Error processing ' + header.name);
                console.log(new Error(error));
                // reject(error);
                next();
              });
            }
          });
          // console.log(tgzStream);
        }
        console.log('Found ' + files.length + ' file ' + (files.length == 1 ? '' : 's') + ' in ' + conf.inputDir);
        // Promise.all(results).then((res) => {
        //   console.log(res);
        // }).catch(console.error);
      }
    });
  });
};


function indexBulk(bulkData, oonf, c8) {
  // return new Promise((fulfill, reject) => {
    return c8.bulk(bulkData).then((result) => {
      if (result.errors) {
        if (result.items) {
          let errors = [];
          for (let x=0; x<result.items.length; x++) {
            if (result.items[x].index.error) {
              errors.push(x + ': ' + result.items[x].index.error.reason);
            }
          }
          totalReviews += result.items.length - errors.length;
          // reject(new Error(errors.length + ' errors in bulk insert:\n ' + errors.join('\n ')));
        }
        else {
          // reject(new Error(JSON.stringify(result.errors)));
        }
      }
      totalReviews += result.items.length;
      // console.log('Finished ' + (++finishedBatches) + ' bulk batches.');
      stream.resume();
      // process.stdout.write('>');
      // fulfill(result);
    }).catch((error) => {reject(new Error(error));});
  // });
}

module.exports = adapter;
