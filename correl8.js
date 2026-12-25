const { Client } = require('@elastic/elasticsearch')
const dayjs = require('dayjs')
const advancedFormat = require('dayjs/plugin/advancedFormat')
const dayOfYear = require('dayjs/plugin/dayOfYear')
const isoWeek = require('dayjs/plugin/isoWeek')
dayjs.extend(dayOfYear)
dayjs.extend(isoWeek) // advancedFormat needs this for the 'W' format
dayjs.extend(advancedFormat)

// set range for numeric timestamp guessing
const SECONDS_PAST = 60 * 60 * 24 * 365.25 * 25; // about 25 years in the past
const SECONDS_FUTURE = 60 * 60 * 24; // 24 hours in the future

const correl8 = function(doctype, basename, clientOpts) {
  clientOpts = Object.assign({}, clientOpts);
  if (!clientOpts.node && !clientOpts.nodes && !clientOpts.cloud) {
    clientOpts.node = 'http://localhost:9200';
  }

  let self = this;
  this.INDEX_BASE = basename || 'correl8-elastic';
  // this._type = doctype;
  this._index = (self.INDEX_BASE + '-' + doctype).toLowerCase();
  this.configIndex = self._index + '-config';
  this.configId = self.configIndex;
  // this.configType = self.configIndex; // still required for 6.0 alpha

  this.getClientOpts = () => {
    return JSON.parse(JSON.stringify(clientOpts));
  };
  
  // console.log(clientOpts);
  // .Client() must get a fresh copy of opts - using a function!
  let client = new Client(self.getClientOpts());

  const createIfMissing = async (index) => {
    if (await client.indices.exists({index: index})) {
      return;
    }
    try {
      await client.indices.create({index: index});
    }
    catch(error) {
      // somebody else may have created it in the meantime
      if (!isAlreadyExists(error)) {
        throw error;
      }
    }
  };

  // config index created automatically if it doesn't exist already
  // methods using the config index must await for this; never rejects
  const configReady = createIfMissing(self.configIndex).catch((error) => {
    console.error('Could not create config index ' + self.configIndex + '!');
    console.trace(error);
  });

  this.index = (newName) => {
    if (newName) {
      self._index = self.INDEX_BASE + '-' + newName.toLowerCase();
    }
    return self;
  };

  this.type = (newName) => {
    if (newName) {
      // self._type = newName;
      self._index = self.INDEX_BASE + '-' + newName.toLowerCase();
    }
    return self;
  };

  this.config = async (object) => {
    await configReady;
    let params = {
      index: self.configIndex,
      // type: self.configType
    };
    let searchParams = Object.assign({}, params); // create copy
    searchParams.q = '_id:' + self.configId;
    searchParams.size = 1;
    if (object) {
      try {
        // merge into the existing document, or create it if there is none
        // refresh makes the change visible to searches right away
        await client.update({
          index: self.configIndex,
          id: self.configId,
          refresh: true,
          body: {doc: object, doc_as_upsert: true}
        });
      }
      catch(error) {
        console.error('Failed to save configuration!');
        throw new Error(error);
      }
    }
    return client.search(searchParams);
  };

  this.init = (object) => {
    let properties;
    if (object.mappings && object.mappings.properties) {
      // assume that passed object is a valid mapping specification
      properties = object.mappings.properties;
    }
    else {
      properties = createMapping(object);
    }
    // override in any case
    properties["@timestamp"] = {type: 'date', format: 'strict_date_optional_time||epoch_millis'};
    // console.log(JSON.stringify(properties, null, 1));
    return createIfMissing(self._index).then(() => {
      return client.indices.putMapping({
        index: self._index,
        body: {properties: properties}
      }).then(() => {
        // console.log(self._index + " initialized");
      });
    }).catch((error) => {
      let errorMsg = 'Could not initialize ' + self._index + '\n' +
                     'Tried to index ' + JSON.stringify(properties, null, 1) + '\n' +
                     'Got error: ' + JSON.stringify(error, null, 1);
      console.error(errorMsg);
      throw new Error(error);
    });
  };

  this.isInitialized = () => {
    return client.indices.exists({index: self._index});
  };

  this.clear = async () => {
    const index = self._index;
    let mappings;
    try {
      const response = await client.indices.getMapping({index: index});
      mappings = response[index].mappings;
    }
    catch(error) {
      console.error('Could not read mapping for existing index ' + index);
      throw new Error(error);
    }
    if (!mappings || !mappings.properties) {
      console.warn('No existing mapping, set mapping with init');
    }
    try {
      await client.indices.delete({index: index});
    }
    catch(error) {
      console.error('Could not delete existing index ' + index);
      throw new Error(error);
    }
    try {
      // index and mapping in one request: there is never an index without mapping
      return await client.indices.create({index: index, mappings: mappings || {}});
    }
    catch(error) {
      // the old index is gone, so the error must contain the mapping
      throw new Error('Could not re-create ' + index + ': ' + error.message + '\n' +
                      'The mapping was ' + JSON.stringify(mappings), {cause: error});
    }
  };

  this.getMapping = () => {
    return client.indices.getMapping({index: self._index});
  };

  this.guessTime = (obj) => {
    if (!obj) {
      return;
    }
    // timestamp is a string that can be parsed by Date.parse
    if (!isNaN(Date.parse(obj))) {
      return new Date(obj);
    }
    const now = Date.now();
    const inRange = (ms) => ms >= now - SECONDS_PAST * 1000 &&
                            ms <= now + SECONDS_FUTURE * 1000;
    const number = Number(obj);
    // timestamp is milliseconds within valid range
    if (inRange(number)) {
      return new Date(number);
    }
    // timestamp is seconds within valid range
    if (inRange(number * 1000)) {
      return new Date(number * 1000);
    }
  };

  this.insert = (object) => {
    let ts = new Date();
    let guessed;
    if (object && (object["@timestamp"] || object.timestamp)) {
      let candidate = object["@timestamp"] || object.timestamp;
      if (guessed = self.guessTime(candidate)) {
        ts = guessed;
      }
      else {
        const msg = 'Could not parse timestamp ' + candidate + '!' +
          ' Setting @timestamp to ' + ts + '.';
        console.warn(msg);
      }
    }
    object["@timestamp"] = ts;
    return client.indices.exists({index: self._index}).then(() => {
      const params = {
        index: self._index,
        body: object
      };
      if (object.id) {
        params.id = object.id;
      }
      return client.index(params);
    }).catch((error) => {
      console.error('Initialize first! Unknown index ' + self._index);
      console.trace(error);
      throw new Error(error);
    });
  };

  this.bulk = (bulk, timeout) => {
    const params = {index: self._index, body: bulk};
    if (timeout) {
      params.timeout = timeout;
      params.requestTimeout = 300000;
    }
    return client.bulk(params);
  };

  this.deleteOne = (id) => {
    return client.delete({index: self._index, id: id});
  };

  // deletes the documents returned by the search: 10 unless params.size is set
  this.deleteMany = (params) => {
    return this.search(params).then((results) => {
      const bulk = results.hits.hits.map((hit) => {
        return {delete: {_index: this._index, _id: hit._id}};
      });
      if (!bulk.length) {
        return {errors: false, items: []};
      }
      // console.log(bulk);
      return this.bulk(bulk);
    }).catch((error) => {
      console.warn('Could not search ' + self._index);
      console.trace(new Error(error));
    });
  };

  this.deleteByQuery = async (q) => {
    const opts = {
      index: this._index,
      body: {query: q}
    };
    try {
      return await client.deleteByQuery(opts);
    }
    catch(error) {
      console.warn('Could not delete by query from ' + self._index);
      console.log(opts);
      console.trace(new Error(error));
    }
  };

  this.remove = () => {
    return configReady.then(() => {
      return client.indices.delete({index: self._index});
    }).then((result) => {
      return client.indices.delete({index: self.configIndex});
    }).catch((error) => {
      console.warn('Could not delete index ' + self._index);
      console.trace(new Error(error));
    });
  };

  this.startScroll = (params) => {
    params.index = self._index;
    // params.type = self._type;
    return client.search(params);
  };

  this.scroll = (params) => {
    // params.index = self._index;
    // params.type = self._type;
    return client.scroll(params);
  };

  this.search = (params) => {
    return client.search({index: self._index, body: params});
  };

  this.msearch = (params) => {
    const searchParams = [];
    for (let i=0; i<params.length; i++) {
      searchParams[2*i] = {index: self._index};
      searchParams[2*i+1] = params[i];
    }
    return client.msearch({index: self._index, body: searchParams});
  };

  this.release = () => {
    return configReady.then(() => client.close());
  };

  this.trimResults = (r) => {
    if (r && r.hits && r.hits.hits && r.hits.hits[0]) {
      return r.hits.hits[0]._source;
    }
    else if (r && r.body && r.body.hits) {
      if (r.body.hits.hits && r.body.hits.hits[0] && r.body.hits.hits[0]._source) {
        return r.body.hits.hits[0]._source;
      }
    }
    else if (r && r.body) {
      return r.body;
    }
    else if (r && r.meta && r.meta.body) {
      return r.meta.body;
    }
    return r;
  };

  this.trimBulkResults = (r) => {
    return r;
  };

  this.initECS = (module, object, startTime, endTime=null, createTime=null, kind='event', dataset=null) => {
    const st = dayjs(startTime)
    let et, ct
    if (endTime) et = dayjs(endTime)
    if (createTime) ct = dayjs(createTime)
    
    const hour = st.format('H');
    const minute = (5 * Math.floor(st.format('m') / 5 )) % 60;
    let idTime = parseInt(hour) + parseInt(minute)/60;
    
    return {
      "@timestamp": st.format(),
      "ecs": {
        "version": "1.6.0"
      },
      "date_details": {
        "year": parseInt(st.format('YYYY')),
        "month": {
          "number": parseInt(st.format('M')),
          "name": st.format('MMMM'),
        },
        "week_number": parseInt(st.format('W')),
        "day_of_year": parseInt(st.dayOfYear()),
        "day_of_month": parseInt(st.format('D')),
        "day_of_week": {
          "number": parseInt(st.format('d')),
          "name": st.format('dddd'),
        }
      },
      "time_slice": {
        "id": Math.round((idTime + (idTime >= 4 ? -4 : 20)) * 12),
        "name": [hour, minute.toString().padStart(2, '0')].join(':'),
        "start_hour": hour
      },
      "event": {
        "created": ct ? ct.format() : st.format(),
        "dataset": dataset,
        "duration": et ? et.diff(st) * 1E6 : null,
        "ingested": new Date(),
        "kind": kind,
        "module": module,
        "original": JSON.stringify(object),
        "start": st.format(),
        "end": et ? et.format() : null,
      },
    }
  }

  return this;

}


const isAlreadyExists = (error) => {
  return error?.meta?.body?.error?.type === 'resource_already_exists_exception';
};

const createMapping = (object) => {
  const properties = {};
  for (const prop in object) {
    if (typeof(object[prop]) === 'object') {
      // recurse into sub objects
      properties[prop] = {type: 'object', properties: createMapping(object[prop])};
    }
    else {
      // doc_values: store values to disk (reduce heap size)
      properties[prop] = {type: object[prop], doc_values: true};
      // use propietary "text" type for analyzed strings
/*
      if (object[prop] === 'text') {
        properties[prop].type = 'string';
        // doc_values do not currently work with analyzed string fields
        properties[prop].doc_values = false;
      }
      // other strings are not analyzed
      else if (object[prop] === 'string') {
        properties[prop].index = 'not_analyzed';
      }
*/
      if (object[prop] === 'text') {
        properties[prop].fielddata = 'true';
        // properties[prop].doc_values = false;
        delete(properties[prop].doc_values);
      }
      else if (object[prop] === 'string') {
        properties[prop].type = 'keyword';
      }
    }
  }
  return properties;
}

module.exports = correl8;
