// Minimal in-memory stand-in for Elasticsearch: records requests, tracks which
// indices exist, and lets a test override any response.
const http = require('node:http');

module.exports = async function startMockES() {
  const requests = [];
  const indices = new Map(); // index name -> mappings
  const written = new Map();    // 'index/id' -> source, as stored
  let searchable = new Map();   // snapshot of written: what _search sees after a refresh
  const overrides = [];      // {method, match, status, body, delay}

  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (chunk) => raw += chunk);
    req.on('end', async () => {
      const path = decodeURIComponent(req.url.split('?')[0]);
      const [, index, action, id] = path.split('/');
      const refresh = /[?&]refresh=true/.test(req.url);
      const ignoreUnavailable = /[?&]ignore_unavailable=true/.test(req.url);
      const missing = !indices.has(index) && !ignoreUnavailable;
      const notFound = {error: {type: 'index_not_found_exception', reason: 'no such index'}, status: 404};
      const body = req.headers['content-type']?.includes('ndjson')
        ? raw.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line))
        : (raw ? JSON.parse(raw) : undefined);
      requests.push({method: req.method, path, body});

      const override = overrides.find((o) => o.method === req.method && o.match.test(path));
      if (override?.delay) {
        await new Promise((resolve) => setTimeout(resolve, override.delay));
      }
      let status = 200;
      let reply = {acknowledged: true};
      if (override?.status) {
        status = override.status;
        reply = override.body;
      }
      else if (!action && req.method === 'HEAD') {
        status = indices.has(index) ? 200 : 404;
      }
      else if (!action && req.method === 'PUT') {
        if (indices.has(index)) {
          status = 400;
          reply = {error: {type: 'resource_already_exists_exception', reason: 'exists'}, status};
        }
        else {
          indices.set(index, body?.mappings || {});
        }
      }
      else if (!action && req.method === 'DELETE') {
        if (missing) {
          status = 404;
          reply = notFound;
        }
        indices.delete(index);
      }
      else if (['_search', '_update'].includes(action) && !override && missing) {
        status = 404;
        reply = notFound;
      }
      else if (action === '_mapping' && req.method === 'GET') {
        reply = {[index]: {mappings: indices.get(index)}};
      }
      else if (action === '_mapping') {
        indices.set(index, {...indices.get(index), ...body});
      }
      else if (action === '_search') {
        const hits = [...searchable].filter(([key]) => key.startsWith(index + '/'))
          .map(([key, source]) => ({_index: index, _id: key.split('/')[1], _source: source}));
        reply = override?.body || {hits: {total: {value: hits.length}, hits: hits}};
      }
      else if (action === '_doc' || action === '_update') {
        const key = index + '/' + id;
        if (action === '_doc') {
          written.set(key, body);
        }
        else if (written.has(key) || body.doc_as_upsert) {
          written.set(key, {...written.get(key), ...body.doc});
        }
        else {
          status = 404;
          reply = {error: {type: 'document_missing_exception', reason: 'missing'}, status};
        }
        if (refresh) {
          searchable = new Map(written);
        }
      }
      else if (action === '_bulk') {
        reply = {errors: false, items: []};
      }
      res.writeHead(status, {
        'X-Elastic-Product': 'Elasticsearch',
        'Content-Type': 'application/json',
      });
      res.end(req.method === 'HEAD' ? undefined : JSON.stringify(reply));
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));

  return {
    node: 'http://127.0.0.1:' + server.address().port,
    requests,
    indices,
    override: (o) => overrides.push(o),
    find: (method, pattern) => requests.filter((r) => r.method === method && pattern.test(r.path)),
    close: () => {
      server.closeAllConnections();
      return new Promise((resolve) => server.close(resolve));
    },
  };
};
