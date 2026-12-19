'use strict';
// Drivers for non-SQL databases: MongoDB (documents), Redis (keys) and Qdrant (vectors).
// Besides the shared driver API (listTables, structure, query, close) each one implements:
//   browse({table, filters, sort, limit, offset}) -> {columns, rows, ids, total, ms}
//   getDoc(table, id), saveDoc(table, id, doc), deleteDocs(table, ids)
// and Qdrant also vectorFields(table) and similar({...}).

const fs = require('fs');
const os = require('os');

const expandHome = (p) => (p && p.startsWith('~') ? os.homedir() + p.slice(1) : p);
const escapeRegex = (s) => String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

// Read a filter value the way a person means it: 42 is a number, true a boolean,
// {"a":1} an object, anything else plain text.
function parseValue(v) {
  if (typeof v !== 'string') return v;
  const t = v.trim();
  if (/^-?\d+(\.\d+)?([eE][-+]?\d+)?$/.test(t)) return Number(t);
  if (t === 'true' || t === 'false') return t === 'true';
  if (t === 'null') return null;
  if (/^[[{"]/.test(t)) { try { return JSON.parse(t); } catch {} }
  return v;
}

// Show one value in a grid cell: scalars as they are, everything else as JSON.
function cell(v) {
  if (v === undefined || v === null) return null;
  if (typeof v !== 'object') return v;
  return JSON.stringify(v);
}

// Turn a list of plain objects into grid columns and rows, first columns first.
function objectsToGrid(list, first = []) {
  const cols = [...first];
  for (const o of list) for (const k of Object.keys(o || {})) if (!cols.includes(k)) cols.push(k);
  // "absent" lists the cells whose field does not exist in that object (shown blank, not NULL).
  const absent = [];
  const rows = list.map((o, r) => cols.map((c, ci) => {
    if (!o || !Object.prototype.hasOwnProperty.call(o, c)) { absent.push(r * cols.length + ci); return null; }
    return cell(o[c]);
  }));
  return { columns: cols, rows, absent };
}

function anyToGrid(res) {
  if (Array.isArray(res)) {
    if (res.length && res.every((x) => x && typeof x === 'object' && !Array.isArray(x))) return objectsToGrid(res);
    return { columns: ['value'], rows: res.map((x) => [cell(x)]) };
  }
  if (res && typeof res === 'object') return { columns: ['result'], rows: [[JSON.stringify(res, null, 2)]] };
  return { columns: ['result'], rows: [[res === undefined ? null : res]] };
}

// =====================================================================
// MongoDB
// =====================================================================
async function mongo(cfg, endpoint) {
  const { MongoClient, BSON } = require('mongodb');
  const { EJSON } = BSON;
  const toJSON = (v) => EJSON.serialize(v, { relaxed: true });
  const fromJSON = (v) => EJSON.deserialize(v, { relaxed: true });

  let uri = (cfg.uri || '').trim();
  const options = { serverSelectionTimeoutMS: 15000, connectTimeoutMS: 15000 };
  if (!uri) {
    const auth = cfg.user ? `${encodeURIComponent(cfg.user)}:${encodeURIComponent(cfg.password || '')}@` : '';
    uri = `mongodb://${auth}${endpoint.host}:${endpoint.port}/`;
    options.directConnection = true; // talk to this server only (needed through SSH tunnels)
    if (cfg.sslMode && cfg.sslMode !== 'disable') {
      options.tls = true;
      if (cfg.sslMode === 'require') options.tlsAllowInvalidCertificates = true;
      if (cfg.sslCa) options.tlsCAFile = expandHome(cfg.sslCa);
    }
  }
  const client = new MongoClient(uri, options);
  await client.connect();
  const defaultDb = cfg.database || client.options.dbName || 'test';
  const db = (name) => client.db(name || defaultDb);
  const coll = (t) => db(t.schema).collection(t.name);

  function docsToGrid(docs) {
    const plain = docs.map(toJSON);
    const g = objectsToGrid(plain, ['_id']);
    // Show ObjectIds and dates as their plain text rather than {"$oid": ...}.
    g.rows = g.rows.map((r) => r.map((v) => {
      if (typeof v !== 'string' || v[0] !== '{') return v;
      const m = /^\{"\$(oid|date|numberDecimal|numberLong)":"?([^"}]*)"?\}$/.exec(v);
      return m ? m[2] : v;
    }));
    return { ...g, ids: plain.map((d) => d._id) };
  }

  function buildFilter(filters = []) {
    const q = {};
    for (const f of filters) {
      if (!f.column) continue;
      let v = parseValue(f.value);
      if (v && typeof v === 'object') v = fromJSON(v);
      // An _id typed as 24 hex characters matches either the text or the ObjectId.
      if (f.column === '_id' && typeof v === 'string' && /^[0-9a-f]{24}$/i.test(v) && ['=', '!='].includes(f.op)) {
        v = { [f.op === '=' ? '$in' : '$nin']: [v, new BSON.ObjectId(v)] };
        q._id = v;
        continue;
      }
      const ops = {
        '=': () => v, '!=': () => ({ $ne: v }), '<': () => ({ $lt: v }), '>': () => ({ $gt: v }),
        '<=': () => ({ $lte: v }), '>=': () => ({ $gte: v }),
        'contains': () => ({ $regex: escapeRegex(f.value), $options: 'i' }),
        'is null': () => null, 'is not null': () => ({ $ne: null }),
      };
      if (ops[f.op]) q[f.column] = ops[f.op]();
    }
    return q;
  }

  function dbProxy(database) {
    return new Proxy({}, {
      get(_, name) {
        if (typeof name === 'symbol' || name === 'then') return undefined;
        if (name === 'getSiblingDB') return (n) => dbProxy(client.db(n));
        if (name === 'getCollection') return (n) => database.collection(n);
        if (name === 'getCollectionNames') return async () => (await database.listCollections().toArray()).map((c) => c.name);
        if (name === 'runCommand') return (c) => database.command(c);
        if (name === 'adminCommand') return (c) => client.db('admin').command(c);
        if (name === 'getName') return () => database.databaseName;
        if (name === 'stats') return () => database.stats();
        if (name === 'dropDatabase') return () => database.dropDatabase();
        return database.collection(name);
      },
    });
  }

  return {
    engine: 'mongo',
    caps: { kind: 'document', groupBySchema: true, sort: true, cellEdit: false, docEdit: true, queryLang: 'mongo', itemNoun: 'document' },
    ping: () => client.db('admin').command({ ping: 1 }),

    async listTables() {
      let names = cfg.database ? [cfg.database] : null;
      if (!names) {
        try {
          const r = await client.db('admin').admin().listDatabases({ nameOnly: true });
          names = r.databases.map((d) => d.name).filter((n) => !['admin', 'config', 'local'].includes(n));
        } catch { names = [defaultDb]; } // user may not be allowed to list databases
      }
      const out = [];
      for (const n of names.sort()) {
        const cols = await client.db(n).listCollections({}, { nameOnly: false }).toArray();
        for (const c of cols.filter((c) => !c.name.startsWith('system.')).sort((a, b) => a.name.localeCompare(b.name))) {
          out.push({ schema: n, name: c.name, type: c.type === 'view' ? 'view' : 'collection' });
        }
      }
      return out;
    },

    async structure(t) {
      const c = coll(t);
      let sample = [];
      try { sample = await c.aggregate([{ $sample: { size: 200 } }]).toArray(); }
      catch { sample = await c.find().limit(200).toArray(); }
      const stats = {};
      for (const d of sample) {
        for (const [k, v] of Object.entries(d)) {
          const s = (stats[k] ||= { n: 0, types: new Set() });
          s.n++;
          s.types.add(v === null ? 'null' : Array.isArray(v) ? 'array' : v instanceof Date ? 'date'
            : v && v._bsontype ? v._bsontype.toLowerCase() : typeof v);
        }
      }
      const fields = Object.entries(stats).sort(([a], [b]) => (a === '_id' ? -1 : b === '_id' ? 1 : 0));
      let indexes = [];
      try { indexes = await c.indexes(); } catch {}
      const total = await c.estimatedDocumentCount().catch(() => null);
      return {
        columns: fields.map(([name, s]) => ({ name, type: [...s.types].join(' | '), nullable: s.n < sample.length, pk: name === '_id' })),
        indexes: indexes.map((i) => ({ name: i.name, definition: JSON.stringify(i.key) })),
        sections: [
          { title: `Fields (from a sample of ${sample.length} of ${total ?? '?'} documents)`, headers: ['Field', 'Types seen', 'Present in'],
            rows: fields.map(([name, s]) => [name, [...s.types].join(' | '), `${Math.round((100 * s.n) / (sample.length || 1))}%`]) },
          { title: 'Indexes', headers: ['Name', 'Keys', 'Options'],
            rows: indexes.map((i) => [i.name, JSON.stringify(i.key), [i.unique && 'unique', i.sparse && 'sparse',
              i.expireAfterSeconds !== undefined && `TTL ${i.expireAfterSeconds}s`].filter(Boolean).join(', ')]) },
        ],
      };
    },

    async browse({ table, filters, sort, limit, offset }) {
      const started = Date.now();
      const c = coll(table);
      const q = buildFilter(filters);
      let cur = c.find(q);
      if (sort && sort.column) cur = cur.sort({ [sort.column]: sort.dir === 'desc' ? -1 : 1 });
      const [docs, total] = await Promise.all([
        cur.skip(offset).limit(limit).toArray(),
        Object.keys(q).length ? c.countDocuments(q) : c.estimatedDocumentCount(),
      ]);
      return { ...docsToGrid(docs), total, ms: Date.now() - started };
    },

    async getDoc(t, id) {
      const doc = await coll(t).findOne({ _id: fromJSON(id) });
      if (!doc) throw new Error('Document not found (it may have been deleted).');
      return { doc: toJSON(doc) };
    },

    async saveDoc(t, id, doc) {
      if (!doc || typeof doc !== 'object' || Array.isArray(doc)) throw new Error('A document must be a JSON object.');
      const d = fromJSON(doc);
      if (id === null || id === undefined) {
        const r = await coll(t).insertOne(d);
        return { id: toJSON(r.insertedId) };
      }
      const key = fromJSON(id);
      if (d._id === undefined) d._id = key;
      if (EJSON.stringify(d._id) !== EJSON.stringify(key)) throw new Error('_id cannot be changed. Insert a new document instead.');
      const r = await coll(t).replaceOne({ _id: key }, d);
      if (!r.matchedCount) throw new Error('Document not found (it may have been deleted).');
      return { id };
    },

    async deleteDocs(t, ids) {
      const r = await coll(t).deleteMany({ _id: { $in: ids.map(fromJSON) } });
      return { affected: r.deletedCount };
    },

    // Runs mongosh-style commands such as db.users.find({age: {$gt: 30}}).limit(10)
    async query(text) {
      const started = Date.now();
      const vm = require('vm');
      const src = text.trim().replace(/;\s*$/, '');
      const show = /^show\s+(dbs|databases|collections)$/i.exec(src);
      let res;
      if (show) {
        res = show[1].toLowerCase() === 'collections'
          ? (await db().listCollections().toArray()).map((c) => ({ name: c.name, type: c.type }))
          : (await client.db('admin').admin().listDatabases()).databases;
      } else {
        const ctx = vm.createContext({
          db: dbProxy(db()), ObjectId: (s) => new BSON.ObjectId(s), ISODate: (s) => (s ? new Date(s) : new Date()),
          NumberLong: (v) => BSON.Long.fromString(String(v)), NumberInt: (v) => new BSON.Int32(Number(v)),
          NumberDecimal: (v) => BSON.Decimal128.fromString(String(v)), UUID: (s) => new BSON.UUID(s),
          Date, Math, JSON, RegExp,
        });
        res = vm.runInContext(src, ctx, { timeout: 5000 });
        if (res && typeof res.toArray === 'function') {
          const rows = [];
          for await (const d of res) { rows.push(d); if (rows.length >= 1000) break; }
          await res.close?.();
          res = rows;
        } else {
          res = await res;
        }
      }
      const isDocs = Array.isArray(res) && res.every((x) => x && typeof x === 'object' && !Array.isArray(x));
      const grid = isDocs ? docsToGrid(res) : anyToGrid(res && typeof res === 'object' ? toJSON(res) : res);
      return { ...grid, affected: Array.isArray(res) ? res.length : null, ms: Date.now() - started };
    },

    close: () => client.close(),
  };
}

// =====================================================================
// Redis
// =====================================================================
function splitCommand(line) {
  const args = [];
  const re = /"((?:\\.|[^"\\])*)"|'((?:\\.|[^'\\])*)'|(\S+)/g;
  let m;
  while ((m = re.exec(line))) {
    if (m[1] !== undefined) args.push(m[1].replace(/\\(.)/g, (_, c) => ({ n: '\n', t: '\t', r: '\r' }[c] || c)));
    else if (m[2] !== undefined) args.push(m[2]);
    else args.push(m[3]);
  }
  return args;
}

async function redis(cfg, endpoint) {
  const Redis = require('ioredis');
  let tls;
  if (cfg.sslMode && cfg.sslMode !== 'disable') {
    tls = { rejectUnauthorized: cfg.sslMode === 'verify' };
    if (cfg.sslCa) tls.ca = fs.readFileSync(expandHome(cfg.sslCa), 'utf8');
  }
  const base = {
    host: endpoint.host, port: endpoint.port, username: cfg.user || undefined, password: cfg.password || undefined,
    tls, lazyConnect: true, connectTimeout: 15000, maxRetriesPerRequest: 1, retryStrategy: () => null,
  };
  const startDb = Number(cfg.database) || 0;
  const conns = new Map(); // one connection per logical database, so commands never land in the wrong one
  async function conn(n = startDb) {
    if (!conns.has(n)) {
      const c = new Redis({ ...base, db: n });
      let lastError = null;
      c.on('error', (e) => { lastError = e; });
      conns.set(n, c.connect().then(() => c, (e) => {
        conns.delete(n);
        const why = lastError ? lastError.message : e.message;
        throw new Error(`Could not connect to Redis at ${endpoint.host}:${endpoint.port}: ${why}`);
      }));
    }
    return conns.get(n);
  }
  await conn(startDb);
  const dbOf = (t) => Number(String(t.name).replace(/^db/, '')) || 0;

  async function readValue(r, key, type, max) {
    switch (type) {
      case 'string': return r.get(key);
      case 'hash': return r.hgetall(key);
      case 'list': return r.lrange(key, 0, max - 1);
      case 'set': return (await r.sscan(key, 0, 'COUNT', max))[1];
      case 'zset': {
        const flat = await r.zrange(key, 0, max - 1, 'WITHSCORES');
        const out = [];
        for (let i = 0; i < flat.length; i += 2) out.push({ member: flat[i], score: Number(flat[i + 1]) });
        return out;
      }
      case 'stream': return (await r.xrange(key, '-', '+', 'COUNT', max)).map(([id, f]) => {
        const o = { id };
        for (let i = 0; i < f.length; i += 2) o[f[i]] = f[i + 1];
        return o;
      });
      case 'ReJSON-RL': return JSON.parse(await r.call('JSON.GET', key));
      default: return null;
    }
  }

  return {
    engine: 'redis',
    caps: { kind: 'keyvalue', groupBySchema: false, sort: false, cellEdit: false, docEdit: true, queryLang: 'redis', itemNoun: 'key' },
    ping: async () => (await conn()).ping(),

    async listTables() {
      const info = await (await conn()).info('keyspace');
      const dbs = new Set([startDb]);
      for (const m of info.matchAll(/^db(\d+):keys=(\d+)/gm)) dbs.add(Number(m[1]));
      return [...dbs].sort((a, b) => a - b).map((n) => ({ schema: null, name: 'db' + n, type: 'keyspace' }));
    },

    async structure(t) {
      const r = await conn(dbOf(t));
      const [size, info] = await Promise.all([r.dbsize(), r.info()]);
      const get = (k) => (new RegExp(`^${k}:(.*)$`, 'm').exec(info) || [])[1] || '';
      return {
        columns: [{ name: 'key', type: 'key', pk: true }],
        indexes: [],
        sections: [{
          title: 'Database', headers: ['Property', 'Value'],
          rows: [['Keys', size], ['Redis version', get('redis_version')], ['Mode', get('redis_mode')],
            ['Memory used', get('used_memory_human')], ['Connected clients', get('connected_clients')], ['Uptime (days)', get('uptime_in_days')]],
        }],
      };
    },

    async browse({ table, filters = [], limit, offset }) {
      const started = Date.now();
      const r = await conn(dbOf(table));
      let pattern = '*';
      for (const f of filters) {
        if (f.op === '=') pattern = f.value || '*';
        else if (f.op === 'contains') pattern = `*${String(f.value).replace(/([*?[\]\\])/g, '\\$1')}*`;
        else if (f.op) throw new Error('Redis keys can be filtered with "=" (a pattern such as user:*) or "contains".');
      }
      // Collect matching keys (up to 100,000), sort them so pages stay stable.
      const CAP = 100000;
      const keys = new Set();
      let cursor = '0';
      do {
        const [next, batch] = await r.scan(cursor, 'MATCH', pattern, 'COUNT', 1000);
        for (const k of batch) keys.add(k);
        cursor = next;
      } while (cursor !== '0' && keys.size < CAP);
      const all = [...keys].sort();
      const page = all.slice(offset, offset + limit);
      const p = r.pipeline();
      for (const k of page) p.type(k).ttl(k);
      const meta = await p.exec();
      const p2 = r.pipeline();
      const types = page.map((_, i) => meta[i * 2][1]);
      page.forEach((k, i) => {
        const t = types[i];
        ({ string: () => p2.strlen(k), hash: () => p2.hlen(k), list: () => p2.llen(k), set: () => p2.scard(k),
          zset: () => p2.zcard(k), stream: () => p2.xlen(k) }[t] || (() => p2.exists(k)))();
      });
      const sizes = await p2.exec();
      const previews = await Promise.all(page.map((k, i) => readValue(r, k, types[i], 20).catch(() => null)));
      return {
        columns: ['key', 'type', 'ttl', 'size', 'value'],
        rows: page.map((k, i) => [k, types[i], meta[i * 2 + 1][1], sizes[i][1], cell(previews[i])]),
        ids: page,
        total: all.length,
        ms: Date.now() - started,
        note: cursor !== '0' ? `Showing the first ${CAP.toLocaleString()} matching keys.` : undefined,
      };
    },

    async getDoc(t, key) {
      const r = await conn(dbOf(t));
      const type = await r.type(key);
      if (type === 'none') throw new Error('Key not found (it may have expired or been deleted).');
      return { doc: { key, type, ttl: await r.ttl(key), value: await readValue(r, key, type, 100000) } };
    },

    async saveDoc(t, oldKey, doc) {
      const r = await conn(dbOf(t));
      const { key, type = 'string', ttl = -1, value } = doc || {};
      if (!key) throw new Error('"key" is required.');
      const m = r.multi();
      if (oldKey && oldKey !== key) m.del(oldKey);
      m.del(key);
      const arr = (v) => { if (!Array.isArray(v) || !v.length) throw new Error(`A ${type} needs a non-empty array as "value".`); return v; };
      switch (type) {
        case 'string': m.set(key, typeof value === 'string' ? value : JSON.stringify(value)); break;
        case 'hash':
          if (!value || typeof value !== 'object' || Array.isArray(value) || !Object.keys(value).length) throw new Error('A hash needs a non-empty object as "value".');
          m.hset(key, Object.fromEntries(Object.entries(value).map(([k, v]) => [k, typeof v === 'string' ? v : JSON.stringify(v)])));
          break;
        case 'list': m.rpush(key, ...arr(value).map(String)); break;
        case 'set': m.sadd(key, ...arr(value).map(String)); break;
        case 'zset': m.zadd(key, ...arr(value).flatMap((x) => (Array.isArray(x) ? [x[1], x[0]] : [x.score, x.member]))); break;
        case 'ReJSON-RL': m.call('JSON.SET', key, '$', JSON.stringify(value)); break;
        default: throw new Error(`Editing ${type} keys is not supported here. Use the Query tab.`);
      }
      if (Number(ttl) > 0) m.expire(key, Number(ttl));
      const res = await m.exec();
      const err = res.find(([e]) => e);
      if (err) throw err[0];
      return { id: key };
    },

    async deleteDocs(t, keys) {
      return { affected: keys.length ? await (await conn(dbOf(t))).del(...keys) : 0 };
    },

    // One Redis command per line, e.g.  HGETALL user:1   or   SET greeting "hello world"
    async query(text, table) {
      const started = Date.now();
      const r = await conn(table ? dbOf(table) : startDb);
      let res;
      for (const line of text.split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'))) {
        const [cmd, ...args] = splitCommand(line);
        if (/^(select|subscribe|psubscribe|monitor)$/i.test(cmd)) throw new Error(`${cmd.toUpperCase()} isn't supported here. Pick the database in the sidebar instead.`);
        res = await r.call(cmd, ...args);
      }
      if (Buffer.isBuffer(res)) res = res.toString();
      return { ...anyToGrid(res), affected: Array.isArray(res) ? res.length : null, ms: Date.now() - started };
    },

    close: async () => { for (const c of conns.values()) (await c).disconnect(); },
  };
}

// =====================================================================
// Qdrant (vector database, REST API)
// =====================================================================
async function qdrant(cfg, endpoint) {
  const proto = cfg.sslMode && cfg.sslMode !== 'disable' ? 'https' : 'http';
  const base = `${proto}://${endpoint.host}:${endpoint.port}`;
  async function call(method, path, body) {
    const res = await fetch(base + path, {
      method,
      headers: { 'content-type': 'application/json', ...(cfg.password ? { 'api-key': cfg.password } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(30000),
    });
    const text = await res.text();
    let data;
    try { data = JSON.parse(text); } catch { data = text; }
    if (!res.ok) throw new Error(`Qdrant ${res.status}: ${(data && data.status && data.status.error) || text || res.statusText}`);
    return data;
  }
  await call('GET', '/collections');
  const P = (t) => `/collections/${encodeURIComponent(t.name)}`;

  function buildFilter(filters = []) {
    const must = [];
    const mustNot = [];
    for (const f of filters) {
      if (!f.column) continue;
      const v = parseValue(f.value);
      const key = f.column;
      if (key === 'id') {
        if (f.op === '=') must.push({ has_id: [v] });
        else if (f.op === '!=') mustNot.push({ has_id: [v] });
        else throw new Error('Point ids can only be filtered with = or !=.');
        continue;
      }
      const range = { '<': 'lt', '>': 'gt', '<=': 'lte', '>=': 'gte' }[f.op];
      if (range) must.push({ key, range: { [range]: Number(v) } });
      else if (f.op === '=') must.push({ key, match: { value: v } });
      else if (f.op === '!=') mustNot.push({ key, match: { value: v } });
      else if (f.op === 'contains') must.push({ key, match: { text: String(f.value) } });
      else if (f.op === 'is null') must.push({ is_null: { key } });
      else if (f.op === 'is not null') mustNot.push({ is_null: { key } });
    }
    if (!must.length && !mustNot.length) return undefined;
    return { ...(must.length ? { must } : {}), ...(mustNot.length ? { must_not: mustNot } : {}) };
  }

  function pointsToGrid(points, withScore) {
    const flat = points.map((p) => ({ ...(withScore ? { score: p.score } : {}), id: p.id, ...(p.payload || {}) }));
    return { ...objectsToGrid(flat, withScore ? ['score', 'id'] : ['id']), ids: points.map((p) => p.id) };
  }

  async function vectorFields(t) {
    const info = (await call('GET', P(t))).result;
    const v = info.config.params.vectors || {};
    if (typeof v.size === 'number') return [{ name: '', label: 'default', size: v.size, metric: v.distance }];
    return Object.entries(v).map(([name, s]) => ({ name, label: name, size: s.size, metric: s.distance }));
  }

  return {
    engine: 'qdrant',
    caps: { kind: 'vector', groupBySchema: false, sort: false, cellEdit: false, docEdit: true, queryLang: 'qdrant', itemNoun: 'point' },
    ping: () => call('GET', '/collections'),

    async listTables() {
      const r = await call('GET', '/collections');
      return r.result.collections.map((c) => ({ schema: null, name: c.name, type: 'collection' }))
        .sort((a, b) => a.name.localeCompare(b.name));
    },

    async structure(t) {
      const info = (await call('GET', P(t))).result;
      const vecs = await vectorFields(t);
      const schema = info.payload_schema || {};
      const sample = (await call('POST', `${P(t)}/points/scroll`, { limit: 50, with_payload: true, with_vector: false })).result.points;
      const keys = new Set(Object.keys(schema));
      for (const p of sample) for (const k of Object.keys(p.payload || {})) keys.add(k);
      return {
        columns: [{ name: 'id', type: 'point id', pk: true }, ...[...keys].map((k) => ({ name: k, type: schema[k] ? schema[k].data_type : '' }))],
        indexes: [],
        sections: [
          { title: 'Collection', headers: ['Property', 'Value'], rows: [
            ['Status', info.status], ['Points', info.points_count], ['Indexed vectors', info.indexed_vectors_count],
            ['Segments', info.segments_count]] },
          { title: 'Vectors', headers: ['Name', 'Dimensions', 'Distance'], rows: vecs.map((v) => [v.label, v.size, v.metric]) },
          { title: 'Payload indexes', headers: ['Field', 'Type', 'Points'],
            rows: Object.entries(schema).map(([k, s]) => [k, s.data_type, s.points]) },
        ],
      };
    },

    async browse({ table, filters, limit, offset }) {
      const started = Date.now();
      const filter = buildFilter(filters);
      if (offset > 100000) throw new Error('Paging past 100,000 points is not supported. Add a filter.');
      const points = [];
      let next = null;
      do {
        const r = (await call('POST', `${P(table)}/points/scroll`, {
          limit: Math.min(offset + limit - points.length, 1000), offset: next ?? undefined, filter, with_payload: true, with_vector: false,
        })).result;
        points.push(...r.points);
        next = r.next_page_offset;
      } while (next !== null && next !== undefined && points.length < offset + limit);
      const total = (await call('POST', `${P(table)}/points/count`, { filter, exact: true })).result.count;
      return { ...pointsToGrid(points.slice(offset)), total, ms: Date.now() - started };
    },

    async getDoc(t, id) {
      const r = (await call('POST', `${P(t)}/points`, { ids: [id], with_payload: true, with_vector: true })).result;
      if (!r.length) throw new Error('Point not found.');
      return { doc: { id: r[0].id, vector: r[0].vector, payload: r[0].payload || {} } };
    },

    async saveDoc(t, id, doc) {
      if (!doc || typeof doc !== 'object') throw new Error('A point must be a JSON object with id, vector and payload.');
      const point = { id: doc.id ?? id ?? require('crypto').randomUUID(), vector: doc.vector, payload: doc.payload || {} };
      if (id !== null && id !== undefined && point.id !== id) throw new Error('A point id cannot be changed. Add a new point instead.');
      if (!point.vector || (Array.isArray(point.vector) && !point.vector.length)) throw new Error('"vector" is required.');
      await call('PUT', `${P(t)}/points?wait=true`, { points: [point] });
      return { id: point.id };
    },

    async deleteDocs(t, ids) {
      await call('POST', `${P(t)}/points/delete?wait=true`, { points: ids });
      return { affected: ids.length };
    },

    vectorFields,

    async similar({ table, field, vector, fromId, k = 10, filters }) {
      const started = Date.now();
      let v = vector;
      if ((v === undefined || v === null) && fromId !== undefined && fromId !== null) {
        const p = (await call('POST', `${P(table)}/points`, { ids: [fromId], with_vector: true })).result[0];
        if (!p) throw new Error('Point not found.');
        v = field ? p.vector[field] : p.vector;
      }
      if (!Array.isArray(v) || !v.length) throw new Error('Give a vector as a JSON array of numbers, e.g. [0.1, 0.2, 0.3].');
      const r = await call('POST', `${P(table)}/points/search`, {
        vector: field ? { name: field, vector: v } : v, limit: Math.min(Number(k) || 10, 1000),
        filter: buildFilter(filters), with_payload: true,
      });
      return { ...pointsToGrid(r.result, true), ms: Date.now() - started };
    },

    // REST console: first line "METHOD /path", then an optional JSON body.
    async query(text) {
      const started = Date.now();
      const [first, ...rest] = text.trim().split('\n');
      const m = /^(GET|POST|PUT|PATCH|DELETE)\s+(\S+)$/i.exec(first.trim());
      if (!m) throw new Error('Start with a method and path, e.g.\nPOST /collections/my_collection/points/scroll\n{"limit": 10}');
      const body = rest.join('\n').trim();
      const data = await call(m[1].toUpperCase(), m[2].startsWith('/') ? m[2] : '/' + m[2], body ? JSON.parse(body) : undefined);
      const res = data && data.result !== undefined ? data.result : data;
      let grid;
      const pts = Array.isArray(res) ? res : res && Array.isArray(res.points) ? res.points : null;
      if (pts && pts.length && pts.every((p) => p && p.id !== undefined)) grid = pointsToGrid(pts, pts.some((p) => p.score !== undefined));
      else if (res && Array.isArray(res.collections)) grid = objectsToGrid(res.collections);
      else grid = anyToGrid(res);
      return { ...grid, affected: pts ? pts.length : null, ms: Date.now() - started };
    },

    close: async () => {},
  };
}

module.exports = { mongo, redis, qdrant };
