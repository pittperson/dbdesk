#!/usr/bin/env node
'use strict';
// dbdesk: a local web UI for your databases. Listens on 127.0.0.1 only.

const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const { connect } = require('./drivers');

const PORT = Number(process.env.DBDESK_PORT) || 4870;
const DATA_DIR = process.env.DBDESK_HOME || path.join(os.homedir(), '.dbdesk');
const STORE = path.join(DATA_DIR, 'connections.json');
// Every API call must carry this token, so other websites open in your browser
// cannot talk to this server through localhost.
const TOKEN = crypto.randomBytes(24).toString('hex');

// ---------- saved connections ----------
function loadConnections() {
  try { return JSON.parse(fs.readFileSync(STORE, 'utf8')); } catch { return []; }
}
function saveConnections(list) {
  fs.mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
  fs.writeFileSync(STORE, JSON.stringify(list, null, 2), { mode: 0o600 });
}

// ---------- open sessions ----------
const sessions = new Map(); // id -> driver
function session(req) {
  const s = sessions.get(req.params.sid);
  if (!s) throw Object.assign(new Error('Not connected (session expired). Reconnect.'), { status: 410 });
  return s;
}

function tableRef(driver, t) {
  return (t.schema ? driver.quote(t.schema) + '.' : '') + driver.quote(t.name);
}

// Turn values into something JSON can carry without losing precision.
function toJSONValue(v) {
  if (v === null || v === undefined) return null;
  if (typeof v === 'bigint') return v.toString();
  if (Buffer.isBuffer(v)) return '\\x' + v.toString('hex');
  if (v instanceof Date) return v.toISOString();
  if (typeof v === 'object') return JSON.stringify(v);
  return v;
}
function cleanResult(r) {
  return { ...r, rows: r.rows.map((row) => row.map(toJSONValue)) };
}

const FILTER_OPS = {
  '=': (c, p) => `${c} = ${p}`,
  '!=': (c, p) => `${c} <> ${p}`,
  '<': (c, p) => `${c} < ${p}`,
  '>': (c, p) => `${c} > ${p}`,
  '<=': (c, p) => `${c} <= ${p}`,
  '>=': (c, p) => `${c} >= ${p}`,
  'contains': (c, p, d) => d.engine === 'postgres' ? `CAST(${c} AS TEXT) ILIKE ${p}` : `${c} LIKE ${p}`,
  'is null': (c) => `${c} IS NULL`,
  'is not null': (c) => `${c} IS NOT NULL`,
};

function buildWhere(driver, filters = [], params = []) {
  const parts = [];
  for (const f of filters) {
    const op = FILTER_OPS[f.op];
    if (!op || !f.column) continue;
    const col = driver.quote(f.column);
    if (f.op.startsWith('is ')) { parts.push(op(col)); continue; }
    params.push(f.op === 'contains' ? `%${f.value}%` : f.value);
    parts.push(op(col, driver.placeholder(params.length), driver));
  }
  return parts.length ? ' WHERE ' + parts.join(' AND ') : '';
}

function buildKeyMatch(driver, key, params) {
  const cols = Object.keys(key || {});
  if (!cols.length) throw new Error('This table has no primary key, so rows cannot be edited safely. Use the SQL tab.');
  return cols.map((c) => {
    if (key[c] === null) return `${driver.quote(c)} IS NULL`;
    params.push(key[c]);
    return `${driver.quote(c)} = ${driver.placeholder(params.length)}`;
  }).join(' AND ');
}

// ---------- app ----------
const app = express();
app.use(express.json({ limit: '10mb' }));

app.get('/', (req, res) => {
  const html = fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8');
  res.type('html').send(html.replace('__DBDESK_TOKEN__', TOKEN));
});
app.use(express.static(path.join(__dirname, 'public'), { index: false }));

app.use('/api', (req, res, next) => {
  if (req.get('x-dbdesk-token') !== TOKEN) return res.status(403).json({ error: 'Bad token' });
  next();
});

const wrap = (fn) => (req, res) =>
  Promise.resolve()
    .then(() => fn(req, res))
    .then((out) => res.json(out ?? { ok: true }))
    .catch((e) => res.status(e.status || 400).json({ error: e.message }));

app.get('/api/connections', wrap(() => loadConnections()));

app.post('/api/connections', wrap((req) => {
  const list = loadConnections();
  const c = req.body;
  if (!c.name || !c.engine) throw new Error('Name and engine are required.');
  if (!c.id) c.id = crypto.randomUUID();
  const i = list.findIndex((x) => x.id === c.id);
  if (i >= 0) list[i] = c; else list.push(c);
  saveConnections(list);
  return c;
}));

app.delete('/api/connections/:id', wrap((req) => {
  saveConnections(loadConnections().filter((c) => c.id !== req.params.id));
}));

app.post('/api/test', wrap(async (req) => {
  const d = await connect(req.body);
  try { await (d.ping ? d.ping() : d.query('SELECT 1')); } finally { await d.close(); }
  return { ok: true };
}));

app.post('/api/connect', wrap(async (req) => {
  const cfg = req.body.id ? loadConnections().find((c) => c.id === req.body.id) : req.body;
  if (!cfg) throw new Error('Unknown connection.');
  const merged = { ...cfg, ...(req.body.password ? { password: req.body.password } : {}) };
  const driver = await connect(merged);
  const sid = crypto.randomUUID();
  sessions.set(sid, driver);
  return { sid, engine: driver.engine, name: cfg.name, caps: driver.caps };
}));

app.post('/api/s/:sid/disconnect', wrap(async (req) => {
  const d = sessions.get(req.params.sid);
  sessions.delete(req.params.sid);
  if (d) await d.close();
}));

app.get('/api/s/:sid/tables', wrap((req) => session(req).listTables()));

app.post('/api/s/:sid/structure', wrap((req) => session(req).structure(req.body.table)));

app.post('/api/s/:sid/rows', wrap(async (req) => {
  const d = session(req);
  const { table, filters, sort, limit = 200, offset = 0 } = req.body;
  if (d.browse) {
    const lim = Math.min(Math.max(parseInt(limit, 10) || 200, 1), 5000);
    return cleanResult(await d.browse({ table, filters, sort, limit: lim, offset: Math.max(parseInt(offset, 10) || 0, 0) }));
  }
  const params = [];
  const where = buildWhere(d, filters, params);
  const order = sort && sort.column
    ? ` ORDER BY ${d.quote(sort.column)} ${sort.dir === 'desc' ? 'DESC' : 'ASC'}` : '';
  const lim = Math.min(Math.max(parseInt(limit, 10) || 200, 1), 5000);
  const off = Math.max(parseInt(offset, 10) || 0, 0);
  const ref = tableRef(d, table);
  const [data, count] = await Promise.all([
    d.query(`SELECT * FROM ${ref}${where}${order} LIMIT ${lim} OFFSET ${off}`, params),
    d.query(`SELECT COUNT(*) FROM ${ref}${where}`, params),
  ]);
  return { ...cleanResult(data), total: Number(count.rows[0][0]) };
}));

app.post('/api/s/:sid/query', wrap(async (req) => cleanResult(await session(req).query(req.body.sql, req.body.table))));

// ---------- documents, keys and points (MongoDB, Redis, Qdrant) ----------
function docDriver(req) {
  const d = session(req);
  if (!d.getDoc) throw new Error('This database edits rows in the grid, not as documents.');
  return d;
}
app.post('/api/s/:sid/doc/get', wrap((req) => docDriver(req).getDoc(req.body.table, req.body.id)));
app.post('/api/s/:sid/doc/save', wrap((req) => docDriver(req).saveDoc(req.body.table, req.body.id ?? null, req.body.doc)));
app.post('/api/s/:sid/doc/delete', wrap((req) => docDriver(req).deleteDocs(req.body.table, req.body.ids || [])));

// ---------- vector similarity search (pgvector, Qdrant) ----------
app.post('/api/s/:sid/vector/fields', wrap(async (req) => {
  const d = session(req);
  return d.vectorFields ? d.vectorFields(req.body.table) : [];
}));

function vectorText(v) {
  const arr = typeof v === 'string' ? JSON.parse(v.trim()) : v;
  if (!Array.isArray(arr) || !arr.length || arr.some((x) => typeof x !== 'number' || !Number.isFinite(x))) {
    throw new Error('Give the vector as a JSON array of numbers, e.g. [0.1, 0.2, 0.3].');
  }
  return arr;
}

app.post('/api/s/:sid/vector/search', wrap(async (req) => {
  const d = session(req);
  const { table, field, vector, fromId, k = 10, metric = 'cosine', filters } = req.body;
  if (d.similar) {
    return cleanResult(await d.similar({ table, field, k, filters, fromId,
      vector: vector === undefined || vector === null || vector === '' ? undefined : vectorText(vector) }));
  }
  if (d.engine !== 'postgres' || !d.vectorFields) throw new Error('This database has no vector search.');
  const fields = await d.vectorFields(table);
  const f = fields.find((x) => x.name === field);
  if (!f) throw new Error(`"${field}" is not a vector column.`);
  const op = { 'cosine': '<=>', 'l2': '<->', 'inner product': '<#>', 'l1': '<+>' }[metric];
  if (!op) throw new Error('Unknown distance: ' + metric);
  const params = ['[' + vectorText(vector).join(',') + ']'];
  const where = buildWhere(d, filters, params);
  const col = d.quote(field);
  const dist = `${col} ${op} $1::${f.base}`;
  const lim = Math.min(Math.max(parseInt(k, 10) || 10, 1), 1000);
  const r = await d.query(
    `SELECT ${dist} AS "_distance", * FROM ${tableRef(d, table)}${where ? where + ` AND ${col} IS NOT NULL` : ` WHERE ${col} IS NOT NULL`} ORDER BY ${dist} LIMIT ${lim}`,
    params);
  return cleanResult(r);
}));

app.post('/api/s/:sid/update', wrap(async (req) => {
  const d = session(req);
  const { table, key, changes } = req.body;
  const cols = Object.keys(changes || {});
  if (!cols.length) return { affected: 0 };
  const params = [];
  const set = cols.map((c) => {
    params.push(changes[c]);
    return `${d.quote(c)} = ${d.placeholder(params.length)}`;
  }).join(', ');
  const match = buildKeyMatch(d, key, params);
  const r = await d.query(`UPDATE ${tableRef(d, table)} SET ${set} WHERE ${match}`, params);
  if (r.affected !== 1) throw new Error(`Expected to change 1 row but changed ${r.affected}.`);
  return { affected: r.affected };
}));

app.post('/api/s/:sid/insert', wrap(async (req) => {
  const d = session(req);
  const { table, values } = req.body;
  const cols = Object.keys(values || {});
  const ref = tableRef(d, table);
  if (!cols.length) {
    const sql = d.engine === 'mysql' ? `INSERT INTO ${ref} () VALUES ()` : `INSERT INTO ${ref} DEFAULT VALUES`;
    return { affected: (await d.query(sql)).affected };
  }
  const params = cols.map((c) => values[c]);
  const sql = `INSERT INTO ${ref} (${cols.map(d.quote).join(', ')}) VALUES (${cols.map((_, i) => d.placeholder(i + 1)).join(', ')})`;
  return { affected: (await d.query(sql, params)).affected };
}));

app.post('/api/s/:sid/delete', wrap(async (req) => {
  const d = session(req);
  const { table, keys } = req.body;
  let affected = 0;
  for (const key of keys || []) {
    const params = [];
    const r = await d.query(`DELETE FROM ${tableRef(d, table)} WHERE ${buildKeyMatch(d, key, params)}`, params);
    affected += r.affected || 0;
  }
  return { affected };
}));

const server = app.listen(PORT, '127.0.0.1', () => {
  console.log(`dbdesk is running at http://127.0.0.1:${PORT}`);
  console.log(`Saved connections: ${STORE}`);
});

async function shutdown() {
  for (const d of sessions.values()) await d.close().catch(() => {});
  server.close(() => process.exit(0));
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
