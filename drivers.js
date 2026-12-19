'use strict';
// One small adapter per database engine. Each adapter exposes the same API:
//   listTables(), structure(table), query(sql, params), close()
// plus quote(identifier) and placeholder(index) for building safe SQL.

const fs = require('fs');
const net = require('net');

// ---------- SSH tunnel ----------
async function openTunnel(ssh, dstHost, dstPort) {
  const { Client } = require('ssh2');
  const conn = new Client();
  const auth = {
    host: ssh.host,
    port: Number(ssh.port) || 22,
    username: ssh.user,
    readyTimeout: 15000,
  };
  if (ssh.keyPath) {
    auth.privateKey = fs.readFileSync(expandHome(ssh.keyPath));
    if (ssh.passphrase) auth.passphrase = ssh.passphrase;
  } else if (ssh.password) {
    auth.password = ssh.password;
  } else if (process.env.SSH_AUTH_SOCK) {
    auth.agent = process.env.SSH_AUTH_SOCK;
  }
  await new Promise((resolve, reject) => {
    conn.once('ready', resolve).once('error', reject).connect(auth);
  });
  const server = net.createServer((sock) => {
    conn.forwardOut('127.0.0.1', 0, dstHost, Number(dstPort), (err, stream) => {
      if (err) return sock.destroy(err);
      sock.pipe(stream).pipe(sock);
      sock.on('error', () => stream.destroy());
      stream.on('error', () => sock.destroy());
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    host: '127.0.0.1',
    port: server.address().port,
    close() { server.close(); conn.end(); },
  };
}

function expandHome(p) {
  return p.startsWith('~') ? require('os').homedir() + p.slice(1) : p;
}

function sslOptions(cfg) {
  const mode = cfg.sslMode || 'disable';
  if (mode === 'disable') return undefined;
  const opts = { rejectUnauthorized: mode === 'verify' };
  if (cfg.sslCa) opts.ca = fs.readFileSync(expandHome(cfg.sslCa), 'utf8');
  return opts;
}

// ---------- PostgreSQL ----------
async function postgres(cfg, endpoint) {
  const { Client, types } = require('pg');
  // Return dates/timestamps/bigints as text so nothing is shifted or rounded.
  for (const oid of [1082, 1114, 1184, 20, 1700]) types.setTypeParser(oid, (v) => v);
  const client = new Client({
    host: endpoint.host,
    port: endpoint.port,
    user: cfg.user,
    password: cfg.password || undefined,
    database: cfg.database || undefined,
    ssl: sslOptions(cfg),
    connectionTimeoutMillis: 15000,
  });
  await client.connect();
  client.on('error', () => {});
  return {
    engine: 'postgres',
    caps: { kind: 'sql', groupBySchema: true, sort: true, cellEdit: true, docEdit: false, queryLang: 'sql' },
    // pgvector: the table's vector / halfvec columns, with their dimensions.
    async vectorFields(t) {
      const r = await client.query(`
        SELECT a.attname AS name, ty.typname AS base, format_type(a.atttypid, a.atttypmod) AS type
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_type ty ON ty.oid = a.atttypid
        WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped
          AND ty.typname IN ('vector', 'halfvec')
        ORDER BY a.attnum`, [t.schema || 'public', t.name]);
      return r.rows.map((c) => ({
        name: c.name, label: c.name, base: c.base,
        size: Number((/\((\d+)\)/.exec(c.type) || [])[1]) || null,
        metrics: ['cosine', 'l2', 'inner product', 'l1'],
      }));
    },
    quote: (id) => '"' + String(id).replace(/"/g, '""') + '"',
    placeholder: (i) => '$' + i,
    async listTables() {
      const r = await client.query(`
        SELECT table_schema AS schema, table_name AS name,
               CASE table_type WHEN 'VIEW' THEN 'view' ELSE 'table' END AS type
        FROM information_schema.tables
        WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
          AND table_schema NOT LIKE 'pg_toast%'
        ORDER BY table_schema = 'public' DESC, table_schema, table_name`);
      return r.rows;
    },
    async structure(t) {
      const schema = t.schema || 'public';
      const cols = await client.query(`
        SELECT c.column_name AS name,
               CASE WHEN c.data_type = 'USER-DEFINED' THEN c.udt_name
                    WHEN c.character_maximum_length IS NOT NULL
                      THEN c.data_type || '(' || c.character_maximum_length || ')'
                    ELSE c.data_type END AS type,
               c.is_nullable = 'YES' AS nullable,
               c.column_default AS "default",
               EXISTS (
                 SELECT 1 FROM information_schema.table_constraints tc
                 JOIN information_schema.key_column_usage k
                   ON k.constraint_name = tc.constraint_name
                  AND k.table_schema = tc.table_schema AND k.table_name = tc.table_name
                 WHERE tc.constraint_type = 'PRIMARY KEY'
                   AND tc.table_schema = c.table_schema AND tc.table_name = c.table_name
                   AND k.column_name = c.column_name) AS pk
        FROM information_schema.columns c
        WHERE c.table_schema = $1 AND c.table_name = $2
        ORDER BY c.ordinal_position`, [schema, t.name]);
      const idx = await client.query(
        `SELECT indexname AS name, indexdef AS definition FROM pg_indexes
         WHERE schemaname = $1 AND tablename = $2 ORDER BY indexname`, [schema, t.name]);
      return { columns: cols.rows, indexes: idx.rows };
    },
    async query(sql, params = []) {
      const started = Date.now();
      let res = await client.query({ text: sql, values: params, rowMode: 'array' });
      if (Array.isArray(res)) res = res[res.length - 1]; // several statements: show the last
      return {
        columns: (res.fields || []).map((f) => f.name),
        rows: res.rows || [],
        affected: res.rowCount,
        command: res.command,
        ms: Date.now() - started,
      };
    },
    close: () => client.end(),
  };
}

// ---------- MySQL / MariaDB ----------
async function mysql(cfg, endpoint) {
  const mysql2 = require('mysql2/promise');
  const conn = await mysql2.createConnection({
    host: endpoint.host,
    port: endpoint.port,
    user: cfg.user,
    password: cfg.password || undefined,
    database: cfg.database || undefined,
    ssl: sslOptions(cfg),
    dateStrings: true,
    supportBigNumbers: true,
    bigNumberStrings: true,
    multipleStatements: true,
    connectTimeout: 15000,
  });
  conn.on('error', () => {});
  return {
    engine: 'mysql',
    caps: { kind: 'sql', groupBySchema: false, sort: true, cellEdit: true, docEdit: false, queryLang: 'sql' },
    quote: (id) => '`' + String(id).replace(/`/g, '``') + '`',
    placeholder: () => '?',
    async listTables() {
      const [rows] = await conn.query(`
        SELECT table_schema AS \`schema\`, table_name AS name,
               IF(table_type = 'VIEW', 'view', 'table') AS type
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
           OR (DATABASE() IS NULL AND table_schema NOT IN
               ('mysql', 'information_schema', 'performance_schema', 'sys'))
        ORDER BY table_schema, table_name`);
      return rows;
    },
    async structure(t) {
      const [cols] = await conn.query(`
        SELECT column_name AS name, column_type AS type,
               is_nullable = 'YES' AS nullable, column_default AS \`default\`,
               column_key = 'PRI' AS pk, extra
        FROM information_schema.columns
        WHERE table_schema = COALESCE(?, DATABASE()) AND table_name = ?
        ORDER BY ordinal_position`, [t.schema || null, t.name]);
      const [idx] = await conn.query(
        `SHOW INDEX FROM ${t.schema ? this.quote(t.schema) + '.' : ''}${this.quote(t.name)}`);
      const byName = {};
      for (const i of idx) (byName[i.Key_name] ||= { name: i.Key_name, unique: !i.Non_unique, cols: [] }).cols.push(i.Column_name);
      return {
        columns: cols.map((c) => ({ ...c, nullable: !!c.nullable, pk: !!c.pk })),
        indexes: Object.values(byName).map((i) => ({
          name: i.name, definition: `${i.unique ? 'UNIQUE ' : ''}(${i.cols.join(', ')})`,
        })),
      };
    },
    async query(sql, params = []) {
      const started = Date.now();
      let [rows, fields] = await conn.query({ sql, values: params, rowsAsArray: true });
      // Several statements: mysql2 returns arrays of results; show the last one.
      if (Array.isArray(fields) && Array.isArray(fields[0])) {
        rows = rows[rows.length - 1];
        fields = fields[fields.length - 1];
      }
      if (!Array.isArray(rows)) {
        return { columns: [], rows: [], affected: rows.affectedRows, ms: Date.now() - started };
      }
      return { columns: (fields || []).map((f) => f.name), rows, affected: rows.length, ms: Date.now() - started };
    },
    close: () => conn.end(),
  };
}

// ---------- SQLite ----------
async function sqlite(cfg) {
  const Database = require('better-sqlite3');
  const db = new Database(expandHome(cfg.file), { fileMustExist: !cfg.create });
  db.defaultSafeIntegers(true); // keep 64-bit integers exact
  return {
    engine: 'sqlite',
    caps: { kind: 'sql', groupBySchema: false, sort: true, cellEdit: true, docEdit: false, queryLang: 'sql' },
    quote: (id) => '"' + String(id).replace(/"/g, '""') + '"',
    placeholder: () => '?',
    async listTables() {
      return db.prepare(`
        SELECT NULL AS schema, name, type FROM sqlite_master
        WHERE type IN ('table', 'view') AND name NOT LIKE 'sqlite_%'
        ORDER BY name`).all();
    },
    async structure(t) {
      const cols = db.prepare(`PRAGMA table_info(${this.quote(t.name)})`).all();
      const idx = db.prepare(`SELECT name, sql AS definition FROM sqlite_master
                              WHERE type = 'index' AND tbl_name = ?`).all(t.name);
      return {
        columns: cols.map((c) => ({
          name: c.name, type: c.type, nullable: !c.notnull, default: c.dflt_value, pk: Number(c.pk) > 0,
        })),
        indexes: idx.map((i) => ({ name: i.name, definition: i.definition || '(automatic)' })),
      };
    },
    async query(sql, params = []) {
      const started = Date.now();
      const trimmed = sql.trim().replace(/;\s*$/, '');
      let stmt;
      try {
        stmt = db.prepare(trimmed);
      } catch (e) {
        // Several statements in one go: run them all, nothing to show.
        if (!/more than one statement/i.test(e.message)) throw e;
        db.exec(sql);
        return { columns: [], rows: [], affected: null, ms: Date.now() - started };
      }
      if (stmt.reader) {
        stmt.raw(true);
        const rows = stmt.all(...params);
        return { columns: stmt.columns().map((c) => c.name), rows, affected: rows.length, ms: Date.now() - started };
      }
      const info = stmt.run(...params);
      return { columns: [], rows: [], affected: info.changes, ms: Date.now() - started };
    },
    close: () => db.close(),
  };
}

const DEFAULT_PORTS = { postgres: 5432, mysql: 3306, mongo: 27017, redis: 6379, qdrant: 6333 };

// Open a connection described by a saved connection config.
async function connect(cfg) {
  if (cfg.engine === 'sqlite') return sqlite(cfg);
  const nosql = require('./nosql');
  const factory = { postgres, mysql, mongo: nosql.mongo, redis: nosql.redis, qdrant: nosql.qdrant }[cfg.engine];
  if (!factory) throw new Error(`Unknown engine: ${cfg.engine}`);
  const host = cfg.host || '127.0.0.1';
  const port = Number(cfg.port) || DEFAULT_PORTS[cfg.engine];
  let tunnel = null;
  let endpoint = { host, port };
  // A MongoDB connection string (e.g. mongodb+srv://...) picks its own servers, so it can't use the tunnel.
  const usesUri = cfg.engine === 'mongo' && cfg.uri && cfg.uri.trim();
  if (cfg.ssh && cfg.ssh.enabled && !usesUri) {
    tunnel = await openTunnel(cfg.ssh, host, port);
    endpoint = { host: tunnel.host, port: tunnel.port };
  }
  try {
    const driver = await factory(cfg, endpoint);
    const close = driver.close;
    driver.close = async () => {
      try { await close(); } finally { if (tunnel) tunnel.close(); }
    };
    return driver;
  } catch (e) {
    if (tunnel) tunnel.close();
    throw e;
  }
}

module.exports = { connect };
