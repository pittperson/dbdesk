# dbdesk

A small local database client that runs on your computer and opens in your browser.

| Kind | Databases |
| --- | --- |
| SQL | PostgreSQL, MySQL / MariaDB, SQLite |
| NoSQL | MongoDB (documents), Redis (keys) |
| Vector | PostgreSQL with **pgvector**, **Qdrant** |

SSH tunnels and SSL work for every network database.

## Run it

Needs Node.js 18 or newer.

```bash
cd dbdesk
npm install
npm start
```

Then open http://127.0.0.1:4870.

## What it does

- Saved connections: host/port/user/password/database, SSL (off / require / verify with an optional CA file),
  and **SSH tunnels** (password, private key, or your running ssh-agent).
- **Several connections at once.** The sidebar always lists every saved connection. Click one to connect;
  it stays open and unfolds to show its tables, grouped by schema. Click any table under any open connection
  to jump straight to it. Click the current connection again to fold it, and **×** to disconnect.
  Open connections also appear as tabs along the top (Ctrl/Cmd+Alt+1–9 jumps to one). Each keeps its own
  table, filters, unsaved edits (shown with a dot), SQL and results.
- A search box filters tables across every open connection.
- **Data** tab: paged rows, click a header to sort, a filter (`=`, `!=`, `contains`, `<`, `>`, `is null`…),
  double-click a cell to edit, **Set NULL**, **+ Row**, click row numbers to select and delete.
  Nothing is written until you press **Save**. Editing needs a primary key. Tables without one are read-only here
  (use the SQL tab).
- **Structure** tab: columns, types, nullability, defaults, primary key, indexes.
- **SQL** tab: run any SQL with Ctrl/Cmd+Enter (select text to run just that part), then export results to CSV.

## NoSQL

- **MongoDB.** Connect with host/port/user/password, or paste a connection string
  (`mongodb+srv://…` for Atlas). The sidebar lists collections grouped by database. Rows show each
  document's top-level fields, and a blank cell means the field isn't in that document. Double-click a row to
  edit the whole document as JSON (Extended JSON: `{"$oid": …}`, `{"$date": …}`). **+ Document**
  inserts one. Filters understand numbers, `true`/`false` and JSON. The **Query** tab runs mongosh-style commands:
  `db.users.find({age: {$gt: 30}}).sort({name: 1})`, `aggregate`, `insertOne`, `updateMany`,
  `show dbs`, `db.getSiblingDB("other")…`. A connection string can't go through an SSH tunnel.
- **Redis.** Each logical database (db0, db1…) is an item in the sidebar. Keys are listed with their type,
  TTL, size and a value preview. Filter with `=` and a pattern (`user:*`) or with `contains`. Double-click a key to
  edit it as `{key, type, ttl, value}` (string, hash, list, set, zset; changing `key` renames it).
  The **Commands** tab runs one Redis command per line. Browsing stops listing after 100,000 matching keys.

## Vector search

- **pgvector.** Tables with `vector` or `halfvec` columns get a **≈ Similar** button. Paste a query vector
  (`[0.1, 0.2, …]`) or select one row and click **Use selected row**. Pick cosine, L2, inner product or L1
  distance and how many results you want. Any filter you've set also applies, so you can say
  "the 10 nearest *in category X*".
- **Qdrant.** Collections list their points (id plus payload fields). **≈ Similar** searches with a vector
  or with a selected point, using the collection's own distance. Results are ranked by score, and you can
  double-click any result to edit it. **+ Point** adds one, and the **REST** tab sends any Qdrant API call
  (`POST /collections/…/points/search` followed by a JSON body). Put your API key in the password field.
- dbdesk doesn't turn text into vectors. You need to supply the vector, or search from an existing row or point.
- Not supported yet: MongoDB Atlas Vector Search, Redis vector search, and vector types in MySQL and SQLite.

## Security notes

- The server listens on `127.0.0.1` only, and every API call needs a random token issued at startup,
  so other websites in your browser can't reach your databases through it.
- Saved connections live in `~/.dbdesk/connections.json` (file mode 600). Passwords are stored **in plain text**
  there unless you untick "Save password", in which case you're asked each time you connect.
- The MongoDB **Query** tab runs what you type as JavaScript inside dbdesk (like mongosh does), with a 5-second
  limit. That's no more access than the database connection already gives you, but only paste code you trust.
- Settings: `DBDESK_PORT` (default 4870), `DBDESK_HOME` (default `~/.dbdesk`).
