# LocalMongo

A lightweight, MongoDB-compatible database for local development and end-to-end tests: the
MongoDB equivalent of SQL Server LocalDB, written in Rust.

LocalMongo speaks the real **MongoDB wire protocol**, so the official drivers (C#, Node.js, Python,
Java, Go, Rust, ...) connect to it with a normal connection string and no code changes. Point the
same code at a real MongoDB server when you deploy.

- **Fast and small:** an in-memory instance starts in about 20 ms and idles at about 10 MB of RAM
  (release build, Windows 11). Single 6.5 MB executable, no dependencies.
- **Named instances**, like `sqllocaldb`: `localmongo start` and you have `mongodb://127.0.0.1:27017/`.
- **Throwaway test servers**: `localmongo serve --in-memory --port 0 --seed ./seed` gives every
  test run its own empty, seeded database on a free port.
- **Persistent or in-memory storage**: instances keep their data in a single ACID file
  ([redb](https://github.com/cberner/redb)); test servers can stay in memory.

## Quick start

```powershell
cargo build --release            # produces target/release/localmongo(.exe)

localmongo start                 # creates and starts the "default" instance on port 27017
# Instance 'default' started (pid 1234).
# Connection string: mongodb://127.0.0.1:27017/
```

```csharp
var client = new MongoClient("mongodb://127.0.0.1:27017/");
var users = client.GetDatabase("app").GetCollection<User>("users");
await users.InsertOneAsync(new User { Name = "Ana" });
```

```powershell
localmongo stop
```

## CLI

| Command | What it does |
|---|---|
| `localmongo start [name]` | Starts an instance in the background (`default` is created automatically). |
| `localmongo stop [name]` | Stops it cleanly (sends the standard `shutdown` command). |
| `localmongo create <name> [--port N]` | Creates a named instance. `default` gets 27017; others get the next free port. |
| `localmongo list` | Lists instances, status, port and connection string. |
| `localmongo info [name]` | Shows the process id, data file, log file and size. |
| `localmongo delete <name> [--force]` | Deletes an instance and its data. |
| `localmongo import <file> --db D -c C [--drop] [--instance N \| --uri U]` | Imports Extended JSON (an array, or one document per line). |
| `localmongo export --db D -c C [-o file] [--json-array] [--query '{...}']` | Exports a collection as Extended JSON. |
| `localmongo serve [options]` | Runs a server in the foreground (see below). |

`serve` options:

| Option | Meaning |
|---|---|
| `--port N` | Port to listen on; `0` picks a free one. Default 27017. |
| `--in-memory` | Keep data in memory only (the default unless `--data-dir` or `--instance` is given). |
| `--data-dir DIR` | Persist to `DIR/data.redb`. |
| `--instance NAME` | Serve a named instance (its port and data file). |
| `--seed DIR` | Load `DIR/<database>/<collection>.json` at startup. |
| `--no-fsync` | Faster disk writes; a crash can lose the most recent commits. |
| `--exit-with-parent` | Stop when standard input is closed. A test harness starts the server with a piped stdin and never writes to it; when the harness exits or crashes, the OS closes the pipe and the server stops, so none is left behind. Not for named instances. |
| `--bind ADDR` | Address to bind (default `127.0.0.1`). |
| `--log-level L` | `error`, `warn`, `info` (default), `debug`, `trace`. |

When the server is ready, `serve` prints one JSON line to stdout, which test harnesses can read:

```json
{"uri":"mongodb://127.0.0.1:64022/","port":64022,"pid":3104,"persistent":false,"dataFile":null}
```

Instances live in `%LOCALAPPDATA%\localmongo\instances\<name>\` (or `$LOCALMONGO_HOME`), with
`instance.json`, `data.redb`, a pid file while running, and `logs/localmongo.log`.

## Using it in end-to-end tests

Tests should never use your persistent development instance (port 27017): its data would leak
into them. The recommended setup is **one throwaway in-memory server for the whole test run and a
fresh database per test**:

- the test run starts `localmongo serve --in-memory --port 0 --exit-with-parent` once and reads the
  port from the ready line (the OS picks a free port, so parallel runs never collide);
- every test creates its own database (`t_<guid>`) on that server and drops it afterwards, so tests
  can run in parallel without conflicts or cleanup code;
- `--exit-with-parent` makes the server stop by itself if the test run crashes or is killed.

Ready-to-copy examples, each with 11-19 tests:

| Language | Example | Run it |
|---|---|---|
| .NET (xUnit) | [tests/clients/dotnet-tests](tests/clients/dotnet-tests) | `dotnet test` |
| Python (pytest) | [tests/clients/python-tests](tests/clients/python-tests) | `uv run pytest` (or `-n 4` for parallel workers) |
| Node.js (`node --test`) | [tests/clients/node-tests](tests/clients/node-tests) | `npm test` |
| Bun + TypeScript + Mongoose | [tests/clients/bun-mongoose-tests](tests/clients/bun-mongoose-tests) | `bun test` |

```csharp
// .NET: the base class gives every test its own empty database on the shared server
public class OrderTests : LocalMongoTest
{
    [Fact]
    public async Task Creates_an_order()
    {
        var orders = Db.GetCollection<Order>("orders");
        // ...
    }
}
```

```python
# Python: the `db` fixture is a fresh database on the shared server
def test_creates_an_order(db):
    db.orders.insert_one({"customer": "Ana"})
```

Set `LOCALMONGO_EXE` to point at the executable if it is not under `target/debug`, `target/release`
or on the `PATH`.

Why one server per test run and one database per test, rather than a server per test: starting a
server costs about 4 ms and a fresh database about 0.3 ms, and a server per test also leaves
sockets in `TIME_WAIT` on Windows. A server per test remains an option for tests that need full
server isolation. The test helpers ignore `MONGODB_URI`, check that the server reports
`persistent: false`, and never touch or stop your persistent development instance.

### Rust (in-process)

```rust
use std::sync::Arc;
use localmongo_engine::Engine;
use localmongo_server::{Server, ServerConfig};

let server = Server::start(Arc::new(Engine::in_memory()), ServerConfig::default()).await?;
let client = mongodb::Client::with_uri_str(server.uri()).await?;
```

### Seed data

`--seed ./seed` loads every `seed/<database>/<collection>.json`. Files may be a JSON array or
newline-delimited JSON, in canonical or relaxed Extended JSON
(`{"$oid": "..."}`, `{"$date": "2024-01-02T03:04:05Z"}`, `{"$numberLong": "5"}`).

## What is supported

LocalMongo reports itself as a **standalone MongoDB 7.0** server (wire version 21).

**Commands:** `hello`/`isMaster`, `ping`, `buildInfo`, `find`, `getMore`, `killCursors`, `insert`,
`update`, `delete`, `findAndModify`, `count`, `distinct`, `aggregate`, `createIndexes`,
`listIndexes`, `dropIndexes`, `create`, `drop`, `dropDatabase`, `listDatabases`,
`listCollections`, `renameCollection`, `collStats`, `dbStats`, `serverStatus`, `validate`,
`explain` (simplified), `shutdown`, sessions (`endSessions`, ...), plus the diagnostics drivers and
tools call (`getParameter`, `hostInfo`, `getLog`, `whatsmyuri`, `connectionStatus`, ...).

**Query operators:** `$eq $ne $gt $gte $lt $lte $in $nin $and $or $nor $not $exists $type $regex
$mod $size $all $elemMatch $expr`, with MongoDB's semantics for dotted paths, arrays, `null` vs
missing, cross-type number comparison and type brackets.

**Projections:** inclusion/exclusion, dotted paths, computed fields (aggregation expressions),
`$slice`, `$elemMatch`.

**Update operators:** `$set $unset $inc $mul $rename $setOnInsert $min $max $currentDate $push
($each $slice $sort $position) $addToSet $pop $pull $pullAll $bit`, positional `$`, `$[]`,
`$[identifier]` with `arrayFilters`, replacement documents, pipeline-style updates and upserts.

**Aggregation stages:** `$match $project $addFields/$set $unset $sort $skip $limit $group $count
$unwind $lookup` (both forms) `$replaceRoot/$replaceWith $sortByCount $facet $sample $unionWith
$out $merge`.

**Aggregation expressions:** field paths and variables (`$$ROOT`, `$$NOW`, `$$REMOVE`, `$let`),
arithmetic, comparison, boolean, `$cond $ifNull $switch`, strings (`$concat $toLower $toUpper
$substr* $strLen* $split $trim $indexOfCP $regexMatch $regexFind $replaceAll` ...), arrays
(`$size $arrayElemAt $filter $map $reduce $in $slice $concatArrays $first $last $range` and set
operators), objects (`$mergeObjects $objectToArray $arrayToObject $getField`), conversions
(`$convert $toString $toInt $toLong $toDouble $toBool $toObjectId $toDate $type`), and dates
(`$year $month $dayOfMonth $hour $dayOfWeek $week $dateToString $dateFromString $dateAdd
$dateSubtract $dateDiff`). Accumulators: `$sum $avg $min $max $first $last $push $addToSet $count
$mergeObjects $stdDevPop $stdDevSamp`.

**Indexes:** single-field, compound and multikey; `unique`, `sparse`, `partialFilterExpression`,
TTL (`expireAfterSeconds`, swept every 60 s). Duplicate keys fail with the real `E11000` error
(`keyPattern`/`keyValue`), so drivers raise their usual duplicate-key exceptions. Equality, `$in`
and range queries on the first field of an index use the index.

## Transactions

Multi-document transactions work with every driver: `session.withTransaction(...)`, Mongoose's
`connection.transaction(...)`, the C# `WithTransactionAsync`, PyMongo's `start_transaction`, and
explicit commit/abort. Inside a transaction you can run `find`, `aggregate`, `distinct`, `insert`,
`update`, `delete`, `findAndModify`, and create collections and indexes on collections the
transaction itself creates; other commands fail with `OperationNotSupportedInTransaction`, as on MongoDB.

To make this possible LocalMongo presents itself as a **single-node replica set** named `rs0`
(the C# driver, for one, refuses to start a transaction on a standalone server), so `retryWrites`
also works. Connection strings do not need `replicaSet=rs0`. Start with `--standalone` to get a
plain standalone server back, or `--repl-set NAME` to rename the set.

How it behaves, compared with MongoDB:

| | |
|---|---|
| Isolation | Snapshot: a transaction reads its own writes; nobody else sees them before commit. |
| Conflicts | First committer wins. A transaction that changed a document someone else changed meanwhile fails with `WriteConflict` and the `TransientTransactionError` label, so `withTransaction` retries it. The conflict is reported at the transaction's next write or at commit. |
| Errors | Like MongoDB, any error inside a transaction (a duplicate key, say) aborts it. |
| Commit | All changes of all collections are applied and persisted in one atomic step. |
| Lifetime | 60 seconds, like `transactionLifetimeLimitSeconds`. |
| Snapshot point | Taken per collection, the first time the transaction uses it (MongoDB takes it at the start). |
| Cost | The first use of a collection copies it: about 1.5 ms for 1,000 documents, 12 ms for 10,000, 140 ms for 100,000, so keep transactions to test-sized data. |

Create collections *before* a transaction when you can: Mongoose builds indexes outside the
transaction, so a `create` inside it can find the collection already there, which aborts it, as on MongoDB.

## Users

Real applications connect with `mongodb://user:password@host/db`. A driver then runs a SCRAM
exchange and also *verifies the server's signature*, which only a server that knows the password
can produce, so LocalMongo cannot simply ignore credentials: the user has to exist. Create it once:

```powershell
localmongo user add dev dev                  # on the running "default" instance (also: --instance NAME or --uri)
localmongo serve --in-memory --user dev:dev  # or when starting a server (repeatable)
localmongo user list
localmongo user remove dev
```

or from any driver/shell with `createUser`, `updateUser`, `dropUser` and `usersInfo` (the same
commands as MongoDB). Users are stored in `admin.system.users` in MongoDB's format, so a persistent
instance keeps them. SCRAM-SHA-256 and SCRAM-SHA-1 are supported.

Two conveniences differ from MongoDB, on purpose: authentication is **never required**, and the
user is found whatever `authSource` the URI uses (`mongodb://dev:dev@host/mydb` defaults the
authentication database to `mydb`, while the user usually lives in `admin`). A wrong password or an
unknown user still fails with `Authentication failed.` like on a real server.

## Known limitations

- **No change streams.** They need an oplog, which LocalMongo does not keep (see
  [Transactions](#transactions) for what the replica-set mode covers).
- **Authentication is accepted, never enforced; no TLS.** A connection string with
  `user:password@` works (see [Users](#users)), but a connection without credentials can do
  everything, and roles are stored but not checked. It binds to `127.0.0.1` by default.
- **Data is held in memory.** The data file makes it durable, but the whole working set is loaded
  at startup, which suits development and test data sizes.
- Collations, text search (`$text`), geospatial queries and `$where`/JavaScript aren't supported.
  Text, geo and hashed index *definitions* are accepted but not used.
- Regular expressions use Rust's `regex` engine: no look-around or back-references.
- `Decimal128` values are stored exactly, but arithmetic on them is done as `double`.
- Dates in expressions are UTC (the `timezone` arguments are ignored).
- Views, capped collections, time-series collections and `explain` plans are not implemented.

## Project layout

```
crates/wire     MongoDB wire protocol (OP_MSG, OP_QUERY/OP_REPLY) framing
crates/engine   storage (memory / redb), catalog, query, update, aggregation, indexes
crates/server   TCP server, command handlers, cursors
crates/cli      the `localmongo` executable (instances, serve, import/export)
tests/clients         small client projects that use LocalMongo through the official drivers:
  *-app               Python, Node.js and .NET programs that use your persistent instance and report which features work
  *-tests             pytest, node --test, xUnit and Bun + Mongoose examples that use a throwaway in-memory server
```

## Running the tests

```powershell
cargo test --workspace                     # engine unit tests + official Rust driver tests
./tests/clients/run-all.ps1                # the seven client projects: feature matrix + test suites
```

Each `*-app` check is either **core** (LocalMongo supports it) or a known **gap**. The matrix shows
`ok` for a passing core check, `FAIL` for a regression (the run exits with code 1), `-` for a gap
that is still missing, and `NEW` for a gap that now works (promote it to a core check). Run one
project on its own from its folder, for example `uv run main.py`, `node main.js` or `dotnet run`
for the apps, with `--uri` to point them at another server. Set `VERBOSE=1` to print the stack
trace of a failed core check.

## License

[MIT](LICENSE)
