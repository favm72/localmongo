// Helpers for testing Mongoose code against LocalMongo. Copy this file into your own project.
//
//   import { describe, it } from 'bun:test'
//   const lm = useLocalMongo()               // once per test file (registers the bun:test hooks)
//   it('...', async () => { const Product = lm.db.model('Product', productSchema); ... })
//
// * The first test starts a throwaway, in-memory LocalMongo server on a free port. Test files of
//   one `bun test` run share a process, so they share the server (it is stopped after each file
//   and started again for the next one).
// * `lm.db` is a Mongoose connection to a brand-new, empty database that is dropped after the
//   test. Register your models on it (`lm.db.model(name, schema)`) instead of on the global
//   `mongoose`, so every test has its own models, indexes and data.
// * `seedDatabase(lm.db, 'shop')` loads seed/shop/<collection>.json files into it.
//
// These tests never use your persistent development instance (port 27017): they start their own
// server, and they ignore MONGODB_URI on purpose, so no development data can leak into a test.

import { afterAll, afterEach, beforeAll, beforeEach } from 'bun:test';
import { existsSync, readdirSync, statSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';
import { EJSON } from 'bson'; // installed together with mongoose
import mongoose, { type Connection } from 'mongoose';

const here = import.meta.dir;
const SEED_DIR = join(here, '..', 'seed');

/** LOCALMONGO_EXE, the newest build in a parent folder's target/, or `localmongo` on the PATH. */
function findExecutable(): string {
  if (process.env.LOCALMONGO_EXE) return process.env.LOCALMONGO_EXE;
  const exe = process.platform === 'win32' ? 'localmongo.exe' : 'localmongo';
  for (let dir = here; ; dir = dirname(dir)) {
    const found = ['debug', 'release'].map((p) => join(dir, 'target', p, exe)).filter(existsSync);
    if (found.length) return found.sort((a, b) => statSync(b).mtimeMs - statSync(a).mtimeMs)[0]!;
    if (dirname(dir) === dir) return 'localmongo';
  }
}

interface Started {
  uri: string; // e.g. mongodb://127.0.0.1:61234/
  proc: Bun.Subprocess<'pipe', 'pipe', 'ignore'>;
  conn: Connection; // the shared connection (socket pool); each test uses its own database on it
}

let started: Promise<Started> | undefined;

/** Reads the first line the server prints: {"uri": "mongodb://127.0.0.1:61234/", "persistent": false, ...} */
async function readFirstLine(stream: ReadableStream<Uint8Array>): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let text = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (done) throw new Error('localmongo exited before reporting its port');
    text += decoder.decode(value, { stream: true });
    const end = text.indexOf('\n');
    if (end >= 0) {
      reader.releaseLock();
      return text.slice(0, end);
    }
  }
}

async function start(): Promise<Started> {
  const proc = Bun.spawn([findExecutable(), 'serve', '--in-memory', '--port', '0', '--exit-with-parent', '--log-level', 'warn'], {
    // stdin stays open: --exit-with-parent stops the server when this pipe closes, even if we crash.
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'ignore',
  });
  try {
    const ready = JSON.parse(await readFirstLine(proc.stdout));
    if (ready.persistent !== false) throw new Error('tests must run on an in-memory server');
    // A separate connection, not the global `mongoose` one, so the app code's own connection is untouched.
    const conn = await mongoose.createConnection(ready.uri).asPromise();
    return { uri: ready.uri, proc, conn };
  } catch (e) {
    proc.kill();
    throw e;
  }
}

/** The shared connection to the throwaway server (started on first use). */
export async function localMongo(): Promise<Connection> {
  started ??= start();
  return (await started).conn;
}

/** Connection string of the throwaway server, optionally with credentials: `serverUri('dev:dev')`. */
export async function serverUri(credentials?: string): Promise<string> {
  started ??= start();
  const { uri } = await started;
  return credentials ? uri.replace('mongodb://', `mongodb://${credentials}@`) : uri;
}

/** A new, empty database on the throwaway server. Drop it with `db.dropDatabase()` when done. */
export async function newTestDatabase(): Promise<Connection> {
  const conn = await localMongo();
  // useCache: false gives a fresh Connection object (and fresh model registry) every time.
  return conn.useDb(`t_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`, { useCache: false });
}

/** Loads seed/<source>/<collection>.json (Extended JSON: an array, or one document per line). */
export async function seedDatabase(db: Connection, source: string): Promise<void> {
  const folder = join(SEED_DIR, source);
  for (const file of readdirSync(folder).filter((f) => f.endsWith('.json')).sort()) {
    const text = (await Bun.file(join(folder, file)).text()).trim();
    const docs: Record<string, unknown>[] = text.startsWith('[')
      ? EJSON.parse(text)
      : text.split('\n').filter((l) => l.trim()).map((l) => EJSON.parse(l));
    // The raw driver collection: seed data is inserted as is, without schema casting.
    await db.collection(basename(file, '.json')).insertMany(docs as any);
  }
}

/** Stops the server. Registered by `useLocalMongo`, once per test file. */
export async function stopLocalMongo(): Promise<void> {
  if (!started) return;
  const { proc, conn } = await started;
  started = undefined;
  // Close the connection first: Mongoose's close() waits for a server that is already gone
  // (the node driver does not), so this order is the one that does not hang.
  await conn.close();
  proc.kill();
  await proc.exited;
}

/**
 * Call once at the top of a test file. Registers the hooks that start the server, give each test
 * a fresh database in `lm.db` (dropped afterwards) and stop the server after the last test.
 */
export function useLocalMongo(): { readonly db: Connection } {
  let db: Connection | undefined;
  beforeAll(async () => void (await localMongo())); // start the server before the first test's timer
  beforeEach(async () => {
    db = await newTestDatabase();
  });
  afterEach(async () => {
    await db?.dropDatabase();
    db = undefined;
  });
  afterAll(stopLocalMongo);
  return {
    get db() {
      if (!db) throw new Error('lm.db is only available inside a test');
      return db;
    },
  };
}
