// Helpers for testing against LocalMongo. Copy this file into your own project.
//
//   const { after, it } = require('node:test')   // or: import { after, it } from 'node:test'
//   after(stopLocalMongo)                         // once per test file
//   it('...', async (t) => { const db = await testDatabase(t); ... })
//
// * The first call starts a throwaway, in-memory LocalMongo server on a free port. It is shared by
//   the tests of the same process: `node --test` runs every test file in its own process, so each
//   file gets its own server and files run in parallel without touching each other.
// * `testDatabase(t)` gives a brand-new, empty database and drops it when the test ends.
// * `seedDatabase(db, 'shop')` loads seed/shop/<collection>.json files into it.
//
// These tests never use your persistent development instance (port 27017): they start their own
// server, and they ignore MONGODB_URI on purpose, so no development data can leak into a test.

import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, join, basename } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { EJSON } from 'bson';
import { MongoClient } from 'mongodb';

const here = dirname(fileURLToPath(import.meta.url));
const SEED_DIR = join(here, '..', 'seed');

/** LOCALMONGO_EXE, the newest build in a parent folder's target/, or `localmongo` on the PATH. */
function findExecutable() {
  if (process.env.LOCALMONGO_EXE) return process.env.LOCALMONGO_EXE;
  const exe = process.platform === 'win32' ? 'localmongo.exe' : 'localmongo';
  for (let dir = here; ; dir = dirname(dir)) {
    const found = ['debug', 'release'].map((p) => join(dir, 'target', p, exe)).filter(existsSync);
    if (found.length) return found.sort((a, b) => statSync(b).mtimeMs - statSync(a).mtimeMs)[0];
    if (dirname(dir) === dir) return 'localmongo';
  }
}

let started; // Promise<{ proc, client }>, created on first use

async function start() {
  const proc = spawn(findExecutable(), ['serve', '--in-memory', '--port', '0', '--exit-with-parent', '--log-level', 'warn'], {
    // stdin stays open: --exit-with-parent stops the server when this pipe closes, even if we crash.
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  try {
    const lines = createInterface({ input: proc.stdout });
    const line = await Promise.race([
      new Promise((resolve) => lines.once('line', resolve)),
      new Promise((_, reject) => proc.once('error', reject)),
      new Promise((_, reject) => proc.once('exit', () => reject(new Error('localmongo exited before reporting its port')))),
    ]);
    lines.close();
    const ready = JSON.parse(line); // {"uri": "mongodb://127.0.0.1:61234/", "persistent": false, ...}
    if (ready.persistent !== false) throw new Error('tests must run on an in-memory server');
    return { proc, client: await new MongoClient(ready.uri).connect() };
  } catch (e) {
    proc.kill();
    throw e;
  }
}

/** The shared client of the throwaway server (started on first use). */
export async function localMongo() {
  started ??= start();
  return (await started).client;
}

/** A new, empty database that is dropped when the test `t` ends. */
export async function testDatabase(t) {
  const client = await localMongo();
  const db = client.db(`t_${randomUUID().replaceAll('-', '').slice(0, 12)}`);
  t.after(() => db.dropDatabase());
  return db;
}

/** Loads seed/<source>/<collection>.json (Extended JSON: an array, or one document per line). */
export async function seedDatabase(db, source) {
  const folder = join(SEED_DIR, source);
  for (const file of readdirSync(folder).filter((f) => f.endsWith('.json')).sort()) {
    const text = readFileSync(join(folder, file), 'utf8').trim();
    const docs = text.startsWith('[')
      ? EJSON.parse(text)
      : text.split('\n').filter((l) => l.trim()).map((l) => EJSON.parse(l));
    await db.collection(basename(file, '.json')).insertMany(docs);
  }
}

/** Stops the server. Call it once per test file, in `after(...)`. */
export async function stopLocalMongo() {
  if (!started) return;
  const { proc, client } = await started;
  started = undefined;
  // Stop the server first, then close the client: the OS resets the connections, so no sockets
  // are left waiting in TIME_WAIT (this matters in very large suites).
  proc.kill();
  await new Promise((resolve) => (proc.exitCode !== null ? resolve() : proc.once('exit', resolve)));
  await client.close();
}
