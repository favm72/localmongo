// Runs the official MongoDB Node.js driver against LocalMongo and reports which features work.
//
//   node main.js                                   # your regular, persistent "default" instance (port 27017)
//   node main.js --uri mongodb://127.0.0.1:28000/  # another running server
//   node main.js --json results.json               # also writes the results as JSON
//   node main.js --only gap.                       # runs only checks whose name contains the text
//
// This is a regular client of the persistent development instance: if nothing listens on 27017 it
// runs `localmongo start` first, and it never stops the instance. It only touches its own database
// (clients_node), which it drops after every check. For tests with throwaway servers, see
// ../node-tests.
//
// Every check is either "core" (LocalMongo supports it: a failure is a regression) or a known gap
// (LocalMongo does not support it yet: a failure is expected, a pass means the gap was closed).

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync, statSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { Readable, Writable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { Binary, Decimal128, GridFSBucket, Long, MongoBulkWriteError, MongoClient, MongoServerError, ObjectId, UUID } from 'mongodb';

const DB_NAME = 'clients_node';
const DRIVER_VERSION = createRequire(import.meta.url)('mongodb/package.json').version;

/** @type {{name: string, gap: string | null, fn: (db: import('mongodb').Db, client: MongoClient) => Promise<void>}[]} */
const CHECKS = [];
const check = (name, fn) => CHECKS.push({ name, gap: null, fn });
const gap = (name, gapDescription, fn) => CHECKS.push({ name, gap: gapDescription, fn });

const strip = (docs) => docs.map(({ _id, ...rest }) => rest);
const field = (key) => (docs) => docs.map((d) => d[key]);

// ------------------------------------------------------------------------------------------------
// Core features
// ------------------------------------------------------------------------------------------------

check('connect.handshake', async (db, client) => {
  const admin = client.db('admin');
  assert.equal((await admin.command({ ping: 1 })).ok, 1);
  const hello = await admin.command({ hello: 1 });
  assert.ok(hello.isWritablePrimary, 'hello.isWritablePrimary');
  assert.ok(hello.maxWireVersion >= 17, `maxWireVersion ${hello.maxWireVersion}`);
  const { version } = await admin.command({ buildInfo: 1 });
  assert.match(version, /^7\./, 'buildInfo version');
});

check('crud.insert_find', async (db) => {
  const c = db.collection('people');
  const res = await c.insertOne({ name: 'Ana', age: 31 });
  assert.ok(res.insertedId instanceof ObjectId, 'insertOne generates an ObjectId');
  const many = await c.insertMany([{ name: 'Bob', age: 25 }, { name: 'Cy', age: 40 }]);
  assert.equal(many.insertedCount, 2, 'insertMany');
  assert.equal((await c.findOne({ _id: res.insertedId })).name, 'Ana', 'findOne by _id');
  assert.equal(await c.findOne({ name: 'nobody' }), null, 'findOne miss');
});

check('crud.query_operators', async (db) => {
  const c = db.collection('products');
  await c.insertMany([
    { sku: 'A1', price: 10, tags: ['red', 'small'], stock: { qty: 5 } },
    { sku: 'A2', price: 25, tags: ['blue'], stock: { qty: 0 } },
    { sku: 'B1', price: 40, tags: ['red', 'large'] },
    { sku: 'B2', price: 55, tags: [], stock: { qty: 12 }, discontinued: true },
  ]);
  const skus = async (filter, opts = {}) => field('sku')(await c.find(filter, { sort: { sku: 1 }, ...opts }).toArray());
  assert.deepEqual(await skus({ price: { $gte: 25, $lt: 55 } }), ['A2', 'B1'], '$gte/$lt');
  assert.deepEqual(await skus({ sku: { $in: ['A1', 'B2'] } }), ['A1', 'B2'], '$in');
  assert.deepEqual(await skus({ tags: 'red' }), ['A1', 'B1'], 'array contains');
  assert.deepEqual(await skus({ sku: /^b/i }), ['B1', 'B2'], 'regex literal');
  assert.deepEqual(await skus({ stock: { $exists: false } }), ['B1'], '$exists');
  assert.deepEqual(await skus({ 'stock.qty': { $gt: 1 } }), ['A1', 'B2'], 'dotted path');
  assert.deepEqual(await skus({ tags: { $size: 0 } }), ['B2'], '$size');
  assert.deepEqual(await skus({ $or: [{ price: 10 }, { discontinued: true }] }), ['A1', 'B2'], '$or');
  assert.deepEqual(await skus({ $expr: { $gt: ['$price', 30] } }), ['B1', 'B2'], '$expr');
  assert.deepEqual(await skus({}, { sort: { price: -1 }, skip: 1, limit: 2 }), ['B1', 'A2'], 'sort/skip/limit');
  const proj = await c.findOne({ sku: 'A1' }, { projection: { _id: 0, sku: 1, 'stock.qty': 1 } });
  assert.deepEqual(proj, { sku: 'A1', stock: { qty: 5 } }, 'projection');
});

check('crud.cursor_getmore', async (db) => {
  const c = db.collection('many');
  await c.insertMany(Array.from({ length: 250 }, (_, i) => ({ i })));
  const seen = [];
  for await (const d of c.find({}).sort({ i: 1 }).batchSize(20)) seen.push(d.i);
  assert.deepEqual(seen, Array.from({ length: 250 }, (_, i) => i), 'all 250 docs through getMore');
  const cur = c.find({}).batchSize(10);
  await cur.next();
  await cur.close(); // killCursors
});

check('crud.update', async (db) => {
  const c = db.collection('counters');
  await c.insertMany([{ _id: 'a', n: 1, tier: 'free' }, { _id: 'b', n: 2, tier: 'free' }]);
  let r = await c.updateOne({ _id: 'a' }, { $inc: { n: 5 }, $set: { touched: true } });
  assert.deepEqual([r.matchedCount, r.modifiedCount], [1, 1], 'updateOne counts');
  assert.equal((await c.findOne({ _id: 'a' })).n, 6, '$inc');
  r = await c.updateMany({ tier: 'free' }, { $set: { tier: 'pro' }, $currentDate: { at: true } });
  assert.equal(r.modifiedCount, 2, 'updateMany');
  r = await c.updateOne({ _id: 'z' }, { $set: { n: 0 }, $setOnInsert: { new: true } }, { upsert: true });
  assert.equal(r.upsertedId, 'z', 'upsert id');
  assert.equal((await c.findOne({ _id: 'z' })).new, true, '$setOnInsert');
  await c.updateOne({ _id: 'a' }, { $unset: { touched: '' }, $rename: { tier: 'plan' } });
  const doc = await c.findOne({ _id: 'a' });
  assert.ok(!('touched' in doc) && doc.plan === 'pro', `$unset/$rename: ${JSON.stringify(doc)}`);
  await c.updateOne({ _id: 'b' }, [{ $set: { double: { $multiply: ['$n', 2] } } }]);
  assert.equal((await c.findOne({ _id: 'b' })).double, 4, 'pipeline update');
});

check('crud.replace', async (db) => {
  const c = db.collection('replace');
  await c.insertOne({ _id: 1, a: 1, b: 2 });
  const r = await c.replaceOne({ _id: 1 }, { c: 3 });
  assert.equal(r.modifiedCount, 1, 'replaceOne');
  assert.deepEqual(await c.findOne({ _id: 1 }), { _id: 1, c: 3 }, 'replaced document');
});

check('crud.find_and_modify', async (db) => {
  const c = db.collection('jobs');
  await c.insertMany([0, 1, 2].map((i) => ({ _id: i, state: 'queued', prio: i })));
  const doc = await c.findOneAndUpdate({ state: 'queued' }, { $set: { state: 'running' } }, { sort: { prio: -1 }, returnDocument: 'after' });
  assert.deepEqual([doc._id, doc.state], [2, 'running'], 'findOneAndUpdate after');
  assert.equal((await c.findOneAndDelete({ _id: 0 }))._id, 0, 'findOneAndDelete');
  assert.equal((await c.findOneAndReplace({ _id: 1 }, { state: 'done' })).state, 'queued', 'findOneAndReplace returns before');
});

check('crud.delete', async (db) => {
  const c = db.collection('trash');
  await c.insertMany(Array.from({ length: 9 }, (_, i) => ({ k: i % 3 })));
  assert.equal((await c.deleteOne({ k: 0 })).deletedCount, 1, 'deleteOne');
  assert.equal((await c.deleteMany({ k: 1 })).deletedCount, 3, 'deleteMany');
  assert.equal(await c.countDocuments(), 5, 'remaining');
});

check('crud.array_updates', async (db) => {
  const c = db.collection('arrays');
  await c.insertOne({ _id: 1, scores: [5, 8], tags: ['a'], items: [{ n: 'x', q: 1 }, { n: 'y', q: 2 }] });
  await c.updateOne({ _id: 1 }, { $push: { scores: { $each: [9, 1], $sort: -1, $slice: 3 } } });
  await c.updateOne({ _id: 1 }, { $addToSet: { tags: { $each: ['a', 'b'] } } });
  await c.updateOne({ _id: 1 }, { $pull: { scores: { $lt: 6 } } });
  await c.updateOne({ _id: 1, 'items.n': 'x' }, { $inc: { 'items.$.q': 10 } });
  await c.updateOne({ _id: 1 }, { $set: { 'items.$[it].flag': true } }, { arrayFilters: [{ 'it.q': { $gte: 2 } }] });
  const doc = await c.findOne({ _id: 1 });
  assert.deepEqual(doc.scores, [9, 8], '$push $each/$sort/$slice + $pull');
  assert.deepEqual(doc.tags, ['a', 'b'], '$addToSet $each');
  assert.deepEqual(doc.items, [{ n: 'x', q: 11, flag: true }, { n: 'y', q: 2, flag: true }], 'positional/arrayFilters');
});

check('crud.bulk_write', async (db) => {
  const c = db.collection('bulk');
  const r = await c.bulkWrite([
    { insertOne: { document: { _id: 1, v: 1 } } },
    { insertOne: { document: { _id: 2, v: 2 } } },
    { updateOne: { filter: { _id: 1 }, update: { $set: { v: 10 } } } },
    { updateMany: { filter: {}, update: { $inc: { v: 1 } } } },
    { replaceOne: { filter: { _id: 3 }, replacement: { v: 3 }, upsert: true } },
    { deleteOne: { filter: { _id: 2 } } },
  ]);
  assert.deepEqual([r.insertedCount, r.modifiedCount, r.upsertedCount, r.deletedCount], [2, 3, 1, 1], 'bulk counts');
  await assert.rejects(
    c.bulkWrite([{ insertOne: { document: { _id: 1 } } }, { insertOne: { document: { _id: 4 } } }], { ordered: false }),
    (e) => e instanceof MongoBulkWriteError && e.result.insertedCount === 1,
    'unordered bulk continues after a duplicate',
  );
});

check('crud.count_distinct', async (db) => {
  const c = db.collection('orders');
  await c.insertMany([['Lima', 10], ['Quito', 5], ['Lima', 7], ['Cusco', 1]].map(([city, total]) => ({ city, total })));
  assert.equal(await c.countDocuments({ city: 'Lima' }), 2, 'countDocuments');
  assert.equal(await c.countDocuments({}, { skip: 1, limit: 2 }), 2, 'countDocuments skip/limit');
  assert.equal(await c.estimatedDocumentCount(), 4, 'estimatedDocumentCount');
  assert.deepEqual((await c.distinct('city')).sort(), ['Cusco', 'Lima', 'Quito'], 'distinct');
  assert.deepEqual((await c.distinct('city', { total: { $gt: 4 } })).sort(), ['Lima', 'Quito'], 'distinct with filter');
});

check('types.roundtrip', async (db) => {
  const c = db.collection('types');
  const now = new Date('2024-05-06T07:08:09.123Z');
  const uuid = new UUID();
  const doc = {
    _id: new ObjectId(),
    int32: 7,
    int64: Long.fromNumber(2 ** 40),
    double: 1.5,
    decimal: Decimal128.fromString('12345.6789'),
    string: 'ñandú 日本',
    bool: false,
    null: null,
    date: now,
    binary: new Binary(Buffer.from([0, 1, 2])),
    uuid,
    nested: { arr: [1, [2, 3], { x: null }] },
  };
  await c.insertOne(doc);
  const back = await c.findOne({ _id: doc._id }, { promoteLongs: false });
  assert.deepEqual(Object.keys(back), Object.keys(doc), 'field order preserved');
  assert.equal(back.int32, 7);
  assert.ok(back.int64 instanceof Long && back.int64.toNumber() === 2 ** 40, `int64: ${back.int64}`);
  assert.equal(back.double, 1.5);
  assert.equal(back.decimal.toString(), '12345.6789', 'decimal');
  assert.equal(back.string, doc.string);
  assert.equal(back.bool, false);
  assert.equal(back.null, null);
  assert.equal(back.date.getTime(), now.getTime(), 'date');
  assert.deepEqual([...back.binary.buffer], [0, 1, 2], 'binary');
  assert.equal(back.uuid.sub_type, 4, 'uuid subtype');
  assert.equal(back.uuid.toUUID().toHexString(), uuid.toHexString(), 'uuid value');
  assert.deepEqual(back.nested, doc.nested, 'nested');
  assert.equal(await c.countDocuments({ date: { $gte: new Date(now.getTime() - 1000) } }), 1, 'date query');
  assert.equal(await c.countDocuments({ int64: { $gt: 2 ** 39 } }), 1, 'int64 query');
  assert.equal(await c.countDocuments({ decimal: { $type: 'decimal' } }), 1, '$type decimal');
});

check('agg.group_sort', async (db) => {
  const c = db.collection('sales');
  await c.insertMany([['a', 2, 10], ['b', 1, 20], ['a', 3, 10], ['c', 5, 1]].map(([item, qty, price]) => ({ item, qty, price })));
  const out = await c
    .aggregate([
      { $match: { qty: { $gte: 1 } } },
      { $group: { _id: '$item', total: { $sum: { $multiply: ['$qty', '$price'] } }, n: { $sum: 1 } } },
      { $sort: { total: -1 } },
      { $project: { _id: 0, item: '$_id', total: 1, n: 1 } },
    ])
    .toArray();
  assert.deepEqual(out, [{ total: 50, n: 2, item: 'a' }, { total: 20, n: 1, item: 'b' }, { total: 5, n: 1, item: 'c' }]);
});

check('agg.lookup_unwind', async (db) => {
  await db.collection('authors').insertMany([{ _id: 1, name: 'Borges' }, { _id: 2, name: 'Vargas Llosa' }]);
  await db.collection('books').insertMany([{ t: 'Ficciones', a: 1 }, { t: 'El Aleph', a: 1 }, { t: 'La ciudad y los perros', a: 2 }]);
  const out = await db
    .collection('authors')
    .aggregate([
      { $lookup: { from: 'books', localField: '_id', foreignField: 'a', as: 'books' } },
      { $unwind: '$books' },
      { $group: { _id: '$name', titles: { $push: '$books.t' } } },
      { $sort: { _id: 1 } },
    ])
    .toArray();
  assert.deepEqual(out, [{ _id: 'Borges', titles: ['Ficciones', 'El Aleph'] }, { _id: 'Vargas Llosa', titles: ['La ciudad y los perros'] }]);
});

check('agg.facet_unionwith', async (db) => {
  await db.collection('fa').insertMany(Array.from({ length: 6 }, (_, v) => ({ v, k: v % 2 ? 'x' : 'y' })));
  await db.collection('fb').insertOne({ v: 100 });
  const [out] = await db
    .collection('fa')
    .aggregate([
      { $unionWith: 'fb' },
      { $facet: { count: [{ $count: 'n' }], byK: [{ $sortByCount: '$k' }], max: [{ $group: { _id: null, m: { $max: '$v' } } }] } },
    ])
    .toArray();
  assert.deepEqual(out.count, [{ n: 7 }], '$count');
  assert.deepEqual(Object.fromEntries(out.byK.map((d) => [String(d._id), d.count])), { x: 3, y: 3, null: 1 }, '$sortByCount');
  assert.equal(out.max[0].m, 100, '$unionWith');
});

check('agg.out_merge', async (db) => {
  await db.collection('src').insertMany([0, 1, 2, 3].map((i) => ({ _id: i, v: i })));
  await db.collection('src').aggregate([{ $match: { v: { $gte: 2 } } }, { $out: 'dst' }]).toArray();
  assert.equal(await db.collection('dst').countDocuments(), 2, '$out');
  await db.collection('src').aggregate([{ $match: { v: 0 } }, { $merge: { into: 'dst' } }]).toArray();
  assert.deepEqual(field('_id')(await db.collection('dst').find().sort({ _id: 1 }).toArray()), [0, 2, 3], '$merge');
});

check('index.unique', async (db) => {
  const c = db.collection('users');
  assert.equal(await c.createIndex({ email: 1 }, { unique: true }), 'email_1', 'index name');
  await c.insertOne({ email: 'a@x.io' });
  await assert.rejects(
    c.insertOne({ email: 'a@x.io' }),
    (e) => e instanceof MongoServerError && e.code === 11000 && e.keyValue?.email === 'a@x.io',
    'E11000 with keyValue',
  );
});

check('index.list_drop', async (db) => {
  const c = db.collection('indexed');
  await c.insertOne({ a: 1, b: 2 });
  await c.createIndexes([{ key: { a: 1, b: -1 }, name: 'a_b' }, { key: { b: 1 } }]);
  const names = async () => field('name')(await c.listIndexes().toArray()).sort();
  assert.deepEqual(await names(), ['_id_', 'a_b', 'b_1'], 'listIndexes');
  await c.dropIndex('a_b');
  assert.deepEqual(await names(), ['_id_', 'b_1'], 'dropIndex');
  await c.dropIndexes();
  assert.deepEqual(await names(), ['_id_'], 'dropIndexes');
});

check('index.ttl_partial', async (db) => {
  const c = db.collection('sessions');
  await c.createIndex({ createdAt: 1 }, { expireAfterSeconds: 3600 });
  await c.createIndex({ user: 1 }, { unique: true, partialFilterExpression: { active: true } });
  await c.insertMany([{ user: 'u1', active: false }, { user: 'u1', active: false }, { user: 'u1', active: true }]);
  const info = Object.fromEntries((await c.listIndexes().toArray()).map((ix) => [ix.name, ix]));
  assert.equal(info.createdAt_1.expireAfterSeconds, 3600, 'TTL option');
  assert.ok(info.user_1.partialFilterExpression, 'partial option');
});

check('admin.databases_collections', async (db, client) => {
  await db.createCollection('explicit');
  await db.collection('implicit').insertOne({});
  const { databases } = await client.db('admin').admin().listDatabases();
  assert.ok(databases.some((d) => d.name === DB_NAME), 'listDatabases');
  const names = field('name')(await db.listCollections({}, { nameOnly: true }).toArray());
  assert.ok(names.includes('explicit') && names.includes('implicit'), `listCollections: ${names}`);
  await assert.rejects(db.createCollection('explicit'), (e) => e.code === 48, 'NamespaceExists');
});

check('admin.rename_drop', async (db, client) => {
  await db.collection('old_name').insertOne({ x: 1 });
  await db.collection('old_name').rename('new_name');
  let names = field('name')(await db.listCollections().toArray());
  assert.ok(names.includes('new_name') && !names.includes('old_name'), `rename: ${names}`);
  await db.collection('new_name').drop();
  names = field('name')(await db.listCollections().toArray());
  assert.ok(!names.includes('new_name'), 'drop');
  await client.db('clients_node_tmp').dropDatabase();
});

check('admin.stats_commands', async (db) => {
  await db.collection('statted').insertMany([0, 1, 2].map((x) => ({ x })));
  assert.ok((await db.command({ dbStats: 1 })).collections >= 1, 'dbStats');
  assert.equal((await db.command({ collStats: 'statted' })).count, 3, 'collStats count');
  assert.equal((await db.command({ validate: 'statted' })).valid, true, 'validate');
  assert.ok('queryPlanner' in (await db.collection('statted').find({ x: 1 }).explain()), 'explain');
});

check('gridfs.roundtrip', async (db) => {
  const bucket = new GridFSBucket(db);
  const payload = randomBytes(600_000); // several 255 KiB chunks
  const upload = bucket.openUploadStream('big.bin', { metadata: { kind: 'test' } });
  await pipeline(Readable.from([payload]), upload);
  const chunks = [];
  await pipeline(bucket.openDownloadStream(upload.id), new Writable({ write: (c, _, cb) => (chunks.push(c), cb()) }));
  assert.ok(Buffer.concat(chunks).equals(payload), 'downloaded bytes match');
  assert.deepEqual(field('filename')(await bucket.find({ 'metadata.kind': 'test' }).toArray()), ['big.bin'], 'bucket.find');
  await bucket.delete(upload.id);
  assert.equal(await db.collection('fs.chunks').countDocuments(), 0, 'chunks deleted');
});

// ------------------------------------------------------------------------------------------------
// Known gaps: these are expected to fail until LocalMongo implements them
// ------------------------------------------------------------------------------------------------

check('txn.commit_abort', async (db, client) => {
  const tx = db.collection('tx');
  await tx.insertOne({ _id: 0 });
  await client.withSession((s) =>
    s.withTransaction(async () => {
      await tx.insertOne({ _id: 1 }, { session: s });
      await tx.updateOne({ _id: 0 }, { $set: { seen: true } }, { session: s });
      assert.equal(await tx.countDocuments(), 1, 'uncommitted writes are invisible outside the transaction');
      assert.equal(await tx.countDocuments({}, { session: s }), 2, 'the transaction reads its own writes');
    }),
  );
  assert.equal(await tx.countDocuments(), 2, 'committed');
  await client.withSession(async (s) => {
    s.startTransaction();
    await tx.insertOne({ _id: 2 }, { session: s });
    await s.abortTransaction();
  });
  assert.equal(await tx.countDocuments(), 2, 'an aborted transaction leaves nothing behind');
});

gap('gap.change_streams', 'change streams (needs replica-set mode)', async (db) => {
  const stream = db.collection('watched').watch([], { maxAwaitTimeMS: 500 });
  try {
    await stream.tryNext(); // opens the stream
    await db.collection('watched').insertOne({ x: 1 });
    const change = (await stream.tryNext()) ?? (await stream.tryNext());
    assert.equal(change?.operationType, 'insert', 'change event');
  } finally {
    await stream.close();
  }
});

gap('gap.text_search', '$text search', async (db) => {
  const c = db.collection('articles');
  await c.createIndex({ body: 'text' });
  await c.insertMany([{ body: 'the quick brown fox' }, { body: 'lazy dogs sleep' }]);
  assert.equal((await c.find({ $text: { $search: 'fox' } }).toArray()).length, 1, '$text hits');
});

gap('gap.collation', 'collations (case-insensitive compare)', async (db) => {
  const c = db.collection('coll_ci');
  await c.insertMany([{ n: 'Ana' }, { n: 'ana' }, { n: 'Bob' }]);
  assert.equal(await c.countDocuments({ n: 'ANA' }, { collation: { locale: 'en', strength: 2 } }), 2, 'case-insensitive matches');
});

gap('gap.geo_near', 'geospatial queries', async (db) => {
  const c = db.collection('places');
  await c.createIndex({ loc: '2dsphere' });
  await c.insertMany([
    { n: 'near', loc: { type: 'Point', coordinates: [-77.03, -12.04] } },
    { n: 'far', loc: { type: 'Point', coordinates: [2.35, 48.85] } },
  ]);
  const near = await c.findOne({ loc: { $near: { $geometry: { type: 'Point', coordinates: [-77.0, -12.0] }, $maxDistance: 50_000 } } });
  assert.equal(near?.n, 'near', '$near');
});

gap('gap.views', 'views', async (db) => {
  await db.collection('vsrc').insertMany([{ v: 1 }, { v: 2 }]);
  await db.createCollection('big_v', { viewOn: 'vsrc', pipeline: [{ $match: { v: { $gt: 1 } } }] });
  assert.equal(await db.collection('big_v').countDocuments(), 1, 'view filters');
});

gap('gap.capped', 'capped collections', async (db) => {
  const c = await db.createCollection('capped_log', { capped: true, size: 4096, max: 3 });
  await c.insertMany([0, 1, 2, 3, 4].map((i) => ({ i })));
  assert.deepEqual(field('i')(await c.find().toArray()), [2, 3, 4], 'capped keeps newest 3');
});

gap('gap.timeseries', 'time-series collections', async (db) => {
  await db.createCollection('metrics', { timeseries: { timeField: 'ts', metaField: 'sensor' } });
  const [info] = await db.listCollections({ name: 'metrics' }).toArray();
  assert.equal(info.type, 'timeseries', 'collection type');
});

gap('gap.where', '$where / server-side JavaScript', async (db) => {
  const c = db.collection('js');
  await c.insertMany([{ a: 1, b: 1 }, { a: 1, b: 2 }]);
  assert.equal(await c.countDocuments({ $where: 'this.a == this.b' }), 1, '$where');
});

gap('gap.regex_lookahead', 'PCRE look-around in $regex', async (db) => {
  const c = db.collection('rx');
  await c.insertMany([{ s: 'foobar' }, { s: 'foobaz' }]);
  assert.equal(await c.countDocuments({ s: { $regex: 'foo(?=bar)' } }), 1, 'look-ahead');
});

gap('gap.agg_bucket', '$bucket / $bucketAuto', async (db) => {
  const c = db.collection('bk');
  await c.insertMany([1, 5, 12, 30].map((p) => ({ p })));
  const out = await c.aggregate([{ $bucket: { groupBy: '$p', boundaries: [0, 10, 100] } }]).toArray();
  assert.deepEqual(out, [{ _id: 0, count: 2 }, { _id: 10, count: 2 }], '$bucket');
});

gap('gap.agg_graph_lookup', '$graphLookup', async (db) => {
  const c = db.collection('emp');
  await c.insertMany([{ _id: 1, boss: null }, { _id: 2, boss: 1 }, { _id: 3, boss: 2 }]);
  const [out] = await c
    .aggregate([{ $match: { _id: 3 } }, { $graphLookup: { from: 'emp', startWith: '$boss', connectFromField: 'boss', connectToField: '_id', as: 'chain' } }])
    .toArray();
  assert.equal(out.chain.length, 2, 'management chain');
});

gap('gap.agg_window_fields', '$setWindowFields', async (db) => {
  const c = db.collection('win');
  await c.insertMany([0, 1, 2].map((d) => ({ d, v: d * 10 })));
  const out = await c
    .aggregate([{ $setWindowFields: { sortBy: { d: 1 }, output: { run: { $sum: '$v', window: { documents: ['unbounded', 'current'] } } } } }])
    .toArray();
  assert.deepEqual(field('run')(out), [0, 10, 30], 'running total');
});

check('auth.scram', async (db, client, uri) => {
  // A production-style URI with credentials: LocalMongo never enforces auth, but it knows the users.
  const admin = client.db('admin');
  await admin.command({ dropUser: 'clients_tester' }).catch(() => {});
  await admin.command({ createUser: 'clients_tester', pwd: 'secret', roles: ['root'] });
  const authed = new MongoClient(uri, { auth: { username: 'clients_tester', password: 'secret' }, authSource: 'admin', serverSelectionTimeoutMS: 3000 });
  try {
    await authed.db('admin').command({ ping: 1 });
    const { authInfo } = await authed.db('admin').command({ connectionStatus: 1 });
    assert.deepEqual(authInfo.authenticatedUsers, [{ user: 'clients_tester', db: 'admin' }]);
  } finally {
    await authed.close();
    await admin.command({ dropUser: 'clients_tester' });
  }
});

// ------------------------------------------------------------------------------------------------
// Runner
// ------------------------------------------------------------------------------------------------

function findExecutable() {
  if (process.env.LOCALMONGO_EXE) return process.env.LOCALMONGO_EXE;
  const exe = process.platform === 'win32' ? 'localmongo.exe' : 'localmongo';
  for (let dir = dirname(fileURLToPath(import.meta.url)); ; dir = dirname(dir)) {
    const found = ['debug', 'release'].map((p) => join(dir, 'target', p, exe)).filter(existsSync);
    if (found.length) return found.sort((a, b) => statSync(b).mtimeMs - statSync(a).mtimeMs)[0]; // most recent build
    if (dirname(dir) === dir) throw new Error('localmongo executable not found: run `cargo build` or set LOCALMONGO_EXE');
  }
}

const DEFAULT_URI = 'mongodb://127.0.0.1:27017/';

/** Connects to the server, starting the persistent `default` instance first if it is down. */
async function ensureRunning(uri, mayStart) {
  const probe = async (timeoutMS) => {
    const client = new MongoClient(uri, { serverSelectionTimeoutMS: timeoutMS });
    try {
      await client.db('admin').command({ ping: 1 });
      return client;
    } catch (e) {
      await client.close();
      throw e;
    }
  };
  try {
    return await probe(500);
  } catch (e) {
    if (!mayStart) throw new Error(`nothing is listening at ${uri}`, { cause: e });
  }
  const exe = findExecutable();
  console.log(`nothing on ${uri}: starting the default instance (${exe} start)`);
  await new Promise((resolve, reject) =>
    spawn(exe, ['start'], { stdio: 'inherit' }).on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`${exe} start failed (${code})`)))),
  );
  return probe(5000);
}

async function describeServer(client) {
  const { storageEngine } = await client.db('admin').command({ serverStatus: 1 });
  if (storageEngine?.name !== 'localmongo') return 'NOT LocalMongo';
  return storageEngine.persistent ? 'LocalMongo, persistent' : 'LocalMongo, in-memory';
}

function firstLine(e) {
  let text = String(e?.message ?? e).trim().split('\n')[0];
  if (e?.code === 'ERR_ASSERTION' && !e.generatedMessage && 'expected' in e) {
    text += `: expected ${JSON.stringify(e.expected)}, got ${JSON.stringify(e.actual)}`;
  }
  return text.slice(0, 160);
}

async function main() {
  const { values: args } = parseArgs({ options: { uri: { type: 'string' }, json: { type: 'string' }, only: { type: 'string' } } });
  const explicitUri = args.uri ?? process.env.MONGODB_URI;
  const uri = explicitUri ?? DEFAULT_URI;
  const client = await ensureRunning(uri, !explicitUri);
  console.log(`Node.js driver ${DRIVER_VERSION} (Node ${process.version}) -> ${uri} (${await describeServer(client)})\n`);
  const results = [];
  try {
    await client.db(DB_NAME).dropDatabase();
    for (const { name, gap: gapDescription, fn } of CHECKS) {
      if (args.only && !name.includes(args.only)) continue;
      const started = performance.now();
      let status, detail;
      try {
        await fn(client.db(DB_NAME), client, uri);
        [status, detail] = gapDescription ? ['NOW WORKS', gapDescription] : ['PASS', ''];
      } catch (e) {
        status = gapDescription ? 'MISSING' : 'FAIL';
        detail = `${e?.constructor?.name ?? 'Error'}: ${firstLine(e)}`;
        if (!gapDescription && process.env.VERBOSE) console.error(e);
      }
      results.push({ name, status, detail, gap: gapDescription, ms: Math.round((performance.now() - started) * 10) / 10 });
      console.log(`  ${status.padEnd(9)} ${name.padEnd(28)} ${detail}`);
      await client.db(DB_NAME).dropDatabase();
    }
  } finally {
    await client.db(DB_NAME).dropDatabase(); // leave nothing behind; the instance itself keeps running
    await client.close();
  }

  const counts = Object.fromEntries(['PASS', 'FAIL', 'MISSING', 'NOW WORKS'].map((s) => [s, results.filter((r) => r.status === s).length]));
  console.log('\n' + Object.entries(counts).map(([k, v]) => `${k}: ${v}`).join('  '));
  if (counts.FAIL) console.log('FAIL = a supported feature is broken (regression).');
  if (counts['NOW WORKS']) console.log('NOW WORKS = a known gap passes: move it to the core checks.');
  if (args.json) writeFileSync(args.json, JSON.stringify({ client: `node (mongodb ${DRIVER_VERSION})`, results }, null, 2));
  process.exitCode = counts.FAIL ? 1 : 0;
}

await main();
