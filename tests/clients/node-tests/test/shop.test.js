// Example tests: each one gets its own empty database on a throwaway LocalMongo server.

import assert from 'node:assert/strict';
import { after, describe, it } from 'node:test';
import { MongoServerError } from 'mongodb';
import { localMongo, seedDatabase, stopLocalMongo, testDatabase } from './localmongo.js';

after(stopLocalMongo); // once per test file

describe('shop', () => {
  it('loads the seed data', async (t) => {
    const db = await testDatabase(t);
    await seedDatabase(db, 'shop');
    const office = await db.collection('products').find({ Category: 'office' }).sort({ Price: 1 }).toArray();
    assert.deepEqual(office.map((p) => p.Name), ['Notebook', 'Office Chair']);
  });

  it('inserts and finds documents', async (t) => {
    const db = await testDatabase(t);
    await db.collection('orders').insertMany([{ customer: 'Ana', total: 10 }, { customer: 'Bob', total: 25 }]);
    assert.equal((await db.collection('orders').findOne({ total: { $gt: 20 } })).customer, 'Bob');
    assert.equal(await db.collection('orders').countDocuments(), 2);
  });

  it('applies update operators', async (t) => {
    const db = await testDatabase(t);
    const counters = db.collection('counters');
    await counters.insertOne({ _id: 'visits', n: 1, tags: ['a'] });
    await counters.updateOne({ _id: 'visits' }, { $inc: { n: 4 }, $addToSet: { tags: 'b' } });
    assert.deepEqual(await counters.findOne({ _id: 'visits' }), { _id: 'visits', n: 5, tags: ['a', 'b'] });
  });

  it('raises a duplicate key error for a unique index', async (t) => {
    const db = await testDatabase(t);
    await db.collection('users').createIndex({ email: 1 }, { unique: true });
    await db.collection('users').insertOne({ email: 'a@x.io' });
    await assert.rejects(db.collection('users').insertOne({ email: 'a@x.io' }), (e) => e instanceof MongoServerError && e.code === 11000);
  });

  it('aggregates', async (t) => {
    const db = await testDatabase(t);
    await db.collection('sales').insertMany([{ item: 'a', qty: 2 }, { item: 'b', qty: 1 }, { item: 'a', qty: 3 }]);
    const out = await db.collection('sales').aggregate([{ $group: { _id: '$item', qty: { $sum: '$qty' } } }, { $sort: { _id: 1 } }]).toArray();
    assert.deepEqual(out, [{ _id: 'a', qty: 5 }, { _id: 'b', qty: 1 }]);
  });

  // All five run against the same server and use the same collection name, yet each one sees
  // only its own document, because each has its own database.
  for (const attempt of [0, 1, 2, 3, 4]) {
    it(`starts with an empty database (${attempt})`, async (t) => {
      const db = await testDatabase(t);
      assert.equal(await db.collection('shared_name').countDocuments(), 0);
      await db.collection('shared_name').insertOne({ attempt });
      assert.equal(await db.collection('shared_name').countDocuments(), 1);
    });
  }

  it('runs on a throwaway server, not the development instance', async () => {
    const client = await localMongo();
    const { storageEngine } = await client.db('admin').command({ serverStatus: 1 });
    assert.deepEqual(storageEngine, { name: 'localmongo', persistent: false });
    assert.notEqual(client.options.hosts[0].port, 27017);
  });
});
