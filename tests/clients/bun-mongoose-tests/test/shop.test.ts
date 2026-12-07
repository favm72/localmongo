// Example tests: each one gets its own empty database on a throwaway LocalMongo server,
// and uses ordinary Mongoose schemas, models, validation, middleware, populate and aggregate.

import { describe, expect, it } from 'bun:test';
import { Schema, type InferSchemaType } from 'mongoose';
import mongoose from 'mongoose';
import { localMongo, seedDatabase, serverUri, useLocalMongo } from './localmongo';

const lm = useLocalMongo(); // once per test file

/** The error a promise rejects with. (Avoid `expect(promise).rejects` with slow promises: in Bun 1.3 it can
 * end the test early, which stops the server under the remaining tests.) */
async function rejection(promise: Promise<unknown>): Promise<any> {
  return promise.then(() => {
    throw new Error('expected the promise to reject');
  }, (e) => e);
}

// The same schemas the application would define; each test registers them on its own database.
const productSchema = new Schema(
  {
    Name: { type: String, required: true },
    Category: { type: String, required: true, index: true },
    Price: { type: Number, required: true, min: 0 },
    Stock: { type: Number, default: 0 },
    Tags: [String],
  },
  { collection: 'products' },
);
type Product = InferSchemaType<typeof productSchema>;

const userSchema = new Schema({ email: { type: String, required: true, unique: true } }, { timestamps: true });
const authorSchema = new Schema({ name: String });
const postSchema = new Schema({ title: String, author: { type: Schema.Types.ObjectId, ref: 'Author' } });

describe('shop', () => {
  it('loads the seed data', async () => {
    await seedDatabase(lm.db, 'shop');
    const Product = lm.db.model<Product>('Product', productSchema);
    const office = await Product.find({ Category: 'office' }).sort({ Price: 1 }).lean();
    expect(office.map((p) => p.Name)).toEqual(['Notebook', 'Office Chair']);
  });

  it('creates and queries documents, applying defaults', async () => {
    const Product = lm.db.model<Product>('Product', productSchema);
    await Product.create({ Name: 'Mug', Category: 'home', Price: 7 });
    const mug = await Product.findOne({ Price: { $lt: 10 } });
    expect(mug?.Stock).toBe(0); // schema default
    expect(await Product.countDocuments()).toBe(1);
    expect(await Product.exists({ Name: 'Nope' })).toBeNull();
  });

  it('validates before writing', async () => {
    const Product = lm.db.model<Product>('Product', productSchema);
    const error = await rejection(Product.create({ Name: 'Free', Category: 'home', Price: -1 }));
    expect(error.message).toMatch(/Price/);
    expect(await Product.countDocuments()).toBe(0);
  });

  it('applies update operators and returns the new document', async () => {
    const Product = lm.db.model<Product>('Product', productSchema);
    const { _id } = await Product.create({ Name: 'Lamp', Category: 'home', Price: 20, Tags: ['light'] });
    const updated = await Product.findByIdAndUpdate(_id, { $inc: { Stock: 5 }, $addToSet: { Tags: 'desk' } }, { returnDocument: 'after' });
    expect(updated?.Stock).toBe(5);
    expect([...updated!.Tags]).toEqual(['light', 'desk']);
  });

  it('raises a duplicate key error for a unique index', async () => {
    const User = lm.db.model('User', userSchema);
    await User.init(); // wait for Mongoose to build the schema's indexes
    await User.create({ email: 'a@x.io' });
    const error = await User.create({ email: 'a@x.io' }).catch((e) => e);
    expect(error.code).toBe(11000);
  });

  it('sets timestamps and runs middleware', async () => {
    const seen: string[] = [];
    const schema = new Schema({ n: Number }, { timestamps: true });
    schema.pre('save', function () {
      seen.push('pre-save');
    });
    const Counter = lm.db.model('Counter', schema);
    const c = await Counter.create({ n: 1 });
    expect(seen).toEqual(['pre-save']);
    expect(c.createdAt).toBeInstanceOf(Date);
    c.n = 2;
    await c.save();
    expect(c.updatedAt.getTime()).toBeGreaterThanOrEqual(c.createdAt.getTime());
  });

  it('populates references (a $lookup under the hood)', async () => {
    const Author = lm.db.model('Author', authorSchema);
    const Post = lm.db.model('Post', postSchema);
    const ana = await Author.create({ name: 'Ana' });
    await Post.create({ title: 'Hello', author: ana._id });
    const post = await Post.findOne().populate<{ author: { name: string } }>('author');
    expect(post?.author.name).toBe('Ana');
  });

  it('aggregates', async () => {
    const Sale = lm.db.model('Sale', new Schema({ item: String, qty: Number }));
    await Sale.insertMany([{ item: 'a', qty: 2 }, { item: 'b', qty: 1 }, { item: 'a', qty: 3 }]);
    const out = await Sale.aggregate([{ $group: { _id: '$item', qty: { $sum: '$qty' } } }, { $sort: { _id: 1 } }]);
    expect(out).toEqual([{ _id: 'a', qty: 5 }, { _id: 'b', qty: 1 }]);
  });

  // All five run against the same server and use the same model name, yet each one sees only
  // its own document, because each has its own database.
  for (const attempt of [0, 1, 2, 3, 4]) {
    it(`starts with an empty database (${attempt})`, async () => {
      const Shared = lm.db.model('Shared', new Schema({ attempt: Number }));
      expect(await Shared.countDocuments()).toBe(0);
      await Shared.create({ attempt });
      expect(await Shared.countDocuments()).toBe(1);
    });
  }

  it('runs on a throwaway server, not the development instance', async () => {
    const conn = await localMongo();
    const { storageEngine } = await conn.db!.admin().command({ serverStatus: 1 });
    expect(storageEngine).toEqual({ name: 'localmongo', persistent: false });
    expect(conn.port).not.toBe(27017);
  });

  // Production-style connection strings carry credentials. LocalMongo does not enforce
  // authentication, but it does know the users you create, so the SCRAM exchange succeeds.
  it('connects with user:password in the URI', async () => {
    const admin = (await localMongo()).db!.admin();
    await admin.command({ createUser: 'dev', pwd: 'p@ss/w0rd', roles: [] });
    const uri = await serverUri(`dev:${encodeURIComponent('p@ss/w0rd')}`);
    const conn = await mongoose.createConnection(uri, { dbName: 'creds_test', authSource: 'admin' }).asPromise();
    try {
      const Note = conn.model('Note', new Schema({ text: String }));
      await Note.create({ text: 'hi' });
      expect(await Note.countDocuments()).toBe(1);
      const { authInfo } = await conn.db!.admin().command({ connectionStatus: 1 });
      expect(authInfo.authenticatedUsers).toEqual([{ user: 'dev', db: 'admin' }]);
      await conn.dropDatabase();
    } finally {
      await conn.close();
      await admin.command({ dropUser: 'dev' });
    }
    // A wrong password is rejected like on a real server.
    const denied = await rejection(mongoose.createConnection(await serverUri('dev:nope')).asPromise());
    expect(denied.message).toMatch(/Authentication failed/i);
  });

  // Multi-document transactions: connection.transaction() and session.withTransaction().
  describe('transactions', () => {
    const accountSchema = new Schema({ _id: String, balance: Number });

    it('commits all changes of connection.transaction()', async () => {
      const Account = lm.db.model('Account', accountSchema);
      await Account.create([{ _id: 'ana', balance: 100 }, { _id: 'bo', balance: 0 }]);
      await lm.db.transaction(async (session) => {
        await Account.updateOne({ _id: 'ana' }, { $inc: { balance: -40 } }, { session });
        await Account.updateOne({ _id: 'bo' }, { $inc: { balance: 40 } }, { session });
        // not visible outside the transaction yet
        expect((await Account.findById('bo'))!.balance).toBe(0);
        expect((await Account.findById('bo').session(session))!.balance).toBe(40);
      });
      expect((await Account.findById('ana'))!.balance).toBe(60);
      expect((await Account.findById('bo'))!.balance).toBe(40);
    });

    it('rolls everything back when the callback throws', async () => {
      const Account = lm.db.model('Account', accountSchema);
      await Account.create([{ _id: 'ana', balance: 100 }]);
      const error = await rejection(
        lm.db.transaction(async (session) => {
          await Account.updateOne({ _id: 'ana' }, { $set: { balance: 0 } }, { session });
          await Account.create([{ _id: 'bo', balance: 5 }], { session });
          throw new Error('boom');
        }),
      );
      expect(error.message).toBe('boom');
      expect((await Account.findById('ana'))!.balance).toBe(100);
      expect(await Account.countDocuments()).toBe(1);
    });

    it('saves documents with a session, and retries withTransaction after a write conflict', async () => {
      const Account = lm.db.model('Account', accountSchema);
      await Account.create([{ _id: 'ana', balance: 1 }]);
      let attempts = 0;
      const session = await lm.db.startSession();
      await session.withTransaction(async () => {
        attempts++;
        const acc = await Account.findById('ana').session(session);
        if (attempts === 1) await Account.updateOne({ _id: 'ana' }, { $inc: { balance: 100 } }); // concurrent writer
        acc!.balance! += 1;
        await acc!.save({ session });
      });
      await session.endSession();
      expect(attempts).toBe(2);
      expect((await Account.findById('ana'))!.balance).toBe(102);
    });

    it('a unique-index violation aborts the whole transaction', async () => {
      const User = lm.db.model('TxUser', new Schema({ email: { type: String, unique: true } }));
      await User.init(); // create the collection and its index first, as Mongoose recommends before transactions
      await User.create([{ email: 'a@x.io' }]);
      const error = await rejection(
        lm.db.transaction(async (session) => {
          await User.create([{ email: 'b@x.io' }], { session });
          await User.create([{ email: 'a@x.io' }], { session }); // duplicate
        }),
      );
      expect(error.code).toBe(11000);
      expect(await User.countDocuments()).toBe(1); // 'b@x.io' was rolled back too
    });
  });
});
