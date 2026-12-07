using System.Security.Cryptography;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Driver;
using MongoDB.Driver.GridFS;
using MongoDB.Driver.Linq;

namespace LocalMongo.ClientCheck;

record Check(string Name, string? Gap, Func<IMongoDatabase, MongoClient, string, Task> Run);

static class Checks
{
    public const string DbName = "clients_dotnet";

    static BsonDocument D(string json) => BsonDocument.Parse(json);
    static PipelineDefinition<BsonDocument, BsonDocument> P(params string[] stages) =>
        PipelineDefinition<BsonDocument, BsonDocument>.Create(stages.Select(BsonDocument.Parse));
    static IMongoCollection<BsonDocument> C(this IMongoDatabase db, string name) => db.GetCollection<BsonDocument>(name);
    static async Task<List<BsonValue>> Field(this IAsyncCursorSource<BsonDocument> source, string key) =>
        (await source.ToListAsync()).Select(d => d.GetValue(key, BsonNull.Value)).ToList();

    public static readonly Check[] All =
    [
        // ----------------------------------------------------------------------------------------
        // Core features
        // ----------------------------------------------------------------------------------------
        new("connect.handshake", null, async (db, client, _) =>
        {
            var admin = client.GetDatabase("admin");
            Expect.Json((await admin.RunCommandAsync<BsonDocument>(D("{ping: 1}")))["ok"], "1.0", "ping ok");
            var hello = await admin.RunCommandAsync<BsonDocument>(D("{hello: 1}"));
            Expect.True(hello["isWritablePrimary"].AsBoolean, "hello.isWritablePrimary");
            Expect.True(hello["maxWireVersion"].ToInt32() >= 17, $"maxWireVersion {hello["maxWireVersion"]}");
            var build = await admin.RunCommandAsync<BsonDocument>(D("{buildInfo: 1}"));
            Expect.True(build["version"].AsString.StartsWith("7."), $"buildInfo version {build["version"]}");
        }),

        new("crud.insert_find", null, async (db, _, _) =>
        {
            var c = db.C("people");
            var ana = D("{name: 'Ana', age: 31}");
            await c.InsertOneAsync(ana);
            Expect.True(ana["_id"].IsObjectId, "InsertOne generates an ObjectId");
            await c.InsertManyAsync([D("{name: 'Bob', age: 25}"), D("{name: 'Cy', age: 40}")]);
            var found = await c.Find(new BsonDocument("_id", ana["_id"])).FirstOrDefaultAsync();
            Expect.Equal(found["name"].AsString, "Ana", "Find by _id");
            Expect.Equal(await c.Find("{name: 'nobody'}").FirstOrDefaultAsync(), null, "Find miss");
        }),

        new("crud.query_operators", null, async (db, _, _) =>
        {
            var c = db.C("products");
            await c.InsertManyAsync([
                D("{sku: 'A1', price: 10, tags: ['red', 'small'], stock: {qty: 5}}"),
                D("{sku: 'A2', price: 25, tags: ['blue'], stock: {qty: 0}}"),
                D("{sku: 'B1', price: 40, tags: ['red', 'large']}"),
                D("{sku: 'B2', price: 55, tags: [], stock: {qty: 12}, discontinued: true}"),
            ]);
            async Task<string> Skus(string filter, string sort = "{sku: 1}", int skip = 0, int? limit = null) =>
                string.Join(",", (await c.Find(filter).Sort(sort).Skip(skip).Limit(limit).ToListAsync()).Select(d => d["sku"].AsString));
            Expect.Equal(await Skus("{price: {$gte: 25, $lt: 55}}"), "A2,B1", "$gte/$lt");
            Expect.Equal(await Skus("{sku: {$in: ['A1', 'B2']}}"), "A1,B2", "$in");
            Expect.Equal(await Skus("{tags: 'red'}"), "A1,B1", "array contains");
            Expect.Equal(await Skus("{sku: /^b/i}"), "B1,B2", "regex");
            Expect.Equal(await Skus("{stock: {$exists: false}}"), "B1", "$exists");
            Expect.Equal(await Skus("{'stock.qty': {$gt: 1}}"), "A1,B2", "dotted path");
            Expect.Equal(await Skus("{tags: {$size: 0}}"), "B2", "$size");
            Expect.Equal(await Skus("{$or: [{price: 10}, {discontinued: true}]}"), "A1,B2", "$or");
            Expect.Equal(await Skus("{$expr: {$gt: ['$price', 30]}}"), "B1,B2", "$expr");
            Expect.Equal(await Skus("{}", "{price: -1}", skip: 1, limit: 2), "B1,A2", "sort/skip/limit");
            var proj = await c.Find("{sku: 'A1'}").Project("{_id: 0, sku: 1, 'stock.qty': 1}").FirstAsync();
            Expect.Json(proj, "{sku: 'A1', stock: {qty: 5}}", "projection");
        }),

        new("crud.cursor_getmore", null, async (db, _, _) =>
        {
            var c = db.C("many");
            await c.InsertManyAsync(Enumerable.Range(0, 250).Select(i => new BsonDocument("i", i)));
            var seen = new List<int>();
            using (var cursor = await c.Find("{}").Sort("{i: 1}").ToCursorAsync(new CancellationToken()))
                while (await cursor.MoveNextAsync()) seen.AddRange(cursor.Current.Select(d => d["i"].AsInt32));
            Expect.Equal(seen, Enumerable.Range(0, 250), "all 250 docs through getMore");
            var batched = await c.FindAsync("{}", new FindOptions<BsonDocument> { BatchSize = 20 });
            var batches = 0;
            while (await batched.MoveNextAsync()) batches++;
            Expect.True(batches >= 12, $"BatchSize 20 gave {batches} batches");
            using var early = await c.FindAsync("{}", new FindOptions<BsonDocument> { BatchSize = 10 });
            await early.MoveNextAsync(); // disposing it sends killCursors
        }),

        new("crud.update", null, async (db, _, _) =>
        {
            var c = db.C("counters");
            await c.InsertManyAsync([D("{_id: 'a', n: 1, tier: 'free'}"), D("{_id: 'b', n: 2, tier: 'free'}")]);
            var r = await c.UpdateOneAsync("{_id: 'a'}", "{$inc: {n: 5}, $set: {touched: true}}");
            Expect.Equal((r.MatchedCount, r.ModifiedCount), (1L, 1L), "UpdateOne counts");
            Expect.Equal((await c.Find("{_id: 'a'}").FirstAsync())["n"].AsInt32, 6, "$inc");
            r = await c.UpdateManyAsync("{tier: 'free'}", "{$set: {tier: 'pro'}, $currentDate: {at: true}}");
            Expect.Equal(r.ModifiedCount, 2L, "UpdateMany");
            r = await c.UpdateOneAsync("{_id: 'z'}", "{$set: {n: 0}, $setOnInsert: {new: true}}", new UpdateOptions { IsUpsert = true });
            Expect.Equal(r.UpsertedId?.AsString, "z", "upsert id");
            Expect.Equal((await c.Find("{_id: 'z'}").FirstAsync())["new"].AsBoolean, true, "$setOnInsert");
            await c.UpdateOneAsync("{_id: 'a'}", "{$unset: {touched: ''}, $rename: {tier: 'plan'}}");
            var doc = await c.Find("{_id: 'a'}").FirstAsync();
            Expect.True(!doc.Contains("touched") && doc["plan"] == "pro", $"$unset/$rename: {doc}");
            await c.UpdateOneAsync("{_id: 'b'}", Builders<BsonDocument>.Update.Pipeline(P("{$set: {double: {$multiply: ['$n', 2]}}}")));
            Expect.Equal((await c.Find("{_id: 'b'}").FirstAsync())["double"].ToInt32(), 4, "pipeline update");
        }),

        new("crud.replace", null, async (db, _, _) =>
        {
            var c = db.C("replace");
            await c.InsertOneAsync(D("{_id: 1, a: 1, b: 2}"));
            var r = await c.ReplaceOneAsync("{_id: 1}", D("{c: 3}"));
            Expect.Equal(r.ModifiedCount, 1L, "ReplaceOne");
            Expect.Json(await c.Find("{_id: 1}").FirstAsync(), "{_id: 1, c: 3}", "replaced document");
        }),

        new("crud.find_and_modify", null, async (db, _, _) =>
        {
            var c = db.C("jobs");
            await c.InsertManyAsync(Enumerable.Range(0, 3).Select(i => new BsonDocument { { "_id", i }, { "state", "queued" }, { "prio", i } }));
            var doc = await c.FindOneAndUpdateAsync<BsonDocument>("{state: 'queued'}", "{$set: {state: 'running'}}",
                new FindOneAndUpdateOptions<BsonDocument> { Sort = "{prio: -1}", ReturnDocument = ReturnDocument.After });
            Expect.Equal((doc["_id"].AsInt32, doc["state"].AsString), (2, "running"), "FindOneAndUpdate After");
            Expect.Equal((await c.FindOneAndDeleteAsync<BsonDocument>("{_id: 0}"))["_id"].AsInt32, 0, "FindOneAndDelete");
            var old = await c.FindOneAndReplaceAsync<BsonDocument>("{_id: 1}", D("{state: 'done'}"));
            Expect.Equal(old["state"].AsString, "queued", "FindOneAndReplace returns Before");
        }),

        new("crud.delete", null, async (db, _, _) =>
        {
            var c = db.C("trash");
            await c.InsertManyAsync(Enumerable.Range(0, 9).Select(i => new BsonDocument("k", i % 3)));
            Expect.Equal((await c.DeleteOneAsync("{k: 0}")).DeletedCount, 1L, "DeleteOne");
            Expect.Equal((await c.DeleteManyAsync("{k: 1}")).DeletedCount, 3L, "DeleteMany");
            Expect.Equal(await c.CountDocumentsAsync("{}"), 5L, "remaining");
        }),

        new("crud.array_updates", null, async (db, _, _) =>
        {
            var c = db.C("arrays");
            await c.InsertOneAsync(D("{_id: 1, scores: [5, 8], tags: ['a'], items: [{n: 'x', q: 1}, {n: 'y', q: 2}]}"));
            await c.UpdateOneAsync("{_id: 1}", "{$push: {scores: {$each: [9, 1], $sort: -1, $slice: 3}}}");
            await c.UpdateOneAsync("{_id: 1}", "{$addToSet: {tags: {$each: ['a', 'b']}}}");
            await c.UpdateOneAsync("{_id: 1}", "{$pull: {scores: {$lt: 6}}}");
            await c.UpdateOneAsync("{_id: 1, 'items.n': 'x'}", "{$inc: {'items.$.q': 10}}");
            await c.UpdateOneAsync("{_id: 1}", "{$set: {'items.$[it].flag': true}}",
                new UpdateOptions { ArrayFilters = [new BsonDocumentArrayFilterDefinition<BsonDocument>(D("{'it.q': {$gte: 2}}"))] });
            var doc = await c.Find("{_id: 1}").FirstAsync();
            Expect.Json(doc["scores"], "[9, 8]", "$push $each/$sort/$slice + $pull");
            Expect.Json(doc["tags"], "['a', 'b']", "$addToSet $each");
            Expect.Json(doc["items"], "[{n: 'x', q: 11, flag: true}, {n: 'y', q: 2, flag: true}]", "positional/arrayFilters");
        }),

        new("crud.bulk_write", null, async (db, _, _) =>
        {
            var c = db.C("bulk");
            var r = await c.BulkWriteAsync([
                new InsertOneModel<BsonDocument>(D("{_id: 1, v: 1}")),
                new InsertOneModel<BsonDocument>(D("{_id: 2, v: 2}")),
                new UpdateOneModel<BsonDocument>("{_id: 1}", "{$set: {v: 10}}"),
                new UpdateManyModel<BsonDocument>("{}", "{$inc: {v: 1}}"),
                new ReplaceOneModel<BsonDocument>("{_id: 3}", D("{v: 3}")) { IsUpsert = true },
                new DeleteOneModel<BsonDocument>("{_id: 2}"),
            ]);
            Expect.Equal((r.InsertedCount, r.ModifiedCount, r.Upserts.Count, r.DeletedCount), (2L, 3L, 1, 1L), "bulk counts");
            try
            {
                await c.BulkWriteAsync([new InsertOneModel<BsonDocument>(D("{_id: 1}")), new InsertOneModel<BsonDocument>(D("{_id: 4}"))],
                    new BulkWriteOptions { IsOrdered = false });
                throw new CheckFailed("expected MongoBulkWriteException");
            }
            catch (MongoBulkWriteException<BsonDocument> e)
            {
                Expect.Equal(e.Result.InsertedCount, 1L, "unordered bulk continues after a duplicate");
            }
        }),

        new("crud.count_distinct", null, async (db, _, _) =>
        {
            var c = db.C("orders");
            await c.InsertManyAsync([D("{city: 'Lima', total: 10}"), D("{city: 'Quito', total: 5}"), D("{city: 'Lima', total: 7}"), D("{city: 'Cusco', total: 1}")]);
            Expect.Equal(await c.CountDocumentsAsync("{city: 'Lima'}"), 2L, "CountDocuments");
            Expect.Equal(await c.CountDocumentsAsync("{}", new CountOptions { Skip = 1, Limit = 2 }), 2L, "CountDocuments skip/limit");
            Expect.Equal(await c.EstimatedDocumentCountAsync(), 4L, "EstimatedDocumentCount");
            var cities = await (await c.DistinctAsync<string>("city", "{}")).ToListAsync();
            Expect.Equal(cities.Order(), ["Cusco", "Lima", "Quito"], "Distinct");
            var filtered = await (await c.DistinctAsync<string>("city", "{total: {$gt: 4}}")).ToListAsync();
            Expect.Equal(filtered.Order(), ["Lima", "Quito"], "Distinct with filter");
        }),

        new("types.roundtrip", null, async (db, _, _) =>
        {
            var c = db.C("types");
            var now = new DateTime(2024, 5, 6, 7, 8, 9, 123, DateTimeKind.Utc);
            var doc = new BsonDocument
            {
                { "_id", ObjectId.GenerateNewId() },
                { "int32", 7 },
                { "int64", 1L << 40 },
                { "double", 1.5 },
                { "decimal", new BsonDecimal128(12345.6789m) },
                { "string", "ñandú 日本" },
                { "bool", false },
                { "null", BsonNull.Value },
                { "date", now },
                { "binary", new BsonBinaryData([0, 1, 2]) },
                { "uuid", new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard) },
                { "nested", D("{arr: [1, [2, 3], {x: null}]}") },
            };
            await c.InsertOneAsync(doc);
            var back = await c.Find(new BsonDocument("_id", doc["_id"])).FirstAsync();
            Expect.Equal(back.Names, doc.Names, "field order preserved");
            foreach (var name in doc.Names)
                Expect.True(back[name].Equals(doc[name]) && back[name].BsonType == doc[name].BsonType, $"{name}: sent {doc[name]}, got {back[name]}");
            Expect.Equal(await c.CountDocumentsAsync(new BsonDocument("date", new BsonDocument("$gte", now.AddSeconds(-1)))), 1L, "date query");
            Expect.Equal(await c.CountDocumentsAsync("{int64: {$gt: 549755813888}}"), 1L, "int64 query");
            Expect.Equal(await c.CountDocumentsAsync("{decimal: {$type: 'decimal'}}"), 1L, "$type decimal");
        }),

        new("agg.group_sort", null, async (db, _, _) =>
        {
            var c = db.C("sales");
            await c.InsertManyAsync([D("{item: 'a', qty: 2, price: 10}"), D("{item: 'b', qty: 1, price: 20}"), D("{item: 'a', qty: 3, price: 10}"), D("{item: 'c', qty: 5, price: 1}")]);
            var out_ = await c.Aggregate(P(
                "{$match: {qty: {$gte: 1}}}",
                "{$group: {_id: '$item', total: {$sum: {$multiply: ['$qty', '$price']}}, n: {$sum: 1}}}",
                "{$sort: {total: -1}}",
                "{$project: {_id: 0, item: '$_id', total: 1, n: 1}}")).ToListAsync();
            Expect.Json(new BsonArray(out_), "[{total: 50, n: 2, item: 'a'}, {total: 20, n: 1, item: 'b'}, {total: 5, n: 1, item: 'c'}]", "group/sort/project");
        }),

        new("agg.lookup_unwind", null, async (db, _, _) =>
        {
            await db.C("authors").InsertManyAsync([D("{_id: 1, name: 'Borges'}"), D("{_id: 2, name: 'Vargas Llosa'}")]);
            await db.C("books").InsertManyAsync([D("{t: 'Ficciones', a: 1}"), D("{t: 'El Aleph', a: 1}"), D("{t: 'La ciudad y los perros', a: 2}")]);
            var out_ = await db.C("authors").Aggregate(P(
                "{$lookup: {from: 'books', localField: '_id', foreignField: 'a', as: 'books'}}",
                "{$unwind: '$books'}",
                "{$group: {_id: '$name', titles: {$push: '$books.t'}}}",
                "{$sort: {_id: 1}}")).ToListAsync();
            Expect.Json(new BsonArray(out_), "[{_id: 'Borges', titles: ['Ficciones', 'El Aleph']}, {_id: 'Vargas Llosa', titles: ['La ciudad y los perros']}]", "lookup/unwind");
        }),

        new("agg.facet_unionwith", null, async (db, _, _) =>
        {
            await db.C("fa").InsertManyAsync(Enumerable.Range(0, 6).Select(v => new BsonDocument { { "v", v }, { "k", v % 2 == 1 ? "x" : "y" } }));
            await db.C("fb").InsertOneAsync(D("{v: 100}"));
            var out_ = await db.C("fa").Aggregate(P(
                "{$unionWith: 'fb'}",
                "{$facet: {count: [{$count: 'n'}], byK: [{$sortByCount: '$k'}], max: [{$group: {_id: null, m: {$max: '$v'}}}]}}")).FirstAsync();
            Expect.Json(out_["count"], "[{n: 7}]", "$count");
            var byK = out_["byK"].AsBsonArray.Select(d => $"{d["_id"]}={d["count"]}").Order();
            Expect.Equal(byK, ["BsonNull=1", "x=3", "y=3"], "$sortByCount");
            Expect.Equal(out_["max"][0]["m"].ToInt32(), 100, "$unionWith");
        }),

        new("agg.out_merge", null, async (db, _, _) =>
        {
            await db.C("src").InsertManyAsync(Enumerable.Range(0, 4).Select(i => new BsonDocument { { "_id", i }, { "v", i } }));
            await db.C("src").Aggregate(P("{$match: {v: {$gte: 2}}}", "{$out: 'dst'}")).ToListAsync();
            Expect.Equal(await db.C("dst").CountDocumentsAsync("{}"), 2L, "$out");
            await db.C("src").Aggregate(P("{$match: {v: 0}}", "{$merge: {into: 'dst'}}")).ToListAsync();
            Expect.Json(new BsonArray(await db.C("dst").Find("{}").Sort("{_id: 1}").Field("_id")), "[0, 2, 3]", "$merge");
        }),

        new("index.unique", null, async (db, _, _) =>
        {
            var c = db.C("users");
            var name = await c.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>("{email: 1}", new CreateIndexOptions { Unique = true }));
            Expect.Equal(name, "email_1", "index name");
            await c.InsertOneAsync(D("{email: 'a@x.io'}"));
            try
            {
                await c.InsertOneAsync(D("{email: 'a@x.io'}"));
                throw new CheckFailed("expected a duplicate key error");
            }
            catch (MongoWriteException e) when (e.WriteError.Category == ServerErrorCategory.DuplicateKey)
            {
                Expect.Equal(e.WriteError.Code, 11000, "E11000 code");
            }
        }),

        new("index.list_drop", null, async (db, _, _) =>
        {
            var c = db.C("indexed");
            await c.InsertOneAsync(D("{a: 1, b: 2}"));
            await c.Indexes.CreateManyAsync([
                new CreateIndexModel<BsonDocument>("{a: 1, b: -1}", new CreateIndexOptions { Name = "a_b" }),
                new CreateIndexModel<BsonDocument>("{b: 1}"),
            ]);
            async Task<IEnumerable<string>> Names() => (await (await c.Indexes.ListAsync()).ToListAsync()).Select(i => i["name"].AsString).Order();
            Expect.Equal(await Names(), ["_id_", "a_b", "b_1"], "Indexes.List");
            await c.Indexes.DropOneAsync("a_b");
            Expect.Equal(await Names(), ["_id_", "b_1"], "Indexes.DropOne");
            await c.Indexes.DropAllAsync();
            Expect.Equal(await Names(), ["_id_"], "Indexes.DropAll");
        }),

        new("index.ttl_partial", null, async (db, _, _) =>
        {
            var c = db.C("sessions");
            await c.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>("{createdAt: 1}", new CreateIndexOptions { ExpireAfter = TimeSpan.FromHours(1) }));
            await c.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>("{user: 1}",
                new CreateIndexOptions<BsonDocument> { Unique = true, PartialFilterExpression = "{active: true}" }));
            await c.InsertManyAsync([D("{user: 'u1', active: false}"), D("{user: 'u1', active: false}"), D("{user: 'u1', active: true}")]);
            var info = (await (await c.Indexes.ListAsync()).ToListAsync()).ToDictionary(i => i["name"].AsString);
            Expect.Equal(info["createdAt_1"]["expireAfterSeconds"].ToInt32(), 3600, "TTL option");
            Expect.True(info["user_1"].Contains("partialFilterExpression"), "partial option");
        }),

        new("admin.databases_collections", null, async (db, client, _) =>
        {
            await db.CreateCollectionAsync("explicit");
            await db.C("implicit").InsertOneAsync(new BsonDocument());
            var dbs = await (await client.ListDatabaseNamesAsync()).ToListAsync();
            Expect.True(dbs.Contains(DbName), "ListDatabaseNames");
            var names = await (await db.ListCollectionNamesAsync()).ToListAsync();
            Expect.True(names.Contains("explicit") && names.Contains("implicit"), $"ListCollectionNames: {string.Join(",", names)}");
            try
            {
                await db.CreateCollectionAsync("explicit");
                throw new CheckFailed("expected NamespaceExists");
            }
            catch (MongoCommandException e) when (e.Code == 48) { }
        }),

        new("admin.rename_drop", null, async (db, client, _) =>
        {
            await db.C("old_name").InsertOneAsync(D("{x: 1}"));
            await db.RenameCollectionAsync("old_name", "new_name");
            var names = await (await db.ListCollectionNamesAsync()).ToListAsync();
            Expect.True(names.Contains("new_name") && !names.Contains("old_name"), $"rename: {string.Join(",", names)}");
            await db.DropCollectionAsync("new_name");
            Expect.True(!(await (await db.ListCollectionNamesAsync()).ToListAsync()).Contains("new_name"), "drop");
            await client.DropDatabaseAsync("clients_dotnet_tmp");
        }),

        new("admin.stats_commands", null, async (db, _, _) =>
        {
            await db.C("statted").InsertManyAsync(Enumerable.Range(0, 3).Select(x => new BsonDocument("x", x)));
            Expect.True((await db.RunCommandAsync<BsonDocument>(D("{dbStats: 1}")))["collections"].ToInt32() >= 1, "dbStats");
            Expect.Equal((await db.RunCommandAsync<BsonDocument>(D("{collStats: 'statted'}")))["count"].ToInt32(), 3, "collStats count");
            Expect.Equal((await db.RunCommandAsync<BsonDocument>(D("{validate: 'statted'}")))["valid"].AsBoolean, true, "validate");
            var plan = await db.RunCommandAsync<BsonDocument>(D("{explain: {find: 'statted', filter: {x: 1}}}"));
            Expect.True(plan.Contains("queryPlanner"), "explain");
        }),

        new("gridfs.roundtrip", null, async (db, _, _) =>
        {
            var bucket = new GridFSBucket(db);
            var payload = RandomNumberGenerator.GetBytes(600_000); // several 255 KiB chunks
            var id = await bucket.UploadFromBytesAsync("big.bin", payload, new GridFSUploadOptions { Metadata = D("{kind: 'test'}") });
            Expect.True((await bucket.DownloadAsBytesAsync(id)).AsSpan().SequenceEqual(payload), "downloaded bytes match");
            var files = await (await bucket.FindAsync(Builders<GridFSFileInfo>.Filter.Eq("metadata.kind", "test"))).ToListAsync();
            Expect.Equal(files.Select(f => f.Filename), ["big.bin"], "bucket.Find");
            await bucket.DeleteAsync(id);
            Expect.Equal(await db.C("fs.chunks").CountDocumentsAsync("{}"), 0L, "chunks deleted");
        }),

        // The C# driver translates LINQ into aggregation pipelines (and CountDocuments, Any, First,
        // GroupBy...), so this exercises different server code paths than hand-written queries.
        new("linq.queryable", null, async (db, _, _) =>
        {
            var orders = db.GetCollection<Order>("orders");
            var placed = new DateTime(2024, 1, 15, 0, 0, 0, DateTimeKind.Utc);
            await orders.InsertManyAsync([
                new Order { Customer = "Ana", Total = 120.50m, Status = OrderStatus.Paid, Placed = placed, Lines = [new("pen", 2), new("ink", 1)] },
                new Order { Customer = "Ana", Total = 15.25m, Status = OrderStatus.Pending, Placed = placed.AddDays(3), Lines = [new("pad", 1)] },
                new Order { Customer = "Bob", Total = 80m, Status = OrderStatus.Paid, Placed = placed.AddDays(10), Lines = [new("pen", 5)] },
                new Order { Customer = "Cy", Total = 9.99m, Status = OrderStatus.Cancelled, Placed = placed.AddDays(20), Lines = [] },
            ]);
            var q = orders.AsQueryable();

            var big = await q.Where(o => o.Total > 50 && o.Status == OrderStatus.Paid).OrderByDescending(o => o.Total)
                .Select(o => new { o.Customer, o.Total }).ToListAsync();
            Expect.Equal(string.Join(",", big.Select(o => $"{o.Customer}:{o.Total}")), "Ana:120.50,Bob:80", "Where/OrderBy/Select");

            var perCustomer = await q.GroupBy(o => o.Customer)
                .Select(g => new { Customer = g.Key, Sum = g.Sum(o => o.Total), Count = g.Count() })
                .OrderBy(x => x.Customer).ToListAsync();
            Expect.Equal(string.Join(",", perCustomer.Select(x => $"{x.Customer}:{x.Sum}/{x.Count}")), "Ana:135.75/2,Bob:80/1,Cy:9.99/1", "GroupBy Sum/Count (decimal)");

            Expect.Equal(await q.CountAsync(o => o.Lines.Any(l => l.Sku == "pen")), 2, "Any on a nested array");
            Expect.Equal(await q.AnyAsync(o => o.Customer.ToLower() == "bob"), true, "string.ToLower");
            Expect.Equal((await q.FirstAsync(o => o.Customer.StartsWith("C"))).Total, 9.99m, "StartsWith + decimal round trip");
            Expect.Equal(await q.Where(o => o.Placed >= placed.AddDays(5)).CountAsync(), 2, "DateTime compare");
            Expect.Equal(await q.SumAsync(o => o.Lines.Sum(l => l.Qty)), 9, "nested Sum");
            var skus = await q.SelectMany(o => o.Lines).Select(l => l.Sku).Distinct().ToListAsync();
            Expect.Equal(skus.Order(), ["ink", "pad", "pen"], "SelectMany/Distinct");

            var fetched = await orders.Find(o => o.Customer == "Bob").FirstAsync();
            Expect.Equal((fetched.Status, fetched.Placed, fetched.ExternalId != Guid.Empty), (OrderStatus.Paid, placed.AddDays(10), true), "POCO round trip");
        }),

        // ----------------------------------------------------------------------------------------
        // Known gaps: these are expected to fail until LocalMongo implements them
        // ----------------------------------------------------------------------------------------
        new("txn.commit_abort", null, async (db, client, _) =>
        {
            var c = db.C("tx");
            await c.InsertOneAsync(D("{_id: 0}"));
            using var session = await client.StartSessionAsync();
            await session.WithTransactionAsync(async (s, ct) =>
            {
                await c.InsertOneAsync(s, D("{_id: 1}"), cancellationToken: ct);
                await c.UpdateOneAsync(s, "{_id: 0}", "{$set: {seen: true}}", cancellationToken: ct);
                Expect.Equal(await c.CountDocumentsAsync("{}"), 1L, "uncommitted writes are invisible outside the transaction");
                Expect.Equal(await c.CountDocumentsAsync(s, "{}", cancellationToken: ct), 2L, "the transaction reads its own writes");
                return true;
            });
            Expect.Equal(await c.CountDocumentsAsync("{}"), 2L, "committed");
            using var aborted = await client.StartSessionAsync();
            aborted.StartTransaction();
            await c.InsertOneAsync(aborted, D("{_id: 2}"));
            await aborted.AbortTransactionAsync();
            Expect.Equal(await c.CountDocumentsAsync("{}"), 2L, "an aborted transaction leaves nothing behind");
        }),

        new("gap.change_streams", "change streams (needs replica-set mode)", async (db, _, _) =>
        {
            var c = db.C("watched");
            using var stream = await c.WatchAsync(new ChangeStreamOptions { MaxAwaitTime = TimeSpan.FromMilliseconds(500) });
            await c.InsertOneAsync(D("{x: 1}"));
            ChangeStreamDocument<BsonDocument>? change = null;
            for (var i = 0; i < 3 && change is null; i++)
                if (await stream.MoveNextAsync()) change = stream.Current.FirstOrDefault();
            Expect.Equal(change?.OperationType, ChangeStreamOperationType.Insert, "change event");
        }),

        new("gap.text_search", "$text search", async (db, _, _) =>
        {
            var c = db.C("articles");
            await c.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>("{body: 'text'}"));
            await c.InsertManyAsync([D("{body: 'the quick brown fox'}"), D("{body: 'lazy dogs sleep'}")]);
            Expect.Equal(await c.CountDocumentsAsync("{$text: {$search: 'fox'}}"), 1L, "$text hits");
        }),

        new("gap.collation", "collations (case-insensitive compare)", async (db, _, _) =>
        {
            var c = db.C("coll_ci");
            await c.InsertManyAsync([D("{n: 'Ana'}"), D("{n: 'ana'}"), D("{n: 'Bob'}")]);
            var hits = await c.CountDocumentsAsync("{n: 'ANA'}", new CountOptions { Collation = new Collation("en", strength: CollationStrength.Secondary) });
            Expect.Equal(hits, 2L, "case-insensitive matches");
        }),

        new("gap.geo_near", "geospatial queries", async (db, _, _) =>
        {
            var c = db.C("places");
            await c.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>("{loc: '2dsphere'}"));
            await c.InsertManyAsync([
                D("{n: 'near', loc: {type: 'Point', coordinates: [-77.03, -12.04]}}"),
                D("{n: 'far', loc: {type: 'Point', coordinates: [2.35, 48.85]}}"),
            ]);
            var near = await c.Find("{loc: {$near: {$geometry: {type: 'Point', coordinates: [-77.0, -12.0]}, $maxDistance: 50000}}}").FirstOrDefaultAsync();
            Expect.Equal(near?["n"].AsString, "near", "$near");
        }),

        new("gap.views", "views", async (db, _, _) =>
        {
            await db.C("vsrc").InsertManyAsync([D("{v: 1}"), D("{v: 2}")]);
            await db.CreateViewAsync("big_v", "vsrc", P("{$match: {v: {$gt: 1}}}"));
            Expect.Equal(await db.C("big_v").CountDocumentsAsync("{}"), 1L, "view filters");
        }),

        new("gap.capped", "capped collections", async (db, _, _) =>
        {
            await db.CreateCollectionAsync("capped_log", new CreateCollectionOptions { Capped = true, MaxSize = 4096, MaxDocuments = 3 });
            var c = db.C("capped_log");
            await c.InsertManyAsync(Enumerable.Range(0, 5).Select(i => new BsonDocument("i", i)));
            Expect.Json(new BsonArray(await c.Find("{}").Field("i")), "[2, 3, 4]", "capped keeps newest 3");
        }),

        new("gap.timeseries", "time-series collections", async (db, _, _) =>
        {
            await db.CreateCollectionAsync("metrics", new CreateCollectionOptions { TimeSeriesOptions = new TimeSeriesOptions("ts", "sensor") });
            var info = await (await db.ListCollectionsAsync(new ListCollectionsOptions { Filter = "{name: 'metrics'}" })).FirstAsync();
            Expect.Equal(info["type"].AsString, "timeseries", "collection type");
        }),

        new("gap.where", "$where / server-side JavaScript", async (db, _, _) =>
        {
            var c = db.C("js");
            await c.InsertManyAsync([D("{a: 1, b: 1}"), D("{a: 1, b: 2}")]);
            Expect.Equal(await c.CountDocumentsAsync("{$where: 'this.a == this.b'}"), 1L, "$where");
        }),

        new("gap.regex_lookahead", "PCRE look-around in $regex", async (db, _, _) =>
        {
            var c = db.C("rx");
            await c.InsertManyAsync([D("{s: 'foobar'}"), D("{s: 'foobaz'}")]);
            Expect.Equal(await c.CountDocumentsAsync("{s: {$regex: 'foo(?=bar)'}}"), 1L, "look-ahead");
        }),

        new("gap.agg_bucket", "$bucket / $bucketAuto", async (db, _, _) =>
        {
            var c = db.C("bk");
            await c.InsertManyAsync(new[] { 1, 5, 12, 30 }.Select(p => new BsonDocument("p", p)));
            var out_ = await c.Aggregate(P("{$bucket: {groupBy: '$p', boundaries: [0, 10, 100]}}")).ToListAsync();
            Expect.Json(new BsonArray(out_), "[{_id: 0, count: 2}, {_id: 10, count: 2}]", "$bucket");
        }),

        new("gap.agg_graph_lookup", "$graphLookup", async (db, _, _) =>
        {
            var c = db.C("emp");
            await c.InsertManyAsync([D("{_id: 1, boss: null}"), D("{_id: 2, boss: 1}"), D("{_id: 3, boss: 2}")]);
            var out_ = await c.Aggregate(P("{$match: {_id: 3}}",
                "{$graphLookup: {from: 'emp', startWith: '$boss', connectFromField: 'boss', connectToField: '_id', as: 'chain'}}")).FirstAsync();
            Expect.Equal(out_["chain"].AsBsonArray.Count, 2, "management chain");
        }),

        new("gap.agg_window_fields", "$setWindowFields", async (db, _, _) =>
        {
            var c = db.C("win");
            await c.InsertManyAsync(Enumerable.Range(0, 3).Select(d => new BsonDocument { { "d", d }, { "v", d * 10 } }));
            var out_ = await c.Aggregate(P("{$setWindowFields: {sortBy: {d: 1}, output: {run: {$sum: '$v', window: {documents: ['unbounded', 'current']}}}}}")).ToListAsync();
            Expect.Json(new BsonArray(out_.Select(d => d["run"])), "[0, 10, 30]", "running total");
        }),

        new("auth.scram", null, async (_, client, uri) =>
        {
            // A production-style URI with credentials: LocalMongo never enforces auth, but it knows the users.
            var admin = client.GetDatabase("admin");
            try { await admin.RunCommandAsync<BsonDocument>(D("{dropUser: 'clients_tester'}")); } catch (MongoCommandException) { }
            await admin.RunCommandAsync<BsonDocument>(D("{createUser: 'clients_tester', pwd: 'secret', roles: ['root']}"));
            try
            {
                var settings = MongoClientSettings.FromConnectionString(uri);
                settings.Credential = MongoCredential.CreateCredential("admin", "clients_tester", "secret");
                settings.ServerSelectionTimeout = TimeSpan.FromSeconds(3);
                using var authed = new MongoClient(settings);
                var status = await authed.GetDatabase("admin").RunCommandAsync<BsonDocument>(D("{connectionStatus: 1}"));
                Expect.Json(status["authInfo"]["authenticatedUsers"], "[{user: 'clients_tester', db: 'admin'}]", "authenticated users");
            }
            finally
            {
                await admin.RunCommandAsync<BsonDocument>(D("{dropUser: 'clients_tester'}"));
            }
        }),
    ];
}

enum OrderStatus { Pending, Paid, Cancelled }

record OrderLine(string Sku, int Qty);

class Order
{
    public ObjectId Id { get; set; }
    public Guid ExternalId { get; set; } = Guid.NewGuid();
    public required string Customer { get; set; }
    public decimal Total { get; set; }
    public OrderStatus Status { get; set; }
    public DateTime Placed { get; set; }
    public List<OrderLine> Lines { get; set; } = [];
    [BsonIgnoreIfNull] public string? Notes { get; set; }
}

class CheckFailed(string message) : Exception(message);

static class Expect
{
    public static void True(bool condition, string message)
    {
        if (!condition) throw new CheckFailed(message);
    }

    public static void Equal<T>(T actual, T expected, string what)
    {
        if (!EqualityComparer<T>.Default.Equals(actual, expected))
            throw new CheckFailed($"{what}: expected {expected}, got {actual}");
    }

    public static void Equal<T>(IEnumerable<T> actual, IEnumerable<T> expected, string what)
    {
        if (!actual.SequenceEqual(expected))
            throw new CheckFailed($"{what}: expected [{string.Join(", ", expected)}], got [{string.Join(", ", actual)}]");
    }

    /// <summary>Compares a value with a JSON literal; numbers compare by value whatever their BSON type.</summary>
    public static void Json(BsonValue actual, string expectedJson, string what)
    {
        var expected = BsonDocument.Parse($"{{v: {expectedJson}}}")["v"];
        var settings = new JsonWriterSettings { OutputMode = JsonOutputMode.RelaxedExtendedJson };
        string Normal(BsonValue v) => v.ToJson(settings).Replace(".0,", ",").Replace(".0 }", " }").Replace(".0]", "]");
        if (Normal(actual) != Normal(expected))
            throw new CheckFailed($"{what}: expected {expected.ToJson(settings)}, got {actual.ToJson(settings)}");
    }
}
