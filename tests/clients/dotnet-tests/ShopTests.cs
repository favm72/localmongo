using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Driver;
using MongoDB.Driver.Linq;

namespace LocalMongo.XunitExample;

public class Customer
{
    [BsonId] public ObjectId Id { get; set; }
    public string Name { get; set; } = "";
    public string Email { get; set; } = "";
    public string Country { get; set; } = "";
    public int Age { get; set; }
    public List<string> Tags { get; set; } = new();
    public Address? Address { get; set; }
    public DateTime CreatedAt { get; set; }
    public bool Active { get; set; } = true;
}

public class Address
{
    public string City { get; set; } = "";
    public string Zip { get; set; } = "";
}

public class Product
{
    [BsonId] public ObjectId Id { get; set; }
    public string Name { get; set; } = "";
    public string Category { get; set; } = "";
    public double Price { get; set; }
    public int Stock { get; set; }
    public List<string> Tags { get; set; } = new();
}

public class Counter
{
    [BsonId] public string Id { get; set; } = "";
    public long Seq { get; set; }
}

// Every test method gets its own empty database (`Db`) on one throwaway server shared by the whole run.
public class ShopTests : LocalMongoTest
{
    private IMongoCollection<Customer> Customers => Db.GetCollection<Customer>("customers");

    private async Task SeedCustomers()
    {
        var now = new DateTime(2024, 5, 1, 12, 0, 0, DateTimeKind.Utc);
        await Customers.InsertManyAsync(new[]
        {
            new Customer { Name = "Ana", Email = "ana@x.io", Country = "PE", Age = 34, Tags = { "vip", "early" }, Address = new() { City = "Lima", Zip = "15001" }, CreatedAt = now },
            new Customer { Name = "Bruno", Email = "bruno@x.io", Country = "BR", Age = 27, Tags = { "early" }, CreatedAt = now.AddDays(1) },
            new Customer { Name = "Carla", Email = "carla@x.io", Country = "PE", Age = 45, Tags = { }, Address = new() { City = "Cusco", Zip = "08000" }, CreatedAt = now.AddDays(2), Active = false },
            new Customer { Name = "Dario", Email = "dario@x.io", Country = "AR", Age = 19, Tags = { "student" }, CreatedAt = now.AddDays(3) },
        });
    }

    [Fact]
    public async Task Connects_and_pings()
    {
        var reply = await Db.RunCommandAsync<BsonDocument>(new BsonDocument("ping", 1));
        Assert.Equal(1.0, reply["ok"].ToDouble());
    }

    [Fact]
    public async Task Seed_data_is_loaded()
    {
        await SeedAsync("shop");
        var products = Db.GetCollection<Product>("products");
        var office = await products.Find(p => p.Category == "office").SortBy(p => p.Price).ToListAsync();
        Assert.Equal(new[] { "Notebook", "Office Chair" }, office.Select(p => p.Name));
    }

    [Fact]
    public async Task Poco_crud_round_trip()
    {
        await SeedCustomers();
        var adults = await Customers.Find(c => c.Age >= 21 && c.Active).SortBy(c => c.Name).ToListAsync();
        Assert.Equal(new[] { "Ana", "Bruno" }, adults.Select(c => c.Name));
        Assert.Equal(DateTimeKind.Utc, adults[0].CreatedAt.Kind);
        Assert.Equal("Lima", adults[0].Address!.City);

        var upd = await Customers.UpdateOneAsync(c => c.Name == "Bruno",
            Builders<Customer>.Update.Inc(c => c.Age, 1).Push(c => c.Tags, "upgraded").Set(c => c.Address, new Address { City = "Rio" }));
        Assert.Equal(1, upd.ModifiedCount);
        var bruno = await Customers.Find(c => c.Name == "Bruno").SingleAsync();
        Assert.Equal(28, bruno.Age);
        Assert.Contains("upgraded", bruno.Tags);

        var many = await Customers.UpdateManyAsync(c => c.Country == "PE", Builders<Customer>.Update.Set(c => c.Active, true));
        Assert.Equal(2, many.MatchedCount);

        bruno.Email = "b@new.io";
        var rep = await Customers.ReplaceOneAsync(c => c.Id == bruno.Id, bruno);
        Assert.Equal(1, rep.ModifiedCount);

        var del = await Customers.DeleteManyAsync(c => c.Age < 21);
        Assert.Equal(1, del.DeletedCount);
        Assert.Equal(3, await Customers.CountDocumentsAsync(FilterDefinition<Customer>.Empty));
        Assert.Equal(3, await Customers.EstimatedDocumentCountAsync());
    }

    [Fact]
    public async Task Builders_filters_and_projections()
    {
        await SeedCustomers();
        var f = Builders<Customer>.Filter;
        var filter = f.In(c => c.Country, new[] { "PE", "AR" }) & f.AnyEq(c => c.Tags, "early")
                   | f.Regex(c => c.Email, new BsonRegularExpression("^dar", "i"));
        var names = await Customers.Find(filter).SortByDescending(c => c.Age).Project(c => c.Name).ToListAsync();
        Assert.Equal(new[] { "Ana", "Dario" }, names);

        var withCity = await Customers.Find(f.Exists("Address.City") & f.Eq("Address.City", "Cusco")).FirstAsync();
        Assert.Equal("Carla", withCity.Name);

        var sized = await Customers.CountDocumentsAsync(f.Size(c => c.Tags, 0));
        Assert.Equal(1, sized);

        var elem = await Customers.Find(f.ElemMatch<string>("Tags", new BsonDocument("$in", new BsonArray { "vip", "student" }))).CountDocumentsAsync();
        Assert.Equal(2, elem);
    }

    [Fact]
    public async Task Linq_queries()
    {
        await SeedCustomers();
        var q = Customers.AsQueryable();

        var page = await q.Where(c => c.Age > 18).OrderBy(c => c.Age).Skip(1).Take(2)
            .Select(c => new { c.Name, c.Age }).ToListAsync();
        Assert.Equal(new[] { "Bruno", "Ana" }, page.Select(p => p.Name));

        var byCountry = await q.GroupBy(c => c.Country)
            .Select(g => new { Country = g.Key, Count = g.Count(), AvgAge = g.Average(c => c.Age) })
            .OrderBy(x => x.Country).ToListAsync();
        Assert.Equal(new[] { "AR", "BR", "PE" }, byCountry.Select(x => x.Country));
        Assert.Equal(2, byCountry[2].Count);
        Assert.Equal(39.5, byCountry[2].AvgAge);

        Assert.True(await q.AnyAsync(c => c.Tags.Contains("vip")));
        Assert.Equal(2, await q.CountAsync(c => c.Country == "PE"));
        var oldest = await q.OrderByDescending(c => c.Age).FirstAsync();
        Assert.Equal("Carla", oldest.Name);
        var upper = await q.Where(c => c.Name.ToLower().StartsWith("b")).Select(c => c.Name.ToUpper()).ToListAsync();
        Assert.Equal(new[] { "BRUNO" }, upper);
        var maxAge = await q.MaxAsync(c => c.Age);
        Assert.Equal(45, maxAge);
        var tagCount = await q.SumAsync(c => c.Tags.Count);
        Assert.Equal(4, tagCount);
    }

    [Fact]
    public async Task Aggregate_fluent_pipeline()
    {
        await SeedCustomers();
        var result = await Customers.Aggregate()
            .Match(c => c.Active)
            .Unwind<Customer, BsonDocument>(c => c.Tags)
            .Group(new BsonDocument { { "_id", "$Tags" }, { "n", new BsonDocument("$sum", 1) } })
            .Sort(new BsonDocument { { "n", -1 }, { "_id", 1 } })
            .ToListAsync();
        Assert.Equal("early", result[0]["_id"].AsString);
        Assert.Equal(2, result[0]["n"].AsInt32);
    }

    [Fact]
    public async Task Unique_index_raises_duplicate_key()
    {
        await Customers.Indexes.CreateOneAsync(new CreateIndexModel<Customer>(
            Builders<Customer>.IndexKeys.Ascending(c => c.Email), new CreateIndexOptions { Unique = true }));
        await Customers.InsertOneAsync(new Customer { Name = "A", Email = "dup@x.io" });
        var ex = await Assert.ThrowsAsync<MongoWriteException>(() => Customers.InsertOneAsync(new Customer { Name = "B", Email = "dup@x.io" }));
        Assert.Equal(ServerErrorCategory.DuplicateKey, ex.WriteError.Category);

        var names = await (await Customers.Indexes.ListAsync()).ToListAsync();
        Assert.Contains(names, i => i["name"] == "Email_1" && i["unique"].AsBoolean);
    }

    [Fact]
    public async Task Find_one_and_update_counter()
    {
        var counters = Db.GetCollection<Counter>("counters");
        var opts = new FindOneAndUpdateOptions<Counter> { IsUpsert = true, ReturnDocument = ReturnDocument.After };
        var first = await counters.FindOneAndUpdateAsync<Counter>(c => c.Id == "orders", Builders<Counter>.Update.Inc(c => c.Seq, 1L), opts);
        var second = await counters.FindOneAndUpdateAsync<Counter>(c => c.Id == "orders", Builders<Counter>.Update.Inc(c => c.Seq, 1L), opts);
        Assert.Equal(1, first.Seq);
        Assert.Equal(2, second.Seq);
        var deleted = await counters.FindOneAndDeleteAsync(c => c.Id == "orders");
        Assert.Equal(2, deleted.Seq);
    }

    [Fact]
    public async Task Bulk_write_mixed_operations()
    {
        await SeedCustomers();
        var result = await Customers.BulkWriteAsync(new WriteModel<Customer>[]
        {
            new InsertOneModel<Customer>(new Customer { Name = "Eva", Country = "CL", Age = 50 }),
            new UpdateOneModel<Customer>(Builders<Customer>.Filter.Eq(c => c.Name, "Ana"), Builders<Customer>.Update.Set(c => c.Age, 35)),
            new UpdateOneModel<Customer>(Builders<Customer>.Filter.Eq(c => c.Name, "Zoe"), Builders<Customer>.Update.Set(c => c.Age, 22)) { IsUpsert = true },
            new DeleteOneModel<Customer>(Builders<Customer>.Filter.Eq(c => c.Name, "Dario")),
        });
        Assert.Equal(1, result.InsertedCount);
        Assert.Equal(1, result.ModifiedCount);
        Assert.Single(result.Upserts);
        Assert.Equal(1, result.DeletedCount);
        Assert.Equal(5, await Customers.CountDocumentsAsync(FilterDefinition<Customer>.Empty));
    }

    [Fact]
    public async Task Paging_with_skip_and_limit_across_batches()
    {
        var items = Db.GetCollection<BsonDocument>("items");
        await items.InsertManyAsync(Enumerable.Range(0, 500).Select(i => new BsonDocument { { "i", i }, { "even", i % 2 == 0 } }));
        var page = await items.Find(new BsonDocument("even", true)).Sort(new BsonDocument("i", 1)).Skip(100).Limit(3).ToListAsync();
        Assert.Equal(new[] { 200, 202, 204 }, page.Select(d => d["i"].AsInt32));
        var all = await items.Find(FilterDefinition<BsonDocument>.Empty, new FindOptions { BatchSize = 50 }).ToListAsync();
        Assert.Equal(500, all.Count);
    }

    [Fact]
    public async Task Transactions_commit_and_abort()
    {
        using var session = await Db.Client.StartSessionAsync();
        session.StartTransaction();
        Customers.InsertOne(session, new Customer { Name = "committed" });
        Assert.Equal(0, Customers.CountDocuments(FilterDefinition<Customer>.Empty)); // invisible outside the transaction
        Assert.Equal(1, Customers.CountDocuments(session, FilterDefinition<Customer>.Empty));
        await session.CommitTransactionAsync();

        session.StartTransaction();
        Customers.InsertOne(session, new Customer { Name = "aborted" });
        await session.AbortTransactionAsync();

        Assert.Equal(new[] { "committed" }, Customers.AsQueryable().Select(c => c.Name).ToList());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    public async Task Every_test_starts_with_an_empty_database(int attempt)
    {
        // All five run against the same server and use the same collection name, yet each one sees
        // only its own document, because each has its own database.
        var c = Db.GetCollection<BsonDocument>("shared_name");
        Assert.Equal(0, await c.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        await c.InsertOneAsync(new BsonDocument("attempt", attempt));
        Assert.Equal(1, await c.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
    }

    [Fact]
    public async Task Runs_on_a_throwaway_server_not_the_development_instance()
    {
        var status = await Db.Client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("serverStatus", 1));
        Assert.Equal(new BsonDocument { { "name", "localmongo" }, { "persistent", false } }, status["storageEngine"].AsBsonDocument);
        Assert.NotEqual(27017, Db.Client.Settings.Servers.Single().Port);
    }
}
