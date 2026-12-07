// Runs the official MongoDB C# driver against LocalMongo and reports which features work.
//
//   dotnet run                                          # your regular, persistent "default" instance (port 27017)
//   dotnet run -- --uri mongodb://127.0.0.1:28000/      # another running server
//   dotnet run -- --json results.json                   # also writes the results as JSON
//   dotnet run -- --only gap.                           # runs only checks whose name contains the text
//
// This is a regular client of the persistent development instance: if nothing listens on 27017 it
// runs `localmongo start` first, and it never stops the instance. It only touches its own database
// (clients_dotnet), which it drops after every check. For tests with throwaway servers, see
// ../dotnet-tests.
//
// Every check is either "core" (LocalMongo supports it: a failure is a regression) or a known gap
// (LocalMongo does not support it yet: a failure is expected, a pass means the gap was closed).

using System.Diagnostics;
using System.Text.Json;
using LocalMongo.ClientCheck;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;

BsonSerializer.RegisterSerializer(new GuidSerializer(GuidRepresentation.Standard));

string? explicitUri = Arg("--uri") ?? Environment.GetEnvironmentVariable("MONGODB_URI");
string uri = explicitUri ?? LocalMongoServer.DefaultUri;
string? jsonPath = Arg("--json");
string? only = Arg("--only");

var client = await LocalMongoServer.EnsureRunningAsync(uri, mayStart: explicitUri is null);
var driverVersion = typeof(MongoClient).Assembly.GetName().Version!.ToString(3);
Console.WriteLine($"MongoDB C# driver {driverVersion} (.NET {Environment.Version}) -> {uri} ({await LocalMongoServer.DescribeAsync(client)})\n");

var results = new List<CheckResult>();
try
{
    await client.DropDatabaseAsync(Checks.DbName);
    foreach (var check in Checks.All)
    {
        if (only is not null && !check.Name.Contains(only)) continue;
        var sw = Stopwatch.StartNew();
        string status, detail;
        try
        {
            await check.Run(client.GetDatabase(Checks.DbName), client, uri);
            (status, detail) = check.Gap is null ? ("PASS", "") : ("NOW WORKS", check.Gap);
        }
        catch (Exception e)
        {
            status = check.Gap is null ? "FAIL" : "MISSING";
            detail = $"{e.GetType().Name}: {FirstLine(e.Message)}";
            if (check.Gap is null && Environment.GetEnvironmentVariable("VERBOSE") is not null) Console.Error.WriteLine(e);
        }
        results.Add(new CheckResult(check.Name, status, detail, check.Gap, Math.Round(sw.Elapsed.TotalMilliseconds, 1)));
        Console.WriteLine($"  {status,-9} {check.Name,-28} {detail}");
        await client.DropDatabaseAsync(Checks.DbName);
    }
}
finally
{
    await client.DropDatabaseAsync(Checks.DbName); // leave nothing behind; the instance itself keeps running
    client.Dispose();
}

var counts = new[] { "PASS", "FAIL", "MISSING", "NOW WORKS" }.ToDictionary(s => s, s => results.Count(r => r.Status == s));
Console.WriteLine("\n" + string.Join("  ", counts.Select(kv => $"{kv.Key}: {kv.Value}")));
if (counts["FAIL"] > 0) Console.WriteLine("FAIL = a supported feature is broken (regression).");
if (counts["NOW WORKS"] > 0) Console.WriteLine("NOW WORKS = a known gap passes: move it to the core checks.");
if (jsonPath is not null)
{
    var payload = new { client = $"dotnet (MongoDB.Driver {driverVersion})", results };
    var options = new JsonSerializerOptions { WriteIndented = true, PropertyNamingPolicy = JsonNamingPolicy.CamelCase };
    await File.WriteAllTextAsync(jsonPath, JsonSerializer.Serialize(payload, options));
}
return counts["FAIL"] > 0 ? 1 : 0;

string? Arg(string name)
{
    var i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
}

static string FirstLine(string text)
{
    var line = text.Trim().Split('\n')[0].Trim();
    return line.Length > 160 ? line[..160] : line;
}

record CheckResult(string Name, string Status, string Detail, string? Gap, double Ms);
