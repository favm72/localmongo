using System.Diagnostics;
using MongoDB.Bson;
using MongoDB.Driver;

namespace LocalMongo.ClientCheck;

/// <summary>Finds the regular, persistent LocalMongo instance and starts it when it is down.</summary>
static class LocalMongoServer
{
    public const string DefaultUri = "mongodb://127.0.0.1:27017/";

    /// <summary>Connects to <paramref name="uri"/>; when mayStart is true, runs `localmongo start` if nothing answers.</summary>
    public static async Task<MongoClient> EnsureRunningAsync(string uri, bool mayStart)
    {
        try
        {
            return await ProbeAsync(uri, TimeSpan.FromMilliseconds(500));
        }
        catch (TimeoutException) when (mayStart)
        {
        }
        catch (TimeoutException)
        {
            throw new InvalidOperationException($"nothing is listening at {uri}");
        }

        var exe = FindExecutable();
        Console.WriteLine($"nothing on {uri}: starting the default instance ({exe} start)");
        using var start = Process.Start(new ProcessStartInfo(exe, "start") { UseShellExecute = false })
            ?? throw new InvalidOperationException($"could not run {exe}");
        await start.WaitForExitAsync();
        if (start.ExitCode != 0) throw new InvalidOperationException($"{exe} start failed ({start.ExitCode})");
        return await ProbeAsync(uri, TimeSpan.FromSeconds(5));
    }

    static async Task<MongoClient> ProbeAsync(string uri, TimeSpan timeout)
    {
        var settings = MongoClientSettings.FromConnectionString(uri);
        settings.ServerSelectionTimeout = timeout;
        var client = new MongoClient(settings);
        try
        {
            await client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("ping", 1));
            return client;
        }
        catch (TimeoutException)
        {
            client.Dispose();
            throw;
        }
    }

    public static async Task<string> DescribeAsync(MongoClient client)
    {
        var status = await client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("serverStatus", 1));
        var engine = status.GetValue("storageEngine", new BsonDocument()).AsBsonDocument;
        if (engine.GetValue("name", "") != "localmongo") return "NOT LocalMongo";
        return engine.GetValue("persistent", false).AsBoolean ? "LocalMongo, persistent" : "LocalMongo, in-memory";
    }

    /// <summary>LOCALMONGO_EXE, or the most recent target/{debug,release}/localmongo above this folder.</summary>
    static string FindExecutable()
    {
        var fromEnv = Environment.GetEnvironmentVariable("LOCALMONGO_EXE");
        if (!string.IsNullOrEmpty(fromEnv)) return fromEnv;
        var exe = OperatingSystem.IsWindows() ? "localmongo.exe" : "localmongo";
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var found = new[] { "debug", "release" }
                .Select(p => new FileInfo(Path.Combine(dir.FullName, "target", p, exe)))
                .Where(f => f.Exists)
                .OrderByDescending(f => f.LastWriteTimeUtc)
                .FirstOrDefault();
            if (found is not null) return found.FullName;
        }
        throw new FileNotFoundException("localmongo executable not found: run `cargo build` or set LOCALMONGO_EXE");
    }
}
