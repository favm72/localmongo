using System.Diagnostics;
using System.Text.Json;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;

namespace LocalMongo.XunitExample;

/// <summary>
/// A throwaway, in-memory LocalMongo server shared by every test in the test run (xUnit runs test
/// classes in parallel, so it is a process-wide singleton started on first use). Copy this file and
/// <see cref="LocalMongoTest"/> into your own test project.
///
/// These tests never use your persistent development instance (port 27017): they start their own
/// server, and they ignore MONGODB_URI on purpose, so no development data can leak into a test.
/// </summary>
public sealed class LocalMongoTestServer
{
    static readonly Lazy<Task<LocalMongoTestServer>> Instance = new(StartAsync);

    // Kept in a static field on purpose: if the Process object were garbage collected, its stdin pipe
    // would close and --exit-with-parent would stop the server in the middle of the test run.
    readonly Process _process;

    LocalMongoTestServer(Process process, MongoClient client)
    {
        _process = process;
        Client = client;
    }

    public MongoClient Client { get; }

    public static Task<LocalMongoTestServer> GetAsync() => Instance.Value;

    static async Task<LocalMongoTestServer> StartAsync()
    {
        var psi = new ProcessStartInfo(FindExecutable())
        {
            RedirectStandardInput = true, // --exit-with-parent: the server stops when this pipe closes, even if we crash
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        foreach (var arg in new[] { "serve", "--in-memory", "--port", "0", "--exit-with-parent", "--log-level", "warn" })
            psi.ArgumentList.Add(arg);

        var process = Process.Start(psi) ?? throw new InvalidOperationException("could not start localmongo");
        process.ErrorDataReceived += (_, _) => { };
        process.BeginErrorReadLine();
        AppDomain.CurrentDomain.ProcessExit += (_, _) => Kill(process);
        try
        {
            // The first stdout line is a JSON object: {"uri": "...", "port": N, "persistent": false, ...}
            var line = await process.StandardOutput.ReadLineAsync().WaitAsync(TimeSpan.FromSeconds(15))
                ?? throw new InvalidOperationException("localmongo exited before reporting its port");
            using var ready = JsonDocument.Parse(line);
            if (ready.RootElement.GetProperty("persistent").GetBoolean())
                throw new InvalidOperationException("tests must run on an in-memory server");
            return new LocalMongoTestServer(process, new MongoClient(ready.RootElement.GetProperty("uri").GetString()!));
        }
        catch
        {
            Kill(process);
            throw;
        }
    }

    static void Kill(Process process)
    {
        try
        {
            if (!process.HasExited) process.Kill(entireProcessTree: true);
        }
        catch (Exception)
        {
            // Already gone.
        }
    }

    /// <summary>LOCALMONGO_EXE, the newest build in a parent folder's target/, or `localmongo` on the PATH.</summary>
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
        return exe; // on the PATH
    }
}

/// <summary>
/// Base class for tests: xUnit creates a new instance per test, so every test gets its own empty
/// database on the shared server, dropped afterwards. Tests can run in parallel without conflicts.
/// </summary>
public abstract class LocalMongoTest : IAsyncLifetime
{
    /// <summary>The test's own, empty database.</summary>
    protected IMongoDatabase Db { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        var server = await LocalMongoTestServer.GetAsync();
        Db = server.Client.GetDatabase($"t_{Guid.NewGuid():N}"[..14]);
    }

    public async Task DisposeAsync() => await Db.Client.DropDatabaseAsync(Db.DatabaseNamespace.DatabaseName);

    /// <summary>Loads seed/&lt;source&gt;/&lt;collection&gt;.json (Extended JSON: an array, or one document per line).</summary>
    protected async Task SeedAsync(string source)
    {
        var folder = Path.Combine(AppContext.BaseDirectory, "seed", source);
        foreach (var file in Directory.GetFiles(folder, "*.json").Order())
        {
            var text = (await File.ReadAllTextAsync(file)).Trim();
            var docs = text.StartsWith('[')
                ? BsonSerializer.Deserialize<BsonArray>(text).Select(d => d.AsBsonDocument)
                : text.Split('\n').Where(l => l.Trim().Length > 0).Select(BsonDocument.Parse);
            await Db.GetCollection<BsonDocument>(Path.GetFileNameWithoutExtension(file)).InsertManyAsync(docs);
        }
    }
}
