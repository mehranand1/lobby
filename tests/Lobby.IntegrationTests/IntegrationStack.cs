using System.Net.Http.Json;
using Npgsql;
using StackExchange.Redis;

namespace Lobby.IntegrationTests;

public sealed class DockerFactAttribute : FactAttribute
{
    public DockerFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("LOBBY_RUN_INTEGRATION_TESTS") != "1")
        {
            Skip = "Start the dedicated Compose stack and set LOBBY_RUN_INTEGRATION_TESTS=1.";
        }
    }
}

public sealed class IntegrationStack : IAsyncLifetime
{
    private ConnectionMultiplexer _redis = null!;
    private NpgsqlDataSource _postgres = null!;

    public string Pool { get; } = Environment.GetEnvironmentVariable("LOBBY_POOL") ?? "verify";
    public string Prefix => $"lobby:{Pool}";
    public Uri ServerA { get; } = new($"http://127.0.0.1:{Port("LOBBY_SERVER_A_PORT", 15081)}");
    public Uri ServerB { get; } = new($"http://127.0.0.1:{Port("LOBBY_SERVER_B_PORT", 15082)}");
    public string ReplicaA { get; private set; } = string.Empty;
    public string ReplicaB { get; private set; } = string.Empty;
    public IDatabase Redis => _redis.GetDatabase();
    public ISubscriber Subscriber => _redis.GetSubscriber();

    public ValueTask<NpgsqlConnection> OpenDatabaseAsync(CancellationToken token) => _postgres.OpenConnectionAsync(token);

    public async Task InitializeAsync()
    {
        if (Environment.GetEnvironmentVariable("LOBBY_RUN_INTEGRATION_TESTS") != "1")
        {
            return;
        }

        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        (ReplicaA, ReplicaB) = (await ReadReplicaAsync(http, ServerA), await ReadReplicaAsync(http, ServerB));
        Assert.NotEqual(ReplicaA, ReplicaB);
        _redis = await ConnectionMultiplexer.ConnectAsync($"127.0.0.1:{Port("LOBBY_REDIS_PORT", 16379)}");
        _postgres = NpgsqlDataSource.Create(
            $"Host=127.0.0.1;Port={Port("LOBBY_PG_PORT", 15432)};Database=lobby;Username=lobby;Password=lobby");
    }

    public async Task<long[]> ActiveLobbiesAsync(CancellationToken cancellationToken)
    {
        var ids = new List<long>();
        await using var command = _postgres.CreateCommand(
            "SELECT id FROM lobbies WHERE pool = $1 AND retired_at IS NULL ORDER BY id");
        command.Parameters.AddWithValue(Pool);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            ids.Add(reader.GetInt64(0));
        }
        return ids.ToArray();
    }

    public async Task DisposeAsync()
    {
        if (_redis is not null)
        {
            await _redis.DisposeAsync();
        }
        if (_postgres is not null)
        {
            await _postgres.DisposeAsync();
        }
    }

    public static async Task EventuallyAsync(Func<Task<bool>> condition, CancellationToken token)
    {
        while (!await condition())
        {
            await Task.Delay(150, token);
        }
    }

    private static async Task<string> ReadReplicaAsync(HttpClient client, Uri address)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var uri = new Uri(address, "/health/ready");
        try
        {
            while (true)
            {
                try
                {
                    var health = await client.GetFromJsonAsync<Health>(uri, timeout.Token);
                    return health?.ReplicaId ?? throw new InvalidOperationException($"Missing replica ID at {uri}.");
                }
                catch (HttpRequestException) when (!timeout.IsCancellationRequested)
                {
                    await Task.Delay(250, timeout.Token);
                }
                catch (OperationCanceledException) when (!timeout.IsCancellationRequested)
                {
                    await Task.Delay(250, timeout.Token);
                }
            }
        }
        catch (OperationCanceledException)
        {
            throw new TimeoutException($"Lobby server at {uri} did not become ready.");
        }
    }

    private static string Port(string name, int fallback) =>
        Environment.GetEnvironmentVariable(name) ?? fallback.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private sealed record Health(string ReplicaId);
}
