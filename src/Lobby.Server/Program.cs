using Hangfire;
using Hangfire.PostgreSql;
using Lobby.Server;
using Npgsql;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);
var options = builder.Configuration.GetSection("Lobby").Get<LobbyOptions>() ?? new LobbyOptions();
options.Validate();
var queue = $"lobby-{options.Pool}";

builder.Services.AddSingleton(options);
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var config = ConfigurationOptions.Parse(options.Redis);
    config.BacklogPolicy = BacklogPolicy.FailFast;
    return ConnectionMultiplexer.Connect(config);
});
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(options.PostgreSql));
builder.Services.AddSingleton<RedisRedlock>();
builder.Services.AddSingleton<RedisMembership>();
builder.Services.AddSingleton<LocalConnections>();
builder.Services.AddSingleton<LobbyCatalog>();
builder.Services.AddTransient<LobbyMaintenance>();
builder.Services.AddHostedService<ConnectionMonitor>();
builder.Services.AddSignalR();
builder.Services.AddHangfire(configuration => configuration.UseSimpleAssemblyNameTypeSerializer()
    .UseRecommendedSerializerSettings()
    .UsePostgreSqlStorage(postgres => postgres.UseNpgsqlConnection(options.PostgreSql)));
builder.Services.AddHangfireServer(settings =>
{
    settings.ServerName = $"lobby-{options.ReplicaId}";
    settings.Queues = [queue];
    settings.WorkerCount = 2;
});

await using var app = builder.Build();
await app.Services.GetRequiredService<LobbyCatalog>().InitializeAsync(app.Lifetime.ApplicationStopping);

var jobs = app.Services.GetRequiredService<IRecurringJobManager>();
jobs.AddOrUpdate<LobbyMaintenance>($"{queue}-clean-empty", queue,
    maintenance => maintenance.CleanEmptyAsync(CancellationToken.None), Cron.Minutely());
jobs.AddOrUpdate<LobbyMaintenance>($"{queue}-reconcile", queue,
    maintenance => maintenance.ReconcileAsync(CancellationToken.None), Cron.Minutely());

app.MapGet("/health/ready", async (IConnectionMultiplexer redis, NpgsqlDataSource postgres, CancellationToken token) =>
{
    await redis.GetDatabase().PingAsync();
    await using var command = postgres.CreateCommand("SELECT 1");
    await command.ExecuteScalarAsync(token);
    return Results.Ok(new { options.ReplicaId });
});
app.MapHub<LobbyHub>("/lobby", settings =>
{
    settings.Transports = Microsoft.AspNetCore.Http.Connections.HttpTransportType.WebSockets;
});

await app.RunAsync();
