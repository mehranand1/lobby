using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text.Json;
using Lobby.Simulator;

var settingsPath = args.Length == 0 ? Path.Combine(AppContext.BaseDirectory, "appsettings.json") : args[0];
SimulatorOptions options;
await using (var settings = File.OpenRead(settingsPath))
{
    options = await JsonSerializer.DeserializeAsync<SimulatorOptions>(settings) ??
        throw new InvalidOperationException($"Could not load {settingsPath}.");
}
options.ServerUrl = Environment.GetEnvironmentVariable("LOBBY_SIMULATOR_SERVER_URL") ?? options.ServerUrl;
var server = options.Validate();

using var stop = new CancellationTokenSource();
var elapsed = Stopwatch.StartNew();
if (options.RunDurationSeconds is int seconds)
{
    stop.CancelAfter(TimeSpan.FromSeconds(seconds));
}
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    stop.Cancel();
};

using var terminate = OperatingSystem.IsWindows() ? null : PosixSignalRegistration.Create(PosixSignal.SIGTERM, context =>
{
    context.Cancel = true;
    stop.Cancel();
});
using var joinSlots = new SemaphoreSlim(options.ConcurrentJoinRequests);
var metrics = new SimulatorRunMetrics();
var run = Guid.NewGuid().ToString("N");
var users = Enumerable.Range(1, options.TotalUsers).Select(index =>
    new SimulatedUser($"sim-{run}-{index}", () => server, joinSlots, Console.WriteLine, metrics).RunAsync(stop.Token));
try
{
    await Task.WhenAll(users);
}
catch (OperationCanceledException) when (stop.IsCancellationRequested)
{
}
finally
{
    metrics.WriteSummary(Console.Out, options.TotalUsers, elapsed.Elapsed);
}
