using System.Diagnostics;

namespace Lobby.Simulator;

public sealed class SimulatedUser(
    string userId,
    Func<Uri> selectServer,
    SemaphoreSlim joinSlots,
    Action<string> log,
    SimulatorRunMetrics? metrics)
{
    /// <summary>Creates a worker for callers that only need per-user logs.</summary>
    public SimulatedUser(string userId, Func<Uri> selectServer, SemaphoreSlim joinSlots, Action<string> log)
        : this(userId, selectServer, joinSlots, log, null)
    {
    }

    /// <summary>
    /// Runs one simulated user and reconnects with the same user ID after a failed join or lost lease.
    /// Shares the admission concurrency limit with other users and stops on session replacement or cancellation.
    /// </summary>
    /// <param name="cancellationToken">Stops admission attempts, heartbeats, and retry delays.</param>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await using (var client = new LobbyClient(selectServer(), userId, metrics))
            {
                try
                {
                    await joinSlots.WaitAsync(cancellationToken);
                    JoinedLobby joined;
                    try
                    {
                        var started = Stopwatch.GetTimestamp();
                        joined = await client.ConnectAsync(cancellationToken);
                        metrics?.RecordJoin(Stopwatch.GetElapsedTime(started), joined.Occupancy);
                    }
                    catch (Exception) when (!cancellationToken.IsCancellationRequested)
                    {
                        metrics?.RecordFailedJoin();
                        throw;
                    }
                    finally
                    {
                        joinSlots.Release();
                    }

                    log($"{userId}: {joined.Message}");
                    await client.KeepAliveAsync(cancellationToken);
                }
                catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
                {
                    log($"{userId}: {exception.Message}");
                }

                if (client.WasReplaced)
                {
                    log($"{userId}: Session replaced. Stopping this worker.");
                    return;
                }
            }
            await Task.Delay(Random.Shared.Next(250, 751), cancellationToken);
        }
    }
}
