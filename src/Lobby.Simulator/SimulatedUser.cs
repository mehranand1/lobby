namespace Lobby.Simulator;

public sealed class SimulatedUser(
    string userId,
    Func<Uri> selectServer,
    SemaphoreSlim joinSlots,
    Action<string> log)
{
    /// <summary>
    /// Runs one simulated user and reconnects with the same user ID after a failed join or lost lease.
    /// Shares the admission concurrency limit with other users and stops on session replacement or cancellation.
    /// </summary>
    /// <param name="cancellationToken">Stops admission attempts, heartbeats, and retry delays.</param>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await using (var client = new LobbyClient(selectServer(), userId))
            {
                try
                {
                    await joinSlots.WaitAsync(cancellationToken);
                    JoinedLobby joined;
                    try
                    {
                        joined = await client.ConnectAsync(cancellationToken);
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
