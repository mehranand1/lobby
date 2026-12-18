namespace Lobby.Server;

public sealed class LobbyMaintenance(LobbyCatalog catalog, RedisMembership membership)
{
    /// <summary>Runs the scheduled cleanup of excess empty lobbies.</summary>
    /// <param name="cancellationToken">Cancels the Hangfire job.</param>
    public Task CleanEmptyAsync(CancellationToken cancellationToken) =>
        catalog.CleanEmptyAsync(cancellationToken);

    /// <summary>Repairs Redis occupancy and session references, then checks catalog registration and standby capacity.</summary>
    /// <param name="cancellationToken">Cancels the Hangfire job.</param>
    public async Task ReconcileAsync(CancellationToken cancellationToken)
    {
        foreach (var lobby in await membership.GetLobbyIdsAsync())
        {
            cancellationToken.ThrowIfCancellationRequested();
            await membership.ReconcileAsync(lobby);
        }
        // Also repairs an interrupted PostgreSQL-to-Redis registration and retries standby provisioning.
        await catalog.EnsureCapacityAsync(cancellationToken);
    }
}
