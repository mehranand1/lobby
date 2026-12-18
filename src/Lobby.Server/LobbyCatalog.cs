using Npgsql;

namespace Lobby.Server;

public sealed class LobbyCatalog(
    NpgsqlDataSource dataSource,
    LobbyOptions options,
    RedisRedlock locks,
    RedisMembership membership,
    IHostApplicationLifetime lifetime,
    ILogger<LobbyCatalog> logger)
{
    private readonly object _standbyGate = new();
    private TaskCompletionSource<bool>? _standbyWork;
    private bool _standbyRequested;

    /// <summary>Requests a standby capacity check and shares in-progress work among callers on this replica.</summary>
    /// <returns>
    /// <see langword="true"/> if the capacity check completed successfully, including when a standby already exists.
    /// <see langword="false"/> if the check failed or was canceled during shutdown.
    /// </returns>
    public Task<bool> RequestStandbyAsync()
    {
        lock (_standbyGate)
        {
            if (_standbyWork is not null)
            {
                _standbyRequested = true;
                return _standbyWork.Task;
            }

            var work = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _standbyWork = work;
            _ = ProvisionStandbyAsync(work);
            return work.Task;
        }
    }

    // The worker follows the application lifetime so a disconnected caller cannot cancel shared provisioning.
    private async Task ProvisionStandbyAsync(TaskCompletionSource<bool> work)
    {
        var stoppingToken = lifetime.ApplicationStopping;
        while (true)
        {
            var succeeded = false;
            try
            {
                if (await membership.NeedsStandbyAsync())
                {
                    await EnsureCapacityAsync(stoppingToken, standbyOnly: true);
                }
                succeeded = true;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Standby provisioning failed; a later admission or job can retry");
            }

            lock (_standbyGate)
            {
                work.SetResult(succeeded);
                if (!_standbyRequested || stoppingToken.IsCancellationRequested)
                {
                    _standbyWork = null;
                    _standbyRequested = false;
                    return;
                }

                // Requests during provisioning may refer to the next lobby. Check again without delaying current waiters.
                _standbyRequested = false;
                work = _standbyWork = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
    }

    /// <summary>Creates the PostgreSQL catalog schema if needed and synchronizes the lobby pool with Redis.</summary>
    /// <param name="cancellationToken">Cancels the startup operation.</param>
    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await TakeDatabaseLockAsync(connection, transaction, "lobby-catalog-schema", cancellationToken);
        var sql = """
            CREATE TABLE IF NOT EXISTS lobbies (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                pool text NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now(),
                retired_at timestamptz
            );
            CREATE INDEX IF NOT EXISTS lobbies_active_pool_id ON lobbies (pool, id) WHERE retired_at IS NULL;
            """;
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        await EnsureCapacityAsync(cancellationToken);
    }

    /// <summary>
    /// Registers active catalog entries in Redis and creates a lobby when the pool is empty
    /// or the newest lobby has reached the standby threshold.
    /// </summary>
    /// <param name="cancellationToken">Cancels the catalog operation.</param>
    public Task EnsureCapacityAsync(CancellationToken cancellationToken) =>
        EnsureCapacityAsync(cancellationToken, standbyOnly: false);

    private async Task EnsureCapacityAsync(CancellationToken cancellationToken, bool standbyOnly)
    {
        await using var lease = await locks.AcquireAsync("catalog", cancellationToken);
        if (standbyOnly && !await membership.NeedsStandbyAsync())
        {
            return;
        }

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        long? created = null;
        await using (var transaction = await BeginCatalogTransactionAsync(connection, cancellationToken))
        {
            lease.ThrowIfExpired();
            var active = await GetActiveAndRegisterAsync(connection, transaction, cancellationToken);
            if (active.Count == 0 ||
                await membership.ReconcileAsync(active[^1]) >= LobbyOptions.StandbyThreshold)
            {
                lease.ThrowIfExpired();
                await using var insert = new NpgsqlCommand(
                    "INSERT INTO lobbies (pool) VALUES ($1) RETURNING id", connection, transaction);
                insert.Parameters.AddWithValue(options.Pool);
                created = (long)(await insert.ExecuteScalarAsync(cancellationToken))!;
            }
            await transaction.CommitAsync(cancellationToken);
        }

        if (created is not null)
        {
            // Only publish IDs that PostgreSQL has committed. A later catalog pass repairs an interrupted publish.
            await using var transaction = await BeginCatalogTransactionAsync(connection, cancellationToken);
            await GetActiveAndRegisterAsync(connection, transaction, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            logger.LogInformation("Created lobby {LobbyId} in pool {Pool}", created, options.Pool);
        }
    }

    /// <summary>Retires excess empty lobbies, checking live Redis membership before updating PostgreSQL.</summary>
    /// <param name="cancellationToken">Cancels catalog cleanup.</param>
    public async Task CleanEmptyAsync(CancellationToken cancellationToken)
    {
        await using var lease = await locks.AcquireAsync("catalog", cancellationToken);
        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await BeginCatalogTransactionAsync(connection, cancellationToken);
        var active = await GetActiveAndRegisterAsync(connection, transaction, cancellationToken);
        for (var index = active.Count - 1; index > 0; index--)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lease.ThrowIfExpired();
            var lobby = active[index];
            if (!await membership.TryRetireAsync(lobby))
            {
                continue;
            }

            await using var update = new NpgsqlCommand(
                "UPDATE lobbies SET retired_at = now() WHERE id = $1 AND retired_at IS NULL", connection, transaction);
            update.Parameters.AddWithValue(lobby);
            await update.ExecuteNonQueryAsync(cancellationToken);
            logger.LogInformation("Retired empty lobby {LobbyId}", lobby);
        }
        await transaction.CommitAsync(cancellationToken);
    }

    // PostgreSQL is authoritative for active lobby IDs. Re-register any IDs missing from Redis.
    private async Task<List<long>> GetActiveAndRegisterAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        var active = new List<long>();
        await using var select = new NpgsqlCommand(
            "SELECT id FROM lobbies WHERE pool = $1 AND retired_at IS NULL ORDER BY id", connection, transaction);
        select.Parameters.AddWithValue(options.Pool);
        await using (var reader = await select.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                active.Add(reader.GetInt64(0));
            }
        }
        var registered = (await membership.GetLobbyIdsAsync()).ToHashSet();
        foreach (var lobby in active)
        {
            if (!registered.Contains(lobby))
            {
                await membership.RegisterAsync(lobby);
            }
        }
        return active;
    }

    // The transaction-scoped advisory lock serializes PostgreSQL catalog work for this pool.
    private async Task<NpgsqlTransaction> BeginCatalogTransactionAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(cancellationToken);
        try
        {
            await TakeDatabaseLockAsync(connection, transaction, options.KeyPrefix, cancellationToken);
            return transaction;
        }
        catch
        {
            await transaction.DisposeAsync();
            throw;
        }
    }

    private static async Task TakeDatabaseLockAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string resource, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", connection, transaction);
        command.Parameters.AddWithValue(resource);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
