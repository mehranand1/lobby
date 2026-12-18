using System.Globalization;
using StackExchange.Redis;

namespace Lobby.Server;

/// <summary>Identifies the exact Redis lease owned by a connection.</summary>
/// <param name="LobbyId">The assigned lobby ID.</param>
/// <param name="Value">The stored lease value containing the lobby, connection, and replica IDs.</param>
public sealed record LobbySession(long LobbyId, string Value);

/// <summary>Describes the outcome of a successful lobby admission.</summary>
/// <param name="Session">The admitted connection's lease.</param>
/// <param name="NeedsStandby">Whether the assigned lobby is the newest lobby and has reached the standby threshold.</param>
public sealed record Admission(LobbySession Session, bool NeedsStandby)
{
    /// <summary>The live member count immediately after the atomic admission.</summary>
    public int Occupancy { get; init; }
}

public sealed class RedisMembership(IConnectionMultiplexer redis, LobbyOptions options)
{
    private static readonly string Script = LoadScript();
    private readonly IDatabase _database = redis.GetDatabase();

    public RedisChannel KickChannel => RedisChannel.Literal($"{options.KeyPrefix}:kick");
    public RedisChannel ExpirationChannel => RedisChannel.Literal($"__subkeyevent@{_database.Database}__:hexpired");
    public string MembersPrefix => $"{options.KeyPrefix}:members:";

    /// <summary>Atomically claims a seat in the oldest available lobby or replaces the user's live lease in place.</summary>
    /// <param name="userId">The stable user ID shared across reconnects.</param>
    /// <param name="connectionId">The SignalR ID of the new connection.</param>
    /// <returns>The assigned lease, standby hint, and committed occupancy, or <see langword="null"/> when no seat is available.</returns>
    public async Task<Admission?> JoinAsync(string userId, string connectionId)
    {
        var result = await ExecuteAsync("join", userId, connectionId, options.ReplicaId,
            LobbyOptions.SessionTtlSeconds, LobbyOptions.Capacity, LobbyOptions.StandbyThreshold);
        if (result.IsNull)
        {
            return null;
        }

        var fields = (RedisResult[])result!;
        return new Admission(new LobbySession((long)fields[0], (string)fields[1]!), (int)fields[2] == 1)
        {
            Occupancy = (int)fields[3]
        };
    }

    /// <summary>Renews the lease if the user still owns the exact session and its membership has not expired.</summary>
    /// <param name="userId">The user whose lease is being renewed.</param>
    /// <param name="session">The lease held by the connection sending the heartbeat.</param>
    /// <returns><see langword="true"/> if the heartbeat was accepted.</returns>
    public async Task<bool> RenewAsync(string userId, LobbySession session) =>
        (int)await ExecuteAsync("heartbeat", userId, session.Value, LobbyOptions.SessionTtlSeconds) == 1;

    /// <summary>Releases the seat for the supplied lease. Repeated calls and stale disconnects are safe.</summary>
    /// <param name="userId">The user whose connection is leaving.</param>
    /// <param name="session">The lease held by the disconnecting connection.</param>
    public Task LeaveAsync(string userId, LobbySession session) => ExecuteAsync("leave", userId, session.Value);

    /// <summary>Registers a committed lobby ID in the Redis admission order and occupancy index.</summary>
    /// <param name="lobby">The PostgreSQL lobby ID to register.</param>
    public Task RegisterAsync(long lobby) => ExecuteAsync("register", FormatId(lobby));

    /// <summary>Checks whether the pool is empty or its newest lobby has reached the standby threshold.</summary>
    public async Task<bool> NeedsStandbyAsync() =>
        (int)await ExecuteAsync("needs-standby", LobbyOptions.StandbyThreshold) == 1;

    /// <summary>Clears expired session references and refreshes the lobby's recorded occupancy.</summary>
    /// <param name="lobby">The lobby to reconcile.</param>
    /// <returns>The number of live leases in the lobby.</returns>
    public async Task<int> ReconcileAsync(long lobby) => (int)await ExecuteAsync("reconcile", FormatId(lobby));

    /// <summary>Atomically removes an empty lobby from admission if an older lobby is also empty.</summary>
    /// <param name="lobby">The candidate lobby to retire.</param>
    /// <returns><see langword="true"/> if Redis removed the lobby.</returns>
    public async Task<bool> TryRetireAsync(long lobby) => (int)await ExecuteAsync("retire", FormatId(lobby)) == 1;

    /// <summary>Clears references for reported expirations after checking that the membership fields are still absent.</summary>
    /// <param name="lobby">The lobby whose membership hash emitted the notification.</param>
    /// <param name="users">The user IDs reported by Redis.</param>
    public Task ExpireAsync(long lobby, IReadOnlyList<string> users)
    {
        var args = new RedisValue[users.Count + 1];
        args[0] = FormatId(lobby);
        for (var index = 0; index < users.Count; index++)
        {
            args[index + 1] = users[index];
        }
        return ExecuteAsync("expire", args);
    }

    /// <summary>Checks whether a batch of local connections still owns its Redis leases.</summary>
    /// <param name="connections">The local connections to verify.</param>
    /// <returns>One status per input in the same order. Possible values are <c>live</c>, <c>replaced</c>, and <c>expired</c>.</returns>
    public async Task<string[]> ValidateAsync(IReadOnlyList<LocalConnection> connections)
    {
        var args = new RedisValue[connections.Count * 2];
        for (var index = 0; index < connections.Count; index++)
        {
            args[index * 2] = connections[index].UserId;
            args[index * 2 + 1] = connections[index].Session.Value;
        }
        return (string[])(await ExecuteAsync("validate", args))!;
    }

    /// <summary>Lists the lobby IDs currently registered for admission, from oldest to newest.</summary>
    public async Task<long[]> GetLobbyIdsAsync() =>
        Array.ConvertAll(await _database.SortedSetRangeByRankAsync($"{options.KeyPrefix}:order"), id => (long)id);

    private Task<RedisResult> ExecuteAsync(string operation, params RedisValue[] args) =>
        _database.ScriptEvaluateAsync(Script, values: [options.KeyPrefix, operation, ..args]);

    private static string FormatId(long id) => id.ToString(CultureInfo.InvariantCulture);

    private static string LoadScript()
    {
        using var stream = typeof(RedisMembership).Assembly.GetManifestResourceStream("Lobby.Server.Membership.lua")!;
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
