using System.Collections.Concurrent;
using Microsoft.AspNetCore.SignalR;

namespace Lobby.Server;

public sealed class LocalConnection(string userId, LobbySession session, HubCallerContext context)
{
    private int _closing;

    public string UserId { get; } = userId;
    public LobbySession Session { get; } = session;
    public HubCallerContext Context { get; } = context;

    /// <summary>Claims responsibility for closing this socket exactly once per local registration.</summary>
    /// <returns><see langword="true"/> for the caller that claimed the close.</returns>
    public bool TryBeginClose() => Interlocked.Exchange(ref _closing, 1) == 0;
}

public sealed class LocalConnections
{
    private readonly ConcurrentDictionary<string, LocalConnection> _connections = new();

    /// <summary>Registers an admitted socket under its SignalR connection ID on this replica.</summary>
    public void Add(LocalConnection connection) => _connections[connection.Context.ConnectionId] = connection;

    /// <summary>Removes a socket from this replica and returns its registration when found.</summary>
    public bool TryRemove(string connectionId, out LocalConnection connection) =>
        _connections.TryRemove(connectionId, out connection!);

    /// <summary>Looks up a locally admitted socket by SignalR connection ID.</summary>
    public bool TryGet(string connectionId, out LocalConnection connection) =>
        _connections.TryGetValue(connectionId, out connection!);

    /// <summary>Copies the current local connections for a lease validation pass.</summary>
    public LocalConnection[] Snapshot() => _connections.Values.ToArray();
}
