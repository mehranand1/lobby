using Microsoft.AspNetCore.SignalR;

namespace Lobby.Server;

public sealed record JoinedLobby(long LobbyId, string Message)
{
    /// <summary>The lobby's live member count at admission.</summary>
    public int Occupancy { get; init; }
}
public sealed record HeartbeatReply(bool Accepted, string? Reason = null);

public interface ILobbyClient
{
    /// <summary>Confirms admission to a lobby after the membership lease has been recorded.</summary>
    /// <param name="joined">The assigned lobby, its confirmation message, and its occupancy at admission.</param>
    Task Joined(JoinedLobby joined);

    /// <summary>Notifies the client that another connection has taken over its session.</summary>
    Task SessionReplaced();
}

public sealed class LobbyHub(
    RedisMembership membership,
    LobbyCatalog catalog,
    LocalConnections local,
    ILogger<LobbyHub> logger) : Hub<ILobbyClient>
{
    /// <summary>
    /// Validates the user ID, claims a lobby seat, and sends the admission acknowledgment.
    /// Waits for capacity if every lobby is full and requests a standby in the background at the occupancy threshold.
    /// </summary>
    /// <exception cref="HubException">The user ID is invalid or standby provisioning failed while waiting for a seat.</exception>
    public override async Task OnConnectedAsync()
    {
        var userIds = Context.GetHttpContext()!.Request.Query["userId"];
        var userId = userIds.ToString();
        if (userIds.Count != 1 || userId.Length is < 1 or > 100 ||
            userId.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not '-' and not '_' and not '.'))
        {
            throw new HubException("Supply one valid simulator userId.");
        }

        Admission? admission = null;
        try
        {
            var cancellationToken = Context.ConnectionAborted;
            while (admission is null)
            {
                cancellationToken.ThrowIfCancellationRequested();
                admission = await membership.JoinAsync(userId, Context.ConnectionId);
                if (admission is null && !await catalog.RequestStandbyAsync().WaitAsync(cancellationToken))
                {
                    throw new HubException("No lobby seat is available. Retry the connection.");
                }
            }

            local.Add(new LocalConnection(userId, admission.Session, Context));
            if (admission.NeedsStandby)
            {
                _ = catalog.RequestStandbyAsync();
            }
            cancellationToken.ThrowIfCancellationRequested();
            var lobby = admission.Session.LobbyId;
            await Clients.Caller.Joined(new JoinedLobby(lobby, $"You have joined the lobby with ID {lobby}")
            {
                Occupancy = admission.Occupancy
            });
        }
        catch
        {
            if (admission is not null)
            {
                local.TryRemove(Context.ConnectionId, out _);
                await LeaveSafelyAsync(userId, admission.Session);
            }
            throw;
        }
    }

    /// <summary>Renews the membership lease for the calling connection.</summary>
    /// <returns>An acceptance or a rejection with the current lease status.</returns>
    public async Task<HeartbeatReply> Heartbeat()
    {
        if (!local.TryGet(Context.ConnectionId, out var connection))
        {
            return new HeartbeatReply(false, "expired");
        }
        if (await membership.RenewAsync(connection.UserId, connection.Session))
        {
            return new HeartbeatReply(true);
        }

        var status = (await membership.ValidateAsync([connection]))[0];
        return new HeartbeatReply(false, status);
    }

    /// <summary>Removes the local connection and releases its seat if it still owns the lease.</summary>
    /// <param name="exception">The transport error, if the connection ended with an error.</param>
    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        if (local.TryRemove(Context.ConnectionId, out var connection))
        {
            await LeaveSafelyAsync(connection.UserId, connection.Session);
        }
        await base.OnDisconnectedAsync(exception);
    }

    // The Redis lease can expire naturally if disconnect cleanup cannot reach Redis.
    private async Task LeaveSafelyAsync(string userId, LobbySession session)
    {
        try
        {
            await membership.LeaveAsync(userId, session);
        }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Could not release connection {Connection}; its lease will expire", Context.ConnectionId);
        }
    }
}
