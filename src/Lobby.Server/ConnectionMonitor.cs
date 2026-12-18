using System.Globalization;
using Microsoft.AspNetCore.SignalR;
using StackExchange.Redis;

namespace Lobby.Server;

public sealed class ConnectionMonitor(
    IConnectionMultiplexer redis,
    LobbyOptions options,
    RedisMembership membership,
    LocalConnections local,
    IHubContext<LobbyHub, ILobbyClient> hub,
    ILogger<ConnectionMonitor> logger) : BackgroundService
{
    /// <summary>Processes Redis expiration and eviction messages and periodically checks local lease ownership.</summary>
    /// <param name="stoppingToken">Stops polling and releases the subscriptions when the replica shuts down.</param>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var subscriber = redis.GetSubscriber();
        ChannelMessageQueue? expiry = null;
        ChannelMessageQueue? kicks = null;
        try
        {
            expiry = await subscriber.SubscribeAsync(membership.ExpirationChannel);
            kicks = await subscriber.SubscribeAsync(membership.KickChannel);
            expiry.OnMessage(HandleExpirationAsync);
            kicks.OnMessage(HandleKickAsync);

            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try
                {
                    foreach (var connections in local.Snapshot().Chunk(128))
                    {
                        var status = await membership.ValidateAsync(connections);
                        var closes = connections.Select((connection, index) =>
                            status[index] == "live" ? Task.CompletedTask : CloseAsync(connection, status[index]));
                        await Task.WhenAll(closes);
                    }
                }
                catch (RedisException exception)
                {
                    logger.LogWarning(exception, "Could not verify local sessions against Redis");
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            if (expiry is not null)
            {
                await expiry.UnsubscribeAsync();
            }
            if (kicks is not null)
            {
                await kicks.UnsubscribeAsync();
            }
        }
    }

    // Redis reports field expirations for the entire database. Handle only membership hashes for this pool.
    private async Task HandleExpirationAsync(ChannelMessage message)
    {
        try
        {
            if (!SubkeyExpiration.TryParse((byte[]?)message.Message, out var expiry) ||
                !expiry!.Key.StartsWith(membership.MembersPrefix, StringComparison.Ordinal) ||
                !long.TryParse(expiry.Key.AsSpan(membership.MembersPrefix.Length), NumberStyles.None,
                    CultureInfo.InvariantCulture, out var lobby))
            {
                return;
            }
            await membership.ExpireAsync(lobby, expiry.Fields);
        }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Could not apply a Redis subkey expiration; reconciliation will retry cleanup");
        }
    }

    // Match the replica, connection ID, and exact lease before aborting a socket.
    private Task HandleKickAsync(ChannelMessage message)
    {
        var value = message.Message.ToString();
        var parts = value.Split('|', 4);
        return parts.Length == 4 && parts[3] == options.ReplicaId &&
            local.TryGet(parts[2], out var connection) &&
            connection.Session.Value.AsSpan().SequenceEqual(value.AsSpan(parts[0].Length + 1))
            ? CloseAsync(connection, parts[0])
            : Task.CompletedTask;
    }

    // A replacement notification gives the simulator a chance to stop retrying with the same user ID.
    private async Task CloseAsync(LocalConnection connection, string reason)
    {
        if (!connection.TryBeginClose())
        {
            return;
        }
        try
        {
            if (reason == "replaced")
            {
                await hub.Clients.Client(connection.Context.ConnectionId).SessionReplaced()
                    .WaitAsync(TimeSpan.FromSeconds(1));
            }
        }
        catch (Exception exception)
        {
            logger.LogDebug(exception, "Could not notify connection {Connection} before closing", connection.Context.ConnectionId);
        }
        finally
        {
            connection.Context.Abort();
        }
    }
}
