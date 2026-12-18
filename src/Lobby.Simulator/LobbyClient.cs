using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR.Client;

namespace Lobby.Simulator;

public sealed record JoinedLobby(long LobbyId, string Message)
{
    /// <summary>The server's live member count at admission, when supplied.</summary>
    public int? Occupancy { get; init; }
}
public sealed record HeartbeatReply(bool Accepted, string? Reason);

public sealed class LobbyClient : IAsyncDisposable
{
    public static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(10);
    public static readonly TimeSpan HeartbeatTimeout = TimeSpan.FromSeconds(5);

    private readonly HubConnection _connection;
    private readonly SimulatorRunMetrics? _metrics;
    private readonly TaskCompletionSource<JoinedLobby> _joined = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<Exception?> _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _replaced = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Prepares a WebSocket connection and subscribes to admission and replacement messages.</summary>
    /// <param name="server">The base HTTP or HTTPS address of a lobby server.</param>
    /// <param name="userId">The stable user ID to present when connecting.</param>
    public LobbyClient(Uri server, string userId) : this(server, userId, null)
    {
    }

    internal LobbyClient(Uri server, string userId, SimulatorRunMetrics? metrics)
    {
        _metrics = metrics;
        var uri = new UriBuilder(new Uri(server, "/lobby")) { Query = $"userId={Uri.EscapeDataString(userId)}" };
        _connection = new HubConnectionBuilder().WithUrl(uri.Uri, options =>
        {
            options.Transports = HttpTransportType.WebSockets;
            options.SkipNegotiation = true;
        }).Build();
        _connection.On<JoinedLobby>("Joined", joined => { _joined.TrySetResult(joined); });
        _connection.On("SessionReplaced", () => { _replaced.TrySetResult(); });
        _connection.Closed += error =>
        {
            _closed.TrySetResult(error);
            return Task.CompletedTask;
        };
    }

    /// <summary>Completes when SignalR closes the socket and returns the error, if any.</summary>
    public Task<Exception?> Closed => _closed.Task;

    /// <summary>Completes when the server reports that a newer connection has taken over the session.</summary>
    public Task Replaced => _replaced.Task;

    /// <summary>Indicates whether the server has reported a session replacement.</summary>
    public bool WasReplaced => Replaced.IsCompletedSuccessfully;

    /// <summary>Opens the SignalR socket and waits up to 30 seconds for the admission acknowledgment.</summary>
    /// <param name="cancellationToken">Cancels connection setup and the wait for admission.</param>
    /// <returns>The lobby assigned to the client.</returns>
    /// <exception cref="IOException">The socket closed before the server acknowledged admission.</exception>
    /// <exception cref="OperationCanceledException">The caller canceled the operation or the admission deadline elapsed.</exception>
    public async Task<JoinedLobby> ConnectAsync(CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(30));
        await _connection.StartAsync(deadline.Token);
        var completed = await Task.WhenAny(_joined.Task, Closed).WaitAsync(deadline.Token);
        return completed == _joined.Task
            ? await _joined.Task
            : throw new IOException("The socket closed before admission.", await Closed);
    }

    /// <summary>Sends one heartbeat and records a replacement if the server reports it.</summary>
    /// <param name="cancellationToken">Cancels the heartbeat invocation.</param>
    /// <returns>The server's acceptance or rejection of the heartbeat.</returns>
    /// <exception cref="TimeoutException">The server did not answer within <see cref="HeartbeatTimeout"/>.</exception>
    public async Task<HeartbeatReply> HeartbeatAsync(CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(HeartbeatTimeout);
        var accepted = false;
        try
        {
            var reply = await _connection.InvokeAsync<HeartbeatReply>("Heartbeat", deadline.Token);
            accepted = reply.Accepted;
            if (reply.Reason == "replaced")
            {
                _replaced.TrySetResult();
            }
            return reply;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("Heartbeat response timed out after 5 seconds.");
        }
        finally
        {
            if (!accepted && !WasReplaced && !cancellationToken.IsCancellationRequested)
            {
                _metrics?.RecordHeartbeatFailure();
            }
        }
    }

    /// <summary>Sends heartbeats at <see cref="HeartbeatInterval"/> until the connection closes, the lease is rejected, or the caller cancels.</summary>
    /// <param name="cancellationToken">Cancels the timer and any heartbeat in progress.</param>
    /// <exception cref="TimeoutException">A heartbeat did not receive a response within the deadline.</exception>
    public async Task KeepAliveAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(HeartbeatInterval);
        while (true)
        {
            var tick = timer.WaitForNextTickAsync(cancellationToken).AsTask();
            var completed = await Task.WhenAny(tick, Closed, Replaced);
            if (completed != tick || !await tick)
            {
                return;
            }
            if (!(await HeartbeatAsync(cancellationToken)).Accepted)
            {
                return;
            }
        }
    }

    /// <summary>Disposes the SignalR connection and its underlying transport.</summary>
    public ValueTask DisposeAsync() => _connection.DisposeAsync();
}
