using System.Diagnostics;
using StackExchange.Redis;

namespace Lobby.Server;

public sealed class RedisRedlock : IDisposable
{
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan WaitDuration = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan ClockDrift = TimeSpan.FromMilliseconds(152);
    private readonly LobbyOptions _options;
    private readonly ILogger<RedisRedlock> _logger;
    private readonly IConnectionMultiplexer[] _nodes;

    /// <summary>Creates one Redis client per configured Redlock voter.</summary>
    public RedisRedlock(LobbyOptions options, ILogger<RedisRedlock> logger)
    {
        _options = options;
        _logger = logger;
        _nodes = options.LockNodes.Select(endpoint =>
        {
            var config = ConfigurationOptions.Parse(endpoint);
            config.AbortOnConnectFail = false;
            config.ConnectRetry = 0;
            config.ConnectTimeout = 750;
            config.AsyncTimeout = 750;
            config.BacklogPolicy = BacklogPolicy.FailFast;
            return (IConnectionMultiplexer)ConnectionMultiplexer.Connect(config);
        }).ToArray();
    }

    /// <summary>Acquires a time-limited lease from a majority of Redis voters.</summary>
    /// <param name="resource">The pool-local lock name.</param>
    /// <param name="cancellationToken">Cancels acquisition and retries.</param>
    /// <returns>A lease that releases this acquisition's token when disposed.</returns>
    /// <exception cref="TimeoutException">A majority did not grant a usable lease within the acquisition window.</exception>
    public async Task<Lease> AcquireAsync(string resource, CancellationToken cancellationToken)
    {
        RedisKey key = $"{_options.KeyPrefix}:lock:{resource}";
        var wait = Stopwatch.StartNew();
        while (wait.Elapsed < WaitDuration)
        {
            cancellationToken.ThrowIfCancellationRequested();
            RedisValue token = Guid.NewGuid().ToString("N");
            var leaseClock = Stopwatch.StartNew();
            var votes = await Task.WhenAll(_nodes.Select(node => TryAcquireAsync(node, key, token)));
            if (votes.Count(acquired => acquired) > _nodes.Length / 2 &&
                leaseClock.Elapsed < LeaseDuration - ClockDrift &&
                !cancellationToken.IsCancellationRequested)
            {
                return new Lease(this, key, token, leaseClock);
            }

            await ReleaseAsync(key, token);
            await Task.Delay(Random.Shared.Next(8, 35), cancellationToken);
        }

        throw new TimeoutException($"Could not acquire the Redis lock for {resource}.");
    }

    private async Task<bool> TryAcquireAsync(IConnectionMultiplexer node, RedisKey key, RedisValue token)
    {
        try
        {
            return await node.GetDatabase().LockTakeAsync(key, token, LeaseDuration);
        }
        catch (RedisException exception)
        {
            _logger.LogDebug(exception, "A Redlock node did not grant the lease for {Resource}", key);
            return false;
        }
    }

    private Task ReleaseAsync(RedisKey key, RedisValue token) =>
        Task.WhenAll(_nodes.Select(async node =>
        {
            try
            {
                await node.GetDatabase().LockReleaseAsync(key, token);
            }
            catch (RedisException exception)
            {
                _logger.LogDebug(exception, "A Redlock release failed for {Resource}; the lease can expire", key);
            }
        }));

    /// <summary>Disposes the Redis clients for all configured lock voters.</summary>
    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }
    }

    public sealed class Lease(RedisRedlock owner, RedisKey key, RedisValue token, Stopwatch clock) : IAsyncDisposable
    {
        /// <summary>Checks that the lease still has time remaining after the clock-drift margin.</summary>
        /// <exception cref="TimeoutException">The usable lease window has elapsed.</exception>
        public void ThrowIfExpired()
        {
            if (clock.Elapsed >= LeaseDuration - ClockDrift)
            {
                throw new TimeoutException($"The Redis lease for {key} expired.");
            }
        }

        /// <summary>Attempts to release this lease's token on all voters.</summary>
        public ValueTask DisposeAsync() => new(owner.ReleaseAsync(key, token));
    }
}
