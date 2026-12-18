using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using Lobby.Simulator;
using Npgsql;
using StackExchange.Redis;

namespace Lobby.IntegrationTests;

public sealed class TwoReplicaTests(IntegrationStack stack) : IClassFixture<IntegrationStack>
{
    [DockerFact]
    public async Task OneThousandConcurrentUsersFillTheOldestLobbiesAcrossBothReplicas()
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(110));
        var token = stop.Token;
        var clients = new ConcurrentBag<LobbyClient>();
        var heartbeats = new ConcurrentBag<Task>();
        long oldest;

        async Task<(LobbyClient Client, JoinedLobby Joined)> Join(int index)
        {
            var client = new LobbyClient(index % 2 == 0 ? stack.ServerA : stack.ServerB, User($"allocation-{index}"));
            clients.Add(client);
            var joined = await client.ConnectAsync(token);
            heartbeats.Add(client.KeepAliveAsync(token));
            return (client, joined);
        }

        try
        {
            var active = await stack.ActiveLobbiesAsync(token);
            oldest = Assert.Single(active);
            var first = await Task.WhenAll(Enumerable.Range(1, 32).Select(Join));
            Assert.All(first, result => Assert.Equal(oldest, result.Joined.LobbyId));
            Assert.Equal([oldest], await stack.ActiveLobbiesAsync(token));
            Assert.Equal($"You have joined the lobby with ID {oldest}", first[0].Joined.Message);

            await using (var db = await stack.OpenDatabaseAsync(token))
            await using (var catalog = await db.BeginTransactionAsync(token))
            {
                await using var hold = new NpgsqlCommand(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", db, catalog);
                hold.Parameters.AddWithValue(stack.Prefix);
                await hold.ExecuteNonQueryAsync(token);

                var threshold = await Join(33).WaitAsync(TimeSpan.FromSeconds(5), token);
                Assert.Equal(oldest, threshold.Joined.LobbyId);
                Assert.Equal(33, threshold.Joined.Occupancy);
                Assert.True((await threshold.Client.HeartbeatAsync(token)).Accepted);
            }
            await IntegrationStack.EventuallyAsync(async () => (await stack.ActiveLobbiesAsync(token)).Length > 1, token);
            var standby = Assert.Single(await stack.ActiveLobbiesAsync(token), id => id != oldest);
            await IntegrationStack.EventuallyAsync(async () => await ScoreAsync(standby) == 0, token);

            var remaining = await Task.WhenAll(Enumerable.Range(34, 31).Select(Join));
            Assert.All(remaining, result => Assert.Equal(oldest, result.Joined.LobbyId));
            var overflow = await Join(65);
            Assert.Equal(standby, overflow.Joined.LobbyId);
            Assert.Equal(1, overflow.Joined.Occupancy);
            Assert.Equal(64d, await ScoreAsync(oldest));
            Assert.Equal(1d, await ScoreAsync(standby));
            Assert.NotNull(await stack.Redis.SortedSetScoreAsync($"{stack.Prefix}:full-until", oldest));

            await first[0].Client.DisposeAsync();
            await IntegrationStack.EventuallyAsync(async () => await ScoreAsync(oldest) == 63, token);
            Assert.Null(await stack.Redis.SortedSetScoreAsync($"{stack.Prefix}:full-until", oldest));
            await stack.Redis.SortedSetAddAsync($"{stack.Prefix}:counts", oldest, 64);
            Assert.Equal(oldest, (await Join(66)).Joined.LobbyId);
            Assert.Equal(64d, await ScoreAsync(oldest));

            // One of the first 66 users disconnected. Keep the remaining 65 online during the burst.
            await Parallel.ForEachAsync(Enumerable.Range(67, 935),
                new ParallelOptions { MaxDegreeOfParallelism = 128, CancellationToken = token },
                async (index, _) => { await Join(index); });

            await IntegrationStack.EventuallyAsync(async () =>
                await stack.Redis.SortedSetLengthAsync($"{stack.Prefix}:counts") == 17, token);
            var occupancy = await stack.Redis.SortedSetRangeByRankWithScoresAsync($"{stack.Prefix}:counts");
            Assert.Equal(17, occupancy.Length);
            Assert.Equal(0d, occupancy[0].Score);
            Assert.Equal(40d, occupancy[1].Score);
            Assert.All(occupancy.Skip(2), lobby => Assert.Equal(64d, lobby.Score));
            foreach (var lobby in occupancy)
            {
                Assert.Equal((long)lobby.Score, await stack.Redis.HashLengthAsync(MemberKey((long)lobby.Element)));
            }

            var sessions = await stack.Redis.HashValuesAsync($"{stack.Prefix}:sessions");
            Assert.Equal(1000, sessions.Length);
            Assert.Equal(500, sessions.Count(session => session.ToString().EndsWith($"|{stack.ReplicaA}", StringComparison.Ordinal)));
            Assert.Equal(500, sessions.Count(session => session.ToString().EndsWith($"|{stack.ReplicaB}", StringComparison.Ordinal)));
        }
        finally
        {
            await stop.CancelAsync();
            await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
            try
            {
                await Task.WhenAll(heartbeats);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
            }
        }

        using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(100));
        await IntegrationStack.EventuallyAsync(async () =>
            (await stack.ActiveLobbiesAsync(cleanup.Token)).SequenceEqual([oldest]) && await ScoreAsync(oldest) == 0,
            cleanup.Token);
    }

    [DockerFact]
    public async Task AFullLobbyIsReconsideredWhenItsEarliestLeaseExpiresWithoutANotification()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var options = new Lobby.Server.LobbyOptions { Pool = $"full-{Guid.NewGuid():N}" };
        var membership = new Lobby.Server.RedisMembership(stack.Redis.Multiplexer, options);
        var prefix = options.KeyPrefix;
        RedisKey oldestMembers = $"{prefix}:members:1";
        try
        {
            await membership.RegisterAsync(1);
            await membership.RegisterAsync(2);
            await stack.Redis.HashSetAsync(oldestMembers, Enumerable.Range(1, 63)
                .Select(index => new HashEntry($"user-{index}", $"1|connection-{index}|seed")).ToArray());
            await stack.Redis.ExecuteAsync("HSETEX", oldestMembers, "EX", 2, "FIELDS", 1, "expiring", "1|expiring|seed");

            var overflow = await membership.JoinAsync("overflow", "overflow");
            Assert.Equal(2L, overflow?.Session.LobbyId);
            Assert.NotNull(await stack.Redis.SortedSetScoreAsync($"{prefix}:full-until", 1));

            // The running replicas subscribe for their own pool. This pool receives no expiration cleanup.
            await IntegrationStack.EventuallyAsync(async () =>
                (await stack.Redis.HashGetAsync(oldestMembers, "expiring")).IsNull, timeout.Token);

            var next = await membership.JoinAsync("next", "next");
            Assert.Equal(1L, next?.Session.LobbyId);
            Assert.Equal(64d, await stack.Redis.SortedSetScoreAsync($"{prefix}:counts", 1));
        }
        finally
        {
            await stack.Redis.KeyDeleteAsync([
                oldestMembers, $"{prefix}:members:2", $"{prefix}:references:1", $"{prefix}:references:2",
                $"{prefix}:sessions", $"{prefix}:order", $"{prefix}:counts", $"{prefix}:full-until"
            ]);
        }
    }

    [DockerFact]
    public async Task DuplicateAcrossReplicasClosesThePreviousSocketAndPreservesTheSeat()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var user = User("duplicate");
        await using var old = new LobbyClient(stack.ServerA, user);
        await using var current = new LobbyClient(stack.ServerB, user);
        var joined = await old.ConnectAsync(timeout.Token);
        var originalSession = await SessionAsync(user);
        Assert.EndsWith($"|{stack.ReplicaA}", originalSession, StringComparison.Ordinal);

        var replacement = await current.ConnectAsync(timeout.Token);
        await old.Replaced.WaitAsync(timeout.Token);
        await old.Closed.WaitAsync(timeout.Token);
        Assert.Equal(joined.LobbyId, replacement.LobbyId);
        var currentSession = await SessionAsync(user);
        Assert.EndsWith($"|{stack.ReplicaB}", currentSession, StringComparison.Ordinal);
        Assert.NotEqual(originalSession, currentSession);

        await old.DisposeAsync();
        Assert.True((await current.HeartbeatAsync(timeout.Token)).Accepted);
        Assert.Equal(currentSession, await SessionAsync(user));
        Assert.Equal(1d, await ScoreAsync(joined.LobbyId));
        await current.DisposeAsync();
        await IntegrationStack.EventuallyAsync(async () => await ScoreAsync(joined.LobbyId) == 0, timeout.Token);
    }

    [DockerFact]
    public async Task SimulatorReconnectsToTheOtherReplicaWhenHeartbeatRepliesAreLost()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        using var workerStop = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
        await using var relay = await WebSocketRelay.StartAsync(stack.ServerA, timeout.Token);
        using var gate = new SemaphoreSlim(1);
        var firstJoin = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondJoin = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heartbeatTimeout = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempts = 0;
        var joins = 0;
        var clock = new Stopwatch();
        var user = User("heartbeat");
        var metrics = new SimulatorRunMetrics();
        var worker = new SimulatedUser(user, () => Interlocked.Increment(ref attempts) == 1 ? relay.Address : stack.ServerB,
            gate, message =>
            {
                if (message.Contains("You have joined", StringComparison.Ordinal))
                {
                    if (Interlocked.Increment(ref joins) == 1)
                    {
                        clock.Start();
                        relay.DropReplies();
                        firstJoin.TrySetResult();
                    }
                    else
                    {
                        secondJoin.TrySetResult();
                    }
                }
                if (message.Contains("Heartbeat response timed out after 5 seconds.", StringComparison.Ordinal))
                {
                    heartbeatTimeout.TrySetResult(clock.Elapsed);
                }
            }, metrics);

        var running = worker.RunAsync(workerStop.Token);
        try
        {
            await firstJoin.Task.WaitAsync(timeout.Token);
            var firstSession = await SessionAsync(user);
            Assert.EndsWith($"|{stack.ReplicaA}", firstSession, StringComparison.Ordinal);
            Assert.True(await heartbeatTimeout.Task.WaitAsync(timeout.Token) >= TimeSpan.FromSeconds(14));
            await secondJoin.Task.WaitAsync(timeout.Token);
            var secondSession = await SessionAsync(user);
            Assert.EndsWith($"|{stack.ReplicaB}", secondSession, StringComparison.Ordinal);
            Assert.NotEqual(firstSession, secondSession);

            var lobby = long.Parse(secondSession.Split('|')[0], CultureInfo.InvariantCulture);
            await Task.Delay(TimeSpan.FromSeconds(11), timeout.Token);
            var ttl = (RedisResult[])(await stack.Redis.ExecuteAsync("HTTL", MemberKey(lobby), "FIELDS", 1, user))!;
            Assert.InRange((long)ttl[0], 24, 30);
            Assert.Equal(2, joins);
        }
        finally
        {
            await workerStop.CancelAsync();
            try
            {
                await running;
            }
            catch (OperationCanceledException) when (workerStop.IsCancellationRequested)
            {
            }
        }
        await IntegrationStack.EventuallyAsync(async () => (await SessionAsync(user)).Length == 0, timeout.Token);
        using var summary = new StringWriter();
        metrics.WriteSummary(summary, totalUsers: 1, clock.Elapsed);
        Assert.Contains("Successful joins: 2", summary.ToString());
        Assert.Contains("Failed joins: 0", summary.ToString());
        Assert.Contains("Heartbeat failures: 1", summary.ToString());
    }

    [DockerFact]
    public async Task RedisSubkeyNotificationReleasesALeaseAfterItsOwnerDisappears()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var lobby = (await stack.ActiveLobbiesAsync(timeout.Token))[0];
        var user = User("expire");
        var queue = await stack.Subscriber.SubscribeAsync(RedisChannel.Literal("__subkeyevent@0__:hexpired"));
        try
        {
            await SeedMissingOwnerAsync(lobby, user, expireNaturally: true);
            ChannelMessage notification;
            do
            {
                notification = await queue.ReadAsync(timeout.Token);
            }
            while (!notification.Message.ToString().Contains(user, StringComparison.Ordinal));
            await IntegrationStack.EventuallyAsync(async () =>
                (await SessionAsync(user)).Length == 0 && await ScoreAsync(lobby) == 0, timeout.Token);
        }
        finally
        {
            await queue.UnsubscribeAsync();
        }
    }

    [DockerFact]
    public async Task HangfireRepairsCountAndSessionWhenAnExpirationNotificationWasMissed()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(100));
        var lobby = (await stack.ActiveLobbiesAsync(timeout.Token))[0];
        var user = User("missed");
        await SeedMissingOwnerAsync(lobby, user, expireNaturally: false);
        await IntegrationStack.EventuallyAsync(async () =>
            (await SessionAsync(user)).Length == 0 && await ScoreAsync(lobby) == 0, timeout.Token);
    }

    private async Task SeedMissingOwnerAsync(long lobby, string user, bool expireNaturally)
    {
        const string script = """
            redis.call('HSETEX', KEYS[1], 'EX', 2, 'FIELDS', 1, ARGV[1], ARGV[2])
            redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
            redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
            redis.call('ZADD', KEYS[4], 1, ARGV[3])
            if ARGV[4] == 'delete' then redis.call('HDEL', KEYS[1], ARGV[1]) end
            return redis.call('ZSCORE', KEYS[4], ARGV[3])
            """;
        // HDEL produces no hexpired event, recreating the state left behind by a missed notification.
        var result = await stack.Redis.ScriptEvaluateAsync(script,
            [MemberKey(lobby), $"{stack.Prefix}:references:{lobby}", $"{stack.Prefix}:sessions", $"{stack.Prefix}:counts"],
            [user, $"{lobby}|missing-owner|missing-replica", lobby, expireNaturally ? "expire" : "delete"]);
        Assert.Equal("1", result.ToString());
    }

    private Task<double?> ScoreAsync(long lobby) => stack.Redis.SortedSetScoreAsync($"{stack.Prefix}:counts", lobby);
    private string MemberKey(long lobby) => $"{stack.Prefix}:members:{lobby}";
    private async Task<string> SessionAsync(string user) => (await stack.Redis.HashGetAsync($"{stack.Prefix}:sessions", user)).ToString();
    private static string User(string prefix) => $"{prefix}-{Guid.NewGuid():N}";
}
