using System.Collections.Concurrent;

namespace Lobby.Simulator;

/// <summary>Collects join and heartbeat results across all workers in one simulator run.</summary>
public sealed class SimulatorRunMetrics
{
    private const int LobbyCapacity = 64;
    private readonly ConcurrentBag<(double Milliseconds, int? Occupancy)> _joins = new();
    private int _failedJoins;
    private int _heartbeatFailures;

    /// <summary>Records an acknowledged admission and the server's occupancy at that admission.</summary>
    public void RecordJoin(TimeSpan latency, int? occupancy) => _joins.Add((latency.TotalMilliseconds, occupancy));

    /// <summary>Records an admission attempt that ended with an error.</summary>
    public void RecordFailedJoin() => Interlocked.Increment(ref _failedJoins);

    /// <summary>Records a heartbeat that timed out, failed on the transport, or was rejected.</summary>
    public void RecordHeartbeatFailure() => Interlocked.Increment(ref _heartbeatFailures);

    /// <summary>Writes the run totals and percentiles after all simulator workers have stopped.</summary>
    public void WriteSummary(TextWriter output, int totalUsers, TimeSpan elapsed)
    {
        var joins = _joins.ToArray();
        var latencies = joins.Select(join => join.Milliseconds).Order().ToArray();
        var rate = elapsed.TotalSeconds > 0 ? joins.Length / elapsed.TotalSeconds : 0;
        var peak = joins.Max(join => join.Occupancy);
        var capacityResult = peak > LobbyCapacity ? "Yes"
            : joins.Length > 0 && joins.All(join => join.Occupancy.HasValue) ? "No" : "Unknown";

        output.WriteLine();
        output.WriteLine("Simulator summary");
        output.WriteLine(FormattableString.Invariant($"Total users: {totalUsers}"));
        output.WriteLine(FormattableString.Invariant($"Successful joins: {joins.Length}"));
        output.WriteLine(FormattableString.Invariant($"Failed joins: {_failedJoins}"));
        output.WriteLine(FormattableString.Invariant($"Joins per second: {rate:F2}"));
        output.WriteLine(latencies.Length == 0
            ? "Join latency p50 / p95 / p99 (ms): n/a"
            : FormattableString.Invariant(
                $"Join latency p50 / p95 / p99 (ms): {Percentile(latencies, .50):F2} / {Percentile(latencies, .95):F2} / {Percentile(latencies, .99):F2}"));
        output.WriteLine(FormattableString.Invariant($"Heartbeat failures: {_heartbeatFailures}"));
        output.WriteLine(FormattableString.Invariant($"Any lobby exceeded {LobbyCapacity} users: {capacityResult}"));
        if (peak is int peakOccupancy)
        {
            output.WriteLine(FormattableString.Invariant($"Peak reported lobby occupancy: {peakOccupancy}"));
        }
    }

    private static double Percentile(double[] sorted, double percentile) =>
        sorted[(int)Math.Ceiling(sorted.Length * percentile) - 1];
}
