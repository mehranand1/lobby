using Lobby.Simulator;

namespace Lobby.UnitTests;

public sealed class SimulatorRunMetricsTests
{
    [Fact]
    public void SummaryReportsRateNearestRankLatenciesAndFailures()
    {
        var metrics = new SimulatorRunMetrics();
        for (var index = 20; index >= 1; index--)
        {
            metrics.RecordJoin(TimeSpan.FromMilliseconds(index), 64);
        }
        metrics.RecordFailedJoin();
        metrics.RecordHeartbeatFailure();
        using var output = new StringWriter();

        metrics.WriteSummary(output, totalUsers: 25, TimeSpan.FromSeconds(4));

        var summary = output.ToString();
        Assert.Contains("Total users: 25", summary);
        Assert.Contains("Successful joins: 20", summary);
        Assert.Contains("Failed joins: 1", summary);
        Assert.Contains("Joins per second: 5.00", summary);
        Assert.Contains("Join latency p50 / p95 / p99 (ms): 10.00 / 19.00 / 20.00", summary);
        Assert.Contains("Heartbeat failures: 1", summary);
        Assert.Contains("Any lobby exceeded 64 users: No", summary);
        Assert.Contains("Peak reported lobby occupancy: 64", summary);
    }

    [Theory]
    [InlineData(65, "Yes")]
    [InlineData(64, "Unknown")]
    [InlineData(null, "Unknown")]
    public void SummaryDistinguishesObservedOverflowFromMissingOccupancy(int? occupancy, string expected)
    {
        var metrics = new SimulatorRunMetrics();
        metrics.RecordJoin(TimeSpan.FromMilliseconds(1), null);
        metrics.RecordJoin(TimeSpan.FromMilliseconds(2), occupancy);
        using var output = new StringWriter();

        metrics.WriteSummary(output, totalUsers: 2, TimeSpan.FromSeconds(1));

        Assert.Contains($"Any lobby exceeded 64 users: {expected}", output.ToString());
    }

    [Fact]
    public void SummaryHandlesRunsWithoutSuccessfulJoins()
    {
        var metrics = new SimulatorRunMetrics();
        using var output = new StringWriter();

        metrics.WriteSummary(output, totalUsers: 1, TimeSpan.Zero);

        var summary = output.ToString();
        Assert.Contains("Successful joins: 0", summary);
        Assert.Contains("Joins per second: 0.00", summary);
        Assert.Contains("Join latency p50 / p95 / p99 (ms): n/a", summary);
        Assert.Contains("Any lobby exceeded 64 users: Unknown", summary);
    }
}
