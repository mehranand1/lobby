using Lobby.Server;
using Lobby.Simulator;
using Microsoft.Extensions.Configuration;

namespace Lobby.UnitTests;

public sealed class OptionsTests
{
    [Fact]
    public void BindsExactlyTheConfiguredLockNodes()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Lobby:LockNodes:0"] = "lock-a:6379",
            ["Lobby:LockNodes:1"] = "lock-b:6379",
            ["Lobby:LockNodes:2"] = "lock-c:6379"
        }).Build();

        var options = config.GetSection("Lobby").Get<LobbyOptions>();
        Assert.NotNull(options);
        Assert.Equal(["lock-a:6379", "lock-b:6379", "lock-c:6379"], options.LockNodes);
        options.Validate();
    }

    [Fact]
    public void DefaultSimulatorUsesAValidServerAddress()
    {
        Assert.Equal(new Uri("http://localhost:5081"), new SimulatorOptions().Validate());
    }

    [Fact]
    public void RejectsDuplicateLockNodes()
    {
        var options = new LobbyOptions { LockNodes = ["a:6379", "A:6379", "b:6379"] };
        Assert.Throws<InvalidOperationException>(options.Validate);
    }

    [Theory]
    [InlineData("bad pool")]
    [InlineData("")]
    [InlineData("UPPER")]
    public void RejectsUnsafePoolNames(string pool)
    {
        var options = new LobbyOptions { Pool = pool };
        Assert.Throws<InvalidOperationException>(options.Validate);
    }

    [Theory]
    [InlineData(0, 20, "http://localhost:5081")]
    [InlineData(20, 0, "http://localhost:5081")]
    [InlineData(20, 5, "ftp://localhost:5081")]
    public void RejectsInvalidSimulatorSettings(int users, int concurrency, string address)
    {
        var options = new SimulatorOptions { TotalUsers = users, ConcurrentJoinRequests = concurrency, ServerUrl = address };
        Assert.Throws<InvalidOperationException>(() => options.Validate());
    }
}
