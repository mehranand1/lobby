namespace Lobby.Simulator;

public sealed class SimulatorOptions
{
    public string ServerUrl { get; set; } = "http://localhost:5081";
    public int TotalUsers { get; init; } = 100;
    public int ConcurrentJoinRequests { get; init; } = 24;
    public int? RunDurationSeconds { get; init; }

    /// <summary>Validates the server address, user count, admission concurrency, and optional run duration.</summary>
    /// <returns>The parsed HTTP or HTTPS server address.</returns>
    /// <exception cref="InvalidOperationException">The address is invalid or a supplied count or duration is nonpositive.</exception>
    public Uri Validate()
    {
        if (TotalUsers < 1 || ConcurrentJoinRequests < 1 || RunDurationSeconds is <= 0 ||
            !Uri.TryCreate(ServerUrl, UriKind.Absolute, out var address) ||
            address.Scheme is not "http" and not "https")
        {
            throw new InvalidOperationException("Set an HTTP(S) ServerUrl and positive simulator counts and duration.");
        }
        return address;
    }
}
