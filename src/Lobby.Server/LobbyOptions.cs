namespace Lobby.Server;

public sealed class LobbyOptions
{
    public const int Capacity = 64;
    public const int StandbyThreshold = Capacity / 2 + 1;
    public const int SessionTtlSeconds = 30;

    public string Pool { get; init; } = "main";
    public string Redis { get; init; } = "localhost:6379";
    public string[] LockNodes { get; init; } = [];
    public string PostgreSql { get; init; } =
        "Host=localhost;Port=5432;Database=lobby;Username=lobby;Password=lobby";

    public string KeyPrefix => $"lobby:{Pool}";
    public string ReplicaId { get; } = Guid.NewGuid().ToString("N");

    /// <summary>Checks the pool namespace and the configured Redlock voters before startup.</summary>
    /// <exception cref="InvalidOperationException">The pool name or Redlock voter configuration is invalid.</exception>
    public void Validate()
    {
        if (Pool.Length is < 1 or > 40 || Pool.Any(c => !char.IsAsciiLetterLower(c) && !char.IsAsciiDigit(c) && c != '-'))
        {
            throw new InvalidOperationException("Lobby:Pool must be 1–40 lowercase ASCII letters, digits or hyphens.");
        }

        if (LockNodes.Length < 3 || LockNodes.Length % 2 == 0 ||
            LockNodes.Distinct(StringComparer.OrdinalIgnoreCase).Count() != LockNodes.Length)
        {
            throw new InvalidOperationException("Lobby:LockNodes must contain an odd number of at least three distinct nodes.");
        }
    }
}
