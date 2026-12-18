# SignalR lobby simulator

A .NET 10 service that distributes WebSocket clients across lobbies of up to 64 members. Docker Compose runs two server replicas that share Redis and PostgreSQL.

[Simulator and tests README](tests/README.md)

## Run locally

Use the .NET 10 SDK and Docker with Compose. Run these commands from the repository root.

```powershell
docker compose up -d --build --wait
Invoke-RestMethod http://localhost:5081/health/ready
Invoke-RestMethod http://localhost:5082/health/ready
dotnet run --project src/Lobby.Simulator
```

Each readiness endpoint returns its replica ID. The simulator connects to port `5081` by default and logs the lobby ID for each admitted user. Press Ctrl+C to stop the simulator and see the run summary, then run `docker compose down` to stop the stack. [How to read the simulator summary](tests/README.md#simulator-summary)

## Architecture and flow

- **SignalR server replicas** accept connections at `/lobby?userId=...`. Redis Lua atomically assigns the oldest lobby with room and updates its occupancy. A newer connection for the same user takes over a live lease and replaces the previous socket. [Admission script](src/Lobby.Server/Membership.lua)
- **PostgreSQL** stores the lobby catalog and Hangfire state. At startup the server creates a lobby if the pool is empty. The newest lobby's 33rd member triggers background creation of a standby. Three Redis voters coordinate catalog operations through Redlock.
- **Redis 8.8** stores 30-second membership leases. The simulator sends a heartbeat every 10 seconds and reconnects if the reply takes more than 5 seconds. A disconnect or expired lease frees the seat.
- **Hangfire** runs cleanup and reconciliation every minute to retire excess empty lobbies and repair occupancy when disconnect or expiry handling falls behind.

## Latest test results

The latest local load test used two Docker server replicas and up to 256 joins in flight.

| Metric | Result |
|---|---:|
| Users admitted | 10,000 |
| Admission time | 10.12 s |
| Average join throughput | 988 joins/s |
| Join latency (p50 / p95 / p99) | 147 ms / 389 ms / 508 ms |
| Failed join attempts | 0 |
| Post-join connection interruptions | 0 |
| Users connected after the 12-second heartbeat hold | 10,000 |
| Peak lobby size | 64 |
| Admissions over the 64-user limit | 0 |

The run finished with 156 full lobbies and one lobby with 16 users. Verification for that benchmark also passed 19 unit tests and 6 integration tests. [Test commands](tests/README.md#automated-tests)
