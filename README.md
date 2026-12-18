# SignalR lobby simulator

A .NET 10 service that distributes WebSocket clients across lobbies of up to 64 members. Docker Compose runs two server replicas that share Redis and PostgreSQL.

## Run locally

Use the .NET 10 SDK and Docker with Compose. Run these commands from the repository root.

```powershell
docker compose up -d --build --wait
Invoke-RestMethod http://localhost:5081/health/ready
Invoke-RestMethod http://localhost:5082/health/ready
dotnet run --project src/Lobby.Simulator
```

Each readiness endpoint returns its replica ID. The simulator connects to port `5081` by default and logs the lobby ID for each admitted user. Press Ctrl+C to stop the simulator, then run `docker compose down` to stop the stack.

See the [simulator and test guide](tests/README.md) for settings, Docker-based simulation, and the two-replica integration suite.

## Architecture and flow

- **SignalR server replicas** accept connections at `/lobby?userId=...`. Redis Lua atomically assigns the oldest lobby with room and updates its occupancy. A newer connection for the same user takes over a live lease and replaces the previous socket. [Admission script](src/Lobby.Server/Membership.lua)
- **PostgreSQL** stores the lobby catalog and Hangfire state. At startup the server creates a lobby if the pool is empty. The newest lobby's 33rd member triggers background creation of a standby. Three Redis voters coordinate catalog operations through Redlock.
- **Redis 8.8** stores 30-second membership leases. The simulator sends a heartbeat every 10 seconds and reconnects if the reply takes more than 5 seconds. A disconnect or expired lease frees the seat.
- **Hangfire** runs cleanup and reconciliation every minute to retire excess empty lobbies and repair occupancy when disconnect or expiry handling falls behind.
