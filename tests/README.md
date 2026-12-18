# Simulator and tests

Run all commands from the repository root with the .NET 10 SDK and Docker Compose. [Main README and startup instructions](../README.md#run-locally)

## Manual simulation

Start the application, then edit the simulator settings to choose the workload. [appsettings.json](../src/Lobby.Simulator/appsettings.json)

| Setting | Default | Controls |
|---|---:|---|
| `ServerUrl` | `http://localhost:5081` | The server targeted by the simulator process |
| `TotalUsers` | `100` | The number of simulated users in the process |
| `ConcurrentJoinRequests` | `24` | Maximum admission attempts in flight. Admitted users stay connected and send heartbeats. |
| `RunDurationSeconds` | `null` | Run duration. With `null`, stop the simulator with Ctrl+C. |

For a two-replica smoke test, start one simulator in each of two PowerShell terminals.

```powershell
# Terminal 1
$env:LOBBY_SIMULATOR_SERVER_URL = 'http://localhost:5081'
dotnet run --project src/Lobby.Simulator
```

```powershell
# Terminal 2
$env:LOBBY_SIMULATOR_SERVER_URL = 'http://localhost:5082'
dotnet run --project src/Lobby.Simulator
```

With the default settings, the two processes simulate 200 users in total. While users are connected, inspect live occupancy for the default `main` pool. Each score should be at most 64.

```powershell
docker compose exec -T redis redis-cli ZRANGE lobby:main:counts 0 -1 WITHSCORES
```

This Docker command targets `server-a:8080` inside the Compose network.

```powershell
docker compose --profile simulation run --build --rm -e LOBBY_SIMULATOR_SERVER_URL=http://server-a:8080 simulator
```

## Automated tests

Run the unit tests directly.

```powershell
dotnet test tests/Lobby.UnitTests
```

Run the integration suite in a separate PowerShell session with a dedicated Compose project and a fresh lobby pool.

```powershell
$env:LOBBY_POOL = 'verify-' + [Guid]::NewGuid().ToString('N')
$env:LOBBY_SERVER_A_PORT = '15081'
$env:LOBBY_SERVER_B_PORT = '15082'
$env:LOBBY_REDIS_PORT = '16379'
$env:LOBBY_PG_PORT = '15432'
$env:LOBBY_RUN_INTEGRATION_TESTS = '1'

docker compose -p task-lobby-verify up -d --build --wait
dotnet test tests/Lobby.IntegrationTests
docker compose -p task-lobby-verify down
```

The integration suite drives both replicas directly. It verifies allocation for 1,000 users, the 64-member limit, standby creation, seat reuse, duplicate connections, heartbeat recovery, and Redis expiry and Hangfire cleanup. Allow time for the jobs that run every minute.
