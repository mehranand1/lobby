FROM mcr.microsoft.com/dotnet/sdk:10.0-alpine AS build
WORKDIR /src
COPY global.json ./
COPY src/Lobby.Server/Lobby.Server.csproj src/Lobby.Server/
COPY src/Lobby.Simulator/Lobby.Simulator.csproj src/Lobby.Simulator/
RUN dotnet restore src/Lobby.Server && dotnet restore src/Lobby.Simulator
COPY src/ src/
RUN dotnet publish src/Lobby.Server -c Release --no-restore -p:UseAppHost=false -o /out/server \
    && dotnet publish src/Lobby.Simulator -c Release --no-restore -p:UseAppHost=false -o /out/simulator

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS simulator
WORKDIR /app
COPY --from=build /out/simulator/ .
USER $APP_UID
ENTRYPOINT ["dotnet", "Lobby.Simulator.dll"]

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS server
WORKDIR /app
COPY --from=build /out/server/ .
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "Lobby.Server.dll"]
