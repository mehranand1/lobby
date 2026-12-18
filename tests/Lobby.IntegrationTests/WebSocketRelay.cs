using System.Net;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace Lobby.IntegrationTests;

internal sealed class WebSocketRelay : IAsyncDisposable
{
    private readonly WebApplication _app;
    private volatile bool _dropReplies;

    private WebSocketRelay(WebApplication app, Uri upstream)
    {
        _app = app;
        app.UseWebSockets();
        app.Map("/lobby", async context =>
        {
            using var downstream = await context.WebSockets.AcceptWebSocketAsync();
            using var server = new ClientWebSocket();
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
            var target = new UriBuilder(upstream) { Scheme = "ws", Path = "/lobby", Query = context.Request.QueryString.Value };
            await server.ConnectAsync(target.Uri, stop.Token);
            var request = ForwardAsync(downstream, server, () => false, stop.Token);
            var response = ForwardAsync(server, downstream, () => _dropReplies, stop.Token);
            await Task.WhenAny(request, response);
            await stop.CancelAsync();
            try
            {
                await Task.WhenAll(request, response);
            }
            catch (Exception exception) when (exception is OperationCanceledException or WebSocketException)
            {
                // Either side may close while the other direction is still forwarding.
            }
        });
    }

    public Uri Address => new(_app.Urls.Single());

    public void DropReplies() => _dropReplies = true;

    public static async Task<WebSocketRelay> StartAsync(Uri upstream, CancellationToken token)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        var app = builder.Build();
        var relay = new WebSocketRelay(app, upstream);
        await app.StartAsync(token);
        return relay;
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }

    private static async Task ForwardAsync(WebSocket source, WebSocket target, Func<bool> drop, CancellationToken token)
    {
        var buffer = new byte[8192];
        while (!token.IsCancellationRequested)
        {
            var message = await source.ReceiveAsync(buffer.AsMemory(), token);
            if (message.MessageType == WebSocketMessageType.Close)
            {
                return;
            }
            if (!drop())
            {
                await target.SendAsync(buffer.AsMemory(0, message.Count), message.MessageType, message.EndOfMessage, token);
            }
        }
    }
}
