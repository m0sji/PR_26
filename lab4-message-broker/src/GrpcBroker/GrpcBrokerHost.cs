using MessageBroker.Core;
using Microsoft.AspNetCore.Server.Kestrel.Core;

namespace GrpcBroker;

public static class GrpcBrokerHost
{
    public const int MaxMessageBytes = 16 * 1024;
    private static readonly TimeSpan PingDelay = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan PingTimeout = TimeSpan.FromSeconds(15);

    public static WebApplication Build(int port, BrokerState state)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.ListenAnyIP(port, listen => listen.Protocols = HttpProtocols.Http2);
            kestrel.Limits.Http2.KeepAlivePingDelay = PingDelay;
            kestrel.Limits.Http2.KeepAlivePingTimeout = PingTimeout;
        });
        builder.Services.AddGrpc(options => options.MaxReceiveMessageSize = MaxMessageBytes);
        builder.Services.AddSingleton(state);
        WebApplication app = builder.Build();
        app.MapGrpcService<BrokerService>();
        state.StartDelivery(app.Lifetime.ApplicationStopping);
        return app;
    }
}
