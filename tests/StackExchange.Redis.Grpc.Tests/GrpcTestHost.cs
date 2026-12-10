using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using KestrelRedisServer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using StackExchange.Redis.Server;
using Xunit;

namespace StackExchange.Redis.Grpc.Tests;

/// <summary>The toy server behind a real Kestrel gRPC listener, on a port of its own.</summary>
internal sealed class GrpcTestHost : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly X509Certificate2? _certificate;

    private GrpcTestHost(WebApplication app, MemoryCacheRedisServer server, X509Certificate2? certificate)
    {
        _app = app;
        _certificate = certificate;
        Server = server;
        Address = new Uri(app.Urls.Single());
    }

    public MemoryCacheRedisServer Server { get; }

    public Uri Address { get; }

    public static async Task<GrpcTestHost> StartAsync(HttpProtocols protocols = HttpProtocols.Http2, bool tls = false)
    {
        var server = new MemoryCacheRedisServer { RedisVersion = new Version(7, 0) };
        var certificate = tls ? CreateCertificate() : null;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton<RedisServer>(server);
        builder.Services.AddRespGrpc();
        builder.WebHost.UseQuic();
        builder.WebHost.UseKestrelHttpsConfiguration();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0, listen =>
        {
            listen.Protocols = protocols;
            if (certificate is not null) listen.UseHttps(certificate);
        }));
        var app = builder.Build();
        app.MapGrpcService<RespGrpcService>();
        await app.StartAsync(TestContext.Current.CancellationToken);
        return new GrpcTestHost(app, server, certificate);
    }

    /// <summary>Configuration that reaches every node of this server through its one gRPC address.</summary>
    public ConfigurationOptions GetConfig(RedisProtocol protocol = RedisProtocol.Resp3, Version? httpVersion = null)
    {
        var config = new ConfigurationOptions
        {
            Tunnel = new GrpcTunnel(Address) { HttpVersion = httpVersion ?? HttpVersion.Version20 },
            Protocol = protocol,
            AllowAdmin = true,
            ConnectTimeout = 5000,
            Ssl = _certificate is not null,
        };
        foreach (var endpoint in Server.GetEndPoints()) config.EndPoints.Add(endpoint);
        if (_certificate is not null) config.CertificateValidation += IsOurs;
        return config;
    }

    public bool IsOurs(object sender, X509Certificate? certificate, X509Chain? chain, SslPolicyErrors errors)
        => certificate?.GetCertHashString() == _certificate?.GetCertHashString();

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var ephemeral = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));

        // Windows' TLS cannot use an ephemeral key; the round trip gives it a stored one
        return X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pkcs12), null);
    }

    public async ValueTask DisposeAsync()
    {
        await _app.DisposeAsync();
        Server.Dispose();
        _certificate?.Dispose();
    }
}
