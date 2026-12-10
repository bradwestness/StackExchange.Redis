using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http;
using System.Net.Security;
using System.Net.Sockets;
using Grpc.Core;
using Grpc.Net.Client;
using RESPite.Transports;
using StackExchange.Redis.Configuration;

namespace StackExchange.Redis.Grpc;

/// <summary>
/// Connects to Redis over gRPC: each connection is one duplex call carrying the RESP stream (see <c>resp.proto</c>).
/// </summary>
/// <remarks>
/// <para>Assign to <see cref="ConfigurationOptions.Tunnel"/>. Everything above the transport is unchanged.</para>
/// <para>
/// Connections to the same address share one HTTP connection, for as long as any of them is open; when the last
/// closes so does the HTTP connection, so there is nothing to dispose and a reconnect after a failure dials afresh.
/// </para>
/// </remarks>
[Experimental("SER009", UrlFormat = "https://seredis.dev/exp/{0}")]
public sealed class GrpcTunnel : Tunnel
{
    private readonly Dictionary<ChannelKey, SharedChannel> _channels = new();

    /// <summary>Dial each Redis endpoint directly, expecting it to speak gRPC.</summary>
    public GrpcTunnel()
    {
    }

    /// <summary>Dial a single gateway for every Redis endpoint, telling it which is wanted.</summary>
    /// <param name="gateway">The <c>http</c> or <c>https</c> address of the gateway.</param>
    /// <remarks>The scheme decides encryption; a configuration that asks for TLS refuses an <c>http</c> gateway.</remarks>
    public GrpcTunnel(Uri gateway)
    {
        ArgumentNullException.ThrowIfNull(gateway);
        if (!gateway.IsAbsoluteUri || (gateway.Scheme != Uri.UriSchemeHttp && gateway.Scheme != Uri.UriSchemeHttps))
        {
            throw new ArgumentException("An absolute http or https address is required.", nameof(gateway));
        }
        Gateway = gateway;
    }

    /// <summary>The gateway dialled for every endpoint, or <see langword="null"/> to dial endpoints directly.</summary>
    public Uri? Gateway { get; }

    /// <summary>The HTTP version to use: 2.0 (the default), or 3.0 for gRPC over QUIC, which requires TLS.</summary>
    public Version HttpVersion { get; init; } = System.Net.HttpVersion.Version20;

    /// <summary>Adjusts the channel options (credentials, logging, the handler) before a channel is created.</summary>
    public Action<GrpcChannelOptions>? ConfigureChannel { get; init; }

    /// <inheritdoc/>
    public override string ToString() => Gateway is null ? "grpc" : "grpc:" + Gateway;

    /// <inheritdoc/>
    public override async ValueTask<DuplexTransport?> ConnectTransportAsync(
        EndPoint endpoint, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken)
    {
        // checked before dialling anything, rather than left to the library's check of the finished transport
        if (tls.IsEnabled && Gateway is { } insecure && insecure.Scheme != Uri.UriSchemeHttps)
        {
            throw new RedisConnectionException(
                ConnectionFailureType.AuthenticationFailure, CommandFlags.CommandRetryNever, $"TLS was requested, but the gRPC gateway '{insecure}' is not https.");
        }

        var key = GetKey(endpoint, tls);
        var lease = Rent(key);
        var lifetime = new CancellationTokenSource();
        AsyncDuplexStreamingCall<RespChunk, RespChunk>? call = null;
        try
        {
            Metadata? headers = null;
            if (Gateway is not null)
            {
                headers = new Metadata { { RespGrpc.EndPointHeader, EndPointCollection.ToString(endpoint) } };
            }

            // the caller's token covers CONNECTING only; the call itself lives until the transport is disposed
            using (cancellationToken.Register(static s => ((CancellationTokenSource)s!).Cancel(), lifetime))
            {
                call = lease.Invoker.AsyncDuplexStreamingCall(
                    RespGrpc.Connect, null, new CallOptions(headers, cancellationToken: lifetime.Token));
                await call.ResponseHeadersAsync.ConfigureAwait(false);
            }
            cancellationToken.ThrowIfCancellationRequested();
            return new GrpcDuplexTransport(call, lifetime, lease, key.Address.Scheme == Uri.UriSchemeHttps);
        }
        catch (Exception ex)
        {
            lifetime.Cancel();
            call?.Dispose();
            lifetime.Dispose();
            lease.Dispose();
            cancellationToken.ThrowIfCancellationRequested();
            if (ex is RpcException rpc)
            {
                throw new RedisConnectionException(
                    ConnectionFailureType.UnableToConnect, CommandFlags.CommandRetryNever, $"gRPC connect to '{key.Address}' failed: {rpc.Status.StatusCode}, {rpc.Status.Detail}", rpc);
            }
            throw;
        }
    }

    private ChannelKey GetKey(EndPoint endpoint, TlsOptions tls)
    {
        // a gateway is verified as itself; SslHost and friends describe the Redis servers behind it
        if (Gateway is not null) return new ChannelKey(Gateway, null, tls);

        string host;
        int port;
        switch (endpoint)
        {
            case DnsEndPoint dns:
                host = dns.Host;
                port = dns.Port;
                break;
            case IPEndPoint ip:
                host = ip.Address.ToString();
                port = ip.Port;
                break;
            default:
                throw new NotSupportedException($"gRPC cannot dial a {endpoint.GetType().Name}; use a gateway.");
        }

        if (!tls.IsEnabled) return new ChannelKey(new UriBuilder(Uri.UriSchemeHttp, host, port).Uri, null, tls);

        // HttpClient takes the TLS host from the address and offers no other way to say it; so when the two differ
        // the address carries the name to VERIFY, and we dial the endpoint ourselves
        var tlsHost = tls.ResolveHost(endpoint);
        var address = new UriBuilder(Uri.UriSchemeHttps, tlsHost, port).Uri;
        if (string.Equals(tlsHost, host, StringComparison.OrdinalIgnoreCase)) return new ChannelKey(address, null, tls);

        if (HttpVersion.Major >= 3)
        {
            throw new NotSupportedException($"HTTP/3 cannot dial '{host}' while verifying it as '{tlsHost}'; use HTTP/2, or an endpoint with the certificate's name.");
        }
        return new ChannelKey(address, endpoint, tls);
    }

    private SharedChannel Rent(in ChannelKey key)
    {
        lock (_channels)
        {
            if (!_channels.TryGetValue(key, out var channel))
            {
                _channels.Add(key, channel = new SharedChannel(this, key, CreateChannel(key)));
            }
            channel.References++;
            return channel;
        }
    }

    internal int ChannelCount
    {
        get
        {
            lock (_channels) return _channels.Count;
        }
    }

    private GrpcChannel CreateChannel(in ChannelKey key)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true, // a server's stream limit (usually 100) must not stall a connect
            UseProxy = false, // as a socket would be; ConfigureChannel can say otherwise
        };
        if (key.Address.Scheme == Uri.UriSchemeHttps) handler.SslOptions = CreateSslOptions(key);

        // Always ours, even when there is nothing special to dial: without a callback the gRPC client probes the
        // address over TCP before every first call, so a server offering only HTTP/3 would look like nobody is there.
        // (HTTP/3 itself never uses this.)
        var dial = key.Dial;
        handler.ConnectCallback = async (context, cancellationToken) =>
        {
            var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            try
            {
                await socket.ConnectAsync(dial ?? context.DnsEndPoint, cancellationToken).ConfigureAwait(false);
                return new NetworkStream(socket, ownsSocket: true);
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        };

        var options = new GrpcChannelOptions
        {
            HttpHandler = handler,
            DisposeHttpClient = true,
            HttpVersion = HttpVersion,
            HttpVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        ConfigureChannel?.Invoke(options);
        return GrpcChannel.ForAddress(key.Address, options);
    }

    private static SslClientAuthenticationOptions CreateSslOptions(in ChannelKey key)
    {
        var tls = key.Tls;
        if (tls.GetSslClientAuthenticationOptions(key.Address.Host) is { } custom) return custom;

        var options = new SslClientAuthenticationOptions
        {
            RemoteCertificateValidationCallback = tls.CertificateValidationCallback,
            LocalCertificateSelectionCallback = tls.CertificateSelectionCallback,
            CertificateRevocationCheckMode = tls.CheckCertificateRevocation
                ? System.Security.Cryptography.X509Certificates.X509RevocationMode.Online
                : System.Security.Cryptography.X509Certificates.X509RevocationMode.NoCheck,
        };
        if (tls.SslProtocols is { } protocols) options.EnabledSslProtocols = protocols;
        return options;
    }

    /// <summary>What has to match for two connections to share a channel.</summary>
    /// <remarks>
    /// The TLS settings are included (by identity of the configuration they view): a tunnel can be shared between
    /// configurations, and one that validates strictly must not ride a connection another accepted leniently.
    /// </remarks>
    private readonly record struct ChannelKey(Uri Address, EndPoint? Dial, TlsOptions Tls);

    private sealed class SharedChannel(GrpcTunnel owner, ChannelKey key, GrpcChannel channel) : IDisposable
    {
        public int References { get; set; } // guarded by the owner's lock

        public CallInvoker Invoker { get; } = channel.CreateCallInvoker();

        public void Dispose()
        {
            lock (owner._channels)
            {
                if (--References != 0) return;
                owner._channels.Remove(key);
            }
            channel.Dispose();
        }
    }
}
