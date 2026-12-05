using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// What a connection attempt leaves behind when it times out: nothing. The connect timeout abandons the attempt, and
/// the attempt has to let go of its socket then - not when the operating system or the server eventually answers.
/// </summary>
public class ConnectAbandonTests(ITestOutputHelper output) : TestBase(output)
{
    /// <summary>
    /// A connect to a blackholed address sits in SYN-SENT until the OS gives up (about 21s on Windows, minutes on
    /// Linux). The default (asynchronous) connect did not watch the token, so every timed-out attempt left its socket
    /// there; the dedicated-thread path, which connects synchronously and disposes the socket on cancellation, did not.
    /// </summary>
    [Fact]
    public async Task ATimedOutConnectReleasesItsSocket()
    {
        var sockets = new List<Socket>();
        var config = new ConfigurationOptions
        {
            EndPoints = { { "192.0.2.1", 6379 } }, // TEST-NET-1 (RFC 5737): routed nowhere, so a SYN is usually dropped
            ConnectTimeout = 500,
            AbortOnConnectFail = false,
            ConnectRetry = 1,
            BeforeSocketConnect = (_, _, socket) =>
            {
                lock (sockets) sockets.Add(socket);
            },
        };

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config, Writer);
        Assert.False(conn.IsConnected);

        Socket[] attempted;
        lock (sockets) attempted = sockets.ToArray();
        Assert.NotEmpty(attempted);

        // every attempt but possibly one still inside its own timeout has been abandoned; give the last one its timeout
        var deadline = Stopwatch.StartNew();
        while (deadline.ElapsedMilliseconds < 2000 && attempted.Any(s => !IsClosed(s)))
        {
            await Task.Delay(50);
        }

        var open = attempted.Count(s => !IsClosed(s));
        Log($"{attempted.Length} attempt(s), {open} socket(s) still open");
        Assert.Equal(0, open);
    }

    /// <summary>
    /// A server that accepts and then says nothing: the handshake's requests each wait for their own (async) timeout,
    /// so an attempt abandoned by the connect timeout used to hold its connection until those ran out. It now closes
    /// the connection the moment it is given up on, which the server sees as the client hanging up.
    /// </summary>
    [Fact]
    public async Task ATimedOutHandshakeHangsUp()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            await HandshakeAgainstSilentServerAsync(listener);
        }
        finally
        {
            listener.Stop();
        }
    }

    private async Task HandshakeAgainstSilentServerAsync(TcpListener listener)
    {
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;

        var accepted = listener.AcceptSocketAsync();
        var config = new ConfigurationOptions
        {
            EndPoints = { { IPAddress.Loopback, port } },
            ConnectTimeout = 500,
            AsyncTimeout = 30_000, // long, so a hang-up within seconds can only be the connect timeout's doing
            SyncTimeout = 30_000,
            AbortOnConnectFail = false,
            ConnectRetry = 1,
        };

        var connecting = ConnectionMultiplexer.ConnectAsync(config, Writer);
        Assert.Same(accepted, await Task.WhenAny(accepted, Task.Delay(5000)));
        using var server = await accepted;
        using var stream = new NetworkStream(server, ownsSocket: false);
        var since = Stopwatch.StartNew();

        // read (and ignore) the handshake until the client hangs up
        var buffer = new byte[4096];
        var hungUp = false;
        try
        {
            using var read = new System.Threading.CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (await stream.ReadAsync(buffer, 0, buffer.Length, read.Token) > 0)
            {
            }

            hungUp = true;
        }
        catch (System.IO.IOException)
        {
            hungUp = true; // a reset is a hang-up too
        }
        catch (OperationCanceledException)
        {
        }

        Log($"hung up: {hungUp}, after {since.ElapsedMilliseconds}ms");
        Assert.True(hungUp, "the client never hung up");
        Assert.True(since.ElapsedMilliseconds < 3000, $"the client hung up only after {since.ElapsedMilliseconds}ms");

        await using var conn = await connecting;
        Assert.False(conn.IsConnected);
    }

    private static bool IsClosed(Socket socket)
    {
        try
        {
            _ = socket.Available; // throws once the socket is disposed, on every target
            return false;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }
}
