using System;
using System.Threading.Tasks;

namespace StackExchange.Redis;

public partial class ConnectionMultiplexer
{
    /// <summary>
    /// Re-issues <c>AUTH</c> with the currently configured credentials (<see cref="ConfigurationOptions.User"/> and
    /// <see cref="ConfigurationOptions.Password"/>) on every connected server, including dedicated subscription
    /// connections - which are not reachable via <see cref="IServer"/> commands, since those always target the
    /// interactive connection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is intended for token-based credential rotation (for example Entra ID tokens on Azure Managed Redis),
    /// where a server retires the authentication of long-lived connections unless they re-authenticate: update
    /// <see cref="ConfigurationOptions.Password"/> (and <see cref="ConfigurationOptions.User"/> where applicable) on
    /// the <see cref="ConfigurationOptions"/> used to create this multiplexer - which also covers any later
    /// reconnects - then call this method to refresh the connections that are already established.
    /// </para>
    /// <para>
    /// A RESP2 connection that has active subscriptions is in subscriber mode, which rejects <c>AUTH</c>; by
    /// default such connections are skipped, and rely on the server disconnecting them when their authentication
    /// lapses (the automatic reconnect then authenticates with the current credentials) - or they can be
    /// proactively recycled via <see cref="ReauthenticateOptions.AllowReconnect"/>. RESP3 subscription
    /// connections, and RESP2 subscription connections with no active subscriptions, are re-authenticated in
    /// place.
    /// </para>
    /// <para>
    /// This is best effort: every connection that can be reached is attempted, and one that fails does not stop
    /// the others. Each failure is logged as a warning via <see cref="ConfigurationOptions.LoggerFactory"/>, and the
    /// failed connection authenticates with the configured credentials when it next reconnects. The returned task
    /// only faults if connections were attempted and none succeeded.
    /// </para>
    /// </remarks>
    /// <param name="options">Controls how connections that cannot be re-authenticated in place are treated;
    /// see <see cref="ReauthenticateOptions.AllowReconnect"/>.</param>
    /// <param name="flags">The command flags to use; with <see cref="CommandFlags.FireAndForget"/> the
    /// acknowledgements are not awaited, so authentication failures are not reported.</param>
    /// <returns>The number of connections refreshed: an <c>AUTH</c> accepted (or, with
    /// <see cref="CommandFlags.FireAndForget"/>, issued), or (with <see cref="ReauthenticateOptions.AllowReconnect"/>)
    /// a recycle initiated - the recycle completes asynchronously, after this method returns. Connections that are
    /// not currently established are not counted.</returns>
    /// <exception cref="InvalidOperationException">No credentials are configured.</exception>
    public async Task<int> ReauthenticateAsync(ReauthenticateOptions options = ReauthenticateOptions.None, CommandFlags flags = CommandFlags.None)
    {
        var config = RawConfig;
        var user = config.User;
        // "" (not null) mirrors the connection handshake, which uses it for 'nopass' logins
        var password = config.Password ?? "";
        // whitespace-only counts as absent, exactly as in the connection handshake
        if (string.IsNullOrWhiteSpace(user) && string.IsNullOrWhiteSpace(password))
        {
            throw new InvalidOperationException("Cannot reauthenticate: no credentials are configured.");
        }
        CommandMap.AssertAvailable(RedisCommand.AUTH);

        // the core owns every connection now, so it walks them: see RespConnectionManager.ReauthenticateAsync
        return await Connections.ReauthenticateAsync(user, password, options, flags).ForAwait();
    }
}
