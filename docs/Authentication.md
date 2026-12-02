# Authentication

There are multiple ways of connecting to a Redis server, depending on the authentication model. The simplest
(but least secure) approach is to use the `default` user, with no authentication, and no transport security.
This is as simple as:

``` csharp
var muxer = await ConnectionMultiplexer.ConnectAsync("myserver"); // or myserver:1241 to use a custom port
```

This approach is often used for local transient servers - it is simple, but insecure. But from there,
we can get more complex!

## TLS

If your server has TLS enabled, SE.Redis can be instructed to use it. In some cases (Azure Managed Redis, etc), the
library will recognize the endpoint address, meaning: *you do not need to do anything*. To
*manually* enable TLS, the `ssl` token can be used:

``` csharp
var muxer = await ConnectionMultiplexer.ConnectAsync("myserver,ssl=true");
```

This will work fine if the server is using a server-certificate that is already trusted by the local
machine. If this is *not* the case, we need to tell the library about the server. This requires
the `ConfigurationOptions` type:

``` csharp
var options = ConfigurationOptions.Parse("myserver,ssl=true");
// or: var options = new ConfigurationOptions { Endpoints = { "myserver" }, Ssl = true };
// TODO configure
var muxer = await ConnectionMultiplexer.ConnectAsync(options);
```

If we have a local *issuer* public certificate (commonly `ca.crt`), we can use:

``` csharp
options.TrustIssuer(caPath);
```

Alternatively, in advanced scenarios: to provide your own custom server validation, the `options.CertificateValidation` callback
can be used; this uses the normal [`RemoteCertificateValidationCallback`](https://learn.microsoft.com/dotnet/api/system.net.security.remotecertificatevalidationcallback)
API.

## Usernames and Passwords

Usernames and passwords can be specified with the `user` and `password` tokens, respectively:

``` csharp
var muxer = await ConnectionMultiplexer.ConnectAsync("myserver,ssl=true,user=myuser,password=mypassword");
```

If no `user` is provided, the `default` user is assumed. In some cases, an authentication-token can be
used in place of a classic password.

## Managed identities

If the server is an Azure Managed Redis resource, connections can be secured using Microsoft Entra ID authentication. Use the [Microsoft.Azure.StackExchangeRedis](https://github.com/Azure/Microsoft.Azure.StackExchangeRedis) extension package to handle the authentication using tokens retrieved from Microsoft Entra. The package integrates via the ConfigurationOptions class, and can use various types of identities for token retrieval. For example with a user-assigned managed identity: 

```csharp
var options = ConfigurationOptions.Parse("mycache.region.redis.azure.net:10000");
await options.ConfigureForAzureWithUserAssignedManagedIdentityAsync(managedIdentityClientId);
```

For details and samples see [https://github.com/Azure/Microsoft.Azure.StackExchangeRedis](https://github.com/Azure/Microsoft.Azure.StackExchangeRedis)

## Rotating credentials on a live connection

Token-based authentication (such as Entra ID) means credentials that *expire*; some servers (Azure Managed Redis,
for example) retire the authentication of long-lived connections unless they re-authenticate in time. Two things
are needed to keep a multiplexer healthy across rotation:

1. Update `User` / `Password` on the same `ConfigurationOptions` instance that was used to connect; the multiplexer
   reads it live, so any later *reconnect* automatically authenticates with the current values.
2. Call `ReauthenticateAsync()` on the multiplexer, which re-issues `AUTH` with those credentials on every
   *established* connection - including dedicated subscription connections, which cannot be reached via
   `IServer` commands (those always target the interactive connection):

``` csharp
options.Password = await GetFreshTokenAsync();
await muxer.ReauthenticateAsync();
```

`ReauthenticateAsync` is an extension method on `IConnectionMultiplexer`; it works with the multiplexers this
library creates (including multi-group connections), and throws `NotSupportedException` for a custom
implementation or decorator of that interface.

This is best effort: every established connection is attempted, and one that fails (rejects the credentials, or
drops mid-flight) does not stop or hide the others. The result is the number of connections refreshed; each
failure is logged as a warning (event id 142) via `ConfigurationOptions.LoggerFactory`, and that connection
authenticates with the configured credentials when it next reconnects. The returned task only faults if
connections were attempted and none succeeded (for example, because the server rejects the credentials
everywhere). Connections that are not currently established are skipped; they pick up the new credentials when
they connect.

### RESP2 subscription connections

A RESP2 connection with active subscriptions is in subscriber mode, which rejects `AUTH`. By default such
connections are skipped, and instead rely on the server disconnecting them when their authentication lapses (the
automatic reconnect then picks up the updated credentials). Under RESP3 - the default where supported -
subscription connections are re-authenticated in place, avoiding that gap.

Note that on RESP2 the library itself subscribes to the configuration channel
(`ConfigurationOptions.ConfigurationChannel`, `__Booksleeve_MasterChanged` by default) to hear about primary
changes. So with the default settings, every RESP2 subscription connection is in subscriber mode, even if the
application never subscribes to anything. RESP2 subscription connections are only re-authenticated in place if
that channel is disabled (set to `""`), as the Azure Managed Redis, Redis Cloud and Redis Enterprise defaults do,
and the application has no active subscriptions on that connection.

If the server *enforces* credential expiry on established connections (vanilla Redis password rotation does
not; token-enforcing services do), waiting for that disconnect means losing publications at a moment of the
server's choosing. `ReauthenticateOptions.AllowReconnect` opts into recycling such connections proactively
instead - an immediate reconnect that authenticates with the fresh credentials and restores the subscriptions,
trading a brief, *controlled* interruption for the uncontrolled one:

``` csharp
await muxer.ReauthenticateAsync(ReauthenticateOptions.AllowReconnect);
```

A connection recycled this way raises `ConnectionFailed` with `FailureType == ConnectionFailureType.Reauthentication`.
That is expected and does not indicate a fault; if you alert on `ConnectionFailed`, filter it out.

Whether a RESP2 subscription connection is in subscriber mode is judged from the subscription counts the server
last reported, so it can briefly be wrong - for example while a `SUBSCRIBE` is still in flight, or when the
connection holds only sharded (`SSUBSCRIBE`) subscriptions, which the server counts separately. A connection
misjudged as interactive is sent an in-place `AUTH`, which the server rejects; that is logged as a warning (event id 142)
and the connection is *not* recycled, even with `AllowReconnect`, so it keeps its old credentials until it next
reconnects. If that matters, call `ReauthenticateAsync` again: the counts will by then have caught up.

### Multi-group connections

For a multi-group connection (`ConnectGroupAsync`), `ReauthenticateAsync` refreshes every member, not just the
active one, so that a standby does not fail over unauthenticated. Each member reads its credentials from its own
`ConfigurationOptions` (the one passed in its `ConnectionGroupMember`), so update the credentials on *each*
member's options before calling it. As for a single multiplexer, this is best effort: a member that fails (for
example, one with no credentials configured) is logged and skipped, and the call only faults if no member could
be refreshed at all.

### Existing ad-hoc `AUTH` callers

Code written before this API typically rotates credentials with an ad-hoc command per server -
`server.Execute("AUTH", user, password)` - which only ever reaches the interactive connection. The library now
recognises an ad-hoc `AUTH` issued against an `IServer` and automatically shadows it onto that server's
dedicated subscription connection wherever `ReauthenticateAsync` would have re-authenticated it in place
(RESP3, or RESP2 without active subscriptions), so such callers get the subscription-connection refresh without
code changes.

A few things to be aware of:

- The shadow is best-effort: the caller's result reflects only their own command. If the shadow fails, a warning
  is logged (event id 141) via `ConfigurationOptions.LoggerFactory`, and the subscription connection will
  authenticate with the configured credentials when it next reconnects.
- The RESP2 subscriber-mode gap above still applies; `ReauthenticateAsync` with `AllowReconnect` remains the
  complete answer.
- *Every* ad-hoc `AUTH` against an `IServer` is shadowed, including one used to switch to a different user; the
  subscription connection then also runs as that user until it next reconnects (when it reverts to the
  configured credentials).

## Client certificates

If the server is configured to require a client certificate, this can be supplied in multiple ways.
If you have a local public / private key pair (such as `MyUser2.crt` and `MyUser2.key`), the
`options.SetUserPemCertificate(...)` method can be used:

``` csharp
options.SetUserPemCertificate(
    userCertificatePath: userCrtPath,
    userKeyPath: userKeyPath
);
```

If you have a single `pfx` file that contains the public / private pair, the `options.SetUserPfxCertificate(...)`
method can be used:

``` csharp
options.SetUserPfxCertificate(
    userCertificatePath: userCrtPath,
    password: filePassword // optional
);
```

Alternatively, in advanced scenarios: to provide your own custom client-certificate lookup, the `options.CertificateSelection` callback
can be used; this uses the normal
[`LocalCertificateSelectionCallback`](https://learn.microsoft.com/dotnet/api/system.net.security.remotecertificatevalidationcallback)
API.

If you rotate client certificates and need to know whether a particular certificate worked (for example, to fall back to a
known-good certificate), subscribe to `options.ConnectionAttemptCompleted` *before* connecting. It is raised once for every
physical connection attempt, including every failed reconnect (unlike `ConnectionFailed`, which is raised once until the
connection is restored), and identifies the client certificate used for that attempt by subject, issuer and thumbprint:

``` csharp
options.ConnectionAttemptCompleted += (sender, e) =>
{
    if (e.ClientCertificateThumbprintSha256 is not { } thumbprint) return; // no client certificate involved

    if (e.IsSuccess) RecordSuccess(thumbprint, e.SequenceNumber);
    else if (IsLikelyClientCertificateRejection(e)) RecordSuspectedRejection(thumbprint, e.SequenceNumber);
    // anything else (socket connect, server certificate, a wrong password, ...) says nothing about the client certificate
};

static bool IsLikelyClientCertificateRejection(ConnectionAttemptCompletedEventArgs e)
    => !e.IsSuccess
    && e.ServerCertificateAccepted == true // the server certificate was fine...
    && ((e.Stage == ConnectionAttemptStage.Tls && e.FailureType == ConnectionFailureType.AuthenticationFailure) // TLS 1.2
        || (e.Stage == ConnectionAttemptStage.Handshake // TLS 1.3
            && e.FailureType is ConnectionFailureType.SocketClosed or ConnectionFailureType.SocketFailure));
```

`e.Stage` says how far the attempt got: `Connect`, `Tunnel`, `Tls`, `Handshake`, or `Established` on success. Telling a rejected
client certificate apart from other failures needs both the stage and the failure type:

- With TLS 1.2, the server rejects the certificate during the TLS handshake: `Tls` + `AuthenticationFailure`.
- With TLS 1.3, the client's TLS handshake completes *before* the server rejects the certificate, so the rejection surfaces
  during the Redis handshake that follows. How it surfaces depends on the platform's TLS stack: as the server hanging up,
  `Handshake` + `SocketClosed` (seen on Linux), or as a failed read, `Handshake` + `SocketFailure`, whose exception describes
  the server's TLS alert (seen on Windows).
- A wrong password or ACL problem is the server *replying* with an error during the Redis handshake: `Handshake` +
  `AuthenticationFailure`. That says nothing about the certificate, and must not count against it.
- An attempt that the library abandons itself, for example to retry the initial connect, reports `ConnectionDisposed` at
  whatever stage it had reached. That also says nothing about the certificate.

Treat the classification as a lower bound: if the library abandons an attempt at the same moment the server rejects the
certificate, the attempt is reported as abandoned, and the rejection is not seen.

Even so, `SocketClosed` and `SocketFailure` are weak signals: server restarts, connection resets, `maxclients` and network
interruptions look the same. If you act on it, for example by falling back to an older certificate:

- **require corroboration**, such as several consecutive suspected rejections of the same certificate, rather than reacting to
  one;
- **keep retrying the primary certificate** periodically, so that a fallback is never permanent;
- **check the fallback certificate's expiry** before using it, and consider whether falling back is acceptable at all: certificates
  are often rotated because the old one is expiring or compromised;
- **don't assume ordering**: handlers run on worker threads, so outcomes can arrive out of order, concurrently, or after the next
  attempt has already selected its certificate. Use `e.SequenceNumber` (or `e.CompletedTimeUtc`) to order them.

The same event also describes the server side of TLS: `e.TlsHostName` is the host name sent as SNI (which can differ from
`e.EndPoint`), and `e.ServerCertificatePolicyErrors`, `e.ServerCertificateChainStatus` and `e.ServerCertificateAccepted` report
what the platform found when validating the server certificate, and what was decided.

Two cautions: the SHA-1 `e.ClientCertificateThumbprint` identifies a certificate but is not a basis for trust decisions (prefer
`e.ClientCertificateThumbprintSha256`), and certificate subjects can contain tenant or personal identifiers, so consider that
before logging them.

## User certificates with implicit user authentication

Historically, the client certificate only provided access to the server, but as the `default` user. From 8.6,
the server can be configured to use client certificates to provide user identity. This replaces the
usage of passwords, and requires:

- An 8.6+ server, configured to use TLS with client certificates mapped - typically using the `CN` of the certificate as the user.
- A matching `ACL` user account configured on the server, that is enabled (`on`) - i.e. the `ACL LIST` command should
  display something like `user MyUser2 on sanitize-payload ~* &* +@all` (the details will vary depending on the user permissions).
- At the client: access to the client certificate pair.

For example:

``` csharp
string certRoot = // some path to a folder with ca.crt, MyUser2.crt and MyUser2.key

var options = ConfigurationOptions.Parse("myserver:6380");
options.SetUserPemCertificate(// automatically enables TLS
    userCertificatePath: Path.Combine(certRoot, "MyUser2.crt"),
    userKeyPath: Path.Combine(certRoot, "MyUser2.key"));
options.TrustIssuer(Path.Combine(certRoot, "ca.crt"));
await using var conn = await ConnectionMultiplexer.ConnectAsync(options);

// prove we are connected as MyUser2
var user = (string?)await conn.GetDatabase().ExecuteAsync("acl", "whoami");
Console.WriteLine(user); // writes "MyUser2"
```

## More info

For more information:

- [Redis Security](https://redis.io/docs/latest/operate/oss_and_stack/management/security/)
  - [ACL](https://redis.io/docs/latest/operate/oss_and_stack/management/security/acl/)
  - [TLS](https://redis.io/docs/latest/operate/oss_and_stack/management/security/encryption/)
