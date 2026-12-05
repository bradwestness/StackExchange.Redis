using System.Net;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// TLS target-host selection for SNI and certificate validation.
/// </summary>
public class TlsHostNameUnitTests
{
    [Fact]
    public void ExplicitSslHostOverridesDnsEndPoint()
    {
        var endpoint = new DnsEndPoint("host-2.redis.example.com", 443);
        var options = new ConfigurationOptions { SslHost = "host-1.redis.example.com" };
        Assert.Equal("host-1.redis.example.com", options.ResolveTlsHostName(endpoint));
    }

    [Fact]
    public void DiscoveredDnsEndPointUsesItsOwnHostInsteadOfInferredHost()
    {
        var options = new ConfigurationOptions
        {
            EndPoints = { "host-1.redis.example.com:443" },
        };

        Assert.Equal("host-1.redis.example.com", options.SslHost); // inferred: what the getter reports
        Assert.Equal("host-1.redis.example.com", options.ResolveTlsHostName(new DnsEndPoint("host-1.redis.example.com", 443)));
        Assert.Equal("host-2.redis.example.com", options.ResolveTlsHostName(new DnsEndPoint("host-2.redis.example.com", 443)));
    }

    /// <summary>
    /// #3420: from 3.3.1 to 3.5.x the getter reported only an explicit value, so code that read it to recognize (say) Azure
    /// silently saw <see langword="null"/>.
    /// </summary>
    [Theory]
    [InlineData("example.westus2.redis.azure.net:10000,ssl=true", "example.westus2.redis.azure.net")]
    [InlineData("mycache.redis.cache.windows.net:6380,ssl=true", "mycache.redis.cache.windows.net")]
    [InlineData("localhost:6379", "localhost")]
    [InlineData("a.example.com:6379,b.example.com:6379", null)] // no common host: nothing to infer
    [InlineData("10.0.0.1:6379", null)] // nor from an address
    [InlineData("example.westus2.redis.azure.net:10000,ssl=true,sslHost=explicit.example.com", "explicit.example.com")]
    public void SslHostGetterReportsInferredHost(string configuration, string? expected)
    {
        var options = ConfigurationOptions.Parse(configuration);
        Assert.Equal(expected, options.SslHost);
        Assert.Equal(expected, new Configuration.TlsOptions(options).SslHost);
    }

    [Fact]
    public void InferredHostDoesNotBecomeExplicit()
    {
        // the getter's inferred value is a report, not configuration: cloning or round-tripping through ToString must not
        // pin it, or a discovered node advertised by name would lose its own SNI name
        var options = ConfigurationOptions.Parse("host-1.redis.example.com:443,ssl=true");
        var discovered = new DnsEndPoint("host-2.redis.example.com", 443);
        Assert.DoesNotContain("sslHost", options.ToString());
        foreach (var copy in new[] { options.Clone(), ConfigurationOptions.Parse(options.ToString()) })
        {
            Assert.Equal("host-1.redis.example.com", copy.SslHost);
            Assert.Equal("host-2.redis.example.com", copy.ResolveTlsHostName(discovered));
        }
    }

    [Fact]
    public void ProviderInferredHostAppliesToConfiguredDnsEndPoints()
    {
        // a provider that maps the configured names to the certificate's name (the "internal certificate shenanigans" that
        // GetSslHostFromEndpoints exists for) applies to the configured endpoints, as it did before 3.3.1; a node
        // discovered by name still presents its own name
        var options = new ConfigurationOptions
        {
            EndPoints = { "redis.internal:6380" },
            Defaults = new CertificateNameProvider(),
        };
        Assert.Equal("cert.example.com", options.SslHost);
        Assert.Equal("cert.example.com", options.ResolveTlsHostName(options.EndPoints[0]));
        Assert.Equal("cert.example.com", options.ResolveTlsHostName(new DnsEndPoint("redis.internal", 6380))); // equal, not the same instance
        Assert.Equal("cert.example.com", options.ResolveTlsHostName(new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6380)));
        Assert.Equal("node-1.internal", options.ResolveTlsHostName(new DnsEndPoint("node-1.internal", 6380)));

        options.SslHost = "explicit.example.com"; // explicit still beats everything
        Assert.Equal("explicit.example.com", options.ResolveTlsHostName(options.EndPoints[0]));
        Assert.Equal("explicit.example.com", options.ResolveTlsHostName(new DnsEndPoint("node-1.internal", 6380)));
    }

    private sealed class CertificateNameProvider : Configuration.DefaultOptionsProvider
    {
        public override string? GetSslHostFromEndpoints(EndPointCollection endPoints) => "cert.example.com";
    }

    [Fact]
    public void IpEndPointPrefersExplicitSslHost()
    {
        var endpoint = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
        var options = new ConfigurationOptions
        {
            EndPoints = { "host-1.redis.example.com:443" },
            SslHost = "mycache.redis.example.com",
        };
        Assert.Equal("mycache.redis.example.com", options.ResolveTlsHostName(endpoint));
    }

    [Fact]
    public void IpEndPointUsesInferredHost()
    {
        var options = new ConfigurationOptions
        {
            EndPoints = { "host-1.redis.example.com:443" },
        };
        Assert.Equal("host-1.redis.example.com", options.ResolveTlsHostName(new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379)));
    }

    [Fact]
    public void IpEndPointFallsBackToAddressWhenHostsAreMissing()
    {
        var endpoint = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
        Assert.Equal("10.0.0.1", new ConfigurationOptions().ResolveTlsHostName(endpoint));
    }

    [Fact]
    public void TlsOptionsResolveHostHonorsExplicitOverride()
    {
        var options = new ConfigurationOptions
        {
            EndPoints = { "host-1.redis.example.com:443" },
            Ssl = true,
            SslHost = "override.redis.example.com",
        };
        var tls = new Configuration.TlsOptions(options);

        Assert.Equal("override.redis.example.com", tls.ResolveHost(new DnsEndPoint("host-2.redis.example.com", 443)));
        Assert.Equal("override.redis.example.com", tls.ResolveHost(new IPEndPoint(IPAddress.Parse("10.0.0.1"), 443)));
    }

    [Fact]
    public void TlsOptionsResolveHostUsesEndpointBeforeInferredHost()
    {
        var options = new ConfigurationOptions
        {
            EndPoints = { "host-1.redis.example.com:443" },
            Ssl = true,
        };
        var tls = new Configuration.TlsOptions(options);

        Assert.Equal("host-2.redis.example.com", tls.ResolveHost(new DnsEndPoint("host-2.redis.example.com", 443)));
        Assert.Equal("host-1.redis.example.com", tls.ResolveHost(new IPEndPoint(IPAddress.Parse("10.0.0.1"), 443)));
    }
}
