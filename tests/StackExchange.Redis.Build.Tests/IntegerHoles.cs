using System;
using System.IO;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace StackExchange.Redis.Build.Tests;

/// <summary>
/// An integer hole in a request - <c>$"{cmd}{key}{5}"</c> - must compile on every language version a caller might use,
/// not only the one the library is built with.
/// </summary>
/// <remarks>
/// <para>
/// An <c>int</c> converts implicitly to both <c>long?</c> and <c>float</c>, and neither is the better target, so without
/// an exact overload the call is CS0121. <c>[OverloadResolutionPriority]</c> settles that, but only from C# 13: C# 12 and
/// earlier ignore it, and C# 12 is the default on .NET 8. So this compiles the same call site at each version, against
/// the real library.
/// </para>
/// <para>
/// Compiled here rather than in a project with a lower <c>LangVersion</c>, because a project that fails to compile
/// fails the whole build with no hint of which hole did it; this names the type and the version.
/// </para>
/// </remarks>
public class IntegerHoles
{
    private static readonly MetadataReference[] References = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
        .Split(Path.PathSeparator)
        .Select(path => MetadataReference.CreateFromFile(path))
        .Append(MetadataReference.CreateFromFile(typeof(ConnectionMultiplexer).Assembly.Location))
        .ToArray();

    public static TheoryData<string, LanguageVersion> Holes()
    {
        var data = new TheoryData<string, LanguageVersion>();
        foreach (var version in new[] { LanguageVersion.CSharp10, LanguageVersion.CSharp11, LanguageVersion.CSharp12, LanguageVersion.CSharp13, LanguageVersion.Latest })
        {
            // "literal" is $"{5}" - an int, but the case people actually write, so it is named on its own
            foreach (var type in new[] { "literal", "int", "long", "short", "byte", "sbyte", "ushort", "uint", "int?", "long?", "short?", "uint?" })
            {
                data.Add(type, version);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Holes))]
    public void AnIntegerHoleCompiles(string type, LanguageVersion version)
    {
        var source = $$"""
            using StackExchange.Redis;
            using StackExchange.Redis.Protocol;

            class C
            {
                private static readonly RespCommand Set = "SET".Command(preform: true);

                int M(RespContext ctx, RedisKey key, {{(type == "literal" ? "int" : type)}} value)
                {
                    using var frame = ctx.Render($"{Set}{key}{{{(type == "literal" ? "5" : "value")}}}");
                    return frame.ArgCount;
                }
            }
            """;

        var compilation = CSharpCompilation.Create(
            "Probe",
            [CSharpSyntaxTree.ParseText(source, new CSharpParseOptions(version), cancellationToken: TestContext.Current.CancellationToken)],
            References,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, specificDiagnosticOptions: [new("SER101", ReportDiagnostic.Suppress)]));

        var errors = compilation.GetDiagnostics(TestContext.Current.CancellationToken).Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        Assert.True(errors.Length == 0, string.Join(Environment.NewLine, errors.Select(e => e.ToString())));
    }
}
