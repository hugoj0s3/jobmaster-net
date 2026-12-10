using System.Reflection;
using System.Runtime.CompilerServices;
using FluentAssertions;
using PublicApiGenerator;

namespace JobMaster.UnitTests.PublicApi;

/// <summary>
/// Snapshot of the public API of every shipped package. From 0.0.15 (beta) the public API is a contract: a failure here
/// means a contract change, which must be intended and listed in <c>ChangeLog/ChangeLog.md</c>.
/// <para>
/// On a failure, compare <c>Approved/&lt;Assembly&gt;.received.txt</c> with <c>Approved/&lt;Assembly&gt;.approved.txt</c>.
/// If the change is intended, replace the approved file with the received one and commit it.
/// </para>
/// </summary>
public class PublicApiTests
{
    public static TheoryData<string> ShippedAssemblies => new()
    {
        "JobMaster",
        "JobMaster.Api",
        "JobMaster.Dashboard",
        "JobMaster.SqlBase",
        "JobMaster.Postgres",
        "JobMaster.MySql",
        "JobMaster.SqlServer",
        "JobMaster.RavenDB",
        "JobMaster.NatsJetStream",
        "JobMaster.Cronos",
        "JobMaster.NCrontab",
    };

    /// <summary>The only namespaces <c>JobMaster</c> itself may expose (see the placement rules in the ChangeLog).</summary>
    private static readonly string[] CoreNamespaces =
    {
        "JobMaster",
        "JobMaster.Configuration",
        "JobMaster.Extensibility",
        "JobMaster.Serialization",
        "JobMaster.RecurrenceExpressions.NaturalCron",
        "JobMaster.RecurrenceExpressions.TimeSpanInterval",
    };

    [Theory]
    [MemberData(nameof(ShippedAssemblies))]
    public void PublicApi_MatchesApprovedSnapshot(string assemblyName)
    {
        var api = Normalize(Assembly.Load(assemblyName).GeneratePublicApi(new ApiGeneratorOptions
        {
            IncludeAssemblyAttributes = false,
        }));

        var approvedPath = Path.Combine(ApprovedDirectory(), $"{assemblyName}.approved.txt");
        var receivedPath = Path.Combine(ApprovedDirectory(), $"{assemblyName}.received.txt");
        var approved = File.Exists(approvedPath) ? Normalize(File.ReadAllText(approvedPath)) : null;

        if (approved == api)
        {
            File.Delete(receivedPath);
            return;
        }

        File.WriteAllText(receivedPath, api);
        approved.Should().Be(api,
            $"the public API of {assemblyName} changed. Review {receivedPath}; if the change is intended, " +
            $"replace {Path.GetFileName(approvedPath)} with it");
    }

    [Theory]
    [MemberData(nameof(ShippedAssemblies))]
    public void PublicTypes_NeverLiveInInternalNamespaces(string assemblyName)
    {
        var leaked = Assembly.Load(assemblyName).GetExportedTypes()
            .Select(t => t.FullName!)
            .Where(n => n.StartsWith("JobMaster.Sdk.", StringComparison.Ordinal)
                        || n.StartsWith("JobMaster.Engine.", StringComparison.Ordinal))
            .ToList();

        leaked.Should().BeEmpty("JobMaster.Sdk.* and JobMaster.Engine.* inside these packages are internal namespaces");
    }

    [Fact]
    public void JobMasterPublicTypes_LiveOnlyInTheAllowedNamespaces()
    {
        var outside = typeof(IJobMasterHandler).Assembly.GetExportedTypes()
            .Where(t => !CoreNamespaces.Contains(t.Namespace))
            .Select(t => t.FullName!)
            .ToList();

        outside.Should().BeEmpty(
            "JobMaster exposes only these namespaces: " + string.Join(", ", CoreNamespaces) +
            ". Place a new public type by the rules in ChangeLog 0.0.14, or extend the list on purpose");
    }

    private static string Normalize(string text) => text.Replace("\r\n", "\n").TrimEnd() + "\n";

    private static string ApprovedDirectory([CallerFilePath] string thisFile = "") =>
        Path.Combine(Path.GetDirectoryName(thisFile)!, "Approved");
}
