using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Background;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Engine.Ioc.Setup;
using JobMaster.SqlBase;

namespace JobMaster.UnitTests.Ioc;

public class SqlAutoProvisionSelectionTests
{
    // Each test uses its own repo type, so clusters registered by other tests in the global config list are never selected.
    private readonly string repoType = $"sql-test-{Guid.NewGuid():N}";
    private const string OtherRepoType = "other-repo-type";

    [Fact]
    public void DisableAutoProvisionSqlSchema_Standalone_SetsFlag()
    {
        var clusterDefinition = new ClusterDefinition();
        var standalone = new ClusterStandaloneConfigBuilder(clusterDefinition);

        standalone.DisableAutoProvisionSqlSchema();

        clusterDefinition.AdditionalConnConfig!
            .TryGetValue<bool>(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.DisableAutoProvisionSchemaKey)
            .Should().BeTrue();
    }

    [Fact]
    public void GetClustersToProvision_OptedOutCluster_SkipsOnlyThatCluster()
    {
        var enabledA = NewCluster(repoType);
        var optedOut = NewCluster(repoType, disableAutoProvision: true);
        var enabledB = NewCluster(repoType);
        NewCluster(OtherRepoType);

        var selected = new TestSqlRuntimeSetup(repoType).GetClustersToProvision(ProviderRuntimeContext.Create(null!));

        selected.Select(c => c.Config.ClusterId).Should().BeEquivalentTo(enabledA.ClusterId, enabledB.ClusterId);
        selected.Select(c => c.Config).Should().NotContain(optedOut);
    }

    [Fact]
    public void GetAgentConfigsToProvision_OptedOutCluster_SkipsOnlyThatClustersAgents()
    {
        var enabled = NewCluster(repoType);
        enabled.AddAgentConnectionString("single", "conn-single", repoType);
        enabled.AddHybridAgentConnectionConfig("hybrid", "conn-transport", repoType, null, "conn-execution", OtherRepoType, null);

        var optedOut = NewCluster(repoType, disableAutoProvision: true);
        optedOut.AddAgentConnectionString("single", "conn-opted-out", repoType);

        var selected = new TestSqlRuntimeSetup(repoType).GetAgentConfigsToProvision(ProviderRuntimeContext.Create(null!));

        // The hybrid's execution leg is on another provider, so only its transport leg is selected.
        selected.Select(x => x.AgentConfig.ConnectionString).Should().BeEquivalentTo("conn-single", "conn-transport");
        selected.Should().OnlyContain(x => ReferenceEquals(x.Cluster.Config, enabled));
    }

    private static JobMasterClusterConnectionConfig NewCluster(string repositoryTypeId, bool disableAutoProvision = false)
    {
        var cluster = JobMasterClusterConnectionConfig.Create($"prov-{Guid.NewGuid():N}", repositoryTypeId, "conn-master");
        if (disableAutoProvision)
        {
            cluster.AdditionalConnConfig.SetValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.DisableAutoProvisionSchemaKey, true);
        }

        return cluster;
    }

    private sealed class TestSqlRuntimeSetup : SqlJobMasterRuntimeSetup
    {
        public TestSqlRuntimeSetup(string repositoryTypeId)
        {
            RepoType = repositoryTypeId;
        }

        public override string RepoType { get; }
    }
}
