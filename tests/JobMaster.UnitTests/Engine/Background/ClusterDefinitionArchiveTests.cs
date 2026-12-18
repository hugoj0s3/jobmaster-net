using FluentAssertions;
using JobMaster.Engine.Abstractions.Ioc.Definitions;

namespace JobMaster.UnitTests.Engine.Background;

public class ClusterDefinitionArchiveTests
{
    [Fact]
    public void SetAsArchived_WithTarget_SetsArchivedAndTarget()
    {
        var definition = new ClusterDefinition();
        definition.SetAsArchived("c2");

        definition.ClusterMode.Should().Be(ClusterMode.Archived);
        definition.TargetActiveClusterId.Should().Be("c2");
    }

    [Fact]
    public void SetAsArchived_WithoutTarget_ClearsEarlierMigrateToTarget()
    {
        var definition = new ClusterDefinition();
        definition.MigrateTo("c2");
        definition.SetAsArchived(null);

        definition.ClusterMode.Should().Be(ClusterMode.Archived);
        definition.TargetActiveClusterId.Should().BeNull();
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ClusterMode.Archived)]
    public void MigrateTo_AlwaysSwitchesToMigrating(ClusterMode? mode)
    {
        var definition = new ClusterDefinition { ClusterMode = mode };
        definition.MigrateTo("c2");

        definition.ClusterMode.Should().Be(ClusterMode.Migrating);
    }
}
