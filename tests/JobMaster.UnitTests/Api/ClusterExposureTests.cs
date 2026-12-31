using FluentAssertions;
using JobMaster.Api;
using JobMaster.Api.AspNetCore;
using JobMaster.Api.AspNetCore.Internals;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using Microsoft.Extensions.Options;
using Moq;

namespace JobMaster.UnitTests.Api;

public class ClusterExposureTests
{
    [Fact]
    public void ByDefault_EveryClusterIsServed()
    {
        new JobMasterApiOptions().IsClusterServed("any").Should().BeTrue();
    }

    [Fact]
    public void DisableCluster_StopsServingOnlyThatCluster_IgnoringCase()
    {
        var options = new JobMasterApiOptions();
        options.DisableCluster("cluster-a");

        options.IsClusterServed("CLUSTER-A").Should().BeFalse();
        options.IsClusterServed("cluster-b").Should().BeTrue();
    }

    [Fact]
    public void DisablingAClusterWithActions_OrTheOtherWayRound_Throws()
    {
        var actionsThenDisable = new JobMasterApiOptions();
        actionsThenDisable.SetClusterActions("cluster-a", JobMasterApiActions.Jobs);
        var disableThenActions = new JobMasterApiOptions();
        disableThenActions.DisableCluster("cluster-a");

        actionsThenDisable.Invoking(o => o.DisableCluster("Cluster-A")).Should().Throw<InvalidOperationException>();
        disableThenActions.Invoking(o => o.SetClusterActions("Cluster-A", JobMasterApiActions.ReadOnly))
            .Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    public void AnEmptyClusterId_Throws(string? clusterId)
    {
        var options = new JobMasterApiOptions();

        options.Invoking(o => o.DisableCluster(clusterId!)).Should().Throw<ArgumentException>();
        options.Invoking(o => o.SetClusterActions(clusterId!, JobMasterApiActions.Jobs)).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void ApiClusters_TreatsADisabledClusterAsUnknown()
    {
        var reader = Mock.Of<IJobMasterLogReader>();
        var appClusters = AppClusters(defaultClusterId: "disabled", "served", "disabled");
        appClusters.Setup(r => r.GetComponent<IJobMasterLogReader>(It.IsAny<string>())).Returns(reader);
        var options = new JobMasterApiOptions();
        options.SetActions(JobMasterApiActions.Jobs);
        options.DisableCluster("DISABLED");
        var clusters = new ApiClusters(appClusters.Object, Options.Create(options));

        clusters.GetAll(includeNotReady: true).Select(c => c.ClusterId).Should().Equal("served");
        clusters.TryGet("disabled", includeNotReady: true).Should().BeNull();
        clusters.TryGet("served", includeNotReady: true).Should().NotBeNull();
        clusters.GetComponent<IJobMasterLogReader>("disabled").Should().BeNull();
        clusters.GetActionComponent<IJobMasterLogReader>("disabled", JobMasterApiActions.Jobs).Should().BeNull();
        clusters.GetComponent<IJobMasterLogReader>("served").Should().BeSameAs(reader);
        clusters.DefaultClusterId.Should().BeNull("request logs must not go to a disabled default cluster");
    }

    [Fact]
    public void MapJobMasterApi_WithAnUnknownListedCluster_Throws()
    {
        var appClusters = AppClusters(defaultClusterId: null, "cluster-a");
        var known = new JobMasterApiOptions();
        known.SetClusterActions("Cluster-A", JobMasterApiActions.Jobs);
        var unknownActions = new JobMasterApiOptions();
        unknownActions.SetClusterActions("typo", JobMasterApiActions.Jobs);
        var unknownDisabled = new JobMasterApiOptions();
        unknownDisabled.DisableCluster("typo");

        FluentActions.Invoking(() => JobMasterApiEndpointRouteBuilderExtensions.EnsureListedClustersExist(known, appClusters.Object))
            .Should().NotThrow();
        FluentActions.Invoking(() => JobMasterApiEndpointRouteBuilderExtensions.EnsureListedClustersExist(unknownActions, appClusters.Object))
            .Should().Throw<InvalidOperationException>().WithMessage("*typo*");
        FluentActions.Invoking(() => JobMasterApiEndpointRouteBuilderExtensions.EnsureListedClustersExist(unknownDisabled, appClusters.Object))
            .Should().Throw<InvalidOperationException>().WithMessage("*typo*");
    }

    private static Mock<IJobMasterClusters> AppClusters(string? defaultClusterId, params string[] clusterIds)
    {
        var configs = clusterIds.Select(id => Mock.Of<IClusterConnectionConfig>(c => c.ClusterId == id)).ToList();
        var appClusters = new Mock<IJobMasterClusters>();
        appClusters.Setup(r => r.GetAll(It.IsAny<bool>())).Returns(configs);
        appClusters.Setup(r => r.TryGet(It.IsAny<string>(), It.IsAny<bool>()))
            .Returns((string id, bool _) => configs.FirstOrDefault(c => string.Equals(c.ClusterId, id, StringComparison.OrdinalIgnoreCase)));
        appClusters.SetupGet(r => r.DefaultClusterId).Returns(defaultClusterId);
        return appClusters;
    }
}
