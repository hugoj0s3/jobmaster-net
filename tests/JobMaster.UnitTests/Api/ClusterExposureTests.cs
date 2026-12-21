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
    public void ByDefault_EveryClusterIsExposed()
    {
        new JobMasterApiOptions().IsClusterExposed("any").Should().BeTrue();
    }

    [Fact]
    public void ExposeClusters_ExposesOnlyTheListedOnes_IgnoringCase_AndAccumulates()
    {
        var options = new JobMasterApiOptions();
        options.ExposeClusters("cluster-a");
        options.ExposeClusters("cluster-b");

        options.IsClusterExposed("CLUSTER-A").Should().BeTrue();
        options.IsClusterExposed("cluster-b").Should().BeTrue();
        options.IsClusterExposed("cluster-c").Should().BeFalse();
    }

    [Fact]
    public void HideClusters_HidesOnlyTheListedOnes_IgnoringCase_AndAccumulates()
    {
        var options = new JobMasterApiOptions();
        options.HideClusters("cluster-a");
        options.HideClusters("cluster-b");

        options.IsClusterExposed("Cluster-A").Should().BeFalse();
        options.IsClusterExposed("cluster-b").Should().BeFalse();
        options.IsClusterExposed("cluster-c").Should().BeTrue();
    }

    [Fact]
    public void CallingBoth_Throws()
    {
        var exposeThenHide = new JobMasterApiOptions();
        exposeThenHide.ExposeClusters("cluster-a");
        var hideThenExpose = new JobMasterApiOptions();
        hideThenExpose.HideClusters("cluster-a");

        exposeThenHide.Invoking(o => o.HideClusters("cluster-b")).Should().Throw<InvalidOperationException>();
        hideThenExpose.Invoking(o => o.ExposeClusters("cluster-b")).Should().Throw<InvalidOperationException>();
    }

    public static TheoryData<string[]> InvalidIds => new()
    {
        Array.Empty<string>(),
        new[] { "cluster-a", "" },
        new[] { " " },
    };

    [Theory]
    [MemberData(nameof(InvalidIds))]
    public void NoIdOrAnEmptyOne_Throws(string[] clusterIds)
    {
        var options = new JobMasterApiOptions();

        options.Invoking(o => o.ExposeClusters(clusterIds)).Should().Throw<ArgumentException>();
        options.Invoking(o => o.HideClusters(clusterIds)).Should().Throw<ArgumentException>();
        options.Invoking(o => o.HideClusters(null!)).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void ApiClusters_TreatsAHiddenClusterAsUnknown()
    {
        var reader = Mock.Of<IJobMasterLogReader>();
        var appClusters = AppClusters(defaultClusterId: "hidden", "visible", "hidden");
        appClusters.Setup(r => r.GetComponent<IJobMasterLogReader>(It.IsAny<string>())).Returns(reader);
        var options = new JobMasterApiOptions();
        options.HideClusters("HIDDEN");
        var clusters = new ApiClusters(appClusters.Object, Options.Create(options));

        clusters.GetAll(includeNotReady: true).Select(c => c.ClusterId).Should().Equal("visible");
        clusters.TryGet("hidden", includeNotReady: true).Should().BeNull();
        clusters.TryGet("visible", includeNotReady: true).Should().NotBeNull();
        clusters.GetComponent<IJobMasterLogReader>("hidden").Should().BeNull();
        clusters.GetComponent<IJobMasterLogReader>("visible").Should().BeSameAs(reader);
        clusters.DefaultClusterId.Should().BeNull("request logs must not go to a hidden default cluster");
    }

    [Fact]
    public void MapJobMasterApi_WithAnUnknownListedCluster_Throws()
    {
        var appClusters = AppClusters(defaultClusterId: null, "cluster-a");
        var known = new JobMasterApiOptions();
        known.ExposeClusters("Cluster-A");
        var unknown = new JobMasterApiOptions();
        unknown.HideClusters("cluster-a", "typo");

        FluentActions.Invoking(() => JobMasterApiEndpointRouteBuilderExtensions.EnsureListedClustersExist(known, appClusters.Object))
            .Should().NotThrow();
        FluentActions.Invoking(() => JobMasterApiEndpointRouteBuilderExtensions.EnsureListedClustersExist(unknown, appClusters.Object))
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
