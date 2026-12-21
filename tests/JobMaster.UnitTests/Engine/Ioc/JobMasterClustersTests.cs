using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Ioc;
using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace JobMaster.UnitTests.Engine.Ioc;

public class JobMasterClustersTests
{
    private readonly JobMasterClusters clusters = new();

    [Fact]
    public void ClusterNotStarted_IsListedOnlyWithIncludeNotReady()
    {
        var clusterId = NewClusterId();
        JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn");

        clusters.TryGet(clusterId).Should().BeNull();
        clusters.TryGet(clusterId.ToUpperInvariant(), includeNotReady: true)!.ClusterId.Should().Be(clusterId);
        clusters.GetAll().Select(c => c.ClusterId).Should().NotContain(clusterId);
        clusters.GetAll(includeNotReady: true).Select(c => c.ClusterId).Should().Contain(clusterId);
    }

    [Fact]
    public void GetComponent_ResolvesFromTheStartedClusterOnly()
    {
        var clusterId = NewClusterId();
        var config = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn");
        var reader = Mock.Of<IJobMasterLogReader>();
        var clusterServices = new ServiceCollection().AddSingleton(reader).BuildServiceProvider();
        var factory = new Mock<IJobMasterClusterAwareComponentFactory>();
        factory.SetupGet(f => f.ClusterServiceProvider).Returns(clusterServices);
        JobMasterClusterAwareComponentFactories.AddFactory(clusterId, factory.Object);

        clusters.GetComponent<IJobMasterLogReader>(clusterId).Should().BeNull("the cluster isn't started yet");

        config.MarkAsReady();

        clusters.GetComponent<IJobMasterLogReader>(clusterId).Should().BeSameAs(reader);
        clusters.GetComponent<IJobMasterLogWriter>(clusterId).Should().BeNull("the cluster has no such service");
        clusters.GetComponent<IJobMasterLogReader>(NewClusterId()).Should().BeNull("there is no such cluster");
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}".Substring(0, 20);
}
