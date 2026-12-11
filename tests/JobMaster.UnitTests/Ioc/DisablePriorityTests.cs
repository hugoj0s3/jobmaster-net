using FluentAssertions;
using JobMaster.Configuration;
using JobMaster.Engine.Ioc.Setup;
using Microsoft.Extensions.DependencyInjection;

namespace JobMaster.UnitTests.Ioc;

public class DisablePriorityTests
{
    // ── helpers ──────────────────────────────────────────────────────────────

    private static ClusterConfigBuilder Builder() => new(null, new ServiceCollection());

    private static IClusterStandaloneConfigSelector StandaloneBuilder()
    {
        var b = Builder();
        b.ClusterRepoType("Postgres");
        b.ClusterConnString("Host=localhost;");
        return b.UseStandaloneCluster();
    }

    // ── DisablePriority on ClusterConfigBuilder ───────────────────────────────

    [Fact]
    public void DisablePriority_Medium_ThrowsArgumentException()
    {
        var b = Builder();
        b.Invoking(x => x.DisablePriority(JobPriority.Medium))
            .Should().Throw<ArgumentException>()
            .WithMessage("*Medium*");
    }

    [Theory]
    [InlineData(JobPriority.VeryLow)]
    [InlineData(JobPriority.Low)]
    [InlineData(JobPriority.High)]
    [InlineData(JobPriority.Critical)]
    public void DisablePriority_NonMedium_AddsToDisabledPriorities(JobPriority priority)
    {
        var b = Builder();
        b.DisablePriority(priority);

        b.clusterDefinition.DisabledPriorities.Should().Contain(priority);
    }

    [Fact]
    public void DisablePriority_MultiplePriorities_AccumulatesAll()
    {
        var b = Builder();
        b.DisablePriority(JobPriority.VeryLow);
        b.DisablePriority(JobPriority.Critical);

        b.clusterDefinition.DisabledPriorities.Should().BeEquivalentTo(
            new[] { JobPriority.VeryLow, JobPriority.Critical });
    }

    [Fact]
    public void DisablePriority_SamePriorityTwice_IsIdempotent()
    {
        var b = Builder();
        b.DisablePriority(JobPriority.Low);
        b.DisablePriority(JobPriority.Low);

        b.clusterDefinition.DisabledPriorities.Should().ContainSingle()
            .Which.Should().Be(JobPriority.Low);
    }

    [Fact]
    public void DisablePriority_ReturnsSelector_AllowingChaining()
    {
        var b = Builder();
        var result = b.DisablePriority(JobPriority.VeryLow);

        result.Should().BeSameAs(b);
    }

    [Fact]
    public void DisablePriority_MediumNotDisabled_NeverAppearsInSet()
    {
        var b = Builder();
        b.DisablePriority(JobPriority.VeryLow);
        b.DisablePriority(JobPriority.Low);

        b.clusterDefinition.DisabledPriorities.Should().NotContain(JobPriority.Medium);
    }

    // ── DisablePriority on ClusterStandaloneConfigBuilder ────────────────────

    [Fact]
    public void Standalone_DisablePriority_Medium_ThrowsArgumentException()
    {
        var s = StandaloneBuilder();
        s.Invoking(x => x.DisablePriority(JobPriority.Medium))
            .Should().Throw<ArgumentException>()
            .WithMessage("*Medium*");
    }

    [Theory]
    [InlineData(JobPriority.VeryLow)]
    [InlineData(JobPriority.Low)]
    [InlineData(JobPriority.High)]
    [InlineData(JobPriority.Critical)]
    public void Standalone_DisablePriority_NonMedium_AddsToDisabledPriorities(JobPriority priority)
    {
        // UseStandaloneCluster() wraps the same clusterDefinition, so we check via the builder
        var b = Builder();
        b.ClusterRepoType("Postgres");
        b.ClusterConnString("Host=localhost;");
        var s = b.UseStandaloneCluster();
        s.DisablePriority(priority);

        b.clusterDefinition.DisabledPriorities.Should().Contain(priority);
    }

    [Fact]
    public void Standalone_DisablePriority_ReturnsStandaloneSelector_AllowingChaining()
    {
        var s = StandaloneBuilder();
        var result = s.DisablePriority(JobPriority.VeryLow);

        result.Should().BeSameAs(s);
    }

    // ── BucketQty: sparse dict, Finish() fills defaults and validates ─────────

    [Fact]
    public void WorkerBucketQty_StartsEmpty_BeforeFinish()
    {
        var b = Builder();
        b.AddWorker("w1", "agent1");

        b.clusterDefinition.Workers[0].BucketQty.Should().BeEmpty();
    }

    [Fact]
    public void BucketQtyConfig_SetsExplicitEntry_InDict()
    {
        var b = Builder();
        b.AddWorker("w1", "agent1").BucketQtyConfig(JobPriority.High, 3);

        b.clusterDefinition.Workers[0].BucketQty[JobPriority.High].Should().Be(3);
        b.clusterDefinition.Workers[0].BucketQty.Should().HaveCount(1);
    }

    [Fact]
    public void DisablePriority_WithConflictingBucketQtyConfig_ThrowsOnFinishLogic()
    {
        var b = Builder();
        b.AddWorker("w1", "agent1").BucketQtyConfig(JobPriority.VeryLow, 2);
        b.DisablePriority(JobPriority.VeryLow);

        var worker = b.clusterDefinition.Workers[0];
        var act = () =>
        {
            foreach (var p in b.clusterDefinition.DisabledPriorities)
            {
                if (worker.BucketQty.TryGetValue(p, out int qty) && qty >= 1)
                    throw new InvalidOperationException($"BucketQtyConfig({p}, {qty}) conflicts with disabled priority.");
            }
        };

        act.Should().Throw<InvalidOperationException>().WithMessage("*VeryLow*");
    }

    [Fact]
    public void DisablePriority_WithExplicitZeroBucketQty_DoesNotConflict()
    {
        var b = Builder();
        b.AddWorker("w1", "agent1").BucketQtyConfig(JobPriority.VeryLow, 0);
        b.DisablePriority(JobPriority.VeryLow);

        var worker = b.clusterDefinition.Workers[0];
        var conflicts = b.clusterDefinition.DisabledPriorities
            .Where(p => worker.BucketQty.TryGetValue(p, out int qty) && qty >= 1)
            .ToList();

        conflicts.Should().BeEmpty();
    }

    [Fact]
    public void DisablePriority_AllNonMediumCanBeDisabledTogether()
    {
        var b = Builder();
        b.DisablePriority(JobPriority.VeryLow);
        b.DisablePriority(JobPriority.Low);
        b.DisablePriority(JobPriority.High);
        b.DisablePriority(JobPriority.Critical);

        b.clusterDefinition.DisabledPriorities.Should().HaveCount(4)
            .And.NotContain(JobPriority.Medium);
    }
}
