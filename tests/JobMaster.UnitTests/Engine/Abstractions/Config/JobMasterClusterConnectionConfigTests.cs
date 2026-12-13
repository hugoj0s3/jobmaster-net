using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Utils;

namespace JobMaster.UnitTests.Engine.Abstractions.Config;

/// <summary>
/// Covers the reserved "master fallback" agent connection: it should lazily resolve to a
/// config reusing the cluster's own connection string/repository type, the same way the
/// standalone connection already does.
/// </summary>
public class JobMasterClusterConnectionConfigTests
{
    private static JobMasterClusterConnectionConfig CreateConfig()
    {
        var clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
        return JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn");
    }

    [Fact]
    public void TryGetAgentConnectionConfig_ForMasterFallbackName_LazilyCreatesConfigReusingClusterConnection()
    {
        var config = CreateConfig();

        var fallbackConfig = config.TryGetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);

        fallbackConfig.Should().NotBeNull();
        fallbackConfig!.TransportConfig.ConnectionString.Should().Be(config.ConnectionString);
        fallbackConfig.RepoType.Should().Be(config.RepoType);
        fallbackConfig.Id.Should().Be($"{config.ClusterId}:{JobMasterConstants.MasterFallbackAgentConnName}");
    }

    [Fact]
    public void TryGetAgentConnectionConfig_ForMasterFallbackName_CalledTwice_ReturnsSameRegisteredConfig()
    {
        var config = CreateConfig();

        var first = config.TryGetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);
        var second = config.TryGetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);

        second.Should().BeSameAs(first);
        config.GetAllAgentConnectionConfigs().Should().ContainSingle(c => c.Id == first!.Id);
    }

    [Fact]
    public void GetAgentConnectionConfig_ForMasterFallbackName_ResolvesWithoutExplicitRegistration()
    {
        var config = CreateConfig();

        var fallbackConfig = config.GetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);

        fallbackConfig.Should().NotBeNull();
    }

    // ── IsPriorityDisabled / SetDisabledPriorities ────────────────────────────

    [Fact]
    public void IsPriorityDisabled_WhenNothingSet_ReturnsFalseForAllPriorities()
    {
        var config = CreateConfig();

        foreach (JobPriority p in Enum.GetValues(typeof(JobPriority)))
            config.IsPriorityDisabled(p).Should().BeFalse($"{p} should not be disabled by default");
    }

    [Theory]
    [InlineData(JobPriority.VeryLow)]
    [InlineData(JobPriority.Low)]
    [InlineData(JobPriority.High)]
    [InlineData(JobPriority.Critical)]
    public void IsPriorityDisabled_AfterSetDisabledPriorities_ReturnsTrueForDisabledPriority(JobPriority priority)
    {
        var config = CreateConfig();
        config.SetDisabledPriorities(new HashSet<JobPriority> { priority });

        config.IsPriorityDisabled(priority).Should().BeTrue();
    }

    [Fact]
    public void IsPriorityDisabled_AfterSetDisabledPriorities_ReturnsFalseForNonDisabledPriority()
    {
        var config = CreateConfig();
        config.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.VeryLow });

        config.IsPriorityDisabled(JobPriority.High).Should().BeFalse();
        config.IsPriorityDisabled(JobPriority.Critical).Should().BeFalse();
        config.IsPriorityDisabled(JobPriority.Medium).Should().BeFalse();
    }

    [Fact]
    public void IsPriorityDisabled_SetDisabledPriorities_IsAdditive()
    {
        var config = CreateConfig();
        config.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.VeryLow });
        config.SetDisabledPriorities(new HashSet<JobPriority> { JobPriority.Critical });

        config.IsPriorityDisabled(JobPriority.VeryLow).Should().BeTrue();
        config.IsPriorityDisabled(JobPriority.Critical).Should().BeTrue();
    }
}
