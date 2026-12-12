using FluentAssertions;
using JobMaster.Engine.Models;
using JobMaster.Sdk;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Engine.Contracts;

public class ClusterConfigurationMapperTests
{
    [Fact]
    public void ToRecord_ThenToModel_KeepsEveryField()
    {
        var additional = new JobMasterConfigDictionary();
        additional.SetValue(new JobMasterNamespaceUniqueKey("test", "6f2c1c3e-0d7a-4c55-9a8e-2b1f4b7d9e10"), "key", "value");
        var model = new ClusterConfigurationModel("c1")
        {
            DefaultJobTimeout = TimeSpan.FromMinutes(7),
            TransientThreshold = TimeSpan.FromSeconds(42),
            DefaultMaxOfRetryCount = 9,
            RetryDelays = new List<TimeSpan> { TimeSpan.FromSeconds(5), TimeSpan.FromMinutes(1) },
            RetryInterceptor = "MyApp.Interceptor",
            ClusterMode = ClusterMode.Archived,
            MaxMessageByteSize = 2048,
            IanaTimeZoneId = "America/Sao_Paulo",
            DataRetentionTtl = TimeSpan.FromDays(3),
            TargetArchivedClusterId = "archive",
            TargetActiveClusterId = "active",
            IsStandalone = true,
            AdditionalConfig = additional,
        };

        var record = ClusterConfigurationMapper.ToRecord(model);

        record.ClusterId.Should().Be("c1");
        record.ClusterMode.Should().Be(ClusterConfigurationRecordMode.Archived);
        record.RetryDelays.Should().Equal(TimeSpan.FromSeconds(5), TimeSpan.FromMinutes(1));

        var back = ClusterConfigurationMapper.ToModel(record);

        back.Should().BeEquivalentTo(model);
    }

    [Fact]
    public void Default_HasTheEngineDefaults()
    {
        var record = ClusterConfigurationMapper.Default("c1");

        record.Should().BeEquivalentTo(ClusterConfigurationMapper.ToRecord(new ClusterConfigurationModel("c1")));
        record.ClusterMode.Should().Be(JobMasterDefaults.DefaultClusterMode.ToRecord());
    }
}
