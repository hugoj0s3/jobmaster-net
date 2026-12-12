using FluentAssertions;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using Xunit;

namespace JobMaster.UnitTests.Engine.Models;

/// <summary>
/// The SDK mirrors the public enums (the SDK is hidden from apps, so it can't use them).
/// The engine converts between them by casting, so each pair must keep the same names with the same numbers.
/// </summary>
public class RecordEnumAlignmentTests
{
    [Theory]
    [InlineData(typeof(JobStatus), typeof(JobRecordStatus))]
    [InlineData(typeof(JobPriority), typeof(JobRecordPriority))]
    [InlineData(typeof(JobTriggerSourceType), typeof(JobRecordTriggerSourceType))]
    [InlineData(typeof(RecurringScheduleStatus), typeof(RecurringScheduleRecordStatus))]
    [InlineData(typeof(RecurringScheduleType), typeof(RecurringScheduleRecordType))]
    [InlineData(typeof(AgentWorkerMode), typeof(AgentWorkerRecordMode))]
    [InlineData(typeof(ClusterMode), typeof(ClusterConfigurationRecordMode))]
    [InlineData(typeof(BucketStatus), typeof(BucketRecordStatus))]
    [InlineData(typeof(BucketType), typeof(BucketRecordType))]
    public void PublicAndRecordEnums_HaveSameNamesAndNumbers(Type publicEnum, Type recordEnum)
    {
        NamesAndNumbers(recordEnum).Should().BeEquivalentTo(NamesAndNumbers(publicEnum),
            $"{recordEnum.Name} mirrors {publicEnum.Name}: add, remove or renumber members in both");
    }

    [Fact]
    public void JobStatus_ConvertsBothWays()
    {
        foreach (var status in Enum.GetValues(typeof(JobStatus)).Cast<JobStatus>())
        {
            status.ToRecord().ToString().Should().Be(status.ToString());
            status.ToRecord().ToPublic().Should().Be(status);
        }
    }

    [Fact]
    public void JobPriority_ConvertsBothWays()
    {
        foreach (var priority in Enum.GetValues(typeof(JobPriority)).Cast<JobPriority>())
        {
            priority.ToRecord().ToString().Should().Be(priority.ToString());
            priority.ToRecord().ToPublic().Should().Be(priority);
        }
    }

    [Fact]
    public void JobTriggerSourceType_ConvertsBothWays()
    {
        foreach (var type in Enum.GetValues(typeof(JobTriggerSourceType)).Cast<JobTriggerSourceType>())
        {
            type.ToRecord().ToString().Should().Be(type.ToString());
            type.ToRecord().ToPublic().Should().Be(type);
        }
    }

    [Fact]
    public void RecurringScheduleStatus_ConvertsBothWays()
    {
        foreach (var status in Enum.GetValues(typeof(RecurringScheduleStatus)).Cast<RecurringScheduleStatus>())
        {
            status.ToRecord().ToString().Should().Be(status.ToString());
            status.ToRecord().ToPublic().Should().Be(status);
        }
    }

    [Fact]
    public void RecurringScheduleType_ConvertsBothWays()
    {
        foreach (var type in Enum.GetValues(typeof(RecurringScheduleType)).Cast<RecurringScheduleType>())
        {
            type.ToRecord().ToString().Should().Be(type.ToString());
            type.ToRecord().ToPublic().Should().Be(type);
        }
    }

    private static Dictionary<string, long> NamesAndNumbers(Type enumType) =>
        Enum.GetNames(enumType).ToDictionary(
            name => name,
            name => Convert.ToInt64(Enum.Parse(enumType, name)));
}
