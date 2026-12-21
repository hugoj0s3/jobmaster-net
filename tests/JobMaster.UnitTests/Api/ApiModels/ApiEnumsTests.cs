using FluentAssertions;
using JobMaster.Sdk.Models;
using ApiEnums = JobMaster.Api.Models;
using PublicEnums = JobMaster;

namespace JobMaster.UnitTests.Api.ApiModels;

public class ApiEnumsTests
{
    // The API maps the Sdk record enums to its own enums with a cast, and its JSON must stay what it was when the
    // models used JobMaster's public enums: all three must keep the same names and values.
    public static TheoryData<Type, Type, Type> EnumTriples => new()
    {
        { typeof(ApiEnums.JobPriority), typeof(JobRecordPriority), typeof(PublicEnums.JobPriority) },
        { typeof(ApiEnums.JobStatus), typeof(JobRecordStatus), typeof(PublicEnums.JobStatus) },
        { typeof(ApiEnums.JobTriggerSourceType), typeof(JobRecordTriggerSourceType), typeof(PublicEnums.JobTriggerSourceType) },
        { typeof(ApiEnums.ClusterMode), typeof(ClusterConfigurationRecordMode), typeof(PublicEnums.ClusterMode) },
        { typeof(ApiEnums.AgentWorkerMode), typeof(AgentWorkerRecordMode), typeof(PublicEnums.AgentWorkerMode) },
        { typeof(ApiEnums.BucketStatus), typeof(BucketRecordStatus), typeof(PublicEnums.BucketStatus) },
        { typeof(ApiEnums.BucketType), typeof(BucketRecordType), typeof(PublicEnums.BucketType) },
        { typeof(ApiEnums.RecurringScheduleStatus), typeof(RecurringScheduleRecordStatus), typeof(PublicEnums.RecurringScheduleStatus) },
        { typeof(ApiEnums.RecurringScheduleType), typeof(RecurringScheduleRecordType), typeof(PublicEnums.RecurringScheduleType) },
    };

    [Theory]
    [MemberData(nameof(EnumTriples))]
    public void ApiEnum_HasTheSameMembersAsTheRecordAndPublicEnums(Type apiEnum, Type recordEnum, Type publicEnum)
    {
        var api = Members(apiEnum);

        api.Should().BeEquivalentTo(Members(recordEnum));
        api.Should().BeEquivalentTo(Members(publicEnum));
    }

    private static Dictionary<string, int> Members(Type enumType) =>
        Enum.GetNames(enumType).ToDictionary(n => n, n => Convert.ToInt32(Enum.Parse(enumType, n)));
}
