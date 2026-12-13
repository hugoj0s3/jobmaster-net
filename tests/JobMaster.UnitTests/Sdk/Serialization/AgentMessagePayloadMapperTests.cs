using System.Text.Json.Nodes;
using FluentAssertions;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;
using Xunit;

namespace JobMaster.UnitTests.Sdk.Serialization;

/// <summary>
/// Jobs and recurring schedules sit in the agent queues as JSON, so that JSON must not change between versions:
/// a message written by one version is read by the next. The expected strings below are that format; if a test
/// fails, fix the code, not the string. Property order doesn't matter (reading matches by name), so the JSON is
/// compared as a tree, not as text.
/// </summary>
public class AgentMessagePayloadMapperTests
{
    private static readonly DateTime T = new(2025, 1, 2, 3, 4, 5, DateTimeKind.Utc);

    private const string QueuedJobJson = """
        {"Id":"11111111-1111-1111-1111-111111111111","JobDefinitionId":"def","TriggerSourceType":2,"SourceId":"22222222-2222-2222-2222-222222222222","BucketId":"b1","AgentConnectionId":{"Name":"agent-1","ClusterId":"c1","IdValue":"c1:agent-1"},"AgentWorkerId":"w1","Priority":4,"ScheduledAt":"2025-01-02T03:04:05Z","NextPlanExecutionAt":"2025-01-02T03:05:05Z","MsgData":"{\u0022a\u0022:1}","Metadata":"{\u0022m\u0022:\u0022x\u0022}","Status":3,"NumberOfFailures":2,"Timeout":"00:00:30","MaxNumberOfRetries":3,"CreatedAt":"2025-01-02T03:04:05Z","PartitionLockId":"33333333-3333-3333-3333-333333333333","PartitionLockExpiresAt":"2025-01-02T03:06:05Z","ProcessDeadline":"2025-01-02T03:07:05Z","ProcessStartedAt":"2025-01-02T03:08:05Z","FinalizedAt":"2025-01-02T03:09:05Z","WorkerLane":"lane","Version":"v1","HostId":{"HostDisplayName":"Host 1","HostNameSanitized":"host-1","ClusterId":"c1","InstanceId":"abc123","IdValue":"c1:host-1:abc123"},"ClusterId":"c1"}
        """;

    private const string QueuedScheduleJson = """
        {"Id":"44444444-4444-4444-4444-444444444444","Expression":"every 5 minutes","ExpressionTypeId":"NaturalCron","JobDefinitionId":"def","StaticDefinitionId":"static","ProfileId":"profile","Status":1,"RecurringScheduleType":2,"TerminatedAt":"2025-01-02T03:04:05Z","MsgData":"{\u0022a\u0022:1}","Metadata":"{\u0022m\u0022:\u0022x\u0022}","Priority":2,"MaxNumberOfRetries":4,"Timeout":"00:00:40","BucketId":"b1","AgentConnectionId":{"Name":"agent-1","ClusterId":"c1","IdValue":"c1:agent-1"},"AgentWorkerId":"w1","PartitionLockId":"55555555-5555-5555-5555-555555555555","HostId":{"HostDisplayName":"Host 1","HostNameSanitized":"host-1","ClusterId":"c1","InstanceId":"abc123","IdValue":"c1:host-1:abc123"},"PartitionLockExpiresAt":"2025-01-02T03:05:05Z","CreatedAt":"2025-01-02T03:04:05Z","StartAfter":"2025-01-02T03:06:05Z","EndBefore":"2025-01-03T03:04:05Z","LastPlanCoverageUntil":"2025-01-02T03:07:05Z","LastExecutedPlan":"2025-01-02T03:08:05Z","HasFailedOnLastPlanExecution":true,"IsJobCancellationPending":false,"StaticDefinitionLastEnsured":"2025-01-02T03:09:05Z","WorkerLane":"lane","Version":"v2","ClusterId":"c1"}
        """;

    [Fact]
    public void SerializeJob_WritesTheQueueFormat()
    {
        ShouldMatchQueueFormat(AgentMessagePayloadMapper.SerializeJob(NewJob()), QueuedJobJson);
    }

    [Fact]
    public void DeserializeJob_ReadsTheQueueFormat()
    {
        var job = AgentMessagePayloadMapper.DeserializeJob(QueuedJobJson);

        job.Should().BeEquivalentTo(NewJob());
        ShouldMatchQueueFormat(AgentMessagePayloadMapper.SerializeJob(job), QueuedJobJson);
    }

    [Fact]
    public void SerializeRecurringSchedule_WritesTheQueueFormat()
    {
        ShouldMatchQueueFormat(AgentMessagePayloadMapper.SerializeRecurringSchedule(NewSchedule()), QueuedScheduleJson);
    }

    [Fact]
    public void DeserializeRecurringSchedule_ReadsTheQueueFormat()
    {
        var schedule = AgentMessagePayloadMapper.DeserializeRecurringSchedule(QueuedScheduleJson);

        schedule.Should().BeEquivalentTo(NewSchedule());
        ShouldMatchQueueFormat(AgentMessagePayloadMapper.SerializeRecurringSchedule(schedule), QueuedScheduleJson);
    }

    [Fact]
    public void Job_WithoutAgentConnectionOrHost_RoundTrips()
    {
        var job = NewJob();
        job.AgentConnectionId = null;
        job.HostId = null;
        job.HostDisplayName = null;

        var json = AgentMessagePayloadMapper.SerializeJob(job);

        json.Should().Contain("\"AgentConnectionId\":null").And.Contain("\"HostId\":null");
        AgentMessagePayloadMapper.DeserializeJob(json).Should().BeEquivalentTo(job);
    }

    private static void ShouldMatchQueueFormat(string actual, string expected)
    {
        JsonNode.DeepEquals(JsonNode.Parse(actual), JsonNode.Parse(expected))
            .Should().BeTrue($"the JSON should match the queue format.\nExpected: {expected}\nActual:   {actual}");
    }

    private static JobRecord NewJob() => new("c1")
    {
        Id = Guid.Parse("11111111-1111-1111-1111-111111111111"),
        JobDefinitionId = "def",
        TriggerSourceType = JobRecordTriggerSourceType.StaticRecurring,
        SourceId = Guid.Parse("22222222-2222-2222-2222-222222222222"),
        BucketId = "b1",
        AgentConnectionId = "c1:agent-1",
        AgentWorkerId = "w1",
        Priority = JobRecordPriority.High,
        ScheduledAt = T,
        NextPlanExecutionAt = T.AddMinutes(1),
        MsgData = "{\"a\":1}",
        Metadata = "{\"m\":\"x\"}",
        Status = JobRecordStatus.InBucket,
        NumberOfFailures = 2,
        Timeout = TimeSpan.FromSeconds(30),
        MaxNumberOfRetries = 3,
        CreatedAt = T,
        PartitionLockId = Guid.Parse("33333333-3333-3333-3333-333333333333"),
        PartitionLockExpiresAt = T.AddMinutes(2),
        ProcessDeadline = T.AddMinutes(3),
        ProcessStartedAt = T.AddMinutes(4),
        FinalizedAt = T.AddMinutes(5),
        WorkerLane = "lane",
        Version = "v1",
        HostId = "c1:host-1:abc123",
        HostDisplayName = "Host 1",
    };

    private static RecurringScheduleRecord NewSchedule() => new("c1")
    {
        Id = Guid.Parse("44444444-4444-4444-4444-444444444444"),
        Expression = "every 5 minutes",
        ExpressionTypeId = "NaturalCron",
        JobDefinitionId = "def",
        StaticDefinitionId = "static",
        ProfileId = "profile",
        Status = RecurringScheduleRecordStatus.PendingSave,
        RecurringScheduleType = RecurringScheduleRecordType.Static,
        TerminatedAt = T,
        MsgData = "{\"a\":1}",
        Metadata = "{\"m\":\"x\"}",
        Priority = JobRecordPriority.Low,
        MaxNumberOfRetries = 4,
        Timeout = TimeSpan.FromSeconds(40),
        BucketId = "b1",
        AgentConnectionId = "c1:agent-1",
        AgentWorkerId = "w1",
        PartitionLockId = Guid.Parse("55555555-5555-5555-5555-555555555555"),
        HostId = "c1:host-1:abc123",
        HostDisplayName = "Host 1",
        PartitionLockExpiresAt = T.AddMinutes(1),
        CreatedAt = T,
        StartAfter = T.AddMinutes(2),
        EndBefore = T.AddDays(1),
        LastPlanCoverageUntil = T.AddMinutes(3),
        LastExecutedPlan = T.AddMinutes(4),
        HasFailedOnLastPlanExecution = true,
        IsJobCancellationPending = false,
        StaticDefinitionLastEnsured = T.AddMinutes(5),
        WorkerLane = "lane",
        Version = "v2",
    };
}
