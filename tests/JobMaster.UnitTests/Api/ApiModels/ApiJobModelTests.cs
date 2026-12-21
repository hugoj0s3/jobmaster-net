using FluentAssertions;
using JobMaster.Api.Models;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;

namespace JobMaster.UnitTests.Api.ApiModels;

public class ApiJobModelTests
{
    // The API maps job records itself (it doesn't reference the engine): it must show what the engine reads back.
    [Fact]
    public void FromDomain_ShowsWhatTheEngineReadsFromTheRecord()
    {
        var record = new JobRecord("c")
        {
            Id = Guid.Parse("b10c8e9a-0b2f-4c9f-88ea-3d7f7ac6f4d0"),
            JobDefinitionId = "def",
            TriggerSourceType = JobRecordTriggerSourceType.StaticRecurring,
            BucketId = "bucket",
            AgentConnectionId = new AgentConnectionIdRecord("c", "agent-a").IdValue,
            AgentWorkerId = "w",
            Priority = JobRecordPriority.High,
            ScheduledAt = new DateTime(2025, 01, 02, 03, 04, 05, DateTimeKind.Utc),
            NextPlanExecutionAt = new DateTime(2025, 01, 02, 03, 04, 06, DateTimeKind.Utc),
            MsgData = "{\"i\":123,\"s\":\"text\",\"b\":true,\"d\":12.5}",
            Metadata = "{\"m\":\"x\"}",
            Status = JobRecordStatus.Failed,
            NumberOfFailures = 2,
            Timeout = TimeSpan.FromSeconds(7),
            MaxNumberOfRetries = 3,
            CreatedAt = new DateTime(2025, 01, 02, 03, 04, 07, DateTimeKind.Utc),
            SourceId = Guid.Parse("9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d"),
            ProcessDeadline = new DateTime(2025, 01, 02, 03, 05, 00, DateTimeKind.Utc),
            ProcessStartedAt = new DateTime(2025, 01, 02, 03, 04, 30, DateTimeKind.Utc),
            FinalizedAt = new DateTime(2025, 01, 02, 03, 04, 40, DateTimeKind.Utc),
            WorkerLane = "lane",
            HostId = new HostIdRecord("c", "Host One").IdValue,
            HostDisplayName = "Host One",
        };
        var job = Job.FromModel(record);

        var api = ApiJobModel.FromDomain(record);

        api.ClusterId.Should().Be(job.ClusterId);
        api.Id.Should().Be(job.Id.ToBase64());
        api.JobDefinitionId.Should().Be(job.JobDefinitionId);
        ((int)api.TriggerSourceType).Should().Be((int)job.TriggerSourceType);
        api.BucketId.Should().Be(job.BucketId);
        api.AgentConnectionId.Should().Be(job.AgentConnectionId!.IdValue);
        api.AgentConnectionName.Should().Be("agent-a").And.Be(job.AgentConnectionId.Name);
        api.AgentWorkerId.Should().Be(job.AgentWorkerId);
        ((int)api.Priority).Should().Be((int)job.Priority);
        api.ScheduledAt.Should().Be(job.ScheduledAt);
        api.NextPlanExecutionAt.Should().Be(job.NextPlanExecutionAt);
        api.MsgData.Should().BeEquivalentTo(job.MsgData.ToDictionary());
        api.Metadata.Should().BeEquivalentTo(job.Metadata!.ToDictionary());
        ((int)api.Status).Should().Be((int)job.Status);
        api.NumberOfFailures.Should().Be(job.NumberOfFailures);
        api.Timeout.Should().Be(job.Timeout);
        api.MaxNumberOfRetries.Should().Be(job.MaxNumberOfRetries);
        api.CreatedAt.Should().Be(job.CreatedAt);
        api.SourceId.Should().Be(job.SourceId!.Value.ToBase64());
        api.ProcessDeadline.Should().Be(job.ProcessDeadline);
        api.ProcessStartedAt.Should().Be(job.ProcessStartedAt);
        api.FinalizedAt.Should().Be(job.FinalizedAt);
        api.WorkerLane.Should().Be(job.WorkerLane);
        api.HostId.Should().Be(job.HostId!.IdValue);
        api.HostDisplayName.Should().Be(job.HostId.HostDisplayName);
    }

    [Theory]
    [InlineData("host-1", null)]
    [InlineData(null, "Host One")]
    public void FromDomain_WithoutBothHostIdAndName_ShowsNoHost(string? hostId, string? hostName)
    {
        var record = new JobRecord("c") { HostId = hostId, HostDisplayName = hostName };

        var api = ApiJobModel.FromDomain(record);

        api.HostId.Should().BeNull();
        api.HostDisplayName.Should().BeNull();
    }

    [Fact]
    public void FromDomain_WithoutMetadataOrAgent_ShowsEmptyMetadataAndNoAgent()
    {
        var record = new JobRecord("c") { Metadata = null, AgentConnectionId = null };

        var api = ApiJobModel.FromDomain(record);

        api.Metadata.Should().BeEmpty();
        api.AgentConnectionId.Should().BeNull();
        api.AgentConnectionName.Should().BeNull();
    }
}
