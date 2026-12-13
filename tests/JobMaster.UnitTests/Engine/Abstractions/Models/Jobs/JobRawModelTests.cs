using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Utils;
using Xunit;
using JobMaster.Sdk.Models;

namespace JobMaster.UnitTests.Engine.Abstractions.Models.Jobs;

public class JobRawModelTests
{
    // A fresh random ClusterId per bucket avoids collisions in JobMasterClusterConnectionConfig's
    // static registry across tests -- same pattern JobsExecutionEngineFixture uses -- since
    // BucketRecord.CanAssign() requires AgentConnectionIdRecord.IsValid(), which looks up a real
    // registered, ready cluster connection config for the bucket's ClusterId.
    private static BucketRecord NewAssignableBucket()
    {
        var clusterId = $"c{JobMasterRandomUtil.NewGuid4():N}";
        var clusterConfig = JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: false);
        clusterConfig.MarkAsReady();

        return new BucketRecord
        {
            ClusterId = clusterId,
            Id = "bucket-1",
            AgentConnectionId = new AgentConnectionIdRecord(clusterId, "agent-1").IdValue,
            AgentWorkerId = "worker-1",
            HostId = new HostIdRecord(clusterId, "host-1").IdValue
        };
    }

    [Fact]
    public void ToLogSummary_HasSizesButNotMsgDataOrMetadataContent()
    {
        var job = new JobRecord("c1")
        {
            Id = Guid.NewGuid(),
            MsgData = "{\"card\":\"4111-secret\"}",
            Metadata = "{\"email\":\"user@secret.test\"}",
        };

        var summary = job.ToLogSummary();

        summary.Should().NotContain("secret")
            .And.Contain($"Id:{job.Id.ToBase64()}")
            .And.Contain($"MsgDataLength:{job.MsgData.Length}")
            .And.Contain($"MetadataLength:{job.Metadata.Length}");
    }

    [Fact]
    public void ToLogSummary_RecurringSchedule_HasSizesButNotMsgDataOrMetadataContent()
    {
        var schedule = new RecurringScheduleRecord("c1")
        {
            Id = Guid.NewGuid(),
            MsgData = "{\"card\":\"4111-secret\"}",
            Metadata = null,
        };

        var summary = schedule.ToLogSummary();

        summary.Should().NotContain("secret")
            .And.Contain($"Id:{schedule.Id.ToBase64()}")
            .And.Contain($"MsgDataLength:{schedule.MsgData.Length}")
            .And.Contain("MetadataLength:0");
    }

    [Fact]
    public void AssignSavePendingJobToBucket_DoesNotChangeStatus()
    {
        var bucket = NewAssignableBucket();
        var job = new JobRecord(bucket.ClusterId) { Status = JobRecordStatus.PendingSave };

        job.AssignSavePendingJobToBucket(bucket);

        job.Status.Should().Be(JobRecordStatus.PendingSave,
            "JobSavePendingOperation.PushSavePendingJobAsync's short-circuit fast path checks " +
            "Status == PendingSave to decide whether it can inject the job directly into the " +
            "execution engine on the same worker; flipping Status here (as it previously did, to " +
            "InBucket) makes that check permanently false for every scheduled job, silently " +
            "forcing all of them onto the slower publish-then-pull queue path instead.");
        job.BucketId.Should().Be(bucket.Id);
        job.AgentConnectionId.Should().Be(bucket.AgentConnectionId);
        job.AgentWorkerId.Should().Be(bucket.AgentWorkerId);
        job.HostId.Should().Be(bucket.HostId);
    }

    [Fact]
    public void AssignToBucket_SetsStatusToInBucket()
    {
        var bucket = NewAssignableBucket();
        var job = new JobRecord(bucket.ClusterId) { Status = JobRecordStatus.OnMaster };

        job.AssignToBucket(bucket);

        job.Status.Should().Be(JobRecordStatus.InBucket,
            "unlike AssignSavePendingJobToBucket, this is the real/final bucket assignment " +
            "(also refreshes the process deadline) and should transition the job into InBucket.");
        job.BucketId.Should().Be(bucket.Id);
    }
}
