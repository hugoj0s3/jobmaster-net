using FluentAssertions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.Hosts;
using JobMaster.Sdk.Models;
using Xunit;

namespace JobMaster.UnitTests.Engine.Abstractions.Models.Buckets;

public class BucketMapperTests
{
    private const string ClusterId = "my-cluster";

    [Fact]
    public void ToRecord_ThenToModel_KeepsEveryProperty()
    {
        var hostId = new HostIdRecord(ClusterId, "host-1");
        var model = new BucketModel(ClusterId)
        {
            Id = $"{ClusterId}.w1:High:bucket-0",
            Name = "w1:High:bucket-0",
            AgentConnectionId = new AgentConnectionIdRecord(ClusterId, "agent-1"),
            HostIdRecord = hostId,
            AgentWorkerId = "w1",
            RepositoryTypeId = "Postgres",
            Priority = JobPriority.High,
            Status = BucketStatus.Draining,
            CreatedAt = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc),
            BucketType = BucketType.Fallback,
            WorkerLane = "lane-a",
            LastStatusChangeAt = new DateTime(2026, 1, 3, 3, 4, 5, DateTimeKind.Utc),
            DeletesAt = new DateTime(2026, 1, 4, 3, 4, 5, DateTimeKind.Utc),
        };

        var record = BucketMapper.ToRecord(model);
        var back = BucketMapper.ToModel(record);

        record.Should().BeEquivalentTo(new BucketRecord
        {
            ClusterId = ClusterId,
            Id = model.Id,
            Name = model.Name,
            AgentConnectionId = $"{ClusterId}:agent-1",
            HostId = hostId.IdValue,
            HostDisplayName = "host-1",
            AgentWorkerId = "w1",
            RepoType = "Postgres",
            Priority = JobRecordPriority.High,
            Status = BucketRecordStatus.Draining,
            CreatedAt = model.CreatedAt,
            BucketType = BucketRecordType.Fallback,
            WorkerLane = "lane-a",
            LastStatusChangeAt = model.LastStatusChangeAt,
            DeletesAt = model.DeletesAt,
        });
        back.Should().BeEquivalentTo(model);
    }

    [Fact]
    public void ToModel_WhenIdsAreEmpty_LeavesTypedIdsNull()
    {
        var model = BucketMapper.ToModel(new BucketRecord { ClusterId = ClusterId, Id = $"{ClusterId}.b" });

        model.AgentConnectionId.Should().BeNull();
        model.HostIdRecord.Should().BeNull();
    }
}
