using JobMaster.Sdk.Models;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Background;

namespace JobMaster.UnitTests.Background;

/// <summary>
/// Which buckets a worker hands over (marks Lost) when it stops immediately.
/// </summary>
public class StopImmediatelyBucketHandOverTests
{
    private const string ClusterId = "test-cluster";
    private const string WorkerId = "worker-1";

    private static BucketRecord Bucket(string id, BucketRecordStatus status, string? workerId = WorkerId) => new()
    { ClusterId = ClusterId,
        Id = id,
        Status = status,
        AgentWorkerId = workerId,
        AgentConnectionId = new AgentConnectionIdRecord(ClusterId, "agent-1").IdValue,
    };

    [Fact]
    public void SelectBucketsToHandOver_IncludesDrainingBuckets_ExcludesLostAndReadyToDelete()
    {
        var buckets = Enum.GetValues(typeof(BucketRecordStatus)).Cast<BucketRecordStatus>()
            .Select(s => Bucket(s.ToString(), s))
            .ToList();

        var selected = JobMasterBackgroundAgentWorker.SelectBucketsToHandOver(buckets, WorkerId);

        selected.Select(b => b.Status).Should().BeEquivalentTo(
            Enum.GetValues(typeof(BucketRecordStatus)).Cast<BucketRecordStatus>()
                .Where(s => s is not (BucketRecordStatus.Lost or BucketRecordStatus.ReadyToDelete)));
        selected.Select(b => b.Status).Should().Contain(new[] { BucketRecordStatus.Draining, BucketRecordStatus.ReadyToDrain });
    }

    [Fact]
    public void SelectBucketsToHandOver_SkipsBucketsOfOtherWorkers()
    {
        var buckets = new List<BucketRecord>
        {
            Bucket("mine", BucketRecordStatus.Active),
            Bucket("other", BucketRecordStatus.Active, workerId: "worker-2"),
            Bucket("unowned", BucketRecordStatus.Active, workerId: null),
        };

        var selected = JobMasterBackgroundAgentWorker.SelectBucketsToHandOver(buckets, WorkerId);

        selected.Select(b => b.Id).Should().Equal("mine");
    }
}
