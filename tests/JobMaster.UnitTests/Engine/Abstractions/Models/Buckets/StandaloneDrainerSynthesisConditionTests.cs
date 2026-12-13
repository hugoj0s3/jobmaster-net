using JobMaster.Sdk;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using Xunit;

namespace JobMaster.UnitTests.Engine.Abstractions.Models.Buckets;

/// <summary>
/// Replicates JobMasterRuntime.StartAsync's exact StandaloneDrainer-synthesis condition
/// (existingBuckets.Any(x => x.IsStandaloneBucket(clusterId)) &amp;&amp; workerDefinitions.Any(), then
/// grouping by WorkerLane) against real BucketRecord shapes captured from a live
/// StandaloneToDistributedTest run, to isolate whether the decision logic itself is sound
/// independent of the DB/runtime machinery around it.
/// </summary>
public class StandaloneDrainerSynthesisConditionTests
{
    private const string ClusterId = "standalone-to-dist";

    private static BucketRecord StandaloneBucket(JobPriority priority) => new()
    { ClusterId = ClusterId,
        Id = $"{ClusterId}.w1-2e9e125:{priority}:bucket-0",
        Name = $"w1-2e9e125:{priority}:bucket-0",
        AgentConnectionId = new AgentConnectionIdRecord($"{ClusterId}:{JobMasterConstants.StandaloneAgentConnName}").IdValue,
        AgentWorkerId = "w1-2e9e125",
        Priority = priority.ToRecord(),
        Status = BucketRecordStatus.Lost,
        WorkerLane = null,
    };

    [Fact]
    public void SynthesisCondition_EvaluatesTrue_ForFiveLostStandaloneBucketsAcrossAllPriorities()
    {
        var existingBuckets = new List<BucketRecord>
        {
            StandaloneBucket(JobPriority.VeryLow),
            StandaloneBucket(JobPriority.Low),
            StandaloneBucket(JobPriority.Medium),
            StandaloneBucket(JobPriority.High),
            StandaloneBucket(JobPriority.Critical),
        };
        var workerDefinitionsExist = true;

        var shouldSynthesize = existingBuckets.Any(x => x.IsStandaloneBucket(ClusterId)) && workerDefinitionsExist;
        shouldSynthesize.Should().BeTrue();

        var lanes = existingBuckets.Where(x => x.IsStandaloneBucket(ClusterId))
            .Select(x => x.WorkerLane)
            .Distinct()
            .ToList();
        lanes.Should().ContainSingle(); // all 5 buckets share the same (null) WorkerLane
    }

    [Fact]
    public void SynthesisCondition_EvaluatesFalse_WhenNoWorkerDefinitions()
    {
        var existingBuckets = new List<BucketRecord> { StandaloneBucket(JobPriority.Medium) };
        var workerDefinitionsExist = false;

        var shouldSynthesize = existingBuckets.Any(x => x.IsStandaloneBucket(ClusterId)) && workerDefinitionsExist;
        shouldSynthesize.Should().BeFalse();
    }

    [Fact]
    public void SynthesisCondition_EvaluatesFalse_WhenNoStandaloneBucketsExist()
    {
        var existingBuckets = new List<BucketRecord>
        {
            new()
            { ClusterId = ClusterId,
                AgentConnectionId = new AgentConnectionIdRecord(ClusterId, "pg-agent-dist").IdValue,
                WorkerLane = null,
            },
        };
        var workerDefinitionsExist = true;

        var shouldSynthesize = existingBuckets.Any(x => x.IsStandaloneBucket(ClusterId)) && workerDefinitionsExist;
        shouldSynthesize.Should().BeFalse();
    }
}
