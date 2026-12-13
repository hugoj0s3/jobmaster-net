using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using Xunit;

namespace JobMaster.UnitTests.Engine.Abstractions.Models.Buckets;

public class BucketRecordsTests
{
    private const string ClusterId = "my-cluster";

    [Fact]
    public void IsStandaloneBucket_ReturnsTrue_WhenAgentConnectionIsReservedStandaloneAndClusterMatches()
    {
        var bucket = new BucketRecord
        {
            ClusterId = ClusterId,
            AgentConnectionId = new AgentConnectionIdRecord(ClusterId, JobMasterConstants.StandaloneAgentConnName).IdValue,
        };

        bucket.IsStandaloneBucket(ClusterId).Should().BeTrue();
    }

    [Fact]
    public void IsStandaloneBucket_ReturnsTrue_WhenConstructedFromCompositeIdString()
    {
        var bucket = new BucketRecord
        {
            ClusterId = ClusterId,
            AgentConnectionId = new AgentConnectionIdRecord($"{ClusterId}:{JobMasterConstants.StandaloneAgentConnName}").IdValue,
        };

        bucket.IsStandaloneBucket(ClusterId).Should().BeTrue();
    }

    [Fact]
    public void IsStandaloneBucket_ReturnsFalse_WhenAgentConnectionIsARealNamedConnection()
    {
        var bucket = new BucketRecord
        {
            ClusterId = ClusterId,
            AgentConnectionId = new AgentConnectionIdRecord(ClusterId, "pg-agent-dist").IdValue,
        };

        bucket.IsStandaloneBucket(ClusterId).Should().BeFalse();
    }

    [Fact]
    public void IsStandaloneBucket_ReturnsFalse_WhenClusterIdDoesNotMatch()
    {
        var bucket = new BucketRecord
        {
            ClusterId = ClusterId,
            AgentConnectionId = new AgentConnectionIdRecord(ClusterId, JobMasterConstants.StandaloneAgentConnName).IdValue,
        };

        bucket.IsStandaloneBucket("a-different-cluster").Should().BeFalse();
    }
}
