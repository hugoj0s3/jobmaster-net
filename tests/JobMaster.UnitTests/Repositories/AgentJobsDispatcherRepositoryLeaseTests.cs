using JobMaster.Sdk;
using JobMaster.Sdk.Utils;
using FluentAssertions;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Repositories;
using JobMaster.Engine.Utils;
using Moq;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Serialization;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Repositories;

public class AgentJobsDispatcherRepositoryLeaseTests
{
    private const string BucketId = "b1";

    [Fact]
    public async Task LeaseSavePendingJobsAsync_MovesMessagesAtTheLeaseLimitToTheTerminatedBucket_AndReturnsTheRest()
    {
        var raw = new Mock<IAgentRawMessagesDispatcherRepository>();
        raw.SetupGet(r => r.IsPollingBased).Returns(true);
        raw.Setup(r => r.LeaseMessagesAsync(It.IsAny<string>(), It.IsAny<int>(), It.IsAny<TimeSpan>()))
            .ReturnsAsync(new List<RawMessageRecord>
            {
                Message("exhausted", JobMasterConstants.MaxSavePendingLeaseCount),
                Message("fine", JobMasterConstants.MaxSavePendingLeaseCount - 1),
            });
        var dispatcher = new HybridJobsDispatcherRepository(null!, "test", raw.Object, raw.Object, Mock.Of<IJobMasterLogger>());

        var leased = await dispatcher.LeaseSavePendingJobsAsync(BucketId, 10, TimeSpan.FromMinutes(1));

        var address = FullBucketAddressIdsUtil.GetJobSavePendingBucketAddress(BucketId);
        var terminated = FullBucketAddressIdsUtil.GetTerminatedBucketAddress(address);
        leased.Select(x => x.AckKey).Should().Equal("fine");
        raw.Verify(r => r.CreateBucketIfNotExistsAsync(terminated), Times.Once);
        raw.Verify(r => r.UpdateBucketAsync(address, It.Is<IList<string>>(ids => ids.SequenceEqual(new[] { "exhausted" })), terminated), Times.Once);
    }

    private static RawMessageRecord Message(string messageId, int leaseCount)
    {
        var job = new JobRecord { Id = JobMasterRandomUtil.NewGuid4(), BucketId = BucketId };
        return new RawMessageRecord
        {
            MessageId = messageId,
            Payload = AgentMessagePayloadMapper.SerializeJob(job),
            CorrelationId = job.Id.ToString("N"),
            LeaseCount = leaseCount,
        };
    }
}
