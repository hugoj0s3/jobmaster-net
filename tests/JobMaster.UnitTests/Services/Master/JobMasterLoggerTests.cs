using FluentAssertions;
using Moq;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Logs;
using JobMaster.Engine.Abstractions.Repositories.Master;
using JobMaster.Engine.Services.Master;
using JobMaster.Engine.Utils;

namespace JobMaster.UnitTests.Services.Master;

public class JobMasterLoggerTests
{
    [Fact]
    public async Task Log_WhenMaxBatchSizeReached_ShouldFlushWithBulkInsertAsync()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var tcs = new TaskCompletionSource<IList<LogItem>>(TaskCreationOptions.RunContinuationsAsynchronously);

        var repo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        repo.Setup(x => x.BulkInsertAsync(It.IsAny<IList<LogItem>>()))
            .Returns<IList<LogItem>>(items =>
            {
                tcs.TrySetResult(items);
                return Task.CompletedTask;
            });

        using var sut = new JobMasterLogger(clusterConfig, repo.Object);

        for (var i = 0; i < 100; i++)
        {
            sut.Log(JobMasterLogLevel.Info, $"m{i}", JobMasterLogCategory.Job, "s");
        }

        var completed = await Task.WhenAny(tcs.Task, Task.Delay(TimeSpan.FromSeconds(2)));
        completed.Should().Be(tcs.Task);

        var flushed = await tcs.Task;
        flushed.Should().NotBeNull();
        flushed.Count.Should().BeGreaterThan(0);
        flushed.Count.Should().BeLessThanOrEqualTo(100);

        repo.Verify(x => x.BulkInsertAsync(It.IsAny<IList<LogItem>>()), Times.AtLeastOnce);
    }

    [Fact]
    public void Dispose_WhenMoreThanOneBatchIsBuffered_ShouldWriteAllOfThem()
    {
        // Final flush on shutdown must drain the whole queue, not one batch. The slow insert keeps the first
        // background flush holding the lock, so the rest piles up in the queue as with a slow database.
        var clusterConfig = CreateClusterConfig(NewClusterId());

        var inserted = 0;
        var repo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        repo.Setup(x => x.BulkInsertAsync(It.IsAny<IList<LogItem>>()))
            .Returns<IList<LogItem>>(async items =>
            {
                await Task.Delay(200);
                Interlocked.Add(ref inserted, items.Count);
            });

        var sut = new JobMasterLogger(clusterConfig, repo.Object);
        for (var i = 0; i < 350; i++)
        {
            sut.Log(JobMasterLogLevel.Info, $"m{i}", JobMasterLogCategory.Job, "s");
        }

        sut.Dispose();

        inserted.Should().Be(350);
    }

    [Fact]
    public async Task QueryAsync_WhenCriteriaProvided_ShouldDelegateToRepo()
    {
        var clusterId = NewClusterId();
        var clusterConfig = CreateClusterConfig(clusterId);

        var ts = new DateTime(2025, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        var expected = new List<LogItem>
        {
            new LogItem
            {
                ClusterId = clusterId,
                Id = JobMasterRandomUtil.NewGuid4(),
                Level = JobMasterLogLevel.Error,
                Message = "hello",
                Category = JobMasterLogCategory.Job,
                ReferenceId = "sid",
                TimestampUtc = ts,
                Host = "h",
                SourceMember = "DequeueSavePendingRecur",
                SourceFile = "AgentJobsDispatcherRepository.cs",
                SourceLine = 93,
            }
        };

        LogItemQueryCriteria? captured = null;

        var repo = new Mock<IMasterLogsRepository>(MockBehavior.Strict);
        repo
            .Setup(x => x.QueryAsync(It.IsAny<LogItemQueryCriteria>()))
            .Callback<LogItemQueryCriteria>(c => captured = c)
            .ReturnsAsync(expected);

        using var sut = new JobMasterLogger(clusterConfig, repo.Object);

        var from = new DateTime(2025, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var to = new DateTime(2025, 1, 3, 0, 0, 0, DateTimeKind.Utc);

        var result = await sut.QueryAsync(new LogItemQueryCriteria
        {
            FromTimestamp = from,
            ToTimestamp = to,
            Level = JobMasterLogLevel.Error,
            Keyword = "hello",
            Category = JobMasterLogCategory.Job,
            ReferenceIds = new List<string> { "sid" }
        });

        captured.Should().NotBeNull();
        captured!.FromTimestamp.Should().Be(from);
        captured.ToTimestamp.Should().Be(to);
        captured.Level.Should().Be(JobMasterLogLevel.Error);
        captured.Keyword.Should().Be("hello");
        captured.Category.Should().Be(JobMasterLogCategory.Job);
        captured.ReferenceIds.Should().Equal("sid");

        result.Should().HaveCount(1);
        result[0].ReferenceId.Should().Be("sid");
        result[0].Category.Should().Be(JobMasterLogCategory.Job);
        result[0].Level.Should().Be(JobMasterLogLevel.Error);
        result[0].Message.Should().Be("hello");
        result[0].SourceMember.Should().Be("DequeueSavePendingRecur");
        result[0].SourceFile.Should().Be("AgentJobsDispatcherRepository.cs");
        result[0].SourceLine.Should().Be(93);

        repo.Verify(x => x.QueryAsync(It.IsAny<LogItemQueryCriteria>()), Times.Once);
    }

    [Theory]
    [InlineData("D")]
    [InlineData("N")]
    [InlineData("base64")]
    public void ToStoredReferenceIds_GuidInAnyFormat_IncludesTheStoredForm(string format)
    {
        var guid = Guid.NewGuid();
        var given = format == "base64" ? guid.ToBase64() : guid.ToString(format);

        var stored = JobMasterLogger.ToStoredReferenceIds(new List<string> { given });

        stored.Should().Contain(guid.ToString("N")).And.Contain(given).And.OnlyHaveUniqueItems();
    }

    [Theory]
    [InlineData("bucket-a:01ab2cd")]                // not a Guid
    [InlineData("billing-cluster-prod-1")]          // a cluster id that reads as base64: must still match as written
    public void ToStoredReferenceIds_KeepsTheValueAsWritten(string given)
    {
        JobMasterLogger.ToStoredReferenceIds(new List<string> { given }).Should().Contain(given);
    }

    private static string NewClusterId() => $"c{JobMasterRandomUtil.NewGuid4():N}";

    private static JobMasterClusterConnectionConfig CreateClusterConfig(string clusterId)
        => JobMasterClusterConnectionConfig.Create(clusterId, "repo", "conn", isDefault: true);
}
