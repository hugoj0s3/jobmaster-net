using FluentAssertions;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Sdk;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Utils;
using Moq;

namespace JobMaster.UnitTests.Background.Runners;

public class CleanupSignalsRunnerTests
{
    private static readonly DateTime ScheduledAt = DateTime.UtcNow.AddMinutes(-30);

    public enum JobState { Missing, Final, Rescheduled, Processing }

    [Theory]
    [InlineData(JobState.Missing, true)]
    [InlineData(JobState.Final, true)]
    [InlineData(JobState.Rescheduled, true)]
    [InlineData(JobState.Processing, false)] // can still be aborted
    public async Task JobAbort_IsDeletedOnlyWhenDoneWith(JobState state, bool deleted)
    {
        var f = RunnerFixture.Create();
        var jobId = JobMasterRandomUtil.NewGuid4();
        AddJob(f, jobId, state);
        var signals = WithSignals(f, AbortSignal(f, jobId, sentMinutesAgo: 10));

        await TickAsync(f);

        var times = deleted ? Times.Once() : Times.Never();
        signals.Verify(x => x.DeleteAsync(SignalType.JobAbort, JobAbortSignals.ResourceId(jobId), It.IsAny<string>()), times);
    }

    [Fact]
    public async Task JobAbort_NewerThanTheMinAge_IsKept_EvenWhenTheJobHasEnded()
    {
        var f = RunnerFixture.Create();
        var jobId = JobMasterRandomUtil.NewGuid4();
        AddJob(f, jobId, JobState.Final);
        var signals = WithSignals(f, AbortSignal(f, jobId, sentMinutesAgo: 1));

        await TickAsync(f);

        signals.Verify(x => x.DeleteAsync(It.IsAny<SignalType>(), It.IsAny<string>(), It.IsAny<string>()), Times.Never);
    }

    [Fact]
    public async Task JobAbort_ThatCantBeRead_IsDeleted()
    {
        var f = RunnerFixture.Create();
        var unreadable = Signal(f, SignalType.JobAbort, "not-a-job-id", sentMinutesAgo: 10);
        var signals = WithSignals(f, unreadable);

        await TickAsync(f);

        signals.Verify(x => x.DeleteAsync(SignalType.JobAbort, "not-a-job-id", It.IsAny<string>()), Times.Once);
    }

    public enum WorkerState { Missing, Dead, Stopping, Running }

    [Theory]
    [InlineData(SignalType.WorkerGracefulStop, WorkerState.Missing, true)]
    [InlineData(SignalType.WorkerGracefulStop, WorkerState.Dead, true)]
    [InlineData(SignalType.WorkerGracefulStop, WorkerState.Stopping, true)] // saved on the worker
    [InlineData(SignalType.WorkerGracefulStop, WorkerState.Running, false)]
    [InlineData(SignalType.WorkerImmediateStop, WorkerState.Missing, true)]
    [InlineData(SignalType.WorkerImmediateStop, WorkerState.Dead, true)]
    [InlineData(SignalType.WorkerImmediateStop, WorkerState.Stopping, false)] // can be a graceful stop: acks its own
    [InlineData(SignalType.WorkerImmediateStop, WorkerState.Running, false)]
    public async Task WorkerStop_IsDeletedOnlyWhenDoneWith(SignalType type, WorkerState state, bool deleted)
    {
        var f = RunnerFixture.Create();
        AddWorker(f, "w1", state);
        var signals = WithSignals(f, Signal(f, type, "w1", sentMinutesAgo: 10));

        await TickAsync(f);

        var times = deleted ? Times.Once() : Times.Never();
        signals.Verify(x => x.DeleteAsync(type, "w1", It.IsAny<string>()), times);
    }

    [Fact]
    public async Task WhenAnotherCoordinatorHoldsTheLock_ReturnsLocked_AndDeletesNothing()
    {
        var f = RunnerFixture.Create();
        var signals = WithSignals(f, Signal(f, SignalType.WorkerGracefulStop, "missing-worker", sentMinutesAgo: 10));
        var lockKey = JobMasterLockKeys.For(f.ClusterId).SignalsCleanupLock();
        f.Locker.ForceAddLock(lockKey, TimeSpan.FromMinutes(1));

        var result = await new CleanupSignalsRunner(f.Worker.Object).OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Locked);
        signals.Verify(x => x.DeleteAsync(It.IsAny<SignalType>(), It.IsAny<string>(), It.IsAny<string>()), Times.Never);
    }

    private static async Task TickAsync(RunnerFixture f)
    {
        var result = await new CleanupSignalsRunner(f.Worker.Object).OnTickAsync(CancellationToken.None);
        result.Status.Should().Be(TickResultStatus.Success);
    }

    private static void AddJob(RunnerFixture f, Guid jobId, JobState state)
    {
        if (state == JobState.Missing)
        {
            return;
        }

        f.JobsService.Jobs.Add(new JobRecord(f.ClusterId)
        {
            Id = jobId,
            ScheduledAt = state == JobState.Rescheduled ? ScheduledAt.AddMinutes(20) : ScheduledAt,
            Status = state == JobState.Final ? JobRecordStatus.Succeeded : JobRecordStatus.Processing,
        });
    }

    private static void AddWorker(RunnerFixture f, string workerId, WorkerState state)
    {
        if (state == WorkerState.Missing)
        {
            return;
        }

        f.AgentWorkers.Workers.Add(new AgentWorkerRecord
        {
            ClusterId = f.ClusterId,
            Id = workerId,
            CreatedAt = DateTime.UtcNow.AddHours(-1),
            LastHeartbeat = state == WorkerState.Dead ? DateTime.UtcNow.AddHours(-1) : DateTime.UtcNow,
            StoppingSince = state == WorkerState.Stopping ? DateTime.UtcNow.AddMinutes(-2) : null,
            StopGracePeriod = state == WorkerState.Stopping ? TimeSpan.FromMinutes(15) : null,
        });
    }

    // The signals in memory: GetAsync returns those of the type; DeleteAsync is recorded.
    private static Mock<IMasterSignalService> WithSignals(RunnerFixture f, params SignalRecord[] signals)
    {
        var service = new Mock<IMasterSignalService>(MockBehavior.Loose);
        service.Setup(x => x.GetAsync(It.IsAny<SignalType>(), It.IsAny<string[]>()))
            .ReturnsAsync((SignalType type, string[] _) => signals.Where(s => s.Type == type).ToList());
        service.Setup(x => x.DeleteAsync(It.IsAny<SignalType>(), It.IsAny<string>(), It.IsAny<string>()))
            .Returns(Task.CompletedTask);
        f.Worker.Setup(x => x.GetClusterAwareService<IMasterSignalService>()).Returns(service.Object);
        return service;
    }

    private static SignalRecord AbortSignal(RunnerFixture f, Guid jobId, int sentMinutesAgo)
    {
        var signal = Signal(f, SignalType.JobAbort, JobAbortSignals.ResourceId(jobId), sentMinutesAgo);
        signal.Data = JobAbortSignals.Data(ScheduledAt);
        return signal;
    }

    private static SignalRecord Signal(RunnerFixture f, SignalType type, string resourceId, int sentMinutesAgo)
    {
        var sentAt = DateTime.UtcNow.AddMinutes(-sentMinutesAgo);
        return new SignalRecord
        {
            ClusterId = f.ClusterId,
            Type = type,
            ResourceId = resourceId,
            Data = new Dictionary<string, string>(),
            SentAt = sentAt,
            ExpiresAt = sentAt + JobMasterConstants.SignalsTimeToLive,
        };
    }
}
