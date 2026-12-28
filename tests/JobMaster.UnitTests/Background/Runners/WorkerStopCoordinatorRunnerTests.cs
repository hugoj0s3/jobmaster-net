using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Services;
using FluentAssertions;
using JobMaster.Engine.Background.Runners;
using Moq;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// <see cref="WorkerStopCoordinatorRunner"/> against the worker's stop signals: an immediate stop wins, a graceful stop
/// gets the signal's period (or the default when it carries no valid one), and a graceful stop ends in an immediate one
/// once its period has elapsed.
/// </summary>
public class WorkerStopCoordinatorRunnerTests
{
    [Fact]
    public async Task OnTickAsync_WhenNoStopSignals_ShouldReturnSuccess()
    {
        var f = RunnerFixture.Create();
        WithSignals(f);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Never);
        f.Worker.Verify(x => x.RequestGracefulStop(It.IsAny<TimeSpan?>()), Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenBothSignals_StopsImmediately()
    {
        var f = RunnerFixture.Create();
        WithSignals(f,
            Signal(f, SignalType.WorkerImmediateStop),
            Signal(f, SignalType.WorkerGracefulStop, WorkerStopSignals.GracefulStopData(TimeSpan.FromMinutes(10))));
        f.Worker.Setup(x => x.StopImmediatelyAsync()).Returns(Task.CompletedTask);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Once);
        f.Worker.Verify(x => x.RequestGracefulStop(It.IsAny<TimeSpan?>()), Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenAnImmediateSignalComesDuringAGracefulStop_StopsImmediately()
    {
        var f = RunnerFixture.Create();
        WithSignals(f, Signal(f, SignalType.WorkerImmediateStop));
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);
        f.Worker.SetupGet(x => x.GracefulStopRequestedAt).Returns(DateTime.UtcNow);
        f.Worker.SetupGet(x => x.GracefulStopPeriod).Returns(TimeSpan.FromMinutes(10));
        f.Worker.Setup(x => x.StopImmediatelyAsync()).Returns(Task.CompletedTask);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        await runner.OnTickAsync(CancellationToken.None);

        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Once);
    }

    [Fact]
    public async Task OnTickAsync_WhenAGracefulSignal_RequestsAGracefulStopWithItsPeriod()
    {
        var f = RunnerFixture.Create();
        WithSignals(f, Signal(f, SignalType.WorkerGracefulStop, WorkerStopSignals.GracefulStopData(TimeSpan.FromMinutes(7))));

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.RequestGracefulStop(TimeSpan.FromMinutes(7)), Times.Once);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Never);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("not a period")]
    [InlineData("00:00:30")]
    public async Task OnTickAsync_WhenAGracefulSignalHasNoValidPeriod_UsesTheDefault(string? period)
    {
        var f = RunnerFixture.Create();
        var data = new Dictionary<string, string>();
        if (period != null)
        {
            data[WorkerStopSignals.GracefulStopPeriodKey] = period;
        }

        WithSignals(f, Signal(f, SignalType.WorkerGracefulStop, data));

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        await runner.OnTickAsync(CancellationToken.None);

        f.Worker.Verify(x => x.RequestGracefulStop(null), Times.Once);
    }

    [Fact]
    public async Task OnTickAsync_WhenStopImmediatelyAlreadySet_ShouldReturnFailed()
    {
        var f = RunnerFixture.Create();
        WithSignals(f, Signal(f, SignalType.WorkerImmediateStop));
        f.Worker.SetupGet(x => x.StopImmediatelyRequested).Returns(true);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Failed);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Never);
    }

    [Fact]
    public async Task OnTickAsync_WhenGracePeriodHasNotElapsed_ShouldNotEscalateToImmediate()
    {
        var f = RunnerFixture.Create();
        WithSignals(f, Signal(f, SignalType.WorkerGracefulStop, WorkerStopSignals.GracefulStopData(TimeSpan.FromMinutes(10))));
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);
        f.Worker.SetupGet(x => x.GracefulStopRequestedAt).Returns(DateTime.UtcNow.AddSeconds(-5));
        f.Worker.SetupGet(x => x.GracefulStopPeriod).Returns(TimeSpan.FromMinutes(10));

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Never);
        f.Worker.Verify(x => x.RequestGracefulStop(It.IsAny<TimeSpan?>()), Times.Never);
    }

    [Theory]
    [InlineData(false, 1)] // not saved yet: tried again on this tick
    [InlineData(true, 0)]
    public async Task OnTickAsync_DuringAGracefulStop_MarksTheWorkerAsStopping_UntilItIsSaved(bool markedAsStopping, int expectedCalls)
    {
        var f = RunnerFixture.Create();
        WithSignals(f, Signal(f, SignalType.WorkerGracefulStop, WorkerStopSignals.GracefulStopData(TimeSpan.FromMinutes(10))));
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);
        f.Worker.SetupGet(x => x.GracefulStopRequestedAt).Returns(DateTime.UtcNow.AddSeconds(-5));
        f.Worker.SetupGet(x => x.GracefulStopPeriod).Returns(TimeSpan.FromMinutes(10));
        f.Worker.SetupGet(x => x.MarkedAsStopping).Returns(markedAsStopping);
        f.Worker.Setup(x => x.MarkAsStoppingAsync()).Returns(Task.CompletedTask);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.MarkAsStoppingAsync(), Times.Exactly(expectedCalls));
    }

    [Fact]
    public async Task OnTickAsync_WhenGracePeriodHasElapsed_ShouldEscalateToImmediateStop()
    {
        var f = RunnerFixture.Create();
        WithSignals(f);
        f.Worker.SetupGet(x => x.GracefulStopRequested).Returns(true);
        f.Worker.SetupGet(x => x.GracefulStopRequestedAt).Returns(DateTime.UtcNow.AddMinutes(-6));
        f.Worker.SetupGet(x => x.GracefulStopPeriod).Returns(TimeSpan.FromMinutes(5));
        f.Worker.Setup(x => x.StopImmediatelyAsync()).Returns(Task.CompletedTask);

        var runner = new WorkerStopCoordinatorRunner(f.Worker.Object);
        var result = await runner.OnTickAsync(CancellationToken.None);

        result.Status.Should().Be(TickResultStatus.Success);
        f.Worker.Verify(x => x.StopImmediatelyAsync(), Times.Once);
    }

    // The signals in memory: GetAsync returns those of the type and the worker asked for.
    private static void WithSignals(RunnerFixture f, params SignalRecord[] signals)
    {
        var service = new Mock<IMasterSignalService>(MockBehavior.Loose);
        service.Setup(x => x.GetAsync(It.IsAny<SignalType>(), It.IsAny<string[]>()))
            .ReturnsAsync((SignalType type, string[] resourceIds) =>
                signals.Where(s => s.Type == type && resourceIds.Contains(s.ResourceId)).ToList());
        f.Worker.Setup(x => x.GetClusterAwareService<IMasterSignalService>()).Returns(service.Object);
    }

    private static SignalRecord Signal(RunnerFixture f, SignalType type, IDictionary<string, string>? data = null) => new()
    {
        ClusterId = f.ClusterId,
        Type = type,
        ResourceId = f.WorkerId,
        Data = data ?? new Dictionary<string, string>(),
        SentAt = DateTime.UtcNow,
        ExpiresAt = DateTime.UtcNow + JobMasterConstants.SignalsTimeToLive,
    };
}
