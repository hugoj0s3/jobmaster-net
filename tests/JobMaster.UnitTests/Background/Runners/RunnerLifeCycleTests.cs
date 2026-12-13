using System.Diagnostics;
using FluentAssertions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Sdk.Runners;

namespace JobMaster.UnitTests.Background.Runners;

/// <summary>
/// <see cref="RunnerLifeCycle"/> stop lifecycle: cleanup (<c>OnStopAsync</c>) runs exactly once, in the runner's own
/// task, and a stop from inside the runner never waits on itself.
/// </summary>
public class RunnerLifeCycleTests
{
    // A bucket runner with no bucket: its end doesn't stop the worker and hands nothing over.
    private sealed class TestRunner : BucketRunner
    {
        private readonly IJobMasterBackgroundAgentWorker worker;
        private readonly bool stopFromTick;
        public int StopCount;
        public readonly TaskCompletionSource<bool> Ticked = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TimeSpan? SelfStopElapsed;

        public TestRunner(IJobMasterBackgroundAgentWorker worker, bool stopFromTick) : base(worker)
        {
            this.worker = worker;
            this.stopFromTick = stopFromTick;
        }

        protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromMinutes(1);

        public override async Task<OnTickResult> OnTickAsync(CancellationToken ct)
        {
            if (stopFromTick)
            {
                var sw = Stopwatch.StartNew();
                await worker.StopRunnerAsync(this);
                SelfStopElapsed = sw.Elapsed;
            }

            Ticked.TrySetResult(true);
            // Long delay: an outside stop lands while the runner waits for its next tick.
            return OnTickResult.Success(TimeSpan.FromMinutes(1));
        }

        public override Task OnStopAsync()
        {
            Interlocked.Increment(ref StopCount);
            return Task.CompletedTask;
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var sw = Stopwatch.StartNew();
        while (!condition() && sw.Elapsed < TimeSpan.FromSeconds(5))
        {
            await Task.Delay(20);
        }
    }

    [Fact]
    public async Task StopRunnerAsync_FromOutside_RunsCleanupOnce_AndRemovesTheRunner()
    {
        var f = RunnerFixture.Create();
        var worker = f.Worker.Object;
        var runner = new TestRunner(worker, stopFromTick: false);

        await worker.StartRunnerAsync(runner);
        worker.Runners.Should().Contain(runner);
        await runner.Ticked.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var sw = Stopwatch.StartNew();
        await worker.StopRunnerAsync(runner);
        await worker.StopRunnerAsync(runner);

        sw.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "the runner was cancelled mid-delay and must end promptly");
        await WaitUntilAsync(() => runner.StopCount > 0);
        runner.StopCount.Should().Be(1);
        worker.Runners.Should().NotContain(runner);
    }

    [Fact]
    public async Task StopRunnerAsync_FromOwnTick_DoesNotWaitOnItself_AndRunsCleanupOnce()
    {
        var f = RunnerFixture.Create();
        var worker = f.Worker.Object;
        var runner = new TestRunner(worker, stopFromTick: true);

        await worker.StartRunnerAsync(runner);
        await runner.Ticked.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await WaitUntilAsync(() => runner.StopCount > 0);

        runner.SelfStopElapsed.Should().NotBeNull();
        runner.SelfStopElapsed!.Value.Should().BeLessThan(TimeSpan.FromSeconds(2), "waiting on its own task would take the 10 s stop timeout");
        runner.StopCount.Should().Be(1);
        worker.Runners.Should().NotContain(runner);
    }
}
