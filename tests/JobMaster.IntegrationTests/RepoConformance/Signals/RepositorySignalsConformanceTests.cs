using FluentAssertions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Services.Master;
using JobMaster.IntegrationTests.Fixtures.RepoConformance;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Utils;
using Xunit;

namespace JobMaster.IntegrationTests.RepoConformance.Signals;

/// <summary>
/// <see cref="MasterSignalService"/> against each master database: the signal groups' storage (the SQL providers keep
/// them in the <c>_runtime</c> tables), <c>Data</c> as one value, expiry and delete. Each read uses a new service, so
/// it loads from the database like another process would.
/// </summary>
public abstract class RepositorySignalsConformanceTests<TFixture>
    where TFixture : RepositoryFixtureBase
{
    protected TFixture Fixture { get; }

    protected RepositorySignalsConformanceTests(TFixture fixture)
    {
        Fixture = fixture;
    }

    [Fact]
    public async Task Send_ThenANewReader_GetsItBack_WithItsData()
    {
        var resourceId = NewResourceId();
        var expiresAt = DateTime.UtcNow.AddMinutes(10);
        await NewService().SendAsync(new SignalRecord
        {
            Type = SignalType.WorkerGracefulStop,
            ResourceId = resourceId,
            Data = new Dictionary<string, string> { ["GracePeriodSeconds"] = "300", ["Reason"] = "deploy: \"blue\"" },
            ExpiresAt = expiresAt,
        });

        var signals = await NewService().GetAsync(SignalType.WorkerGracefulStop, resourceId);

        signals.Should().ContainSingle();
        var signal = signals[0];
        signal.ResourceId.Should().Be(resourceId);
        signal.Type.Should().Be(SignalType.WorkerGracefulStop);
        signal.Data.Should().Equal(new Dictionary<string, string> { ["GracePeriodSeconds"] = "300", ["Reason"] = "deploy: \"blue\"" });
        signal.SentAt.Should().BeCloseTo(DateTime.UtcNow, TimeSpan.FromMinutes(1));
        signal.ExpiresAt.Should().BeCloseTo(expiresAt, TimeSpan.FromSeconds(1));
        (await NewService().GetAsync(SignalType.WorkerImmediateStop, resourceId)).Should().BeEmpty();
    }

    [Fact]
    public async Task SendAgain_ReplacesTheDataWhole()
    {
        var resourceId = NewResourceId();
        var sut = NewService();
        await sut.SendAsync(Signal(SignalType.JobAbort, resourceId, ("A", "1"), ("B", "2")));
        await sut.SendAsync(Signal(SignalType.JobAbort, resourceId, ("C", "3")));

        var signals = await NewService().GetAsync(SignalType.JobAbort, resourceId);

        signals.Should().ContainSingle();
        signals[0].Data.Should().Equal(new Dictionary<string, string> { ["C"] = "3" });
    }

    [Fact]
    public async Task Ack_DeletesOnlyThoseSignals()
    {
        var acked = NewResourceId();
        var kept = NewResourceId();
        var sut = NewService();
        await sut.SendAsync(Signal(SignalType.WorkerImmediateStop, acked));
        await sut.SendAsync(Signal(SignalType.WorkerImmediateStop, kept));

        await sut.AckAsync(SignalType.WorkerImmediateStop, new List<string> { acked, NewResourceId() });

        var signals = await NewService().GetAsync(SignalType.WorkerImmediateStop, acked, kept);
        signals.Select(x => x.ResourceId).Should().BeEquivalentTo(kept);
    }

    [Fact]
    public async Task AnExpiredSignal_IsNotLoaded()
    {
        var resourceId = NewResourceId();
        var signal = Signal(SignalType.JobAbort, resourceId);
        signal.ExpiresAt = DateTime.UtcNow.AddSeconds(1);
        await NewService().SendAsync(signal);

        await Task.Delay(TimeSpan.FromSeconds(2));

        (await NewService().GetAsync(SignalType.JobAbort, resourceId)).Should().BeEmpty();
    }

    // Own in-memory cache, so this reader loads from the database. Built by hand: the cluster's registered instance
    // keeps its copy for the whole run.
    private MasterSignalService NewService()
    {
        var factory = JobMasterClusterAwareComponentFactories.GetFactory(Fixture.ClusterId);
        var sentinel = factory.GetComponent<IMasterChangesSentinelService>();
        var logger = factory.GetComponent<IJobMasterLogger>();
        return new MasterSignalService(
            JobMasterClusterConnectionConfig.Get(Fixture.ClusterId, includeNotReady: true),
            Fixture.MasterGenericRecords,
            sentinel,
            factory.GetComponent<IClusterStorageExceptionClassifier>(),
            new SentinelRefreshedSnapshotFactory(new JobMasterInMemoryCache(), sentinel, logger));
    }

    private static string NewResourceId() => "r" + JobMasterRandomUtil.NewGuid4().ToString("N");

    private static SignalRecord Signal(SignalType type, string resourceId, params (string Key, string Value)[] data) => new()
    {
        Type = type,
        ResourceId = resourceId,
        Data = data.ToDictionary(x => x.Key, x => x.Value),
        ExpiresAt = DateTime.UtcNow.AddMinutes(10),
    };
}
