using FluentAssertions;
using JobMaster.Engine;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Background;
using JobMaster.Engine.Background.Loaders;
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Engine.Background.Runners.JobsExecution;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Ioc;
using JobMaster.Engine.Ioc.Setup;
using JobMaster.Postgres;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Services;
using JobMaster.Sdk.Cancellation;
using JobMaster.Sdk.Runners;
using Microsoft.Extensions.DependencyInjection;
using Moq;

namespace JobMaster.UnitTests.Background;

/// <summary>
/// Runner and loader registration: bucket runners resolve by repo type (the transport or execution side of a
/// connection), a later registration replaces an earlier one, startup validation names missing bucket roles, and
/// the default loaders start the same runners, in the same order and at the same intervals, as the worker did.
/// </summary>
public class RunnerRegistrationTests
{
    private static string UniqueClusterId() => $"Run-{Guid.NewGuid():N}"[..16];

    private static IJobMasterBackgroundAgentWorker Worker() => new Mock<IJobMasterBackgroundAgentWorker>().Object;

    private static void AddFakeBucketRunners<TImpl>(IClusterIocRegistration registration, string repoType, bool transport = true, bool execution = true)
        where TImpl : FakeBucketRunner
    {
        if (transport)
        {
            registration.AddBucketRunner<ISavePendingJobsRunner, TImpl>(repoType);
            registration.AddBucketRunner<ISaveRecurringSchedulerRunner, TImpl>(repoType);
            registration.AddBucketRunner<IDrainSavePendingJobsRunner, TImpl>(repoType);
            registration.AddBucketRunner<IDrainSavePendingRecurringScheduleRunner, TImpl>(repoType);
        }

        if (execution)
        {
            registration.AddBucketRunner<IJobsExecutionRunner, TImpl>(repoType);
            registration.AddBucketRunner<IDrainProcessingJobsRunner, TImpl>(repoType);
        }
    }

    // ── registration ─────────────────────────────────────────────────────────

    [Fact]
    public void AddBucketRunner_ResolvesTheRunnerRegisteredForEachRepoType()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        registration.AddBucketRunner<ISavePendingJobsRunner, FakeBucketRunner>("RepoA");
        registration.AddBucketRunner<ISavePendingJobsRunner, OtherFakeBucketRunner>("RepoB");
        var factory = registration.BuildFactory();

        factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker()).Should().BeOfType<FakeBucketRunner>();
        factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoB", Worker()).Should().BeOfType<OtherFakeBucketRunner>();
    }

    [Fact]
    public void AddBucketRunner_CreatesANewRunnerEachTime()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        registration.AddBucketRunner<ISavePendingJobsRunner, FakeBucketRunner>("RepoA");
        var factory = registration.BuildFactory();

        var first = factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker());
        var second = factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker());

        first.Should().NotBeSameAs(second);
    }

    [Fact]
    public void AddBucketRunner_LastRegistrationForARepoTypeWins()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        RunnerRegistrations.AddPollingBucketRunners(registration, "RepoA");
        registration.AddBucketRunner<ISavePendingJobsRunner, FakeBucketRunner>("RepoA");
        var factory = registration.BuildFactory();

        factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker()).Should().BeOfType<FakeBucketRunner>();
    }

    [Fact]
    public void CreateBucketRunner_UnregisteredRepoType_NamesTheRoleAndRepoType()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        var factory = registration.BuildFactory();

        var act = () => factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker());

        act.Should().Throw<InvalidOperationException>().WithMessage("*ISavePendingJobsRunner*'RepoA'*");
    }

    [Fact]
    public void AddClusterRunner_LastRegistrationWins()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        registration.AddClusterRunner<IKeepAliveWorkerRunner, FakeClusterRunner>();
        registration.AddClusterRunner<IKeepAliveWorkerRunner, OtherFakeClusterRunner>();
        var factory = registration.BuildFactory();

        factory.CreateRunner<IKeepAliveWorkerRunner>(Worker()).Should().BeOfType<OtherFakeClusterRunner>();
    }

    [Fact]
    public void AddRunnersLoader_LoadersComeInRegistrationOrder_TheDefaultFirst()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        RunnerRegistrations.AddDefaults(registration);
        registration.AddRunnersLoader<FakeRunnersLoader>();
        registration.AddRunnersLoader<OtherFakeRunnersLoader>();
        var factory = registration.BuildFactory();

        factory.GetRunnersLoaders().Select(l => l.GetType()).Should().Equal(
            typeof(DefaultRunnersLoader), typeof(FakeRunnersLoader), typeof(OtherFakeRunnersLoader));
    }

    [Fact]
    public void AddRunnersLoader_SameTypeTwice_IsAddedOnce()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        registration.AddRunnersLoader<FakeRunnersLoader>();
        registration.AddRunnersLoader<FakeRunnersLoader>();
        var factory = registration.BuildFactory();

        factory.GetRunnersLoaders().Should().ContainSingle().Which.Should().BeOfType<FakeRunnersLoader>();
    }

    [Fact]
    public void ProviderBuilder_AddsClusterRunnerAndLoader()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        RunnerRegistrations.AddDefaults(registration);
        var builder = new AgentProviderBuilder(registration, "RepoA");
        builder.AddClusterRunner<IKeepAliveWorkerRunner, FakeClusterRunner>();
        builder.AddRunnersLoader<FakeRunnersLoader>();
        var factory = registration.BuildFactory();

        factory.CreateRunner<IKeepAliveWorkerRunner>(Worker()).Should().BeOfType<FakeClusterRunner>();
        factory.GetRunnersLoaders().Select(l => l.GetType()).Should().Equal(typeof(DefaultRunnersLoader), typeof(FakeRunnersLoader));
    }

    [Fact]
    public void ClusterExtensions_RegistrationsApplyAfterTheEngineAndTheProviders()
    {
        var clusterId = UniqueClusterId();
        var builder = new ClusterConfigBuilder(clusterId, new ServiceCollection());
        builder.UsePostgresForMaster("Host=localhost;Database=master;Username=u;Password=p");

        ClusterExtensions.From(builder)
            .AddClusterRunner<IKeepAliveWorkerRunner, FakeClusterRunner>()
            .AddBucketRunner<ISavePendingJobsRunner, FakeBucketRunner>("Postgres")
            .AddRunnersLoader<FakeRunnersLoader>()
            .ConfigureServices((id, services) => services.AddSingleton(new ExtensionMarker(id)));
        builder.Finish();

        var factory = JobMasterClusterAwareComponentFactories.GetFactory(clusterId);
        factory.CreateRunner<IKeepAliveWorkerRunner>(Worker()).Should().BeOfType<FakeClusterRunner>();
        factory.CreateBucketRunner<ISavePendingJobsRunner>("Postgres", Worker()).Should().BeOfType<FakeBucketRunner>();
        factory.CreateBucketRunner<IJobsExecutionRunner>("Postgres", Worker()).Should().BeOfType<PollingJobsExecutionRunner>();
        factory.GetRunnersLoaders().Select(l => l.GetType()).Should().Equal(typeof(DefaultRunnersLoader), typeof(FakeRunnersLoader));
        factory.ClusterServiceProvider.GetRequiredService<ExtensionMarker>().ClusterId.Should().Be(clusterId);
    }

    [Fact]
    public void ClusterExtensions_From_NotASelector_Throws()
    {
        var act = () => ClusterExtensions.From(new object());

        act.Should().Throw<ArgumentException>().WithMessage("*isn't a JobMaster cluster selector*");
    }

    [Fact]
    public void AddDefaults_RegistersMarkBucketReadyToDeleteOncePerCluster()
    {
        var registration = new ClusterIocRegistration(UniqueClusterId(), new ServiceCollection());
        RunnerRegistrations.AddDefaults(registration);
        var factory = registration.BuildFactory();

        // A drain worker creates it for each bucket, so it needs no repository but the worker's services.
        var worker = new Mock<IJobMasterBackgroundAgentWorker>(MockBehavior.Loose);
        factory.CreateRunner<IMarkBucketReadyToDeleteRunner>(worker.Object).Should().BeOfType<MarkBucketReadyToDeleteRunner>();
    }

    [Fact]
    public void UsePollingBucketRunners_RegistersEveryBucketRoleForTheProviderRepoType()
    {
        var clusterId = UniqueClusterId();
        var registration = new ClusterIocRegistration(clusterId, new ServiceCollection());
        new AgentProviderBuilder(registration, "RepoA").UsePollingBucketRunners();
        var factory = registration.BuildFactory();

        var connection = NewClusterConfig(clusterId).AddSingle("a", "RepoA");

        RunnerRegistrations.FindMissingBucketRunners(factory, connection).Should().BeEmpty();
        factory.CreateBucketRunner<ISavePendingJobsRunner>("RepoA", Worker()).Should().BeOfType<PollingSavePendingJobsRunner>();
        factory.CreateBucketRunner<IDrainProcessingJobsRunner>("RepoA", Worker()).Should().BeOfType<PollingDrainProcessingJobsRunner>();
    }

    // ── repo type by side ────────────────────────────────────────────────────

    [Fact]
    public void BucketRunnerRepoType_HybridConnection_UsesTheSideOfTheRole()
    {
        var connection = NewClusterConfig(UniqueClusterId()).AddHybrid("h", transportRepoType: "RepoT", executionRepoType: "RepoE");

        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(ISavePendingJobsRunner), connection).Should().Be("RepoT");
        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(ISaveRecurringSchedulerRunner), connection).Should().Be("RepoT");
        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(IDrainSavePendingJobsRunner), connection).Should().Be("RepoT");
        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(IDrainSavePendingRecurringScheduleRunner), connection).Should().Be("RepoT");
        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(IJobsExecutionRunner), connection).Should().Be("RepoE");
        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(IDrainProcessingJobsRunner), connection).Should().Be("RepoE");
    }

    [Fact]
    public void BucketRunnerRepoType_RoleOnNeitherSide_IsNull()
    {
        var connection = NewClusterConfig(UniqueClusterId()).AddSingle("a", "RepoA");

        JobMasterBackgroundAgentWorker.BucketRunnerRepoType(typeof(IMarkBucketReadyToDeleteRunner), connection).Should().BeNull();
    }

    // ── startup validation ───────────────────────────────────────────────────

    [Fact]
    public void FindMissingBucketRunners_HybridWithoutExecutionRunners_NamesEachMissingRoleAndRepoType()
    {
        var clusterId = UniqueClusterId();
        var registration = new ClusterIocRegistration(clusterId, new ServiceCollection());
        AddFakeBucketRunners<FakeBucketRunner>(registration, "RepoT", execution: false);
        AddFakeBucketRunners<FakeBucketRunner>(registration, "RepoE", transport: false);
        registration.AddBucketRunner<IJobsExecutionRunner, FakeBucketRunner>("RepoT");
        var factory = registration.BuildFactory();

        var connection = NewClusterConfig(clusterId).AddHybrid("h", transportRepoType: "RepoT", executionRepoType: "RepoX");

        RunnerRegistrations.FindMissingBucketRunners(factory, connection).Should().BeEquivalentTo(
            "Agent connection 'h' needs a IJobsExecutionRunner for repo type 'RepoX', and none is registered. " +
            "The provider registers its bucket runners in RegisterAgent, for example with UsePollingBucketRunners().",
            "Agent connection 'h' needs a IDrainProcessingJobsRunner for repo type 'RepoX', and none is registered. " +
            "The provider registers its bucket runners in RegisterAgent, for example with UsePollingBucketRunners().");
    }

    [Fact]
    public void FindMissingBucketRunners_EveryRoleRegistered_IsEmpty()
    {
        var clusterId = UniqueClusterId();
        var registration = new ClusterIocRegistration(clusterId, new ServiceCollection());
        AddFakeBucketRunners<FakeBucketRunner>(registration, "RepoT", execution: false);
        AddFakeBucketRunners<FakeBucketRunner>(registration, "RepoE", transport: false);
        var factory = registration.BuildFactory();

        var connection = NewClusterConfig(clusterId).AddHybrid("h", transportRepoType: "RepoT", executionRepoType: "RepoE");

        RunnerRegistrations.FindMissingBucketRunners(factory, connection).Should().BeEmpty();
    }

    // ── default loader ───────────────────────────────────────────────────────
    // The worker starts the heartbeats and creates its buckets before the loaders; these are the runners after that.

    private static readonly BucketRecord[] TwoBuckets = { new() { Id = "b1" }, new() { Id = "b2" } };

    private static StartedRunner[] CoordinatorSet() => new[]
    {
        Started<IAssignJobsToBucketsRunner>(),
        Started<IHeldOnMasterDeadlineTimeoutJobsRunner>(),
        Started<IMarkBucketAsLostRunner>(),
        Started<IDestroyReadyToDeleteBucketsRunner>(),
        Started<IAssignedLostBucketsRunner>(TimeSpan.FromMinutes(1)),
        Started<ICleanupDeadWorkerRunner>(),
        Started<IScheduleRecurringJobsRunner>(),
        Started<IDeleteExpiredGenericRecordsRunner>(),
        Started<ICleanupSignalsRunner>(),
        Started<IDeleteOldFinalJobsRunner>(),
        Started<IDeleteOldInactiveRecurringSchedulesRunner>(),
        Started<IStaticRecurringDefinitionsKeepAliveRunner>(),
        Started<ICancelJobsFromRecurScheduleInactiveOrCanceledRunner>(),
        Started<IDeleteOldLogsRunner>(),
        Started<ICleanupDeadAgentConnectionsRunner>(),
        Started<ICleanupDeadHostsRunner>(),
    };

    private static StartedRunner[] ExecutionSet() => TwoBuckets.SelectMany(b => new[]
    {
        Started<ISavePendingJobsRunner>(bucketId: b.Id),
        Started<IJobsExecutionRunner>(bucketId: b.Id),
        Started<ISaveRecurringSchedulerRunner>(bucketId: b.Id),
    }).ToArray();

    private static StartedRunner[] DrainSet(int seconds) => new[]
    {
        Started<IDrainRunnersCoordinator>(TimeSpan.FromSeconds(seconds)),
        Started<IAssignedLostBucketsRunner>(TimeSpan.FromSeconds(seconds)),
    };

    private static StartedRunner[] MigrationSet() => new[]
    {
        Started<IMigrateJobsRunner>(),
        Started<IMigrateRecurringSchedulesRunner>(),
    };

    private static readonly StartedRunner RecentlyInserted = Started<IRecentlyInsertedScheduleRecurringJobsRunner>();

    public static IEnumerable<object[]> DefaultLoaderCases()
    {
        yield return Case(ClusterConfigurationRecordMode.Active, AgentWorkerRecordMode.Coordinator, CoordinatorSet());
        yield return Case(ClusterConfigurationRecordMode.Active, AgentWorkerRecordMode.Full,
            new[] { RecentlyInserted }.Concat(ExecutionSet()).Concat(CoordinatorSet()).Concat(DrainSet(60)));
        yield return Case(ClusterConfigurationRecordMode.Active, AgentWorkerRecordMode.Execution,
            new[] { RecentlyInserted }.Concat(ExecutionSet()));
        yield return Case(ClusterConfigurationRecordMode.Active, AgentWorkerRecordMode.Drain,
            new[] { RecentlyInserted }.Concat(DrainSet(10)).Concat(new[]
            {
                Started<IMarkBucketAsLostRunner>(TimeSpan.FromSeconds(30)),
                Started<IDestroyReadyToDeleteBucketsRunner>(),
            }));
        yield return Case(ClusterConfigurationRecordMode.Migrating, AgentWorkerRecordMode.Coordinator,
            CoordinatorSet().Concat(MigrationSet()));
        yield return Case(ClusterConfigurationRecordMode.Migrating, AgentWorkerRecordMode.Full,
            CoordinatorSet().Concat(MigrationSet()).Concat(new[] { RecentlyInserted }).Concat(DrainSet(60)));
        yield return Case(ClusterConfigurationRecordMode.Migrating, AgentWorkerRecordMode.Drain,
            CoordinatorSet().Concat(MigrationSet()).Concat(new[] { RecentlyInserted }).Concat(DrainSet(10)));
        yield return Case(ClusterConfigurationRecordMode.Archived, AgentWorkerRecordMode.Coordinator, new[]
        {
            Started<IDeleteExpiredGenericRecordsRunner>(),
            Started<ICleanupSignalsRunner>(),
            Started<IDeleteOldFinalJobsRunner>(),
            Started<IDeleteOldInactiveRecurringSchedulesRunner>(),
            Started<IDeleteOldLogsRunner>(),
            Started<IMarkBucketAsLostRunner>(),
            Started<IHeldOnMasterDeadlineTimeoutJobsRunner>(),
        }.Concat(MigrationSet()));

        // The stop runner comes first, on every worker.
        static object[] Case(ClusterConfigurationRecordMode clusterMode, AgentWorkerRecordMode mode, IEnumerable<StartedRunner> expected)
            => new object[] { clusterMode, mode, new[] { Started<IWorkerStopCoordinatorRunner>() }.Concat(expected).ToArray() };
    }

    [Theory]
    [MemberData(nameof(DefaultLoaderCases))]
    public async Task DefaultRunnersLoader_StartsTheRunnersForTheClusterAndWorkerMode(
        ClusterConfigurationRecordMode clusterMode, AgentWorkerRecordMode mode, StartedRunner[] expected)
    {
        // Buckets only exist for Full and Execution workers on an Active cluster; the loader starts runners for what it gets.
        var hasBuckets = clusterMode == ClusterConfigurationRecordMode.Active && mode is AgentWorkerRecordMode.Full or AgentWorkerRecordMode.Execution;
        var worker = new RecordingWorker
        {
            ClusterMode = clusterMode,
            Mode = mode,
            Buckets = hasBuckets ? TwoBuckets : Array.Empty<BucketRecord>(),
        };

        await new DefaultRunnersLoader().LoadAsync(worker);

        worker.Started.Should().Equal(expected);
    }

    [Fact]
    public async Task DefaultRunnersLoader_NeverStartsTheHeartbeats()
    {
        foreach (var clusterMode in Enum.GetValues<ClusterConfigurationRecordMode>())
        foreach (var mode in Enum.GetValues<AgentWorkerRecordMode>())
        {
            var worker = new RecordingWorker { ClusterMode = clusterMode, Mode = mode, Buckets = TwoBuckets };
            await new DefaultRunnersLoader().LoadAsync(worker);

            worker.Started.Select(r => r.Role).Should().NotContain(new[]
            {
                typeof(IKeepAliveWorkerRunner), typeof(IKeepAliveHostRunner), typeof(IKeepAliveAgentConnectionRunner),
            });
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────

    private static StartedRunner Started<TRole>(TimeSpan? interval = null, string? bucketId = null)
        => new(typeof(TRole), interval, bucketId);

    public sealed record StartedRunner(Type Role, TimeSpan? Interval, string? BucketId)
    {
        public override string ToString() => $"{Role.Name}{(Interval is null ? "" : $" every {Interval}")}{(BucketId is null ? "" : $" on {BucketId}")}";
    }

    private sealed class RecordingWorker : IJobMasterBackgroundAgentWorker
    {
        public List<StartedRunner> Started { get; } = new();

        public string ClusterId => "c";
        public IClusterConnectionConfig ClusterConnConfig => throw new NotSupportedException();
        public string AgentWorkerId => "w";
        public AgentWorkerRecordMode Mode { get; init; } = AgentWorkerRecordMode.Full;
        public ClusterConfigurationRecordMode ClusterMode { get; init; } = ClusterConfigurationRecordMode.Active;
        public string? AgentConnectionId => "c:a";
        public IReadOnlyList<BucketRecord> Buckets { get; init; } = Array.Empty<BucketRecord>();
        public IReadOnlyList<IJobMasterRunner> Runners => Array.Empty<IJobMasterRunner>();
        public string HostId => "h";
        public string? WorkerLane => null;
        public IReadOnlyDictionary<JobRecordPriority, int> BucketQty { get; } = new Dictionary<JobRecordPriority, int>();
        public int TransferBatchSize => 0;
        public int BucketBufferSize => 0;
        public TimeSpan BucketBufferLeadTime => TimeSpan.Zero;
        public double ParallelismFactor => 1;
        public StopControl StopControl => StopControl.None;
        public bool IsInitialized => false;
        public bool IsOnWarmUpTime() => false;
        public bool GracefulStopRequested => false;
        public DateTime? GracefulStopRequestedAt => null;
        public TimeSpan? GracefulStopPeriod => null;
        public bool StopImmediatelyRequested => false;
        public bool MarkedAsStopping => false;
        public Task MarkAsStoppingAsync() => Task.CompletedTask;

        // A loader only starts runners: it never asks the worker for services.
        public IWorkerClusterOperations WorkerClusterOperations => throw new NotSupportedException();
        public T GetClusterAwareService<T>() where T : class, IJobMasterClusterAwareService => throw new NotSupportedException();
        public T GetClusterAwareRepository<T>() where T : class => throw new NotSupportedException();
        public T GetClusterAwareComponent<T>() where T : class, IJobMasterClusterAwareComponent => throw new NotSupportedException();

        public Task StartRunnerAsync(IJobMasterRunner runner) => throw new NotSupportedException();

        public Task StopRunnerAsync(IJobMasterRunner runner) => Task.CompletedTask;
        public IJobsExecutionEngine? GetEngine(string bucketId) => throw new NotSupportedException();
        public IJobsExecutionEngine GetOrCreateEngine(StopControl runnerStopControl, JobRecordPriority priority, string bucketId) => throw new NotSupportedException();
        public IJobMasterRuntime? Runtime => null;
        public IServiceProvider MainServiceProvider => throw new NotSupportedException();
        public IJobMasterLogWriter Logger => throw new NotSupportedException();
        public Task StartAsync() => throw new NotSupportedException();
        public Task StopImmediatelyAsync() => throw new NotSupportedException();
        public void RequestGracefulStop(TimeSpan? period = null) => throw new NotSupportedException();
        public SemaphoreSlim BucketAwareSemaphoreSlim => throw new NotSupportedException();
        public SemaphoreSlim MainSemaphoreSlim => throw new NotSupportedException();
        public RunnerLifeCycleCollection RunnerLifeCycles => throw new NotSupportedException();
        public IJobSavePendingOperation CreateJobSavePendingOperation(string bucketId) => throw new NotSupportedException();
        public IRecurringScheduleSavePendingOperation CreateRecurringScheduleSavePendingOperation() => throw new NotSupportedException();
        public void RegisterRuntimeBucket(BucketRecord bucket) => throw new NotSupportedException();

        public Task StartRunnerAsync<TRunner>(TimeSpan? succeedInterval = null) where TRunner : class, IJobMasterRunner
        {
            Started.Add(new StartedRunner(typeof(TRunner), succeedInterval, null));
            return Task.CompletedTask;
        }

        public Task StartBucketRunnerAsync<TRunner>(BucketRecord bucket) where TRunner : class, IBucketRunner
        {
            Started.Add(new StartedRunner(typeof(TRunner), null, bucket.Id));
            return Task.CompletedTask;
        }
    }

    private static ClusterConfigFixture NewClusterConfig(string clusterId)
        => new(JobMasterClusterConnectionConfig.Create(clusterId, "RepoM", "conn"));

    private sealed record ClusterConfigFixture(JobMasterClusterConnectionConfig Config)
    {
        public JobMasterAgentConnectionConfig AddSingle(string name, string repoType)
        {
            Config.AddAgentConnectionString(name, "conn", repoType);
            return Config.GetAgentConnectionConfig(name);
        }

        public JobMasterAgentConnectionConfig AddHybrid(string name, string transportRepoType, string executionRepoType)
        {
            Config.AddHybridAgentConnectionConfig(name, "conn", transportRepoType, null, "conn", executionRepoType, null);
            return Config.GetAgentConnectionConfig(name);
        }
    }

    // Written with the SDK base classes only, as a provider or a pro version would.
    internal class FakeBucketRunner : BucketRunner,
        ISavePendingJobsRunner, ISaveRecurringSchedulerRunner, IDrainSavePendingJobsRunner,
        IDrainSavePendingRecurringScheduleRunner, IJobsExecutionRunner, IDrainProcessingJobsRunner
    {
        public FakeBucketRunner(IJobMasterBackgroundAgentWorker worker) : base(worker) { }

        protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(1);
        public override Task<OnTickResult> OnTickAsync(CancellationToken ct) => Task.FromResult(OnTickResult.Success(this));
    }

    internal sealed class OtherFakeBucketRunner : FakeBucketRunner
    {
        public OtherFakeBucketRunner(IJobMasterBackgroundAgentWorker worker) : base(worker) { }
    }

    internal class FakeClusterRunner : JobMasterRunner, IKeepAliveWorkerRunner
    {
        public FakeClusterRunner(IJobMasterBackgroundAgentWorker worker) : base(worker) { }

        protected override TimeSpan DefaultSucceedInterval => TimeSpan.FromSeconds(1);
        public override Task<OnTickResult> OnTickAsync(CancellationToken ct) => Task.FromResult(OnTickResult.Success(this));
    }

    internal sealed class OtherFakeClusterRunner : FakeClusterRunner
    {
        public OtherFakeClusterRunner(IJobMasterBackgroundAgentWorker worker) : base(worker) { }
    }

    internal class FakeRunnersLoader : IRunnersLoader
    {
        public Task LoadAsync(IJobMasterBackgroundAgentWorker worker) => Task.CompletedTask;
    }

    internal sealed class OtherFakeRunnersLoader : FakeRunnersLoader { }

    private sealed record ExtensionMarker(string ClusterId);
}
