using JobMaster.Sdk.Models;
using JobMaster.RavenDB;
using JobMaster.RavenDB.Agents;
using JobMaster.RavenDB.Connections;
using JobMaster.RavenDB.Master;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc;
using Microsoft.Extensions.DependencyInjection;
using Raven.Client.Documents;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Testcontainers.RavenDb;
using JobMaster.Sdk.Repositories;

namespace JobMaster.IntegrationTests.Fixtures.RepoConformance;

/// <summary>
/// Standalone RavenDB conformance fixture, deliberately separate from <see cref="RepoConformanceBootstrap"/>
/// and the "RepoConformance" collection the 3 SQL providers share. Registering a RavenDB cluster into that
/// shared bootstrap would require <c>StartJobMasterRuntimeAsync()</c>, which starts background runners for
/// every registered cluster -- this fixture doesn't need those, and avoiding the call also means it must
/// separately mirror the one-time setup steps <c>RavenDbJobMasterRuntimeSetup</c> would otherwise perform
/// (currently: the Message collection's static index, see the <c>RavenDbMessageIndexes.DeployAsync</c>
/// call below -- database provisioning is still handled manually here too). This fixture instead builds
/// its own cluster and resolves repositories directly via
/// <see cref="JobMasterClusterAwareComponentFactories.GetFactory"/>, which is plain DI
/// (<c>GetRequiredService</c>) with no dependency on the runtime having been started. Fold this into
/// <see cref="RepoConformanceBootstrap"/> once this fixture no longer needs to diverge from a real
/// <c>StartJobMasterRuntimeAsync()</c> startup at all.
/// </summary>
public sealed class RavenDbRepositoryFixture : RepositoryFixtureBase
{
    private const string ClusterIdValue = "RT-RavenDb-1";
    private const string OtherClusterIdValue = "RT-RavenDb-2";
    private const string AgentConnectionName = "AgentForRepoTests-RavenDb-1";

    private RavenDbContainer container = null!;
    private ServiceProvider serviceProvider = null!;

    internal override string ClusterId { get; set; } = ClusterIdValue;

    internal override AgentConnectionIdRecord AgentConnectionId { get; set; } = null!;

    internal override IMasterJobsRepository MasterJobs { get; set; } = null!;

    internal override IMasterRecurringSchedulesRepository MasterRecurringSchedules { get; set; } = null!;

    internal override IMasterGenericRecordRepository MasterGenericRecords { get; set; } = null!;

    internal override IMasterDistributedLockerRepository MasterDistributedLocker { get; set; } = null!;

    internal override IMasterLogsRepository MasterLogs { get; set; } = null!;
    internal override IMasterClockRepository MasterClock { get; set; } = null!;

    internal override IMasterJobsRepository OtherClusterMasterJobs { get; set; } = null!;

    internal override IMasterRecurringSchedulesRepository OtherClusterMasterRecurringSchedules { get; set; } = null!;

    // Agent-side fingerprint resolver isn't part of RepositoryFixtureBase's contract either -- this fixture
    // only registers the master side of UseRavenDB, so RegisterForAgent never runs and there's no
    // DI-resolved IAgentFingerprintResolver available. RavenDbAgentRawFingerprintResolverConformanceTests constructs the
    // resolver directly instead (same document store, no full agent-connection DI wiring needed).
    internal IRavenDbDocumentStoreManager DocumentStoreManager { get; private set; } = null!;
    internal string ConnectionString { get; private set; } = string.Empty;

    internal override IAgentRawMessagesDispatcherRepository AgentMessages { get; set; } = null!;

    public override async Task InitializeAsync()
    {
        // Must track the RavenDB.Client package's major version (7.x) -- a mismatched server major
        // version (e.g. 5.4) rejects this client's request bodies with a binary/JSON protocol mismatch.
        container = new RavenDbBuilder().WithImage("ravendb/ravendb:7.2-ubuntu-latest").Build();
        await container.StartAsync();

        // Master and agent deliberately use separate databases (not just separate collection prefixes on
        // one shared database) -- this cluster is non-standalone, so the same-database shortcut standalone
        // legitimately relies on would otherwise risk silently masking a bug that only manifests when the
        // master's and an agent's own state are genuinely independent.
        const string masterDatabase = "RepoConformanceTests";
        const string agentDatabase = "RepoConformanceTestsAgent";
        var connectionString = $"Urls={container.GetConnectionString()};Database={masterDatabase}";
        var agentConnectionString = $"Urls={container.GetConnectionString()};Database={agentDatabase}";

        using (var bootstrapStore = new DocumentStore { Urls = [container.GetConnectionString()] })
        {
            bootstrapStore.Initialize();
            bootstrapStore.Maintenance.Server.Send(new CreateDatabaseOperation(new DatabaseRecord(masterDatabase)));
            bootstrapStore.Maintenance.Server.Send(new CreateDatabaseOperation(new DatabaseRecord(agentDatabase)));
        }

        var services = new ServiceCollection();
        services.AddJobMasterCluster(ClusterIdValue, cfg =>
        {
            cfg.UseRavenDB(connectionString);
            cfg.AddAgentConnectionConfig(AgentConnectionName)
                .UseRavenDB(agentConnectionString);
            cfg.Mode(ClusterMode.Active);
        });
        // Same master database, another cluster id: only used to prove queries are scoped to their own cluster.
        services.AddJobMasterCluster(OtherClusterIdValue, cfg =>
        {
            cfg.UseRavenDB(connectionString);
            cfg.AddAgentConnectionConfig(AgentConnectionName)
                .UseRavenDB(agentConnectionString);
            cfg.Mode(ClusterMode.Active);
        });
        serviceProvider = services.BuildServiceProvider();

        // Deliberately no StartJobMasterRuntimeAsync() call -- see the class doc above.
        var factory = JobMasterClusterAwareComponentFactories.GetFactory(ClusterId);
        MasterDistributedLocker = factory.GetMasterRepository<IMasterDistributedLockerRepository>();
        MasterGenericRecords = factory.GetMasterRepository<IMasterGenericRecordRepository>();
        MasterLogs = factory.GetMasterRepository<IMasterLogsRepository>();
        MasterClock = factory.GetMasterRepository<IMasterClockRepository>();
        MasterJobs = factory.GetMasterRepository<IMasterJobsRepository>();
        MasterRecurringSchedules = factory.GetMasterRepository<IMasterRecurringSchedulesRepository>();

        var otherFactory = JobMasterClusterAwareComponentFactories.GetFactory(OtherClusterIdValue);
        OtherClusterMasterJobs = otherFactory.GetMasterRepository<IMasterJobsRepository>();
        OtherClusterMasterRecurringSchedules = otherFactory.GetMasterRepository<IMasterRecurringSchedulesRepository>();

        ConnectionString = connectionString;
        // ClusterServiceProvider, not the fixture's own outer serviceProvider -- ClusterIocRegistration
        // builds its own inner ServiceCollection per cluster (see ClusterIocRegistration.ClusterServices),
        // separate from the container AddJobMasterCluster's caller builds.
        DocumentStoreManager = factory.ClusterServiceProvider.GetRequiredService<IRavenDbDocumentStoreManager>();

        var agentConfig = JobMasterClusterConnectionConfig
            .Get(ClusterId, includeNotReady: true)
            .TryGetAgentConnectionConfig(AgentConnectionName);
        if (agentConfig == null)
        {
            throw new Exception($"Agent config '{AgentConnectionName}' not found for cluster '{ClusterId}'.");
        }

        var rawRepo = factory.ClusterServiceProvider
            .GetRequiredKeyedService<IAgentRawMessagesDispatcherRepository>(
                ClusterServiceKeys.GetAgentRawJobsDispatcherProcessingKey(RavenDbRepositoryConstants.RepoType));
        rawRepo.Initialize(agentConfig.Id, agentConfig.TransportConfig);
        AgentMessages = rawRepo;

        // Normally deployed by RavenDbJobMasterRuntimeSetup.OnBeforeStartAsync, which this fixture
        // deliberately never invokes (see the class doc above) -- without it, RavenDbRawMessagesDispatcherRepository's
        // queries (which target this index by name) throw IndexDoesNotExistException.
        var messageCollectionName = agentConfig.TransportConfig.GetCollectionPrefix() + RavenDbCollectionNames.Message;
        await RavenDbMessageIndexes.DeployAsync(DocumentStoreManager.GetOrCreateStore(agentConnectionString), messageCollectionName);

        // Same reasoning, for AcquireAndFetchAsync's static index -- lives in the master database.
        var clusterConfig = JobMasterClusterConnectionConfig.Get(ClusterId, includeNotReady: true);
        var jobCollectionName = clusterConfig.GetCollectionPrefix() + RavenDbCollectionNames.Job;
        await RavenDbJobIndexes.DeployAsync(DocumentStoreManager.GetOrCreateStore(connectionString), jobCollectionName);

        AgentConnectionId = new AgentConnectionIdRecord(ClusterId, AgentConnectionName);
    }

    public override async Task DisposeAsync()
    {
        if (serviceProvider != null)
        {
            await serviceProvider.DisposeAsync();
        }

        if (container != null)
        {
            await container.DisposeAsync();
        }
    }
}
