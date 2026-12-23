using JobMaster.Sdk.Models;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.SqlServer;
using JobMaster.SqlServer.Agents;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Ioc;
using JobMaster.Sdk.Repositories;

namespace JobMaster.IntegrationTests.Fixtures.RepoConformance;

public class SqlServerRepositoryFixture : RepositoryFixtureBase
{
    internal override string ClusterId { get; set; } = RepoConformanceBootstrap.SqlServerClusterId;

    internal override AgentConnectionIdRecord AgentConnectionId { get; set; } = null!;

    internal override IMasterJobsRepository MasterJobs { get; set; } = null!;
    internal override IMasterRecurringSchedulesRepository MasterRecurringSchedules { get; set; } = null!;
    internal override IMasterGenericRecordRepository MasterGenericRecords { get; set; } = null!;
    internal override IMasterDistributedLockerRepository MasterDistributedLocker { get; set; } = null!;
    internal override IMasterLogsRepository MasterLogs { get; set; } = null!;
    internal override IMasterClockRepository MasterClock { get; set; } = null!;
    internal override IMasterJobsRepository OtherClusterMasterJobs { get; set; } = null!;
    internal override IMasterRecurringSchedulesRepository OtherClusterMasterRecurringSchedules { get; set; } = null!;

    internal override IAgentRawMessagesDispatcherRepository AgentMessages { get;  set; } = null!;

    public override async Task InitializeAsync()
    {
        // The shared runtime (all 3 providers' clusters, started once) is owned by
        // RepoConformanceBootstrap -- see its class doc for why this can't be done per-fixture.
        var bootstrap = await RepoConformanceBootstrap.GetInstanceAsync();
        await bootstrap.EnsureStartedAsync();

        var factory = JobMasterClusterAwareComponentFactories.GetFactory(ClusterId);

        MasterJobs = factory.GetMasterRepository<IMasterJobsRepository>();
        MasterRecurringSchedules = factory.GetMasterRepository<IMasterRecurringSchedulesRepository>();
        MasterGenericRecords = factory.GetMasterRepository<IMasterGenericRecordRepository>();
        MasterDistributedLocker = factory.GetMasterRepository<IMasterDistributedLockerRepository>();
        MasterLogs = factory.GetMasterRepository<IMasterLogsRepository>();
        MasterClock = factory.GetMasterRepository<IMasterClockRepository>();

        var otherFactory = JobMasterClusterAwareComponentFactories.GetFactory(RepoConformanceBootstrap.SqlServerOtherClusterId);
        OtherClusterMasterJobs = otherFactory.GetMasterRepository<IMasterJobsRepository>();
        OtherClusterMasterRecurringSchedules = otherFactory.GetMasterRepository<IMasterRecurringSchedulesRepository>();

        var agentConfig = JobMasterClusterConnectionConfig
            .Get(ClusterId, includeNotReady: true)
            .TryGetAgentConnectionConfig(RepoConformanceBootstrap.SqlServerAgentConnectionName);

        if (agentConfig == null)
        {
            throw new Exception($"Agent config '{RepoConformanceBootstrap.SqlServerAgentConnectionName}' not found for cluster '{ClusterId}'.");
        }

        var rawRepo = factory.ClusterServiceProvider
            .GetRequiredKeyedService<IAgentRawMessagesDispatcherRepository>(
                ClusterServiceKeys.GetAgentRawJobsDispatcherProcessingKey(SqlServerRepositoryConstants.RepoType)
                );
        rawRepo.Initialize(agentConfig.Id, agentConfig.TransportConfig);
        AgentMessages = rawRepo;

        AgentConnectionId = new AgentConnectionIdRecord(ClusterId, RepoConformanceBootstrap.SqlServerAgentConnectionName);
    }
}
