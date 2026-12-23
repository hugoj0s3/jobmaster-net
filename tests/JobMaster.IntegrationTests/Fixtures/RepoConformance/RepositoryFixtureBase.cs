using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Sdk.Repositories;

namespace JobMaster.IntegrationTests.Fixtures.RepoConformance;

public abstract class RepositoryFixtureBase : IAsyncLifetime
{
    internal abstract string ClusterId { get; set; }
    internal abstract AgentConnectionIdRecord AgentConnectionId { get; set; }

    internal abstract IMasterJobsRepository MasterJobs { get; set; }
    internal abstract IMasterRecurringSchedulesRepository MasterRecurringSchedules { get; set; }
    internal abstract IMasterGenericRecordRepository MasterGenericRecords { get; set; }
    internal abstract IMasterDistributedLockerRepository MasterDistributedLocker { get; set; }
    internal abstract IMasterLogsRepository MasterLogs { get; set; }
    internal abstract IMasterClockRepository MasterClock { get; set; }

    // A second cluster on the same database/tables (never started), to prove queries are scoped to their own cluster.
    internal abstract IMasterJobsRepository OtherClusterMasterJobs { get; set; }
    internal abstract IMasterRecurringSchedulesRepository OtherClusterMasterRecurringSchedules { get; set; }

    internal abstract IAgentRawMessagesDispatcherRepository AgentMessages { get;set;  }
    public abstract Task InitializeAsync();

    // Disposal of the shared runtime and all 3 databases is centralized in RepoConformanceBootstrap,
    // since JobMasterRuntime is a process-wide singleton all 3 provider fixtures share.
    public virtual Task DisposeAsync() => Task.CompletedTask;
}
