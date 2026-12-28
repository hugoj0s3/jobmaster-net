using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Background.Loaders;

/// <summary>
/// The engine's runners for the cluster mode and the worker mode. The worker starts the heartbeats and creates its
/// buckets before any loader runs.
/// </summary>
internal sealed class DefaultRunnersLoader : IRunnersLoader
{
    public async Task LoadAsync(IJobMasterBackgroundAgentWorker worker)
    {
        // Every worker, whatever the modes: a stop signal must reach it.
        await worker.StartRunnerAsync<IWorkerStopCoordinatorRunner>();

        switch (worker.ClusterMode)
        {
            case ClusterConfigurationRecordMode.Migrating:
                await LoadMigratingAsync(worker);
                break;
            case ClusterConfigurationRecordMode.Archived:
                await LoadArchivedAsync(worker);
                break;
            default:
                await LoadActiveAsync(worker);
                break;
        }
    }

    // Active is the only cluster mode where worker mode drives what loads.
    private static async Task LoadActiveAsync(IJobMasterBackgroundAgentWorker worker)
    {
        if (worker.Mode == AgentWorkerRecordMode.Coordinator)
        {
            await StartCoordinatorRunnersAsync(worker);
            return;
        }

        await StartAgentConnectionRunnersAsync(worker);

        if (worker.Mode.IsFullOr(AgentWorkerMode.Execution))
        {
            await StartExecutionRunnersAsync(worker);
        }

        if (worker.Mode == AgentWorkerRecordMode.Full)
        {
            await StartCoordinatorRunnersAsync(worker);
            await StartDrainRunnersAsync(worker);
        }

        if (worker.Mode == AgentWorkerRecordMode.Drain)
        {
            await StartDrainRunnersAsync(worker);
            await StartDrainMaintenanceRunnersAsync(worker);
        }
    }

    // Archive clusters never dispatch or schedule jobs, so the bucket-assignment/scheduling coordinator
    // runners would be permanent no-ops here — only the deletion/cleanup runners and the migrate runners apply.
    // The migrate runners move jobs/schedules that landed after the switch to Archived (the scheduler's mode check
    // isn't atomic with its write) to the stored TargetActiveClusterId. Jobs still in buckets of dead workers get
    // there too: their buckets are marked Lost and the deadline runner returns them to OnMaster. Lost buckets aren't
    // drained (no Drain/Full worker on Archived). Coordinator and Full workers both get here (Full behaves exactly
    // like Coordinator on an Archived cluster — see ValidateClusterDefinitions' ActsAsCoordinator check).
    private static async Task LoadArchivedAsync(IJobMasterBackgroundAgentWorker worker)
    {
        await worker.StartRunnerAsync<IDeleteExpiredGenericRecordsRunner>();
        await worker.StartRunnerAsync<ICleanupSignalsRunner>();
        await worker.StartRunnerAsync<IDeleteOldFinalJobsRunner>();
        await worker.StartRunnerAsync<IDeleteOldInactiveRecurringSchedulesRunner>();
        await worker.StartRunnerAsync<IDeleteOldLogsRunner>();
        await worker.StartRunnerAsync<IMarkBucketAsLostRunner>();
        await worker.StartRunnerAsync<IHeldOnMasterDeadlineTimeoutJobsRunner>();
        await StartMigrationRunnersAsync(worker);
    }

    // Migrating clusters may still have real buckets/workers left over from before the mode flip
    // (the online-migration scenario), so the full coordinator runner set is reused as-is —
    // AssignJobsToBucketsRunner/ScheduleRecurringJobsRunner are already self-gated to ClusterMode.Active
    // internally, so they no-op here rather than needing to be excluded. Coordinator-mode workers have
    // no agent connection (enforced by ValidateClusterDefinitions) and stop after that; Drain/Full workers continue
    // on to drain out any pre-existing buckets, at a pace matching how busy that mode already is
    // elsewhere (fast for Drain, slower for Full, same intervals used on an Active cluster).
    private static async Task LoadMigratingAsync(IJobMasterBackgroundAgentWorker worker)
    {
        await StartCoordinatorRunnersAsync(worker);
        await StartMigrationRunnersAsync(worker);

        if (worker.Mode != AgentWorkerRecordMode.Coordinator)
        {
            await StartAgentConnectionRunnersAsync(worker);
            await StartDrainRunnersAsync(worker);
        }
    }

    private static async Task StartAgentConnectionRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        // Runs in Full, Execution, and Drain modes — excluded from Coordinator since it never
        // saves recurring schedules and therefore never populates the queue.
        // Consumes the in-memory queue fed by save runners (execution and drain paths) after
        // activating a schedule, triggering immediate next-job scheduling.
        // ScheduleRecurringJobsRunner (coordinator) remains the fallback for schedules not
        // caught by this fast path.
        await worker.StartRunnerAsync<IRecentlyInsertedScheduleRecurringJobsRunner>();
    }

    private static async Task StartExecutionRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        foreach (var bucket in worker.Buckets)
        {
            await worker.StartBucketRunnerAsync<ISavePendingJobsRunner>(bucket);
            await worker.StartBucketRunnerAsync<IJobsExecutionRunner>(bucket);
            await worker.StartBucketRunnerAsync<ISaveRecurringSchedulerRunner>(bucket);
        }
    }

    private static async Task StartCoordinatorRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        await worker.StartRunnerAsync<IAssignJobsToBucketsRunner>();
        await worker.StartRunnerAsync<IHeldOnMasterDeadlineTimeoutJobsRunner>();
        await worker.StartRunnerAsync<IMarkBucketAsLostRunner>();
        await worker.StartRunnerAsync<IDestroyReadyToDeleteBucketsRunner>();
        await worker.StartRunnerAsync<IAssignedLostBucketsRunner>(TimeSpan.FromMinutes(1));
        await worker.StartRunnerAsync<ICleanupDeadWorkerRunner>();
        await worker.StartRunnerAsync<IScheduleRecurringJobsRunner>();
        await worker.StartRunnerAsync<IDeleteExpiredGenericRecordsRunner>();
        await worker.StartRunnerAsync<ICleanupSignalsRunner>();
        await worker.StartRunnerAsync<IDeleteOldFinalJobsRunner>();
        await worker.StartRunnerAsync<IDeleteOldInactiveRecurringSchedulesRunner>();
        await worker.StartRunnerAsync<IStaticRecurringDefinitionsKeepAliveRunner>();
        await worker.StartRunnerAsync<ICancelJobsFromRecurScheduleInactiveOrCanceledRunner>();
        await worker.StartRunnerAsync<IDeleteOldLogsRunner>();
        await worker.StartRunnerAsync<ICleanupDeadAgentConnectionsRunner>();
        await worker.StartRunnerAsync<ICleanupDeadHostsRunner>();
    }

    private static async Task StartDrainRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        // A Full worker is busy with its own buckets, so it drains at a slower pace than a Drain worker.
        var interval = worker.Mode == AgentWorkerRecordMode.Full ? TimeSpan.FromMinutes(1) : TimeSpan.FromSeconds(10);

        await worker.StartRunnerAsync<IDrainRunnersCoordinator>(interval);
        await worker.StartRunnerAsync<IAssignedLostBucketsRunner>(interval);
    }

    private static async Task StartDrainMaintenanceRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        await worker.StartRunnerAsync<IMarkBucketAsLostRunner>(TimeSpan.FromSeconds(30));
        await worker.StartRunnerAsync<IDestroyReadyToDeleteBucketsRunner>();
    }

    private static async Task StartMigrationRunnersAsync(IJobMasterBackgroundAgentWorker worker)
    {
        await worker.StartRunnerAsync<IMigrateJobsRunner>();
        await worker.StartRunnerAsync<IMigrateRecurringSchedulesRunner>();
    }
}
