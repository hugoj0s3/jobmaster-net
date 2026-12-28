using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Background.Loaders;
using JobMaster.Engine.Background.Runners;
using JobMaster.Engine.Background.Runners.BucketLifeCycleControl;
using JobMaster.Engine.Background.Runners.CleanUpData;
using JobMaster.Engine.Background.Runners.DrainRunners;
using JobMaster.Engine.Background.Runners.JobAndRecurringScheduleLifeCycleControl;
using JobMaster.Engine.Background.Runners.JobsExecution;
using JobMaster.Engine.Background.Runners.Migration;
using JobMaster.Engine.Background.Runners.SavePendingJobs;
using JobMaster.Engine.Background.Runners.SavePendingRecurringSchedule;
using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Background;

/// <summary>The engine's runner and loader registrations; a later registration of the same role replaces them.</summary>
internal static class RunnerRegistrations
{
    /// <summary>The loaders, the cluster runners and the bucket runners tied to no repo type.</summary>
    public static void AddDefaults(IClusterIocRegistration registration)
    {
        registration.AddRunnersLoader<DefaultRunnersLoader>();

        registration.AddClusterRunner<IKeepAliveWorkerRunner, KeepAliveWorkerRunner>();
        registration.AddClusterRunner<IKeepAliveHostRunner, KeepAliveHostRunner>();
        registration.AddClusterRunner<IKeepAliveAgentConnectionRunner, KeepAliveAgentConnectionRunner>();

        registration.AddClusterRunner<IRecentlyInsertedScheduleRecurringJobsRunner, RecentlyInsertedScheduleRecurringJobsRunner>();
        registration.AddClusterRunner<IScheduleRecurringJobsRunner, ScheduleRecurringJobsRunner>();
        registration.AddClusterRunner<IStaticRecurringDefinitionsKeepAliveRunner, StaticRecurringDefinitionsKeepAliveRunner>();
        registration.AddClusterRunner<ICancelJobsFromRecurScheduleInactiveOrCanceledRunner, CancelJobsFromRecurScheduleInactiveOrCanceledRunner>();

        registration.AddClusterRunner<IAssignJobsToBucketsRunner, AssignJobsToBucketsRunner>();
        registration.AddClusterRunner<IHeldOnMasterDeadlineTimeoutJobsRunner, HeldOnMasterDeadlineTimeoutJobsRunner>();
        registration.AddClusterRunner<IWorkerStopCoordinatorRunner, WorkerStopCoordinatorRunner>();
        registration.AddClusterRunner<IDrainRunnersCoordinator, DrainRunnersCoordinator>();
        registration.AddClusterRunner<IAssignedLostBucketsRunner, AssignedLostBucketsRunner>();
        registration.AddClusterRunner<IMarkBucketAsLostRunner, MarkBucketAsLostRunner>();
        registration.AddClusterRunner<IDestroyReadyToDeleteBucketsRunner, DestroyReadyToDeleteBucketsRunner>();

        registration.AddClusterRunner<ICleanupDeadWorkerRunner, CleanupDeadWorkerRunner>();
        registration.AddClusterRunner<ICleanupDeadAgentConnectionsRunner, CleanupDeadAgentConnectionsRunner>();
        registration.AddClusterRunner<ICleanupDeadHostsRunner, CleanupDeadHostsRunner>();
        registration.AddClusterRunner<IDeleteExpiredGenericRecordsRunner, DeleteExpiredGenericRecordsRunner>();
        registration.AddClusterRunner<ICleanupSignalsRunner, CleanupSignalsRunner>();
        registration.AddClusterRunner<IDeleteOldFinalJobsRunner, DeleteOldFinalJobsRunner>();
        registration.AddClusterRunner<IDeleteOldInactiveRecurringSchedulesRunner, DeleteOldInactiveRecurringSchedulesRunner>();
        registration.AddClusterRunner<IDeleteOldLogsRunner, DeleteOldLogsRunner>();

        registration.AddClusterRunner<IMigrateJobsRunner, MigrateJobsRunner>();
        registration.AddClusterRunner<IMigrateRecurringSchedulesRunner, MigrateRecurringSchedulesRunner>();

        // Asks the dispatcher service whether the bucket still has messages, which covers both sides of a connection.
        registration.AddClusterRunner<IMarkBucketReadyToDeleteRunner, MarkBucketReadyToDeleteRunner>();
    }

    /// <summary>The bucket runner roles every repo type an agent connection uses must register.</summary>
    public static readonly IReadOnlyList<Type> RepoTypeBucketRunnerRoles = new[]
    {
        typeof(ISavePendingJobsRunner),
        typeof(ISaveRecurringSchedulerRunner),
        typeof(IDrainSavePendingJobsRunner),
        typeof(IDrainSavePendingRecurringScheduleRunner),
        typeof(IJobsExecutionRunner),
        typeof(IDrainProcessingJobsRunner),
    };

    /// <summary>One message per bucket runner role that <paramref name="connection"/>'s repo types don't register.</summary>
    public static IEnumerable<string> FindMissingBucketRunners(
        IJobMasterClusterAwareComponentFactory componentFactory, JobMasterAgentConnectionConfig connection)
    {
        foreach (var role in RepoTypeBucketRunnerRoles)
        {
            var repoType = JobMasterBackgroundAgentWorker.BucketRunnerRepoType(role, connection)!;
            if (!componentFactory.HasBucketRunner(role, repoType))
            {
                yield return $"Agent connection '{connection.Name}' needs a {role.Name} for repo type '{repoType}', and none is registered. " +
                             "The provider registers its bucket runners in RegisterAgent, for example with UsePollingBucketRunners().";
            }
        }
    }

    /// <summary>The polling bucket runners, for buckets whose agent connection uses <paramref name="repoType"/>.</summary>
    public static void AddPollingBucketRunners(IClusterIocRegistration registration, string repoType)
    {
        registration.AddBucketRunner<ISavePendingJobsRunner, PollingSavePendingJobsRunner>(repoType);
        registration.AddBucketRunner<ISaveRecurringSchedulerRunner, PollingSaveRecurringScheduleRunner>(repoType);
        registration.AddBucketRunner<IDrainSavePendingJobsRunner, PollingDrainSavePendingJobsRunner>(repoType);
        registration.AddBucketRunner<IDrainSavePendingRecurringScheduleRunner, PollingDrainSavePendingRecurringScheduleRunner>(repoType);
        registration.AddBucketRunner<IJobsExecutionRunner, PollingJobsExecutionRunner>(repoType);
        registration.AddBucketRunner<IDrainProcessingJobsRunner, PollingDrainProcessingJobsRunner>(repoType);
    }
}
