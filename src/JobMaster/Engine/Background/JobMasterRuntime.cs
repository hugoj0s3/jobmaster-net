using JobMaster.Sdk.Runners;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Keys;
using JobMaster.Sdk.Services;
using System.Collections.Concurrent;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Extensions;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Engine.Abstractions.Jobs;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Cache;
using JobMaster.Sdk.Cancellation;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;
using Microsoft.Extensions.DependencyInjection;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;
using JobMaster.Sdk;
using JobMaster.Sdk.Utils.Clock;

namespace JobMaster.Engine.Background;

// Disposed by the app's container (registered by factory, so the container owns it), which stops the workers: in a
// hosted app that's when the host stops.
internal class JobMasterRuntime : IJobMasterRuntime, IAsyncDisposable, IDisposable
{
    private readonly List<JobMasterBackgroundAgentWorker> Workers = new List<JobMasterBackgroundAgentWorker>();

    // Values one StartAsync run computes and reads later in the same run; cleared when it ends.
    private readonly StartupState State = new StartupState();

    public bool Started { get; private set; } = false;
    public DateTime? StartedAt { get; private set; }

    public DateTime? StartingAt { get; private set; }

    public StopControl StopControl { get; }

    public JobMasterStopControlFactory StopControlFactory { get; }

    // Running jobs' 5 s plus the cleanup; leaves room in Docker's default 10 s for the loggers' final flush after it.
    internal static readonly TimeSpan ShutdownStopTimeout = JobMasterConstants.ImmediateStopTimeout;

    public IReadOnlyList<IJobMasterBackgroundAgentWorker> GetAllWorkers() =>
        new List<IJobMasterBackgroundAgentWorker>(Workers);

    public bool IsOnWarmUpTime()
    {
        return Started &&
               StartedAt.HasValue &&
               (DateTime.UtcNow - StartedAt.Value) <= TimeSpan.FromMinutes(2.5);
    }

    public JobMasterRuntime()
    {
        StopControlFactory = new JobMasterStopControlFactory(JobMasterConstants.ImmediateGracefulStopPeriod);
        StopControl = StopControlFactory.ForRoot();
    }

    public async Task StartAsync(IServiceProvider serviceProvider)
    {
        try
        {
            await DoStartAsync(serviceProvider);
        }
        finally
        {
            // Also after a failed start, so a retry doesn't see its values.
            State.Clear();
        }
    }


    private async Task DoStartAsync(IServiceProvider serviceProvider)
    {
        this.StartingAt = DateTime.UtcNow;
        if (serviceProvider == null) throw new ArgumentNullException(nameof(serviceProvider));

        if (Started)
        {
            throw new InvalidOperationException("JobMasterRuntime is already started");
        }

        using var scope = serviceProvider.CreateScope();

        ValidateClusterDefinitions(State.ValidationMessages);

        // All validation must complete before anything starts provisioning/side-effecting, and is reported as one list.
        var runtimeSetups = scope.ServiceProvider.GetServices<IJobMasterRuntimeSetup>().ToList();
        foreach (var runtimeSetup in runtimeSetups)
        {
            State.ValidationMessages.AddRange(await runtimeSetup.ValidateAsync(scope.ServiceProvider));
        }

        // Built now so a broken profile or definition fails here; saved after the workers start. No default means its
        // error is already in the list.
        var defaultClusterId = JobMasterClusterConnectionConfig.Default?.ClusterId;
        if (defaultClusterId != null)
        {
            var staticSchedules = StaticRecurringScheduleDefinitionsBuilder.Build(defaultClusterId, BootstrapBlueprintDefinitions.Clusters);
            State.ValidationMessages.AddRange(staticSchedules.Errors);
            State.StaticSchedules = staticSchedules.Definitions;
        }

        ThrowIfFailed(State.ValidationMessages);

        // Read-only, so before provisioning: nothing is created until every other check passed. Only once the
        // configuration is valid, so a misconfigured cluster is never queried.
        await ValidateArchivedStorageAsync();
        ThrowIfFailed(State.ValidationMessages);

        foreach (var runtimeSetup in runtimeSetups)
        {
            await runtimeSetup.OnBeforeStartAsync(scope.ServiceProvider);
        }

        // After provisioning (a provider may need its storage), before anything writes a time other processes read.
        var clockSkewUpdaters = CreateClockSkewUpdaters();
        foreach (var clockSkewUpdater in clockSkewUpdaters)
        {
            var clockSkewError = await clockSkewUpdater.UpdateAndValidateAsync();
            if (clockSkewError != null)
            {
                State.ValidationMessages.Add(clockSkewError);
            }
        }
        ThrowIfFailed(State.ValidationMessages);

        // After provisioning: it writes each agent's own fingerprint (get-or-create) and needs its tables. Still before
        // any save.
        await ValidateFingerprintAsync();
        ThrowIfFailed(State.ValidationMessages);

        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            var componentFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterCnnCfg.ClusterId);
            var agentComponentFactory = componentFactory.GetComponent<IAgentComponentFactory>();
            var masterConfigService = componentFactory.GetComponent<IMasterClusterConfigurationService>();
            var masterAgentConnectionService = componentFactory.GetComponent<IMasterAgentConnectionService>();
            var logger = componentFactory.GetComponent<IJobMasterLogger>();

            var clusterDefinition = BootstrapBlueprintDefinitions.Clusters.Single(c =>
                string.Equals(c.ClusterId, clusterCnnCfg.ClusterId, StringComparison.OrdinalIgnoreCase));

            var modelToSave = masterConfigService.GetFresh() ?? ClusterConfigurationMapper.Default(clusterCnnCfg.ClusterId);
            var isStandalone = clusterDefinition.IsStandalone ?? modelToSave.IsStandalone;

            var agentDefinitions = clusterDefinition.AgentConnections;
            foreach (var agentDefinition in agentDefinitions)
            {
                // Guaranteed by ClusterConfigBuilder.Finish, which registers a config per agent definition.
                var agentConfig = clusterCnnCfg.GetAgentConnectionConfig(agentDefinition.AgentConnectionName);
                
                // ValidateFingerprintAsync resolves one per agent definition of every cluster.
                // The agent connection id already includes the cluster id.
                if (!State.AgentFingerprints.TryGetValue(agentConfig.Id, out var fingerprint))
                    throw new InvalidOperationException($"Fingerprint not resolved for agent connection {agentDefinition.AgentConnectionName}.");

                // A protected connection fails on ValidateFingerprintAsync
                if (fingerprint.MasterFingerprint != null && fingerprint.MasterFingerprint != fingerprint.AgentFingerprint)
                {
                    logger.Warn(
                        $"Agent connection {agentDefinition.AgentConnectionName} fingerprint has changed, updating...");
                }

                await masterAgentConnectionService.SaveConnectionAsync(agentConfig.Id,
                    agentConfig.RepoType, fingerprint.AgentFingerprint, agentDefinition.ProtectConnectionChanges);
            }

            // An archived standalone cluster has no agent connection (ClusterConfigBuilder.Finish); the lookup below
            // would create it on demand.
            if (isStandalone && (clusterDefinition.ClusterMode ?? modelToSave.ClusterMode.ToPublic()) != ClusterMode.Archived)
            {
                var standaloneConfig = clusterCnnCfg.TryGetAgentConnectionConfig(JobMasterConstants.StandaloneAgentConnName);
                if (standaloneConfig != null)
                {
                    var fingerprintResolver = agentComponentFactory.GetFingerprintResolver(standaloneConfig.Id);
                    var fingerprint = await fingerprintResolver.GiveYourFingerprintAsync(clusterDefinition.ClusterId!, standaloneConfig.Id);
                    await masterAgentConnectionService.SaveConnectionAsync(standaloneConfig.Id, standaloneConfig.RepoType, fingerprint, protectChanges: false);
                }
            }

            if (clusterDefinition.Workers.Any(w => w.Mode.IsFullOr(AgentWorkerMode.Coordinator)))
            {
                var fallbackConfig = clusterCnnCfg.GetAgentConnectionConfig(JobMasterConstants.MasterFallbackAgentConnName);
                var fingerprintResolver = agentComponentFactory.GetFingerprintResolver(fallbackConfig.Id);
                var fingerprint = await fingerprintResolver.GiveYourFingerprintAsync(clusterDefinition.ClusterId!, fallbackConfig.Id);
                await masterAgentConnectionService.SaveConnectionAsync(fallbackConfig.Id, fallbackConfig.RepoType, fingerprint, protectChanges: false);
            }

            var workerDefinitions = clusterDefinition.Workers;

            modelToSave.DefaultJobTimeout = clusterDefinition.DefaultJobTimeout ?? modelToSave.DefaultJobTimeout;
            modelToSave.DefaultMaxOfRetryCount =
                clusterDefinition.DefaultMaxRetryCount ?? modelToSave.DefaultMaxOfRetryCount;
            // Informational, never read back. Only a process that executes jobs reports its retry settings: a
            // publisher or coordinator-only process would show settings no job runs under.
            if (workerDefinitions.Any(w => w.Mode.IsFullOr(AgentWorkerMode.Execution)))
            {
                var replacedLog = clusterCnnCfg.RetrySettings.ReplacedStoredSettingsLog(modelToSave.RetryDelays, modelToSave.RetryInterceptor);
                if (replacedLog != null)
                {
                    logger.Info(replacedLog, JobMasterLogCategory.Cluster, clusterCnnCfg.ClusterId);
                }

                modelToSave.RetryDelays = clusterCnnCfg.RetrySettings.Delays.ToList();
                modelToSave.RetryInterceptor = clusterCnnCfg.RetrySettings.InterceptorDescription;
            }
            modelToSave.IanaTimeZoneId = clusterDefinition.IanaTimeZoneId ?? modelToSave.IanaTimeZoneId;
            modelToSave.MaxMessageByteSize = clusterDefinition.MaxMessageByteSize ?? modelToSave.MaxMessageByteSize;
            modelToSave.AdditionalConfig = clusterDefinition.AdditionalConfig ?? modelToSave.AdditionalConfig;
            modelToSave.TransientThreshold = clusterDefinition.TransientThreshold ?? modelToSave.TransientThreshold;
            modelToSave.DataRetentionTtl = clusterDefinition.DataRetentionTtl ?? modelToSave.DataRetentionTtl;
            modelToSave.TargetArchivedClusterId = clusterDefinition.ResolveTargetArchivedClusterId(modelToSave.TargetArchivedClusterId);
            // Never cleared, only replaced: an archived cluster moves late jobs/schedules there.
            modelToSave.TargetActiveClusterId = clusterDefinition.TargetActiveClusterId ?? modelToSave.TargetActiveClusterId;
            modelToSave.ClusterMode = clusterDefinition.ClusterMode?.ToRecord() ?? modelToSave.ClusterMode;
            modelToSave.IsStandalone = isStandalone;

            if (clusterCnnCfg.MirrorLog == JsonlFileLogger.LogMirror)
            {
                JsonlFileLogger.AddLogger(clusterCnnCfg.ClusterId, clusterDefinition.MirrorLogFilePath!,
                    clusterDefinition.MirrorLogMaxBufferItems ?? 500, clusterDefinition.MirrorLogFlushInterval);
            }

            // Archived without a target holding unfinished data already failed in ValidateArchivedStorageAsync.
            masterConfigService.Save(modelToSave);

            // Startup never relies on the cached configuration: reading it fresh also updates the copy that the workers
            // and the scheduler read with Get().
            masterConfigService.GetFresh();

            if (modelToSave.ClusterMode == ClusterConfigurationRecordMode.Archived && !string.IsNullOrEmpty(modelToSave.TargetActiveClusterId))
            {
                // Every worker allowed on an Archived cluster acts as its Coordinator.
                if (!workerDefinitions.Any())
                {
                    logger.Warn(
                        $"Archived cluster '{clusterDefinition.ClusterId}' moves late jobs and recurring schedules to " +
                        $"'{modelToSave.TargetActiveClusterId}' only while a worker of it runs. This app has none;" +
                        "make sure one runs in an app that also configures that cluster.");
                }
                else if (JobMasterClusterAwareComponentFactories.TryGetFactory(modelToSave.TargetActiveClusterId!) == null)
                {
                    logger.Warn(
                        $"Archived cluster '{clusterDefinition.ClusterId}' moves late jobs and recurring schedules to " +
                        $"'{modelToSave.TargetActiveClusterId}', but that cluster isn't configured in this app. " +
                        "Configure it here, next to a worker of the archived cluster, or they stay on the archived cluster.");
                }
            }

            if (!isStandalone)
            {
                var bucketService = componentFactory.GetComponent<IMasterBucketsService>();
                var existingBuckets = await bucketService.QueryAllFreshAsync();

                // Create a drainer for standalone buckets. It can happen when a standalone cluster transitions to a non-standalone cluster.
                // workerDefinitions.Any() is to not add in publisher only app instance.
                if (existingBuckets.Any(x => x.IsStandaloneBucket(clusterDefinition.ClusterId!)) &&
                    workerDefinitions.Any())
                {
                    var lanes = existingBuckets.Where(x => x.IsStandaloneBucket(clusterDefinition.ClusterId!))
                        .Select(x => x.WorkerLane)
                        .Distinct(StringComparer.OrdinalIgnoreCase)
                        .ToList();

                    foreach (var lane in lanes)
                    {
                        var workerDefinition = new WorkerDefinition()
                        {
                            AgentConnectionName = JobMasterConstants.StandaloneAgentConnName,
                            WorkerName = "StandaloneDrainer",
                            WorkerLane = lane,
                            Mode = AgentWorkerMode.Drain,
                            ClusterId = clusterDefinition.ClusterId!,
                            TransferBatchSize = 1000,
                        };

                        var worker = await JobMasterBackgroundAgentWorker.CreateAsync(
                            serviceProvider,
                            workerDefinition);

                        Workers.Add(worker);
                    }
                }
            }

            foreach (var workerDefinition in workerDefinitions)
            {
                var worker = await JobMasterBackgroundAgentWorker.CreateAsync(
                    serviceProvider,
                    workerDefinition);

                Workers.Add(worker);
            }
        }

        foreach (var def in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            def.MarkAsReady();
        }

        foreach (var worker in Workers)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(100, 500)));

            await worker.StartAsync();
        }

        SaveStaticRecurringSchedules(State.StaticSchedules);

        Started = true;
        StartedAt = DateTime.UtcNow;

        foreach (var clockSkewUpdater in clockSkewUpdaters)
        {
            _ = Task.Run(() => clockSkewUpdater.RunPeriodicallyAsync(StopControl.StopToken));
        }

        BootstrapBlueprintDefinitions.Clear();

        await Task.Delay(TimeSpan.FromSeconds(1));
    }

    // One per cluster whose master provider can read the database time (IMasterClockRepository).
    private static List<JobMasterDbClockSkewUpdater> CreateClockSkewUpdaters()
    {
        var updaters = new List<JobMasterDbClockSkewUpdater>();
        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            var componentFactory = JobMasterClusterAwareComponentFactories.TryGetFactory(clusterCnnCfg.ClusterId);
            var repository = componentFactory?.ClusterServiceProvider.GetService<IMasterClockRepository>();
            if (componentFactory == null || repository == null)
            {
                continue;
            }

            updaters.Add(new JobMasterDbClockSkewUpdater(
                clusterCnnCfg.ClusterId, repository, componentFactory.GetComponent<IJobMasterLogger>()));
        }

        return updaters;
    }

    private static void ThrowIfFailed(IList<string> validationMessages)
    {
        if (validationMessages.Count > 0)
        {
            throw new InvalidOperationException(
                $"JobMasterRuntime failed validation:{Environment.NewLine}{string.Join(Environment.NewLine, validationMessages)}");
        }
    }
    
    private sealed class StartupState
    {
        public List<string> ValidationMessages { get; } = new List<string>();

        public IReadOnlyList<StaticRecurringScheduleDefinition> StaticSchedules { get; set; } =
            Array.Empty<StaticRecurringScheduleDefinition>();

        // By agent connection id, which already includes the cluster id.
        public Dictionary<string, ResolvedAgentFingerprint> AgentFingerprints { get; } =
            new Dictionary<string, ResolvedAgentFingerprint>(StringComparer.OrdinalIgnoreCase);

        public void Clear()
        {
            ValidationMessages.Clear();
            StaticSchedules = Array.Empty<StaticRecurringScheduleDefinition>();
            AgentFingerprints.Clear();
        }
    }

    /// <summary>An agent connection's fingerprint as saved on master and as resolved at startup.</summary>
    private sealed class ResolvedAgentFingerprint
    {
        public ResolvedAgentFingerprint(string clusterId, string agentConnectionId, string? masterFingerprint, string agentFingerprint)
        {
            ClusterId = clusterId;
            AgentConnectionId = agentConnectionId;
            MasterFingerprint = masterFingerprint;
            AgentFingerprint = agentFingerprint;
        }

        public string ClusterId { get; }
        public string AgentConnectionId { get; }

        /// <summary>The fingerprint saved on master; <c>null</c> when the connection isn't saved yet.</summary>
        public string? MasterFingerprint { get; }

        public string AgentFingerprint { get; }
    }

    /// <summary>
    /// An agent connection whose fingerprint changed while protected, for every cluster. Keeps the master's and the
    /// agent's fingerprint per agent connection in <see cref="State"/> for the save that follows.
    /// </summary>
    private async Task ValidateFingerprintAsync()
    {
        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            var componentFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterCnnCfg.ClusterId);
            var agentComponentFactory = componentFactory.GetComponent<IAgentComponentFactory>();
            var masterAgentConnectionService = componentFactory.GetComponent<IMasterAgentConnectionService>();

            var clusterDefinition = BootstrapBlueprintDefinitions.Clusters.Single(c =>
                string.Equals(c.ClusterId, clusterCnnCfg.ClusterId, StringComparison.OrdinalIgnoreCase));

            foreach (var agentDefinition in clusterDefinition.AgentConnections)
            {
                var agentConfig = clusterCnnCfg.GetAgentConnectionConfig(agentDefinition.AgentConnectionName);
                var masterConnection = await masterAgentConnectionService.GetConnectionAsync(
                    agentConfig.Id, useCache: false);

                var fingerprintResolver = agentComponentFactory.GetFingerprintResolver(agentConfig.Id);
                var agentFingerprint = await fingerprintResolver.GiveYourFingerprintAsync(agentDefinition.ClusterId, agentConfig.Id);

                if (!RepoTypeAndFingerprintUtil.IsValid(agentConfig.RepoType, agentFingerprint))
                {
                    throw new InvalidOperationException(
                        $"Agent connection '{agentDefinition.AgentConnectionName}' has an invalid repository type ('{agentConfig.RepoType}') or fingerprint ('{agentFingerprint}').");
                }

                State.AgentFingerprints[agentConfig.Id] 
                    = new ResolvedAgentFingerprint(clusterCnnCfg.ClusterId, agentConfig.Id, masterConnection?.Fingerprint, agentFingerprint);

                if (agentDefinition.ProtectConnectionChanges &&
                    masterConnection != null &&
                    masterConnection.Fingerprint != agentFingerprint)
                {
                    State.ValidationMessages.Add(
                        $"Agent connection {agentDefinition.AgentConnectionName} fingerprint has changed, " +
                        $"please ensure the connection {agentDefinition.AgentConnectionName} is not modified.");
                }
            }
        }
    }

    /// <summary>
    /// Prevents lost jobs: refuses to start an archived cluster without a target that still holds unfinished jobs or
    /// recurring schedules. An archived cluster runs nothing, and without a target nothing moves them elsewhere, so they
    /// would never run and nobody would be told. With a target, the migrate runners move them to it, so that cluster is
    /// not checked.
    /// Read-only, and runs before provisioning: a schema that doesn't exist yet holds nothing.
    /// </summary>
    private async Task ValidateArchivedStorageAsync()
    {
        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            var componentFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterCnnCfg.ClusterId);
            var masterConfigService = componentFactory.GetComponent<IMasterClusterConfigurationService>();

            var clusterDefinition = BootstrapBlueprintDefinitions.Clusters.Single(c =>
                string.Equals(c.ClusterId, clusterCnnCfg.ClusterId, StringComparison.OrdinalIgnoreCase));

            // Same resolution as the save that follows.
            var stored = GetFreshClusterConfig(componentFactory, masterConfigService);
            var clusterMode = clusterDefinition.ClusterMode ?? stored?.ClusterMode.ToPublic();
            var targetActiveClusterId = clusterDefinition.TargetActiveClusterId ?? stored?.TargetActiveClusterId;
            if (clusterMode == ClusterMode.Archived && string.IsNullOrEmpty(targetActiveClusterId))
            {
                var archivedError = await CheckArchivedHoldsOnlyFinalDataAsync(
                    clusterCnnCfg.ClusterId,
                    componentFactory.GetMasterRepository<IMasterJobsRepository>(),
                    componentFactory.GetMasterRepository<IMasterRecurringSchedulesRepository>(),
                    componentFactory.GetComponent<IClusterStorageExceptionClassifier>());
                if (archivedError != null)
                {
                    State.ValidationMessages.Add(archivedError);
                }
            }
        }
    }

    /// <summary>An error when an archived cluster (without a target) still holds a job or recurring schedule that isn't final.</summary>
    private static async Task<string?> CheckArchivedHoldsOnlyFinalDataAsync(
        string clusterId,
        IMasterJobsRepository jobsRepo,
        IMasterRecurringSchedulesRepository recurringRepo,
        IClusterStorageExceptionClassifier exceptionClassifier)
    {
        var nonFinalJobStatuses = Enum.GetValues(typeof(JobStatus))
            .Cast<JobStatus>()
            .Where(s => !s.IsFinalStatus())
            .ToList();

        var hasNonFinalJobs = await AnyUnlessSchemaNotProvisionedAsync(exceptionClassifier, async () =>
            (await jobsRepo.QueryAsync(new JobQueryCriteria { Statuses = nonFinalJobStatuses.ToRecord(), CountLimit = 1 })).Any());

        if (hasNonFinalJobs)
        {
            return $"Archived cluster '{clusterId}' contains jobs in a non-final status. " +
                   "Archive clusters without a target may only hold finalized data; use SetAsArchived(targetActiveClusterId) to move them.";
        }

        var nonFinalRecurringStatuses = Enum.GetValues(typeof(RecurringScheduleStatus))
            .Cast<RecurringScheduleStatus>()
            .Where(s => !s.IsFinalStatus());

        foreach (var status in nonFinalRecurringStatuses)
        {
            var hasNonFinalSchedules = await AnyUnlessSchemaNotProvisionedAsync(exceptionClassifier, async () =>
                (await recurringRepo.QueryAsync(new RecurringScheduleQueryCriteria { Status = status.ToRecord(), CountLimit = 1 })).Any());

            if (hasNonFinalSchedules)
            {
                return $"Archived cluster '{clusterId}' contains recurring schedules in a non-final status. " +
                       "Archive clusters without a target may only hold finalized data; use SetAsArchived(targetActiveClusterId) to move them.";
            }
        }

        return null;
    }

    // Like GetFreshClusterConfig: on a first start the table doesn't exist yet, which means nothing is stored.
    private static async Task<bool> AnyUnlessSchemaNotProvisionedAsync(
        IClusterStorageExceptionClassifier exceptionClassifier,
        Func<Task<bool>> query)
    {
        try
        {
            return await query();
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.SchemaNotProvisioned)
        {
            return false;
        }
    }

    /// <summary>
    /// Structural checks of every configured cluster, collected into <paramref name="errors"/> instead of thrown:
    /// <list type="bullet">
    /// <item>a default cluster exists (the only cluster becomes the default when none is marked);</item>
    /// <item>no duplicate cluster ids, agent connection names, worker names or worker lanes;</item>
    /// <item>connection string and repository type set for the cluster and each agent connection;</item>
    /// <item>reserved agent connection names not used; Coordinators without a connection, every other worker on a
    /// declared one;</item>
    /// <item>mode rules: Migrating / Archived without buckets, Archived without agent connections and only Coordinator
    /// (or Full) workers, Migrating without Execution workers, standalone without agent connections;</item>
    /// <item>targets: a Migrating cluster has a <c>MigrateTo</c> target, targets point to a configured cluster in the
    /// right mode, never to itself;</item>
    /// <item>the time zone matches the one saved on master.</item>
    /// </list>
    /// Reads the saved cluster configuration but writes nothing; only sets the default cluster.
    /// </summary>
    private static void ValidateClusterDefinitions(List<string> errors)
    {
        // A single cluster is the default when none is marked. Set here, before the runtime validators: they resolve a
        // handler without its own cluster to the default.
        if (JobMasterClusterConnectionConfig.Default == null)
        {
            if (JobMasterClusterConnectionConfig.ClusterCount == 1)
            {
                JobMasterClusterConnectionConfig.SetDefaultConfig(JobMasterClusterConnectionConfig.GetAllConfigs().Single().ClusterId);
            }
            else if (JobMasterClusterConnectionConfig.ClusterCount == 0)
            {
                errors.Add("No cluster configured. Add one with AddJobMasterCluster(...).");
            }
            else
            {
                errors.Add("Multiple clusters configured but no default cluster defined. Mark one as default.");
            }
        }

        var clusterDupes = JobMasterClusterConnectionConfig
            .GetAllConfigs()
            .GroupBy(x => JobMasterStringUtils.NormalizeId(x.ClusterId)).Where(x => x.Count() > 1)
            .ToList();

        if (clusterDupes.Any())
        {
            errors.Add(
                $"Multiple clusters configured with the same id. {string.Join(", ", clusterDupes.Select(x => x.Key))}");
        }

        // Validation of all clusters first.
        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            var componentFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterCnnCfg.ClusterId);
            var clusterDefinition = BootstrapBlueprintDefinitions.Clusters.SingleOrDefault(c =>
                string.Equals(c.ClusterId, clusterCnnCfg.ClusterId, StringComparison.OrdinalIgnoreCase));

            // The checks below need the definition and a reachable master.
            if (clusterDefinition == null)
            {
                errors.Add("Cluster definition not found");
                continue;
            }

            if (string.IsNullOrWhiteSpace(clusterDefinition.ConnString) ||
                string.IsNullOrWhiteSpace(clusterDefinition.RepoType))
            {
                errors.Add("Cluster definition is missing connection string or repository type");
                continue;
            }

            var agentDefinitions = clusterDefinition.AgentConnections;

            // Safety net: ClusterConfigBuilder.Finish() already ran Validate() on every agent connection.
            foreach (var agentDefinition in agentDefinitions)
            {
                var (isValid, error) = agentDefinition.IsValid();
                if (!isValid)
                {
                    errors.Add(error!);
                }
            }

            foreach (var agentConnection in clusterCnnCfg.GetAllAgentConnectionConfigs())
            {
                errors.AddRange(RunnerRegistrations.FindMissingBucketRunners(componentFactory, agentConnection));
            }

            var workerDefinitions = clusterDefinition.Workers;

            var masterConfigService = componentFactory.GetComponent<IMasterClusterConfigurationService>();

            var existingClusterConfig = GetFreshClusterConfig(componentFactory, masterConfigService);
            var existingTimezoneId = existingClusterConfig?.IanaTimeZoneId ?? TimeZoneUtils.GetLocalIanaTimeZoneId();

            // clusterDefinition.IsStandalone is null when not set in code (e.g. a cluster configured as
            // standalone purely through ConfigFromJson in a prior run) — mirrors the same resolution
            // StartAsync uses later (clusterDefinition.IsStandalone ?? modelToSave.IsStandalone).
            var isStandalone = clusterDefinition.IsStandalone ?? existingClusterConfig?.IsStandalone ?? false;

            var timeZoneError = ValidateOmittedTimeZone(clusterDefinition.ClusterId!, clusterDefinition.IanaTimeZoneId,
                existingTimezoneId, TimeZoneUtils.GetLocalIanaTimeZoneId());
            if (timeZoneError != null)
            {
                errors.Add(timeZoneError);
            }

            // Ensure no duplicates
            var agentDupes = agentDefinitions
                .GroupBy(x => JobMasterStringUtils.NormalizeId(x.AgentConnectionName))
                .Where(x => x.ToList().Count > 1).ToList();
            if (agentDupes.Any())
            {
                errors.Add(
                    $"Duplicate agent connection names found. {string.Join(", ", agentDupes.Select(x => x.Key))}");
            }

            if ((clusterDefinition.ClusterMode == ClusterMode.Migrating ||
                 clusterDefinition.ClusterMode == ClusterMode.Archived) &&
                workerDefinitions.Any(x => x.BucketQty.Any(y => y.Value >= 1)))
            {
                errors.Add("Migrating and Archived clusters can not have buckets defined");
            }

            if (clusterDefinition.ClusterMode == ClusterMode.Archived && agentDefinitions.Any())
            {
                errors.Add(
                    $"Archived cluster '{clusterDefinition.ClusterId}' cannot have agent connections defined. " +
                    "Archive clusters only run Coordinator (or Full, which behaves identically there) workers.");
            }

            // Full behaves exactly like Coordinator on an Archived cluster (no agent connection, same
            // runner set) — see JobMasterBackgroundAgentWorker.StartAsync/StartCoordinatorAsync. Only
            // Execution/Drain are actually incompatible with an Archived cluster.
            if (clusterDefinition.ClusterMode == ClusterMode.Archived &&
                workerDefinitions.Any(x => !x.Mode.IsFullOr(AgentWorkerMode.Coordinator)))
            {
                errors.Add(
                    $"Archived cluster '{clusterDefinition.ClusterId}' may only have Coordinator.");
            }

            // Execution is the only mode incompatible with Migrating: Coordinator and Drain are the
            // point of the mode, and Full is allowed too (it skips its execution runners there and acts
            // as Coordinator+Drain — see JobMasterBackgroundAgentWorker.LoadFullRunnersAsync).
            if (clusterDefinition.ClusterMode == ClusterMode.Migrating &&
                workerDefinitions.Any(x => x.Mode == AgentWorkerMode.Execution))
            {
                errors.Add(
                    $"Migrating cluster '{clusterDefinition.ClusterId}' may not have Execution-mode workers.");
            }

            if (!string.IsNullOrEmpty(clusterDefinition.TargetArchivedClusterId))
            {
                if (string.Equals(clusterDefinition.TargetArchivedClusterId, clusterDefinition.ClusterId, StringComparison.OrdinalIgnoreCase))
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' cannot use itself as its own TargetArchivedClusterId.");
                }

                var targetClusterDefinition = BootstrapBlueprintDefinitions.Clusters.SingleOrDefault(c =>
                    string.Equals(c.ClusterId, clusterDefinition.TargetArchivedClusterId, StringComparison.OrdinalIgnoreCase));

                if (targetClusterDefinition == null)
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' has TargetArchivedClusterId '{clusterDefinition.TargetArchivedClusterId}' " +
                        "which does not match any configured cluster.");
                }
                else if (targetClusterDefinition.ClusterMode != ClusterMode.Archived)
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' has TargetArchivedClusterId '{clusterDefinition.TargetArchivedClusterId}', " +
                        "but that cluster is not configured with ClusterMode.Archived.");
                }
            }

            if (clusterDefinition.ClusterMode == ClusterMode.Migrating && string.IsNullOrEmpty(clusterDefinition.TargetActiveClusterId))
            {
                errors.Add(
                    $"Migrating cluster '{clusterDefinition.ClusterId}' must have a TargetActiveClusterId configured (use MigrateTo(...)).");
            }

            if (!string.IsNullOrEmpty(clusterDefinition.TargetActiveClusterId) &&
                clusterDefinition.ClusterMode != ClusterMode.Migrating &&
                clusterDefinition.ClusterMode != ClusterMode.Archived)
            {
                errors.Add(
                    $"Cluster '{clusterDefinition.ClusterId}' has a TargetActiveClusterId configured but is not in ClusterMode.Migrating or ClusterMode.Archived. " +
                    "TargetActiveClusterId only applies to Migrating and Archived clusters (use MigrateTo(...) or SetAsArchived(...) instead of setting it directly).");
            }

            if (!string.IsNullOrEmpty(clusterDefinition.TargetActiveClusterId))
            {
                if (string.Equals(clusterDefinition.TargetActiveClusterId, clusterDefinition.ClusterId, StringComparison.OrdinalIgnoreCase))
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' cannot use itself as its own TargetActiveClusterId.");
                }

                var targetClusterDefinition = BootstrapBlueprintDefinitions.Clusters.SingleOrDefault(c =>
                    string.Equals(c.ClusterId, clusterDefinition.TargetActiveClusterId, StringComparison.OrdinalIgnoreCase));

                if (targetClusterDefinition == null)
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' has TargetActiveClusterId '{clusterDefinition.TargetActiveClusterId}' " +
                        "which does not match any configured cluster.");
                }
                // Active is the framework default, so a target that never calls Mode(...) at all is
                // still validly Active — unlike TargetArchivedClusterId's check, a null mode here is not
                // an error.
                else if ((targetClusterDefinition.ClusterMode ?? ClusterMode.Active) != ClusterMode.Active)
                {
                    errors.Add(
                        $"Cluster '{clusterDefinition.ClusterId}' has TargetActiveClusterId '{clusterDefinition.TargetActiveClusterId}', " +
                        "but that cluster is not configured with ClusterMode.Active.");
                }
            }

            if (agentDefinitions.Any(x =>
                    JobMasterConstants.IsReservedAgentConnectionName(x.AgentConnectionName)))
            {
                errors.Add(
                    "One or more agent connections use a reserved agent connection name.");
            }

            if (workerDefinitions.Any(x => string.Equals(
                    x.AgentConnectionName,
                    JobMasterConstants.MasterFallbackAgentConnName,
                    StringComparison.OrdinalIgnoreCase)))
            {
                errors.Add(
                    $"{JobMasterConstants.MasterFallbackAgentConnName} is reserved for fallback buckets. Cannot be used as a worker's AgentConnectionName.");
            }

            if (!isStandalone && workerDefinitions.Any(x => string.Equals(
                    x.AgentConnectionName,
                    JobMasterConstants.StandaloneAgentConnName,
                    StringComparison.OrdinalIgnoreCase)))
            {
                errors.Add(
                    $"{JobMasterConstants.StandaloneAgentConnName} is reserved for standalone clusters. Cannot be used as a worker's AgentConnectionName in a non-standalone cluster.");
            }

            if (workerDefinitions.Any(x => ActsAsCoordinator(x, clusterDefinition) && !string.IsNullOrEmpty(x.AgentConnectionName)))
            {
                errors.Add(
                    "Coordinator workers (and Full workers on an Archived cluster) must not have an AgentConnectionName configured.");
            }

            if (!isStandalone)
            {
                // Standalone workers always get AgentConnectionName forced to StandaloneAgentConnName by the
                // builder, so there's nothing to cross-reference there — only check explicit clusters.
                var invalidWorkers = workerDefinitions
                    .Where(x => !ActsAsCoordinator(x, clusterDefinition))
                    .Where(x => !agentDefinitions.Any(a => string.Equals(a.AgentConnectionName, x.AgentConnectionName, StringComparison.OrdinalIgnoreCase)))
                    .Select(x => string.IsNullOrEmpty(x.WorkerName) ? "(unnamed)" : x.WorkerName)
                    .ToList();

                if (invalidWorkers.Any())
                {
                    errors.Add(
                        $"The following workers have an AgentConnectionName that does not match any registered agent connection: {string.Join(", ", invalidWorkers)}");
                }
            }

            if (isStandalone && agentDefinitions.Any())
            {
                errors.Add(
                    "Standalone clusters cannot have agents defined. The standalone stays in the master db together with the cluster");
            }


            // Ensure no duplicates
            var workDupes = workerDefinitions
                .Where(x => !string.IsNullOrEmpty(x.WorkerName))
                .GroupBy(x => JobMasterStringUtils.NormalizeId(x.WorkerName!)).Where(x => x.ToList().Count > 1)
                .ToList();
            if (workDupes.Any())
            {
                errors.Add(
                    $"Duplicate worker names found {string.Join(", ", workDupes.Select(x => x.Key))}");
            }

            var distinctWorkLanes = workerDefinitions
                .Where(x => !string.IsNullOrEmpty(x.WorkerLane))
                .Select(x => x.WorkerLane)
                .Distinct()
                .ToList();

            var workLanesDupes = distinctWorkLanes.GroupBy(x => JobMasterStringUtils.NormalizeId(x!))
                .Where(x => x.ToList().Count > 1).ToList();
            if (workLanesDupes.Any())
            {
                errors.Add(
                    $"Duplicate worker lanes found {string.Join(", ", workLanesDupes.Select(x => x.Key))}");
            }

            // Handler priorities vs DisabledPriorities: per handler cluster, in DefaultRuntimeValidatorSetup.
        }
    }

    // A Full worker on an Archived cluster behaves exactly like Coordinator (no connection at all --
    // see JobMasterBackgroundAgentWorker.StartAsync), so it shares the same exemptions used by
    // ValidateClusterDefinitions' AgentConnectionName checks.
    internal static bool ActsAsCoordinator(WorkerDefinition w, ClusterDefinition clusterDefinition) =>
        w.Mode == AgentWorkerMode.Coordinator ||
        (clusterDefinition.ClusterMode == ClusterMode.Archived && w.Mode == AgentWorkerMode.Full);

    // Only a process that didn't set the zone can silently disagree with the cluster: one that sets it saves it.
    internal static string? ValidateOmittedTimeZone(string clusterId, string? definedTimeZoneId, string existingTimeZoneId, string localTimeZoneId)
    {
        if (definedTimeZoneId != null || existingTimeZoneId == localTimeZoneId)
        {
            return null;
        }

        return $"Cluster '{clusterId}' uses the time zone '{existingTimeZoneId}', but this machine's local time zone is " +
               $"'{localTimeZoneId}'. When instances run in different local time zones, every instance must set " +
               $"IanaTimeZoneId explicitly (here: IanaTimeZoneId(\"{existingTimeZoneId}\")), including instances that " +
               "never set it before.";
    }

    /// <summary>
    /// Reads the cluster's previously-saved configuration, if any -- used by <see cref="ValidateClusterDefinitions"/>
    /// to check cross-run consistency (timezone, IsStandalone, etc.) before schema auto-provisioning
    /// (<c>OnBeforeStartAsync</c>, which runs strictly after all validation) has had a chance to run.
    /// On a cluster's very first startup against a brand-new database, the underlying table doesn't
    /// exist yet -- that's equivalent to "no config saved yet", not a real failure, so it's treated the
    /// same as a genuinely empty table instead of letting the provider-specific SQL exception abort
    /// startup before provisioning ever gets a chance to run.
    /// </summary>
    private static ClusterConfigurationRecord? GetFreshClusterConfig(
        IJobMasterClusterAwareComponentFactory componentFactory,
        IMasterClusterConfigurationService masterConfigService)
    {
        var exceptionClassifier = componentFactory.GetComponent<IClusterStorageExceptionClassifier>();
        try
        {
            return masterConfigService.GetFresh();
        }
        catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.SchemaNotProvisioned)
        {
            return null;
        }
    }

    /// <summary>
    /// Process exit: stops every worker the way any immediate stop does (its runners' cleanup, then its buckets handed
    /// over), all in parallel, each within a time limit.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await StopWorkersAsync(ShutdownStopTimeout);
        StopSnapshotLoops();
    }

    // For a container disposed synchronously; the host disposes asynchronously (DisposeAsync).
    public void Dispose()
    {
        StopWorkersAsync(ShutdownStopTimeout).GetAwaiter().GetResult();
        StopSnapshotLoops();
    }

    // The clusters' service providers are never disposed, so their snapshot factories are stopped here, after the
    // workers (which read the snapshots).
    private static void StopSnapshotLoops()
    {
        foreach (var clusterCnnCfg in JobMasterClusterConnectionConfig.GetAllConfigs())
        {
            JobMasterClusterAwareComponentFactories.TryGetFactory(clusterCnnCfg.ClusterId)?
                .ClusterServiceProvider.GetService<SentinelRefreshedSnapshotFactory>()?
                .Dispose();
        }
    }

    internal async Task StopWorkersAsync(TimeSpan timeout)
    {
        // The root's stop reaches every worker, runner and job at once (linked), a worker still starting included; each
        // worker's own stop then waits for its runners' cleanup.
        await StopControl.StopAsync();

        var workers = new List<JobMasterBackgroundAgentWorker>(Workers);
        await Task.WhenAll(workers.Select(w => StopWorkerAsync(w, timeout)));
    }

    private static async Task StopWorkerAsync(JobMasterBackgroundAgentWorker worker, TimeSpan timeout)
    {
        var stopping = worker.StopImmediatelyAsync();
        if (await Task.WhenAny(stopping, Task.Delay(timeout)) != stopping)
        {
            worker.GetClusterAwareService<IJobMasterLogger>().Warn(
                $"Process exit: worker didn't finish stopping within {timeout}; the process ends with it still stopping.",
                JobMasterLogCategory.AgentWorker, worker.AgentWorkerId);
        }
    }

    // Built and validated by StaticRecurringScheduleDefinitionsBuilder before anything started; this only saves them.
    private static void SaveStaticRecurringSchedules(IReadOnlyList<StaticRecurringScheduleDefinition> definitions)
    {
        // Upsert each desired (one-by-one)
        foreach (var byCluster in definitions.GroupBy(x => x.ClusterId, StringComparer.OrdinalIgnoreCase))
        {
            var clusterId = byCluster.Key;
            var componentFactory = JobMasterClusterAwareComponentFactories.GetFactory(clusterId);
            var masterRecurringService = componentFactory.GetService<IMasterRecurringSchedulesService>();
            var masterDistributedLockerService = componentFactory.GetService<IMasterDistributedLockerService>();
            var jobMasterLockKeys = JobMasterLockKeys.For(clusterId);
            foreach (var config in byCluster)
            {
                var lockKey = jobMasterLockKeys.RecurringScheduleUpsertStatic(config.Id);
                var lockToken = masterDistributedLockerService.TryLock(lockKey, TimeSpan.FromMinutes(1));
                if (lockToken == null)
                {
                    continue;
                }

                try
                {
                    masterRecurringService.UpsertStatic(StaticRecurringScheduleDefinitionMapper.ToRecord(config));
                    StaticRecurringDefinitionIdsKeeper.Add(clusterId, config.Id);
                }
                finally
                {
                    masterDistributedLockerService.ReleaseLock(lockKey, lockToken);
                }
            }
        }
    }
}
