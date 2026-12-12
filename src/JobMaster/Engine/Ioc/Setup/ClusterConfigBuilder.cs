using JobMaster.Sdk.Runners;
using JobMaster.Sdk.Reflection;
using JobMaster.Sdk.Utils;
using JobMaster.Sdk.Services;
using System.Globalization;
using System.Text.Json;
using JobMaster.Configuration;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Background;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Exceptions;
using JobMaster.Engine.Abstractions.Ioc;
using JobMaster.Engine.Abstractions.Ioc.Definitions;
using JobMaster.Engine.Abstractions.Ioc.Selectors;
using JobMaster.Engine.Abstractions.Keys;
using JobMaster.Engine.Abstractions.LocalCache;
using JobMaster.Engine.Abstractions.Repositories.Agent;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.BucketSelector;
using JobMaster.Engine.Ioc.Setup.Json;
using JobMaster.Engine.Ioc.Setup.Selectors;
using JobMaster.Engine.Repositories;
using JobMaster.Engine.Services;
using JobMaster.Engine.Services.Agents;
using JobMaster.Engine.Services.Master;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using JobMaster.Engine.Background;
using JobMaster.Engine.Background.Runners;
using JobMaster.Engine.Cache;
using JobMaster.Engine.Ioc.Setup.Binders;
using JobMaster.Engine.Reflection;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Scheduling;
using JobMaster.Sdk.Models;
using JobMaster.Sdk;

namespace JobMaster.Engine.Ioc.Setup;

internal class ClusterConfigBuilder : IClusterConfigSelector, IProviderConfigTarget, IClusterExtensionBuilder
{
    // Applied in Finish, after the engine's and the providers' registrations.
    private readonly List<Action<IClusterIocRegistration>> extensionRegistrations = new();

    IClusterExtensionBuilder IClusterExtensionBuilder.AddClusterRunner<TRunner, TImplementation>()
    {
        extensionRegistrations.Add(r => r.AddClusterRunner<TRunner, TImplementation>());
        return this;
    }

    IClusterExtensionBuilder IClusterExtensionBuilder.AddBucketRunner<TRunner, TImplementation>(string repoType)
    {
        extensionRegistrations.Add(r => r.AddBucketRunner<TRunner, TImplementation>(repoType));
        return this;
    }

    IClusterExtensionBuilder IClusterExtensionBuilder.AddRunnersLoader<TImplementation>()
    {
        extensionRegistrations.Add(r => r.AddRunnersLoader<TImplementation>());
        return this;
    }

    IClusterExtensionBuilder IClusterExtensionBuilder.ConfigureServices(Action<string, IServiceCollection> configure)
    {
        extensionRegistrations.Add(r => configure(r.ClusterId, r.ClusterServices));
        return this;
    }

    void IProviderConfigTarget.SetRepoType(string repoType) => ClusterRepoType(repoType);
    void IProviderConfigTarget.SetConnectionString(string connectionString) => ClusterConnString(connectionString);
    void IProviderConfigTarget.SetConnectionValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value) =>
        AppendAdditionalConnConfigValue(namespaceKey, key, value);

    internal readonly ClusterDefinition clusterDefinition = new();
    
    private readonly IServiceCollection services;

    public ClusterConfigBuilder(string? clusterId, IServiceCollection serviceProvider)
    {
        this.clusterDefinition.ClusterId = clusterId;
        this.services = serviceProvider;
    }

    public IClusterConfigSelector EnableMirrorLog(Action<LogRecord> mirrorLog)
    {
        clusterDefinition.MirrorLog = mirrorLog;
        return this;
    }

    /// <summary>
    /// <list type="number">
    /// <item>Copies the blueprint's connection-level values into <see cref="JobMasterClusterConnectionConfig"/> — cluster
    /// id, repository type, connection string, default flag, mirror log, disabled priorities, additional config and agent
    /// connections. This is the only place that copies them. The rest of the blueprint (cluster settings, workers, static
    /// schedules) is validated and saved to master by <see cref="JobMasterRuntime.StartAsync"/>.</item>
    /// <item>Registers the cluster's services into the IoC.</item>
    /// <item>Calls each repository provider's IoC registration, for the master and for every agent repository type.</item>
    /// <item>Applies the extensions' registrations (<see cref="IClusterExtensionBuilder"/>), so they replace the engine's and the providers'.</item>
    /// </list>
    /// </summary>
    public void Finish()
    {
        if (string.IsNullOrWhiteSpace(clusterDefinition.ClusterId))
        {
            throw new ArgumentException("ClusterId must be defined via AddJobMasterCluster(name, ...) or ClusterId(...)");
        }

        if (string.IsNullOrWhiteSpace(clusterDefinition.RepoType))
        {
            throw new ArgumentException("ClusterRepoType must be defined via ClusterRepoType(...)");
        }

        if (string.IsNullOrWhiteSpace(clusterDefinition.ConnString))
        {
            throw new ArgumentException("ClusterConnString must be defined via ClusterConnString(...)");
        }

        var finalClusterId = clusterDefinition.ClusterId!;
        var finalClusterRepoType = clusterDefinition.RepoType!;
        var finalClusterConnString = clusterDefinition.ConnString!;
        
        BootstrapBlueprintDefinitions.Clusters.Add(clusterDefinition);
        
        // An archived standalone cluster has no agent connection: like on any archived cluster, its workers act as its
        // Coordinator, which must have none. The standalone AddWorker binds every worker to the standalone connection.
        var isArchivedStandalone = clusterDefinition.IsStandalone == true && clusterDefinition.ClusterMode == JobMaster.ClusterMode.Archived;

        foreach (var w in clusterDefinition.Workers)
        {
            w.ClusterId = finalClusterId!;
            if (isArchivedStandalone && JobMasterRuntime.ActsAsCoordinator(w, clusterDefinition))
            {
                w.AgentConnectionName = string.Empty;
            }
        }

        foreach (var a in clusterDefinition.AgentConnections)
        {
            a.ClusterId = finalClusterId!;
        }

        // Create or get ClusterConnectionConfig
        var clusterCnnConfig = JobMasterClusterConnectionConfig.Create(
            finalClusterId,
            finalClusterRepoType,
            finalClusterConnString,
            isDefault: clusterDefinition.IsDefault);

        clusterCnnConfig.SetMirrorLog(clusterDefinition.MirrorLog);
        clusterCnnConfig.SetRetrySettings(new JobMasterRetrySettings(
            clusterDefinition.RetryDelays, clusterDefinition.RetryInterceptor, clusterDefinition.RetryInterceptorType));

        // Same rule as handlers: registered scoped unless the app registered it itself.
        if (clusterDefinition.RetryInterceptorType != null)
            services.TryAddScoped(clusterDefinition.RetryInterceptorType);

        if (clusterDefinition.DisabledPriorities.Any())
            clusterCnnConfig.SetDisabledPriorities(clusterDefinition.DisabledPriorities);

        foreach (var worker in clusterDefinition.Workers)
        {
            // Validate: explicit BucketQtyConfig for a disabled priority is a configuration error
            foreach (var p in clusterDefinition.DisabledPriorities)
            {
                if (worker.BucketQty.TryGetValue(p, out int explicit_qty) && explicit_qty >= 1)
                    throw new InvalidOperationException(
                        $"Worker '{worker.WorkerName}' has BucketQtyConfig({p}, {explicit_qty}) but " +
                        $"priority {p} is disabled on cluster '{finalClusterId}'. " +
                        $"Remove the BucketQtyConfig call or set it to 0.");
            }

            // Fill defaults for every priority not explicitly configured. Only Full/Execution workers on
            // an Active cluster ever actually consume bucket capacity — Coordinator/Drain workers (and
            // any worker at all on an Archived/Migrating cluster, where buckets are forbidden outright)
            // get 0 across the board regardless of mode, so they never trip the "can not have buckets
            // defined" check just from this default fill.
            var effectiveClusterMode = clusterDefinition.ClusterMode ?? JobMasterDefaults.DefaultClusterMode;
            var workerCanOwnBuckets = effectiveClusterMode == JobMaster.ClusterMode.Active &&
                (worker.Mode == AgentWorkerMode.Full || worker.Mode == AgentWorkerMode.Execution);

            foreach (JobPriority p in Enum.GetValues(typeof(JobPriority)))
            {
                if (!worker.BucketQty.ContainsKey(p))
                    worker.BucketQty[p] = (!workerCanOwnBuckets || clusterDefinition.DisabledPriorities.Contains(p))
                        ? 0
                        : JobMasterDefaults.Worker.BucketQtyPerPriority;
            }
        }

        // Apply cluster custom connection config (optional)
        clusterCnnConfig.SetJobMasterConfigDictionary(clusterDefinition.AdditionalConnConfig ?? new JobMasterConfigDictionary());

        // Register agents
        foreach (var agentConnDefinition in clusterDefinition.AgentConnections)
        {
            agentConnDefinition.Validate();

            if (agentConnDefinition.IsHybrid)
            {
                clusterCnnConfig.AddHybridAgentConnectionConfig(
                    agentConnDefinition.AgentConnectionName,
                    agentConnDefinition.Transport.AgentConnString!,
                    agentConnDefinition.Transport.AgentRepoType!,
                    agentConnDefinition.Transport.AgentAdditionalConnConfig,
                    agentConnDefinition.Execution.AgentConnString!,
                    agentConnDefinition.Execution.AgentRepoType!,
                    agentConnDefinition.Execution.AgentAdditionalConnConfig);
            }
            else
            {
                clusterCnnConfig.AddAgentConnectionString(
                    agentConnDefinition.AgentConnectionName,
                    agentConnDefinition.AgentConnString ?? string.Empty,
                    agentConnDefinition.AgentRepoType!,
                    agentConnDefinition.AgentAdditionalConnConfig);
            }
        }
        
        if (clusterDefinition.IsStandalone == true && !isArchivedStandalone)
        {
            clusterCnnConfig.AddStandaloneAgentConnectionString();
        }

        services.AddSingleton<IJobMasterScheduler>(JobMasterScheduler.Instance);
        services.AddSingleton<IJobMasterSchedulerAdvanced>(JobMasterScheduler.Instance.Advanced);

        var clusterServiceRegistration = new ClusterIocRegistration(finalClusterId!, services);
        clusterServiceRegistration.ClusterServices.AddSingleton<IBucketSelectorAlgorithm, RandomBucketSelectorAlgorithm>();
        clusterServiceRegistration.ClusterServices.AddSingleton<IJobMasterInMemoryCache, JobMasterInMemoryCache>();
        clusterServiceRegistration.AddJobMasterComponent<IKnownExceptionIdentifier, KnownExceptionIdentifier>();
        
        clusterServiceRegistration.AddJobMasterComponent<IMasterAgentWorkersService, MasterAgentWorkersService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterJobsService, MasterJobsService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterJobIntakeService, MasterJobIntakeService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterRecurringScheduleIntakeService, MasterRecurringScheduleIntakeService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterChangesSentinelService, MasterChangesSentinelService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterDistributedLockerService, MasterDistributedLockerService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterBucketsService, MasterBucketsService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterClusterConfigurationService, MasterClusterConfigurationService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterHeartbeatService, MasterHeartbeatService>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterRecurringSchedulesService, MasterRecurringSchedulesService>();
        clusterServiceRegistration.AddJobMasterComponent<IRecentlyInsertedRecurringScheduleQueue, RecentlyInsertedRecurringScheduleQueue>();
        clusterServiceRegistration.AddJobMasterComponent<IAgentJobsDispatcherService, AgentJobsDispatcherService>();
        clusterServiceRegistration.AddJobMasterComponent<IJobMasterSchedulerClusterAware, JobMasterSchedulerClusterAware>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterAgentWorkersService, MasterAgentWorkersService>();
        clusterServiceRegistration.AddJobMasterComponent<IAgentComponentFactory, AgentComponentFactory>();
        clusterServiceRegistration.AddJobMasterComponent<IRecurringSchedulePlanner, RecurringSchedulePlanner>();
        clusterServiceRegistration.AddJobMasterComponent<IJobMasterLogger, JobMasterLogger>();
        clusterServiceRegistration.ClusterServices.AddSingleton<IJobMasterLogWriter>(sp => sp.GetRequiredService<IJobMasterLogger>());
        clusterServiceRegistration.AddJobMasterComponent<IWorkerClusterOperations, WorkerClusterOperations>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterAgentConnectionService, MasterAgentConnectionService>();
        clusterServiceRegistration.AddJobMasterComponent<IHostStatsProvider, NullHostStatsProvider>();
        clusterServiceRegistration.AddJobMasterComponent<IMasterHostService, MasterHostService>();

        // Before the providers, so their registrations replace the engine's.
        EngineRunners.AddDefaults(clusterServiceRegistration);

        StorageProviderRegistration.RegisterMaster(clusterServiceRegistration, finalClusterRepoType, finalClusterId!);

        var agentRepoTypes = new HashSet<string>(
            clusterDefinition.AgentConnections.SelectMany(a => a.GetProviderRepoTypes()),
            StringComparer.OrdinalIgnoreCase);
        agentRepoTypes.Add(finalClusterRepoType); // Add the cluster repo type to the list of agent repo types.
        
        foreach (var agentRepoType in agentRepoTypes)
        {
            if (string.IsNullOrEmpty(agentRepoType))
                continue;
            
            StorageProviderRegistration.RegisterAgent(clusterServiceRegistration, agentRepoType, finalClusterId!);
        }

        foreach (var extensionRegistration in extensionRegistrations)
        {
            extensionRegistration(clusterServiceRegistration);
        }
        
        // Register runtime setup. get all impl and register for IJobMasterRuntimeSetup
        var runtimeSetupTypes = typeof(IJobMasterRuntimeSetup).GetCachedConcreteTypesOf().ToList();

        foreach (var runtimeSetupType in runtimeSetupTypes)
        {
            // Once per type in the main container, not once per cluster: each setup already covers every cluster, so a
            // duplicate would run (and report its validation errors) twice.
            services.TryAddEnumerable(ServiceDescriptor.Scoped(typeof(IJobMasterRuntimeSetup), runtimeSetupType));
            clusterServiceRegistration.ClusterServices.AddScoped(typeof(IJobMasterRuntimeSetup), runtimeSetupType);
        }

        foreach (var providerSetupType in typeof(IProviderRuntimeSetup).GetCachedConcreteTypesOf())
        {
            var adapterType = typeof(ProviderRuntimeSetupAdapter<>).MakeGenericType(providerSetupType);
            services.TryAddEnumerable(ServiceDescriptor.Scoped(typeof(IJobMasterRuntimeSetup), adapterType));
            clusterServiceRegistration.ClusterServices.AddScoped(typeof(IJobMasterRuntimeSetup), adapterType);
        }
        
        // Automatically register all IJobMasterHandler implementations. TryAdd: once per handler across clusters and
        // JobMasterAssemblyDiscovery(), and an application's own registration (custom lifetime / factory) wins.
        var handlerTypes = typeof(IJobMasterHandler).GetCachedConcreteTypesOf().ToList();
        foreach (var handlerType in handlerTypes)
        {
            services.TryAddScoped(handlerType);
        }
        
        var factory = clusterServiceRegistration.BuildFactory();
        JobMasterClusterAwareComponentFactories.AddFactory(finalClusterId!, factory);
    }

    // IClusterConfigSelector implementation
    public IClusterConfigSelector SetAsDefault()
    {
        this.clusterDefinition.IsDefault = true;
        return this;
    }

    public IClusterConfigSelector AllowOmittedTimeZone()
    {
        this.clusterDefinition.AllowOmittedTimeZone = true;
        return this;
    }

    public IClusterConfigSelector ClusterId(string clusterId)
    {
        if (!JobMasterStringUtils.IsValidForSegment(clusterId, 25))
        {
            throw new ArgumentException($"ClusterId {clusterId} is not valid for segment. It must be between 1 and 25 characters long and contain only letters, numbers, hyphens, and underscores.");
        }
        
        this.clusterDefinition.ClusterId = clusterId;
        return this;
    }

    public IClusterConfigSelector ClusterRepoType(string repoType)
    {
        this.clusterDefinition.RepoType = ProviderAssemblies.ToKnownRepositoryType(repoType);
        return this;
    }

    public IClusterConfigSelector ClusterConnString(string connString)
    {
        this.clusterDefinition.ConnString = connString;
        return this;
    }

    public IClusterConfigSelector DefaultJobTimeout(TimeSpan defaultJobTimeout)
    {
        this.clusterDefinition.DefaultJobTimeout = defaultJobTimeout;
        return this;
    }

    public IClusterConfigSelector ClusterDefaultJobTimeout(TimeSpan defaultJobTimeout) => DefaultJobTimeout(defaultJobTimeout);

    public IClusterConfigSelector TransientThreshold(TimeSpan transientThreshold)
    {
        this.clusterDefinition.TransientThreshold = transientThreshold;
        return this;
    }

    public IClusterConfigSelector ClusterTransientThreshold(TimeSpan transientThreshold) => TransientThreshold(transientThreshold);

    public IClusterConfigSelector DefaultMaxRetryCount(int defaultMaxRetryCount)
    {
        this.clusterDefinition.DefaultMaxRetryCount = defaultMaxRetryCount;
        return this;
    }

    public IClusterConfigSelector ClusterDefaultMaxRetryCount(int defaultMaxRetryCount) => DefaultMaxRetryCount(defaultMaxRetryCount);

    public IClusterConfigSelector RetryDelays(params TimeSpan[] delays)
    {
        this.clusterDefinition.SetRetryDelays(delays);
        return this;
    }

    public IClusterConfigSelector InterceptRetry(Func<JobRetryContext, JobRetryDecision> interceptor)
    {
        this.clusterDefinition.SetRetryInterceptor(interceptor);
        return this;
    }

    public IClusterConfigSelector InterceptRetry<TInterceptor>() where TInterceptor : class, IJobMasterRetryInterceptor
    {
        this.clusterDefinition.SetRetryInterceptorType(typeof(TInterceptor));
        return this;
    }

    public IClusterConfigSelector MaxMessageByteSize(int maxMessageByteSize)
    {
        this.clusterDefinition.MaxMessageByteSize = maxMessageByteSize;
        return this;
    }

    public IClusterConfigSelector ClusterMaxMessageByteSize(int maxMessageByteSize) => MaxMessageByteSize(maxMessageByteSize);

    public IClusterConfigSelector IanaTimeZoneId(string ianaTimeZoneId)
    {
        this.clusterDefinition.IanaTimeZoneId = ianaTimeZoneId;
        return this;
    }

    public IClusterConfigSelector ClusterIanaTimeZoneId(string ianaTimeZoneId) => IanaTimeZoneId(ianaTimeZoneId);

    public IClusterConfigSelector DataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null)
    {
        this.clusterDefinition.SetDataRetentionTtl(dataRetentionTtl, targetArchivedClusterId);
        return this;
    }

    public IClusterConfigSelector RetainDataForever()
    {
        this.clusterDefinition.DataRetentionTtl = TimeSpan.Zero;
        return this;
    }

    public IClusterConfigSelector DisablePriority(JobPriority priority)
    {
        clusterDefinition.DisablePriority(priority);
        return this;
    }

    public IClusterConfigSelector ClusterAdditionalConfig(JobMasterConfigDictionary additionalConfig)
    {
        this.clusterDefinition.AdditionalConfig = additionalConfig;
        return this;
    }

    public IClusterConfigSelector ClusterAdditionalConnConfig(JobMasterConfigDictionary additionalConnConfig)
    {
        this.clusterDefinition.AdditionalConnConfig = additionalConnConfig;
        return this;
    }
    
    public IClusterConfigSelector AppendAdditionalConnConfigValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value)
    {
        if (this.clusterDefinition.AdditionalConnConfig is null)
        {
            this.clusterDefinition.AdditionalConnConfig = new JobMasterConfigDictionary();
        }
        
        this.clusterDefinition.AdditionalConnConfig!.SetValue(namespaceKey, key, value);
        return this;
    }
    
    public IClusterConfigSelector AppendAdditionalConfigValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value)
    {
        if (this.clusterDefinition.AdditionalConnConfig is null)
        {
            this.clusterDefinition.AdditionalConnConfig = new JobMasterConfigDictionary();
        }
        
        this.clusterDefinition.AdditionalConnConfig.SetValue(namespaceKey, key, value);
        return this;
    }

    public IClusterConfigSelector DebugJsonlFileLogger(string filePath, int maxBufferItems = 500, TimeSpan? flushInterval = null)
    {
        clusterDefinition.MirrorLogFilePath = filePath;
        clusterDefinition.MirrorLogMaxBufferItems = maxBufferItems;
        clusterDefinition.MirrorLogFlushInterval = flushInterval;
        clusterDefinition.MirrorLog = JsonlFileLogger.LogMirror;
        return this;
    }

    public IAgentConnectionConfigSelector AddAgentConnectionConfig(
        string agentConnectionName, 
        string? repoType = null,
        string? cnnString = null)
    {
        return AddAgentConnectionConfig(agentConnectionName, repoType, cnnString, null);
    }

    public IClusterConfigSelector Mode(ClusterMode mode)
    {
        clusterDefinition.ClusterMode = mode;
        return this;
    }

    public IClusterConfigSelector ClusterMode(ClusterMode mode) => Mode(mode);

    public IClusterConfigSelector MigrateTo(string targetActiveClusterId)
    {
        clusterDefinition.MigrateTo(targetActiveClusterId);
        return this;
    }

    public IClusterConfigSelector Archive(string? targetActiveClusterId = null)
    {
        clusterDefinition.Archive(targetActiveClusterId);
        return this;
    }

    public IClusterStandaloneConfigSelector UseStandaloneCluster()
    {
        clusterDefinition.IsStandalone = true;
        return new ClusterStandaloneConfigBuilder(clusterDefinition);
    }

    public IAgentConnectionConfigSelector AddAgentConnectionConfig(string agentConnectionName, string? repoType, string? cnnString, JobMasterConfigDictionary? additionalConnConfig)
    {
        if (!JobMasterStringUtils.IsValidForSegment(agentConnectionName))
        {
            throw new ArgumentException("Invalid agentConnectionName use 0-9, Aa-Zz and - _ only");
        }
        
        var def = new AgentConnectionDefinition { AgentConnectionName = agentConnectionName };
        def.Transport.AgentRepoType = repoType == null ? null : ProviderAssemblies.ToKnownRepositoryType(repoType);
        def.Transport.AgentConnString = cnnString;
        def.Transport.AgentAdditionalConnConfig = additionalConnConfig;
        clusterDefinition.AgentConnections.Add(def);
        return new AgentConnectionConfigSelector(def);
    }

    public IAgentWorkerSelector AddWorker(
        string? workerName = null,
        string? agentConnectionName = null,
        int transferBatchSize = JobMasterDefaults.Worker.TransferBatchSize,
        int bucketBufferSize = JobMasterDefaults.Worker.BucketBufferSize)
    {
        var def = new WorkerDefinition
        {
            AgentConnectionName = agentConnectionName ?? string.Empty,
            WorkerName = workerName ?? string.Empty,
            TransferBatchSize = transferBatchSize,
            BucketBufferSize = bucketBufferSize,
        };
        clusterDefinition.Workers.Add(def);
        return new AgentWorkerSelector(this, def);
    }

    public IClusterConfigSelector ConfigFromJson(IConfiguration section)
    {
        var config = section.Get<ClusterJsonConfig>()
            ?? throw new ArgumentException("Could not bind the configuration section to ClusterJsonConfig.");
        return ApplyJsonConfig(config);
    }

    public IClusterConfigSelector ConfigFromJson(string jsonOrFilePath)
    {
        var trimmed = jsonOrFilePath.TrimStart();
        bool isFilePath = !trimmed.StartsWith("{", StringComparison.Ordinal) &&
                          (jsonOrFilePath.EndsWith(".json", StringComparison.OrdinalIgnoreCase) ||
                           File.Exists(jsonOrFilePath));

        var json = isFilePath ? File.ReadAllText(jsonOrFilePath) : jsonOrFilePath;
        var config = JsonSerializer.Deserialize<ClusterJsonConfig>(json, JsonOptions)
            ?? throw new ArgumentException("Could not deserialize the JSON string to ClusterJsonConfig.");
        return ApplyJsonConfig(config);
    }

    public IClusterConfigSelector ConfigFromJson(Stream stream)
    {
        using var reader = new StreamReader(stream);
        var json = reader.ReadToEnd();
        var config = JsonSerializer.Deserialize<ClusterJsonConfig>(json, JsonOptions)
            ?? throw new ArgumentException("Could not deserialize the stream to ClusterJsonConfig.");
        return ApplyJsonConfig(config);
    }

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };

    private static void ThrowIfRenamedRepositoryType(string? agentConnectionName, params string?[] values)
    {
        if (values.Any(v => v != null))
        {
            throw new ArgumentException(
                $"Agent connection '{agentConnectionName}' uses 'RepositoryType', which was renamed to 'RepoType' (the same key the cluster uses).");
        }
    }

    private static Dictionary<string, object> ToIgnoreCase(Dictionary<string, object> source)
        => new(source, StringComparer.OrdinalIgnoreCase);

    private IClusterConfigSelector ApplyJsonConfig(ClusterJsonConfig config)
    {
        if (config.ClusterId != null) ClusterId(config.ClusterId);
        if (config.Default) SetAsDefault();

        if (config.Mode != null)
        {
            if (!Enum.TryParse(config.Mode, ignoreCase: true, out ClusterMode mode))
                throw new ArgumentException($"Invalid ClusterMode value: '{config.Mode}'.");
            Mode(mode);
        }

        if (config.TransientThreshold != null)
            TransientThreshold(TimeSpan.Parse(config.TransientThreshold, CultureInfo.InvariantCulture));
        if (config.DefaultJobTimeout != null)
            DefaultJobTimeout(TimeSpan.Parse(config.DefaultJobTimeout, CultureInfo.InvariantCulture));
        if (config.DefaultMaxRetryCount.HasValue)
            DefaultMaxRetryCount(config.DefaultMaxRetryCount.Value);
        if (config.RetryDelays != null)
            RetryDelays(config.RetryDelays.Select(d => TimeSpan.Parse(d, CultureInfo.InvariantCulture)).ToArray());
        if (config.MaxMessageByteSize.HasValue)
            MaxMessageByteSize(config.MaxMessageByteSize.Value);
        if (config.IanaTimeZoneId != null)
            IanaTimeZoneId(config.IanaTimeZoneId);
        if (config.DataRetentionTtl != null)
            DataRetentionTtl(TimeSpan.Parse(config.DataRetentionTtl, CultureInfo.InvariantCulture), config.TargetArchivedClusterId);
        else if (config.TargetArchivedClusterId != null)
            clusterDefinition.TargetArchivedClusterId = config.TargetArchivedClusterId;

        if (config.TargetActiveClusterId != null)
            clusterDefinition.TargetActiveClusterId = config.TargetActiveClusterId;

        foreach (var raw in config.DisabledPriorities ?? [])
        {
            if (!Enum.TryParse(raw, ignoreCase: true, out JobPriority disabledPriority))
                throw new ArgumentException($"Invalid JobPriority value in DisabledPriorities: '{raw}'.");
            DisablePriority(disabledPriority);
        }

        if (config.DebugJsonlFilePath != null)
            DebugJsonlFileLogger(config.DebugJsonlFilePath);

        if (config.Standalone)
        {
            // IClusterStandaloneConfigSelector.AddWorker only accepts a name, lane, parallelism factor and batch
            // size — there is no standalone-side equivalent of SkipWarmUpTime, WorkerMode, BucketQtyConfig or
            // BucketBufferSize, so those WorkerJsonConfig fields are intentionally ignored here (not applicable to
            // standalone mode), same as when configuring a standalone cluster through the fluent API.
            var standalone = UseStandaloneCluster();
            if (config.RepoType != null) standalone.ClusterRepoType(config.RepoType);
            if (config.ConnectionString != null) standalone.ClusterConnString(config.ConnectionString);

            // Same cluster definition as the standalone builder, so the master options also reach the standalone
            // agent connection (it copies the cluster's options when it's created in Finish).
            if (config.ConnectionOptions != null && config.RepoType != null)
                ConnectionOptionsBinderFactory.Create(config.RepoType).SetOptions(this, ToIgnoreCase(config.ConnectionOptions));
            foreach (var w in config.Workers ?? [])
            {
                if (w.TransferBatchSize.HasValue)
                    standalone.AddWorker(w.WorkerName, w.WorkerLane, w.ParallelismFactor, w.TransferBatchSize.Value);
                else
                    standalone.AddWorker(w.WorkerName, w.WorkerLane, w.ParallelismFactor);
            }
        }
        else
        {
            // Explicit false, not left unset: ClusterDefinition.IsStandalone is nullable specifically so
            // JobMasterRuntime can tell "this config didn't mention it" (falls back to whatever was
            // persisted) apart from "this config says non-standalone" -- without this, a cluster
            // previously persisted as standalone could never be reconfigured back, since null would
            // keep deferring to the stale persisted true forever.
            clusterDefinition.IsStandalone = false;

            if (config.RepoType != null) ClusterRepoType(config.RepoType);
            if (config.ConnectionString != null) ClusterConnString(config.ConnectionString);
            if (config.ConnectionOptions != null && config.RepoType != null)
                ConnectionOptionsBinderFactory.Create(config.RepoType).SetOptions(this, ToIgnoreCase(config.ConnectionOptions));

            foreach (var agent in config.AgentConnections ?? [])
            {
                ThrowIfRenamedRepositoryType(agent.Name, agent.RepositoryType, agent.Transport?.RepositoryType, agent.Execution?.RepositoryType);

                bool hasHybrid = agent.Transport != null || agent.Execution != null;
                bool hasSingle = !string.IsNullOrEmpty(agent.RepoType) || !string.IsNullOrEmpty(agent.ConnectionString) || agent.ConnectionOptions != null;

                if (hasHybrid && hasSingle)
                {
                    throw new ArgumentException($"Agent connection '{agent.Name}' cannot mix single-provider fields (RepoType/ConnectionString/ConnectionOptions) with hybrid fields (Transport/Execution).");
                }

                if (hasHybrid)
                {
                    if (agent.Transport == null || agent.Execution == null)
                    {
                        throw new ArgumentException($"Hybrid agent connection '{agent.Name}' must specify both 'Transport' and 'Execution' sections.");
                    }

                    var agentSel = AddAgentConnectionConfig(agent.Name!);
                    var hybridSel = agentSel.UseHybrid();
                    if (agent.ProtectConnectionChanges.HasValue)
                        hybridSel.ProtectConnectionChanges(agent.ProtectConnectionChanges.Value);

                    hybridSel.Transport(t =>
                    {
                        if (agent.Transport.RepoType != null)
                            t.AgentRepoType(agent.Transport.RepoType);
                        if (agent.Transport.ConnectionString != null)
                            t.AgentConnString(agent.Transport.ConnectionString);
                        if (agent.Transport.ConnectionOptions != null && agent.Transport.RepoType != null)
                            ConnectionOptionsBinderFactory.Create(agent.Transport.RepoType).SetOptions(t, ToIgnoreCase(agent.Transport.ConnectionOptions));
                    });

                    hybridSel.Execution(e =>
                    {
                        if (agent.Execution.RepoType != null)
                            e.AgentRepoType(agent.Execution.RepoType);
                        if (agent.Execution.ConnectionString != null)
                            e.AgentConnString(agent.Execution.ConnectionString);
                        if (agent.Execution.ConnectionOptions != null && agent.Execution.RepoType != null)
                            ConnectionOptionsBinderFactory.Create(agent.Execution.RepoType).SetOptions(e, ToIgnoreCase(agent.Execution.ConnectionOptions));
                    });
                }
                else
                {
                    var agentSel = AddAgentConnectionConfig(agent.Name!, agent.RepoType, agent.ConnectionString);
                    if (agent.ProtectConnectionChanges.HasValue)
                        agentSel.ProtectConnectionChanges(agent.ProtectConnectionChanges.Value);
                    if (agent.ConnectionOptions != null && agent.RepoType != null)
                        ConnectionOptionsBinderFactory.Create(agent.RepoType).SetOptions(agentSel, ToIgnoreCase(agent.ConnectionOptions));
                }
            }

            foreach (var w in config.Workers ?? [])
            {
                var workerSel = AddWorker(
                    w.WorkerName,
                    w.AgentConnectionName,
                    w.TransferBatchSize ?? JobMasterDefaults.Worker.TransferBatchSize,
                    w.BucketBufferSize ?? JobMasterDefaults.Worker.BucketBufferSize);

                if (w.WorkerLane != null) workerSel.WorkerLane(w.WorkerLane);
                if (w.ParallelismFactor.HasValue) workerSel.ParallelismFactor(w.ParallelismFactor.Value);
                if (w.SkipWarmUpTime == true) workerSel.SkipWarmUpTime();

                if (w.WorkerMode != null)
                {
                    if (!Enum.TryParse(w.WorkerMode, ignoreCase: true, out AgentWorkerMode workerMode))
                        throw new ArgumentException($"Invalid AgentWorkerMode value: '{w.WorkerMode}'.");
                    workerSel.SetWorkerMode(workerMode);
                }

                foreach (var kvp in w.BucketQtyConfig ?? new Dictionary<string, int>())
                {
                    if (Enum.TryParse(kvp.Key, ignoreCase: true, out JobPriority priority))
                        workerSel.BucketQtyConfig(priority, kvp.Value);
                }
            }
        }

        return this;
    }
}

internal class ClusterStandaloneConfigBuilder : IClusterStandaloneConfigSelector, IProviderConfigTarget
{
    void IProviderConfigTarget.SetRepoType(string repoType) => ClusterRepoType(repoType);
    void IProviderConfigTarget.SetConnectionString(string connectionString) => ClusterConnString(connectionString);
    void IProviderConfigTarget.SetConnectionValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value) =>
        AppendAdditionalConnConfigValue(namespaceKey, key, value);

    private readonly ClusterDefinition clusterDefinition;

    public ClusterStandaloneConfigBuilder(ClusterDefinition clusterDefinition)
    {
        this.clusterDefinition = clusterDefinition;
        clusterDefinition.IsStandalone = true;
    }

    public IClusterStandaloneConfigSelector SetAsDefault()
    {
        clusterDefinition.IsDefault = true;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterId(string clusterId)
    {
        clusterDefinition.ClusterId = clusterId;
        return this;
    }

    public IClusterStandaloneConfigSelector DefaultJobTimeout(TimeSpan defaultJobTimeout)
    {
       clusterDefinition.DefaultJobTimeout = defaultJobTimeout;
       return this;
    }

    public IClusterStandaloneConfigSelector ClusterDefaultJobTimeout(TimeSpan defaultJobTimeout) => DefaultJobTimeout(defaultJobTimeout);

    public IClusterStandaloneConfigSelector TransientThreshold(TimeSpan transientThreshold)
    {
        clusterDefinition.TransientThreshold = transientThreshold;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterTransientThreshold(TimeSpan transientThreshold) => TransientThreshold(transientThreshold);

    public IClusterStandaloneConfigSelector DefaultMaxRetryCount(int defaultMaxRetryCount)
    {
        clusterDefinition.DefaultMaxRetryCount = defaultMaxRetryCount;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterDefaultMaxRetryCount(int defaultMaxRetryCount) => DefaultMaxRetryCount(defaultMaxRetryCount);

    public IClusterStandaloneConfigSelector RetryDelays(params TimeSpan[] delays)
    {
        clusterDefinition.SetRetryDelays(delays);
        return this;
    }

    public IClusterStandaloneConfigSelector InterceptRetry(Func<JobRetryContext, JobRetryDecision> interceptor)
    {
        clusterDefinition.SetRetryInterceptor(interceptor);
        return this;
    }

    public IClusterStandaloneConfigSelector InterceptRetry<TInterceptor>() where TInterceptor : class, IJobMasterRetryInterceptor
    {
        clusterDefinition.SetRetryInterceptorType(typeof(TInterceptor));
        return this;
    }

    public IClusterStandaloneConfigSelector MaxMessageByteSize(int maxMessageByteSize)
    {
        clusterDefinition.MaxMessageByteSize = maxMessageByteSize;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterMaxMessageByteSize(int maxMessageByteSize) => MaxMessageByteSize(maxMessageByteSize);

    public IClusterStandaloneConfigSelector IanaTimeZoneId(string ianaTimeZoneId)
    {
        clusterDefinition.IanaTimeZoneId = ianaTimeZoneId;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterIanaTimeZoneId(string ianaTimeZoneId) => IanaTimeZoneId(ianaTimeZoneId);

    public IClusterStandaloneConfigSelector DataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null)
    {
        clusterDefinition.SetDataRetentionTtl(dataRetentionTtl, targetArchivedClusterId);
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterDataRetentionTtl(TimeSpan dataRetentionTtl, string? targetArchivedClusterId = null) =>
        DataRetentionTtl(dataRetentionTtl, targetArchivedClusterId);

    public IClusterStandaloneConfigSelector RetainDataForever()
    {
        clusterDefinition.DataRetentionTtl = TimeSpan.Zero;
        return this;
    }

    public IClusterStandaloneConfigSelector DisablePriority(JobPriority priority)
    {
        clusterDefinition.DisablePriority(priority);
        return this;
    }

    public IClusterStandaloneConfigSelector AddWorker(
        string? workerName = null,
        string? workerLane = null,
        double? parallelismFactor = null,
        int batchSize = 250)
    {
        var def = new WorkerDefinition
        {
            WorkerName = workerName ?? string.Empty,
            WorkerLane = workerLane,
            ParallelismFactor = parallelismFactor,
            TransferBatchSize = batchSize,
            AgentConnectionName = JobMasterConstants.StandaloneAgentConnName,
        };
        clusterDefinition.Workers.Add(def);
        return this;
    }

    public IClusterStandaloneConfigSelector Mode(ClusterMode mode)
    {
        clusterDefinition.ClusterMode = mode;
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterMode(ClusterMode mode) => Mode(mode);

    public IClusterStandaloneConfigSelector MigrateTo(string targetActiveClusterId)
    {
        clusterDefinition.MigrateTo(targetActiveClusterId);
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterMigrateTo(string targetActiveClusterId) => MigrateTo(targetActiveClusterId);

    public IClusterStandaloneConfigSelector Archive(string? targetActiveClusterId = null)
    {
        clusterDefinition.Archive(targetActiveClusterId);
        return this;
    }

    public IClusterStandaloneConfigSelector ClusterConnString(string connString)
    {
        clusterDefinition.ConnString = connString;
        return  this;
    }

    public IClusterStandaloneConfigSelector ClusterRepoType(string repoType)
    {
        clusterDefinition.RepoType = ProviderAssemblies.ToKnownRepositoryType(repoType);
        return this;
    }
    
    public IClusterStandaloneConfigSelector ClusterAdditionalConfig(JobMasterConfigDictionary additionalConfig)
    {
        clusterDefinition.AdditionalConfig = additionalConfig;
        return this;
    }

    public IClusterStandaloneConfigSelector AppendAdditionalConnConfigValue(JobMasterNamespaceUniqueKey namespaceKey, string key, object value)
    {
        if (this.clusterDefinition.AdditionalConnConfig is null)
            this.clusterDefinition.AdditionalConnConfig = new JobMasterConfigDictionary();
        this.clusterDefinition.AdditionalConnConfig!.SetValue(namespaceKey, key, value);
        return this;
    }
}
